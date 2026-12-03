// SPDX-License-Identifier: MIT

package agy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	kit "github.com/antst/sessionbus/bus/sdk/go"
	"github.com/sessionbus/peer-common/host"
	"github.com/sessionbus/peer-common/mcp"
)

const (
	maxPeerMessages  = 32
	maxPeerBytes     = 1 << 20
	armTimeout       = 30 * time.Second
	heartbeatTimeout = 4 * time.Second
	ownerTimeout     = 12 * time.Second
)

type hookInput struct {
	ConversationID string `json:"conversationId"`
}

type hookRequest struct {
	Event string
	Input hookInput
}

type watchLease struct {
	path string
}

type interactiveOwner struct {
	ctx                              context.Context
	executable, directory, cwd, name string
	socket, expectedID               string
	groups                           []string

	mu           sync.Mutex
	lock         *host.SessionLock
	id           string
	peer         *kit.Peer
	lease        *watchLease
	busy, closed bool
	queue        []string
	queuedBytes  int
	retryAt      time.Time
}

func RunInteractive(ctx context.Context, args []string) error {
	native, err := nativeExecutable()
	if err != nil {
		return err
	}
	plan, passthrough, err := interactivePlan(native, args, childEnvironment())
	if err != nil {
		return err
	}
	if passthrough {
		return syscall.Exec(plan.Path, append([]string{plan.Path}, plan.Args...), plan.Env)
	}
	if err := requireNativePlugin(ctx, native); err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	cache, err := os.UserCacheDir()
	if err != nil {
		return err
	}
	state := filepath.Join(cache, "sessionbus", "agy")
	if err := os.MkdirAll(state, 0700); err != nil {
		return err
	}
	directory, err := os.MkdirTemp(state, "peer-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(directory)
	plan.Args, err = managedToolSettings(plan.Args, directory)
	if err != nil {
		return err
	}
	ownerFile := filepath.Join(directory, "owner")
	if err := os.WriteFile(ownerFile, nil, 0600); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	owner := &interactiveOwner{ctx: ctx, executable: self, directory: directory, cwd: cwd,
		name: environmentValue(plan.Env, host.NameEnv), expectedID: nativeConversation(plan.Args)}
	_ = json.Unmarshal([]byte(environmentValue(plan.Env, host.GroupsEnv)), &owner.groups)
	leaseCtx, stopLease := context.WithCancel(ctx)
	leaseDone := make(chan struct{})
	go func() {
		defer close(leaseDone)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-leaseCtx.Done():
				return
			case now := <-ticker.C:
				if os.Chtimes(ownerFile, now, now) != nil {
					return
				}
				owner.mu.Lock()
				// A watcher can become ready after Stop. Failed publication
				// leaves the pending input owned for the next eligible step.
				if leaseCtx.Err() == nil {
					_ = owner.flushIdleLocked()
				}
				owner.mu.Unlock()
			}
		}
	}()
	defer func() { stopLease(); <-leaseDone }()
	key, err := randomKey()
	if err != nil {
		cancel()
		return err
	}
	socket := kit.Socket()
	if socket == "" {
		cancel()
		return errors.New("Sessionbus socket path is unavailable")
	}
	owner.socket = socket
	hooks, err := host.ListenPrivate(socket, key)
	if err != nil {
		cancel()
		return err
	}
	mcpEndpoint, err := newLaneEndpoint(socket, key+"-mcp", owner.action)
	if err != nil {
		cancel()
		hooks.Close()
		return err
	}
	hookDone := make(chan struct{})
	defer func() {
		// Stop admission before closing endpoints or waiting on their cleanup.
		owner.mu.Lock()
		owner.closed = true
		owner.mu.Unlock()
		cancel()
		hooks.Close()
		<-hookDone
		mcpEndpoint.Close()
		owner.detach()
	}()
	go func() { owner.serveHooks(hooks); close(hookDone) }()

	if !nativeHasPrompt(plan.Args) {
		// AGY creates a conversation on the first native turn. Use its own
		// interactive startup prompt so the stock editor remains untouched.
		plan.Args = append([]string{"--prompt-interactive", "Initialize the Sessionbus peer listener for this conversation. Reply briefly when ready."}, plan.Args...)
	}
	command := exec.CommandContext(ctx, plan.Path, plan.Args...)
	command.Stdin, command.Stdout, command.Stderr = os.Stdin, os.Stdout, os.Stderr
	command.Env = append(plan.Env, hookEnv+"="+hooks.Path, endpointEnv+"="+mcpEndpoint.Path)
	return command.Run()
}

func interactivePlan(native string, args, env []string) (host.ExecPlan, bool, error) {
	projected := slices.Clone(args)
	for i := 0; i < len(projected); i++ {
		arg := projected[i]
		if arg == "--" {
			break
		}
		name, _, attached := strings.Cut(arg, "=")
		switch {
		case name == "--name":
			projected[i] = "--peer-name" + strings.TrimPrefix(arg, "--name")
		case name == "--resume":
			projected[i] = "--conversation" + strings.TrimPrefix(arg, "--resume")
		case arg == "-yolo" || arg == "--yolo":
			projected[i] = "--dangerously-skip-permissions"
		}
		if !attached && (name == "-g" || name == "--group" || name == "-n" ||
			name == "--name" || name == "--peer-name" || nativeTakesValue(name)) {
			i++
		}
	}
	plan, passthrough, err := host.ClassifiedInteractivePlan(native, projected, env, host.PeerIdentity{}, nativeTakesValue, nativePassthrough)
	if passthrough {
		plan.Args = args
	}
	return plan, passthrough, err
}

func nativeTakesValue(arg string) bool {
	return slices.Contains([]string{
		"--add-dir", "--agent", "--conversation", "--effort", "--input-format",
		"--json-schema", "--log-file", "--mode", "--model", "--output-format",
		"--print-timeout", "--project", "--settings", "-settings", "-i", "--prompt-interactive",
		"-r", "--resume",
	}, arg)
}

func nativePassthrough(arg string) bool {
	name, _, _ := strings.Cut(arg, "=")
	return slices.Contains([]string{
		"-h", "--help", "-v", "--version", "-p", "--print", "--prompt", "acp",
		"agent", "agents", "agentapi", "changelog", "help", "install", "mcp",
		"mic-serve", "models", "plugin", "plugins", "remote-control", "update",
	}, name)
}

func nativeHasPrompt(args []string) bool {
	for i := 0; i < len(args); i++ {
		name, _, _ := strings.Cut(args[i], "=")
		if name == "-i" || name == "--prompt-interactive" {
			return true
		}
		if args[i] == "--" {
			return i+1 < len(args)
		}
		if !strings.HasPrefix(args[i], "-") {
			return true
		}
		if nativeTakesValue(args[i]) {
			i++
		}
	}
	return false
}

func nativeConversation(args []string) string {
	for i := 0; i < len(args); i++ {
		name, value, attached := strings.Cut(args[i], "=")
		if name == "--" {
			break
		}
		if !attached && nativeTakesValue(name) && i+1 < len(args) {
			i++
			value = args[i]
		}
		if (name == "--conversation" || name == "--resume" || name == "-r") && nativeID.MatchString(value) {
			return value
		}
	}
	return ""
}

func environmentValue(env []string, key string) string {
	for _, item := range env {
		if name, value, _ := strings.Cut(item, "="); name == key {
			return value
		}
	}
	return ""
}

func (o *interactiveOwner) serveHooks(listener net.Listener) {
	for {
		c, err := listener.Accept()
		if err != nil {
			return
		}
		c.SetDeadline(time.Now().Add(4 * time.Second))
		var request hookRequest
		if json.NewDecoder(io.LimitReader(c, maxACPFrame)).Decode(&request) == nil {
			_ = json.NewEncoder(c).Encode(o.hook(request))
		}
		_ = c.Close()
	}
}

func (o *interactiveOwner) hook(req hookRequest) map[string]any {
	output := map[string]any{}
	id := req.Input.ConversationID
	if !nativeID.MatchString(id) {
		return output
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || (o.expectedID != "" && o.expectedID != id) || (o.id != "" && o.id != id) {
		// A process-scoped plugin may also see a native child conversation.
		// A different UUID cannot inherit the bound peer's inbox.
		return output
	}
	switch req.Event {
	case "SessionStart", "PreInvocation", "PostInvocation", "Stop":
	default:
		return output
	}
	if o.peer == nil {
		lock, err := host.AcquireSessionLock(o.socket, "agy", id)
		if err != nil {
			fmt.Fprintln(os.Stderr, "AGY native conversation ownership:", err)
			return output
		}
		name := o.name
		if name == "" {
			name = Product + "-" + id[:8]
		}
		peer, err := kit.ConnectPeerContext(o.ctx, kit.PeerIdentity{
			Protocol: 1, Product: Product, SessionID: id, Name: name, Groups: o.groups,
			Info: map[string]any{"cwd": o.cwd},
		}, o.deliver)
		if err != nil {
			_ = lock.Close()
			fmt.Fprintln(os.Stderr, "AGY Sessionbus attachment:", err)
			return output
		}
		o.id, o.peer, o.lock = id, peer, lock
	}
	if req.Event == "SessionStart" {
		return output
	}
	if req.Event == "Stop" {
		o.busy = false
		if err := o.flushIdleLocked(); err != nil {
			fmt.Fprintln(os.Stderr, "AGY Sessionbus mailbox:", err)
		}
		return output
	}

	o.busy = true
	var steps []map[string]any
	if len(o.queue) != 0 {
		steps = append(steps, map[string]any{"userMessage": strings.Join(o.queue, "\n\n")})
		o.queue, o.queuedBytes = nil, 0
	}
	if req.Event == "PreInvocation" && !o.readyLocked() && !time.Now().Before(o.retryAt) {
		if setup := o.armLocked(); setup != "" {
			steps = append(steps, map[string]any{
				"systemMessage": map[string]string{"systemMessage": setup},
			})
		}
	}
	if len(steps) != 0 {
		output["injectSteps"] = steps
		if req.Event == "PostInvocation" {
			output["terminationBehavior"] = "force_continue"
		}
	}
	return output
}

func (o *interactiveOwner) flushIdleLocked() error {
	if o.closed || o.busy || len(o.queue) == 0 || !o.readyLocked() {
		return nil
	}
	return o.commitMailboxLocked("")
}

func (o *interactiveOwner) readyLocked() bool {
	if o.lease == nil {
		return false
	}
	stat, err := os.Stat(filepath.Join(o.lease.path, "ready"))
	return err == nil && time.Since(stat.ModTime()) < heartbeatTimeout
}

func (o *interactiveOwner) armLocked() string {
	if o.lease != nil {
		// Only an unready, uncommitted lease can reach rearm. Retire it
		// before publishing a new path, including when native starts it late.
		if err := os.RemoveAll(o.lease.path); err != nil {
			fmt.Fprintln(os.Stderr, "AGY Sessionbus listener cleanup:", err)
			return ""
		}
		o.lease = nil
	}
	path, err := os.MkdirTemp(o.directory, "watch-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "AGY Sessionbus listener:", err)
		return ""
	}
	now := time.Now()
	o.lease = &watchLease{path: path}
	o.retryAt = now.Add(armTimeout)
	command := strings.Join([]string{shellQuote(o.executable), "__watch", shellQuote(path), shellQuote(o.id)}, " ")
	return "Start the Sessionbus listener now with one run_command call. Set CommandLine to " +
		command + ", Blocking to false, WaitMsBeforeAsync to 500, and IsDaemon to true. " +
		"Then continue the current task. When the listener exits with a Sessionbus envelope, " +
		"the next invocation will supply the command for its replacement."
}

func (o *interactiveOwner) deliver(ctx context.Context, _ kit.PeerIdentity, req kit.DeliveryRequest) (kit.DeliveryReceipt, error) {
	text, err := host.RenderNativeMessage(req)
	if err != nil {
		return kit.DeliveryReceipt{Disposition: "rejected", Reason: "invalid_input"}, nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return kit.DeliveryReceipt{}, err
	}
	if o.closed {
		return kit.DeliveryReceipt{Disposition: "rejected", Reason: "closing"}, nil
	}
	if len(o.queue) >= maxPeerMessages || len(text) > maxPeerBytes-o.queuedBytes {
		return kit.DeliveryReceipt{Disposition: "rejected", Reason: "queue_full"}, nil
	}
	if !o.busy {
		if !o.readyLocked() {
			return kit.DeliveryReceipt{Disposition: "rejected", Reason: "native_wake_not_ready"}, nil
		}
		if err := o.commitMailboxLocked(text); err != nil {
			return kit.DeliveryReceipt{}, err
		}
		return kit.DeliveryReceipt{Disposition: "written"}, nil
	}
	o.queue = append(o.queue, text)
	o.queuedBytes += len(text)
	return kit.DeliveryReceipt{Disposition: "queued_for_next_turn"}, nil
}

func (o *interactiveOwner) commitMailboxLocked(text string) error {
	batch := o.queue
	if text != "" {
		batch = append(batch, text)
	}
	if len(batch) == 0 {
		return nil
	}
	if err := writeMailbox(o.lease.path, strings.Join(batch, "\n\n")); err != nil {
		return err
	}
	o.lease, o.queue, o.queuedBytes = nil, nil, 0
	o.retryAt = time.Time{}
	return nil
}

func (o *interactiveOwner) action(ctx context.Context, action string, arguments json.RawMessage) (json.RawMessage, error) {
	o.mu.Lock()
	peer, closed := o.peer, o.closed
	o.mu.Unlock()
	if closed || peer == nil {
		return nil, errors.New("AGY peer has not bound a native conversation")
	}
	bound, err := mcp.BindTransferPaths(action, arguments, o.cwd)
	if err != nil {
		return nil, err
	}
	return peer.Caller.Action(ctx, action, bound)
}

func (o *interactiveOwner) detach() {
	o.mu.Lock()
	peer, lock := o.peer, o.lock
	o.mu.Unlock()
	if peer != nil {
		peer.Shutdown()
		<-peer.Closed()
	}
	if lock != nil {
		_ = lock.Close()
	}
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\\''") + "'"
}

func RunHook(event string, input io.Reader, output io.Writer) error {
	if path := os.Getenv(hookEnv); path != "" {
		var request hookRequest
		request.Event = event
		if json.NewDecoder(io.LimitReader(input, maxACPFrame)).Decode(&request.Input) == nil {
			conn, err := net.DialTimeout("unix", path, time.Second)
			if err == nil {
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(4 * time.Second))
				var response map[string]any
				if json.NewEncoder(conn).Encode(request) == nil && json.NewDecoder(io.LimitReader(conn, 8*maxACPFrame)).Decode(&response) == nil {
					return json.NewEncoder(output).Encode(response)
				}
			}
		}
	}
	return json.NewEncoder(output).Encode(map[string]any{})
}

func RunMCP(ctx context.Context, input io.ReadCloser, output io.Writer) error {
	if endpoint := os.Getenv(endpointEnv); endpoint != "" {
		return forwardMCP(ctx, endpoint, input, output)
	}
	return mcp.ServeInactiveSessionbus(input, output)
}
