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

type hookReply struct {
	Output   map[string]any
	Delivery bool `json:",omitempty"`
}

type hookDelivery struct {
	count int
	bytes int
}

type watchLease struct {
	path string
}

type interactiveOwner struct {
	ctx                              context.Context
	executable, directory, cwd, name string
	socket, expectedID               string
	groups                           []string

	mu                  sync.Mutex
	lock                *host.SessionLock
	id                  string
	peer                *kit.Peer
	guard               *launchGuard
	lease               *watchLease
	busy, closed        bool
	queue               []string
	queuedBytes         int
	hookDelivery        *hookDelivery
	retryAt             time.Time
	wakeUntil           time.Time
	status              nativeStatus
	attached            bool
	switched            bool
	title               string
	launchNamedID       string
	launchNativeTitle   string
	launchTitleObserved bool
	launchResumed       bool
	identityCtx         context.Context
	stopIdentity        context.CancelFunc
	retiring            sync.WaitGroup
	parked              map[string]pendingInput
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
	owned, err := inspectGuardedDirectoryIn(cache, directory)
	if err != nil {
		return err
	}
	anchor, err := owned.open()
	if err != nil {
		return err
	}
	defer anchor.Close()
	defer owned.remove(anchor)
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	plan.Args, err = managedToolSettings(plan.Args, directory, watcherPermission(self, directory))
	if err != nil {
		return err
	}
	if err := configureStatusline(directory, self, filepath.Join(home, ".gemini", "antigravity-cli", "settings.json")); err != nil {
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
					owner.observeStatusLocked()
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
	if owner.expectedID != "" {
		owner.lock, err = host.AcquireSessionLock(socket, "agy", owner.expectedID)
		if err != nil {
			return fmt.Errorf("AGY native conversation ownership: %w", err)
		}
	}
	defer owner.detach()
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
	}()
	go func() { owner.serveHooks(hooks); close(hookDone) }()

	if !nativeHasPrompt(plan.Args) {
		// AGY creates a conversation on the first native turn. Use its own
		// interactive startup prompt so the stock editor remains untouched.
		plan.Args = append([]string{"--prompt-interactive", "Initialize the Sessionbus peer listener for this conversation. Reply briefly when ready."}, plan.Args...)
	}
	command, guard, err := guardedCommand(self, plan.Path, plan.Args, owner.lock != nil, &owned, hooks.Path, mcpEndpoint.Path)
	if err != nil {
		return err
	}
	defer guard.close()
	if owner.lock != nil {
		command.ExtraFiles = append(command.ExtraFiles, owner.lock.File())
	}
	owner.mu.Lock()
	owner.guard = guard
	owner.mu.Unlock()
	command.Stdin, command.Stdout, command.Stderr = os.Stdin, os.Stdout, os.Stderr
	command.Env = append(plan.Env, hookEnv+"="+hooks.Path, endpointEnv+"="+mcpEndpoint.Path)
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := command.Start(); err != nil {
		return err
	}
	_ = guard.child.Close()
	stop := context.AfterFunc(ctx, guard.stop)
	defer stop()
	return command.Wait()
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
		return plan, true, err
	}
	if err != nil {
		return plan, false, err
	}
	for i, entry := range plan.Env {
		value, ok := strings.CutPrefix(entry, host.GroupsEnv+"=")
		if !ok {
			continue
		}
		var groups []string
		if err := json.Unmarshal([]byte(value), &groups); err != nil {
			return host.ExecPlan{}, false, err
		}
		split := make([]string, 0, len(groups))
		seen := make(map[string]bool)
		for _, group := range groups {
			for _, part := range strings.Split(group, ",") {
				if strings.TrimSpace(part) == "" {
					return host.ExecPlan{}, false, errors.New("-g/--group contains an empty group")
				}
				if !seen[part] {
					split = append(split, part)
					seen[part] = true
				}
			}
		}
		encoded, _ := json.Marshal(split)
		plan.Env[i] = host.GroupsEnv + "=" + string(encoded)
		break
	}
	return plan, false, nil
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
		"agent", "agents", "agentapi", "agentview", "changelog", "conversations", "help", "install", "mcp",
		"mic-serve", "models", "plugin", "plugins", "remote-control", "server", "update", "usage",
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
	var id string
	for i := 0; i < len(args); i++ {
		name, value, attached := strings.Cut(args[i], "=")
		if name == "--" {
			break
		}
		if !attached && nativeTakesValue(name) && i+1 < len(args) {
			i++
			value = args[i]
		}
		if name == "--conversation" || name == "--resume" || name == "-r" {
			id = value
		}
	}
	if nativeID.MatchString(id) {
		return id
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
		o.serveHook(c)
	}
}

func (o *interactiveOwner) serveHook(c net.Conn) {
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(4 * time.Second))
	var request hookRequest
	if json.NewDecoder(io.LimitReader(c, maxACPFrame)).Decode(&request) != nil {
		return
	}
	output, delivery := o.hook(request)
	bytes, err := json.Marshal(hookReply{Output: output, Delivery: delivery != nil})
	if err != nil {
		o.finishHook(delivery, false)
		return
	}
	n, _ := c.Write(bytes)
	attempted := n == len(bytes)
	if delivery != nil && attempted {
		var result string
		if json.NewDecoder(io.LimitReader(c, 64)).Decode(&result) == nil && result == "not_written" {
			attempted = false
		}
	}
	// An incomplete JSON object cannot reach native stdout. Once the helper
	// has a complete response, loss of its confirmation is uncertain.
	o.finishHook(delivery, attempted)
}

func (o *interactiveOwner) hook(req hookRequest) (map[string]any, *hookDelivery) {
	output := map[string]any{}
	id := req.Input.ConversationID
	if !nativeID.MatchString(id) {
		return output, nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.observeStatusLocked()
	if o.closed {
		return output, nil
	}
	if req.Event == "PreInvocation" && !o.attached && o.expectedID != "" && o.expectedID != id &&
		o.status.ConversationID != nil && *o.status.ConversationID == id {
		// Native can fall back to a new conversation after a failed resume.
		// Stop only a turn for the UUID the stock terminal currently reports.
		output["terminationBehavior"] = "terminate"
		output["injectSteps"] = []map[string]any{{"errorMessage": map[string]string{
			"userMessage": fmt.Sprintf("AGY opened conversation %s instead of the requested %s. Use /resume to select the original conversation or quit and relaunch with its ID.", id, o.expectedID),
		}}}
		return output, nil
	}
	if (o.expectedID != "" && o.expectedID != id) || (o.id != "" && o.id != id) ||
		(o.status.ConversationID != nil && *o.status.ConversationID != id) {
		// A process-scoped plugin may also see a native child conversation.
		// A different UUID cannot inherit the bound peer's inbox.
		return output, nil
	}
	switch req.Event {
	case "SessionStart", "PreInvocation", "PostInvocation", "Stop":
	default:
		return output, nil
	}
	if req.Event == "SessionStart" {
		return output, nil
	}
	if o.peer == nil {
		if err := o.bindLocked(id); err != nil {
			fmt.Fprintln(os.Stderr, "AGY Sessionbus attachment:", err)
			return output, nil
		}
	}
	if req.Event == "Stop" {
		o.busy = false
		if err := o.flushIdleLocked(); err != nil {
			fmt.Fprintln(os.Stderr, "AGY Sessionbus mailbox:", err)
		}
		return output, nil
	}

	o.busy = true
	o.wakeUntil = time.Time{}
	var steps []map[string]any
	var delivery *hookDelivery
	if len(o.queue) != 0 && o.hookDelivery == nil {
		steps = append(steps, map[string]any{"userMessage": strings.Join(o.queue, "\n\n")})
		delivery = &hookDelivery{count: len(o.queue), bytes: o.queuedBytes}
		o.hookDelivery = delivery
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
	return output, delivery
}

func (o *interactiveOwner) finishHook(delivery *hookDelivery, attempted bool) {
	if delivery == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.hookDelivery != delivery {
		return
	}
	o.hookDelivery = nil
	if attempted {
		clear(o.queue[:delivery.count])
		o.queue = o.queue[delivery.count:]
		o.queuedBytes -= delivery.bytes
	}
	o.observeStatusLocked()
	if err := o.flushIdleLocked(); err != nil {
		fmt.Fprintln(os.Stderr, "AGY Sessionbus mailbox:", err)
	}
}

func (o *interactiveOwner) flushIdleLocked() error {
	if !o.isCurrentLocked() || o.busy || o.hookDelivery != nil || len(o.queue) == 0 || !o.readyLocked() {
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
	key, err := randomKey()
	if err != nil {
		fmt.Fprintln(os.Stderr, "AGY Sessionbus listener:", err)
		return ""
	}
	path := filepath.Join(o.directory, "watch-"+key)
	err = os.Mkdir(path, 0700)
	if err != nil {
		fmt.Fprintln(os.Stderr, "AGY Sessionbus listener:", err)
		return ""
	}
	now := time.Now()
	o.lease = &watchLease{path: path}
	o.retryAt = now.Add(armTimeout)
	if err := publishLaunchFile(path, watcherOwnerFilename, o.id); err != nil {
		_ = os.RemoveAll(path)
		o.lease = nil
		fmt.Fprintln(os.Stderr, "AGY Sessionbus listener:", err)
		return ""
	}
	command := watcherCommand(o.executable, o.directory, filepath.Base(path))
	return "Start the Sessionbus listener now with one run_command call. Set CommandLine to " +
		command + ", Blocking to false, WaitMsBeforeAsync to 500, and IsDaemon to true. " +
		"Then continue the current task. When the listener exits with a Sessionbus envelope, " +
		"the next invocation will supply the command for its replacement."
}

func (o *interactiveOwner) deliver(ctx context.Context, recipient kit.PeerIdentity, req kit.DeliveryRequest) (kit.DeliveryReceipt, error) {
	text, err := host.RenderNativeMessage(req)
	if err != nil {
		return kit.DeliveryReceipt{Disposition: "rejected", Reason: "invalid_input"}, nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.observeStatusLocked()
	if err := ctx.Err(); err != nil {
		return kit.DeliveryReceipt{}, err
	}
	if o.closed {
		return kit.DeliveryReceipt{Disposition: "rejected", Reason: "closing"}, nil
	}
	if recipient.SessionID != o.id || !o.isCurrentLocked() {
		return kit.DeliveryReceipt{Disposition: "rejected", Reason: "native_conversation_changed"}, nil
	}
	count, bytes := o.pendingSizeLocked()
	if count >= maxPeerMessages || len(text) > maxPeerBytes-bytes {
		return kit.DeliveryReceipt{Disposition: "rejected", Reason: "queue_full"}, nil
	}
	if !o.busy && !time.Now().Before(o.wakeUntil) {
		if !o.readyLocked() {
			return kit.DeliveryReceipt{Disposition: "rejected", Reason: "native_wake_not_ready"}, nil
		}
		if o.hookDelivery == nil {
			if err := o.commitMailboxLocked(text); err != nil {
				return kit.DeliveryReceipt{}, err
			}
			return kit.DeliveryReceipt{Disposition: "written"}, nil
		}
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
	o.wakeUntil = time.Now().Add(armTimeout)
	return nil
}

func (o *interactiveOwner) action(ctx context.Context, action string, arguments, meta json.RawMessage) (json.RawMessage, error) {
	var native struct {
		ConversationID string `json:"antigravity.google/root_conversation_id"`
	}
	if len(meta) != 0 && json.Unmarshal(meta, &native) != nil {
		return nil, errors.New("invalid AGY MCP call metadata")
	}
	o.mu.Lock()
	o.observeStatusLocked()
	peer, identity := o.peer, o.identityCtx
	current := peer != nil && o.isCurrentLocked() &&
		(native.ConversationID == o.id || (native.ConversationID == "" && !o.switched))
	o.mu.Unlock()
	if !current {
		return nil, errors.New("AGY MCP call is outside the active native conversation")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(identity, cancel)
	defer stop()
	if err := identity.Err(); err != nil {
		return nil, err
	}
	bound, err := mcp.BindTransferPaths(action, arguments, o.cwd)
	if err != nil {
		return nil, err
	}
	return peer.Caller.Action(ctx, action, bound)
}

func (o *interactiveOwner) detach() {
	o.mu.Lock()
	o.closed = true
	o.retireLocked()
	o.mu.Unlock()
	o.retiring.Wait()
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
				var response hookReply
				if json.NewEncoder(conn).Encode(request) == nil && json.NewDecoder(io.LimitReader(conn, 8*maxACPFrame)).Decode(&response) == nil {
					return emitHookReply(response, conn, output)
				}
			}
		}
	}
	return json.NewEncoder(output).Encode(map[string]any{})
}

func emitHookReply(reply hookReply, owner io.Writer, output io.Writer) error {
	body, err := json.Marshal(reply.Output)
	n := 0
	if err == nil {
		body = append(body, '\n')
		n, err = output.Write(body)
		if err == nil && n != len(body) {
			err = io.ErrShortWrite
		}
	}
	if reply.Delivery {
		result := "attempted"
		if n == 0 {
			result = "not_written"
		}
		// A failed confirmation does not invalidate already written stdout.
		_ = json.NewEncoder(owner).Encode(result)
	}
	return err
}

func RunMCP(ctx context.Context, input io.ReadCloser, output io.Writer) error {
	if endpoint := os.Getenv(endpointEnv); endpoint != "" {
		return forwardMCP(ctx, endpoint, input, output)
	}
	return mcp.ServeInactiveSessionbus(input, output)
}
