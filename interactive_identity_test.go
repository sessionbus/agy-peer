// SPDX-License-Identifier: MIT

package agy

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	kit "github.com/antst/sessionbus/bus/sdk/go"
	"github.com/sessionbus/peer-common/host"
)

const nextConversation = "1b9f4cac-f977-46c0-aac5-5150140ebe64"

func TestInteractiveIdentityRehelloAndReplace(t *testing.T) {
	socket, hellos := testIdentitySocket(t)
	o := &interactiveOwner{
		ctx: t.Context(), socket: socket, directory: t.TempDir(), cwd: "/work", groups: []string{"test-group"},
	}
	t.Cleanup(o.detach)
	status := func(id string, title *string) {
		t.Helper()
		if err := publishNativeStatus(o.directory, nativeStatus{ConversationID: &id, Title: title}); err != nil {
			t.Fatal(err)
		}
		o.mu.Lock()
		defer o.mu.Unlock()
		o.observeStatusLocked()
	}
	assertHello := func(id, name string) {
		t.Helper()
		select {
		case hello := <-hellos:
			if hello.SessionID != id || hello.Name != name || len(hello.Groups) != 1 || hello.Groups[0] != "test-group" {
				t.Fatalf("unexpected hello: %+v", hello)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("hello was never sent")
		}
	}
	status("", nil)
	if o.id != "" || o.status.ConversationID != nil {
		t.Fatal("a pre-conversation callback established ownership")
	}
	status(testConversation, nil)
	acknowledgedHook(o, hookRequest{Event: "SessionStart", Input: hookInput{ConversationID: testConversation}})
	if o.peer != nil {
		t.Fatal("an idle startup hook advertised a peer before its first invocation")
	}
	acknowledgedHook(o, hookRequest{Event: "PreInvocation", Input: hookInput{ConversationID: testConversation}})
	assertHello(testConversation, "")
	select {
	case <-o.peer.Ready():
	case <-time.After(2 * time.Second):
		t.Fatal("test peer did not acknowledge hello")
	}
	name := "Native title"
	status(testConversation, &name)
	assertHello(testConversation, name)
	status(testConversation, nil)
	if o.title != name {
		t.Fatal("an omitted title erased the last reported native title")
	}
	long := strings.Repeat("title", 30)
	status(testConversation, &long)
	assertHello(testConversation, "")
	status(testConversation, &name)
	assertHello(testConversation, name)
	o.queue, o.queuedBytes = []string{"original pending"}, len("original pending")
	originalIdentity := o.identityCtx
	status(nextConversation, nil)
	assertHello(nextConversation, "")
	if o.id != nextConversation || len(o.queue) != 0 || originalIdentity.Err() == nil {
		t.Fatal("switch carried old input or live operations into the successor")
	}
	if receipt, err := o.deliver(t.Context(), kit.PeerIdentity{SessionID: testConversation}, testLaneDelivery); err != nil ||
		receipt.Reason != "native_conversation_changed" {
		t.Fatalf("old delivery: %+v, %v", receipt, err)
	}
	_, err := o.action(t.Context(), "list", json.RawMessage(`{}`), json.RawMessage(`{"antigravity.google/root_conversation_id":"`+testConversation+`"}`))
	if err == nil || !strings.Contains(err.Error(), "outside the active") {
		t.Fatalf("old native MCP call: %v", err)
	}
	status(testConversation, &name)
	assertHello(testConversation, name)
	if len(o.queue) != 1 || o.queue[0] != "original pending" || len(o.parked) != 0 {
		t.Fatalf("returning to the original conversation did not restore its queue: %v", o.queue)
	}
	status("", nil)
	if o.peer != nil || len(o.parked) != 1 {
		t.Fatal("clear did not retire the old peer and keep its unattempted input")
	}
	status(nextConversation, nil)
	assertHello(nextConversation, "")
}

func TestInteractiveSetupFailureRollsBackWithoutStoppingGuard(t *testing.T) {
	socket, hellos := testIdentitySocket(t)
	t.Setenv(host.LocalKeyEnv, "invalid-local-key-fixture")
	child, parent, err := guardSocketPair()
	if err != nil {
		t.Fatal(err)
	}
	control, err := unixFileConn(child)
	_ = child.Close()
	if err != nil {
		_ = parent.Close()
		t.Fatal(err)
	}
	guard := &launchGuard{control: parent}
	stopped, reaped, released := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go guardLocks(control, nil, stopped, reaped, released)
	t.Cleanup(func() {
		close(reaped)
		guard.stop()
		_ = control.Close()
		<-released
	})
	o := &interactiveOwner{
		ctx: t.Context(), socket: socket, directory: t.TempDir(), guard: guard,
	}
	t.Cleanup(o.detach)
	if err := o.bindLocked(testConversation); err == nil || !strings.Contains(err.Error(), "local key transport") {
		t.Fatalf("expected the SDK's synchronous configuration error, got %v", err)
	}
	select {
	case <-stopped:
		t.Fatal("peer setup failure stopped the native guard")
	default:
	}
	lock, err := host.AcquireSessionLock(socket, "agy", testConversation)
	if err != nil {
		t.Fatalf("the abandoned native lock survived rollback: %v", err)
	}
	_ = lock.Close()
	if err := o.bindLocked(testConversation); err != nil {
		t.Fatalf("the next setup could not retry: %v", err)
	}
	select {
	case hello := <-hellos:
		if hello.SessionID != testConversation {
			t.Fatalf("retry bound a different conversation: %+v", hello)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("retry did not reach the originally selected daemon socket")
	}
}

func TestInteractiveConflictCannotAdoptAnotherNativeOwner(t *testing.T) {
	socket, hellos := testIdentitySocket(t)
	o := &interactiveOwner{ctx: t.Context(), socket: socket, directory: t.TempDir()}
	t.Cleanup(o.detach)
	oldLock, err := host.AcquireSessionLock(socket, "agy", nextConversation)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = oldLock.Close() })
	if err := o.bindLocked(testConversation); err != nil {
		t.Fatal(err)
	}
	select {
	case <-hellos:
	case <-time.After(2 * time.Second):
		t.Fatal("initial peer did not connect")
	}
	id := nextConversation
	if err := publishNativeStatus(o.directory, nativeStatus{ConversationID: &id}); err != nil {
		t.Fatal(err)
	}
	o.observeStatusLocked()
	if o.peer != nil || o.id != "" {
		t.Fatal("an unavailable target left a stale registration active")
	}
}

func testIdentitySocket(t *testing.T) (string, <-chan kit.PeerIdentity) {
	t.Helper()
	dir, err := os.MkdirTemp("", "agy-identity-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "bus.sock")
	t.Setenv(host.SocketEnv, path)
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	hellos := make(chan kit.PeerIdentity, 16)
	go func() {
		for {
			c, err := listener.Accept()
			if err != nil {
				return
			}
			go serveIdentityTest(c, hellos)
		}
	}()
	return path, hellos
}

func serveIdentityTest(c net.Conn, hellos chan<- kit.PeerIdentity) {
	defer c.Close()
	dec, enc := json.NewDecoder(c), json.NewEncoder(c)
	for {
		var req struct {
			ID     json.RawMessage
			Method string
			Params kit.PeerIdentity
		}
		if err := dec.Decode(&req); err != nil || req.Method != "session.hello" {
			return
		}
		if err := enc.Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{}}); err != nil {
			return
		}
		hellos <- req.Params
	}
}

func TestStatuslineRunsIdentityCallbackWithDefaultDisplayDisabled(t *testing.T) {
	dir := t.TempDir()
	if _, err := managedToolSettings([]string{`--settings={"statusLine":false}`}, dir); err != nil {
		t.Fatal(err)
	}
	if err := configureStatusline(dir, "/installed/agy-peer", filepath.Join(dir, "missing-user-config")); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(dir, "settings.json"))
	var settings struct {
		StatusLine struct {
			Enabled bool
			Stack   *bool `json:"stack_with_default"`
			Command string
		}
	}
	if err != nil || json.Unmarshal(body, &settings) != nil || !settings.StatusLine.Enabled ||
		settings.StatusLine.Stack == nil || *settings.StatusLine.Stack ||
		!strings.Contains(settings.StatusLine.Command, "__statusline") {
		t.Fatalf("disabled statusline was projected incorrectly: %s (%v)", body, err)
	}
}

func TestStatuslinePublishesOnlyNewerValidIdentity(t *testing.T) {
	dir := t.TempDir()
	id, later := testConversation, nextConversation
	validBody := strings.NewReader(`{"conversation_id":"` + later + `","conversation_title":"Latest","agent_state":"tool_use"}`)
	if err := RunStatusline(t.Context(), dir, validBody, os.Stdout); err != nil {
		t.Fatal(err)
	}
	if err := publishNativeStatus(dir, nativeStatus{ConversationID: &id}); err != nil {
		t.Fatal(err)
	}
	if err := RunStatusline(context.Background(), dir, strings.NewReader(`{"other_data":"ignored"}`), os.Stdout); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(dir, statusFilename))
	var status nativeStatus
	if err != nil || json.Unmarshal(body, &status) != nil || !status.valid() || *status.ConversationID != later ||
		status.ObservedAt <= 0 || status.Title == nil || *status.Title != "Latest" || status.AgentState != "tool_use" {
		t.Fatalf("stale or invalid callback won: %s (%v)", body, err)
	}
}

func TestNativeIdleRecoversMissedStopWithCurrentPhaseEvidence(t *testing.T) {
	dir := t.TempDir()
	path := t.TempDir()
	o := &interactiveOwner{
		ctx: t.Context(), directory: dir, id: testConversation, peer: &kit.Peer{},
		busy: true, invokedAt: 100, lease: &watchLease{path: path},
		queue: []string{"owned-before-interrupt"}, queuedBytes: len("owned-before-interrupt"),
	}
	if err := os.WriteFile(filepath.Join(path, "ready"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	observe := func(state string, stamp int64) {
		t.Helper()
		if err := publishNativeStatus(dir, nativeStatus{
			ConversationID: &o.id, AgentState: state, ObservedAt: stamp,
		}); err != nil {
			t.Fatal(err)
		}
		o.observeStatusLocked()
		if err := o.flushIdleLocked(); err != nil {
			t.Fatal(err)
		}
	}

	observe("working", 99)
	observe("idle", 101)
	if !o.busy || o.workedAt != 0 {
		t.Fatal("an idle without current work released the pending input")
	}
	observe("tool_use", 102)
	observe("reviewing", 104)
	observe("idle", 103)
	if !o.busy || len(o.queue) != 1 {
		t.Fatal("a pending review or stale idle released the pending input")
	}

	observe("idle", 105)
	delivery := filepath.Join(path, "delivery")
	if body, err := os.ReadFile(delivery); err != nil || string(body) != "owned-before-interrupt" ||
		o.busy || len(o.queue) != 0 {
		t.Fatalf("current idle did not release the retained input once: %q, %v", body, err)
	}
	if err := os.Remove(delivery); err != nil {
		t.Fatal(err)
	}
	if err := o.flushIdleLocked(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(delivery); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the same observed phase replayed its delivery: %v", err)
	}

	o.queue, o.queuedBytes = []string{"next-input"}, len("next-input")
	input := hookInput{ConversationID: o.id}
	out, claim := o.hook(hookRequest{Event: "PostInvocation", Input: input})
	if o.busy || len(out) != 0 || claim != nil {
		t.Fatal("a late post hook restarted the recovered phase")
	}
	out, claim = o.hook(hookRequest{Event: "PostInvocation", Input: input})
	if !o.busy || claim == nil || !strings.Contains(encodeHook(t, out), "next-input") {
		t.Fatal("idle recovery disabled the later missed-Pre fallback")
	}
	o.finishHook(claim, true)
	o.queue, o.queuedBytes = []string{"later-input"}, len("later-input")
	out, claim = o.hook(hookRequest{Event: "PreInvocation", Input: input})
	if !o.busy || o.workedAt != 0 || claim == nil || !strings.Contains(encodeHook(t, out), "later-input") {
		t.Fatal("the next invocation could not accept its retained input")
	}
	o.finishHook(claim, true)
}
