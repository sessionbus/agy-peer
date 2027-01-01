// SPDX-License-Identifier: MIT

package agy

import (
	"context"
	"encoding/json"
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

func TestInteractiveLaunchNameSurvivesFirstNativeTitle(t *testing.T) {
	for _, test := range []struct {
		name, title string
		delay       bool
	}{
		{"initial", "Generated title", false},
		{"delayed", "Generated title", true},
		{"initial long title", strings.Repeat("x", 129), false},
		{"delayed long title", strings.Repeat("x", 129), true},
	} {
		t.Run(test.name, func(t *testing.T) {
			socket, hellos := testIdentitySocket(t)
			owner := &interactiveOwner{
				ctx: t.Context(), socket: socket, directory: t.TempDir(), name: "Requested launch name",
				cwd: "/work", groups: []string{"test-group"},
			}
			t.Cleanup(owner.detach)
			status := func(id string, title *string) {
				t.Helper()
				if err := publishNativeStatus(owner.directory, nativeStatus{ConversationID: &id, Title: title}); err != nil {
					t.Fatal(err)
				}
				owner.mu.Lock()
				defer owner.mu.Unlock()
				owner.observeStatusLocked()
			}
			hello := func(id, name string) {
				t.Helper()
				select {
				case got := <-hellos:
					if got.SessionID != id || got.Name != name {
						t.Fatalf("got hello %s %q, want %s %q", got.SessionID, got.Name, id, name)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("hello did not arrive")
				}
			}
			firstTitle := test.title
			if test.delay {
				status(testConversation, nil)
			} else {
				status(testConversation, &firstTitle)
			}
			acknowledgedHook(owner, hookRequest{Event: "PreInvocation", Input: hookInput{ConversationID: testConversation}})
			hello(testConversation, owner.name)
			select {
			case <-owner.peer.Ready():
			case <-time.After(2 * time.Second):
				t.Fatal("test peer did not acknowledge hello")
			}
			blank := " "
			status(testConversation, &blank)
			status(testConversation, &firstTitle)
			status(testConversation, &firstTitle)
			if owner.title != owner.name || owner.launchNativeTitle != firstTitle {
				t.Fatalf("first native title changed the launch name to %q", owner.title)
			}
			otherTitle := "Another conversation"
			status(nextConversation, &otherTitle)
			hello(nextConversation, otherTitle)
			status(testConversation, &firstTitle)
			hello(testConversation, owner.name)
			renamed := "Manually renamed"
			status(testConversation, &renamed)
			hello(testConversation, renamed)
			secondRename := "Renamed again"
			status(testConversation, &secondRename)
			hello(testConversation, secondRename)
		})
	}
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
	validBody := strings.NewReader(`{"conversation_id":"` + later + `","conversation_title":"Latest"}`)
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
		status.ObservedAt <= 0 || status.Title == nil || *status.Title != "Latest" {
		t.Fatalf("stale or invalid callback won: %s (%v)", body, err)
	}
}

func TestInteractiveFirstRenameOfExplicitlyResumedUntitledConversation(t *testing.T) {
	for _, readyBeforeBind := range []bool{false, true} {
		name := "after bind"
		if readyBeforeBind {
			name = "before bind"
		}
		t.Run(name, func(t *testing.T) {
			socket, hellos := testIdentitySocket(t)
			owner := &interactiveOwner{
				ctx: t.Context(), socket: socket, directory: t.TempDir(), name: "Requested launch name",
				cwd: "/work", groups: []string{"test-group"}, expectedID: testConversation,
			}
			t.Cleanup(owner.detach)
			status := func(title *string) {
				t.Helper()
				id := testConversation
				if err := publishNativeStatus(owner.directory, nativeStatus{ConversationID: &id, Title: title}); err != nil {
					t.Fatal(err)
				}
				owner.mu.Lock()
				defer owner.mu.Unlock()
				owner.observeStatusLocked()
			}
			if readyBeforeBind {
				status(nil)
			}
			acknowledgedHook(owner, hookRequest{Event: "PreInvocation", Input: hookInput{ConversationID: testConversation}})
			readHello := func(want string) {
				t.Helper()
				select {
				case got := <-hellos:
					if got.SessionID != testConversation || got.Name != want {
						t.Fatalf("hello = %s/%q, want %s/%q", got.SessionID, got.Name, testConversation, want)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("hello did not arrive")
				}
			}
			readHello(owner.name)
			select {
			case <-owner.peer.Ready():
			case <-time.After(2 * time.Second):
				t.Fatal("test peer did not acknowledge hello")
			}
			if !readyBeforeBind {
				if owner.launchTitleObserved {
					t.Fatal("unobserved native status established a baseline")
				}
				status(nil)
			}
			if !owner.launchTitleObserved || owner.launchNativeTitle != "" {
				t.Fatal("saved untitled conversation did not establish its empty baseline")
			}
			firstRename := "First native rename"
			status(&firstRename)
			readHello(firstRename)
			status(nil)
			if owner.title != firstRename {
				t.Fatalf("omitted title cleared the renamed peer: %q", owner.title)
			}
		})
	}
}
