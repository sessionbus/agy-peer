// SPDX-License-Identifier: MIT

package agy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	kit "github.com/antst/sessionbus/bus/sdk/go"
)

const testConversation = "0a7aae25-c55e-4a0f-88c0-5c2a6c603923"

func TestRetiredWatcherCommandCannotClaimReplacement(t *testing.T) {
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", testConversation)
	o := &interactiveOwner{
		ctx: t.Context(), directory: t.TempDir(), id: testConversation,
		peer: &kit.Peer{}, executable: "/test/agy-peer",
	}
	writeOwner(t, o.directory)
	if o.armLocked() == "" {
		t.Fatal("first arm failed")
	}
	old := filepath.Base(o.lease.path)
	if o.armLocked() == "" {
		t.Fatal("replacement arm failed")
	}
	if err := RunLaunchWatcher(t.Context(), o.directory, old, &bytes.Buffer{}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retired watcher started with its old arm: %v", err)
	}
	if _, err := os.Stat(filepath.Join(o.lease.path, "claim")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retired watcher claimed its replacement: %v", err)
	}
}

func acknowledgedHook(o *interactiveOwner, request hookRequest) map[string]any {
	output, delivery := o.hook(request)
	o.finishHook(delivery, true)
	return output
}

func TestHookAndWatcherGiveEachDeliveryOneOwner(t *testing.T) {
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", testConversation)
	o := &interactiveOwner{ctx: t.Context(), directory: t.TempDir(), id: testConversation, peer: &kit.Peer{}, executable: "/test/agy-peer"}
	hook := func(event string) map[string]any {
		return acknowledgedHook(o, hookRequest{Event: event, Input: hookInput{ConversationID: testConversation}})
	}
	writeOwner(t, o.directory)
	if response := hook("PreInvocation"); !strings.Contains(encodeHook(t, response), "IsDaemon") {
		t.Fatalf("first model invocation did not arm its listener: %v", response)
	}
	first := o.lease.path
	var output bytes.Buffer
	done := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	go func() { done <- RunWatcher(ctx, first, testConversation, &output) }()
	waitReady(t, first)
	delivery := func(body string) string {
		receipt, err := o.deliver(ctx, kit.PeerIdentity{SessionID: testConversation}, kit.DeliveryRequest{
			MessageID: "message-test",
			From:      kit.DeliverySource{SessionID: "other@host", Name: "other", Product: "test-peer"},
			Body:      body,
		})
		if err != nil {
			t.Fatal(err)
		}
		return receipt.Disposition
	}
	if got := delivery("busy-body"); got != "queued_for_next_turn" {
		t.Fatalf("busy receipt = %q", got)
	}
	response := encodeHook(t, hook("PostInvocation"))
	if !strings.Contains(response, "force_continue") || !strings.Contains(response, "busy-body") {
		t.Fatalf("native active handoff = %s", response)
	}
	if response := encodeHook(t, hook("PreInvocation")); strings.Contains(response, "busy-body") {
		t.Fatalf("active message was replayed: %s", response)
	}
	hook("Stop")
	if got := delivery("idle-body"); got != "written" {
		t.Fatalf("idle receipt = %q", got)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if strings.Contains(output.String(), "busy-body") || !strings.Contains(output.String(), "idle-body") {
		t.Fatalf("wrong native listener output: %s", &output)
	}
	if response := encodeHook(t, hook("PreInvocation")); !strings.Contains(response, "IsDaemon") || strings.Contains(response, "idle-body") {
		t.Fatalf("rearm did not preserve input ownership: %s", response)
	}
	if o.lease.path == first {
		t.Fatal("rearmed the consumed lease")
	}
}

func TestMissedHookKeepsPendingInputAndRejectsWrongConversation(t *testing.T) {
	o := &interactiveOwner{
		queue: []string{"still-owned"}, queuedBytes: len("still-owned"),
		id: testConversation, peer: &kit.Peer{},
	}
	if response := acknowledgedHook(o, hookRequest{Event: "PostInvocation", Input: hookInput{
		ConversationID: "22222222-2222-2222-2222-222222222222",
	}}); len(response) != 0 {
		t.Fatalf("wrong conversation got output: %v", response)
	}
	acknowledgedHook(o, hookRequest{Event: "Stop", Input: hookInput{ConversationID: o.id}})
	if len(o.queue) != 1 {
		t.Fatal("a missed hook or absent watcher discarded pending input")
	}
	response := acknowledgedHook(o, hookRequest{Event: "PostInvocation", Input: hookInput{ConversationID: o.id}})
	if !strings.Contains(encodeHook(t, response), "still-owned") || len(o.queue) != 0 {
		t.Fatalf("the next valid invocation did not acquire pending input: %v", response)
	}
}

func TestStoppedQueueWakesWhenExistingWatcherBecomesReady(t *testing.T) {
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", testConversation)
	o := &interactiveOwner{
		ctx: t.Context(), directory: t.TempDir(), id: testConversation,
		peer: &kit.Peer{}, executable: "/test/agy-peer",
	}
	writeOwner(t, o.directory)
	input := hookInput{ConversationID: o.id}
	acknowledgedHook(o, hookRequest{Event: "PreInvocation", Input: input})
	path := o.lease.path
	for _, body := range []string{"first-pending", "second-pending"} {
		receipt, err := o.deliver(t.Context(), kit.PeerIdentity{SessionID: testConversation}, kit.DeliveryRequest{
			MessageID: "message-" + body, From: kit.DeliverySource{SessionID: "other@host", Product: "test-peer"}, Body: body,
		})
		if err != nil || receipt.Disposition != "queued_for_next_turn" {
			t.Fatalf("busy delivery = %+v, %v", receipt, err)
		}
	}
	acknowledgedHook(o, hookRequest{Event: "Stop", Input: input})
	if len(o.queue) != 2 || o.readyLocked() {
		t.Fatal("Stop acted before the watcher became ready")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var output bytes.Buffer
	done := make(chan error, 1)
	go func() { done <- RunWatcher(ctx, path, o.id, &output) }()
	waitReady(t, path)
	if err := o.flushIdleLocked(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if first, second := strings.Index(output.String(), "first-pending"), strings.Index(output.String(), "second-pending"); first == -1 || second <= first {
		t.Fatalf("late watcher failed to receive the FIFO: %s", &output)
	}
	if o.lease != nil || len(o.queue) != 0 || o.queuedBytes != 0 {
		t.Fatal("successful mailbox handoff retained ownership")
	}
	if err := o.flushIdleLocked(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(path, "delivery")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("another heartbeat repeated the mailbox handoff: %v", err)
	}
}

func TestIdleFlushLeavesQueueUntilDefinitePublication(t *testing.T) {
	path := t.TempDir()
	o := &interactiveOwner{lease: &watchLease{path: path}, queue: []string{"pending"}, queuedBytes: len("pending"), busy: true}
	if err := os.WriteFile(filepath.Join(path, "ready"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := o.flushIdleLocked(); err != nil || len(o.queue) != 1 {
		t.Fatalf("heartbeat acquired active input: %v", err)
	}
	o.busy, o.closed = false, true
	if err := o.flushIdleLocked(); err != nil || len(o.queue) != 1 {
		t.Fatalf("heartbeat dispatched after closure: %v", err)
	}
	o.closed = false
	delivery := filepath.Join(path, "delivery")
	if err := os.WriteFile(delivery, []byte("occupied"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := o.flushIdleLocked(); !errors.Is(err, os.ErrExist) || len(o.queue) != 1 || o.lease == nil {
		t.Fatalf("failed publication relinquished input: %v", err)
	}
	if err := os.Remove(delivery); err != nil {
		t.Fatal(err)
	}
	if err := o.flushIdleLocked(); err != nil || len(o.queue) != 0 {
		t.Fatalf("later publication did not consume the retained FIFO: %v", err)
	}
	if body, err := os.ReadFile(delivery); err != nil || string(body) != "pending" {
		t.Fatalf("later publication = %q, %v", body, err)
	}
}

func TestWatcherRejectsDuplicateClaimAndMailboxClobber(t *testing.T) {
	parent := t.TempDir()
	writeOwner(t, parent)
	dir, err := os.MkdirTemp(parent, "watch-")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", testConversation)
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeMailbox(dir, "first"); err != nil {
		t.Fatal(err)
	}
	if err := writeMailbox(dir, "second"); !errors.Is(err, os.ErrExist) {
		t.Fatalf("mailbox accepted an overwrite: %v", err)
	}
	var output bytes.Buffer
	if err := RunWatcher(t.Context(), dir, testConversation, &output); err != nil {
		t.Fatal(err)
	}
	if output.String() != "first" {
		t.Fatalf("watcher returned %q", output.String())
	}
	if err := RunWatcher(t.Context(), dir, testConversation, &output); !errors.Is(err, os.ErrExist) {
		t.Fatalf("watcher accepted a second claim: %v", err)
	}
}

func waitReady(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(filepath.Join(path, "ready")); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("watcher did not publish readiness")
}

func encodeHook(t *testing.T, value map[string]any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

func writeOwner(t *testing.T, directory string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(directory, "owner"), nil, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestRearmRetiresAnUncommittedListenerBeforeLateStart(t *testing.T) {
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", testConversation)
	o := &interactiveOwner{
		directory: t.TempDir(), id: testConversation, peer: &kit.Peer{}, executable: "/test/agy-peer",
	}
	writeOwner(t, o.directory)
	input := hookRequest{Event: "PreInvocation", Input: hookInput{ConversationID: testConversation}}
	acknowledgedHook(o, input)
	original := o.lease.path
	o.retryAt = time.Now().Add(-time.Second)
	if response := acknowledgedHook(o, input); !strings.Contains(encodeHook(t, response), "IsDaemon") {
		t.Fatalf("expected a new daemon command, got %v", response)
	}
	if o.lease.path == original {
		t.Fatal("replacement reused the original daemon's path")
	}
	if _, err := os.Stat(original); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("uncommitted daemon path was not retired: %v", err)
	}
	if err := RunWatcher(t.Context(), original, testConversation, &bytes.Buffer{}); err == nil {
		t.Fatal("late watcher adopted a retired daemon path")
	}
}

func TestNativeResumeSelectorsDoNotCountAsPrompts(t *testing.T) {
	for _, flag := range []string{"--conversation", "--resume", "-r"} {
		for _, args := range [][]string{{flag, testConversation}, {flag + "=" + testConversation}} {
			if got := nativeConversation(args); got != testConversation {
				t.Errorf("args %v expected native UUID, got %q", args, got)
			}
			if nativeHasPrompt(args) {
				t.Errorf("args %v wrongly suppress the setup turn", args)
			}
		}
		if !nativeHasPrompt([]string{flag, testConversation, "-i", "continue the current task"}) {
			t.Errorf("explicit native prompt following %s was ignored", flag)
		}
	}
}
