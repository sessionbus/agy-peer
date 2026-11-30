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

func TestHookAndWatcherGiveEachDeliveryOneOwner(t *testing.T) {
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", testConversation)
	o := &interactiveOwner{ctx: t.Context(), directory: t.TempDir(), id: testConversation, peer: &kit.Peer{}, executable: "/test/agy-peer"}
	hook := func(event string) map[string]any {
		return o.hook(hookRequest{Event: event, Input: hookInput{ConversationID: testConversation}})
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
		receipt, err := o.deliver(ctx, kit.PeerIdentity{}, kit.DeliveryRequest{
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
	if response := o.hook(hookRequest{Event: "PostInvocation", Input: hookInput{
		ConversationID: "22222222-2222-2222-2222-222222222222",
	}}); len(response) != 0 {
		t.Fatalf("wrong conversation got output: %v", response)
	}
	o.hook(hookRequest{Event: "Stop", Input: hookInput{ConversationID: o.id}})
	if len(o.queue) != 1 {
		t.Fatal("a missed hook or absent watcher discarded pending input")
	}
	response := o.hook(hookRequest{Event: "PostInvocation", Input: hookInput{ConversationID: o.id}})
	if !strings.Contains(encodeHook(t, response), "still-owned") || len(o.queue) != 0 {
		t.Fatalf("the next valid invocation did not acquire pending input: %v", response)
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
	o.hook(input)
	original := o.lease.path
	o.retryAt = time.Now().Add(-time.Second)
	if response := o.hook(input); !strings.Contains(encodeHook(t, response), "IsDaemon") {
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
