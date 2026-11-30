// SPDX-License-Identifier: MIT

package agy

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	kit "github.com/antst/sessionbus/bus/sdk/go"
	"github.com/sessionbus/peer-common/host"
)

func TestSteerRetainsRunUntilBothNativePromptsSettle(t *testing.T) {
	owner := &kit.Run{}
	run := &laneRun{owner: owner, submitted: true, pending: 1, changed: make(chan struct{})}
	p := &lane{active: run, id: testConversation}
	client, remote, reader := duplexFixture(t, p.receive, nil)
	defer remote.SetDeadline(time.Time{})
	_ = remote.SetDeadline(time.Now().Add(3 * time.Second))
	p.client = client
	request := kit.DeliveryRequest{
		MessageID: "message-test", From: kit.DeliverySource{Product: "test", SessionID: "test@host"},
		Body: "update the active task",
	}
	outcome := make(chan error, 1)
	go func() {
		receipt, err := p.Deliver(t.Context(), request, owner)
		if err == nil && receipt.Disposition != "written" {
			err = errors.New("native prompt write did not return its receipt")
		}
		outcome <- err
	}()
	steer := acpRead(t, reader)
	if steer.Method != "session/prompt" {
		t.Fatalf("steer sent %q", steer.Method)
	}
	if err := <-outcome; err != nil {
		t.Fatal(err)
	}
	if err := p.promptTerminal(run, true)(json.RawMessage(`{"stopReason":"end_turn"}`), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Deliver(t.Context(), request, owner); !errors.Is(err, host.NotRunning()) {
		var actual, expected *kit.ProtocolError
		if !errors.As(err, &actual) || !errors.As(host.NotRunning(), &expected) || actual.Code != expected.Code {
			t.Fatalf("late steer crossed native boundary: %v", err)
		}
	}
	p.mu.Lock()
	pending := run.pending
	changed := run.changed
	p.mu.Unlock()
	if pending != 1 {
		t.Fatalf("original terminal retired pending steer: %d", pending)
	}
	cancel := make(chan error, 1)
	go func() { cancel <- p.Interrupt(t.Context(), owner) }()
	if message := acpRead(t, reader); message.Method != "session/cancel" || len(message.ID) != 0 {
		t.Fatalf("wrong native interrupt: %v", message)
	}
	if err := <-cancel; err != nil {
		t.Fatal(err)
	}
	acpWrite(t, remote, `{"jsonrpc":"2.0","id":`+string(steer.ID)+`,"result":{"stopReason":"cancelled"}}`)
	select {
	case <-changed:
	case <-time.After(time.Second):
		t.Fatal("cancelled steer did not settle")
	}

	p.mu.Lock()
	if run.reason != "cancelled" || run.pending != 0 {
		t.Errorf("stop=%s pending=%d", run.reason, run.pending)
	}
	p.mu.Unlock()
	next := make(chan error, 1)
	go func() { next <- client.call(context.Background(), "session/prompt", promptParams(p.id, "next"), nil) }()
	prompt := acpRead(t, reader)
	acpWrite(t, remote, `{"jsonrpc":"2.0","id":`+string(prompt.ID)+`,"result":{"stopReason":"end_turn"}}`)
	if err := <-next; err != nil {
		t.Fatal(err)
	}
}
