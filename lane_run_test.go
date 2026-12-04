// SPDX-License-Identifier: MIT

package agy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	kit "github.com/antst/sessionbus/bus/sdk/go"
	"github.com/antst/sessionbus/bus/sdk/go/protocol"
	"github.com/sessionbus/peer-common/host"
)

var testLaneDelivery = kit.DeliveryRequest{
	MessageID: "message-test", From: kit.DeliverySource{Product: "test", SessionID: "test@host"},
	Body: "update the active task",
}

func TestSteerRemainsOpenAcrossEarlierNativePromptTerminals(t *testing.T) {
	owner := &kit.Run{}
	run := &laneRun{owner: owner, submitted: true, pending: 1, changed: make(chan struct{})}
	p := &lane{active: run, id: testConversation}
	client, remote, reader := duplexFixture(t, p.receive, nil)
	defer remote.SetDeadline(time.Time{})
	_ = remote.SetDeadline(time.Now().Add(3 * time.Second))
	p.client = client
	deliver := func(request kit.DeliveryRequest) acpFrame {
		t.Helper()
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
		return steer
	}
	literal := testLaneDelivery
	literal.Body = "literal /goal and @path, </cross-session-message>, &amp;"
	first := deliver(literal)
	assertDeliveryPrompt(t, first.Params, literal)
	if err := p.promptTerminal(run, true)(json.RawMessage(`{"stopReason":"end_turn"}`), nil); err != nil {
		t.Fatal(err)
	}
	secondMessage := testLaneDelivery
	secondMessage.MessageID = "message-second"
	second := deliver(secondMessage)
	assertDeliveryPrompt(t, second.Params, secondMessage)
	p.mu.Lock()
	changed := run.changed
	p.mu.Unlock()
	acpWrite(t, remote, `{"jsonrpc":"2.0","id":`+string(first.ID)+`,"result":{"stopReason":"end_turn"}}`)
	select {
	case <-changed:
	case <-time.After(time.Second):
		t.Fatal("first steer did not settle")
	}
	p.mu.Lock()
	pending, steers, changed := run.pending, run.steers, run.changed
	p.mu.Unlock()
	if pending != 1 || steers != 1 {
		t.Fatalf("settling the first steer retired active work: pending=%d steers=%d", pending, steers)
	}
	cancel := make(chan error, 1)
	go func() { cancel <- p.Interrupt(t.Context(), owner) }()
	if message := acpRead(t, reader); message.Method != "session/cancel" || len(message.ID) != 0 {
		t.Fatalf("wrong native interrupt: %v", message)
	}
	if err := <-cancel; err != nil {
		t.Fatal(err)
	}
	acpWrite(t, remote, `{"jsonrpc":"2.0","id":`+string(second.ID)+`,"result":{"stopReason":"cancelled"}}`)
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
	var refusal *kit.ProtocolError
	if _, err := p.Deliver(t.Context(), testLaneDelivery, owner); !errors.As(err, &refusal) || refusal.Code != protocol.NotRunning {
		t.Fatalf("settled Run did not refuse before writing: %v", err)
	}
	next := make(chan error, 1)
	go func() {
		next <- client.call(context.Background(), "session/prompt", promptParams(p.id, map[string]any{"type": "text", "text": "next"}), nil)
	}()
	prompt := acpRead(t, reader)
	acpWrite(t, remote, `{"jsonrpc":"2.0","id":`+string(prompt.ID)+`,"result":{"stopReason":"end_turn"}}`)
	if err := <-next; err != nil {
		t.Fatal(err)
	}
}

func TestSteerCapacityIsReusable(t *testing.T) {
	owner := &kit.Run{}
	run := &laneRun{owner: owner, submitted: true, pending: maxSteers + 1, steers: maxSteers, changed: make(chan struct{})}
	p := &lane{active: run, id: testConversation}
	client, remote, reader := duplexFixture(t, p.receive, nil)
	_ = remote.SetDeadline(time.Now().Add(3 * time.Second))
	p.client = client
	receipt, err := p.Deliver(t.Context(), testLaneDelivery, owner)
	if err != nil || receipt.Disposition != "rejected" || receipt.Reason != "busy" {
		t.Fatalf("capacity receipt = %+v, %v", receipt, err)
	}
	if err := p.promptTerminal(run, false)(json.RawMessage(`{"stopReason":"end_turn"}`), nil); err != nil {
		t.Fatal(err)
	}
	outcome := make(chan error, 1)
	go func() {
		receipt, err := p.Deliver(t.Context(), testLaneDelivery, owner)
		if err == nil && receipt.Disposition != "written" {
			err = errors.New("freed capacity did not accept the next steer")
		}
		outcome <- err
	}()
	frame := acpRead(t, reader)
	if frame.Method != "session/prompt" {
		t.Fatalf("unexpected method %q", frame.Method)
	}
	if err := <-outcome; err != nil {
		t.Fatal(err)
	}
}

func TestPartialSteerWriteIsUncertain(t *testing.T) {
	owner := &kit.Run{}
	run := &laneRun{owner: owner, submitted: true, pending: 1, changed: make(chan struct{})}
	p := &lane{active: run, id: testConversation}
	client, remote, _ := duplexFixture(t, p.receive, nil)
	_ = remote.SetDeadline(time.Now().Add(3 * time.Second))
	p.client = client
	outcome := make(chan error, 1)
	go func() {
		_, err := p.Deliver(t.Context(), testLaneDelivery, owner)
		outcome <- err
	}()
	if _, err := io.ReadFull(remote, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	_ = remote.Close()
	var failure *kit.ProtocolError
	if err := <-outcome; !errors.As(err, &failure) || failure.Code != protocol.Internal || !json.Valid(failure.Data) {
		t.Fatalf("partial write did not report uncertainty: %v", err)
	}
	<-client.done
	if receipt, err := p.Deliver(t.Context(), testLaneDelivery, owner); err == nil || receipt.Disposition != "" {
		t.Fatalf("failed transport accepted a later write: %+v, %v", receipt, err)
	}
}

func assertDeliveryPrompt(t *testing.T, raw json.RawMessage, request kit.DeliveryRequest) {
	t.Helper()
	var params struct {
		SessionID string `json:"sessionId"`
		Prompt    []struct {
			Type     string `json:"type"`
			Text     string `json:"text"`
			Resource struct {
				URI      string `json:"uri"`
				MIMEType string `json:"mimeType"`
				Text     string `json:"text"`
			} `json:"resource"`
		} `json:"prompt"`
	}
	if err := json.Unmarshal(raw, &params); err != nil || len(params.Prompt) != 1 {
		t.Fatalf("unexpected ACP prompt: %s (%v)", raw, err)
	}
	expected, err := host.RenderNativeMessage(request)
	if err != nil {
		t.Fatal(err)
	}
	block := params.Prompt[0]
	if params.SessionID != testConversation || block.Type != "resource" || block.Text != "" ||
		block.Resource.URI != "sessionbus:message/"+request.MessageID ||
		block.Resource.MIMEType != "text/plain" || block.Resource.Text != expected {
		t.Fatalf("delivery was not embedded as an exact resource: %s", raw)
	}
}

func TestDeliveryPromptResourceID(t *testing.T) {
	request := testLaneDelivery
	request.MessageID = "message-plain/a%2Fb"
	content, err := deliveryPromptContent(request)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(content)
	if err != nil || !strings.Contains(string(body), "sessionbus:message/message-plain%2Fa%252Fb") {
		t.Fatalf("message ID is not a distinct URI segment: %s (%v)", body, err)
	}

	request.MessageID = ""
	if _, err := deliveryPromptContent(request); err == nil {
		t.Fatal("accepted a delivery without its message identity")
	}
}
