// SPDX-License-Identifier: MIT

package agy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"

	kit "github.com/antst/sessionbus/bus/sdk/go"
	"github.com/antst/sessionbus/bus/sdk/go/protocol"
	"github.com/sessionbus/peer-common/host"
)

const maxSteers = 16

var errRunAlreadySettled = errors.New("AGY Run already settled")
var errUncertainPromptWrite = &kit.ProtocolError{
	Code: protocol.Internal, Message: "internal",
	Data: json.RawMessage(`"AGY ACP prompt write failed after submission began. Admission is uncertain."`),
}

var busyDelivery = kit.DeliveryReceipt{Disposition: "rejected", Reason: "busy"}

type laneRun struct {
	owner                       *kit.Run
	submitted, originalFinished bool
	pending, steers             int
	cancelled                   bool
	reason                      string
	failure                     error
	output                      strings.Builder
	truncated                   bool
	permissionDenied            bool // No assistant text has followed the latest denial boundary.
	deniedToolCall              string
	changed                     chan struct{}
}

func (r *laneRun) signal() {
	close(r.changed)
	r.changed = make(chan struct{})
}

func (r *laneRun) terminalResult() kit.TurnResult {
	result := kit.TurnResult{
		Outcome: "completed", Result: r.output.String(),
		Truncated: r.truncated, NativeStopReason: r.reason,
	}
	switch {
	case r.reason == "cancelled":
		result.Outcome = "interrupted"
	case r.reason != "end_turn" || r.failure != nil || r.permissionDenied:
		result.Outcome = "failed"
	}
	return result
}

func promptParams(id string, content map[string]any) map[string]any {
	return map[string]any{"sessionId": id, "prompt": []map[string]any{content}}
}

func deliveryPromptContent(request kit.DeliveryRequest) (map[string]any, error) {
	if request.MessageID == "" {
		return nil, errors.New("missing AGY delivery message ID")
	}
	text, err := host.RenderNativeMessage(request)
	if err != nil {
		return nil, err
	}
	// AGY expands slash commands anywhere in ACP text blocks. An embedded
	// resource carries the same envelope as literal text with its sender.
	return map[string]any{
		"type": "resource",
		"resource": map[string]string{
			"uri":      "sessionbus:message/" + url.PathEscape(request.MessageID),
			"mimeType": "text/plain",
			"text":     text,
		},
	}, nil
}

func (p *lane) Run(ctx context.Context, owner *kit.Run, seed kit.RunInput) (kit.TurnResult, error) {
	var content map[string]any
	if seed.Delivery != nil {
		var err error
		content, err = deliveryPromptContent(*seed.Delivery)
		if err != nil {
			return kit.TurnResult{}, errors.Join(err, owner.ReportDelivery(kit.DeliveryReceipt{Disposition: "rejected", Reason: "invalid_input"}, nil))
		}
	} else if seed.Text != nil && strings.TrimSpace(*seed.Text) != "" {
		content = map[string]any{"type": "text", "text": *seed.Text}
	} else {
		return kit.TurnResult{}, errors.New("AGY lane prompt is empty")
	}
	r := &laneRun{owner: owner, changed: make(chan struct{})}
	p.mu.Lock()
	if !p.opened || p.closing || p.active != nil {
		p.mu.Unlock()
		return kit.TurnResult{}, errors.New("AGY lane cannot start a Run")
	}
	client, id := p.client, p.id
	if err := client.failure(); err != nil {
		p.mu.Unlock()
		return kit.TurnResult{}, err
	}
	p.active, p.settling = r, owner
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		p.active = nil
		p.mu.Unlock()
	}()

	_, reply, err := client.begin(ctx, "session/prompt", promptParams(id, content), func() error {
		p.mu.Lock()
		defer p.mu.Unlock()
		// An early interrupt cannot be sent ahead of the original prompt.
		// It is ordered after this write through the same transport gate.
		r.submitted, r.pending = true, 1
		return nil
	}, p.promptTerminal(r, true))
	if err != nil {
		var receipt kit.DeliveryReceipt
		receiptErr := err
		if r.submitted {
			client.fail(err)
			receiptErr = errUncertainPromptWrite
		} else if errors.Is(err, errACPCapacity) {
			receipt, receiptErr = busyDelivery, nil
		}
		if seed.Delivery != nil {
			err = errors.Join(err, owner.ReportDelivery(receipt, receiptErr))
		}
		return kit.TurnResult{}, err
	}
	p.releaseReply(client, reply)
	owner.Admitted()
	if owner.Interrupted() {
		if err := p.Interrupt(ctx, owner); err != nil {
			return kit.TurnResult{}, err
		}
	}
	var receiptErr error
	if seed.Delivery != nil {
		// The frame reached native stdin. Even if its receipt cannot be sent,
		// wait for the owned native prompt and never submit it again.
		receiptErr = owner.ReportDelivery(kit.DeliveryReceipt{Disposition: "written"}, nil)
	}
	for {
		p.mu.Lock()
		if r.originalFinished && r.pending == 0 {
			result := r.terminalResult()
			err := r.failure
			p.mu.Unlock()
			if receiptErr != nil {
				return kit.TurnResult{}, fmt.Errorf("native prompt was written but its delivery receipt failed: %w", receiptErr)
			}
			if result.NativeStopReason == "" {
				return kit.TurnResult{}, err
			}
			return result, nil
		}
		changed := r.changed
		p.mu.Unlock()
		select {
		case <-changed:
		case <-client.done:
			// The reader may have consumed a terminal before EOF. Let that
			// correlated terminal win over an already-closed transport.
			p.mu.Lock()
			finished := r.originalFinished && r.pending == 0
			p.mu.Unlock()
			if !finished {
				return kit.TurnResult{}, client.failure()
			}
		case <-ctx.Done():
			p.mu.Lock()
			finished := r.originalFinished && r.pending == 0
			p.mu.Unlock()
			if !finished {
				client.fail(ctx.Err())
				return kit.TurnResult{}, ctx.Err()
			}
		}
	}
}

func (p *lane) promptTerminal(r *laneRun, original bool) func(json.RawMessage, error) error {
	return func(raw json.RawMessage, failure error) error {
		var result struct {
			StopReason string `json:"stopReason"`
		}
		if failure == nil && (json.Unmarshal(raw, &result) != nil || result.StopReason == "") {
			failure = errors.New("AGY ACP prompt omitted its terminal stop reason")
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		r.pending--
		if original {
			r.originalFinished = true
			if r.reason == "" {
				r.reason = result.StopReason
			}
		} else {
			r.steers--
		}
		if result.StopReason == "cancelled" || (!original && result.StopReason != "" && result.StopReason != "end_turn" && r.reason != "cancelled") {
			r.reason = result.StopReason
		}
		r.failure = errors.Join(r.failure, failure)
		r.signal()
		return nil
	}
}

func (p *lane) releaseReply(client *acpClient, reply <-chan acpReply) {
	go func() {
		got := <-reply
		client.release(got.bytes)
	}()
}

func (p *lane) Deliver(ctx context.Context, request kit.DeliveryRequest, owner *kit.Run) (kit.DeliveryReceipt, error) {
	content, err := deliveryPromptContent(request)
	if err != nil {
		return kit.DeliveryReceipt{Disposition: "rejected", Reason: "invalid_input"}, nil
	}
	p.mu.Lock()
	r, client, id := p.active, p.client, p.id
	p.mu.Unlock()
	if r == nil || r.owner != owner || owner == nil {
		return kit.DeliveryReceipt{}, host.NotRunning()
	}
	attempted := false
	_, reply, err := client.begin(ctx, "session/prompt", promptParams(id, content), func() error {
		p.mu.Lock()
		defer p.mu.Unlock()
		// AGY may finish an earlier request while its concurrent prompt
		// continues the same native work. Only the last terminal closes it.
		if p.active != r || !r.submitted || r.pending == 0 ||
			r.cancelled || owner.Interrupted() || p.closing {
			return host.NotRunning()
		}
		if r.steers >= maxSteers {
			return errACPCapacity
		}
		attempted = true
		r.steers++
		r.pending++
		return nil
	}, p.promptTerminal(r, false))
	if err != nil {
		if attempted {
			return kit.DeliveryReceipt{}, errUncertainPromptWrite
		}
		if errors.Is(err, errACPCapacity) {
			return busyDelivery, nil
		}
		return kit.DeliveryReceipt{}, err
	}
	p.releaseReply(client, reply)
	return kit.DeliveryReceipt{Disposition: "written"}, nil
}

func (p *lane) Interrupt(ctx context.Context, owner *kit.Run) error {
	p.mu.Lock()
	r, client, id := p.active, p.client, p.id
	if r == nil || r.owner != owner || !r.submitted || r.pending == 0 || r.cancelled {
		p.mu.Unlock()
		return nil
	}
	r.cancelled = true
	p.mu.Unlock()
	err := client.send(ctx, map[string]any{
		"jsonrpc": "2.0", "method": "session/cancel", "params": map[string]string{"sessionId": id},
	}, func() error {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.active != r || r.pending == 0 {
			// The cancelled Run settled before reaching the native write
			// boundary. This notification must not cancel its successor.
			return errRunAlreadySettled
		}
		return nil
	})
	if errors.Is(err, errRunAlreadySettled) {
		return nil
	}
	if err != nil {
		client.fail(err)
	}
	return err
}

func (p *lane) receive(method string, raw json.RawMessage) {
	if method != "session/update" {
		return
	}
	var update struct {
		SessionID string `json:"sessionId"`
		Update    struct {
			Kind       string          `json:"sessionUpdate"`
			ToolCallID string          `json:"toolCallId"`
			Status     string          `json:"status"`
			Content    json.RawMessage `json:"content"`
		} `json:"update"`
	}
	if json.Unmarshal(raw, &update) != nil {
		return
	}
	event := update.Update
	var content struct{ Type, Text string }
	switch event.Kind {
	case "agent_message_chunk":
		if json.Unmarshal(event.Content, &content) != nil || content.Type != "text" || content.Text == "" {
			return
		}
	case "tool_call_update":
		if event.Status != "failed" || event.ToolCallID == "" {
			return
		}
	default:
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	r := p.active
	if r == nil || !r.submitted || r.pending == 0 || update.SessionID != p.id {
		return
	}
	if event.Kind == "tool_call_update" {
		// Native failure confirms the denial after any in-flight text.
		if r.deniedToolCall == event.ToolCallID {
			r.permissionDenied = true
			r.deniedToolCall = ""
		}
		return
	}
	r.permissionDenied = false
	if r.truncated {
		return
	}
	available := maxACPFrame - r.output.Len()
	if len(content.Text) > available {
		for available > 0 && content.Text[available]&0xc0 == 0x80 {
			available--
		}
		r.truncated = true
	}
	r.output.WriteString(content.Text[:min(len(content.Text), available)])
}

const nativeSessionbusTool = "mcp_sessionbus_sessionbus"

func (p *lane) answer(method string, raw json.RawMessage) (*acpResponse, error) {
	if method != "session/request_permission" {
		return nil, &acpError{Code: -32601, Message: fmt.Sprintf("Unsupported AGY ACP client request %q", method)}
	}
	var request struct {
		SessionID string `json:"sessionId"`
		ToolCall  struct {
			Name string `json:"name"`
			ID   string `json:"toolCallId"`
		} `json:"toolCall"`
		Options []struct {
			ID   string `json:"optionId"`
			Kind string `json:"kind"`
		} `json:"options"`
	}
	decoded := json.Unmarshal(raw, &request) == nil
	p.mu.Lock()
	run := p.permissionRunLocked(request.SessionID)
	p.mu.Unlock()
	var selected string
	if decoded && request.ToolCall.Name == nativeSessionbusTool {
		ids := make(map[string]bool, len(request.Options))
		for _, option := range request.Options {
			if option.ID == "" || ids[option.ID] || (option.Kind == "allow_once" && selected != "") {
				selected = ""
				break
			}
			ids[option.ID] = true
			if option.Kind == "allow_once" {
				selected = option.ID
			}
		}
	}
	return &acpResponse{Prepare: func() (any, error) {
		p.mu.Lock()
		defer p.mu.Unlock()
		outcome := map[string]string{"outcome": "cancelled"}
		// A queued response cannot grant a tool call for a stopped Run or
		// record a denial against the Run that replaced it.
		if decoded && run != nil && p.permissionRunLocked(request.SessionID) == run {
			if selected != "" {
				outcome = map[string]string{"outcome": "selected", "optionId": selected}
			} else {
				run.permissionDenied = true
				run.deniedToolCall = request.ToolCall.ID
			}
		}
		return map[string]any{"outcome": outcome}, nil
	}}, nil
}

func (p *lane) permissionRunLocked(sessionID string) *laneRun {
	run := p.active
	if run == nil || sessionID != p.id || !run.submitted || run.pending == 0 || p.closing || run.cancelled || run.owner.Interrupted() {
		return nil
	}
	return run
}
