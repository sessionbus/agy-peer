// SPDX-License-Identifier: MIT

package agy

import (
	"encoding/json"
	"testing"
	"time"

	kit "github.com/antst/sessionbus/bus/sdk/go"
)

func TestPermissionApprovalRequiresAnActiveOwnedSessionAndExactTool(t *testing.T) {
	options := `"options":[{"optionId":"once","kind":"allow_once"},{"optionId":"always","kind":"allow_always"}]`
	allowed := `"toolCall":{"name":"mcp_sessionbus_sessionbus"}`
	for _, tc := range []struct {
		name, id, tool, options string
		success, denied         bool
	}{
		{"exact request", testConversation, allowed, options, true, false},
		{"another session", "deadbeef", allowed, options, false, false},
		{"human title cannot authorize", testConversation, `"toolCall":{"title":"mcp_sessionbus_sessionbus"}`, options, false, true},
		{"other tool cancels", testConversation, `"toolCall":{"name":"run_command"}`, options, false, true},
		{"generic MCP dispatcher cancels", testConversation, `"toolCall":{"name":"call_mcp_tool"}`, options, false, true},
		{"persistent grant cancels", testConversation, allowed, `"options":[{"optionId":"always","kind":"allow_always"}]`, false, true},
		{"duplicate option cancels", testConversation, allowed, `"options":[{"optionId":"same","kind":"allow_once"},{"optionId":"same","kind":"allow_always"}]`, false, true},
		{"multiple one-time choices cancel", testConversation, allowed, `"options":[{"optionId":"one","kind":"allow_once"},{"optionId":"two","kind":"allow_once"}]`, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := &laneRun{owner: &kit.Run{}, submitted: true, pending: 1}
			p := &lane{id: testConversation, active: run}
			request := json.RawMessage(`{"sessionId":"` + tc.id + `",` + tc.tool + `,` + tc.options + `}`)
			response, err := p.answer("session/request_permission", request)
			if err != nil {
				t.Fatal(err)
			}
			value, err := response.Prepare()
			if err != nil {
				t.Fatal(err)
			}
			outcome := value.(map[string]any)["outcome"].(map[string]string)
			if tc.success {
				if outcome["outcome"] != "selected" || outcome["optionId"] != "once" || run.permissionDenied {
					t.Fatalf("exact managed tool was not selected once: %v", outcome)
				}
			} else if outcome["outcome"] != "cancelled" || run.permissionDenied != tc.denied {
				t.Fatalf("unapproved request was not cancelled: %v", outcome)
			}
		})
	}
}

func TestPermissionResponseRechecksTheRunAfterWaitingForACPWriter(t *testing.T) {
	for _, replace := range []bool{false, true} {
		run := &laneRun{owner: &kit.Run{}, submitted: true, pending: 1}
		p := &lane{active: run, id: testConversation}
		captured := make(chan struct{})
		client, remote, reader := duplexFixture(t, p.receive, func(method string, raw json.RawMessage) (*acpResponse, error) {
			result, err := p.answer(method, raw)
			close(captured)
			return result, err
		})
		_ = remote.SetDeadline(time.Now().Add(3 * time.Second))
		<-client.writeGate
		acpWrite(t, remote, `{"jsonrpc":"2.0","id":9,"method":"session/request_permission","params":{"sessionId":"`+testConversation+`","toolCall":{"name":"mcp_sessionbus_sessionbus"},"options":[{"optionId":"once","kind":"allow_once"}]}}`)
		select {
		case <-captured:
		case <-time.After(time.Second):
			t.Fatal("permission request did not reach the handler")
		}
		p.mu.Lock()
		if replace {
			p.active = &laneRun{owner: &kit.Run{}, submitted: true, pending: 1}
		} else {
			run.cancelled = true
		}
		p.mu.Unlock()
		client.writeGate <- struct{}{}
		var result struct{ Outcome map[string]string }
		frame := acpRead(t, reader)
		if err := json.Unmarshal(frame.Result, &result); err != nil || result.Outcome["outcome"] != "cancelled" {
			t.Fatalf("stale permission result: %s (%v)", frame.Result, err)
		}
		p.mu.Lock()
		denied := p.active.permissionDenied
		p.mu.Unlock()
		if denied {
			t.Fatal("late permission response marked a stopped or replacement Run")
		}
	}
}
