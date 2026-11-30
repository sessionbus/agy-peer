// SPDX-License-Identifier: MIT

package agy

import (
	"encoding/json"
	"testing"

	kit "github.com/antst/sessionbus/bus/sdk/go"
)

func TestPermissionApprovalRequiresOptInOwnedSessionAndExactTool(t *testing.T) {
	options := `"options":[{"optionId":"once","kind":"allow_once"},{"optionId":"always","kind":"allow_always"}]`
	allowed := `"toolCall":{"name":"mcp_sessionbus_sessionbus"}`
	for _, tc := range []struct {
		name, id, tool, options string
		optIn, success          bool
	}{
		{"exact request", testConversation, allowed, options, true, true},
		{"default cancels", testConversation, allowed, options, false, false},
		{"another session", "deadbeef", allowed, options, true, false},
		{"human title cannot authorize", testConversation, `"toolCall":{"title":"mcp_sessionbus_sessionbus"}`, options, true, false},
		{"other tool cancels", testConversation, `"toolCall":{"name":"run_command"}`, options, true, false},
		{"persistent grant cancels", testConversation, allowed, `"options":[{"optionId":"always","kind":"allow_always"}]`, true, false},
		{"duplicate option cancels", testConversation, allowed, `"options":[{"optionId":"same","kind":"allow_once"},{"optionId":"same","kind":"allow_always"}]`, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := &laneRun{owner: &kit.Run{}, submitted: true, pending: 1}
			p := &lane{id: testConversation, active: run, allowSessionbus: tc.optIn}
			request := json.RawMessage(`{"sessionId":"` + tc.id + `",` + tc.tool + `,` + tc.options + `}`)
			response, err := p.answer("session/request_permission", request)
			if err != nil {
				t.Fatal(err)
			}
			outcome := response.Result.(map[string]any)["outcome"].(map[string]string)
			if tc.success {
				if outcome["outcome"] != "selected" || outcome["optionId"] != "once" || run.permissionDenied {
					t.Fatalf("exact managed tool was not selected once: %v", outcome)
				}
			} else if outcome["outcome"] != "cancelled" || !run.permissionDenied {
				t.Fatalf("unapproved request was not cancelled: %v", outcome)
			}
		})
	}
}
