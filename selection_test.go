// SPDX-License-Identifier: MIT

package agy

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestExplicitResumeRejectsOnlyConfirmedStartupFallback(t *testing.T) {
	fallback := nextConversation
	wanted := testConversation
	blank := ""
	for _, test := range []struct {
		name, event, hookID, requested string
		status                         *string
		attached, closed, reject       bool
	}{
		{name: "native fallback", event: "PreInvocation", hookID: fallback, requested: wanted, status: &fallback, reject: true},
		{name: "background hook", event: "PreInvocation", hookID: fallback, requested: wanted, status: &wanted},
		{name: "status not observed", event: "PreInvocation", hookID: fallback, requested: wanted},
		{name: "status still blank", event: "PreInvocation", hookID: fallback, requested: wanted, status: &blank},
		{name: "unnamed startup event", event: "SessionStart", hookID: fallback, requested: wanted, status: &fallback},
		{name: "later hook", event: "PostInvocation", hookID: fallback, requested: wanted, status: &fallback},
		{name: "later switch", event: "PreInvocation", hookID: fallback, requested: wanted, status: &fallback, attached: true},
		{name: "closed launch", event: "PreInvocation", hookID: fallback, requested: wanted, status: &fallback, closed: true},
		{name: "fresh startup", event: "SessionStart", hookID: fallback, status: &fallback},
	} {
		t.Run(test.name, func(t *testing.T) {
			o := &interactiveOwner{
				ctx: t.Context(), expectedID: test.requested, attached: test.attached, closed: test.closed,
			}
			o.status.ConversationID = test.status
			output, delivery := o.hook(hookRequest{Event: test.event, Input: hookInput{ConversationID: test.hookID}})
			if delivery != nil || o.peer != nil || o.lease != nil || o.expectedID != test.requested {
				t.Fatal("startup refusal mutated the pending attachment or started work")
			}
			if !test.reject {
				if len(output) != 0 {
					t.Fatalf("unexpected startup refusal: %v", output)
				}
				return
			}
			body, err := json.Marshal(output)
			var reply struct {
				TerminationBehavior string `json:"terminationBehavior"`
				InjectSteps         []struct {
					ErrorMessage struct {
						UserMessage string `json:"userMessage"`
					} `json:"errorMessage"`
				} `json:"injectSteps"`
			}
			if err != nil || json.Unmarshal(body, &reply) != nil ||
				reply.TerminationBehavior != "terminate" || len(reply.InjectSteps) != 1 {
				t.Fatalf("expected one native pre-model refusal, got %s (%v)", body, err)
			}
			message := reply.InjectSteps[0].ErrorMessage.UserMessage
			if !strings.Contains(message, wanted) || !strings.Contains(message, fallback) ||
				!strings.Contains(message, "/resume") {
				t.Fatalf("incomplete diagnostic: %q", message)
			}
		})
	}
}

func TestExplicitResumeCanBindRequestedConversationAfterFallback(t *testing.T) {
	socket, hellos := testIdentitySocket(t)
	o := &interactiveOwner{ctx: t.Context(), socket: socket, directory: t.TempDir(), expectedID: testConversation}
	t.Cleanup(o.detach)
	fallback, wanted := nextConversation, testConversation
	if err := publishNativeStatus(o.directory, nativeStatus{ConversationID: &fallback}); err != nil {
		t.Fatal(err)
	}
	output, _ := o.hook(hookRequest{Event: "PreInvocation", Input: hookInput{ConversationID: fallback}})
	if output["terminationBehavior"] != "terminate" {
		t.Fatalf("fallback was not blocked: %v", output)
	}

	if err := publishNativeStatus(o.directory, nativeStatus{ConversationID: &wanted}); err != nil {
		t.Fatal(err)
	}
	output, _ = o.hook(hookRequest{Event: "PreInvocation", Input: hookInput{ConversationID: wanted}})
	if output["terminationBehavior"] != nil || !o.attached || o.id != wanted || o.expectedID != "" || o.lease == nil {
		t.Fatalf("selected resume did not attach and arm its listener: %v", output)
	}
	select {
	case hello := <-hellos:
		if hello.SessionID != wanted {
			t.Fatalf("unexpected selected identity: %v", hello)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("selected hello did not arrive")
	}
}
