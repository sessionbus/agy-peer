// SPDX-License-Identifier: MIT

package agy

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	kit "github.com/antst/sessionbus/bus/sdk/go"
)

type failedHookOutput int

func (w failedHookOutput) Write([]byte) (int, error) { return int(w), io.ErrClosedPipe }

func TestHookDeliverySettlesOnlyTheClaimedPrefix(t *testing.T) {
	for _, test := range []struct {
		name             string
		stdoutBytes      int
		loseConfirmation bool
		wantRetained     bool
	}{
		{name: "helper confirms zero stdout bytes", wantRetained: true},
		{name: "helper confirms partial stdout", stdoutBytes: 1},
		{name: "confirmation lost after response", loseConfirmation: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			owner := &interactiveOwner{
				ctx: t.Context(), id: testConversation, peer: &kit.Peer{}, busy: true,
				queue: []string{"first"}, queuedBytes: len("first"),
			}
			server, helper := net.Pipe()
			defer helper.Close()
			_ = helper.SetDeadline(time.Now().Add(time.Second))
			done := make(chan struct{})
			go func() { owner.serveHook(server); close(done) }()
			request := hookRequest{Event: "PostInvocation", Input: hookInput{ConversationID: owner.id}}
			if err := json.NewEncoder(helper).Encode(request); err != nil {
				t.Fatal(err)
			}
			var reply hookReply
			if err := json.NewDecoder(helper).Decode(&reply); err != nil {
				t.Fatal(err)
			}
			if !reply.Delivery || !strings.Contains(encodeHook(t, reply.Output), "first") {
				t.Fatal("first message did not reach the helper")
			}
			receipt, err := owner.deliver(t.Context(), kit.PeerIdentity{SessionID: testConversation}, testLaneDelivery)
			if err != nil || receipt.Disposition != "queued_for_next_turn" {
				t.Fatalf("subsequent delivery: %+v, %v", receipt, err)
			}
			if output, duplicate := owner.hook(request); duplicate != nil || len(output) != 0 {
				t.Fatal("second hook overtook an outstanding response")
			}
			if test.loseConfirmation {
				_ = helper.Close()
			} else if err := emitHookReply(reply, helper, failedHookOutput(test.stdoutBytes)); !errors.Is(err, io.ErrClosedPipe) {
				t.Fatalf("stdout failure = %v", err)
			}
			<-done
			output := encodeHook(t, acknowledgedHook(owner, request))
			if found := strings.Contains(output, "first"); found != test.wantRetained || !strings.Contains(output, testLaneDelivery.Body) {
				t.Fatalf("wrong FIFO after hook delivery attempt: %s", output)
			}
		})
	}
}

type writeClosedConn struct{ net.Conn }

func (writeClosedConn) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestIncompleteHookResponseRetainsAcceptedInput(t *testing.T) {
	owner := &interactiveOwner{ctx: t.Context(), id: testConversation, peer: &kit.Peer{}, busy: true,
		queue: []string{"still-pending"}, queuedBytes: len("still-pending")}
	server, helper := net.Pipe()
	defer helper.Close()
	_ = helper.SetDeadline(time.Now().Add(time.Second))
	done := make(chan struct{})
	go func() { owner.serveHook(writeClosedConn{server}); close(done) }()
	request := hookRequest{Event: "PostInvocation", Input: hookInput{ConversationID: owner.id}}
	if err := json.NewEncoder(helper).Encode(request); err != nil {
		t.Fatal(err)
	}
	<-done
	if output := encodeHook(t, acknowledgedHook(owner, request)); !strings.Contains(output, "still-pending") {
		t.Fatalf("failed response discarded accepted input: %s", output)
	}
}
