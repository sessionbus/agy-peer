// SPDX-License-Identifier: MIT

package agy

import (
	"net"
	"testing"
)

func TestLaneForwardingLossTracksLastInitializedConnection(t *testing.T) {
	one, firstRemote := net.Pipe()
	defer one.Close()
	defer firstRemote.Close()
	two, secondRemote := net.Pipe()
	defer two.Close()
	defer secondRemote.Close()
	endpoint := &laneEndpoint{clients: make(map[net.Conn]*laneToolOwner), ready: make(chan struct{})}
	first, second := &laneToolOwner{endpoint: endpoint}, &laneToolOwner{endpoint: endpoint}
	endpoint.clients[one], endpoint.clients[two] = first, second
	losses := 0
	lost := func() { losses++ }
	if endpoint.monitorLane(lost) {
		t.Fatal("an uninitialized connection satisfied Open")
	}
	first.Initialized()
	if !endpoint.monitorLane(lost) {
		t.Fatal("an initialized connection was not adopted")
	}
	second.Initialized()
	first.End()
	if losses != 0 {
		t.Fatal("one loss retired a lane with another live connection")
	}
	second.End()
	first.End()
	if losses != 1 || endpoint.monitorLane(lost) {
		t.Fatalf("last loss was not reported exactly once: %d", losses)
	}
}
