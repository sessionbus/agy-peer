// SPDX-License-Identifier: MIT

package agy

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	kit "github.com/antst/sessionbus/bus/sdk/go"
	"github.com/antst/sessionbus/bus/sdk/go/protocol"
	"github.com/sessionbus/peer-common/host"
)

type pendingInput struct {
	messages []string
	bytes    int
}

func (o *interactiveOwner) isCurrentLocked() bool {
	return !o.closed && (o.status.ConversationID == nil || *o.status.ConversationID == o.id)
}

func (o *interactiveOwner) observeStatusLocked() {
	if o.closed || o.directory == "" {
		return
	}
	body, err := os.ReadFile(filepath.Join(o.directory, statusFilename))
	var status nativeStatus
	if err != nil || json.Unmarshal(body, &status) != nil || !status.valid() {
		return
	}
	id := *status.ConversationID
	if id == "" && o.status.ConversationID == nil {
		// AGY emits a blank record before the initial conversation exists.
		return
	}
	o.status = status
	if o.hookDelivery != nil || (o.expectedID != "" && o.expectedID != id) {
		return
	}
	if id == o.id {
		if o.peer != nil && status.Title != nil {
			title := strings.TrimSpace(*status.Title)
			if title != o.title && o.validateIdentity(id, title) == nil {
				ctx, cancel := context.WithTimeout(o.ctx, 750*time.Millisecond)
				err := o.peer.Rehello(ctx, title, o.identityInfo())
				cancel()
				if err == nil {
					o.title = title
				}
			}
		}
		return
	}
	if !o.attached {
		// The first native lifecycle hook establishes the managed attachment.
		return
	}
	if id == "" {
		o.parkLocked()
		o.retireLocked()
		return
	}
	if err := o.bindLocked(id); err != nil {
		// A failed acquisition must not leave the old row delivering into the
		// selected conversation. Its accepted, unattempted input stays parked.
		o.parkLocked()
		o.retireLocked()
	}
}

func (o *interactiveOwner) identityInfo() map[string]any {
	return map[string]any{"cwd": o.cwd}
}

func (o *interactiveOwner) validateIdentity(id, title string) error {
	_, err := protocol.EncodeParams("session.hello", o.identity(id, title))
	return err
}

func (o *interactiveOwner) identity(id, title string) kit.PeerIdentity {
	groups := o.groups
	if groups == nil {
		groups = []string{}
	}
	return kit.PeerIdentity{Protocol: 1, Product: Product, SessionID: id,
		Name: title, Groups: groups, Info: o.identityInfo()}
}

func (o *interactiveOwner) bindLocked(id string) error {
	lock := o.lock
	if lock == nil || id != o.expectedID {
		var err error
		lock, err = host.AcquireSessionLock(o.socket, "agy", id)
		if err != nil {
			return err
		}
	}
	title := ""
	if !o.attached {
		title = o.name
	}
	if o.status.ConversationID != nil && *o.status.ConversationID == id && o.status.Title != nil {
		title = strings.TrimSpace(*o.status.Title)
	}
	if err := o.validateIdentity(id, title); err != nil {
		if lock != o.lock {
			_ = lock.Close()
		}
		return err
	}
	identity := o.identity(id, title)
	peer := o.peer
	if peer == nil {
		var err error
		peer, err = kit.ConnectPeerContext(o.ctx, identity, o.deliver)
		if err != nil {
			if lock != o.lock {
				_ = lock.Close()
			}
			return err
		}
	} else {
		o.parkLocked()
		o.stopIdentity()
		ctx, cancel := context.WithTimeout(o.ctx, 750*time.Millisecond)
		// Replace records the desired identity before the wire operation. If
		// the daemon went away, the SDK reconnects with this same identity.
		err := peer.Replace(ctx, identity)
		cancel()
		if err != nil {
			// Close the old wire before releasing its native lock. The SDK's
			// replacement path closes that wire on write/response failure.
			select {
			case <-peer.Closed():
				_ = lock.Close()
				return err
			default:
			}
		}
		_ = o.lock.Close()
	}
	o.id, o.title, o.peer, o.lock = id, title, peer, lock
	o.identityCtx, o.stopIdentity = context.WithCancel(o.ctx)
	o.switched, o.attached, o.expectedID = o.attached, true, ""
	if pending, ok := o.parked[id]; ok {
		o.queue, o.queuedBytes = pending.messages, pending.bytes
		delete(o.parked, id)
	}
	return nil
}

func (o *interactiveOwner) pendingSizeLocked() (count, bytes int) {
	count, bytes = len(o.queue), o.queuedBytes
	for _, input := range o.parked {
		count += len(input.messages)
		bytes += input.bytes
	}
	return count, bytes
}

func (o *interactiveOwner) parkLocked() {
	if len(o.queue) != 0 {
		if o.parked == nil {
			o.parked = make(map[string]pendingInput)
		}
		o.parked[o.id] = pendingInput{messages: o.queue, bytes: o.queuedBytes}
		o.queue, o.queuedBytes = nil, 0
	}
	if o.lease != nil {
		if err := os.RemoveAll(o.lease.path); err != nil {
			fmt.Fprintln(os.Stderr, "AGY Sessionbus listener cleanup:", err)
		}
		o.lease = nil
	}
	o.busy, o.retryAt, o.wakeUntil = false, time.Time{}, time.Time{}
}

func (o *interactiveOwner) retireLocked() {
	peer, lock := o.peer, o.lock
	o.peer, o.lock, o.id = nil, nil, ""
	if o.stopIdentity != nil {
		o.stopIdentity()
	}
	if peer == nil {
		if lock != nil {
			_ = lock.Close()
		}
		return
	}
	peer.Shutdown()
	o.retiring.Add(1)
	go func() {
		defer o.retiring.Done()
		<-peer.Closed()
		if lock != nil {
			_ = lock.Close()
		}
	}()
}
