// SPDX-License-Identifier: MIT

package agy

import (
	"context"
	"encoding/json"
	"errors"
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
		if o.peer != nil {
			title := o.title
			if status.Title != nil {
				title = o.titleForStatus(id, status.Title)
			}
			if title != o.title {
				ctx, cancel := context.WithTimeout(o.ctx, 750*time.Millisecond)
				err := o.peer.Rehello(ctx, title, o.identityInfo())
				cancel()
				if err != nil {
					return
				}
				o.title = title
			}
			o.acceptLaunchTitle(id, status.Title)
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

// AGY reports a title without its origin. Keep the requested launch name
// through the first native title, then follow changes to that native title.
func (o *interactiveOwner) titleForStatus(id string, title *string) string {
	var native string
	if title != nil {
		native = strings.TrimSpace(*title)
	}
	if id == o.launchNamedID && (native == "" || !o.launchTitleObserved || native == o.launchNativeTitle) {
		return o.name
	}
	return o.nativeBusTitle(id, native)
}

func (o *interactiveOwner) acceptLaunchTitle(id string, title *string) {
	if id != o.launchNamedID {
		return
	}
	var native string
	if title != nil {
		native = strings.TrimSpace(*title)
	}
	if !o.launchTitleObserved {
		// An explicit resume can load a saved conversation with no title.
		// A matching native status establishes that empty baseline. Fresh
		// conversations can still be waiting for their first generated title.
		if native == "" && (!o.launchResumed || o.status.ConversationID == nil || *o.status.ConversationID != id) {
			return
		}
		o.launchNativeTitle, o.launchTitleObserved = native, true
	} else if native != "" && native != o.launchNativeTitle {
		o.launchNamedID, o.launchNativeTitle = "", ""
		o.launchTitleObserved, o.launchResumed = false, false
	}
}

func (o *interactiveOwner) nativeBusTitle(id, title string) string {
	title = strings.TrimSpace(title)
	if o.validateIdentity(id, title) != nil {
		// A native title outside the protocol's name constraints cannot
		// prevent the actual conversation from remaining addressable by ID.
		return ""
	}
	return title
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

func (o *interactiveOwner) bindLocked(id string) (err error) {
	lock := o.lock
	if lock == nil || id != o.expectedID {
		lock, err = host.AcquireSessionLock(o.socket, "agy", id)
		if err != nil {
			return err
		}
	}
	defer func() {
		if err != nil && lock != o.lock {
			_ = lock.Close()
		}
	}()
	var nativeTitle *string
	if o.status.ConversationID != nil && *o.status.ConversationID == id {
		nativeTitle = o.status.Title
	}
	namedLaunch := !o.attached && o.name != ""
	title := o.titleForStatus(id, nativeTitle)
	if namedLaunch {
		title = o.name
	}
	if err := o.validateIdentity(id, title); err != nil {
		return err
	}
	prepared := false
	if o.guard != nil {
		if err := o.guard.lockRequest(guardPrepare, lock.File()); err != nil {
			o.guard.stop()
			return fmt.Errorf("protect AGY native conversation: %w", err)
		}
		prepared = true
		defer func() {
			if prepared {
				if rollbackErr := o.guard.lockRequest(guardRollback, nil); rollbackErr != nil {
					o.guard.stop()
					err = errors.Join(err, fmt.Errorf("roll back AGY native conversation ownership: %w", rollbackErr))
				}
			}
		}()
	}
	identity := o.identity(id, title)
	peer := o.peer
	if peer == nil {
		// ConnectPeerContext consumes the socket environment value. A later
		// native conversation must use this launch's original daemon too.
		if err := os.Setenv(host.SocketEnv, o.socket); err != nil {
			return err
		}
		peer, err = kit.ConnectPeerContext(o.ctx, identity, o.deliver)
		if err != nil {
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
			if peer.Err() != nil || o.ctx.Err() != nil {
				return err
			}
			select {
			case <-peer.Closed():
				return err
			default:
			}
		}
	}
	if o.guard != nil {
		// Once commit is attempted, a missing ACK leaves ownership uncertain.
		prepared = false
		if err := o.guard.lockRequest(guardCommit, nil); err != nil {
			o.guard.stop()
			if o.peer == nil {
				o.stopPeerLocked(peer, nil)
			}
			return fmt.Errorf("commit AGY native conversation ownership: %w", err)
		}
	}
	if o.lock != nil && lock != o.lock {
		_ = o.lock.Close()
	}
	o.id, o.title, o.peer, o.lock = id, title, peer, lock
	if namedLaunch {
		o.launchNamedID = id
		o.launchResumed = o.expectedID == id
	}
	o.acceptLaunchTitle(id, nativeTitle)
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
	if !o.closed && lock != nil && o.guard != nil {
		if err := o.guard.lockRequest(guardRelease, nil); err != nil {
			o.guard.stop()
		}
	}
	o.stopPeerLocked(peer, lock)
}

func (o *interactiveOwner) stopPeerLocked(peer *kit.Peer, lock *host.SessionLock) {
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
