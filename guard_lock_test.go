// SPDX-License-Identifier: MIT

package agy

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestGuardKeepsPreparedAndCurrentLocksThroughOwnerLoss(t *testing.T) {
	for _, commit := range []bool{false, true} {
		t.Run(map[bool]string{false: "owner loss before commit", true: "owner loss after commit"}[commit], func(t *testing.T) {
			child, parent, err := guardSocketPair()
			if err != nil {
				t.Fatal(err)
			}
			control, err := unixFileConn(child)
			_ = child.Close()
			if err != nil {
				_ = parent.Close()
				t.Fatal(err)
			}
			guard := &launchGuard{control: parent}
			oldPath := filepath.Join(t.TempDir(), "old")
			newPath := filepath.Join(t.TempDir(), "new")
			oldLock, err := fixtureFlock(oldPath)
			if err != nil {
				t.Fatal(err)
			}
			newLock, err := fixtureFlock(newPath)
			if err != nil {
				_ = oldLock.Close()
				t.Fatal(err)
			}
			defer newLock.Close()
			defer oldLock.Close()
			stopped, reaped, released := make(chan struct{}), make(chan struct{}), make(chan struct{})
			go guardLocks(control, nil, stopped, reaped, released)
			defer func() {
				_ = control.Close()
				guard.stop()
				<-released
			}()
			defer close(reaped)
			if err := guard.lockRequest(guardPrepare, oldLock); err != nil {
				t.Fatal(err)
			}
			if err := guard.lockRequest(guardCommit, nil); err != nil {
				t.Fatal(err)
			}
			if err := guard.lockRequest(guardPrepare, newLock); err != nil {
				t.Fatal(err)
			}
			if commit {
				if err := guard.lockRequest(guardCommit, nil); err != nil {
					t.Fatal(err)
				}
			}
			_ = oldLock.Close()
			_ = newLock.Close()
			guard.stop()
			select {
			case <-stopped:
			case <-time.After(time.Second):
				t.Fatal("guard did not see owner loss")
			}
			assertFixtureLock(t, oldPath, !commit)
			assertFixtureLock(t, newPath, true)
		})
	}
}

func fixtureFlock(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	err = unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if err != nil {
		_ = file.Close()
	}
	return file, err
}

func assertFixtureLock(t *testing.T, path string, held bool) {
	t.Helper()
	file, err := fixtureFlock(path)
	if err == nil {
		_ = file.Close()
	}
	if held && !errors.Is(err, unix.EWOULDBLOCK) || !held && err != nil {
		t.Fatalf("lock %q held=%t, acquire result %v", path, held, err)
	}
}
