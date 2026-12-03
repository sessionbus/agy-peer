// SPDX-License-Identifier: MIT

package agy

import (
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	guardPrepare  = 'P'
	guardCommit   = 'C'
	guardRollback = 'B'
	guardRelease  = 'R'
	guardAck      = 'A'
)

func unixFileConn(file *os.File) (*net.UnixConn, error) {
	c, err := net.FileConn(file)
	if err != nil {
		return nil, err
	}
	if connection, ok := c.(*net.UnixConn); ok {
		return connection, nil
	}
	_ = c.Close()
	return nil, errors.New("AGY guard requires a local Unix connection")
}

func guardSocketPair() (*os.File, *net.UnixConn, error) {
	syscall.ForkLock.RLock()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err == nil {
		unix.CloseOnExec(fds[0])
		unix.CloseOnExec(fds[1])
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		return nil, nil, err
	}
	parent := os.NewFile(uintptr(fds[0]), "agy-guard-parent")
	child := os.NewFile(uintptr(fds[1]), "agy-guard-child")
	control, err := unixFileConn(parent)
	_ = parent.Close()
	if err != nil {
		_ = child.Close()
		return nil, nil, err
	}
	return child, control, nil
}

func (g *launchGuard) lockRequest(op byte, lock *os.File) error {
	// The interactive owner's mutex serializes the whole prepare/replace/
	// commit sequence. A failed operation closes the channel without retry.
	if err := g.control.SetDeadline(time.Now().Add(time.Second)); err != nil {
		return err
	}
	var rights []byte
	if lock != nil {
		rights = unix.UnixRights(int(lock.Fd()))
	}
	n, ancillary, err := g.control.WriteMsgUnix([]byte{op}, rights, nil)
	runtime.KeepAlive(lock)
	if err != nil {
		return err
	}
	if n != 1 || ancillary != len(rights) {
		return io.ErrShortWrite
	}
	var reply [1]byte
	if _, err := io.ReadFull(g.control, reply[:]); err != nil {
		return err
	}
	if reply[0] != guardAck {
		return errors.New("AGY guard returned an invalid lock acknowledgement")
	}
	return nil
}

func guardLocks(control *net.UnixConn, active *os.File, ownerGone, nativeDone, released chan struct{}) {
	var pending *os.File
	defer func() {
		close(ownerGone)
		<-nativeDone
		closeGuardLock(active)
		closeGuardLock(pending)
		close(released)
	}()
	var data [1]byte
	oob := make([]byte, unix.CmsgSpace(4))
	for {
		n, length, flags, _, err := control.ReadMsgUnix(data[:], oob)
		file, valid := guardReceivedLock(oob[:length])
		if n != 1 || flags&unix.MSG_CTRUNC != 0 || err != nil || !valid {
			closeGuardLock(file)
			return
		}
		switch {
		case data[0] == guardPrepare && file != nil && pending == nil:
			pending = file
		case data[0] == guardCommit && file == nil && pending != nil:
			closeGuardLock(active)
			active, pending = pending, nil
		case data[0] == guardRollback && file == nil && pending != nil:
			closeGuardLock(pending)
			pending = nil
		case data[0] == guardRelease && file == nil && pending == nil:
			closeGuardLock(active)
			active = nil
		default:
			closeGuardLock(file)
			return
		}
		if n, err := control.Write([]byte{guardAck}); n != 1 || err != nil {
			return
		}
	}
}

func guardReceivedLock(raw []byte) (*os.File, bool) {
	if len(raw) == 0 {
		return nil, true
	}
	messages, err := unix.ParseSocketControlMessage(raw)
	if err != nil {
		return nil, false
	}
	valid := len(messages) == 1
	var descriptors []int
	for _, message := range messages {
		fds, err := unix.ParseUnixRights(&message)
		valid = valid && err == nil
		descriptors = append(descriptors, fds...)
	}
	if !valid || len(descriptors) != 1 {
		for _, fd := range descriptors {
			_ = unix.Close(fd)
		}
		return nil, false
	}
	unix.CloseOnExec(descriptors[0])
	return os.NewFile(uintptr(descriptors[0]), "agy-native-session-lock"), true
}

func closeGuardLock(file *os.File) {
	if file != nil {
		_ = file.Close()
	}
}
