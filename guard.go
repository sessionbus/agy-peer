// SPDX-License-Identifier: MIT

package agy

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const guardFD = 3

var guardSocketName = regexp.MustCompile(`^[0-9a-f]{32}(-mcp)?[.]sock$`)

type guardedSocket struct {
	Path          string
	Device, Inode uint64
}

type guardSettings struct {
	Sockets       []guardedSocket
	InheritedLock bool
	Directory     *guardedDirectory `json:",omitempty"`
}

type launchGuard struct {
	child   *os.File
	control *net.UnixConn
}

func guardedCommand(self, native string, args []string, inheritedLock bool, directory string, paths ...string) (*exec.Cmd, *launchGuard, error) {
	settings := guardSettings{InheritedLock: inheritedLock}
	if directory != "" {
		data, err := inspectGuardedDirectory(directory)
		if err != nil {
			return nil, nil, err
		}
		settings.Directory = &data
	}
	child, control, err := guardSocketPair()
	if err != nil {
		return nil, nil, err
	}
	for _, path := range paths {
		if socket, ok := inspectGuardedSocket(path); ok {
			settings.Sockets = append(settings.Sockets, socket)
		}
	}
	cleanup, _ := json.Marshal(settings)
	command := exec.Command(self, append([]string{"__guard", string(cleanup), native}, args...)...)
	command.ExtraFiles = []*os.File{child}
	return command, &launchGuard{child: child, control: control}, nil
}

func (g *launchGuard) stop() { _ = g.control.Close() }

func (g *launchGuard) close() {
	_ = g.child.Close()
	g.stop()
}

// RunGuard retains the foreground group and terminal that native AGY would
// otherwise inherit. The parent's socket endpoint is never passed down.
func RunGuard(ctx context.Context, args []string) error {
	if len(args) < 2 || !filepath.IsAbs(args[1]) {
		return errors.New("AGY guard requires its owned native command")
	}
	var settings guardSettings
	if err := json.Unmarshal([]byte(args[0]), &settings); err != nil || len(settings.Sockets) > 2 {
		return errors.New("invalid AGY guard socket list")
	}
	if err := unix.SetNonblock(guardFD, true); err != nil {
		return err
	}
	if settings.Directory != nil {
		address, err := unix.Getpeername(guardFD)
		_, unixPeer := address.(*unix.SockaddrUnix)
		socketType, socketErr := unix.GetsockoptInt(guardFD, unix.SOL_SOCKET, unix.SO_TYPE)
		if err != nil || !unixPeer || socketErr != nil || socketType != unix.SOCK_STREAM {
			return errors.New("invalid AGY guard control socket")
		}
		if current, err := inspectGuardedDirectory(settings.Directory.Path); err != nil || current != *settings.Directory {
			return errors.New("AGY guard launch directory changed")
		}
		anchor, err := settings.Directory.open()
		if err != nil {
			return err
		}
		defer anchor.Close()
		defer settings.Directory.remove()
	}
	defer removeOwnedSockets(settings.Sockets)
	unix.CloseOnExec(guardFD)
	var lock *os.File
	if settings.InheritedLock {
		unix.CloseOnExec(guardFD + 1)
		lock = os.NewFile(guardFD+1, "agy-native-session-lock")
		defer lock.Close()
	}
	var next [1]byte
	if n, _, err := unix.Recvfrom(guardFD, next[:], unix.MSG_PEEK); (err == nil && n == 0) ||
		(err != nil && !errors.Is(err, unix.EAGAIN)) {
		return errors.New("AGY launch owner exited before native startup")
	}
	controlFile := os.NewFile(guardFD, "agy-owner-control")
	control, err := unixFileConn(controlFile)
	_ = controlFile.Close()
	if err != nil {
		return err
	}
	defer control.Close()
	ctx, cancel := signal.NotifyContext(ctx, syscall.SIGHUP)
	defer cancel()
	// AGY receives these terminal signals directly in its foreground group.
	interrupts := make(chan os.Signal, 1)
	signal.Notify(interrupts, syscall.SIGINT, syscall.SIGQUIT)
	defer signal.Stop(interrupts)
	if err := ctx.Err(); err != nil {
		return err
	}
	command := exec.Command(args[1], args[2:]...)
	command.Stdin, command.Stdout, command.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := command.Start(); err != nil {
		return err
	}
	stopped, nativeDone, locksReleased := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go guardLocks(control, lock, stopped, nativeDone, locksReleased)
	defer func() {
		close(nativeDone)
		_ = control.Close()
		<-locksReleased
	}()
	reaped := make(chan error, 1)
	go func() { reaped <- command.Wait() }()
	select {
	case err := <-reaped:
		return err
	case <-ctx.Done():
	case <-stopped:
	}
	select {
	case err := <-reaped:
		return err
	default:
	}
	// Signal only the child that this invocation started and still owns.
	_ = command.Process.Signal(syscall.SIGTERM)
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case err := <-reaped:
		return err
	case <-timer.C:
		_ = command.Process.Kill()
		return <-reaped
	}
}

func inspectGuardedSocket(path string) (guardedSocket, bool) {
	var stat unix.Stat_t
	if !filepath.IsAbs(path) || filepath.Base(filepath.Dir(path)) != "lanes" ||
		!guardSocketName.MatchString(filepath.Base(path)) || unix.Lstat(path, &stat) != nil ||
		stat.Mode&unix.S_IFMT != unix.S_IFSOCK || int(stat.Uid) != os.Getuid() {
		return guardedSocket{}, false
	}
	return guardedSocket{Path: path, Device: uint64(stat.Dev), Inode: stat.Ino}, true
}

func removeOwnedSockets(owned []guardedSocket) {
	for _, original := range owned {
		if current, ok := inspectGuardedSocket(original.Path); ok && current == original {
			_ = os.Remove(original.Path)
		}
	}
}
