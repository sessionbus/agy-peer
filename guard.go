// SPDX-License-Identifier: MIT

package agy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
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

type launchGuard struct {
	read, write *os.File
}

func guardedCommand(self, native string, args []string, paths ...string) (*exec.Cmd, *launchGuard, error) {
	read, write, err := os.Pipe()
	if err != nil {
		return nil, nil, err
	}
	owned := make([]guardedSocket, 0, len(paths))
	for _, path := range paths {
		if socket, ok := inspectGuardedSocket(path); ok {
			owned = append(owned, socket)
		}
	}
	cleanup, _ := json.Marshal(owned)
	command := exec.Command(self, append([]string{"__guard", string(cleanup), native}, args...)...)
	command.ExtraFiles = []*os.File{read}
	return command, &launchGuard{read: read, write: write}, nil
}

func (g *launchGuard) stop() { _ = g.write.Close() }

func (g *launchGuard) close() {
	_ = g.read.Close()
	g.stop()
}

// RunGuard retains the foreground group and terminal that native AGY would
// otherwise inherit. The parent's write descriptor is never passed down.
func RunGuard(ctx context.Context, args []string) error {
	if len(args) < 2 || !filepath.IsAbs(args[1]) {
		return errors.New("AGY guard requires its owned native command")
	}
	var owned []guardedSocket
	if err := json.Unmarshal([]byte(args[0]), &owned); err != nil || len(owned) > 2 {
		return errors.New("invalid AGY guard socket list")
	}
	if err := unix.SetNonblock(guardFD, true); err != nil {
		return err
	}
	unix.CloseOnExec(guardFD)
	// The lane's inherited session lock is held by the guard until native
	// reaping. Exclude it from the native child and its descendants.
	if _, err := unix.FcntlInt(guardFD+1, unix.F_GETFD, 0); err == nil {
		unix.CloseOnExec(guardFD + 1)
	}
	attestation := os.NewFile(guardFD, "agy-owner-lifetime")
	var unused [1]byte
	if _, err := unix.Read(guardFD, unused[:]); !errors.Is(err, unix.EAGAIN) {
		attestation.Close()
		removeOwnedSockets(owned)
		return errors.New("AGY launch owner exited before native startup")
	}
	stopped := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, attestation)
		close(stopped)
	}()
	defer func() {
		_ = attestation.Close()
		<-stopped
	}()
	ctx, cancel := signal.NotifyContext(ctx, syscall.SIGHUP)
	defer cancel()
	// AGY receives these terminal signals directly in its foreground group.
	interrupts := make(chan os.Signal, 1)
	signal.Notify(interrupts, syscall.SIGINT, syscall.SIGQUIT)
	defer signal.Stop(interrupts)
	select {
	case <-stopped:
		removeOwnedSockets(owned)
		return errors.New("AGY launch owner exited before native startup")
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	command := exec.Command(args[1], args[2:]...)
	command.Stdin, command.Stdout, command.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := command.Start(); err != nil {
		return err
	}
	reaped := make(chan error, 1)
	go func() { reaped <- command.Wait() }()
	select {
	case err := <-reaped:
		return err
	case <-ctx.Done():
	case <-stopped:
	}
	defer removeOwnedSockets(owned)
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
