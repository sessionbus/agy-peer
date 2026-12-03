// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"

	agy "github.com/sessionbus/agy-peer"
	"github.com/sessionbus/peer-common/host"
	"github.com/sessionbus/peer-common/peerversion"
)

func run() error {
	arguments, version, handled := peerversion.Resolve(agy.Product, filepath.Base(os.Args[0]), os.Args[1:])
	if handled && !host.LaneMode() {
		fmt.Fprintln(os.Stdout, version)
		return nil
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer cancel()
	if host.LaneMode() {
		if len(arguments) != 0 {
			return errors.New("AGY lane worker accepts no command-line arguments")
		}
		return agy.ServeLane(ctx)
	}
	if len(arguments) != 0 {
		switch arguments[0] {
		case "__guard":
			return agy.RunGuard(ctx, arguments[1:])
		case "__mcp":
			return agy.RunMCP(ctx, os.Stdin, os.Stdout)
		case "__hook":
			if len(arguments) == 2 {
				return agy.RunHook(arguments[1], os.Stdin, os.Stdout)
			}
			return errors.New("AGY hook requires an event name")
		case "__statusline":
			if len(arguments) == 2 {
				return agy.RunStatusline(ctx, arguments[1], os.Stdin, os.Stdout)
			}
			return errors.New("AGY statusline requires its private launch directory")
		case "__watch":
			if len(arguments) == 3 {
				return agy.RunLaunchWatcher(ctx, arguments[1], arguments[2], os.Stdout)
			}
			return errors.New("AGY watcher requires its private launch directory and arm")
		}
	}
	// The stock TUI handles foreground terminal interrupts itself.
	interrupts := make(chan os.Signal, 1)
	signal.Notify(interrupts, os.Interrupt)
	defer signal.Stop(interrupts)
	return agy.RunInteractive(ctx, arguments)
}

func main() {
	if err := run(); err != nil {
		var native *exec.ExitError
		if errors.As(err, &native) && native.ExitCode() >= 0 {
			os.Exit(native.ExitCode())
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
