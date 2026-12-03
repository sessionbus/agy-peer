// SPDX-License-Identifier: MIT

package agy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const watcherLeaseFilename = "watcher-lease.json"

type watcherLease struct {
	Directory string
	SessionID string
}

func watcherCommand(executable, directory string) string {
	return shellQuote(executable) + " __watch " + shellQuote(directory)
}

func watcherPermission(executable, directory string) string {
	return "command(regex:^" + regexp.QuoteMeta(watcherCommand(executable, directory)) + "$)"
}

func writeWatcherLease(directory, watcher, id string) error {
	return publishLaunchFile(directory, watcherLeaseFilename, watcherLease{Directory: filepath.Base(watcher), SessionID: id})
}

func RunLaunchWatcher(ctx context.Context, directory string, output io.Writer) error {
	if !filepath.IsAbs(directory) || filepath.Clean(directory) != directory {
		return errors.New("invalid AGY watcher launch directory")
	}
	data, err := os.ReadFile(filepath.Join(directory, watcherLeaseFilename))
	if err != nil {
		return err
	}
	var lease watcherLease
	if json.Unmarshal(data, &lease) != nil || !strings.HasPrefix(lease.Directory, "watch-") ||
		filepath.Base(lease.Directory) != lease.Directory {
		return errors.New("invalid AGY watcher lease")
	}
	return RunWatcher(ctx, filepath.Join(directory, lease.Directory), lease.SessionID, output)
}

// RunWatcher runs only as a native AGY daemon task. Completing with stdout
// lets AGY notify its own model. The launcher never accesses AGY's RPC auth.
func RunWatcher(ctx context.Context, directory, id string, output io.Writer) error {
	if !nativeID.MatchString(id) || id != os.Getenv("ANTIGRAVITY_CONVERSATION_ID") {
		return errors.New("AGY watcher does not own this conversation")
	}
	if info, err := os.Lstat(directory); err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		return errors.New("invalid AGY watcher directory")
	}
	owner := filepath.Join(filepath.Dir(directory), "owner")
	if !freshOwner(owner) {
		return errors.New("AGY watcher launch has expired")
	}
	ready := filepath.Join(directory, "ready")
	inbox := filepath.Join(directory, "delivery")
	claim := filepath.Join(directory, "claim")
	acquired, err := os.OpenFile(claim, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_ = acquired.Close()
	if err := os.WriteFile(ready, nil, 0600); err != nil {
		return err
	}
	defer os.Remove(ready)
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		body, err := os.ReadFile(inbox)
		if err == nil {
			if err = os.Remove(inbox); err != nil {
				return err
			}
			_, err = output.Write(body)
			return err
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case now := <-ticker.C:
			if !freshOwner(owner) {
				return nil
			}
			if err := os.Chtimes(ready, now, now); err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return nil
				}
				return err
			}
		}
	}
}

func freshOwner(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular() && time.Since(info.ModTime()) < ownerTimeout
}

func writeMailbox(directory, text string) error {
	file, err := os.CreateTemp(directory, ".delivery-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := io.WriteString(file, text)
	syncErr := file.Sync()
	if err := errors.Join(writeErr, syncErr, file.Close()); err != nil {
		return err
	}
	return os.Link(file.Name(), filepath.Join(directory, "delivery"))
}
