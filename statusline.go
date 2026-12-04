// SPDX-License-Identifier: MIT

package agy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"

	"golang.org/x/sys/unix"
)

const statusFilename = "native-status.json"
const statusCommandFilename = "statusline-command"

type nativeStatus struct {
	ConversationID *string `json:"conversation_id"`
	Title          *string `json:"conversation_title,omitempty"`
	AgentState     string  `json:"agent_state,omitempty"`
	ObservedAt     int64   `json:"observed_at,omitempty"`
}

func monotonicStatusTime() int64 {
	var now unix.Timespec
	if unix.ClockGettime(unix.CLOCK_MONOTONIC, &now) != nil {
		return 0
	}
	return now.Nano()
}

// Keep native statusline presentation and invoke the existing user command
// with its original payload when one is enabled. Only the private identity
// and lifecycle fields the owner uses are recorded separately.
func configureStatusline(directory, executable, userSettings string) error {
	path := filepath.Join(directory, "settings.json")
	local, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var settings map[string]json.RawMessage
	if err = json.Unmarshal(local, &settings); err != nil {
		return err
	}
	status := make(map[string]json.RawMessage)
	if data, err := os.ReadFile(userSettings); err == nil {
		var native struct{ StatusLine json.RawMessage }
		if json.Unmarshal(data, &native) == nil {
			mergeStatusline(status, native.StatusLine)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	mergeStatusline(status, settings["statusLine"])
	var original string
	var enabled = true
	_ = json.Unmarshal(status["enabled"], &enabled)
	_ = json.Unmarshal(status["command"], &original)
	if enabled && original != "" {
		if err := os.WriteFile(filepath.Join(directory, statusCommandFilename), []byte(original), 0600); err != nil {
			return err
		}
	} else {
		status["stack_with_default"], _ = json.Marshal(enabled)
		delete(status, "padding")
	}
	status["enabled"] = json.RawMessage("true")
	status["type"] = json.RawMessage(`"command"`)
	status["command"], _ = json.Marshal(shellQuote(executable) + " __statusline " + shellQuote(directory))
	settings["statusLine"], _ = json.Marshal(status)
	merged, err := json.Marshal(settings)
	if err != nil {
		return err
	}
	return os.WriteFile(path, merged, 0600)
}

func mergeStatusline(settings map[string]json.RawMessage, raw json.RawMessage) {
	var object map[string]json.RawMessage
	if json.Unmarshal(raw, &object) == nil {
		for key, value := range object {
			settings[key] = value
		}
	} else if bytes.Equal(bytes.TrimSpace(raw), []byte("false")) || bytes.Equal(bytes.TrimSpace(raw), []byte("true")) {
		settings["enabled"] = raw
		delete(settings, "command")
	}
}

func RunStatusline(ctx context.Context, directory string, input io.Reader, output io.Writer) error {
	started := monotonicStatusTime()
	body, err := io.ReadAll(io.LimitReader(input, maxACPFrame+1))
	if err != nil {
		return err
	}
	if len(body) > maxACPFrame {
		return errors.New("AGY statusline payload exceeds size limit")
	}
	var status nativeStatus
	if started != 0 && json.Unmarshal(body, &status) == nil && status.valid() {
		// Native continues rendering after owner exit or a failed observation.
		// Keeping this best effort also keeps the user's statusline available.
		status.ObservedAt = started
		_ = publishNativeStatus(directory, status)
	}
	original, err := os.ReadFile(filepath.Join(directory, statusCommandFilename))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", string(original))
	cmd.Stdin, cmd.Stdout, cmd.Stderr = bytes.NewReader(body), output, os.Stderr
	return cmd.Run()
}

func (s nativeStatus) valid() bool {
	return s.ConversationID != nil && (*s.ConversationID == "" || nativeID.MatchString(*s.ConversationID))
}

func publishNativeStatus(directory string, status nativeStatus) error {
	lock, err := os.OpenFile(filepath.Join(directory, ".status-lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX); err != nil {
		return err
	}
	var previous nativeStatus
	if data, err := os.ReadFile(filepath.Join(directory, statusFilename)); err == nil &&
		json.Unmarshal(data, &previous) == nil && previous.ObservedAt > status.ObservedAt {
		return nil
	}
	return publishLaunchFile(directory, statusFilename, status)
}

func publishLaunchFile(directory, name string, value any) error {
	file, err := os.CreateTemp(directory, "."+name+"-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = errors.Join(json.NewEncoder(file).Encode(value), file.Close())
	if err != nil {
		return err
	}
	return os.Rename(file.Name(), filepath.Join(directory, name))
}
