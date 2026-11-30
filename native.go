// SPDX-License-Identifier: MIT

package agy

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

const Product = "agy-peer"
const endpointEnv = "SESSIONBUS_AGY_MCP_ENDPOINT"
const hookEnv = "SESSIONBUS_AGY_HOOK_ENDPOINT"

var nativeID = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func nativeExecutable() (string, error) {
	path := os.Getenv("AGY_PEER_AGY_BIN")
	if path == "" {
		var err error
		path, err = exec.LookPath("agy")
		if err != nil {
			return "", err
		}
	}
	path, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	self, err := os.Executable()
	if err != nil {
		return "", err
	}
	selfInfo, err := os.Stat(self)
	if err != nil {
		return "", err
	}
	nativeInfo, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	lower := strings.ToLower(path)
	if os.SameFile(selfInfo, nativeInfo) || !nativeInfo.Mode().IsRegular() ||
		strings.Contains(lower, ".app/contents/macos/") {
		return "", errors.New("AGY peer requires the native Antigravity CLI executable")
	}
	return filepath.Abs(path)
}

func childEnvironment() []string {
	return slices.DeleteFunc(os.Environ(), func(entry string) bool {
		return strings.HasPrefix(entry, endpointEnv+"=") || strings.HasPrefix(entry, hookEnv+"=")
	})
}

func requireNativePlugin(ctx context.Context, executable string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, executable, "plugin", "list", "--json")
	output, err := cmd.Output()
	if err != nil {
		return errors.New("Antigravity CLI could not list installed plugins")
	}
	var entries []struct {
		Name    string
		Enabled bool
	}
	if json.Unmarshal(output, &entries) != nil {
		return errors.New("Antigravity CLI returned an invalid plugin list")
	}
	for _, entry := range entries {
		if entry.Name == "sessionbus-agy" && entry.Enabled {
			return nil
		}
	}
	return errors.New("the sessionbus-agy native plugin must be installed and enabled")
}
