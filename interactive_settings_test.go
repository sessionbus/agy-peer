// SPDX-License-Identifier: MIT

package agy

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestManagedToolSettingsUsesPrivateExactGrant(t *testing.T) {
	directory := t.TempDir()
	literal := []string{"--model", "--settings", "--", "--settings=literal prompt"}
	args, err := managedToolSettings(literal, directory)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "settings.json")
	if want := append([]string{"--settings=" + path}, literal...); !slices.Equal(args, want) {
		t.Fatalf("native argv = %q, want %q", args, want)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("settings mode = %o", info.Mode().Perm())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(data), `{"permissions":{"allow":["mcp(sessionbus-agy_sessionbus/sessionbus)"]}}`; got != want {
		t.Fatalf("managed settings = %q, want %q", got, want)
	}
}

func TestManagedToolSettingsPreservesLastCallerDocument(t *testing.T) {
	const input = `{"altScreenMode":"never","permissions":{"allow":["command(git status)","mcp(sessionbus-agy_sessionbus/sessionbus)"],"ask":["mcp(other/*)"],"deny":["mcp(sessionbus-agy_sessionbus/sessionbus)"]}}`
	t.Chdir(t.TempDir())
	name := "my settings.json"
	if err := os.WriteFile(name, []byte(input), 0600); err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	args, err := managedToolSettings([]string{"--settings", "{overridden-invalid", "-settings=" + name, "--prompt-interactive", "hello"}, directory)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "settings.json")
	if !slices.Equal(args, []string{"--settings=" + path, "--prompt-interactive", "hello"}) {
		t.Fatalf("native argv = %q", args)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var output struct {
		AltScreenMode string
		Permissions   struct{ Allow, Ask, Deny []string }
	}
	if err := json.Unmarshal(data, &output); err != nil {
		t.Fatal(err)
	}
	if output.AltScreenMode != "never" ||
		!slices.Equal(output.Permissions.Allow, []string{"command(git status)", managedToolPermission}) ||
		!slices.Equal(output.Permissions.Ask, []string{"mcp(other/*)"}) ||
		!slices.Equal(output.Permissions.Deny, []string{managedToolPermission}) {
		t.Fatalf("caller settings changed: %s", data)
	}
	original, err := os.ReadFile(name)
	if err != nil || string(original) != input {
		t.Fatalf("caller file changed: %q %v", original, err)
	}
}

func TestManagedToolSettingsRejectsInvalidCallerBeforeWriting(t *testing.T) {
	for _, args := range [][]string{
		{"--settings"},
		{"--settings", "{invalid"},
		{"--settings", `{"permissions":{"allow":"mcp(*)"}}`},
		{"--settings", filepath.Join(t.TempDir(), "missing.json")},
	} {
		directory := t.TempDir()
		if _, err := managedToolSettings(args, directory); err == nil {
			t.Fatalf("accepted invalid caller settings %q", args)
		}
		files, err := os.ReadDir(directory)
		if err != nil || len(files) != 0 {
			t.Fatalf("failed projection left settings files: %v %v", files, err)
		}
	}
}
