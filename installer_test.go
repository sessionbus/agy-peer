// SPDX-License-Identifier: MIT

package agy

import (
	"crypto/sha256"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestReleaseInstaller(t *testing.T) {
	const firstRevision = "af09b7f31839f7413b1efc0dcc64a29ea5f1251d\n"
	const fakeInstall = `#!/bin/sh
printf '%s\n' "${1##*/}" > "$AGY_INSTALL_TEST_RESULT"
`
	for _, test := range []struct {
		name, role, version, want, failure string
		legacy, badSum, duplicateSum       bool
	}{
		{name: "standard archive", role: "agy", version: "v0.1.1", want: "\n"},
		{name: "published first archive", legacy: true, version: "v0.1.0", want: "agy-peer\n"},
		{name: "legacy archive at later tag", legacy: true, version: "v0.1.1", failure: "invalid agy peer release archive"},
		{name: "wrong role", role: "grok", version: "v0.1.1", failure: "invalid agy peer release archive"},
		{name: "bad checksum", role: "agy", version: "v0.1.1", badSum: true, failure: "release checksum mismatch"},
		{name: "duplicate checksum", role: "agy", version: "v0.1.1", duplicateSum: true, failure: "ambiguous release checksum"},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			payload := filepath.Join(root, "payload")
			if err := os.MkdirAll(filepath.Join(payload, "scripts"), 0700); err != nil {
				t.Fatal(err)
			}
			write := func(path, contents string, mode os.FileMode) {
				t.Helper()
				if err := os.WriteFile(path, []byte(contents), mode); err != nil {
					t.Fatal(err)
				}
			}
			members := []string{"agy-peer", "SOURCE.txt"}
			write(filepath.Join(payload, "agy-peer"), "fixture", 0700)
			write(filepath.Join(payload, "SOURCE.txt"), firstRevision, 0600)
			if test.legacy {
				write(filepath.Join(payload, "scripts", "install"), fakeInstall, 0700)
				members = append(members, "scripts")
			} else {
				write(filepath.Join(payload, "ROLE"), test.role+"\n", 0600)
				write(filepath.Join(payload, "install"), fakeInstall, 0700)
				members = append(members, "ROLE", "install")
			}
			asset := "agy-peer-" + runtime.GOOS + "-" + runtime.GOARCH + ".tar.gz"
			archive := filepath.Join(root, asset)
			args := append([]string{"-czf", archive, "-C", payload}, members...)
			if out, err := exec.Command("tar", args...).CombinedOutput(); err != nil {
				t.Fatalf("tar: %v: %s", err, out)
			}
			blob, err := os.ReadFile(archive)
			if err != nil {
				t.Fatal(err)
			}
			if test.badSum {
				blob = []byte("not the archive")
			}
			line := fmt.Sprintf("%x  %s\n", sha256.Sum256(blob), asset)
			if test.duplicateSum {
				line += line
			}
			write(filepath.Join(root, "SHA256SUMS"), line, 0600)
			result := filepath.Join(root, "result")
			cmd := exec.Command("sh", "scripts/install-agy.sh")
			cmd.Env = append(os.Environ(), "SESSIONBUS_DOWNLOAD_ROOT="+(&url.URL{Scheme: "file", Path: root}).String(),
				"SESSIONBUS_VERSION="+test.version, "AGY_INSTALL_TEST_RESULT="+result)
			out, err := cmd.CombinedOutput()
			if test.failure != "" {
				if err == nil || !strings.Contains(strings.ToLower(string(out)), test.failure) {
					t.Fatalf("expected %q, got %v: %s", test.failure, err, out)
				}
				if _, err := os.Stat(result); !os.IsNotExist(err) {
					t.Fatalf("rejected archive reached installer: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("installer: %v: %s", err, out)
			}
			written, err := os.ReadFile(result)
			if err != nil || string(written) != test.want {
				t.Fatalf("installer result %q: %v", written, err)
			}
		})
	}
}
