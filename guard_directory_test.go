// SPDX-License-Identifier: MIT

package agy

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestGuardRemovesOnlyItsOriginalLaunchDirectory(t *testing.T) {
	for _, replacement := range []string{"none", "directory", "symlink"} {
		t.Run(replacement, func(t *testing.T) {
			parent := t.TempDir()
			path, sibling := filepath.Join(parent, "peer-1"), filepath.Join(parent, "peer-2")
			for _, dir := range []string{path, sibling} {
				if err := os.Mkdir(dir, 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "owner"), []byte("owned"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := inspectGuardedDirectory(path); err == nil {
				t.Fatal("accepted a directory outside the user cache")
			}
			var stat unix.Stat_t
			if err := unix.Lstat(path, &stat); err != nil {
				t.Fatal(err)
			}
			dir := guardedDirectory{Path: path, Device: uint64(stat.Dev), Inode: stat.Ino}
			anchor, err := dir.open()
			if err != nil {
				t.Fatal(err)
			}
			defer anchor.Close()

			if replacement != "none" {
				if err := os.Rename(path, filepath.Join(parent, "moved-original")); err != nil {
					t.Fatal(err)
				}
				if replacement == "directory" {
					err = os.Mkdir(path, 0700)
				} else {
					err = os.Symlink(sibling, path)
				}
				if err != nil {
					t.Fatal(err)
				}
				if other, err := dir.open(); err == nil {
					other.Close()
					t.Fatal("opened a replacement directory")
				}
			}

			dir.remove()
			dir.remove()
			if _, err := os.Stat(filepath.Join(sibling, "owner")); err != nil {
				t.Fatalf("unrelated directory was touched: %v", err)
			}
			if replacement == "none" {
				if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("owned directory was not reclaimed: %v", err)
				}
			} else if _, err := os.Lstat(path); err != nil {
				t.Fatalf("changed path was removed: %v", err)
			}
			if leftover, err := filepath.Glob(filepath.Join(parent, ".guard-*")); err != nil || len(leftover) != 0 {
				t.Fatalf("quarantine residue: %v, %v", leftover, err)
			}
		})
	}
}
