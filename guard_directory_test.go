// SPDX-License-Identifier: MIT

package agy

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestGuardRemovesOnlyItsOriginalLaunchDirectory(t *testing.T) {
	for _, replacement := range []string{"none", "directory", "symlink"} {
		t.Run(replacement, func(t *testing.T) {
			cache := t.TempDir()
			parent := filepath.Join(cache, "sessionbus", "agy")
			if err := os.MkdirAll(parent, 0700); err != nil {
				t.Fatal(err)
			}
			path, sibling := filepath.Join(parent, "peer-1"), filepath.Join(parent, "peer-2")
			for _, dir := range []string{path, sibling} {
				if err := os.Mkdir(dir, 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "owner"), []byte("owned"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Mkdir(filepath.Join(path, "watch"), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(sibling, filepath.Join(path, "watch", "outside")); err != nil {
				t.Fatal(err)
			}
			if _, err := inspectGuardedDirectoryIn(t.TempDir(), path); err == nil {
				t.Fatal("accepted a directory outside the user cache")
			}
			dir, err := inspectGuardedDirectoryIn(cache, path)
			if err != nil {
				t.Fatal(err)
			}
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
					if err == nil {
						err = os.WriteFile(filepath.Join(path, "replacement"), []byte("keep"), 0600)
					}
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

			dir.remove(anchor)
			dir.remove(anchor)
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
			if replacement == "directory" {
				if body, err := os.ReadFile(filepath.Join(path, "replacement")); err != nil || string(body) != "keep" {
					t.Fatalf("replacement's contents were touched: %q, %v", body, err)
				}
			}
		})
	}
}

func TestGuardLaunchDirectoryRejectsWrongNameAndMode(t *testing.T) {
	cache := t.TempDir()
	parent := filepath.Join(cache, "sessionbus", "agy")
	if err := os.MkdirAll(parent, 0700); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []struct {
		name string
		mode os.FileMode
	}{{"unrelated", 0700}, {"peer-23", 0755}} {
		path := filepath.Join(parent, invalid.name)
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, invalid.mode); err != nil {
			t.Fatal(err)
		}
		if _, err := inspectGuardedDirectoryIn(cache, path); err == nil {
			t.Fatalf("accepted %s with mode %o", invalid.name, invalid.mode)
		}
	}
}
