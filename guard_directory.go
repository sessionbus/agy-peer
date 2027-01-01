// SPDX-License-Identifier: MIT

package agy

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"syscall"

	"golang.org/x/sys/unix"
)

var guardDirectoryName = regexp.MustCompile(`^peer-[0-9]+$`)

type guardedDirectory struct {
	Path          string
	Device, Inode uint64
}

func inspectGuardedDirectory(path string) (guardedDirectory, error) {
	cache, err := os.UserCacheDir()
	if err != nil {
		return guardedDirectory{}, err
	}
	return inspectGuardedDirectoryIn(cache, path)
}

func inspectGuardedDirectoryIn(cache, path string) (guardedDirectory, error) {
	parent := filepath.Join(cache, "sessionbus", "agy")
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || filepath.Dir(path) != parent ||
		!guardDirectoryName.MatchString(filepath.Base(path)) {
		return guardedDirectory{}, errors.New("invalid AGY guard launch directory")
	}
	info, err := os.Lstat(path)
	if err != nil {
		return guardedDirectory{}, err
	}
	stat, ok := privateDirectoryStat(info)
	if !ok {
		return guardedDirectory{}, errors.New("invalid AGY guard launch directory")
	}
	return guardedDirectory{Path: path, Device: uint64(stat.Dev), Inode: stat.Ino}, nil
}

func privateDirectoryStat(info fs.FileInfo) (*syscall.Stat_t, bool) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return stat, ok && info.IsDir() && info.Mode().Perm() == 0700 && int(stat.Uid) == os.Getuid()
}

func (d guardedDirectory) matches(info fs.FileInfo) bool {
	stat, ok := privateDirectoryStat(info)
	return ok && uint64(stat.Dev) == d.Device && stat.Ino == d.Inode
}

func (d guardedDirectory) atPath() bool {
	info, err := os.Lstat(d.Path)
	return err == nil && d.matches(info)
}

func (d guardedDirectory) open() (*os.Root, error) {
	if !d.atPath() {
		return nil, errors.New("AGY guard launch directory changed")
	}
	root, err := os.OpenRoot(d.Path)
	if err != nil {
		return nil, err
	}
	if info, err := root.Stat("."); err != nil || !d.matches(info) {
		_ = root.Close()
		return nil, errors.New("AGY guard launch directory changed")
	}
	return root, nil
}

func (d guardedDirectory) remove(root *os.Root) {
	if !d.atPath() {
		return
	}
	// OpenRoot keeps the traversal attached to the original directory even
	// if the pathname changes. WalkDir leaves symlinks untraversed.
	var entries []string
	err := fs.WalkDir(root.FS(), ".", func(path string, _ fs.DirEntry, err error) error {
		if err == nil && path != "." {
			entries = append(entries, path)
		}
		return err
	})
	if err != nil {
		return
	}
	for i := len(entries) - 1; i >= 0; i-- {
		if err := root.Remove(entries[i]); err != nil && !errors.Is(err, os.ErrNotExist) {
			return
		}
	}
	if d.atPath() {
		_ = unix.Rmdir(d.Path)
	}
}
