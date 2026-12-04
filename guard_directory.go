// SPDX-License-Identifier: MIT

package agy

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"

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
	parent := filepath.Join(cache, "sessionbus", "agy")
	var stat unix.Stat_t
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || filepath.Dir(path) != parent ||
		!guardDirectoryName.MatchString(filepath.Base(path)) || unix.Lstat(path, &stat) != nil ||
		!privateGuardDirectory(stat) {
		return guardedDirectory{}, errors.New("invalid AGY guard launch directory")
	}
	return guardedDirectory{Path: path, Device: uint64(stat.Dev), Inode: stat.Ino}, nil
}

func privateGuardDirectory(stat unix.Stat_t) bool {
	return stat.Mode&unix.S_IFMT == unix.S_IFDIR && stat.Mode&0777 == 0700 && int(stat.Uid) == os.Getuid()
}

func (d guardedDirectory) matches(stat unix.Stat_t) bool {
	return privateGuardDirectory(stat) && uint64(stat.Dev) == d.Device && stat.Ino == d.Inode
}

func (d guardedDirectory) open() (*os.File, error) {
	fd, err := unix.Open(d.Path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil || !d.matches(stat) {
		_ = unix.Close(fd)
		return nil, errors.New("AGY guard launch directory changed")
	}
	return os.NewFile(uintptr(fd), d.Path), nil
}

// Keep the opened directory alive until cleanup returns, so its inode cannot
// be reused. Verify the moved directory before recursively removing it.
func (d guardedDirectory) remove() {
	var stat unix.Stat_t
	if unix.Lstat(d.Path, &stat) != nil || !d.matches(stat) {
		return
	}
	staging, err := os.MkdirTemp(filepath.Dir(d.Path), ".guard-")
	if err != nil {
		return
	}
	defer os.Remove(staging)
	leaf := filepath.Join(staging, "launch")
	if err := os.Rename(d.Path, leaf); err != nil {
		return
	}
	if unix.Lstat(leaf, &stat) == nil && d.matches(stat) {
		_ = os.RemoveAll(leaf)
	}
}
