package vfs

import (
	"errors"
	"io/fs"
	"testing"
)

func TestFilesystem(t *testing.T) {
	// /proc is mounted on every Linux system, and is not in the list of names.
	if name, err := Filesystem("/proc"); name != "0x9fa0" || err != nil {
		t.Errorf("/proc is %q, %v", name, err)
	}
	if name, err := Filesystem(t.TempDir()); name == "" || err != nil {
		t.Errorf("the temporary directory is on %q, %v", name, err)
	}
	if _, err := Filesystem(t.TempDir() + "/missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a missing directory gave %v", err)
	}
	// Every Linux system has a tmpfs at /dev/shm, but a container may not.
	if name, err := Filesystem("/dev/shm"); err == nil && !InMemory(name) {
		t.Errorf("/dev/shm is on %q", name)
	}
	if InMemory("ext2/3/4") || InMemory("overlayfs") || InMemory("") {
		t.Error("a filesystem on disk counts as memory")
	}
}
