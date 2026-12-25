package vfs

import (
	"fmt"
	"io/fs"
	"syscall"
)

// The magic numbers of statfs(2). The ext family shares one.
var filesystems = map[uint32]string{
	0xef53: "ext2/3/4", 0x9123683e: "btrfs", 0x58465342: "xfs", 0x2fc12fc1: "zfs", 0xf2f52010: "f2fs",
	0x794c7630: "overlayfs", 0x01021994: tmpfs, 0x858458f6: ramfs, 0x6969: "nfs", 0x65735546: "fuse",
}

// Filesystem names the kind of filesystem that holds a directory of the host. An
// unknown one is named by its number.
func Filesystem(dir string) (string, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return "", &fs.PathError{Op: "statfs", Path: dir, Err: err}
	}
	magic := uint32(st.Type)
	if name, ok := filesystems[magic]; ok {
		return name, nil
	}
	return fmt.Sprintf("0x%x", magic), nil
}
