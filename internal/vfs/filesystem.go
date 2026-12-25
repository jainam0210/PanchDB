package vfs

const (
	tmpfs = "tmpfs"
	ramfs = "ramfs"
)

// InMemory says that a filesystem, as named by Filesystem, keeps its files in
// memory. A sync there succeeds and makes nothing durable. A layered filesystem
// such as overlayfs is named itself, whatever is below it.
func InMemory(filesystem string) bool { return filesystem == tmpfs || filesystem == ramfs }
