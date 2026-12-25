// Package vfs is the only way durable code touches a filesystem.
//
// The log, metadata file, snapshot store, identity file and lock all go through
// FS, with no direct use of package os. That is what lets the simulator crash a
// node at any filesystem call and restart it from what survived.
//
// # What is durable
//
// Implementations and callers agree on this model, which is the weakest that
// POSIX filesystems give in practice:
//
//   - Written bytes are durable only after File.Sync returns nil. Before that, a
//     crash may keep all, some or none of them, or leave the last part torn.
//   - Truncate is durable only after File.Sync.
//   - Creating, renaming or removing a name is durable only after SyncDir on the
//     directory that holds it. Syncing the file is not enough. A rename within
//     one directory is atomic: after a crash the target is the old file or the
//     new one, never a mixture.
//   - Several unsynced name changes may survive a crash in any combination, not
//     only as a prefix in the order they were made. Where the order matters,
//     call SyncDir between them.
//   - MkdirAll needs SyncDir on the parent of each directory it created.
//
// # Errors
//
// A failed write, truncate, sync, rename or directory sync on consensus state is
// final. The caller returns the error up to the driver, which stops the node. It
// never retries, because after a failed fsync the kernel may drop the dirty
// pages and report success on the next call.
//
// The same holds for the next process. What it reads after a restart may be such
// a page or name: visible, but not durable, and a sync does not change that. So
// recovery never syncs a file or name to make it durable. It writes a new file.
//
// After an error callers may close files and nothing else. In particular they
// must not try to repair or remove what they were writing: recovery does that.
package vfs

import (
	"errors"
	"io"
)

// ErrCrashed is returned by every call once a CrashFS has crashed.
var ErrCrashed = errors.New("vfs: simulated crash")

// ErrLocked is returned by Lock when another holder has the lock.
var ErrLocked = errors.New("vfs: already locked")

// FS is a small filesystem. Names use forward slashes. All methods are safe for
// concurrent use. A missing name gives an error matching fs.ErrNotExist.
//
// Implementations start no goroutines, and results depend only on the calls
// made: List is sorted, for example.
type FS interface {
	// Create makes a new empty file for appending. It fails with fs.ErrExist if
	// the name exists.
	Create(name string) (File, error)
	// OpenAppend opens an existing file for appending and truncating.
	OpenAppend(name string) (File, error)
	// Open opens an existing file for reading. An open file stays readable
	// after its name is removed or replaced.
	Open(name string) (File, error)

	// Rename atomically replaces newName. Both are in the same directory.
	Rename(oldName, newName string) error
	Remove(name string) error
	MkdirAll(dir string) error
	// List returns the base names in dir in ascending byte order.
	List(dir string) ([]string, error)
	// SyncDir makes creations, renames and removals in dir durable.
	SyncDir(dir string) error

	// Lock takes an exclusive lock on name, creating it if needed, and does not
	// wait: it fails with ErrLocked. The lock ends when the Closer is closed or
	// the process dies, so a crash always releases it.
	Lock(name string) (io.Closer, error)
}

// File is an open file. One goroutine may write while others call ReadAt.
type File interface {
	io.ReaderAt
	// Write appends at the current end of the file, including after Truncate.
	// A short write returns an error. It fails on a file from FS.Open.
	io.Writer
	// Close does not sync.
	io.Closer
	// Sync makes the contents and size durable.
	Sync() error
	// Truncate shortens the file to size.
	Truncate(size int64) error
	Size() (int64, error)
}
