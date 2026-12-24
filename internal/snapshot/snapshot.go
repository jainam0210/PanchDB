// Package snapshot stores snapshot files. It owns the file format, that is the
// header, position and whole-file checksum. The body is opaque here: internal/kv
// writes and reads it.
//
// # Ordering rules (SPEC sections 6.5 and 7)
//
//   - A file is written under a temporary name, synced, renamed, the directory
//     synced, and then read back and verified. Only after that is it reported
//     as taken, and only after that may the log be compacted.
//   - A received snapshot becomes current (Install) before the log changes.
//   - Older snapshots are removed (Prune) only after a newer one is current.
//   - Temporary and staged files end in .tmp. They mean nothing after a crash,
//     and Open removes them.
//
// All disk access goes through vfs.FS, and no method starts a goroutine: a
// caller that wants the work in the background runs it there. An error from a
// write, sync or rename is final, and the node must stop. The exception is
// Staging, whose files are not consensus state until Install.
package snapshot

import (
	"errors"
	"io"

	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

var (
	// ErrCorrupt means that a snapshot failed verification.
	ErrCorrupt = errors.New("snapshot: corrupt")
	// ErrNotFound means that the snapshot or staged file does not exist.
	ErrNotFound = errors.New("snapshot: not found")
	// ErrOutdated means that a snapshot at or after this position is current.
	ErrOutdated = errors.New("snapshot: a newer snapshot is current")
	// ErrTooLarge means that a transfer exceeds the size limit.
	ErrTooLarge = errors.New("snapshot: too large")
	// ErrNotImplemented marks the parts that the storage lane still has to add.
	ErrNotImplemented = errors.New("snapshot: not implemented yet")
)

// Info describes a stored snapshot.
type Info struct {
	Position wal.Position
	// Size is the size of the whole file, as sent to a peer.
	Size int64
}

// StagedID names a received file that is synced and verified but not current.
// It is never 0. It is valid within one run of the node.
type StagedID uint64

// Store holds the snapshots of one node. All methods are safe for concurrent
// use: a worker calls Save, transport goroutines call OpenRaw and Stage, and the
// event loop calls the rest.
type Store interface {
	// Latest returns the newest current snapshot. It never goes backwards.
	Latest() (Info, bool)

	// Save writes a local snapshot of the state after applying pos and makes it
	// current. It returns nil only after the file was read back and verified.
	// If a snapshot at or after pos is current, possibly installed meanwhile, it
	// returns ErrOutdated, which is harmless.
	Save(pos wal.Position, body io.WriterTo) (Info, error)

	// OpenBody opens a snapshot to load it into the state machine. The file was
	// verified, but the reader still reports ErrCorrupt instead of io.EOF if the
	// checksum does not match at the end. It stays readable after Prune.
	OpenBody(pos wal.Position) (io.ReadCloser, error)
	// OpenRaw opens the whole file, to stream it to a peer. It stays readable
	// after Prune.
	OpenRaw(pos wal.Position) (io.ReadCloser, Info, error)

	// Stage starts to receive a whole file for pos from a peer. It returns
	// ErrTooLarge if size exceeds the limit. Transfers for the same position
	// may overlap, as messages can be duplicated: each gets its own file and ID.
	Stage(pos wal.Position, size int64) (Staging, error)
	// Install makes a staged file current, durably. The driver calls it for
	// raft.Install, before it touches the log.
	Install(id StagedID) (Info, error)
	// Discard removes a staged file that the core chose not to install. It is a
	// no-op for an unknown ID.
	Discard(id StagedID) error

	// Prune removes every snapshot older than the latest one.
	Prune() error
	Close() error
}

// Staging receives one file. It is used by one goroutine.
type Staging interface {
	// Write appends the next bytes. It fails with ErrTooLarge past the size
	// given to Stage.
	io.Writer
	// Finish checks the size, syncs the file, and verifies the checksum and
	// that the header matches the position given to Stage.
	Finish() (StagedID, error)
	// Abort removes the file. It is a no-op after Finish.
	Abort() error
}

// Options configures Open.
type Options struct {
	// Dir exists already.
	Dir string
	// MaxBytes bounds a received file.
	MaxBytes int64
	Sync     wal.SyncMode
}

// Open removes temporary files, and loads and verifies the newest snapshot. A
// damaged newest snapshot matches ErrCorrupt and the node must not start: the
// log before it may be gone, and falling back to an older one could hide that.
//
// Not implemented yet. It belongs to the storage lane.
func Open(fs vfs.FS, opts Options) (Store, error) {
	return nil, ErrNotImplemented
}
