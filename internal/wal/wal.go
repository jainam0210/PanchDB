// Package wal is the durable Raft log and the consensus metadata file. The Raft
// log is the only write-ahead log in the system.
//
// # Contract
//
// Every method that changes the disk is synchronous: when it returns nil, the
// change is synced and survives a crash. There is no separate Sync to forget.
// If one returns an error, the state on disk is unknown. The caller must stop
// the node and must not call anything but Close. The implementation enforces
// this by returning ErrFailed from then on. It never retries a write or fsync.
//
// All disk access goes through vfs.FS. The package starts no goroutines, exits
// no process, and logs nothing: what an operator must hear about is returned in
// Recovery.
//
// # Rules for the disk format (SPEC section 6)
//
//   - One frame per fsync. The next frame is written only after the fsync of
//     the previous one succeeded, also when one Append needs several frames.
//     Recovery depends on it: a bad frame with a valid frame after it must have
//     been synced, so it is corruption and not a torn write.
//   - A finished segment is synced before the next is created. In every new
//     segment, the header is written and synced, and then the directory is
//     synced, before the first frame is written.
//   - Truncation deletes whole later segments from newest to oldest, then
//     truncates the boundary segment and syncs it. Reset also deletes from
//     newest to oldest, and CompactTo from oldest to newest. The directory is
//     synced after every single removal: unsynced removals may survive a crash
//     in any combination, which could leave a gap that recovery must refuse.
//   - A crash while creating a segment can leave a last segment with an invalid
//     header. Recovery quarantines it only if no valid frame exists anywhere in
//     the file, at any offset. If there is one, the header must have been
//     synced, so this is corruption and the node refuses to start. An invalid
//     header in any other segment is always corruption. The segment before an
//     unfinished one was complete and synced, so it does not count as the last
//     segment: an invalid frame in it is corruption, not a torn write.
//   - Recovery checks the snapshot and every segment before it changes the log
//     or deletes a segment. If anything is corrupt, it refuses to start and
//     leaves all segments as they were. Otherwise, deleting an unfinished last
//     segment would let corruption in the segment before it pass as a torn
//     write on the next start.
//   - A torn frame or an unfinished segment is copied to quarantine under a .tmp
//     name, synced and renamed, and the quarantine directory synced. Only then
//     is the original truncated or removed, so that a crash part way can be
//     repeated. The name is derived from the segment and offset, never from a
//     clock, and an existing copy with that name is replaced.
//   - Length fields are bounded before any allocation.
//   - When one step changes metadata and log, metadata goes first. The driver
//     does this by calling MetaStore.Save before any Log method.
package wal

import (
	"errors"
	"io"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
)

var (
	// ErrCorrupt means that data which must have been synced is damaged or
	// missing. The node refuses to start.
	ErrCorrupt = errors.New("wal: corrupt")
	// ErrFailed is returned after an earlier write error.
	ErrFailed = errors.New("wal: failed earlier and cannot be used")
	// ErrCompacted means that an index is before the start of the log.
	ErrCompacted = errors.New("wal: entry was compacted")
	// ErrOutOfRange means that an index is after the end of the log.
	ErrOutOfRange = errors.New("wal: index is past the end of the log")
	// ErrNotImplemented marks the parts that the storage lane still has to add.
	ErrNotImplemented = errors.New("wal: not implemented yet")
)

// SyncMode says when writes are synced.
type SyncMode uint8

const (
	// SyncAlways is the default and the only durable mode.
	SyncAlways SyncMode = iota
	// SyncNever skips every fsync. It is for benchmarks only and voids every
	// durability statement in this package.
	SyncNever
)

// Position is a point in the log: an entry's index and term. The zero value is
// the point before the first entry.
type Position struct {
	Index uint64
	Term  uint64
}

// Bounds describes the entries a log holds: those from Prev.Index + 1 through
// Last.Index. For an empty log, Last equals Prev.
type Bounds struct {
	Prev Position
	Last Position
}

// Log is the durable log with an in-memory index of its entries. One goroutine
// owns it, and no method is safe for concurrent use.
type Log interface {
	// Append writes entries directly after Bounds().Last and syncs. Indexes
	// must be contiguous and terms must not decrease. The whole call is one
	// frame and one fsync, unless it exceeds the frame limit; then it is split,
	// and a crash may keep a prefix of the entries. It keeps references to
	// entry data, which is immutable.
	Append(entries []raft.Entry) error

	// TruncateFrom removes the entry at index and all after it. index must be
	// in (Bounds().Prev.Index, Bounds().Last.Index]. The caller guarantees that
	// it is above the commit index.
	TruncateFrom(index uint64) error

	// Reset discards every entry and restarts the log after pos. It is used
	// when an installed snapshot does not match the log, and only once that
	// snapshot is durable. A crash part way may leave any prefix of the old log
	// or the empty new one. Recovery accepts each of these next to the snapshot.
	Reset(pos Position) error

	// CompactTo allows entries at index and before to be dropped. Only whole
	// segments are deleted, oldest first, and never the last, so Bounds().Prev
	// afterwards is at or before index. The caller guarantees that a durable,
	// verified snapshot covers index.
	CompactTo(index uint64) error

	Bounds() Bounds
	// Term returns the term at index, which may be Bounds().Prev.Index.
	Term(index uint64) (uint64, error)
	// Entries returns the entries in [lo, hi]. The caller must not modify them.
	// They stay valid after later changes to the log.
	Entries(lo, hi uint64) ([]raft.Entry, error)
	// SizeBytes is the total size of the segment files.
	SizeBytes() int64

	Close() error
}

// MetaStore holds the current term and vote in one atomically replaced file.
type MetaStore interface {
	// Load returns the current metadata from memory.
	Load() raft.Meta
	// Save writes meta.tmp, syncs it, renames it over meta and syncs the
	// directory. After a crash the file holds the old or the new value.
	Save(raft.Meta) error
}

// LogOptions configures OpenLog.
type LogOptions struct {
	// Dir holds the segments, and QuarantineDir the discarded torn tails. Both
	// exist already.
	Dir           string
	QuarantineDir string
	// Snapshot is the position of the newest verified snapshot, or zero. The
	// log is checked against it as in SPEC section 6.5, steps 5 and 6.
	Snapshot Position
	// SegmentBytes is the rotation size, by default 16 MiB.
	SegmentBytes int64
	Sync         SyncMode
}

// Recovery says what opening the log found. The caller logs and counts it.
type Recovery struct {
	Entries  int
	Segments int
	// TornBytes is the size of a discarded torn final frame or unfinished last
	// segment, and TornFile its copy in quarantine.
	TornBytes int64
	TornFile  string
	// Discarded is true when the log did not match the snapshot and was reset,
	// which a crash during snapshot installation can cause.
	Discarded bool
}

// OpenLog recovers the log in opts.Dir, or starts an empty one after
// opts.Snapshot if there are no segments. It follows SPEC section 6.5, steps 3
// to 6, and returns an error matching ErrCorrupt when the node must not start.
// It finishes all checks before it changes or deletes any segment, so after
// ErrCorrupt every segment is as it was.
// Recovery may itself crash at any call, and must then succeed on the next try.
//
// Not implemented yet. It belongs to the storage lane.
func OpenLog(fs vfs.FS, opts LogOptions) (Log, Recovery, error) {
	return nil, Recovery{}, ErrNotImplemented
}

// CreateMeta writes the first metadata file of a new node, with the zero Meta.
// It fails if one exists.
//
// Not implemented yet. It belongs to the storage lane.
func CreateMeta(fs vfs.FS, dir string, sync SyncMode) (MetaStore, error) {
	return nil, ErrNotImplemented
}

// OpenMeta reads the metadata file in dir. A missing file or bad checksum
// matches ErrCorrupt: treating it as new would forget a vote.
//
// Not implemented yet. It belongs to the storage lane.
func OpenMeta(fs vfs.FS, dir string, sync SyncMode) (MetaStore, error) {
	return nil, ErrNotImplemented
}

var _ io.Closer = Log(nil)
