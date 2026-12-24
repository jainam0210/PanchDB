package node

import (
	"errors"
	"io"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

var (
	// ErrNotInitialized means that the data directory holds no node. It may be
	// a wiped one, and starting it as new under its old ID would be unsafe.
	ErrNotInitialized = errors.New("node: data directory is empty; use --init only for a node that has never run")
	// ErrAlreadyInitialized means that InitNew found existing data.
	ErrAlreadyInitialized = errors.New("node: data directory already holds a node")
	// ErrWrongIdentity means that the directory belongs to another node,
	// cluster or format version.
	ErrWrongIdentity = errors.New("node: data directory belongs to another node or cluster")
)

// InitMode says what to do about an empty data directory.
type InitMode uint8

const (
	// InitNever refuses an empty directory. It is the default.
	InitNever InitMode = iota
	// InitNew requires an empty directory (panchd --init).
	InitNew
	// InitIfEmpty accepts both (panchd --init-if-empty). If a volume is lost,
	// this silently creates a node that forgot its vote.
	InitIfEmpty
)

// StorageOptions configures OpenStorage.
type StorageOptions struct {
	Dir       string
	ClusterID string
	NodeID    raft.NodeID
	Init      InitMode
	Sync      wal.SyncMode

	SegmentBytes     int64
	MaxSnapshotBytes int64
}

// Storage is the recovered durable state of a node. Close releases the lock.
type Storage struct {
	Lock      io.Closer
	Meta      wal.MetaStore
	Log       wal.Log
	Snapshots snapshot.Store

	// Restored goes to raft.New. To finish starting, load the snapshot at
	// Restored.SnapshotIndex, if any, into the state machine. Do not apply any
	// log entry: whether those are committed is not known yet.
	Restored raft.Restored
	// Recovery is for logs and metrics.
	Recovery wal.Recovery
	// Initialized is true when this call created the node.
	Initialized bool
}

// OpenStorage recovers a node from its data directory. Production and the
// simulator both start and restart nodes through it.
//
// Order (SPEC section 6.5): take LOCK; check or create IDENTITY; read meta;
// remove *.tmp in every subdirectory; open the snapshot store; open the log against the newest
// snapshot; build Restored. The snapshot and every segment are checked before the
// log is changed or a segment deleted. If anything is corrupt, all segments are
// left as they were.
//
// When creating a node, IDENTITY is written last, by a temporary file, sync,
// rename and directory sync. Its presence means that initialization finished.
// A directory without IDENTITY counts as empty if it holds only what an
// interrupted initialization can leave: LOCK, empty subdirectories, a zero meta
// and *.tmp. Anything else without IDENTITY is corruption.
//
// It may crash at any filesystem call, and the next call must then succeed. On
// error it releases everything it took.
//
// Not implemented yet. It belongs to the storage lane.
func OpenStorage(fs vfs.FS, opts StorageOptions) (*Storage, error) {
	return nil, ErrNotImplemented
}

// Close closes the log and the snapshot store and releases the lock. It returns
// the first error but always tries all three.
func (s *Storage) Close() error {
	return errors.Join(s.Log.Close(), s.Snapshots.Close(), s.Lock.Close())
}
