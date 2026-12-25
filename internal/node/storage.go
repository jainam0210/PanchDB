package node

import (
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"path"
	"slices"
	"strings"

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
// remove *.tmp; open the snapshot store; open the log against the newest
// snapshot; build Restored. The snapshot and every segment are checked before the
// log is changed or a segment deleted. If anything is corrupt, all segments are
// left as they were. Corruption matches wal.ErrCorrupt or snapshot.ErrCorrupt.
//
// With InitNever, a missing directory is not created.
//
// Nothing found at a start is known to be durable, because the last sync of the
// process before may have failed. So IDENTITY, meta, the newest snapshot and the
// last segment are each written again, to a new file that replaces the old one.
//
// When creating a node, IDENTITY is written last, by a temporary file, sync,
// rename and directory sync. Its presence means that initialization finished.
// A directory without IDENTITY counts as empty if it holds only what an
// interrupted initialization can leave: LOCK, subdirectories with nothing but a
// first segment without entries, a zero meta and *.tmp. Anything else without
// IDENTITY is corruption. The subdirectories are then made again.
//
// One name stays uncertain, that of the data directory itself: it can be a mount
// point, so it is not made again. If the sync of its parent failed, a power loss
// can remove the whole directory (SPEC section 6.6).
//
// It may crash at any filesystem call, and the next call must then succeed. On
// error it releases everything it took.
func OpenStorage(fs vfs.FS, opts StorageOptions) (*Storage, error) {
	if opts.NodeID == 0 || opts.ClusterID == "" || len(opts.ClusterID) > maxClusterID {
		return nil, errors.New("node: a node ID and a cluster ID are required")
	}
	if opts.Init != InitNever {
		if err := makeDir(fs, opts); err != nil {
			return nil, fmt.Errorf("node: create data directory: %w", err)
		}
	}
	lock, err := fs.Lock(path.Join(opts.Dir, lockName))
	if errors.Is(err, iofs.ErrNotExist) {
		return nil, ErrNotInitialized
	}
	if err != nil {
		return nil, fmt.Errorf("node: lock data directory: %w", err)
	}
	st := &Storage{Lock: lock}
	if err = st.open(fs, opts); err != nil {
		return nil, errors.Join(fmt.Errorf("node: open storage: %w", err), st.release())
	}
	return st, nil
}

const (
	lockName      = "LOCK"
	metaName      = "meta"
	logDir        = "wal"
	snapshotDir   = "snap"
	quarantineDir = "quarantine"
)

func (o StorageOptions) syncDir(fs vfs.FS, dir string) error {
	if o.Sync == wal.SyncNever {
		return nil
	}
	return fs.SyncDir(dir)
}

func (o StorageOptions) subdirs() []string {
	return []string{path.Join(o.Dir, logDir), path.Join(o.Dir, snapshotDir), path.Join(o.Dir, quarantineDir)}
}

// makeDir creates the data directory one level at a time and syncs each parent
// before it goes deeper. So only the deepest directory that exists can be one
// that an interrupted attempt did not sync, and its parent is synced again.
func makeDir(fs vfs.FS, opts StorageOptions) error {
	var missing []string
	dir := path.Clean(opts.Dir)
	for {
		_, err := fs.List(dir)
		if err == nil {
			break
		}
		if !errors.Is(err, iofs.ErrNotExist) || dir == path.Dir(dir) {
			return err
		}
		missing = append(missing, dir)
		dir = path.Dir(dir)
	}
	if dir != path.Dir(dir) {
		if err := opts.syncDir(fs, path.Dir(dir)); err != nil {
			return err
		}
	}
	for _, dir := range slices.Backward(missing) {
		if err := fs.MkdirAll(dir); err != nil {
			return err
		}
		if err := opts.syncDir(fs, path.Dir(dir)); err != nil {
			return err
		}
	}
	return nil
}

func (s *Storage) open(fs vfs.FS, opts StorageOptions) error {
	names, err := fs.List(opts.Dir)
	if err != nil {
		return err
	}
	if slices.Contains(names, identityName) {
		if opts.Init == InitNew {
			return ErrAlreadyInitialized
		}
		if err = checkIdentity(fs, opts); err != nil {
			return err
		}
		if s.Meta, err = wal.OpenMeta(fs, opts.Dir, opts.Sync); err != nil {
			return err
		}
		if err = removeTemps(fs, opts, opts.Dir); err != nil {
			return err
		}
		// Its name may not be durable, as OpenMeta explains for its own file.
		if opts.Sync != wal.SyncNever {
			if err = writeIdentity(fs, opts); err != nil {
				return fmt.Errorf("renew identity: %w", err)
			}
		}
	} else if err = s.initialize(fs, opts, names); err != nil {
		return err
	}
	// The snapshot store and the log remove their own temporary files. The log
	// does it only after it has checked every segment.
	if err = removeTemps(fs, opts, path.Join(opts.Dir, quarantineDir)); err != nil {
		return err
	}

	s.Snapshots, err = snapshot.Open(fs, snapshot.Options{
		Dir: path.Join(opts.Dir, snapshotDir), MaxBytes: opts.MaxSnapshotBytes, Sync: opts.Sync,
	})
	if err != nil {
		return err
	}
	meta := s.Meta.Load()
	info, _ := s.Snapshots.Latest()
	if info.Position.Term > meta.Term {
		return fmt.Errorf("%w: snapshot of term %d, but the current term is %d", wal.ErrCorrupt, info.Position.Term, meta.Term)
	}
	s.Log, s.Recovery, err = wal.OpenLog(fs, wal.LogOptions{
		Dir: path.Join(opts.Dir, logDir), QuarantineDir: path.Join(opts.Dir, quarantineDir),
		Snapshot: info.Position, Term: meta.Term, SegmentBytes: opts.SegmentBytes, Sync: opts.Sync,
	})
	if err != nil {
		return err
	}

	b := s.Log.Bounds()
	s.Restored = raft.Restored{
		Meta: meta, SnapshotIndex: info.Position.Index, SnapshotTerm: info.Position.Term,
		PrevIndex: b.Prev.Index, PrevTerm: b.Prev.Term,
	}
	if b.Last.Index > b.Prev.Index {
		s.Restored.Entries, err = s.Log.Entries(b.Prev.Index+1, b.Last.Index)
	}
	return err
}

// initialize creates a node, or finishes an initialization that was interrupted.
// It first makes sure that there is nothing else in the directory.
func (s *Storage) initialize(fs vfs.FS, opts StorageOptions, names []string) error {
	hasMeta := false
	var found []string // subdirectories, each after its content
	for _, name := range names {
		full := path.Join(opts.Dir, name)
		switch {
		case name == lockName || strings.HasSuffix(name, ".tmp"):
		case name == metaName:
			hasMeta = true
		case slices.Contains(opts.subdirs(), full):
			inside, err := fs.List(full)
			if err != nil {
				return err
			}
			if name == logDir && len(inside) == 1 {
				unused, err := wal.IsFirstSegment(fs, path.Join(full, inside[0]))
				if err != nil {
					return err
				}
				if unused {
					found = append(found, path.Join(full, inside[0]), full)
					continue
				}
			}
			if len(inside) > 0 {
				return fmt.Errorf("%w: no identity file, but %s is not empty", wal.ErrCorrupt, name)
			}
			found = append(found, full)
		default:
			return fmt.Errorf("%w: no identity file, but found %s", wal.ErrCorrupt, name)
		}
	}
	// Look at the metadata before anything is changed. OpenMeta also tidies up.
	if hasMeta {
		m, err := wal.OpenMeta(fs, opts.Dir, opts.Sync)
		if err != nil {
			return err
		}
		if m.Load() != (raft.Meta{}) {
			return fmt.Errorf("%w: no identity file, but the metadata is in use", wal.ErrCorrupt)
		}
		s.Meta = m
	}
	if opts.Init == InitNever {
		return ErrNotInitialized
	}
	if err := removeTemps(fs, opts, opts.Dir); err != nil {
		return err
	}
	for _, name := range found {
		if err := fs.Remove(name); err != nil {
			return err
		}
	}
	for _, dir := range opts.subdirs() {
		if err := fs.MkdirAll(dir); err != nil {
			return err
		}
	}
	if err := opts.syncDir(fs, opts.Dir); err != nil {
		return err
	}
	if err := wal.CreateLog(fs, path.Join(opts.Dir, logDir), opts.Sync); err != nil {
		return fmt.Errorf("create log: %w", err)
	}
	if s.Meta == nil {
		var err error
		if s.Meta, err = wal.CreateMeta(fs, opts.Dir, opts.Sync); err != nil {
			return err
		}
	}
	if err := writeIdentity(fs, opts); err != nil {
		return fmt.Errorf("write identity: %w", err)
	}
	s.Initialized = true
	return nil
}

func removeTemps(fs vfs.FS, opts StorageOptions, dir string) error {
	names, err := fs.List(dir)
	if err != nil {
		return err
	}
	removed := false
	for _, name := range names {
		if strings.HasSuffix(name, ".tmp") {
			if err = fs.Remove(path.Join(dir, name)); err != nil {
				return err
			}
			removed = true
		}
	}
	if !removed {
		return nil
	}
	return opts.syncDir(fs, dir)
}

// release closes whatever an attempt to open has taken so far.
func (s *Storage) release() error {
	var err error
	if s.Log != nil {
		err = errors.Join(err, s.Log.Close())
	}
	if s.Snapshots != nil {
		err = errors.Join(err, s.Snapshots.Close())
	}
	return errors.Join(err, s.Lock.Close())
}

// Close closes the log and the snapshot store and releases the lock. It returns
// the first error but always tries all three.
func (s *Storage) Close() error {
	return s.release()
}
