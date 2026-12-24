package snapshot

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"strings"
	"sync"

	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

type store struct {
	fs   vfs.FS
	opts Options
	// Publication, opening a named file and pruning share this lock. Encoding
	// a local image and receiving a transfer do not hold it.
	mu      sync.Mutex
	latest  Info
	next    StagedID
	staged  map[StagedID]Info
	stopped error
}

func filename(p wal.Position) string { return fmt.Sprintf("%020d-%020d.snap", p.Index, p.Term) }

func (s *store) name(p wal.Position) string { return path.Join(s.opts.Dir, filename(p)) }

func (s *store) temp(id StagedID) string { return path.Join(s.opts.Dir, fmt.Sprintf("%d.tmp", id)) }

func (s *store) syncDir() error {
	if s.opts.Sync == wal.SyncNever {
		return nil
	}
	return s.fs.SyncDir(s.opts.Dir)
}

func (s *store) finishFile(f vfs.File, err error) error {
	if err == nil && s.opts.Sync != wal.SyncNever {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

func openStore(d vfs.FS, o Options) (Store, error) {
	if o.MaxBytes == 0 {
		o.MaxBytes = 1 << 30
	}
	s := &store{fs: d, opts: o, staged: map[StagedID]Info{}}
	names, err := d.List(o.Dir)
	if err != nil {
		return nil, err
	}
	var newest wal.Position
	var found bool
	for _, name := range names {
		if strings.HasSuffix(name, ".tmp") {
			if err = d.Remove(path.Join(o.Dir, name)); err != nil {
				return nil, err
			}
			continue
		}
		var pos wal.Position
		if _, err = fmt.Sscanf(name, "%d-%d.snap", &pos.Index, &pos.Term); err != nil || filename(pos) != name || found && pos.Index == newest.Index {
			return nil, fmt.Errorf("%w: snapshot filename %s", ErrCorrupt, name)
		}
		newest = pos
		found = true
	}
	if found {
		s.latest, err = verify(d, s.name(newest), newest)
		if err != nil {
			return nil, fmt.Errorf("verify newest snapshot: %w", err)
		}
	}
	if err = s.syncDir(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *store) Latest() (Info, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.latest, s.latest.Size != 0
}

func (s *store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopped = fs.ErrClosed
	return nil
}

func (s *store) outdated(p wal.Position) bool {
	return s.latest.Size != 0 && p.Index <= s.latest.Position.Index
}

func (s *store) Save(p wal.Position, body io.WriterTo) (Info, error) {
	s.mu.Lock()
	if s.stopped != nil {
		err := s.stopped
		s.mu.Unlock()
		return Info{}, err
	}
	if s.outdated(p) {
		s.mu.Unlock()
		return Info{}, ErrOutdated
	}
	s.next++
	tmp := s.temp(s.next)
	s.mu.Unlock()
	f, err := s.fs.Create(tmp)
	if err == nil {
		err = s.finishFile(f, encode(f, p, body))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		return Info{}, s.fail("save", err)
	}
	if s.stopped != nil {
		return Info{}, s.stopped
	}
	if s.outdated(p) {
		if err = s.fs.Remove(tmp); err != nil {
			return Info{}, s.fail("remove outdated snapshot", err)
		}
		return Info{}, ErrOutdated
	}
	return s.publish(tmp, p)
}

func (s *store) fail(op string, err error) error {
	s.stopped = fmt.Errorf("snapshot %s: %w", op, err)
	return s.stopped
}

func (s *store) publish(tmp string, p wal.Position) (Info, error) {
	name := s.name(p)
	if err := s.fs.Rename(tmp, name); err != nil {
		return Info{}, s.fail("rename", err)
	}
	if err := s.syncDir(); err != nil {
		return Info{}, s.fail("sync directory", err)
	}
	info, err := verify(s.fs, name, p)
	if err != nil {
		return Info{}, s.fail("read back", err)
	}
	s.latest = info
	return info, nil
}

func (s *store) OpenRaw(p wal.Position) (io.ReadCloser, Info, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped != nil {
		return nil, Info{}, s.stopped
	}
	raw, err := openRaw(s.fs, s.name(p))
	if err != nil {
		return nil, Info{}, err
	}
	return raw, Info{p, raw.Size()}, nil
}

func (s *store) OpenBody(p wal.Position) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped != nil {
		return nil, s.stopped
	}
	raw, err := openRaw(s.fs, s.name(p))
	if err != nil {
		return nil, err
	}
	r, err := decode(raw, p)
	if err != nil {
		return nil, errors.Join(err, raw.Close())
	}
	return r, nil
}

func (s *store) Prune() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped != nil {
		return s.stopped
	}
	if s.latest.Size == 0 {
		return nil
	}
	names, err := s.fs.List(s.opts.Dir)
	if err != nil {
		return s.fail("list", err)
	}
	var removed bool
	for _, name := range names {
		if strings.HasSuffix(name, ".snap") && name < filename(s.latest.Position) {
			if err = s.fs.Remove(path.Join(s.opts.Dir, name)); err != nil {
				return s.fail("prune", err)
			}
			removed = true
		}
	}
	if removed {
		if err = s.syncDir(); err != nil {
			return s.fail("sync prune", err)
		}
	}
	return nil
}
