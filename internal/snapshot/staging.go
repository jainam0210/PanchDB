package snapshot

import (
	"errors"
	"io/fs"

	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

type transfer struct {
	store   *store
	id      StagedID
	info    Info
	file    vfs.File
	written int64
	err     error
}

func (s *store) Stage(p wal.Position, size int64) (Staging, error) {
	if size > s.opts.MaxBytes {
		return nil, ErrTooLarge
	}
	if size < 0 {
		return nil, ErrCorrupt
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped != nil {
		return nil, s.stopped
	}
	s.next++
	f, err := s.fs.Create(s.temp(s.next))
	if err != nil {
		return nil, err
	}
	return &transfer{store: s, id: s.next, file: f, info: Info{p, size}}, nil
}

func (t *transfer) Write(b []byte) (int, error) {
	if t.file == nil {
		return 0, fs.ErrClosed
	}
	if t.err != nil {
		return 0, t.err
	}
	if int64(len(b)) > t.info.Size-t.written {
		t.err = ErrTooLarge
		return 0, t.err
	}
	n, err := t.file.Write(b)
	t.written += int64(n)
	t.err = err
	return n, err
}

func (t *transfer) Abort() error {
	if t.file == nil {
		return nil
	}
	f := t.file
	t.file = nil
	return errors.Join(f.Close(), t.store.fs.Remove(t.store.temp(t.id)))
}

func (t *transfer) Finish() (StagedID, error) {
	if t.file == nil {
		return 0, fs.ErrClosed
	}
	s := t.store
	if t.err == nil && t.written != t.info.Size {
		t.err = ErrCorrupt
	}
	err := s.finishFile(t.file, t.err)
	t.file = nil
	name := s.temp(t.id)
	if err == nil {
		var got Info
		got, err = verify(s.fs, name, t.info.Position)
		if err == nil && got != t.info {
			err = ErrCorrupt
		}
	}
	// Only malformed transfers can be cleaned up immediately. After an I/O
	// failure leave the temporary file for Open, without touching the disk.
	if errors.Is(err, ErrCorrupt) || errors.Is(err, ErrTooLarge) {
		return 0, errors.Join(err, s.fs.Remove(name))
	}
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped != nil {
		return 0, s.stopped
	}
	s.staged[t.id] = t.info
	return t.id, nil
}

func (s *store) Install(id StagedID) (Info, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped != nil {
		return Info{}, s.stopped
	}
	info, ok := s.staged[id]
	if !ok {
		return Info{}, ErrNotFound
	}
	if s.outdated(info.Position) {
		return Info{}, ErrOutdated
	}
	delete(s.staged, id)
	return s.publish(s.temp(id), info.Position)
}

func (s *store) Discard(id StagedID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped != nil {
		return s.stopped
	}
	if _, ok := s.staged[id]; !ok {
		return nil
	}
	delete(s.staged, id)
	return s.fs.Remove(s.temp(id))
}
