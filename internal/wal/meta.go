package wal

import (
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"path"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
)

type disk struct {
	fs   vfs.FS
	mode SyncMode
}

func (d disk) sync(f vfs.File) error {
	if d.mode == SyncNever {
		return nil
	}
	return f.Sync()
}

func (d disk) syncDir(dir string) error {
	if d.mode == SyncNever {
		return nil
	}
	return d.fs.SyncDir(dir)
}

func (d disk) remove(name string) error {
	if err := d.fs.Remove(name); err != nil {
		return err
	}
	return d.syncDir(path.Dir(name))
}

func (d disk) clearTemp(name string) error {
	err := d.fs.Remove(name)
	if errors.Is(err, iofs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return d.syncDir(path.Dir(name))
}

func (d disk) replace(name string, write func(vfs.File) error) error {
	tmp := name + ".tmp"
	f, err := d.fs.Create(tmp)
	if err != nil {
		return err
	}
	err = write(f)
	if err == nil {
		err = d.sync(f)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = d.fs.Rename(tmp, name); err != nil {
		return err
	}
	return d.syncDir(path.Dir(name))
}

type metadata struct {
	disk
	name    string
	current raft.Meta
	failed  bool
}

func (m *metadata) Load() raft.Meta { return m.current }

func (m *metadata) Save(next raft.Meta) error {
	if m.failed {
		return ErrFailed
	}
	if next == m.current {
		return nil
	}
	return m.store(next)
}

func (m *metadata) store(next raft.Meta) error {
	err := m.replace(m.name, func(f vfs.File) error {
		_, err := f.Write(encodeMeta(next))
		return err
	})
	if err != nil {
		m.failed = true
		return fmt.Errorf("save metadata: %w", err)
	}
	m.current = next
	return nil
}

func createMeta(fs vfs.FS, dir string, mode SyncMode) (MetaStore, error) {
	m := &metadata{disk: disk{fs, mode}, name: path.Join(dir, "meta")}
	f, err := fs.Open(m.name)
	if err == nil {
		return nil, errors.Join(iofs.ErrExist, f.Close())
	}
	if !errors.Is(err, iofs.ErrNotExist) {
		return nil, err
	}
	if err = m.clearTemp(m.name + ".tmp"); err != nil {
		return nil, err
	}
	if err = m.store(raft.Meta{}); err != nil {
		return nil, err
	}
	return m, nil
}

func openMeta(fs vfs.FS, dir string, mode SyncMode) (MetaStore, error) {
	m := &metadata{disk: disk{fs, mode}, name: path.Join(dir, "meta")}
	f, err := fs.Open(m.name)
	if errors.Is(err, iofs.ErrNotExist) {
		return nil, fmt.Errorf("%w: missing meta", ErrCorrupt)
	}
	if err != nil {
		return nil, err
	}
	b, err := io.ReadAll(io.NewSectionReader(f, 0, metaSize+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, fmt.Errorf("read metadata: %w", err)
	}
	m.current, err = decodeMeta(b)
	if err != nil {
		return nil, err
	}
	if err = m.clearTemp(m.name + ".tmp"); err != nil {
		return nil, err
	}
	// The rename that put this file here may not be durable, after a crash of the
	// process or a failed sync, and after a failed one no sync can make it so.
	if mode != SyncNever {
		if err = m.store(m.current); err != nil {
			return nil, err
		}
	}
	return m, nil
}
