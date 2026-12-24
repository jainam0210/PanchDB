package vfs

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"syscall"
)

// OS uses the host filesystem and nonblocking advisory locks on Unix.
type OS struct{}

var _ FS = OS{}

type osFile struct{ *os.File }

func (f osFile) Size() (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func (f osFile) Truncate(n int64) error {
	size, err := f.Size()
	if err != nil {
		return err
	}
	if n < 0 || n > size {
		return fs.ErrInvalid
	}
	return f.File.Truncate(n)
}

func openFile(name string, flags int) (File, error) {
	f, err := os.OpenFile(name, flags, 0600)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err == nil && !st.Mode().IsRegular() {
		err = fs.ErrInvalid
	}
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return osFile{f}, nil
}
func (OS) Create(name string) (File, error) {
	return openFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR|os.O_APPEND)
}
func (OS) OpenAppend(name string) (File, error) { return openFile(name, os.O_RDWR|os.O_APPEND) }
func (OS) Open(name string) (File, error)       { return openFile(name, os.O_RDONLY) }
func (OS) Remove(name string) error             { return os.Remove(name) }
func (OS) Rename(oldName, newName string) error {
	if path.Dir(oldName) != path.Dir(newName) {
		return fs.ErrInvalid
	}
	return os.Rename(oldName, newName)
}
func (OS) MkdirAll(dir string) error { return os.MkdirAll(dir, 0700) }
func (OS) List(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	return names, nil
}
func (OS) SyncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if !st.IsDir() {
		return fs.ErrInvalid
	}
	return f.Sync()
}
func (OS) Lock(name string) (io.Closer, error) {
	f, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrLocked
		}
		return nil, err
	}
	return f, nil
}
