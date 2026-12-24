package vfs

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"maps"
	"math/rand/v2"
	"path"
	"slices"
	"strings"
	"sync"
)

// A directory records unsynced operations, not just its two endpoint
// images. In particular, rename is a single choice even if the creation of
// the source was lost. Open handles refer to the inode, never to the name.
type change struct {
	remove, add string
	file        *inode
}
type inode struct {
	names, stable map[string]*inode
	pending       []change
	data, synced  []byte
	locked        bool
}

func directory() *inode { return &inode{names: map[string]*inode{}, stable: map[string]*inode{}} }
func (c change) apply(names map[string]*inode) {
	if c.remove != "" {
		delete(names, c.remove)
	}
	if c.add != "" {
		names[c.add] = c.file
	}
}
func (d *inode) edit(c change) { c.apply(d.names); d.pending = append(d.pending, c) }
func (d *inode) persist()      { d.stable = maps.Clone(d.names); d.pending = nil }

type memory struct {
	mu      sync.Mutex
	root    *inode
	crashed bool
	count   uint64
	inject  Injector
}

// NewMemory starts an empty filesystem. Both "." and "/" name its root.
func NewMemory() CrashFS                 { return &memory{root: directory()} }
func (m *memory) SetInjector(i Injector) { m.mu.Lock(); defer m.mu.Unlock(); m.inject = i }
func (m *memory) Crash()                 { m.mu.Lock(); defer m.mu.Unlock(); m.crashed = true }
func (m *memory) Crashed() bool          { m.mu.Lock(); defer m.mu.Unlock(); return m.crashed }

// Restart copies only reachable inodes. Sorted traversal fixes the order of
// random draws, even when two restarts of the same crash are interleaved.
func (m *memory) Restart(rng *rand.Rand) (CrashFS, error) {
	if rng == nil {
		return nil, fs.ErrInvalid
	}
	return m.restart(rng)
}
func (m *memory) RestartKeepAll() (CrashFS, error) { return m.restart(nil) }
func (m *memory) restart(rng *rand.Rand) (CrashFS, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.crashed {
		return nil, errors.New("vfs: restart of live filesystem")
	}
	if rng == nil {
		return &memory{root: m.root.clone(make(map[*inode]*inode))}, nil
	}
	return &memory{root: m.root.recover(rng)}, nil
}

// A process crash preserves the dirty cache without implicitly syncing it.
func (f *inode) clone(seen map[*inode]*inode) *inode {
	if f == nil || seen[f] != nil {
		return seen[f]
	}
	n := &inode{data: slices.Clone(f.data), synced: slices.Clone(f.synced), names: maps.Clone(f.names), stable: maps.Clone(f.stable), pending: slices.Clone(f.pending)}
	seen[f] = n
	for _, names := range []map[string]*inode{n.names, n.stable} {
		for k, v := range names {
			names[k] = v.clone(seen)
		}
	}
	for i, c := range n.pending {
		n.pending[i].file = c.file.clone(seen)
	}
	return n
}

func (f *inode) recover(rng *rand.Rand) *inode {
	if f.names == nil {
		data := f.data
		if !bytes.Equal(data, f.synced) {
			switch rng.IntN(4) {
			case 0:
				data = f.synced
			case 1, 2:
				// Preserve the identical prefix, including previously synced frames.
				start := common(f.synced, data)
				if start < len(data) {
					n := start + rng.IntN(len(data)-start+1)
					if rng.IntN(2) == 0 {
						data = data[:n]
					} else {
						data = slices.Clone(data)
						clear(data[n:])
					}
				}
			}
		}
		return &inode{data: slices.Clone(data), synced: slices.Clone(data)}
	}
	names := maps.Clone(f.stable)
	for _, c := range f.pending {
		if rng.IntN(2) == 1 {
			c.apply(names)
		}
	}
	d := directory()
	for _, name := range slices.Sorted(maps.Keys(names)) {
		d.names[name] = names[name].recover(rng)
	}
	d.persist()
	return d
}
func common(a, b []byte) int {
	i := 0
	for i < min(len(a), len(b)) && a[i] == b[i] {
		i++
	}
	return i
}

var errInjected = errors.New("vfs: injected I/O error")

// call serializes injection with the operation. A crash also poisons calls
// through existing handles, including cleanup deferred by the caller.
func (m *memory) call(op Op, run func(Fault) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.crashed {
		return ErrCrashed
	}
	m.count++
	op.N = m.count
	var fault Fault
	if m.inject != nil {
		fault = m.inject(op)
	}
	switch fault {
	case FaultCrashBefore:
		m.crashed = true
		return ErrCrashed
	case FaultError:
		if op.Kind == OpWrite || op.Kind == OpSync {
			_ = run(fault)
		}
		return &fs.PathError{Op: "inject", Path: op.Name, Err: errInjected}
	}
	err := run(fault)
	if fault == FaultCrashDuring || fault == FaultCrashAfter {
		m.crashed = true
		return ErrCrashed
	}
	if err != nil && err != io.EOF {
		return &fs.PathError{Op: "vfs", Path: op.Name, Err: err}
	}
	return err
}
func (m *memory) dir(name string, create bool) (*inode, error) {
	d := m.root
	for _, base := range strings.Split(path.Clean(name), "/") {
		if base == "" || base == "." {
			continue
		}
		if base == ".." {
			return nil, fs.ErrInvalid
		}
		child := d.names[base]
		if child == nil && create {
			child = directory()
			d.edit(change{add: base, file: child})
		}
		if child == nil {
			return nil, fs.ErrNotExist
		}
		if child.names == nil {
			return nil, fs.ErrInvalid
		}
		d = child
	}
	return d, nil
}
func (m *memory) MkdirAll(name string) error {
	return m.call(Op{Kind: OpMkdirAll, Name: name}, func(Fault) error { _, err := m.dir(name, true); return err })
}
func (m *memory) List(name string) ([]string, error) {
	var result []string
	err := m.call(Op{Kind: OpList, Name: name}, func(Fault) error {
		d, err := m.dir(name, false)
		if err != nil {
			return err
		}
		result = slices.Sorted(maps.Keys(d.names))
		return nil
	})
	return result, err
}
func (m *memory) SyncDir(name string) error {
	return m.call(Op{Kind: OpSyncDir, Name: name}, func(f Fault) error {
		d, err := m.dir(name, false)
		if err != nil {
			return err
		}
		if f == FaultCrashDuring {
			for _, c := range d.pending[:len(d.pending)/2] {
				c.apply(d.stable)
			}
			d.pending = d.pending[len(d.pending)/2:]
		} else {
			d.persist()
		}
		return nil
	})
}
func (m *memory) Rename(oldName, newName string) error {
	return m.call(Op{Kind: OpRename, Name: oldName, NewName: newName}, func(Fault) error {
		if path.Dir(oldName) != path.Dir(newName) {
			return fs.ErrInvalid
		}
		d, err := m.dir(path.Dir(oldName), false)
		if err != nil {
			return err
		}
		a, b := path.Base(oldName), path.Base(newName)
		src, dst := d.names[a], d.names[b]
		if src == nil {
			return fs.ErrNotExist
		}
		if dst != nil && ((src.names == nil) != (dst.names == nil) || len(dst.names) > 0) {
			return fs.ErrInvalid
		}
		d.edit(change{remove: a, add: b, file: src})
		return nil
	})
}
func (m *memory) Remove(name string) error {
	return m.call(Op{Kind: OpRemove, Name: name}, func(Fault) error {
		d, err := m.dir(path.Dir(name), false)
		if err != nil {
			return err
		}
		base := path.Base(name)
		if d.names[base] == nil {
			return fs.ErrNotExist
		}
		if len(d.names[base].names) > 0 {
			return fs.ErrInvalid
		}
		d.edit(change{remove: base})
		return nil
	})
}

type handle struct {
	m                      *memory
	file                   *inode
	name                   string
	writable, lock, closed bool
}

func (m *memory) Create(name string) (File, error)     { return m.open(name, OpCreate) }
func (m *memory) Open(name string) (File, error)       { return m.open(name, OpOpen) }
func (m *memory) OpenAppend(name string) (File, error) { return m.open(name, OpOpenAppend) }
func (m *memory) Lock(name string) (io.Closer, error)  { return m.open(name, OpLock) }
func (m *memory) open(name string, kind OpKind) (File, error) {
	var h File
	err := m.call(Op{Kind: kind, Name: name}, func(Fault) error {
		d, err := m.dir(path.Dir(name), false)
		if err != nil {
			return err
		}
		base := path.Base(name)
		if base == "." || base == ".." || base == "/" {
			return fs.ErrInvalid
		}
		f := d.names[base]
		if f != nil && kind == OpCreate {
			return fs.ErrExist
		}
		if f == nil {
			if kind != OpCreate && kind != OpLock {
				return fs.ErrNotExist
			}
			f = &inode{}
			d.edit(change{add: base, file: f})
		}
		if f.names != nil {
			return fs.ErrInvalid
		}
		if kind == OpLock {
			if f.locked {
				return ErrLocked
			}
			f.locked = true
		}
		h = &handle{m: m, file: f, name: name, writable: kind == OpCreate || kind == OpOpenAppend, lock: kind == OpLock}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return h, nil
}
func (h *handle) call(kind OpKind, n int, fn func(*inode, Fault) error) error {
	return h.m.call(Op{Kind: kind, Name: h.name, Len: n}, func(f Fault) error {
		if h.closed {
			return fs.ErrClosed
		}
		if (kind == OpWrite || kind == OpTruncate) && !h.writable {
			return fs.ErrPermission
		}
		return fn(h.file, f)
	})
}
func (h *handle) Close() error {
	k := OpClose
	if h.lock {
		k = OpUnlock
	}
	return h.call(k, 0, func(i *inode, _ Fault) error {
		h.closed = true
		if h.lock {
			i.locked = false
		}
		return nil
	})
}
func (h *handle) ReadAt(p []byte, off int64) (int, error) {
	var n int
	err := h.call(OpRead, len(p), func(i *inode, _ Fault) error {
		if off < 0 {
			return fs.ErrInvalid
		}
		if len(p) == 0 {
			return nil
		}
		var err error
		n, err = bytes.NewReader(i.data).ReadAt(p, off)
		return err
	})
	return n, err
}
func (h *handle) Write(p []byte) (int, error) {
	var n int
	err := h.call(OpWrite, len(p), func(i *inode, f Fault) error {
		n = len(p)
		if f == FaultCrashDuring || f == FaultError {
			n /= 2
		}
		i.data = append(i.data, p[:n]...)
		return nil
	})
	return n, err
}
func (h *handle) Truncate(n int64) error {
	return h.call(OpTruncate, 0, func(i *inode, _ Fault) error {
		if n < 0 || n > int64(len(i.data)) {
			return fs.ErrInvalid
		}
		i.data = i.data[:n]
		return nil
	})
}
func (h *handle) Size() (int64, error) {
	var n int64
	err := h.call(OpSize, 0, func(i *inode, _ Fault) error { n = int64(len(i.data)); return nil })
	return n, err
}
func (h *handle) Sync() error {
	return h.call(OpSync, 0, func(i *inode, f Fault) error {
		switch f {
		case FaultError:
			i.data = slices.Clone(i.synced)
		case FaultCrashDuring:
			start := common(i.synced, i.data)
			if start < len(i.data) {
				i.synced = slices.Clone(i.data[:start+(len(i.data)-start)/2])
			}
		default:
			i.synced = slices.Clone(i.data)
		}
		return nil
	})
}
