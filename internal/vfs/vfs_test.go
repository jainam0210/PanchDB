package vfs

import (
	"errors"
	"io"
	"io/fs"
	"math/rand/v2"
	"path"
	"slices"
	"testing"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func write(t *testing.T, f File, s string) { t.Helper(); _, err := io.WriteString(f, s); must(t, err) }
func read(t *testing.T, f File) string {
	t.Helper()
	n, err := f.Size()
	must(t, err)
	b := make([]byte, n)
	_, err = f.ReadAt(b, 0)
	must(t, err)
	return string(b)
}
func contents(t *testing.T, m FS, name string) string {
	t.Helper()
	f, err := m.Open(name)
	if errors.Is(err, fs.ErrNotExist) {
		return "<missing>"
	}
	must(t, err)
	defer f.Close()
	return read(t, f)
}
func create(t *testing.T, m FS, name, data string) File {
	t.Helper()
	f, err := m.Create(name)
	must(t, err)
	write(t, f, data)
	must(t, f.Sync())
	return f
}

func TestFiles(t *testing.T) {
	for _, tc := range []struct {
		name, dir string
		m         FS
	}{{"memory", "base", NewMemory()}, {"os", t.TempDir(), OS{}}} {
		t.Run(tc.name, func(t *testing.T) {
			m := tc.m
			dir := path.Join(tc.dir, "dir")
			must(t, m.MkdirAll(dir))
			a, b := dir+"/a", dir+"/b"
			if _, err := m.Open(a); !errors.Is(err, fs.ErrNotExist) {
				t.Fatal(err)
			}
			f := create(t, m, b, "old")
			must(t, f.Close())
			old, err := m.Open(b)
			must(t, err)
			defer old.Close()
			if _, err := old.Write([]byte("bad")); err == nil {
				t.Fatal("read-only write")
			}
			f = create(t, m, a, "hello")
			if _, err := m.Create(a); !errors.Is(err, fs.ErrExist) {
				t.Fatal(err)
			}
			names, err := m.List(dir)
			must(t, err)
			if !slices.Equal(names, []string{"a", "b"}) {
				t.Fatal(names)
			}
			must(t, f.Close())
			f, err = m.OpenAppend(a)
			must(t, err)
			defer f.Close()
			must(t, f.Truncate(2))
			write(t, f, "y")
			must(t, f.Sync())
			must(t, m.Rename(a, b))
			must(t, m.SyncDir(dir))
			must(t, m.Remove(b))
			if read(t, f) != "hey" || read(t, old) != "old" {
				t.Fatal("handle changed inode")
			}
			if n, err := f.ReadAt(make([]byte, 4), 1); n != 2 || err != io.EOF {
				t.Fatal(n, err)
			}
			l, err := m.Lock(a)
			must(t, err)
			if _, err := m.Lock(a); !errors.Is(err, ErrLocked) {
				t.Fatal(err)
			}
			must(t, l.Close())
			l, err = m.Lock(a)
			must(t, err)
			must(t, l.Close())
		})
	}
}
func restart(t *testing.T, m CrashFS, seed uint64) CrashFS {
	t.Helper()
	v, err := m.Restart(rand.New(rand.NewPCG(seed, 0)))
	must(t, err)
	return v
}

func TestPowerLoss(t *testing.T) {
	m := NewMemory()
	if _, err := m.RestartKeepAll(); err == nil {
		t.Fatal("live restart")
	}
	f := create(t, m, "data", "ok")
	for _, n := range []string{"a", "b", "target", "src", "cut"} {
		create(t, m, n, n)
	}
	must(t, m.SyncDir("."))
	write(t, f, "12345678")
	cut, err := m.OpenAppend("cut")
	must(t, err)
	must(t, cut.Truncate(1))
	must(t, m.Remove("a"))
	must(t, m.Remove("b"))
	create(t, m, "new", "new")
	must(t, m.Rename("src", "target"))
	lock, err := m.Lock("lock")
	must(t, err)
	m.Crash()
	for _, e := range []error{lock.Close(), f.Sync(), f.Close(), m.Remove("target")} {
		if e != ErrCrashed {
			t.Fatal(e)
		}
	}
	kept, err := m.RestartKeepAll()
	must(t, err)
	if contents(t, kept, "data") != "ok12345678" || contents(t, kept, "target") != "src" {
		t.Fatal("lost cache")
	}
	if _, err = kept.Lock("lock"); err != nil {
		t.Fatal(err)
	}
	kept.Crash()
	seen := map[string]bool{}
	for seed := range uint64(256) {
		r := restart(t, kept, seed)
		data := contents(t, r, "data")
		if len(data) < 2 || data[:2] != "ok" {
			t.Fatalf("seed %d lost synced prefix", seed)
		}
		switch data {
		case "ok":
			seen["lost"] = true
		case "ok12345678":
			seen["full"] = true
		default:
			seen["partial"] = true
		}
		for _, n := range []string{"new", "target", "cut"} {
			seen[n+":"+contents(t, r, n)] = true
		}
		if contents(t, r, "a") == "a" && contents(t, r, "b") == "<missing>" {
			seen["nonprefix"] = true
		}
		if (contents(t, r, "target") == "src") != (contents(t, r, "src") == "<missing>") {
			t.Fatalf("seed %d non-atomic rename", seed)
		}
	}
	for _, out := range []string{"lost", "partial", "full", "new:<missing>", "new:new", "target:target", "target:src", "cut:c", "cut:cut", "nonprefix"} {
		if !seen[out] {
			t.Errorf("seeds 0..255 missing %s", out)
		}
	}
}
func TestSynced(t *testing.T) {
	m := NewMemory()
	must(t, m.MkdirAll("a/b"))
	must(t, m.SyncDir("."))
	must(t, m.SyncDir("a"))
	create(t, m, "a/b/file", "old")
	create(t, m, "a/b/remove", "x")
	must(t, m.SyncDir("a/b"))
	f := create(t, m, "a/b/tmp", "new!")
	must(t, f.Truncate(3))
	must(t, f.Sync())
	must(t, m.Rename("a/b/tmp", "a/b/file"))
	must(t, m.Remove("a/b/remove"))
	must(t, m.SyncDir("a/b"))
	m.Crash()
	for seed := range uint64(64) {
		r := restart(t, m, seed)
		names, err := r.List("a/b")
		if err != nil || !slices.Equal(names, []string{"file"}) || contents(t, r, "a/b/file") != "new" {
			t.Fatalf("seed %d names %v err %v", seed, names, err)
		}
	}
}
func TestInjection(t *testing.T) {
	for _, fault := range []Fault{FaultError, FaultCrashBefore, FaultCrashDuring, FaultCrashAfter} {
		m := NewMemory()
		f := create(t, m, "x", "ok")
		must(t, m.SyncDir("."))
		m.SetInjector(func(op Op) Fault {
			if op.N != 5 || op.Name != "x" || op.Len != 4 || op.Kind != OpWrite {
				t.Fatalf("bad op %+v", op)
			}
			return fault
		})
		_, err := f.Write([]byte("more"))
		if fault == FaultError {
			if !errors.Is(err, errInjected) || m.Crashed() {
				t.Fatal(err)
			}
			m.SetInjector(func(op Op) Fault {
				if op.Kind == OpSync {
					return FaultError
				}
				return FaultNone
			})
			if f.Sync() == nil {
				t.Fatal("missing sync error")
			}
			m.SetInjector(nil)
			must(t, f.Sync())
			if read(t, f) != "ok" {
				t.Fatal("retry resurrected dirty pages")
			}
			continue
		}
		if err != ErrCrashed || !m.Crashed() {
			t.Fatal(err)
		}
		r, err := m.RestartKeepAll()
		must(t, err)
		want := map[Fault]string{FaultCrashBefore: "ok", FaultCrashDuring: "okmo", FaultCrashAfter: "okmore"}
		if contents(t, r, "x") != want[fault] {
			t.Fatalf("wrong data at fault %d", fault)
		}
	}
}

func TestEveryCallInjectable(t *testing.T) {
	exercise := func(m CrashFS) error {
		if err := m.MkdirAll("d"); err != nil {
			return err
		}
		f, err := m.Create("d/a")
		if err != nil {
			return err
		}
		if _, err = f.Write([]byte("test")); err != nil {
			return err
		}
		if err = f.Sync(); err != nil {
			return err
		}
		if err = f.Close(); err != nil {
			return err
		}
		f, err = m.OpenAppend("d/a")
		if err != nil {
			return err
		}
		if err = f.Truncate(2); err != nil {
			return err
		}
		if err = m.Rename("d/a", "d/b"); err != nil {
			return err
		}
		if err = m.SyncDir("d"); err != nil {
			return err
		}
		if _, err = m.List("d"); err != nil {
			return err
		}
		r, err := m.Open("d/b")
		if err != nil {
			return err
		}
		if _, err = r.Size(); err != nil {
			return err
		}
		if _, err = r.ReadAt(make([]byte, 2), 0); err != nil {
			return err
		}
		if err = m.Remove("d/b"); err != nil {
			return err
		}
		l, err := m.Lock("d/lock")
		if err != nil {
			return err
		}
		return l.Close()
	}
	for kind := OpCreate; kind <= OpUnlock; kind++ {
		for _, fault := range []Fault{FaultCrashBefore, FaultCrashDuring, FaultCrashAfter} {
			m := NewMemory()
			m.SetInjector(func(op Op) Fault {
				if op.Kind == kind {
					return fault
				}
				return FaultNone
			})
			if err := exercise(m); err != ErrCrashed || !m.Crashed() {
				t.Fatalf("kind %d fault %d: %v", kind, fault, err)
			}
			if _, err := m.List("."); err != ErrCrashed {
				t.Fatal("cleanup escaped crash")
			}
		}
	}
}

func TestFailedSyncLosesSuccessfulWrite(t *testing.T) {
	m := NewMemory()
	f := create(t, m, "log", "durable")
	must(t, m.SyncDir("."))
	write(t, f, "pending")
	if read(t, f) != "durablepending" {
		t.Fatal("write did not reach cache")
	}
	m.SetInjector(func(op Op) Fault {
		if op.Kind == OpSync {
			return FaultError
		}
		return FaultNone
	})
	if err := f.Sync(); !errors.Is(err, errInjected) {
		t.Fatalf("expected failed sync, got %v", err)
	}
	// Deliberately violate the caller rule to demonstrate why retrying is unsafe.
	m.SetInjector(nil)
	must(t, f.Sync())
	m.Crash()
	if contents(t, restart(t, m, 42), "log") != "durable" {
		t.Fatal("seed 42 retry restored lost data")
	}
}

func TestIndependentNameChanges(t *testing.T) {
	m := NewMemory()
	for _, name := range []string{"remove", "source", "target"} {
		create(t, m, name, name)
	}
	must(t, m.SyncDir("."))
	create(t, m, "created", "synced")
	must(t, m.Remove("remove"))
	must(t, m.Rename("source", "target"))
	m.Crash()
	// Each bit names one independent change. In particular, even the
	// fully synced file can vanish unless its directory was synced too.
	var seen [8]bool
	for seed := range uint64(128) {
		r := restart(t, m, seed)
		mask := 0
		switch contents(t, r, "created") {
		case "synced":
			mask |= 1
		case "<missing>":
		default:
			t.Fatalf("seed %d lost synced bytes", seed)
		}
		if contents(t, r, "remove") == "<missing>" {
			mask |= 2
		}
		src, dst := contents(t, r, "source"), contents(t, r, "target")
		switch {
		case src == "<missing>" && dst == "source":
			mask |= 4
		case src == "source" && dst == "target":
		default:
			t.Fatalf("seed %d split rename", seed)
		}
		seen[mask] = true
	}
	for mask, ok := range seen {
		if !ok {
			t.Errorf("seeds 0..127 missing name combination %03b", mask)
		}
	}
}
