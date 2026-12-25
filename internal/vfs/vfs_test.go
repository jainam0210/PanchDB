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

// failOnce lets the next call of a kind fail.
func failOnce(m CrashFS, kind OpKind, fault Fault) {
	m.SetInjector(func(op Op) Fault {
		if op.Kind != kind {
			return FaultNone
		}
		m.(*memory).inject = nil // the injector runs under the lock
		return fault
	})
}

// After a failed sync the data may still be readable, in this process and in the
// next one. Either way no later sync makes it durable, not even one that also
// writes something new. Violating the caller rule here shows why it exists.
func TestFailedFileSync(t *testing.T) {
	for _, tc := range []struct {
		fault                Fault
		visible, later, full string
	}{
		{FaultError, "durable", "durable", "durable+"},
		{FaultErrorKept, "durablepending", "durable", "durable\x00\x00\x00\x00\x00\x00\x00+"},
	} {
		for _, killed := range []bool{false, true} {
			m := NewMemory()
			f := create(t, m, "log", "durable")
			must(t, m.SyncDir("."))
			write(t, f, "pending")
			if read(t, f) != "durablepending" {
				t.Fatal("write did not reach cache")
			}
			failOnce(m, OpSync, tc.fault)
			if err := f.Sync(); !errors.Is(err, errInjected) {
				t.Fatalf("expected failed sync, got %v", err)
			}
			if killed {
				m.Crash()
				var err error
				m, err = m.RestartKeepAll()
				must(t, err)
				f, err = m.OpenAppend("log")
				must(t, err)
			}
			if got := read(t, f); got != tc.visible {
				t.Fatalf("fault %d: visible %q", tc.fault, got)
			}
			must(t, f.Sync())
			lost := func(want string) {
				t.Helper()
				for seed := range uint64(32) {
					if got := contents(t, restart(t, m, seed), "log"); got != want {
						t.Fatalf("fault %d, killed %t, seed %d: %q after a power loss, want %q", tc.fault, killed, seed, got, want)
					}
				}
			}
			m.(*memory).crashed = true
			lost(tc.later)
			m.(*memory).crashed = false
			write(t, f, "+")
			must(t, f.Sync())
			m.Crash()
			lost(tc.full)
		}
	}
}

// A truncation can be lost in the same way.
func TestFailedSyncOfTruncation(t *testing.T) {
	m := NewMemory()
	f := create(t, m, "log", "durable")
	must(t, m.SyncDir("."))
	must(t, f.Truncate(3))
	failOnce(m, OpSync, FaultErrorKept)
	if f.Sync() == nil || read(t, f) != "dur" {
		t.Fatal("fixture")
	}
	must(t, f.Sync())
	m.Crash()
	if got := contents(t, restart(t, m, 1), "log"); got != "durable" {
		t.Fatal(got)
	}
}

func TestFailedDirectorySync(t *testing.T) {
	names := func(m FS) string {
		return contents(t, m, "new") + " " + contents(t, m, "gone") + " " + contents(t, m, "a") + " " + contents(t, m, "b")
	}
	const before, after = "<missing> gone a b", "new <missing> <missing> a"
	for _, tc := range []struct {
		fault   Fault
		visible string
		undead  []string
	}{{FaultError, before, nil}, {FaultErrorKept, after, []string{"d/a", "d/gone"}}} {
		for _, killed := range []bool{false, true} {
			top := NewMemory()
			must(t, top.MkdirAll("d"))
			must(t, top.SyncDir("."))
			m := prefixed{top}
			for _, name := range []string{"gone", "a", "b"} {
				create(t, m, name, name)
			}
			must(t, m.SyncDir("."))
			create(t, m, "new", "new")
			must(t, m.Remove("gone"))
			must(t, m.Rename("a", "b"))
			failOnce(top, OpSyncDir, tc.fault)
			if err := m.SyncDir("."); !errors.Is(err, errInjected) {
				t.Fatal(err)
			}
			if killed {
				top.Crash()
				var err error
				top, err = top.RestartKeepAll()
				must(t, err)
				m = prefixed{top}
			}
			if got := names(m); got != tc.visible {
				t.Fatalf("fault %d: visible %q", tc.fault, got)
			}
			create(t, m, "other", "other")
			must(t, m.SyncDir("."))
			top.Crash()
			for seed := range uint64(32) {
				r := restart(t, top, seed)
				if got := names(prefixed{r}) + " " + contents(t, prefixed{r}, "other"); got != before+" other" {
					t.Fatalf("fault %d, killed %t, seed %d: %q after a power loss", tc.fault, killed, seed, got)
				}
				if got := r.Undead(); !slices.Equal(got, tc.undead) {
					t.Fatalf("fault %d: back from the dead %v, want %v", tc.fault, got, tc.undead)
				}
			}
		}
	}
}

// Changing a name again after the failure is a new change, and it can be synced.
func TestNameIsMadeDurableByANewChange(t *testing.T) {
	m := NewMemory()
	create(t, m, "file", "old")
	must(t, m.SyncDir("."))
	for _, name := range []string{"tmp1", "tmp2"} {
		create(t, m, name, name)
		must(t, m.Rename(name, "file"))
		if name == "tmp1" {
			failOnce(m, OpSyncDir, FaultErrorKept)
			if m.SyncDir(".") == nil {
				t.Fatal("no fault")
			}
		}
	}
	must(t, m.SyncDir("."))
	m.Crash()
	for seed := range uint64(32) {
		if got := contents(t, restart(t, m, seed), "file"); got != "tmp2" {
			t.Fatal(seed, got)
		}
	}
}

// prefixed moves every name into the directory d.
type prefixed struct{ CrashFS }

func (p prefixed) Create(name string) (File, error) { return p.CrashFS.Create("d/" + name) }
func (p prefixed) Open(name string) (File, error)   { return p.CrashFS.Open("d/" + name) }
func (p prefixed) Remove(name string) error         { return p.CrashFS.Remove("d/" + name) }
func (p prefixed) Rename(a, b string) error         { return p.CrashFS.Rename("d/"+a, "d/"+b) }
func (p prefixed) SyncDir(string) error             { return p.CrashFS.SyncDir("d") }

// A crash in the middle of a sync leaves some of the data durable and not all of
// it, on every restart. Without this, no simulation would tear a synced write.
func TestCrashDuringSyncTears(t *testing.T) {
	m := NewMemory()
	f := create(t, m, "log", "ok")
	must(t, m.SyncDir("."))
	write(t, f, "12345678")
	failOnce(m, OpSync, FaultCrashDuring)
	if err := f.Sync(); err != ErrCrashed {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for seed := range uint64(64) {
		got := contents(t, restart(t, m, seed), "log")
		if len(got) < 6 || got[:6] != "ok1234" {
			t.Fatalf("seed %d lost what the sync had written: %q", seed, got)
		}
		seen[got] = true
	}
	if !seen["ok1234"] {
		t.Fatal("seeds 0..63 never left the data torn in the middle")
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
