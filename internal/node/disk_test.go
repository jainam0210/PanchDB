package node

import (
	"errors"
	"io"
	"maps"
	"math/rand/v2"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

// disk is the shared crash filesystem with a record of the calls made on it. It
// starts with the directories that these tests use, and an empty log in wal.
type disk struct {
	vfs.CrashFS
	calls []string
	// stop is the ordinal in calls of the call that gets fault, or 0.
	stop  int
	fault vfs.Fault
}

var opNames = map[vfs.OpKind]string{
	vfs.OpCreate: "create", vfs.OpOpenAppend: "open", vfs.OpOpen: "open", vfs.OpRename: "rename",
	vfs.OpRemove: "remove", vfs.OpMkdirAll: "mkdir", vfs.OpList: "list", vfs.OpSyncDir: "dir",
	vfs.OpLock: "lock", vfs.OpRead: "read", vfs.OpWrite: "write", vfs.OpClose: "close",
	vfs.OpSync: "sync", vfs.OpTruncate: "truncate", vfs.OpSize: "size", vfs.OpUnlock: "close",
}

func newDisk() *disk {
	d := record(vfs.NewMemory())
	for _, dir := range []string{"wal", "q", "snap"} {
		if err := errors.Join(d.MkdirAll(dir), d.SyncDir(".")); err != nil {
			panic(err)
		}
	}
	if err := wal.CreateLog(d, "wal", wal.SyncAlways); err != nil {
		panic(err)
	}
	d.calls = nil
	return d
}

func record(fs vfs.CrashFS) *disk {
	d := &disk{}
	d.attach(fs)
	return d
}

func (d *disk) attach(fs vfs.CrashFS) {
	d.CrashFS = fs
	fs.SetInjector(func(op vfs.Op) vfs.Fault {
		name := op.Name
		if op.Kind == vfs.OpRename {
			name = op.NewName
		}
		d.calls = append(d.calls, opNames[op.Kind]+" "+name)
		if len(d.calls) == d.stop {
			return d.fault
		}
		return vfs.FaultNone
	})
}

// zeroes makes Restart lose everything that was not synced. It is no use for
// other draws: IntN of a number that is not a power of two would never return.
type zeroes struct{}

func (zeroes) Uint64() uint64 { return 0 }

// restart crashes the disk if needed. It keeps everything, as after kill -9, or
// loses all that was not synced.
func (d *disk) restart(keep bool) *disk {
	d.Crash()
	var fs vfs.CrashFS
	var err error
	if keep {
		fs, err = d.RestartKeepAll()
	} else {
		fs, err = d.Restart(rand.New(zeroes{}))
	}
	if err != nil {
		panic(err)
	}
	return record(fs)
}

// quietly runs a fixture change that is not part of the recorded calls.
func (d *disk) quietly(t *testing.T, change func() error) {
	t.Helper()
	calls, stop := d.calls, d.stop
	d.stop = 0
	must(t, change())
	d.calls, d.stop = calls, stop
}

func (d *disk) read(t *testing.T, name string) (data []byte) {
	t.Helper()
	d.quietly(t, func() error {
		f, err := d.Open(name)
		if err != nil {
			return err
		}
		size, err := f.Size()
		if err != nil {
			return err
		}
		data = make([]byte, size)
		_, err = io.ReadFull(io.NewSectionReader(f, 0, size), data)
		return errors.Join(err, f.Close())
	})
	return data
}

// put replaces a file, durably. Tests use it to damage one.
func (d *disk) put(t *testing.T, name string, data []byte) {
	t.Helper()
	d.quietly(t, func() error {
		if names, err := d.List(path.Dir(name)); err != nil || slices.Contains(names, path.Base(name)) {
			if err = errors.Join(err, d.Remove(name)); err != nil {
				return err
			}
		}
		f, err := d.Create(name)
		if err != nil {
			return err
		}
		_, err = f.Write(data)
		return errors.Join(err, f.Sync(), f.Close(), d.SyncDir(path.Dir(name)))
	})
}

func (d *disk) drop(t *testing.T, name string) {
	t.Helper()
	d.quietly(t, func() error { return errors.Join(d.Remove(name), d.SyncDir(path.Dir(name))) })
}

func (d *disk) flip(t *testing.T, name string, offset int) {
	t.Helper()
	b := d.read(t, name)
	b[offset] ^= 1
	d.put(t, name, b)
}

// files returns the content of every file in dirs.
func (d *disk) files(t *testing.T, dirs ...string) map[string]string {
	t.Helper()
	all := map[string]string{}
	for _, dir := range dirs {
		var names []string
		d.quietly(t, func() (err error) { names, err = d.List(dir); return err })
		for _, name := range names {
			all[path.Join(dir, name)] = string(d.read(t, path.Join(dir, name)))
		}
	}
	return all
}

func sameFiles(a, b map[string]string) bool { return maps.Equal(a, b) }

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// crashEach runs work once per filesystem call and crashes before, during or
// after that call. It also lets each call fail without a crash, which may only
// be followed by closes. check sees what each kind of restart can leave: all of
// the unsynced changes, none of them, and several mixtures. The last round has
// no fault, so what work did must then be durable.
func crashEach(t *testing.T, prepare func(*disk) func() error, check func(d *disk, done bool)) {
	t.Helper()
	faults := []vfs.Fault{vfs.FaultCrashBefore, vfs.FaultCrashDuring, vfs.FaultCrashAfter, vfs.FaultError, vfs.FaultErrorKept}
	for _, fault := range faults {
		for n := 1; ; n++ {
			d := newDisk()
			work := prepare(d)
			d.calls, d.stop, d.fault = nil, n, fault
			err := work()
			hit := len(d.calls) >= n
			if hit != (err != nil) {
				t.Fatalf("fault=%d stop=%d calls=%v err=%v", fault, n, d.calls, err)
			}
			if hit {
				for _, op := range d.calls[n:] {
					if !strings.HasPrefix(op, "close ") {
						t.Fatalf("fault=%d continued after call %d: %v", fault, n, d.calls)
					}
				}
			}
			context := func() { t.Logf("fault=%d stop=%d calls=%v", fault, n, d.calls) }
			func() {
				defer func() {
					if t.Failed() {
						context()
					}
				}()
				check(d.restart(true), !hit)
				check(d.restart(false), !hit)
				for seed := range uint64(6) {
					fs, err := d.Restart(rand.New(rand.NewPCG(seed, uint64(n))))
					must(t, err)
					check(record(fs), !hit)
				}
			}()
			if !hit {
				break
			}
		}
	}
}
