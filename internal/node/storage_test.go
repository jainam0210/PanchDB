package node

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

var storageDirs = []string{"data", "data/wal", "data/snap", "data/quarantine"}

func storageOptions(mode InitMode) StorageOptions {
	return StorageOptions{Dir: "data", ClusterID: "test", NodeID: 1, Init: mode, SegmentBytes: 1, MaxSnapshotBytes: 1024}
}

func mustOpen(t *testing.T, d *disk, mode InitMode) *Storage {
	t.Helper()
	st, err := OpenStorage(d, storageOptions(mode))
	must(t, err)
	return st
}

// dataFiles returns every file of a node. Directories are left out.
func dataFiles(t *testing.T, d *disk) map[string]string {
	t.Helper()
	all := d.files(t, storageDirs[1:]...)
	var names []string
	d.quietly(t, func() (err error) { names, err = d.List("data"); return err })
	for _, name := range names {
		if full := "data/" + name; full != "data/wal" && full != "data/snap" && full != "data/quarantine" && name != lockName {
			all[full] = string(d.read(t, full))
		}
	}
	return all
}

// usedNode has a snapshot at 4, a log of 3 to 8 behind it, and term 2.
func usedNode(t *testing.T) (*disk, raft.Restored) {
	t.Helper()
	d := newDisk()
	st := mustOpen(t, d, InitNew)
	if !st.Initialized || !reflect.DeepEqual(st.Restored, raft.Restored{}) {
		t.Fatal(st.Restored)
	}
	must(t, st.Meta.Save(raft.Meta{Term: 2, VotedFor: 3}))
	for i := uint64(1); i <= 8; i++ {
		must(t, st.Log.Append([]raft.Entry{entry(i)}))
	}
	save(t, st.Snapshots, wal.Position{Index: 4, Term: 1})
	must(t, st.Log.CompactTo(2))
	must(t, st.Close())
	want := raft.Restored{Meta: raft.Meta{Term: 2, VotedFor: 3}, SnapshotIndex: 4, SnapshotTerm: 1, PrevIndex: 2, PrevTerm: 1}
	for i := uint64(3); i <= 8; i++ {
		want.Entries = append(want.Entries, entry(i))
	}
	return d, want
}

func TestOpenStorageModes(t *testing.T) {
	for _, tc := range []struct {
		dir         string
		mode        InitMode
		want        error
		initialized bool
	}{
		{"missing", InitNever, ErrNotInitialized, false},
		{"missing", InitNew, nil, true},
		{"missing", InitIfEmpty, nil, true},
		{"empty", InitNever, ErrNotInitialized, false},
		{"empty", InitNew, nil, true},
		{"empty", InitIfEmpty, nil, true},
		{"used", InitNever, nil, false},
		{"used", InitNew, ErrAlreadyInitialized, false},
		{"used", InitIfEmpty, nil, false},
	} {
		d := newDisk()
		switch tc.dir {
		case "empty":
			must(t, d.MkdirAll("data"))
		case "used":
			d, _ = usedNode(t)
		}
		st, err := OpenStorage(d, storageOptions(tc.mode))
		if !errors.Is(err, tc.want) || err == nil && st.Initialized != tc.initialized {
			t.Fatalf("%s directory, mode %d: %v", tc.dir, tc.mode, err)
		}
		if err != nil {
			if _, listErr := d.List("data"); tc.dir == "missing" && listErr == nil {
				t.Fatal("refused, but created the directory")
			}
			continue
		}
		if _, err = OpenStorage(d, storageOptions(InitIfEmpty)); !errors.Is(err, vfs.ErrLocked) {
			t.Fatal("second owner", err)
		}
		must(t, st.Close())
		// A failed attempt gives the lock back.
		if _, err = OpenStorage(d, storageOptions(InitNew)); !errors.Is(err, ErrAlreadyInitialized) {
			t.Fatal(err)
		}
		must(t, mustOpen(t, d, InitNever).Close())
	}
}

func TestIdentity(t *testing.T) {
	d, _ := usedNode(t)
	before := dataFiles(t, d)
	for _, change := range []func(*StorageOptions){
		func(o *StorageOptions) { o.NodeID = 2 },
		func(o *StorageOptions) { o.ClusterID = "tess" },
		func(o *StorageOptions) { o.ClusterID = "test2" },
	} {
		o := storageOptions(InitIfEmpty)
		change(&o)
		if _, err := OpenStorage(d, o); !errors.Is(err, ErrWrongIdentity) {
			t.Fatal(err)
		}
	}
	for offset := range len(before["data/IDENTITY"]) {
		d.flip(t, "data/IDENTITY", offset)
		if _, err := OpenStorage(d, storageOptions(InitIfEmpty)); !errors.Is(err, wal.ErrCorrupt) {
			t.Fatal(offset, err)
		}
		d.flip(t, "data/IDENTITY", offset)
	}
	for _, bad := range []StorageOptions{{Dir: "data", ClusterID: "test"}, {Dir: "data", NodeID: 1}} {
		if _, err := OpenStorage(d, bad); err == nil {
			t.Fatal("accepted incomplete identity")
		}
	}
	if !sameFiles(before, dataFiles(t, d)) {
		t.Fatal("refusal changed files")
	}
}

// A directory of an earlier format is refused before anything else is read or
// changed, with a message that says what is wrong.
func TestOlderFormat(t *testing.T) {
	d, _ := usedNode(t)
	b := d.read(t, "data/IDENTITY")
	b[4] = 1
	binary.LittleEndian.PutUint32(b[len(b)-4:], crc32.Checksum(b[:len(b)-4], castagnoli))
	d.put(t, "data/IDENTITY", b)
	before := dataFiles(t, d)
	_, err := OpenStorage(d, storageOptions(InitIfEmpty))
	if !errors.Is(err, ErrWrongIdentity) || !strings.Contains(err.Error(), "found format version 1, but this build reads only version 2") {
		t.Fatal(err)
	}
	if !sameFiles(before, dataFiles(t, d)) {
		t.Fatal("refusal changed files")
	}
}

// Losing only the identity file must not turn a used node into a new one.
func TestUsedDirectoryWithoutIdentity(t *testing.T) {
	for _, left := range []string{"all", "meta", "wal", "snap", "unknown"} {
		d, _ := usedNode(t)
		d.drop(t, "data/IDENTITY")
		keep := map[string]string{"meta": "data/meta", "wal": "data/wal/", "snap": "data/snap/", "all": "data/"}[left]
		if left == "unknown" {
			d.put(t, "data/other", nil)
			keep = "data/other"
		}
		for name := range dataFiles(t, d) {
			if !strings.HasPrefix(name, keep) {
				d.drop(t, name)
			}
		}
		before := dataFiles(t, d)
		for _, mode := range []InitMode{InitNever, InitNew, InitIfEmpty} {
			if _, err := OpenStorage(d, storageOptions(mode)); !errors.Is(err, wal.ErrCorrupt) {
				t.Fatalf("%s left, mode %d: %v", left, mode, err)
			}
		}
		if !sameFiles(before, dataFiles(t, d)) {
			t.Fatal("refusal changed files")
		}
	}
}

func TestInitializationCrashes(t *testing.T) {
	for _, mode := range []InitMode{InitNew, InitIfEmpty} {
		crashEach(t, func(d *disk) func() error {
			return func() error {
				st, err := OpenStorage(d, storageOptions(mode))
				if err != nil {
					return err
				}
				return st.Close()
			}
		}, func(d *disk, done bool) {
			st, err := OpenStorage(d, storageOptions(InitNever))
			if err == nil {
				must(t, st.Close())
			} else if done || !errors.Is(err, ErrNotInitialized) {
				t.Fatal(err)
			}
			st = mustOpen(t, d, InitIfEmpty)
			if done && st.Initialized || !reflect.DeepEqual(st.Restored, raft.Restored{}) {
				t.Fatal(st.Restored)
			}
			must(t, st.Close())
		})
	}
}

func leaveTemps(t *testing.T, d *disk) {
	for _, dir := range storageDirs {
		d.put(t, dir+"/1.tmp", []byte("unfinished"))
	}
	d.put(t, "data/meta.tmp", nil)
}

// Every start repairs what the crash of an earlier one left, wherever it was
// interrupted, and always ends in the same state.
func TestRecoveryCrashes(t *testing.T) {
	for _, kind := range []string{"clean", "torn frame", "unfinished segment", "empty segment", "discarded log"} {
		t.Run(kind, func(t *testing.T) {
			var want raft.Restored
			var torn int64
			crashEach(t, func(d *disk) func() error {
				var used *disk
				used, want = usedNode(t)
				d.attach(used.CrashFS)
				last := "data/wal/00000000000000000008-00000000000000000008.seg"
				next := "data/wal/00000000000000000009-00000000000000000009.seg"
				switch kind {
				case "torn frame":
					b := d.read(t, last)
					torn = int64(len(b) - 5 - 36)
					d.put(t, last, b[:len(b)-5])
					want.Entries = want.Entries[:5]
				case "unfinished segment":
					torn = 3
					d.put(t, next, []byte("bad"))
				case "empty segment":
					torn = 0
					d.put(t, next, nil)
				case "discarded log":
					// As left by a crash between Install and Reset.
					fresh := newDisk()
					p := wal.Position{Index: 20, Term: 2}
					save(t, snapshots(t, fresh), p)
					for name, data := range fresh.files(t, "snap") {
						d.put(t, "data/"+name, []byte(data))
					}
					want = raft.Restored{Meta: want.Meta, SnapshotIndex: 20, SnapshotTerm: 2, PrevIndex: 20, PrevTerm: 2}
				}
				leaveTemps(t, d)
				return func() error {
					st, err := OpenStorage(d, storageOptions(InitNever))
					if err != nil {
						return err
					}
					r := st.Recovery
					if quarantined := strings.HasPrefix(kind, "torn") || strings.HasSuffix(kind, "segment"); r.Discarded != (kind == "discarded log") ||
						quarantined != (r.TornFile != "") || quarantined && r.TornBytes != torn || r.Entries != len(want.Entries) {
						t.Fatal(r)
					}
					return st.Close()
				}
			}, func(d *disk, _ bool) {
				st := mustOpen(t, d, InitNever)
				if !reflect.DeepEqual(st.Restored, want) {
					t.Fatal(st.Restored)
				}
				// The core accepts it, which checks the same bounds again.
				raft.New(raft.Config{ID: 1, ElectionTicksMin: 10, ElectionTicksMax: 20, HeartbeatTicks: 1, MaxBatchBytes: 1,
					MaxBatchEntries: 1, MaxPendingReads: 1, Rand: rand.New(rand.NewPCG(1, 1))}, st.Restored)
				must(t, st.Close())
				for name := range dataFiles(t, d) {
					if strings.HasSuffix(name, ".tmp") {
						t.Fatal("left", name)
					}
				}
			})
		})
	}
}

// Whatever is damaged, both starts refuse and no segment, snapshot or metadata
// changes. If the first start deleted an unfinished last segment, the second
// would take damage in the segment before it for a torn write.
func TestCorruptStorageRefusesTwice(t *testing.T) {
	last := "data/wal/00000000000000000008-00000000000000000008.seg"
	next := "data/wal/00000000000000000009-00000000000000000009.seg"
	snap := "data/snap/00000000000000000004-00000000000000000001.snap"
	for _, tc := range []struct {
		name   string
		damage func(*testing.T, *disk)
		want   error
	}{
		{"segment before an unfinished one", func(t *testing.T, d *disk) {
			d.flip(t, last, 40)
			d.put(t, next, []byte("bad"))
		}, wal.ErrCorrupt},
		{"payload before an empty one", func(t *testing.T, d *disk) {
			d.flip(t, last, 60)
			d.put(t, next, nil)
		}, wal.ErrCorrupt},
		{"snapshot, with a torn log", func(t *testing.T, d *disk) {
			d.flip(t, snap, 25)
			d.put(t, next, []byte("bad"))
		}, snapshot.ErrCorrupt},
		{"metadata, with a torn log", func(t *testing.T, d *disk) {
			d.flip(t, "data/meta", 5)
			d.put(t, next, []byte("bad"))
		}, wal.ErrCorrupt},
		{"lost metadata", func(t *testing.T, d *disk) { d.drop(t, "data/meta") }, wal.ErrCorrupt},
		{"lost snapshot", func(t *testing.T, d *disk) {
			d.drop(t, snap)
			d.put(t, next, []byte("bad"))
		}, wal.ErrCorrupt},
		{"log of a later term than the metadata", func(t *testing.T, d *disk) {
			// As if meta were an older copy: this node may have voted since. The
			// log is complete from its start, so nothing else is wrong with it.
			d.attach(newDisk().CrashFS)
			st := mustOpen(t, d, InitNew)
			must(t, st.Meta.Save(raft.Meta{Term: 1}))
			must(t, st.Log.Append([]raft.Entry{entry(1), {Index: 2, Term: 2, Type: raft.EntryNoOp}}))
			must(t, st.Close())
			d.put(t, "data/wal/00000000000000000002-00000000000000000003.seg", []byte("bad"))
		}, wal.ErrCorrupt},
		{"snapshot of a later term than the metadata", func(t *testing.T, d *disk) {
			d.quietly(t, func() error {
				m, err := wal.OpenMeta(d, "data", 0)
				return errors.Join(err, m.Save(raft.Meta{}))
			})
		}, wal.ErrCorrupt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, _ := usedNode(t)
			tc.damage(t, d)
			before := dataFiles(t, d)
			for range 2 {
				if _, err := OpenStorage(d, storageOptions(InitNever)); !errors.Is(err, tc.want) {
					t.Fatal(err)
				}
				if !sameFiles(before, dataFiles(t, d)) {
					t.Fatal("refusal changed files")
				}
				d = d.restart(false)
			}
		})
	}
}

func TestStorageSyncNever(t *testing.T) {
	d := newDisk()
	o := storageOptions(InitNew)
	o.Sync = wal.SyncNever
	st, err := OpenStorage(d, o)
	must(t, err)
	must(t, st.Close())
	for _, op := range d.calls {
		if strings.HasPrefix(op, "sync ") || strings.HasPrefix(op, "dir ") {
			t.Fatal(d.calls)
		}
	}
}

// The same code has to work on a real directory, with a real lock.
func TestStorageOnDisk(t *testing.T) {
	o := storageOptions(InitNew)
	o.Dir = t.TempDir() + "/a/b"
	st, err := OpenStorage(vfs.OS{}, o)
	must(t, err)
	must(t, st.Meta.Save(raft.Meta{Term: 1}))
	must(t, st.Log.Append([]raft.Entry{entry(1), entry(2)}))
	if _, err = OpenStorage(vfs.OS{}, o); !errors.Is(err, vfs.ErrLocked) {
		t.Fatal(err)
	}
	must(t, st.Close())
	o.Init = InitNever
	st, err = OpenStorage(vfs.OS{}, o)
	must(t, err)
	if len(st.Restored.Entries) != 2 || st.Restored.Meta.Term != 1 {
		t.Fatal(st.Restored)
	}
	must(t, st.Close())
}
