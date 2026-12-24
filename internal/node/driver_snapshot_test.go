package node

import (
	"bytes"
	"errors"
	"io"
	"path"
	"slices"
	"testing"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/wal"
)

func snapshots(t *testing.T, d *disk) snapshot.Store {
	t.Helper()
	s, err := snapshot.Open(d, snapshot.Options{Dir: "snap", MaxBytes: 1024})
	must(t, err)
	return s
}

func save(t *testing.T, s snapshot.Store, p wal.Position) []byte {
	t.Helper()
	info, err := s.Save(p, bytes.NewBufferString("state"))
	must(t, err)
	r, got, err := s.OpenRaw(p)
	must(t, err)
	b, err := io.ReadAll(r)
	must(t, err)
	must(t, r.Close())
	if info != got || int64(len(b)) != got.Size {
		t.Fatal(info, got)
	}
	return b
}

func stage(t *testing.T, s snapshot.Store, p wal.Position, b []byte) snapshot.StagedID {
	t.Helper()
	tr, err := s.Stage(p, int64(len(b)))
	must(t, err)
	_, err = tr.Write(b[:2])
	must(t, err)
	_, err = tr.Write(b[2:])
	must(t, err)
	id, err := tr.Finish()
	must(t, err)
	must(t, tr.Abort())
	if id == 0 {
		t.Fatal("zero ID")
	}
	return id
}

func TestSnapshotCrashes(t *testing.T) {
	old := wal.Position{Index: 1, Term: 1}
	next := wal.Position{Index: 10, Term: 2}
	raw := save(t, snapshots(t, newDisk()), next)
	for _, op := range []string{"save", "install", "prune"} {
		t.Run(op, func(t *testing.T) {
			crashEach(t, func(d *disk) func() error {
				s := snapshots(t, d)
				save(t, s, old)
				switch op {
				case "install":
					id := stage(t, s, next, raw)
					return func() error { _, err := s.Install(id); return err }
				case "prune":
					save(t, s, next)
					return s.Prune
				default:
					return func() error { _, err := s.Save(next, bytes.NewBufferString("state")); return err }
				}
			}, func(d *disk, done bool) {
				s := snapshots(t, d)
				i, ok := s.Latest()
				if !ok || i.Position != next && (done || op == "prune" || i.Position != old) {
					t.Fatal(i)
				}
				r, err := s.OpenBody(i.Position)
				must(t, err)
				b, err := io.ReadAll(r)
				must(t, err)
				must(t, r.Close())
				if string(b) != "state" {
					t.Fatal("lost body")
				}
				names, err := d.List("snap")
				must(t, err)
				for _, name := range names {
					if path.Ext(name) != ".snap" {
						t.Fatal(names)
					}
				}
			})
		})
	}
}

func TestStageAndPrune(t *testing.T) {
	d := newDisk()
	s := snapshots(t, d)
	old := wal.Position{Index: 9, Term: 1}
	p := wal.Position{Index: 10, Term: 2}
	prev := save(t, s, old)
	r, _, err := s.OpenRaw(old)
	must(t, err)
	body, err := s.OpenBody(old)
	must(t, err)
	b := save(t, snapshots(t, newDisk()), p)
	a, c := stage(t, s, p, b), stage(t, s, p, b)
	if a == c {
		t.Fatal("duplicate ID")
	}
	must(t, s.Discard(a))
	must(t, s.Discard(a))
	if _, err = s.Install(a); !errors.Is(err, snapshot.ErrNotFound) {
		t.Fatal(err)
	}
	_, err = s.Install(c)
	must(t, err)
	must(t, s.Prune())
	must(t, s.Prune())
	if _, err := s.OpenBody(old); !errors.Is(err, snapshot.ErrNotFound) {
		t.Fatal(err)
	}
	v, err := io.ReadAll(r)
	must(t, err)
	must(t, r.Close())
	w, err := io.ReadAll(body)
	must(t, err)
	must(t, body.Close())
	if !bytes.Equal(v, prev) || string(w) != "state" {
		t.Fatal("prune invalidated readers")
	}
	if _, err = s.Save(old, bytes.NewBuffer(nil)); !errors.Is(err, snapshot.ErrOutdated) {
		t.Fatal(err)
	}
	if _, err = s.Stage(p, 1025); !errors.Is(err, snapshot.ErrTooLarge) {
		t.Fatal(err)
	}
	tr, err := s.Stage(p, 1)
	must(t, err)
	if _, err = tr.Write(b); !errors.Is(err, snapshot.ErrTooLarge) {
		t.Fatal(err)
	}
	must(t, tr.Abort())
	for _, bad := range [][]byte{prev, b[:len(b)-1], nil} {
		tr, err = s.Stage(p, int64(len(b)))
		must(t, err)
		_, err = tr.Write(bad)
		must(t, err)
		if _, err = tr.Finish(); !errors.Is(err, snapshot.ErrCorrupt) {
			t.Fatal(err)
		}
	}
}

func TestSnapshotVerification(t *testing.T) {
	for _, offset := range []int{0, 24, 29} {
		d := newDisk()
		s := snapshots(t, d)
		save(t, s, wal.Position{Index: 1, Term: 1})
		p := wal.Position{Index: 2, Term: 1}
		d.calls = nil
		_, err := s.Save(p, bytes.NewBufferString("state"))
		must(t, err)
		names, err := d.List("snap")
		must(t, err)
		name := "snap/" + names[1]
		renamed := slices.Index(d.calls, "rename "+name)
		if renamed < 0 || d.calls[renamed+1] != "dir snap" || d.calls[renamed+2] != "open "+name || !slices.Contains(d.calls, "read "+name) {
			t.Fatal(d.calls)
		}
		d.flip(t, name, offset)
		r, err := s.OpenBody(p)
		if err == nil {
			_, err = io.ReadAll(r)
			must(t, r.Close())
		}
		if !errors.Is(err, snapshot.ErrCorrupt) {
			t.Fatal(err)
		}
		if _, err = snapshot.Open(d, snapshot.Options{Dir: "snap"}); !errors.Is(err, snapshot.ErrCorrupt) {
			t.Fatal("fell back", err)
		}
	}
}

type interleavedImage func(io.Writer) (int64, error)

func (fn interleavedImage) WriteTo(w io.Writer) (int64, error) { return fn(w) }

func TestInstallDuringLocalSave(t *testing.T) {
	d := newDisk()
	s := snapshots(t, d)
	p := wal.Position{Index: 4, Term: 2}
	id := stage(t, s, p, save(t, snapshots(t, newDisk()), p))
	_, err := s.Save(wal.Position{Index: 3, Term: 1}, interleavedImage(func(w io.Writer) (int64, error) {
		_, err := s.Install(id)
		must(t, err)
		return bytes.NewBufferString("older").WriteTo(w)
	}))
	if !errors.Is(err, snapshot.ErrOutdated) {
		t.Fatal(err)
	}
	got, ok := s.Latest()
	if !ok || got.Position != p {
		t.Fatal(got)
	}
}

func TestStagingCrashes(t *testing.T) {
	p := wal.Position{Index: 3, Term: 1}
	b := save(t, snapshots(t, newDisk()), p)
	crashEach(t, func(d *disk) func() error {
		s := snapshots(t, d)
		return func() error {
			tr, err := s.Stage(p, int64(len(b)))
			if err != nil {
				return err
			}
			if _, err = tr.Write(b); err != nil {
				return err
			}
			_, err = tr.Finish()
			return err
		}
	}, func(d *disk, done bool) {
		if _, found := snapshots(t, d).Latest(); found {
			t.Fatal("staged file became current")
		}
		names, err := d.List("snap")
		must(t, err)
		if len(names) != 0 {
			t.Fatal(names)
		}
	})
}

func TestIdenticalSnapshotFiles(t *testing.T) {
	codec, err := kv.NewCodec()
	must(t, err)
	var first []byte
	for range 2 {
		sm, err := kv.NewStateMachine(codec)
		must(t, err)
		commands := []kv.Command{{Type: kv.CmdRegisterSession},
			{Type: kv.CmdPut, Session: 1, Sequence: 1, Key: []byte("z"), Value: []byte("value")},
			{Type: kv.CmdBatch, Session: 1, Sequence: 2, Ops: []kv.Op{{Key: []byte("b")}, {Key: []byte("a")}}},
			{Type: kv.CmdCAS, Session: 1, Sequence: 3, Key: []byte("z"), ExpectAbsent: true}}
		var retry raft.Entry
		for i, c := range commands {
			b, err := codec.Encode(c)
			must(t, err)
			retry = raft.Entry{Index: uint64(i + 1), Term: 1, Type: raft.EntryCommand, Data: b}
			_, err = sm.Apply(retry)
			must(t, err)
		}
		d := newDisk()
		s := snapshots(t, d)
		img := sm.Image()
		info, err := s.Save(img.Position(), img)
		must(t, err)
		s = snapshots(t, d.restart(false))
		raw, _, err := s.OpenRaw(info.Position)
		must(t, err)
		data, err := io.ReadAll(raw)
		must(t, err)
		must(t, raw.Close())
		if first != nil && !bytes.Equal(first, data) {
			t.Fatal("different snapshot files")
		}
		first = data
		restored, err := kv.NewStateMachine(codec)
		must(t, err)
		body, err := s.OpenBody(info.Position)
		must(t, err)
		must(t, restored.Restore(info.Position, body))
		must(t, body.Close())
		retry.Index++
		result, err := restored.Apply(retry)
		must(t, err)
		if result.Current != kv.CurrentReturned || string(result.CurrentValue) != "value" {
			t.Fatal("lost stored result")
		}
	}
}

// Corrupt the renamed file before Save gets a chance to verify it.
type corruptOnRename struct {
	*disk
	t *testing.T
}

func (d corruptOnRename) Rename(from, to string) error {
	if err := d.disk.Rename(from, to); err != nil {
		return err
	}
	d.flip(d.t, to, 0)
	return nil
}

func TestReadBackFailure(t *testing.T) {
	d := newDisk()
	old := wal.Position{Index: 1, Term: 1}
	save(t, snapshots(t, d), old)
	s, err := snapshot.Open(corruptOnRename{d, t}, snapshot.Options{Dir: "snap"})
	must(t, err)
	_, err = s.Save(wal.Position{Index: 2, Term: 1}, bytes.NewBufferString("new"))
	if !errors.Is(err, snapshot.ErrCorrupt) {
		t.Fatal(err)
	}
	if info, ok := s.Latest(); !ok || info.Position != old {
		t.Fatal("unverified file published")
	}
	if err = s.Prune(); err == nil {
		t.Fatal("prune after failure")
	}
	names, err := d.List("snap")
	must(t, err)
	if len(names) != 2 {
		t.Fatal("lost previous verified snapshot")
	}
}
