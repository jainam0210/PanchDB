package node

import (
	"errors"
	"testing"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/wal"
)

func newMachine(t *testing.T) kv.StateMachine {
	t.Helper()
	codec, err := kv.NewCodec()
	must(t, err)
	sm, err := kv.NewStateMachine(codec)
	must(t, err)
	return sm
}

func noOp(i uint64) raft.Entry { return raft.Entry{Index: i, Term: 1, Type: raft.EntryNoOp} }

// savedAt stores the snapshot of a machine that applied i entries.
func savedAt(t *testing.T, s snapshot.Store, i uint64) *wal.Position {
	t.Helper()
	sm := newMachine(t)
	for n := uint64(1); n <= i; n++ {
		_, err := sm.Apply(noOp(n))
		must(t, err)
	}
	info, err := s.Save(sm.Applied(), sm.Image())
	must(t, err)
	return &info.Position
}

func TestApplier(t *testing.T) {
	s := snapshots(t, newDisk())
	sm := newMachine(t)
	a, err := NewApplier(sm, s)
	must(t, err)
	three, five := savedAt(t, s, 3), savedAt(t, s, 5)
	// Snapshot 3 is gone by the time the applier gets to it.
	must(t, s.Prune())
	got, err := a.Apply([]ApplyItem{
		{Entries: []raft.Entry{noOp(1)}},
		{Restore: three},
		{Entries: []raft.Entry{noOp(4), noOp(5), noOp(6)}},
		{Restore: five}, // already passed
		{Entries: []raft.Entry{noOp(7)}},
	})
	must(t, err)
	var indexes []uint64
	for _, x := range got {
		if x.Result.Status != kv.ResultOK || x.Position.Term != 1 {
			t.Fatal(x)
		}
		indexes = append(indexes, x.Position.Index)
	}
	if len(indexes) != 3 || indexes[0] != 1 || indexes[1] != 6 || indexes[2] != 7 || sm.Applied().Index != 7 {
		t.Fatal(indexes, sm.Applied())
	}
}

func TestApplierStops(t *testing.T) {
	for name, items := range map[string][]ApplyItem{
		"gap":              {{Entries: []raft.Entry{noOp(1), noOp(3)}}},
		"repeated entry":   {{Entries: []raft.Entry{noOp(1), noOp(1)}}},
		"missing snapshot": {{Entries: []raft.Entry{noOp(1)}}, {Restore: &wal.Position{Index: 9, Term: 1}}},
	} {
		t.Run(name, func(t *testing.T) {
			s := snapshots(t, newDisk())
			savedAt(t, s, 5)
			a, err := NewApplier(newMachine(t), s)
			must(t, err)
			if got, err := a.Apply(items); err == nil || got != nil {
				t.Fatal(got, err)
			}
			if _, err = a.Apply(nil); !errors.Is(err, ErrStopped) {
				t.Fatal(err)
			}
		})
	}
	if _, err := NewApplier(nil, nil); err == nil {
		t.Fatal("accepted missing parts")
	}
}
