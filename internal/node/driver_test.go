package node

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type script struct {
	status raft.Status
	steps  []raft.Effects
	seen   []raft.Event
}

func (c *script) Status() raft.Status { return c.status }

func (c *script) Step(e raft.Event) raft.Effects {
	c.seen = append(c.seen, e)
	if len(c.steps) == 0 {
		return raft.Effects{}
	}
	f := c.steps[0]
	c.steps = c.steps[1:]
	return f
}

func setupDriver(t *testing.T, d *disk, c *script) (*Driver, snapshot.Store) {
	t.Helper()
	m, err := wal.CreateMeta(d, ".", 0)
	must(t, err)
	s := snapshots(t, d)
	l := openLog(t, d, logOptions())
	driver, err := NewDriver(DriverConfig{Core: c, Log: l, Meta: m, Snapshots: s})
	must(t, err)
	return driver, s
}

func TestEarlyFlushPersisted(t *testing.T) {
	c := &script{steps: []raft.Effects{
		{Append: []raft.Entry{entry(1)}, Send: []raft.Send{{Call: 1}}},
		{Append: []raft.Entry{entry(2)}, Proposals: []raft.ProposalResult{{ID: 7, Accepted: true}}},
		{Meta: &raft.Meta{Term: 2, VotedFor: 1}, Send: []raft.Send{{Call: 2}}},
		{Commit: 2, Reads: []raft.ReadResult{{ID: 8, OK: true}}, RoleChange: &raft.RoleChange{Role: raft.Leader}},
	}}
	d := newDisk()
	driver, _ := setupDriver(t, d, c)
	d.calls = nil
	out, err := driver.Process([]raft.Event{raft.Tick{}, raft.Tick{}, raft.Tick{}})
	must(t, err)
	if len(c.seen) != 4 || c.seen[3] != (raft.Persisted{Index: 2, Term: 1}) {
		t.Fatal(c.seen)
	}
	if len(out.Apply) != 1 || len(out.Apply[0].Entries) != 2 || len(out.Send) != 2 || out.Send[0].Call != 1 || out.Send[1].Call != 2 || len(out.Reads) != 1 || len(out.RoleChanges) != 1 || len(out.Proposals) != 1 {
		t.Fatal(out)
	}
	var syncs int
	for _, op := range d.calls {
		if strings.HasPrefix(op, "sync wal/") {
			syncs++
		}
		if op == "create meta.tmp" && syncs != 1 {
			t.Fatal(d.calls)
		}
	}
	if syncs != 1 || driver.LogBytes() == 0 {
		t.Fatal(d.calls)
	}
}

func TestDriverPrunes(t *testing.T) {
	for _, op := range []string{"install", "no compact", "compact then reset"} {
		t.Run(op, func(t *testing.T) {
			c := &script{}
			d := newDisk()
			driver, s := setupDriver(t, d, c)
			old := wal.Position{Index: 1, Term: 1}
			save(t, s, old)
			p := wal.Position{Index: 3, Term: 1}
			var events []raft.Event
			if op != "install" {
				save(t, s, p)
				events = append(events, raft.SnapshotTaken{Index: 3, Term: 1})
				var fx raft.Effects
				if op == "compact then reset" {
					fx.CompactTo = 2
				}
				c.steps = append(c.steps, fx)
			}
			if op != "no compact" {
				p = wal.Position{Index: 5, Term: 2}
				id := stage(t, s, p, save(t, snapshots(t, newDisk()), p))
				events = append(events, raft.Recv{Msg: raft.SnapshotRequest{Staged: uint64(id)}})
				c.steps = append(c.steps, raft.Effects{Install: &raft.Install{Index: p.Index, Term: p.Term, Staged: uint64(id)}, Commit: p.Index})
			}
			_, err := driver.Process(events)
			must(t, err)
			names, err := d.List("snap")
			must(t, err)
			if len(names) != 1 {
				t.Fatal(names)
			}
			got, ok := snapshots(t, d.restart(false)).Latest()
			if !ok || got.Position != p {
				t.Fatal(got)
			}
		})
	}
}

// The older snapshot goes only after the log that it does not need any more. Either
// order is safe, since the newest snapshot is durable before both. But the driver
// promises this one, and then an older snapshot never exists without its log.
func TestCompactBeforePrune(t *testing.T) {
	d := newDisk()
	l := openLog(t, d, logOptions())
	for i := uint64(1); i <= 3; i++ {
		must(t, l.Append([]raft.Entry{entry(i)}))
	}
	c := &script{status: raft.Status{LastIndex: 3, LastTerm: 1}, steps: []raft.Effects{{CompactTo: 2}}}
	driver, s := setupDriver(t, d, c)
	save(t, s, wal.Position{Index: 1, Term: 1})
	save(t, s, wal.Position{Index: 2, Term: 1})
	d.calls = nil
	_, err := driver.Process([]raft.Event{raft.SnapshotTaken{Index: 2, Term: 1}})
	must(t, err)
	var removed []string
	for _, op := range d.calls {
		if name, ok := strings.CutPrefix(op, "remove "); ok {
			removed = append(removed, strings.SplitN(name, "/", 2)[0])
		}
	}
	if !slices.Equal(removed, []string{"wal", "wal", "snap"}) {
		t.Fatalf("removals in %v; calls %v", removed, d.calls)
	}
}

func TestDriverSyncFailure(t *testing.T) {
	for _, target := range []string{"sync meta.tmp", "dir .", "header", "dir wal", "frame"} {
		t.Run(target, func(t *testing.T) {
			var stop int
			for i := 0; i < 2; i++ {
				d := newDisk()
				// The second entry needs a new segment.
				must(t, openLog(t, d, logOptions()).Append([]raft.Entry{entry(1)}))
				c := &script{status: raft.Status{LastIndex: 1, LastTerm: 1}, steps: []raft.Effects{{Meta: &raft.Meta{Term: 1}, Append: []raft.Entry{entry(2)}, Commit: 2, Send: []raft.Send{{Call: 1}}, Reads: []raft.ReadResult{{ID: 1}}, Proposals: []raft.ProposalResult{{ID: 1}}, RoleChange: &raft.RoleChange{Term: 1}}}}
				driver, _ := setupDriver(t, d, c)
				d.calls = nil
				d.stop, d.fault = stop, vfs.FaultError
				out, err := driver.Process([]raft.Event{raft.Tick{}})
				if i == 0 {
					must(t, err)
					for j, op := range d.calls {
						if op == target || strings.HasPrefix(op, "sync wal/") && (target == "frame" || target == "header" && stop == 0) {
							stop = j + 1
						}
					}
					if stop == 0 {
						t.Fatal(d.calls)
					}
					continue
				}
				if err == nil || !strings.Contains(err.Error(), "injected I/O error") || !reflect.DeepEqual(out, Output{}) || len(c.seen) != 1 {
					t.Fatal(out, err, c.seen)
				}
				for _, op := range d.calls[stop:] {
					if !strings.HasPrefix(op, "close ") {
						t.Fatal("retried", d.calls)
					}
				}
				n := len(d.calls)
				if _, err = driver.Process([]raft.Event{raft.Tick{}}); !errors.Is(err, ErrStopped) || len(c.seen) != 1 || len(d.calls) != n {
					t.Fatal("reused failed driver", err)
				}
				if slices.Index(d.calls, "dir .") > slices.Index(d.calls, "dir wal") && target == "frame" {
					t.Fatal("metadata order", d.calls)
				}
			}
		})
	}
}

func TestDriverInstallCrashes(t *testing.T) {
	p := wal.Position{Index: 6, Term: 2}
	raw := save(t, snapshots(t, newDisk()), p)
	crashEach(t, func(d *disk) func() error {
		c := &script{}
		driver, s := setupDriver(t, d, c)
		for i := uint64(1); i <= 4; i++ {
			c.steps = []raft.Effects{{Meta: &raft.Meta{Term: 1}, Append: []raft.Entry{entry(i)}}}
			_, err := driver.Process([]raft.Event{raft.Tick{}})
			must(t, err)
		}
		id := stage(t, s, p, raw)
		c.steps = []raft.Effects{{Meta: &raft.Meta{Term: 2}, Install: &raft.Install{Index: p.Index, Term: p.Term, Staged: uint64(id)}, Commit: 6, Send: []raft.Send{{Call: 7}}}}
		return func() error {
			out, err := driver.Process([]raft.Event{raft.Recv{Call: 7, Msg: raft.SnapshotRequest{Staged: uint64(id)}}})
			if err != nil && !reflect.DeepEqual(out, Output{}) {
				t.Fatal("released on failure")
			}
			if err == nil && (len(out.Send) != 1 || len(out.Apply) != 1 || *out.Apply[0].Restore != p) {
				t.Fatal(out)
			}
			return err
		}
	}, func(d *disk, done bool) {
		meta, err := wal.OpenMeta(d, ".", 0)
		must(t, err)
		info, found := snapshots(t, d).Latest()
		o := logOptions()
		o.Snapshot = info.Position
		l := openLog(t, d, o)
		if found {
			if info.Position != p || meta.Load().Term != 2 || l.Bounds() != (wal.Bounds{Prev: p, Last: p}) {
				t.Fatal(info, meta.Load(), l.Bounds())
			}
		} else if done || l.Bounds().Last.Index != 4 {
			t.Fatal("log reset before install", l.Bounds())
		}
	})
}

func TestApplyAcrossInstall(t *testing.T) {
	for _, keep := range []bool{false, true} {
		c := &script{}
		d := newDisk()
		driver, s := setupDriver(t, d, c)
		p := wal.Position{Index: 2, Term: 1}
		if !keep {
			p.Term = 2
		}
		raw := save(t, snapshots(t, newDisk()), p)
		ignored, id := stage(t, s, p, raw), stage(t, s, p, raw)
		tail := raft.Entry{Index: 3, Term: 2, Type: raft.EntryNoOp}
		install := raft.Effects{Install: &raft.Install{Index: p.Index, Term: p.Term, Staged: uint64(id), KeepSuffix: keep}, Commit: 3}
		if !keep {
			install.Append = []raft.Entry{tail}
		}
		c.steps = []raft.Effects{
			{Append: []raft.Entry{entry(1), entry(2), entry(3)}, Commit: 1},
			{}, install,
		}
		out, err := driver.Process([]raft.Event{raft.Tick{}, raft.Recv{Msg: raft.SnapshotRequest{Staged: uint64(ignored)}}, raft.Recv{Msg: raft.SnapshotRequest{Staged: uint64(id)}}})
		must(t, err)
		if _, err = s.Install(ignored); !errors.Is(err, snapshot.ErrNotFound) {
			t.Fatal("staged file left", err)
		}
		if len(out.Apply) != 3 || out.Apply[0].Entries[0].Index != 1 || *out.Apply[1].Restore != p || out.Apply[2].Entries[0].Index != 3 || out.Apply[2].Entries[0].Term != p.Term {
			t.Fatal(out.Apply)
		}
		if len(c.seen) != 4 || c.seen[3] != (raft.Persisted{Index: 3, Term: p.Term}) {
			t.Fatal(c.seen)
		}
	}
}

func TestPersistedSurvivingPrefix(t *testing.T) {
	c := &script{steps: []raft.Effects{
		{Append: []raft.Entry{entry(1), entry(2)}},
		{Meta: &raft.Meta{Term: 2}, TruncateFrom: 2, Append: []raft.Entry{{Index: 2, Term: 2, Type: raft.EntryNoOp}}},
		{Commit: 1},
		{Commit: 2},
	}}
	d := newDisk()
	driver, _ := setupDriver(t, d, c)
	out, err := driver.Process([]raft.Event{raft.Tick{}, raft.Tick{}})
	must(t, err)
	if len(c.seen) != 4 || c.seen[2] != (raft.Persisted{Index: 1, Term: 1}) || c.seen[3] != (raft.Persisted{Index: 2, Term: 2}) {
		t.Fatal(c.seen)
	}
	if len(out.Apply) != 2 || out.Apply[1].Entries[0].Term != 2 {
		t.Fatal(out)
	}
}

func TestDriverRecoveredState(t *testing.T) {
	d := newDisk()
	m, err := wal.CreateMeta(d, ".", 0)
	must(t, err)
	must(t, m.Save(raft.Meta{Term: 1}))
	s := snapshots(t, d)
	p := wal.Position{Index: 1, Term: 1}
	save(t, s, p)
	o := logOptions()
	o.Snapshot = p
	l := openLog(t, d, o)
	must(t, l.Append([]raft.Entry{entry(2)}))
	c := &script{status: raft.Status{Meta: m.Load(), SnapshotIndex: 1, SnapshotTerm: 1, CommitIndex: 1, LastIndex: 2, LastTerm: 1}, steps: []raft.Effects{{Commit: 2}}}
	cfg := DriverConfig{Core: c, Meta: m, Log: l, Snapshots: s, Applied: p}
	n := len(d.calls)
	driver, err := NewDriver(cfg)
	must(t, err)
	if !reflect.DeepEqual(driver.Status(), c.status) || len(d.calls) != n {
		t.Fatal("constructor did IO or status mismatch")
	}
	out, err := driver.Process([]raft.Event{raft.Tick{}})
	must(t, err)
	if len(out.Apply) != 1 || len(out.Apply[0].Entries) != 1 || out.Apply[0].Entries[0].Index != 2 {
		t.Fatal(out)
	}
	cfg.Applied = wal.Position{}
	if _, err = NewDriver(cfg); err == nil {
		t.Fatal("inconsistent snapshot accepted")
	}
}

func TestNoCompactionWithoutVerifiedSnapshot(t *testing.T) {
	d := newDisk()
	c := &script{}
	driver, _ := setupDriver(t, d, c)
	for i := uint64(1); i <= 2; i++ {
		c.steps = []raft.Effects{{Append: []raft.Entry{entry(i)}, Commit: i}}
		_, err := driver.Process([]raft.Event{raft.Tick{}})
		must(t, err)
	}
	before := driver.LogBytes()
	c.steps = []raft.Effects{{CompactTo: 1, Send: []raft.Send{{Call: 1}}}}
	out, err := driver.Process([]raft.Event{raft.SnapshotTaken{Index: 1, Term: 1}})
	if err == nil || driver.LogBytes() != before || len(out.Send) != 0 {
		t.Fatal("compacted without verified snapshot", err, out)
	}
}
