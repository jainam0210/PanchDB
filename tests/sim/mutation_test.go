package sim

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"path"
	"strings"
	"testing"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
)

// Watch a real RequestVote at the two durability boundaries. A power
// loss at either must interrupt the request before a vote is released.
// A missing sync misses its cut, even if unsynced bytes happen to survive.
func TestVoteSyncCuts(t *testing.T) {
	for _, cut := range []string{"file", "directory"} {
		t.Run(cut, func(t *testing.T) {
			c := real(t, 113, 3)
			voter := c.node(2)
			renamed, hit, reply := false, false, false
			voter.fault = func(op vfs.Op) vfs.Fault {
				if op.Kind == vfs.OpRename && op.NewName == "data/meta" {
					renamed = true
				}
				if cut == "file" && op.Kind == vfs.OpSync && op.Name == "data/meta.tmp" ||
					cut == "directory" && renamed && op.Kind == vfs.OpSyncDir && path.Clean(op.Name) == "data" {
					hit = true
					return vfs.FaultCrashBefore
				}
				return vfs.FaultNone
			}
			c.route = func(_, _ id, msg raft.Message) []int {
				if !msg.IsRequest() {
					reply = true
					return nil
				}
				return []int{1}
			}
			require(t, c.send(c.node(1), raft.Send{To: 2, Msg: raft.VoteRequest{Seq: 1, Term: 1}}))
			require(t, c.until(2, nil))
			if !hit || reply || voter.live != nil {
				t.Fatalf("vote %s sync cut hit=%t reply=%t stopped=%t", cut, hit, reply, voter.live == nil)
			}
		})
	}
}

// The injector runs before each call. In these fault-free cases
// Driver.Process advances only after the sync has returned successfully.
type segmentSync struct {
	segment             string
	lastWrite, lastSync uint64
}

func (s *segmentSync) record(op vfs.Op) vfs.Fault {
	if op.Kind == vfs.OpWrite && strings.HasSuffix(op.Name, ".seg") {
		s.segment = op.Name
		s.lastWrite = op.N
	}
	if op.Kind == vfs.OpSync && op.Name == s.segment {
		s.lastSync = op.N
	}
	return vfs.FaultNone
}
func (s *segmentSync) ready() bool { return s.lastWrite != 0 && s.lastSync > s.lastWrite }

func TestAppendSyncBeforeReply(t *testing.T) {
	c := real(t, 114, 3)
	var sync segmentSync
	c.node(2).fault = sync.record
	// A header sync before the frame cannot discharge this obligation.
	reply := probe(t, c, 1, 2, raft.AppendRequest{Seq: 1, Term: 1, Entries: entries(1)}).(raft.AppendResponse)
	if !reply.Success || !sync.ready() {
		t.Fatalf("append success=%t last WAL write=%d sync=%d", reply.Success, sync.lastWrite, sync.lastSync)
	}
}

// The same for an append that starts a new segment. The reply needs the synced
// header, the synced name of the file and the synced frame. Missing any of them,
// the cut is missed or a reply gets out.
func TestAppendSyncCuts(t *testing.T) {
	for _, cut := range []string{"header", "directory", "frame"} {
		t.Run(cut, func(t *testing.T) {
			c := real(t, 118, 3)
			m := c.node(2)
			probe(t, c, 1, 2, raft.AppendRequest{Seq: 1, Term: 1, Entries: entries(1)})
			// Larger than a segment, so it does not fit behind the first entry.
			big := raft.Entry{Index: 2, Term: 1, Type: raft.EntryCommand, Data: make([]byte, c.settings.segment)}
			created, syncs, hit, reply := false, 0, false, false
			m.fault = func(op vfs.Op) vfs.Fault {
				segment := strings.HasSuffix(op.Name, ".seg")
				switch {
				case op.Kind == vfs.OpCreate && segment:
					created = true
				case op.Kind == vfs.OpSync && segment:
					syncs++
					hit = cut == "header" && syncs == 1 || cut == "frame" && syncs == 2
				case op.Kind == vfs.OpSyncDir && created && path.Clean(op.Name) == "data/wal":
					hit = cut == "directory"
				}
				if hit {
					return vfs.FaultCrashBefore
				}
				return vfs.FaultNone
			}
			c.route = func(_, _ id, msg raft.Message) []int {
				if !msg.IsRequest() {
					reply = true
					return nil
				}
				return []int{1}
			}
			require(t, c.send(c.node(1), raft.Send{To: 2, Msg: raft.AppendRequest{Seq: 2, Term: 1, PrevLogIndex: 1, PrevLogTerm: 1, Entries: []raft.Entry{big}}}))
			require(t, c.until(c.now+2, nil))
			if !hit || reply || m.live != nil {
				t.Fatalf("append %s sync cut hit=%t reply=%t stopped=%t", cut, hit, reply, m.live == nil)
			}
		})
	}
}

// In one member, a commit cannot possibly be due to other replicas.
// Observe each driver-issued Step, since the final Process output hides
// whether the core committed before or after the Persisted notification.
type observedCore struct {
	node.Core
	segmentSync
	persisted, early uint64
}

func (o *observedCore) Step(ev raft.Event) raft.Effects {
	effects := o.Core.Step(ev)
	o.check(ev, max(effects.Commit, o.Core.Status().CommitIndex))
	return effects
}
func (o *observedCore) check(ev raft.Event, commit uint64) {
	if p, ok := ev.(raft.Persisted); ok {
		if !o.ready() {
			o.early = p.Index
		}
		o.persisted = p.Index
		o.segmentSync = segmentSync{}
	}
	if commit > o.persisted {
		o.early = commit
	}
}

func TestLeaderWaitsForPersisted(t *testing.T) {
	const seed = 115
	t.Logf("seed=%d", seed)
	fs := vfs.NewMemory()
	st, err := node.OpenStorage(fs, node.StorageOptions{Dir: "data", ClusterID: "sim", NodeID: 1, Init: node.InitNew, SegmentBytes: 1024, MaxSnapshotBytes: 64 << 20})
	require(t, err)
	defer st.Close()
	cfg := raft.Config{ID: 1, ElectionTicksMin: 10, ElectionTicksMax: 20, HeartbeatTicks: 2, MaxBatchBytes: 1 << 20, MaxBatchEntries: 16, MaxPendingReads: 64, Rand: rand.New(rand.NewPCG(seed, 1))}
	core := &observedCore{Core: raft.New(cfg, st.Restored)}
	fs.SetInjector(core.record)
	driver, err := node.NewDriver(node.DriverConfig{Core: core, Meta: st.Meta, Log: st.Log, Snapshots: st.Snapshots})
	require(t, err)
	for i := 0; i < 50 && driver.Status().Role != raft.Leader; i++ {
		_, err = driver.Process([]raft.Event{raft.Tick{}})
		require(t, err)
	}
	if driver.Status().CommitIndex == 0 {
		t.Fatal("missing committed election no-op")
	}
	codec, err := kv.NewCodec()
	require(t, err)
	data, err := codec.Encode(kv.Command{Type: kv.CmdRegisterSession})
	require(t, err)
	before := driver.Status().CommitIndex
	_, err = driver.Process([]raft.Event{raft.Propose{ID: 1, Data: data}})
	require(t, err)
	if core.early != 0 {
		t.Fatalf("index %d counted before sync and Persisted", core.early)
	}
	if driver.Status().CommitIndex <= before || core.persisted != driver.Status().CommitIndex {
		t.Fatal("no persisted client commit")
	}
}

// Capture results at the existing simulator boundary without replacing the
// driver's batching, encoding, or apply path.
type capturedBatch struct {
	backend
	proposals []raft.ProposalResult
	applied   []node.Applied
}

func (b *capturedBatch) process(events ...raft.Event) (node.Output, []node.Applied, error) {
	out, applied, err := b.backend.process(events...)
	b.proposals = out.Proposals
	b.applied = applied
	return out, applied, err
}

// A one-member leader must complete the whole batch synchronously.
func commandBatch(t *testing.T, c *cluster, commands ...kv.Command) []kv.Result {
	t.Helper()
	m := c.node(1)
	b := &capturedBatch{backend: m.live}
	var events []raft.Event
	for _, cmd := range commands {
		data, err := b.encode(cmd)
		require(t, err)
		c.clients.next++
		events = append(events, raft.Propose{ID: c.clients.next, Data: data})
	}
	act(t, c, fmt.Sprintf("propose batch of %d", len(events)), func() error {
		m.live = b
		defer func() {
			if m.live == b {
				m.live = b.backend
			}
		}()
		return c.step(m, events...)
	})
	if len(b.proposals) != len(events) || len(b.applied) != len(events) {
		t.Fatal("incomplete batch")
	}
	results := make([]kv.Result, len(events))
	for i, a := range b.applied {
		p := b.proposals[i]
		if !p.Accepted || p.ID != events[i].(raft.Propose).ID || a.Position.Index != p.Index || a.Position.Term != p.Term || a.Result.Status != kv.ResultOK {
			t.Fatalf("proposal %d rejected, mismatched or failed (status %d)", i, a.Result.Status)
		}
		results[i] = a.Result
	}
	return results
}

func twoSessions(t *testing.T, c *cluster) (uint64, uint64) {
	t.Helper()
	require(t, c.until(1000, c.converged))
	reg := kv.Command{Type: kv.CmdRegisterSession}
	r := commandBatch(t, c, reg, reg)
	if r[0].SessionID == 0 || r[1].SessionID == 0 || r[0].SessionID == r[1].SessionID {
		t.Fatal("need two distinct registered sessions")
	}
	return r[0].SessionID, r[1].SessionID
}

func TestCASAtApply(t *testing.T) {
	c := real(t, 116, 1)
	a, b := twoSessions(t, c)
	// Both requests see absence if compared before the batch is proposed.
	// At apply, the second comparison must observe the first swap.
	first := kv.Command{Type: kv.CmdCAS, Session: a, Sequence: 1, Key: []byte("k"), ExpectAbsent: true, Value: []byte("a")}
	second := first
	second.Session = b
	second.Value = []byte("b")
	r := commandBatch(t, c, first, second)
	value, found := c.node(1).live.get(first.Key)
	if !r[0].Swapped || r[1].Swapped || r[1].Current != kv.CurrentReturned || !bytes.Equal(r[1].CurrentValue, first.Value) || !found || !bytes.Equal(value, first.Value) {
		t.Fatal("two absent-key CAS requests did not serialize at apply")
	}
}

func TestSnapshotSessionRetry(t *testing.T) {
	c := real(t, 117, 1)
	a, b := twoSessions(t, c)
	original := kv.Command{Type: kv.CmdPut, Session: a, Sequence: 1, Key: []byte("k"), Value: []byte("a")}
	overwrite := original
	overwrite.Session = b
	overwrite.Value = []byte("b")
	r := commandBatch(t, c, original, overwrite)
	if r[0].Existed || !r[1].Existed {
		t.Fatal("expected insert then overwrite")
	}
	m := c.node(1)
	at := m.state.applied
	act(t, c, "save sessions", func() error { return c.snapshot(m) })
	act(t, c, "power loss", func() error { c.stop(m); return c.start(m, false) })
	if m.state.SnapshotIndex != at || m.state.applied != at {
		t.Fatal("did not restore the saved snapshot")
	}
	require(t, c.until(c.now+1000, c.converged))
	retry := commandBatch(t, c, original)[0]
	value, found := m.live.get(original.Key)
	if retry.Existed || !found || !bytes.Equal(value, overwrite.Value) {
		t.Fatal("retry lost original result or repeated the write")
	}
}

// Check the fault-free reference trace as well as every interrupted run.
// An unsynced snapshot could otherwise survive all chosen restart draws.
func checkCompaction(ops []vfs.Op) error {
	var synced, final string
	readBack, durable := false, false
	for _, op := range ops {
		switch op.Kind {
		case vfs.OpSync:
			if path.Dir(op.Name) == "data/snap" {
				synced, final, readBack, durable = op.Name, "", false, false
			}
		case vfs.OpRead:
			if op.Name == synced {
				readBack = true
			}
		case vfs.OpRename:
			if strings.HasSuffix(op.NewName, ".snap") {
				if synced == "" || synced != op.Name {
					return errors.New("snapshot renamed before file sync")
				}
				if !readBack {
					return errors.New("snapshot renamed before it was read back")
				}
				final = op.NewName
			}
		case vfs.OpSyncDir:
			if final != "" && path.Clean(op.Name) == path.Dir(final) {
				durable = true
			}
		case vfs.OpRemove:
			if strings.HasSuffix(op.Name, ".seg") {
				if !durable {
					return errors.New("compaction before the snapshot is durable")
				}
				return nil
			}
		}
	}
	return errors.New("no segment removed during reference sweep")
}

func TestCompactionWitness(t *testing.T) {
	ops := []vfs.Op{
		{Kind: vfs.OpSync, Name: "data/snap/file.tmp"},
		{Kind: vfs.OpRead, Name: "data/snap/file.tmp"},
		{Kind: vfs.OpRename, Name: "data/snap/file.tmp", NewName: "data/snap/file.snap"},
		{Kind: vfs.OpSyncDir, Name: "data/snap"},
		{Kind: vfs.OpRemove, Name: "data/wal/file.seg"},
	}
	require(t, checkCompaction(ops))
	for i := range ops {
		bad := append([]vfs.Op{}, ops...)
		bad[i].Kind = vfs.OpClose
		if checkCompaction(bad) == nil {
			t.Fatalf("missing operation %d went unnoticed", i)
		}
	}
}

// Even a Persisted event is too early if the driver hasn't finished a
// frame sync. Exercise both errors without the real core.
func TestCommitWitness(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		synced, notify, early bool
	}{
		{"before persisted", true, false, true},
		{"premature notification", false, true, true},
		{"after sync and notification", true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := &observedCore{}
			o.record(vfs.Op{Kind: vfs.OpWrite, N: 1, Name: "data/wal/1.seg"})
			if tc.synced {
				o.record(vfs.Op{Kind: vfs.OpSync, N: 2, Name: "data/wal/1.seg"})
			}
			var ev raft.Event = raft.Tick{}
			if tc.notify {
				ev = raft.Persisted{Index: 1, Term: 1}
			}
			o.check(ev, 1)
			if (o.early != 0) != tc.early {
				t.Fatalf("early index=%d", o.early)
			}
		})
	}
}
