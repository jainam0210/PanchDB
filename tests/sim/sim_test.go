package sim

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
	"github.com/jainam0210/PanchDB/tests/linear"
)

// A script supplies individual responses. There is no substitute consensus
// algorithm, driver or recovery path in the real test.
type script struct {
	backend
	v      view
	handle func(...raft.Event) (node.Output, []node.Applied, error)
}

func (s *script) view() (view, error) { return s.v, nil }
func (s *script) process(events ...raft.Event) (node.Output, []node.Applied, error) {
	return s.handle(events...)
}
func (s *script) encode(cmd kv.Command) ([]byte, error) {
	return []byte{byte(cmd.Type), byte(cmd.Sequence)}, nil
}
func (s *script) get([]byte) ([]byte, bool) { return nil, false }
func scripted(setup func(*script, vfs.CrashFS)) factory {
	return func(fs vfs.CrashFS, cfg raft.Config, _ node.StorageOptions) (backend, error) {
		s := &script{v: view{Status: raft.Status{ID: cfg.ID, Role: raft.Follower}}}
		s.handle = func(...raft.Event) (node.Output, []node.Applied, error) { return node.Output{}, nil, nil }
		setup(s, fs)
		return s, nil
	}
}
func track(t *testing.T, c *cluster) {
	t.Helper()
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("seed=%d trace hash=%s\n%s", c.seed, c.hash(), c.trace.String())
		}
	})
}
func require(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestReplay(t *testing.T) {
	run := func(seed uint64) string {
		var got []uint64
		failed := 0
		c := newCluster(seed, 3, scripted(func(s *script, _ vfs.CrashFS) {
			sent := false
			s.handle = func(events ...raft.Event) (out node.Output, _ []node.Applied, _ error) {
				switch ev := events[0].(type) {
				case raft.Tick:
					if s.v.ID == 1 && !sent {
						sent = true
						for seq := range uint64(4) {
							out.Send = append(out.Send, raft.Send{To: 2, Msg: raft.VoteRequest{Seq: seq + 1}})
						}
					}
				case raft.Recv:
					if ev.Msg.IsRequest() {
						out.Send = []raft.Send{{To: ev.From, Call: ev.Call, Msg: raft.VoteResponse{Seq: ev.Msg.Sequence()}}}
					} else {
						got = append(got, ev.Msg.Sequence())
					}
				case raft.SendFailed:
					failed++
				}
				return
			}
		}))
		track(t, c)
		c.route = func(_, _ id, msg raft.Message) []int {
			if msg.IsRequest() {
				switch msg.Sequence() {
				case 1:
					return []int{20}
				case 2:
					return []int{1, 2}
				case 3:
					return nil
				case 4:
					return []int{100}
				}
			}
			return []int{1 + c.rng.IntN(3)}
		}
		c.node(3).tick = 13
		c.after(31, "power loss", func() error { c.stop(c.node(3)); return nil })
		c.after(40, "restart", func() error { return c.start(c.node(3), false) })
		require(t, c.until(130, nil))
		if fmt.Sprint(got) != "[2 2 1 4]" || failed != 2 || c.node(3).run != 2 {
			t.Fatalf("seed %d got %v failures %d", seed, got, failed)
		}
		return c.hash()
	}
	a, b := run(19), run(19)
	if a != b || a == run(20) {
		t.Fatal("trace replay mismatch, seeds 19,20")
	}
	t.Logf("seed=19 hash=%s", a)
}
func TestCrashCuts(t *testing.T) {
	// Enumerate one trajectory by call ordinal, including open, write and sync.
	for cut := range uint64(5) {
		c := newCluster(71, 1, scripted(func(s *script, fs vfs.CrashFS) {
			s.handle = func(...raft.Event) (node.Output, []node.Applied, error) {
				f, err := fs.Create("f")
				if err == nil {
					_, err = f.Write([]byte("value"))
				}
				if err == nil {
					err = f.Sync()
				}
				if err == nil {
					err = fs.SyncDir(".")
				}
				if err == nil {
					err = f.Close()
				}
				return node.Output{}, nil, err
			}
		}))
		track(t, c)
		c.node(1).fault = func(op vfs.Op) vfs.Fault {
			if op.N == cut+1 {
				return vfs.FaultCrashDuring
			}
			return vfs.FaultNone
		}
		require(t, c.until(10, nil))
		if c.node(1).live != nil {
			t.Fatalf("missed cut %d", cut)
		}
	}
}
func TestSyncFailureStops(t *testing.T) {
	c := newCluster(72, 1, scripted(func(s *script, fs vfs.CrashFS) {
		s.handle = func(...raft.Event) (node.Output, []node.Applied, error) { return node.Output{}, nil, fs.SyncDir(".") }
	}))
	track(t, c)
	c.node(1).fault = syncError
	require(t, c.until(30, nil))
	if c.node(1).live != nil {
		t.Fatal("still live after fsync error")
	}
}
func syncError(op vfs.Op) vfs.Fault {
	if op.Kind == vfs.OpSync || op.Kind == vfs.OpSyncDir {
		return vfs.FaultError
	}
	return vfs.FaultNone
}
func TestPartitions(t *testing.T) {
	c := newCluster(11, 3, boot)
	c.isolate(1, true)
	if c.delays(1, 2, nil) != nil || len(c.delays(2, 1, nil)) != 1 {
		t.Fatal("seed 11 one-way")
	}
	c.isolate(1, false)
	if c.delays(2, 1, nil) != nil || c.delays(1, 2, nil) != nil {
		t.Fatal("seed 11 symmetric")
	}
}
func real(t *testing.T, seed uint64, n int) *cluster {
	t.Helper()
	c := newCluster(seed, n, boot)
	track(t, c)
	err := c.until(0, nil)
	if errors.Is(err, node.ErrNotImplemented) {
		t.Skipf("seed=%d needs merged Raft, OpenStorage, Driver, Applier and KV (Step 1 stubs)", seed)
	}
	require(t, err)
	return c
}
func scheduleWorkload(c *cluster) {
	seed := c.seed
	victim := c.nodes[c.rng.IntN(len(c.nodes))]
	// Exclude the default period even when the draw lands on it.
	victim.tick = 7 + c.rng.IntN(7)
	if victim.tick >= 10 {
		victim.tick++
	}
	c.after(300, "loss delay duplicates", func() error { c.noisy = true; return nil })
	c.after(500, "partition", func() error {
		// Aim one short-group fault at the current leader to exercise failover.
		if seed == 1 && c.leader() != nil {
			victim = c.leader()
		}
		c.isolate(victim.id, seed%2 == 0)
		return nil
	})
	c.after(700, "crash", func() error { c.stop(victim); return nil })
	c.after(800, "restart", func() error { return c.start(victim, seed%2 == 0) })
	c.after(900, "disk fault", func() error {
		m := c.leader()
		if m == nil {
			m = victim
		}
		m.fault = func(op vfs.Op) vfs.Fault {
			if seed%2 == 0 {
				return syncError(op)
			}
			return vfs.FaultCrashDuring
		}
		return nil
	})
	for at := 200; at <= 1100; at += 25 {
		c.after(at, "workload", func() error {
			if l := c.leader(); l != nil {
				return c.clients.submit(c, l, 2, true)
			}
			return nil
		})
	}
	c.after(600, "snapshot", func() error {
		if l := c.leader(); l != nil {
			return c.snapshot(l)
		}
		return nil
	})
}
func TestSeeds(t *testing.T) {
	seeds := []uint64{1, 2, 3, 4, 5, 6}
	if arg := os.Getenv("SEED"); arg != "" {
		seed, err := strconv.ParseUint(arg, 10, 64)
		require(t, err)
		seeds = []uint64{seed}
	}
	var group seedActivity
	var traces []string
	for _, seed := range seeds {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			run := func(record bool) string {
				c := real(t, seed, []int{1, 3, 5}[seed%3])
				scheduleWorkload(c)
				require(t, c.until(1200, nil))
				beforeHeal := len(c.clients.acks)
				require(t, c.heal(3000))
				if record {
					group.add(c, beforeHeal)
					traces = append(traces, c.trace.String())
				}
				// Run the external checker only after virtual time has stopped.
				if verdict := c.clients.history.Check(5 * time.Second); verdict != linear.Linearizable {
					t.Fatalf("seed=%d client history %s", seed, verdict)
				}
				return c.hash()
			}
			a, b := run(true), run(false)
			if a != b {
				t.Fatalf("seed=%d trace mismatch %s %s", seed, a, b)
			}
			t.Logf("seed=%d hash=%s", seed, a)
		})
	}
	// Single-seed replay and targeted subtests need not elect two
	// different leaders (in particular, a one-member cluster cannot).
	if len(seeds) > 1 && len(traces) == len(seeds) {
		if err := group.check(); err != nil {
			t.Fatalf("seeds %v: %v\n%s", seeds, err, strings.Join(traces, "\n"))
		}
	}
}

func TestTraceFailure(t *testing.T) {
	c := newCluster(51, 1, scripted(func(s *script, _ vfs.CrashFS) { s.v.CommitIndex = 1 }))
	if err := c.until(0, nil); err == nil || !strings.Contains(err.Error(), "index bounds") || !strings.Contains(c.trace.String(), "boot 1") {
		t.Fatal("seed 51 missing immediate check or trace")
	}
}

func TestInterruptedInitialization(t *testing.T) {
	attempts := 0
	c := newCluster(20, 1, func(fs vfs.CrashFS, cfg raft.Config, opts node.StorageOptions) (backend, error) {
		attempts++
		if attempts == 1 {
			return nil, fs.MkdirAll(opts.Dir)
		}
		if opts.Init != node.InitIfEmpty {
			return nil, errors.New("interrupted initialization cannot resume")
		}
		return scripted(func(*script, vfs.CrashFS) {})(fs, cfg, opts)
	})
	track(t, c)
	m := c.node(1)
	m.fault = func(vfs.Op) vfs.Fault { return vfs.FaultCrashBefore }
	require(t, c.until(0, nil))
	m.fault = nil
	require(t, c.start(m, false))
}

// Script immediate acceptance and application. The scripted Get still
// reports absence so that the client history can observe a stale reply.
func (s *script) acceptWrites() {
	s.handle = func(events ...raft.Event) (out node.Output, done []node.Applied, _ error) {
		for _, e := range events {
			switch p := e.(type) {
			case raft.Propose:
				s.v.LastIndex++
				s.v.CommitIndex++
				s.v.applied++
				i := s.v.LastIndex
				entry := raft.Entry{Index: i, Term: 1, Type: raft.EntryCommand, Data: p.Data}
				s.v.log = append(s.v.log, entry)
				out.Apply = append(out.Apply, node.ApplyItem{Entries: []raft.Entry{entry}})
				out.Proposals = append(out.Proposals, raft.ProposalResult{ID: p.ID, Term: 1, Index: i, Accepted: true})
				done = append(done, node.Applied{Position: wal.Position{Index: i, Term: 1}, Result: kv.Result{Status: kv.ResultOK, SessionID: i, Existed: i > 3}})
			case raft.Read:
				out.Reads = append(out.Reads, raft.ReadResult{ID: p.ID, OK: true, Index: s.v.applied})
			}
		}
		return
	}
}

func TestWorkloadRecordsStaleRead(t *testing.T) {
	c := newCluster(21, 1, scripted(func(s *script, _ vfs.CrashFS) {
		s.v = observation(1, raft.Leader, 1, 1, 1, 1)
		s.v.Leader = 1
		s.acceptWrites()
	}))
	track(t, c)
	require(t, c.until(0, nil))
	for i := range 3 {
		act(t, c, "scripted client", func() error { return c.clients.submit(c, c.node(1), 1, i == 2) })
	}
	if verdict := c.clients.history.Check(0); verdict != linear.Illegal {
		t.Fatalf("failed to detect stale GET: %s", verdict)
	}
}

// Observe the seed schedule through delivered ticks and a dirty file. A
// process restart keeps the complete file. Power loss can lose its name.
func TestSeedSchedule(t *testing.T) {
	var sawLoss, sawKept bool
	for seed := range uint64(32) {
		var ticks [3]int
		boots := 0
		c := newCluster(seed, 3, scripted(func(s *script, fs vfs.CrashFS) {
			boots++
			if boots <= 3 {
				f, err := fs.Create("dirty")
				require(t, err)
				_, err = f.Write([]byte("dirty"))
				require(t, err)
				require(t, f.Close())
			} else {
				names, err := fs.List(".")
				require(t, err)
				if seed%2 == 0 {
					if len(names) != 1 {
						t.Fatalf("seed %d process restart lost cache", seed)
					}
					f, err := fs.Open("dirty")
					require(t, err)
					size, err := f.Size()
					require(t, err)
					if size != 5 {
						t.Fatalf("seed %d lost dirty bytes", seed)
					}
					require(t, f.Close())
					sawKept = true
				} else if len(names) == 0 {
					sawLoss = true
				}
			}
			s.handle = func(events ...raft.Event) (node.Output, []node.Applied, error) {
				if _, ok := events[0].(raft.Tick); ok {
					ticks[s.v.ID-1]++
				}
				return node.Output{}, nil, nil
			}
		}))
		require(t, c.until(0, nil))
		scheduleWorkload(c)
		require(t, c.until(250, nil))
		if ticks[0] == ticks[1] && ticks[1] == ticks[2] {
			t.Errorf("seed %d identical tick counts %v", seed, ticks)
		}
		require(t, c.until(810, nil))
		if boots != 4 {
			t.Fatalf("seed %d boots %d", seed, boots)
		}
	}
	if !sawLoss || !sawKept {
		t.Fatal("seeds 0..31 did not exercise both restart paths")
	}
}

func TestInterruptedBatch(t *testing.T) {
	for _, leak := range []bool{false, true} {
		t.Run(fmt.Sprintf("leak=%t", leak), func(t *testing.T) {
			boots := 0
			c := newCluster(22, 1, scripted(func(s *script, fs vfs.CrashFS) {
				boots++
				if boots > 1 {
					return
				}
				s.v = observation(1, raft.Leader, 1, 1, 1, 1)
				s.v.Leader = 1
				s.handle = func(events ...raft.Event) (node.Output, []node.Applied, error) {
					if len(events) != 4 {
						t.Fatalf("expected batched proposals and reads, got %d events", len(events))
					}
					err := fs.SyncDir(".")
					var out node.Output
					if leak {
						out.Send = []raft.Send{{To: 1, Msg: raft.VoteRequest{Seq: 9}}}
						out.Reads = []raft.ReadResult{{ID: 2, OK: true}}
					}
					return out, nil, err
				}
			}))
			track(t, c)
			require(t, c.until(0, nil))
			m := c.node(1)
			old := m.fs
			m.fault = func(vfs.Op) vfs.Fault { return vfs.FaultCrashDuring }
			c.after(0, "interrupted batch", func() error { return c.clients.submit(c, m, 2, true) })
			err := c.until(0, nil)
			if leak {
				if err == nil || !strings.Contains(err.Error(), "output on error") {
					t.Errorf("failed to detect leaked driver output: %v", err)
				}
			} else {
				require(t, err)
			}
			if m.live != nil || m.state.ID != 0 || m.state.log != nil || !old.Crashed() {
				t.Error("retained process state")
			}
			if len(c.clients.acks) != 0 || c.clients.reads != 0 || strings.Contains(c.trace.String(), "send ") {
				t.Error("released interrupted batch")
			}
			for _, cl := range c.clients.clients {
				if cl.pending != 0 || cl.read != 0 {
					t.Error("retained waiter")
				}
			}
			m.fault = nil
			require(t, c.start(m, false))
			if boots != 2 || m.run != 2 || old == m.fs || m.state.Role != raft.Follower {
				t.Fatal("did not reopen on a fresh filesystem and backend")
			}
		})
	}
}
