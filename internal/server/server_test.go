package server_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/jainam0210/PanchDB/internal/config"
	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/server"
	"github.com/jainam0210/PanchDB/internal/server/apierr"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/tests/testnet"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			buf := make([]byte, 1<<20)
			t.Fatalf("timed out waiting for %s\n%s", what, buf[:runtime.Stack(buf, true)])
		}
	}
}

type member struct {
	cfg  config.Config
	fs   vfs.CrashFS
	srv  *server.Server
	conn *grpc.ClientConn
	pb.KVClient
	pb.ClusterClient
	pb.AdminClient
}

// cluster is a whole cluster in one process: everything but main and the disk.
type cluster struct {
	t       *testing.T
	members map[uint64]*member
	logger  *slog.Logger
}

func newCluster(t *testing.T, size int, edit func(*config.Config)) *cluster {
	t.Helper()
	return newLoggedCluster(t, size, nil, edit)
}

func newLoggedCluster(t *testing.T, size int, logger *slog.Logger, edit func(*config.Config)) *cluster {
	t.Helper()
	c := &cluster{t: t, members: map[uint64]*member{}, logger: logger}
	base := config.Default()
	base.ClusterID, base.DataDir, base.FaultInjection = "test", "data", true
	base.Timing = config.Timing{
		Tick: config.Duration(5 * time.Millisecond), Heartbeat: config.Duration(25 * time.Millisecond),
		ElectionTimeoutMin: config.Duration(150 * time.Millisecond), ElectionTimeoutMax: config.Duration(300 * time.Millisecond),
	}
	for id := uint64(1); id <= uint64(size); id++ {
		base.Members = append(base.Members, config.Member{ID: id, PeerAddress: testnet.Reserve(t), ClientAddress: testnet.Reserve(t)})
	}
	if edit != nil {
		edit(&base)
	}
	for _, m := range base.Members {
		cfg := base
		cfg.NodeID, cfg.PeerListen, cfg.ClientListen = m.ID, m.PeerAddress, m.ClientAddress
		conn, err := grpc.NewClient("passthrough:///"+m.ClientAddress, grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(apierr.MaxMessageBytes), grpc.WaitForReady(true)))
		must(t, err)
		c.members[m.ID] = &member{
			cfg: cfg, fs: vfs.NewMemory(), conn: conn,
			KVClient: pb.NewKVClient(conn), ClusterClient: pb.NewClusterClient(conn), AdminClient: pb.NewAdminClient(conn),
		}
		c.start(m.ID)
	}
	t.Cleanup(func() {
		for id, m := range c.members {
			c.stop(id)
			must(t, m.conn.Close())
		}
	})
	return c
}

func (c *cluster) start(id uint64) {
	c.t.Helper()
	m := c.members[id]
	var err error
	m.srv, err = server.Start(server.Options{
		Config: m.cfg, Init: node.InitIfEmpty, FS: m.fs, Logger: c.logger,
		Peer: testnet.Listen(c.t, m.cfg.PeerListen), Client: testnet.Listen(c.t, m.cfg.ClientListen),
	})
	must(c.t, err)
}

func (c *cluster) stop(id uint64) {
	c.t.Helper()
	if m := c.members[id]; m.srv != nil {
		must(c.t, m.srv.Stop())
		m.srv = nil
	}
}

func background(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// leader waits for a node that leads, other than not, and has committed in its
// term.
func (c *cluster) leader(not uint64) (uint64, *member) {
	c.t.Helper()
	var leader uint64
	eventually(c.t, "a leader", func() bool {
		leader = 0
		var term uint64
		for id, m := range c.members {
			if m.srv == nil || id == not {
				continue
			}
			s, err := m.Status(background(c.t), &pb.StatusRequest{})
			if err == nil && s.GetRole() == pb.Role_ROLE_LEADER && s.GetHeader().GetTerm() > term &&
				s.GetLastLogTerm() == s.GetHeader().GetTerm() && s.GetCommitIndex() == s.GetLastLogIndex() {
				leader, term = id, s.GetHeader().GetTerm()
			}
		}
		return leader != 0
	})
	return leader, c.members[leader]
}

func (c *cluster) follower() (uint64, *member) {
	leader, _ := c.leader(0)
	id := leader%uint64(len(c.members)) + 1
	return id, c.members[id]
}

func (m *member) isolate(t *testing.T) {
	t.Helper()
	for _, p := range m.cfg.Members {
		if p.ID != m.cfg.NodeID {
			_, err := m.SetFault(background(t), &pb.SetFaultRequest{Fault: &pb.PeerFault{PeerId: p.ID, BlockInbound: true, BlockOutbound: true}})
			must(t, err)
		}
	}
}

func (m *member) session(t *testing.T) uint64 {
	t.Helper()
	r, err := m.RegisterSession(background(t), &pb.RegisterSessionRequest{})
	must(t, err)
	return r.GetSessionId()
}

func (m *member) put(t *testing.T, session, seq uint64, key, value string) *pb.PutResponse {
	t.Helper()
	r, err := m.Put(background(t), &pb.PutRequest{Id: id(session, seq), Key: []byte(key), Value: []byte(value)})
	must(t, err)
	return r
}

func id(session, seq uint64) *pb.WriteId { return &pb.WriteId{SessionId: session, Sequence: seq} }

func reason(err error) pb.ErrorReason { return apierr.Detail(err).GetReason() }

func wantReason(t *testing.T, err error, want ...pb.ErrorReason) {
	t.Helper()
	for _, w := range want {
		if reason(err) == w {
			return
		}
	}
	t.Fatalf("got %v, want one of %v", err, want)
}

const (
	notLeader  = pb.ErrorReason_ERROR_REASON_NOT_LEADER
	invalid    = pb.ErrorReason_ERROR_REASON_INVALID
	readFailed = pb.ErrorReason_ERROR_REASON_READ_FAILED
	stale      = pb.Consistency_CONSISTENCY_STALE
)

// Both linearizable read modes must pass the same tests.
func TestLinearizableReads(t *testing.T) {
	for _, mode := range []pb.Consistency{pb.Consistency_CONSISTENCY_LOG, pb.Consistency_CONSISTENCY_LINEARIZABLE, pb.Consistency_CONSISTENCY_UNSPECIFIED} {
		t.Run(mode.String(), func(t *testing.T) {
			t.Parallel()
			c := newCluster(t, 3, nil)
			get := func(m *member, key string) (*pb.GetResponse, error) {
				return m.Get(background(t), &pb.GetRequest{Key: []byte(key), Consistency: mode})
			}
			first, l := c.leader(0)
			s := l.session(t)
			if r, err := get(l, "k"); err != nil || r.GetFound() || r.GetStale() {
				t.Fatalf("a missing key gave %v, %v", r, err)
			}
			for seq := uint64(1); seq <= 20; seq++ {
				w := l.put(t, s, seq, "k", fmt.Sprint(seq))
				r, err := get(l, "k")
				if err != nil || string(r.GetValue()) != fmt.Sprint(seq) || r.GetHeader().GetAppliedIndex() < w.GetHeader().GetAppliedIndex() {
					t.Fatalf("read %v, %v after write %d", r, err, seq)
				}
			}
			_, f := c.follower()
			_, err := get(f, "k")
			wantReason(t, err, notLeader)
			if h := apierr.Detail(err).GetHeader().GetLeaderHint(); h != first {
				t.Errorf("the hint is node %d, but node %d leads", h, first)
			}
			if st, err := f.Status(background(t), &pb.StatusRequest{}); err != nil || st.GetRequestsRedirected() != 1 || st.GetRequestsFailed() != 0 {
				t.Errorf("a redirected read left the status %v, %v", st, err)
			}

			// The old leader still believes that it leads, and must not answer.
			l.isolate(t)
			_, err = get(l, "k")
			wantReason(t, err, notLeader, readFailed)
			_, err = l.Scan(background(t), &pb.ScanRequest{Consistency: mode})
			wantReason(t, err, notLeader, readFailed)
			_, second := c.leader(first)
			if r, err := get(second, "k"); err != nil || string(r.GetValue()) != "20" {
				t.Fatalf("the new leader read %v, %v", r, err)
			}
			second.put(t, s, 21, "k", "new")
			// A stale read is allowed to be old there, and says so.
			r, err := l.Get(background(t), &pb.GetRequest{Key: []byte("k"), Consistency: stale})
			if err != nil || string(r.GetValue()) != "20" || !r.GetStale() {
				t.Fatalf("the stale read on the isolated node gave %v, %v", r, err)
			}
			_, err = l.ClearFaults(background(t), &pb.ClearFaultsRequest{})
			must(t, err)
			eventually(t, "the old leader to catch up", func() bool {
				r, err := l.Get(background(t), &pb.GetRequest{Key: []byte("k"), Consistency: stale})
				return err == nil && string(r.GetValue()) == "new"
			})
		})
	}
}

// Mutation 16 at the real handler. Many clients compare against absence at the
// same moment, and exactly one may win. If the handler compared, several would
// see the key missing before the first of them is applied.
func TestCompetingCompareAndSwap(t *testing.T) {
	c := newCluster(t, 3, nil)
	_, l := c.leader(0)
	const clients, keys = 16, 30
	sessions := make([]uint64, clients)
	for i := range sessions {
		sessions[i] = l.session(t)
	}
	for key := range uint64(keys) {
		var winners atomic.Int64
		var won atomic.Pointer[string]
		ready := make(chan struct{})
		var wg sync.WaitGroup
		for i, s := range sessions {
			wg.Go(func() {
				value := fmt.Sprintf("client %d", i)
				<-ready
				r, err := l.CompareAndSwap(background(t), &pb.CompareAndSwapRequest{
					Id: id(s, key+1), Key: fmt.Append(nil, key), NewValue: []byte(value),
					Expectation: &pb.CompareAndSwapRequest_ExpectAbsent{ExpectAbsent: true},
				})
				switch {
				case err != nil:
					t.Error(err)
				case r.GetSwapped():
					winners.Add(1)
					won.Store(&value)
				case r.GetCurrentState() != pb.CurrentState_CURRENT_STATE_RETURNED:
					t.Errorf("a loser was told %v", r)
				}
			})
		}
		close(ready)
		wg.Wait()
		r, err := l.Get(background(t), &pb.GetRequest{Key: fmt.Append(nil, key)})
		must(t, err)
		if winners.Load() != 1 || string(r.GetValue()) != *won.Load() {
			t.Fatalf("key %d has %d winners and the value %q", key, winners.Load(), r.GetValue())
		}
	}
}

func TestWritesAndSessions(t *testing.T) {
	c := newCluster(t, 3, nil)
	_, l := c.leader(0)
	s := l.session(t)
	ctx := background(t)

	for attempt := range 2 {
		if l.put(t, s, 1, "a", "1").GetExisted() {
			t.Errorf("attempt %d of the first write found the key", attempt+1)
		}
	}
	if !l.put(t, s, 2, "a", "2").GetExisted() {
		t.Error("the second write did not see the first")
	}
	_, err := l.Put(ctx, &pb.PutRequest{Id: id(s, 1), Key: []byte("a"), Value: []byte("1")})
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_STALE_REQUEST)
	_, err = l.Put(ctx, &pb.PutRequest{Id: id(1<<40, 1), Key: []byte("a")})
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_SESSION_EXPIRED)

	cas := func(seq uint64, expected string) *pb.CompareAndSwapResponse {
		r, err := l.CompareAndSwap(ctx, &pb.CompareAndSwapRequest{Id: id(s, seq), Key: []byte("a"), NewValue: bytes.Repeat([]byte("x"), 5000),
			Expectation: &pb.CompareAndSwapRequest_ExpectedValue{ExpectedValue: []byte(expected)}})
		must(t, err)
		return r
	}
	if r := cas(3, "no"); r.GetSwapped() || r.GetCurrentState() != pb.CurrentState_CURRENT_STATE_RETURNED || string(r.GetCurrentValue()) != "2" {
		t.Errorf("mismatch gave %v", r)
	}
	if !cas(4, "2").GetSwapped() {
		t.Error("a matching swap failed")
	}
	if r := cas(5, "2"); r.GetCurrentState() != pb.CurrentState_CURRENT_STATE_OMITTED {
		t.Errorf("a long current value was reported as %v", r.GetCurrentState())
	}

	b, err := l.Batch(ctx, &pb.BatchRequest{Id: id(s, 6), Ops: []*pb.BatchOp{
		{Op: &pb.BatchOp_Delete{Delete: &pb.BatchDelete{Key: []byte("a")}}},
		{Op: &pb.BatchOp_Put{Put: &pb.BatchPut{Key: []byte("b"), Value: []byte("1")}}},
		{Op: &pb.BatchOp_Put{Put: &pb.BatchPut{Key: []byte("b"), Value: []byte("2")}}},
	}})
	if err != nil || fmt.Sprint(b.GetExisted()) != "[true false true]" {
		t.Errorf("batch gave %v, %v", b, err)
	}
	d, err := l.Delete(ctx, &pb.DeleteRequest{Id: id(s, 7), Key: []byte("a")})
	if err != nil || d.GetExisted() {
		t.Errorf("deleting a missing key gave %v, %v", d, err)
	}
	scan, err := l.Scan(ctx, &pb.ScanRequest{})
	if err != nil || len(scan.GetPairs()) != 1 || string(scan.GetPairs()[0].GetValue()) != "2" {
		t.Errorf("scan gave %v, %v", scan, err)
	}

	for name, call := range map[string]func() error{
		"no session":     func() error { _, err := l.Put(ctx, &pb.PutRequest{Key: []byte("k")}); return err },
		"empty key":      func() error { _, err := l.Put(ctx, &pb.PutRequest{Id: id(s, 9)}); return err },
		"empty key read": func() error { _, err := l.Get(ctx, &pb.GetRequest{}); return err },
		"no expectation": func() error {
			_, err := l.CompareAndSwap(ctx, &pb.CompareAndSwapRequest{Id: id(s, 9), Key: []byte("k")})
			return err
		},
		"empty batch": func() error { _, err := l.Batch(ctx, &pb.BatchRequest{Id: id(s, 9)}); return err },
		"too many operations": func() error {
			_, err := l.Batch(ctx, &pb.BatchRequest{Id: id(s, 9), Ops: make([]*pb.BatchOp, 129)})
			return err
		},
		"empty operation": func() error {
			_, err := l.Batch(ctx, &pb.BatchRequest{Id: id(s, 9), Ops: []*pb.BatchOp{{}}})
			return err
		},
		"scan limit":        func() error { _, err := l.Scan(ctx, &pb.ScanRequest{Limit: 1001}); return err },
		"wrong consistency": func() error { _, err := l.Scan(ctx, &pb.ScanRequest{Consistency: 9}); return err },
		"long value": func() error {
			_, err := l.Put(ctx, &pb.PutRequest{Id: id(s, 9), Key: []byte("k"), Value: make([]byte, 1<<20+1)})
			return err
		},
		"expect_absent false": func() error {
			_, err := l.CompareAndSwap(ctx, &pb.CompareAndSwapRequest{Id: id(s, 9), Key: []byte("k"), Expectation: &pb.CompareAndSwapRequest_ExpectAbsent{}})
			return err
		},
	} {
		if err := call(); reason(err) != invalid {
			t.Errorf("%s gave %v", name, err)
		}
	}
	st, err := l.Status(ctx, &pb.StatusRequest{})
	if err != nil || st.GetRequestsFailed() < 10 || st.GetRequestsOk() < 8 || len(st.GetPeers()) != 2 || st.GetKeys() != 1 || st.GetSyncMode() != "always" {
		t.Errorf("status %v, %v", st, err)
	}
	mb, err := l.Members(ctx, &pb.MembersRequest{})
	if err != nil || len(mb.GetMembers()) != 3 || mb.GetMembers()[0].GetClientAddress() == "" {
		t.Errorf("members %v, %v", mb, err)
	}
}

// The largest requests and replies must pass every hop: client to leader,
// leader to followers, and back.
func TestLargestMessages(t *testing.T) {
	const big = 8<<20 - 2<<10
	c := newCluster(t, 3, func(c *config.Config) {
		c.Limits.ValueBytes, c.Limits.BatchBytes = big, 2*big
		// The smallest value that the server accepts must have room for each of them.
		c.Limits.PendingBytes = int64(2*big + 9*c.Limits.BatchOps + 22)
		// Under the race detector, checksums and copies of 16 MiB take longer
		// than the short election timeout of the other tests.
		c.Timing.ElectionTimeoutMin, c.Timing.ElectionTimeoutMax = config.Duration(3*time.Second), config.Duration(4*time.Second)
	})
	_, l := c.leader(0)
	s := l.session(t)
	ctx := background(t)
	key := bytes.Repeat([]byte("k"), 1024)
	value := bytes.Repeat([]byte("v"), big)
	l.put(t, s, 1, string(key), string(value))
	r, err := l.CompareAndSwap(ctx, &pb.CompareAndSwapRequest{Id: id(s, 2), Key: key, NewValue: value,
		Expectation: &pb.CompareAndSwapRequest_ExpectedValue{ExpectedValue: value}})
	if err != nil || !r.GetSwapped() {
		t.Fatal("the largest CAS failed: ", err)
	}
	_, err = l.Batch(ctx, &pb.BatchRequest{Id: id(s, 3), Ops: []*pb.BatchOp{
		{Op: &pb.BatchOp_Put{Put: &pb.BatchPut{Key: key[:1000], Value: value}}},
		{Op: &pb.BatchOp_Put{Put: &pb.BatchPut{Key: key[:1001], Value: value[:big-2001]}}},
	}})
	must(t, err)
	got, err := l.Get(ctx, &pb.GetRequest{Key: key})
	if err != nil || !bytes.Equal(got.GetValue(), value) {
		t.Fatal("the largest value did not come back: ", err)
	}
	scan, err := l.Scan(ctx, &pb.ScanRequest{Prefix: key[:1001], StartAfter: key[:1001]})
	if err != nil || len(scan.GetPairs()) != 1 || scan.GetMore() {
		t.Fatal("a scan of one pair above the size cap failed: ", err)
	}
	for id, m := range c.members {
		eventually(t, fmt.Sprintf("node %d to hold the pairs", id), func() bool {
			st, err := m.Status(ctx, &pb.StatusRequest{})
			return err == nil && st.GetKeys() == 3
		})
	}
	// The most pairs with the most framing.
	for i := range uint64(8) {
		var ops []*pb.BatchOp
		for j := range uint64(128) {
			ops = append(ops, &pb.BatchOp{Op: &pb.BatchOp_Put{Put: &pb.BatchPut{Key: fmt.Appendf(nil, "small%04d", i*128+j), Value: make([]byte, 2048)}}})
		}
		_, err := l.Batch(ctx, &pb.BatchRequest{Id: id(s, 4+i), Ops: ops})
		must(t, err)
	}
	scan, err = l.Scan(ctx, &pb.ScanRequest{Prefix: []byte("small"), Limit: 1000})
	if err != nil || len(scan.GetPairs()) != 1000 || !scan.GetMore() {
		t.Fatalf("got %d pairs, more=%v, %v", len(scan.GetPairs()), scan.GetMore(), err)
	}
}

func TestLimitsThatCannotWorkAreRefused(t *testing.T) {
	cfg := config.Default()
	cfg.ClusterID, cfg.DataDir, cfg.NodeID = "test", "data", 1
	cfg.Members = []config.Member{{ID: 1}}
	for _, edit := range []func(*config.Limits){
		func(l *config.Limits) { l.ValueBytes = 9 << 20 },
		func(l *config.Limits) { l.BatchBytes = 16 << 20 },
		func(l *config.Limits) { l.ValueBytes = 1 << 62 },
		// The largest CAS has one key, two values and 31 bytes more. It would be
		// refused as overload for ever.
		func(l *config.Limits) { l.PendingBytes = int64(l.KeyBytes+2*l.ValueBytes+31) - 1 },
	} {
		bad := cfg
		edit(&bad.Limits)
		_, err := server.Start(server.Options{Config: bad, FS: vfs.NewMemory(), Init: node.InitNew,
			Peer: testnet.Listen(t, "127.0.0.1:0"), Client: testnet.Listen(t, "127.0.0.1:0")})
		if err == nil || !strings.Contains(err.Error(), "limits") {
			t.Errorf("got %v", err)
		}
	}
}

func TestAdmin(t *testing.T) {
	c := newCluster(t, 1, func(c *config.Config) { c.FaultInjection = false })
	_, l := c.leader(0)
	ctx := background(t)
	_, err := l.SetFault(ctx, &pb.SetFaultRequest{Fault: &pb.PeerFault{PeerId: 2}})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("SetFault without fault_injection gave %v", err)
	}
	if _, err = l.ClearFaults(ctx, &pb.ClearFaultsRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("ClearFaults without fault_injection gave %v", err)
	}
	s := l.session(t)
	w := l.put(t, s, 1, "k", "v")
	r, err := l.TriggerSnapshot(ctx, &pb.TriggerSnapshotRequest{})
	if err != nil || r.GetSnapshotIndex() < w.GetHeader().GetAppliedIndex() {
		t.Fatalf("snapshot %v, %v", r, err)
	}
	c.stop(1)
	c.start(1)
	c.leader(0)
	if l.put(t, s, 1, "k", "v").GetExisted() {
		t.Error("the session did not survive the snapshot and the restart")
	}
}

// Servers stop while clients write, read and take snapshots, and while nodes
// elect. Each call must return, and goleak finds what is left behind.
func TestStopUnderLoad(t *testing.T) {
	for round := range 8 {
		c := newCluster(t, 3, func(c *config.Config) { c.Snapshot.Entries = 20 })
		if round%2 == 0 {
			c.leader(0)
		}
		ctx, cancel := context.WithCancel(context.Background())
		var clients sync.WaitGroup
		var calls atomic.Int64
		for _, m := range c.members {
			for i := range 4 {
				clients.Go(func() {
					for ctx.Err() == nil {
						switch i {
						case 0:
							_, _ = m.Get(ctx, &pb.GetRequest{Key: []byte("k")})
						case 1:
							_, _ = m.TriggerSnapshot(ctx, &pb.TriggerSnapshotRequest{})
						default:
							_, _ = m.RegisterSession(ctx, &pb.RegisterSessionRequest{})
						}
						calls.Add(1)
					}
				})
			}
		}
		eventually(t, "some load", func() bool { return calls.Load() > 200 })
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			var wg sync.WaitGroup
			for id := range c.members {
				wg.Go(func() { c.stop(id) })
			}
			wg.Wait()
			cancel()
			clients.Wait()
		}()
		eventually(t, "the shutdown", func() bool {
			select {
			case <-stopped:
				return true
			default:
				return false
			}
		})
	}
}

// A status reply must not contradict itself, however fast the state moves on.
func TestStatusIsConsistent(t *testing.T) {
	c := newCluster(t, 1, nil)
	id, m := c.leader(0)
	ctx := t.Context()
	done := make(chan error, 1)
	go func() {
		var err error
		for i := 0; i < 1000 && err == nil; i++ {
			_, err = m.srv.RegisterSession(ctx, &pb.RegisterSessionRequest{})
		}
		done <- err
	}()
	for replies := 0; ; replies++ {
		s, err := m.srv.Status(ctx, &pb.StatusRequest{})
		must(t, err)
		if applied := s.GetHeader().GetAppliedIndex(); applied > s.GetCommitIndex() || s.GetCommitIndex() > s.GetLastLogIndex() {
			t.Fatalf("reply %d: applied %d, commit %d, last %d", replies, applied, s.GetCommitIndex(), s.GetLastLogIndex())
		}
		if s.GetRole() != pb.Role_ROLE_LEADER || s.GetHeader().GetLeaderHint() != id {
			t.Fatalf("reply %d: role %s, but the leader is %d", replies, s.GetRole(), s.GetHeader().GetLeaderHint())
		}
		select {
		case err := <-done:
			must(t, err)
			return
		default:
		}
	}
}

// While leaders change, the role of a reply must fit its leader and its term: a
// node that leads names itself as the leader, and no other node does. Each node is
// asked without a pause, because a wrong pair exists only at the moment of a change.
func TestStatusRoleBelongsToItsTerm(t *testing.T) {
	c := newCluster(t, 3, nil)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for id, m := range c.members {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				s, err := m.srv.Status(context.Background(), &pb.StatusRequest{})
				if err != nil {
					t.Error(err)
					return
				}
				if h := s.GetHeader(); (s.GetRole() == pb.Role_ROLE_LEADER) != (h.GetLeaderHint() == id) {
					t.Errorf("node %d is %s in term %d, but its leader is %d", id, s.GetRole(), h.GetTerm(), h.GetLeaderHint())
					return
				}
			}
		})
	}
	defer wg.Wait()
	defer close(stop)
	for range 15 {
		old, m := c.leader(0)
		for peer := range c.members {
			if peer != old {
				_, err := m.SetFault(t.Context(), &pb.SetFaultRequest{Fault: &pb.PeerFault{PeerId: peer, BlockOutbound: true, BlockInbound: true}})
				must(t, err)
			}
		}
		c.leader(old)
		_, err := m.ClearFaults(t.Context(), &pb.ClearFaultsRequest{})
		must(t, err)
	}
}
