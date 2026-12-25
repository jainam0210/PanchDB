package transport

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"net"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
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

// recorder is a Handler that remembers how each request ended.
type recorder struct {
	mu        sync.Mutex
	requests  []raft.Message
	responses []raft.Message
	ends      map[uint64]int
	failures  map[uint64]int
	// reply answers a request. It may block until ctx ends.
	reply func(ctx context.Context, req raft.Message) (raft.Message, error)
}

func newRecorder() *recorder {
	return &recorder{ends: map[uint64]int{}, failures: map[uint64]int{}, reply: func(_ context.Context, req raft.Message) (raft.Message, error) {
		return echo(req), nil
	}}
}

// echo is a refusal that belongs to the request.
func echo(req raft.Message) raft.Message {
	switch m := req.(type) {
	case raft.PreVoteRequest:
		return raft.PreVoteResponse{Seq: m.Seq}
	case raft.VoteRequest:
		return raft.VoteResponse{Seq: m.Seq}
	case raft.AppendRequest:
		return raft.AppendResponse{Seq: m.Seq, RequestTerm: m.Term, PrevLogIndex: m.PrevLogIndex, EntryCount: uint64(len(m.Entries)), ReadRound: m.ReadRound}
	default:
		s := req.(raft.SnapshotRequest)
		return raft.SnapshotResponse{Seq: s.Seq, RequestTerm: s.Term, LastIncludedIndex: s.LastIncludedIndex}
	}
}

func (r *recorder) HandleRequest(ctx context.Context, _ raft.NodeID, req raft.Message) (raft.Message, error) {
	r.mu.Lock()
	r.requests = append(r.requests, req)
	reply := r.reply
	r.mu.Unlock()
	return reply(ctx, req)
}

func (r *recorder) HandleResponse(_ raft.NodeID, resp raft.Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.responses = append(r.responses, resp)
	r.ends[resp.Sequence()]++
}

func (r *recorder) HandleSendFailed(_ raft.NodeID, seq uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures[seq]++
	r.ends[seq]++
}

func (r *recorder) ended() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.ends)
}

func (r *recorder) received() []raft.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]raft.Message(nil), r.requests...)
}

// checkEnds waits until the requests 1 to n have ended, and checks that each
// ended once. failed is how many must have failed, or -1.
func (r *recorder) checkEnds(t *testing.T, n, failed int) {
	t.Helper()
	eventually(t, "every request to end", func() bool { return r.ended() >= n })
	r.mu.Lock()
	defer r.mu.Unlock()
	for seq := uint64(1); seq <= uint64(n); seq++ {
		if r.ends[seq] != 1 {
			t.Errorf("request %d ended %d times", seq, r.ends[seq])
		}
	}
	if failed >= 0 && len(r.failures) != failed {
		t.Errorf("%d requests failed, want %d", len(r.failures), failed)
	}
}

type end struct {
	*GRPC
	rec   *recorder
	store snapshot.Store
	log   *bytes.Buffer
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	return l
}

func newEnd(t *testing.T, id, peer raft.NodeID, l net.Listener, peerAddr string, edit func(*Options)) *end {
	t.Helper()
	fs := vfs.NewMemory()
	must(t, fs.MkdirAll("snap"))
	store, err := snapshot.Open(fs, snapshot.Options{Dir: "snap", MaxBytes: 2 << 20})
	must(t, err)
	e := &end{rec: newRecorder(), store: store, log: &bytes.Buffer{}}
	opts := Options{
		ClusterID: "test", ID: id, Peers: map[raft.NodeID]string{peer: peerAddr}, Listener: l, Snapshots: store, Handler: e.rec,
		CallTimeout: 10 * time.Second, EntriesTimeout: 20 * time.Second, Logger: slog.New(slog.NewTextHandler(e.log, nil)),
	}
	if edit != nil {
		edit(&opts)
	}
	e.GRPC, err = New(opts)
	must(t, err)
	return e
}

// pair returns two connected transports, nodes 1 and 2.
func pair(t *testing.T) (a, b *end) {
	t.Helper()
	la, lb := listen(t), listen(t)
	a = newEnd(t, 1, 2, la, lb.Addr().String(), nil)
	b = newEnd(t, 2, 1, lb, la.Addr().String(), nil)
	t.Cleanup(func() { must(t, a.Close()); must(t, b.Close()) })
	return a, b
}

func heartbeat(seq uint64) raft.AppendRequest { return raft.AppendRequest{Seq: seq, Term: 1} }

func entries(seq uint64, data []byte) raft.AppendRequest {
	return raft.AppendRequest{Seq: seq, Term: 1, Entries: []raft.Entry{{Index: 1, Term: 1, Type: raft.EntryCommand, Data: data}}}
}

func (e *end) to2(m ...raft.Message) {
	for _, m := range m {
		e.Send([]raft.Send{{To: 2, Msg: m}})
	}
}

type body []byte

func (b body) WriteTo(w io.Writer) (int64, error) {
	n, err := w.Write(b)
	return int64(n), err
}

// full fails if a field of m, other than those named, is zero: then the test
// could not notice that the mapping forgets it.
func full(t *testing.T, m any, except ...string) {
	t.Helper()
	v := reflect.ValueOf(m)
	for i := range v.NumField() {
		if name := v.Type().Field(i).Name; v.Field(i).IsZero() != (len(except) > 0 && except[0] == name) {
			t.Fatalf("%T.%s has the wrong value for this test", m, name)
		}
	}
}

func TestEveryFieldCrossesTheWire(t *testing.T) {
	a, b := pair(t)
	pos := wal.Position{Index: 14, Term: 13}
	_, err := a.store.Save(pos, body(bytes.Repeat([]byte("snapshot"), 100_000))) // several chunks
	must(t, err)
	for _, x := range []struct{ request, response raft.Message }{
		{raft.PreVoteRequest{Seq: 1, Term: 2, LastLogIndex: 3, LastLogTerm: 4},
			raft.PreVoteResponse{Seq: 1, Term: 5, Granted: true}},
		{raft.VoteRequest{Seq: 2, Term: 3, LastLogIndex: 4, LastLogTerm: 5},
			raft.VoteResponse{Seq: 2, Term: 6, Granted: true}},
		{raft.AppendRequest{Seq: 3, Term: 14, PrevLogIndex: 5, PrevLogTerm: 6, LeaderCommit: 7, ReadRound: 8,
			Entries: []raft.Entry{{Index: 6, Term: 9, Type: raft.EntryCommand, Data: []byte{0, 1, 255}}, {Index: 7, Term: 10, Type: raft.EntryCommand, Data: []byte("x")}}},
			raft.AppendResponse{Seq: 3, Term: 11, RequestTerm: 14, Success: true, PrevLogIndex: 5, EntryCount: 2, ReadRound: 8, ConflictTerm: 16, ConflictIndex: 17, LastLogIndex: 18}},
		{raft.SnapshotRequest{Seq: 4, Term: 15, LastIncludedIndex: 14, LastIncludedTerm: 13},
			raft.SnapshotResponse{Seq: 4, Term: 16, RequestTerm: 15, Success: true, LastIncludedIndex: 14}},
	} {
		if s, ok := x.request.(raft.SnapshotRequest); ok {
			full(t, s, "Staged")
		} else {
			full(t, x.request)
		}
		full(t, x.response)
		b.rec.mu.Lock()
		b.rec.reply = func(context.Context, raft.Message) (raft.Message, error) { return x.response, nil }
		b.rec.mu.Unlock()
		a.to2(x.request)
		n := int(x.request.Sequence())
		a.rec.checkEnds(t, n, 0)
		if got := a.rec.responses[n-1]; !reflect.DeepEqual(got, x.response) {
			t.Errorf("response arrived as %+v, want %+v", got, x.response)
		}
		got := b.rec.received()[n-1]
		if s, ok := got.(raft.SnapshotRequest); ok {
			info, err := b.store.Install(snapshot.StagedID(s.Staged))
			if err != nil || info.Position != pos {
				t.Errorf("the staged file is %v, %v", info, err)
			}
			s.Staged = 0
			got = s
		}
		if !reflect.DeepEqual(got, x.request) {
			t.Errorf("request arrived as %+v, want %+v", got, x.request)
		}
	}
}

func TestTheLargestEntryFits(t *testing.T) {
	a, b := pair(t)
	// 21 bytes is the envelope of an entry in a log frame of 16 MiB. The other
	// request has as many entries as fit in one batch.
	many := raft.AppendRequest{Seq: 2, Term: maxNumber, PrevLogIndex: maxNumber - 1024, PrevLogTerm: maxNumber}
	for i := range uint64(1024) {
		many.Entries = append(many.Entries, raft.Entry{Index: maxNumber - 1023 + i, Term: maxNumber, Type: raft.EntryCommand, Data: make([]byte, 1024)})
	}
	a.to2(entries(1, make([]byte, wal.MaxEntryData)), many)
	a.rec.checkEnds(t, 2, 0)
	if len(b.rec.received()) != 2 {
		t.Fatal("a request is missing")
	}
}

// Each way to lose a request must end it with one failure.
func TestLostRequestsFailOnce(t *testing.T) {
	set := func(t *testing.T, e *end, f PeerFault) { t.Helper(); must(t, e.SetFault(f)) }
	for name, lose := range map[string]func(t *testing.T, a, b *end){
		"blocked at the sender":           func(t *testing.T, a, _ *end) { set(t, a, PeerFault{Peer: 2, BlockOutbound: true}) },
		"blocked at the receiver":         func(t *testing.T, _, b *end) { set(t, b, PeerFault{Peer: 1, BlockInbound: true}) },
		"reply blocked at the receiver":   func(t *testing.T, _, b *end) { set(t, b, PeerFault{Peer: 1, BlockOutbound: true}) },
		"reply blocked at the sender":     func(t *testing.T, a, _ *end) { set(t, a, PeerFault{Peer: 2, BlockInbound: true}) },
		"dropped with certainty":          func(t *testing.T, a, _ *end) { set(t, a, PeerFault{Peer: 2, DropProbability: 1}) },
		"reply dropped with certainty":    func(t *testing.T, _, b *end) { set(t, b, PeerFault{Peer: 1, DropProbability: 1}) },
		"the handler of the peer refuses": func(_ *testing.T, _, b *end) { b.rec.reply = refuse },
		"no reply before the deadline": func(_ *testing.T, a, b *end) {
			a.opts.CallTimeout, a.opts.EntriesTimeout = 20*time.Millisecond, 20*time.Millisecond
			b.rec.reply = hang
		},
	} {
		t.Run(name, func(t *testing.T) {
			a, b := pair(t)
			_, err := a.store.Save(wal.Position{Index: 1, Term: 1}, body("x"))
			must(t, err)
			lose(t, a, b)
			requests := []raft.Message{
				raft.PreVoteRequest{Seq: 1, Term: 1}, raft.VoteRequest{Seq: 2, Term: 1}, heartbeat(3), entries(4, []byte("x")),
			}
			if name != "no reply before the deadline" { // transfers have a long one
				requests = append(requests, raft.SnapshotRequest{Seq: 5, Term: 1, LastIncludedIndex: 1, LastIncludedTerm: 1})
			}
			a.to2(requests...)
			a.rec.checkEnds(t, len(requests), len(requests))
			if strings.HasPrefix(name, "blocked") && len(b.rec.received()) != 0 {
				t.Error("a blocked request reached the core")
			}
		})
	}
	t.Run("the peer is down", func(t *testing.T) {
		l := listen(t)
		addr := l.Addr().String()
		must(t, l.Close())
		a := newEnd(t, 1, 2, listen(t), addr, nil)
		a.to2(heartbeat(1), entries(2, nil), raft.SnapshotRequest{Seq: 3, Term: 1, LastIncludedIndex: 1, LastIncludedTerm: 1})
		a.rec.checkEnds(t, 3, 3) // the last one also has no file
		must(t, a.Close())
	})
	t.Run("the snapshot is gone", func(t *testing.T) {
		a, _ := pair(t)
		a.to2(raft.SnapshotRequest{Seq: 1, Term: 1, LastIncludedIndex: 9, LastIncludedTerm: 1})
		a.rec.checkEnds(t, 1, 1)
	})
	t.Run("another cluster", func(t *testing.T) {
		la, lb := listen(t), listen(t)
		a := newEnd(t, 1, 2, la, lb.Addr().String(), nil)
		b := newEnd(t, 2, 1, lb, la.Addr().String(), func(o *Options) { o.ClusterID = "other" })
		a.to2(heartbeat(1), raft.VoteRequest{Seq: 2, Term: 1})
		a.rec.checkEnds(t, 2, 2)
		must(t, a.Close())
		must(t, b.Close())
		if len(b.rec.received()) != 0 {
			t.Error("a request of another cluster reached the core")
		}
	})
}

func refuse(context.Context, raft.Message) (raft.Message, error) {
	return nil, errors.New("refused")
}

func hang(ctx context.Context, _ raft.Message) (raft.Message, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// The peer hangs in every request with entries. Heartbeats must still pass, a
// full queue must fail what does not fit, and Close must end all the rest.
func TestSlowPeerFullQueueAndClose(t *testing.T) {
	la, lb := listen(t), listen(t)
	a := newEnd(t, 1, 2, la, lb.Addr().String(), nil)
	b := newEnd(t, 2, 1, lb, la.Addr().String(), nil)
	defer func() { must(t, b.Close()) }()
	b.rec.reply = func(ctx context.Context, m raft.Message) (raft.Message, error) {
		if len(m.(raft.AppendRequest).Entries) > 0 {
			return hang(ctx, m)
		}
		return echo(m), nil
	}
	a.to2(entries(1, nil), heartbeat(2))
	eventually(t, "the heartbeat to overtake", func() bool { return a.rec.ended() == 1 })

	const extra = 10
	last := uint64(2)
	for range maxCalls - 1 {
		last++
		a.to2(entries(last, nil))
	}
	eventually(t, "every call to be in use", func() bool { return len(b.rec.received()) == maxCalls+1 })
	for range maxQueued + extra {
		last++
		a.to2(entries(last, nil))
	}
	eventually(t, "the overflow to fail", func() bool { return a.rec.ended() == 1+extra })
	must(t, a.Close())
	a.rec.checkEnds(t, int(last), int(last)-1)
}

func TestNewerHeartbeatReplacesAQueuedOne(t *testing.T) {
	p := newPeer(&GRPC{}, 2, nil)
	for _, m := range []raft.Message{heartbeat(1), entries(2, nil), heartbeat(3), raft.VoteRequest{Seq: 4}, heartbeat(5)} {
		p.enqueue(m)
	}
	var got []uint64
	for _, m := range p.queue {
		got = append(got, m.Sequence())
	}
	if !reflect.DeepEqual(got, []uint64{2, 4, 5}) || !reflect.DeepEqual(p.failed, []uint64{1, 3}) {
		t.Fatalf("queued %v and failed %v", got, p.failed)
	}
}

func TestSnapshotAboveTheLimitIsRefused(t *testing.T) {
	a, b := pair(t)
	_, err := b.store.Save(wal.Position{Index: 1, Term: 1}, body("old"))
	must(t, err)
	_, err = a.store.Save(wal.Position{Index: 5, Term: 1}, body(make([]byte, 3<<20)))
	must(t, err)
	for seq := uint64(1); seq <= 3; seq++ {
		a.to2(raft.SnapshotRequest{Seq: seq, Term: 1, LastIncludedIndex: 5, LastIncludedTerm: 1})
		a.rec.checkEnds(t, int(seq), int(seq))
	}
	if info, _ := b.store.Latest(); info.Position.Index != 1 || len(b.rec.received()) != 0 {
		t.Error("a refused snapshot had an effect")
	}
	must(t, b.stopServing())
	if n := strings.Count(b.log.String(), "max_incoming_bytes"); n != 1 {
		t.Errorf("logged %d times, want once", n)
	}
}

// stopServing waits for the handlers, so that the log can be read.
func (e *end) stopServing() error { e.server.Stop(); return nil }

func TestFaultsAffectOneDirectionAndEnd(t *testing.T) {
	a, b := pair(t)
	must(t, a.SetFault(PeerFault{Peer: 2, BlockOutbound: true}))
	a.to2(heartbeat(1))
	a.rec.checkEnds(t, 1, 1)
	// The other direction needs replies of node 1, which are outbound too. Only
	// the request gets through.
	b.Send([]raft.Send{{To: 1, Msg: heartbeat(1)}})
	b.rec.checkEnds(t, 1, 1)
	if len(a.rec.received()) != 1 {
		t.Fatal("the request against the blocked direction did not arrive")
	}
	if f := a.Faults(); len(f) != 1 || !f[0].BlockOutbound || f[0].Peer != 2 {
		t.Fatalf("active faults: %v", f)
	}

	must(t, a.SetFault(PeerFault{Peer: 2, DelayMillis: 80}))
	start := time.Now()
	a.to2(heartbeat(2))
	a.rec.checkEnds(t, 2, 1)
	if d := time.Since(start); d < 80*time.Millisecond {
		t.Errorf("a delay of 80 ms took %s", d)
	}
	must(t, a.SetFault(PeerFault{Peer: 2})) // healthy again
	if len(a.Faults()) != 0 {
		t.Error("an all-zero fault stayed")
	}
	must(t, a.SetFault(PeerFault{Peer: 2, BlockInbound: true}))
	a.ClearFaults()
	a.to2(heartbeat(3))
	a.rec.checkEnds(t, 3, 1)

	for _, f := range []PeerFault{{Peer: 3}, {Peer: 1}, {Peer: 2, DropProbability: 1.1}, {Peer: 2, DropProbability: math.NaN()}} {
		if a.SetFault(f) == nil {
			t.Errorf("%+v was accepted", f)
		}
	}
}

func TestCheckAppend(t *testing.T) {
	e := func(index, term uint64) raft.Entry {
		return raft.Entry{Index: index, Term: term, Type: raft.EntryCommand}
	}
	good := raft.AppendRequest{Term: 5, PrevLogIndex: 3, PrevLogTerm: 2}
	for name, x := range map[string]struct {
		edit func(*raft.AppendRequest)
		ok   bool
	}{
		"heartbeat":    {func(*raft.AppendRequest) {}, true},
		"entries":      {func(m *raft.AppendRequest) { m.Entries = []raft.Entry{e(4, 2), e(5, 5)} }, true},
		"no-op":        {func(m *raft.AppendRequest) { m.Entries = []raft.Entry{{Index: 4, Term: 5, Type: raft.EntryNoOp}} }, true},
		"gap":          {func(m *raft.AppendRequest) { m.Entries = []raft.Entry{e(5, 5)} }, false},
		"gap inside":   {func(m *raft.AppendRequest) { m.Entries = []raft.Entry{e(4, 5), e(6, 5)} }, false},
		"falling term": {func(m *raft.AppendRequest) { m.Entries = []raft.Entry{e(4, 1)} }, false},
		"future term":  {func(m *raft.AppendRequest) { m.Entries = []raft.Entry{e(4, 6)} }, false},
		"unknown type": {func(m *raft.AppendRequest) { m.Entries = []raft.Entry{{Index: 4, Term: 5, Type: 9}} }, false},
		"type cut to 8 bits": {func(m *raft.AppendRequest) {
			m.Entries = entriesFromPB([]*pb.Entry{{Index: 4, Term: 5, Type: 256 + pb.EntryType_ENTRY_TYPE_COMMAND}})
		}, false},
		"largest entry": {func(m *raft.AppendRequest) {
			m.Entries = []raft.Entry{{Index: 4, Term: 5, Type: raft.EntryCommand, Data: make([]byte, wal.MaxEntryData)}}
		}, true},
		"entry too large": {func(m *raft.AppendRequest) {
			m.Entries = []raft.Entry{{Index: 4, Term: 5, Type: raft.EntryCommand, Data: make([]byte, wal.MaxEntryData+1)}}
		}, false},
		"no-op with data": {func(m *raft.AppendRequest) {
			m.Entries = []raft.Entry{{Index: 4, Term: 5, Type: raft.EntryNoOp, Data: []byte("x")}}
		}, false},
		"term zero":        {func(m *raft.AppendRequest) { m.Term = 0 }, false},
		"previous too new": {func(m *raft.AppendRequest) { m.PrevLogTerm = 6 }, false},
		"previous no term": {func(m *raft.AppendRequest) { m.PrevLogTerm = 0 }, false},
	} {
		m := good
		x.edit(&m)
		if err := checkRequest(m); (err == nil) != x.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// Every term and index of every message may be as large as the limit, and no larger.
func TestNumbersOutOfRangeAreRefused(t *testing.T) {
	messages := map[string]func(n uint64) error{
		"pre-vote term":     func(n uint64) error { return checkRequest(raft.PreVoteRequest{Term: n}) },
		"pre-vote index":    func(n uint64) error { return checkRequest(raft.PreVoteRequest{LastLogIndex: n}) },
		"pre-vote log term": func(n uint64) error { return checkRequest(raft.PreVoteRequest{LastLogTerm: n}) },
		"vote term":         func(n uint64) error { return checkRequest(raft.VoteRequest{Term: n}) },
		"vote index":        func(n uint64) error { return checkRequest(raft.VoteRequest{LastLogIndex: n}) },
		"vote log term":     func(n uint64) error { return checkRequest(raft.VoteRequest{LastLogTerm: n}) },
		"append term":       func(n uint64) error { return checkRequest(raft.AppendRequest{Term: n}) },
		"append commit":     func(n uint64) error { return checkRequest(raft.AppendRequest{Term: 1, LeaderCommit: n}) },
		"append previous": func(n uint64) error {
			return checkRequest(raft.AppendRequest{Term: 1, PrevLogIndex: n, PrevLogTerm: 1})
		},
		"append log term": func(n uint64) error {
			return checkRequest(raft.AppendRequest{Term: n, PrevLogIndex: 1, PrevLogTerm: n})
		},
		"entry index": func(n uint64) error {
			return checkRequest(raft.AppendRequest{Term: 1, PrevLogIndex: n - 1, PrevLogTerm: 1, Entries: []raft.Entry{{Index: n, Term: 1, Type: raft.EntryNoOp}}})
		},
		"entry term": func(n uint64) error {
			return checkRequest(raft.AppendRequest{Term: n, Entries: []raft.Entry{{Index: 1, Term: n, Type: raft.EntryNoOp}}})
		},
		"snapshot term": func(n uint64) error {
			return checkRequest(raft.SnapshotRequest{Term: n, LastIncludedIndex: 1, LastIncludedTerm: 1})
		},
		"snapshot index": func(n uint64) error {
			return checkRequest(raft.SnapshotRequest{Term: 1, LastIncludedIndex: n, LastIncludedTerm: 1})
		},
		"snapshot log term": func(n uint64) error {
			return checkRequest(raft.SnapshotRequest{Term: n, LastIncludedIndex: 1, LastIncludedTerm: n})
		},
		"pre-vote reply":      func(n uint64) error { return checkReply(raft.PreVoteRequest{}, raft.PreVoteResponse{Term: n}) },
		"vote reply":          func(n uint64) error { return checkReply(raft.VoteRequest{}, raft.VoteResponse{Term: n}) },
		"append reply":        func(n uint64) error { return checkReply(raft.AppendRequest{}, raft.AppendResponse{Term: n}) },
		"reply conflict term": func(n uint64) error { return checkReply(raft.AppendRequest{}, raft.AppendResponse{ConflictTerm: n}) },
		"reply conflict":      func(n uint64) error { return checkReply(raft.AppendRequest{}, raft.AppendResponse{ConflictIndex: n}) },
		"reply log end":       func(n uint64) error { return checkReply(raft.AppendRequest{}, raft.AppendResponse{LastLogIndex: n}) },
		"snapshot reply":      func(n uint64) error { return checkReply(raft.SnapshotRequest{}, raft.SnapshotResponse{Term: n}) },
	}
	for name, check := range messages {
		if err := check(1 << 62); err != nil {
			t.Errorf("%s of 2^62: %v", name, err)
		}
		for _, n := range []uint64{1<<62 + 1, math.MaxUint64} {
			if check(n) == nil {
				t.Errorf("%s of %d was accepted", name, n)
			}
		}
	}
}

// A reply that does not belong to its request must end the request as failed, and
// the core must not see it.
func TestRepliesMustAnswerTheirRequest(t *testing.T) {
	a, b := pair(t)
	_, err := a.store.Save(wal.Position{Index: 7, Term: 2}, body("x"))
	must(t, err)
	appends := raft.AppendRequest{Term: 3, PrevLogIndex: 5, PrevLogTerm: 2, ReadRound: 4,
		Entries: []raft.Entry{{Index: 6, Term: 3, Type: raft.EntryNoOp}}}
	change := func(edit func(*raft.AppendResponse)) func(raft.Message) raft.Message {
		return func(m raft.Message) raft.Message { r := m.(raft.AppendResponse); edit(&r); return r }
	}
	var seq uint64
	for _, x := range []struct {
		name    string
		request raft.Message
		edit    func(raft.Message) raft.Message
		ok      bool
	}{
		{"append", appends, change(func(r *raft.AppendResponse) { r.Term, r.Success = 9, true }), true},
		{"append sequence", appends, change(func(r *raft.AppendResponse) { r.Seq += 1000 }), false},
		{"request term", appends, change(func(r *raft.AppendResponse) { r.RequestTerm-- }), false},
		{"previous index", appends, change(func(r *raft.AppendResponse) { r.PrevLogIndex++ }), false},
		{"entry count too high", appends, change(func(r *raft.AppendResponse) { r.EntryCount += 1000 }), false},
		{"entry count too low", appends, change(func(r *raft.AppendResponse) { r.EntryCount = 0 }), false},
		{"read round too high", appends, change(func(r *raft.AppendResponse) { r.ReadRound += 1000 }), false},
		{"read round too low", appends, change(func(r *raft.AppendResponse) { r.ReadRound-- }), false},
		{"term out of range", appends, change(func(r *raft.AppendResponse) { r.Term = math.MaxUint64 }), false},
		{"nothing but a header", appends, change(func(r *raft.AppendResponse) { *r = raft.AppendResponse{} }), false},
		{"pre-vote", raft.PreVoteRequest{Term: 3}, func(m raft.Message) raft.Message { return m }, true},
		{"pre-vote sequence", raft.PreVoteRequest{Term: 3}, func(raft.Message) raft.Message { return raft.PreVoteResponse{Seq: 1000, Granted: true} }, false},
		{"vote sequence", raft.VoteRequest{Term: 3}, func(raft.Message) raft.Message { return raft.VoteResponse{Seq: 1000, Granted: true} }, false},
		{"snapshot", raft.SnapshotRequest{Term: 3, LastIncludedIndex: 7, LastIncludedTerm: 2}, func(m raft.Message) raft.Message { return m }, true},
		{"snapshot index", raft.SnapshotRequest{Term: 3, LastIncludedIndex: 7, LastIncludedTerm: 2}, func(m raft.Message) raft.Message {
			r := m.(raft.SnapshotResponse)
			r.LastIncludedIndex, r.Success = 1000, true
			return r
		}, false},
		{"snapshot request term", raft.SnapshotRequest{Term: 3, LastIncludedIndex: 7, LastIncludedTerm: 2}, func(m raft.Message) raft.Message {
			r := m.(raft.SnapshotResponse)
			r.RequestTerm = 1
			return r
		}, false},
	} {
		seq++
		request := x.request
		switch m := request.(type) {
		case raft.AppendRequest:
			m.Seq = seq
			request = m
		case raft.PreVoteRequest:
			m.Seq = seq
			request = m
		case raft.VoteRequest:
			m.Seq = seq
			request = m
		case raft.SnapshotRequest:
			m.Seq = seq
			request = m
		}
		b.rec.mu.Lock()
		b.rec.reply = func(_ context.Context, m raft.Message) (raft.Message, error) {
			if s, ok := m.(raft.SnapshotRequest); ok {
				if err := b.store.Discard(snapshot.StagedID(s.Staged)); err != nil {
					return nil, err
				}
			}
			return x.edit(echo(m)), nil
		}
		b.rec.mu.Unlock()
		a.to2(request)
		eventually(t, x.name, func() bool { return a.rec.ended() == int(seq) })
		a.rec.mu.Lock()
		if failed := a.rec.failures[seq] == 1; failed == x.ok || a.rec.ends[seq] != 1 {
			t.Errorf("%s: failed is %v, and the request ended %d times", x.name, failed, a.rec.ends[seq])
		}
		a.rec.mu.Unlock()
	}
}

// peerClient calls the transport of e directly, as node 2.
func (e *end) peerClient(t *testing.T) (pb.RaftPeerClient, *pb.PeerHeader) {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+e.opts.Listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(MaxMessageBytes)))
	must(t, err)
	t.Cleanup(func() { must(t, conn.Close()) })
	return pb.NewRaftPeerClient(conn), &pb.PeerHeader{ClusterId: "test", From: 2, To: uint64(e.opts.ID)}
}

// A chunk must start where the one before it ended. The production sender always
// does that, so only a direct stream can show that the receiver checks it.
func TestSnapshotChunksMustBeInOrder(t *testing.T) {
	a, b := pair(t)
	pos := wal.Position{Index: 7, Term: 2}
	_, err := b.store.Save(pos, body(bytes.Repeat([]byte("0123456789"), 100)))
	must(t, err)
	file, info, err := b.store.OpenRaw(pos)
	must(t, err)
	data, err := io.ReadAll(file)
	must(t, errors.Join(err, file.Close()))
	client, header := a.peerClient(t)
	half := uint64(len(data) / 2)
	type chunk struct{ offset, from, to uint64 }
	for name, x := range map[string]struct {
		chunks []chunk
		ok     bool
	}{
		"in order":               {[]chunk{{0, 0, half}, {half, half, uint64(info.Size)}}, true},
		"a gap":                  {[]chunk{{0, 0, half}, {half + 1, half, uint64(info.Size)}}, false},
		"the same offset twice":  {[]chunk{{0, 0, half}, {0, half, uint64(info.Size)}}, false},
		"not from the beginning": {[]chunk{{5, 0, half}, {half, half, uint64(info.Size)}}, false},
	} {
		before := len(a.rec.received())
		stream, err := client.InstallSnapshot(t.Context())
		must(t, err)
		must(t, stream.Send(&pb.InstallSnapshotRequest{Part: &pb.InstallSnapshotRequest_Header{Header: &pb.SnapshotHeader{
			Header: header, Term: 3, Size: uint64(len(data)), LastIncludedIndex: pos.Index, LastIncludedTerm: pos.Term}}}))
		for _, c := range x.chunks {
			// A failed send means that the receiver has ended the call already.
			_ = stream.Send(&pb.InstallSnapshotRequest{Part: &pb.InstallSnapshotRequest_Chunk{Chunk: &pb.SnapshotChunk{Offset: c.offset, Data: data[c.from:c.to]}}})
		}
		_, err = stream.CloseAndRecv()
		if reached := len(a.rec.received()) > before; (err == nil) != x.ok || reached != x.ok {
			t.Errorf("%s: %v, and the core heard of it: %v", name, err, reached)
		}
	}
}

// A refused message must not fill the log: not with what it contains, and not by
// being repeated.
func TestRefusalsAreShortAndRare(t *testing.T) {
	la, lb := listen(t), listen(t)
	a := newEnd(t, 1, 2, la, lb.Addr().String(), nil)
	must(t, lb.Close())
	client, good := a.peerClient(t)
	heartbeat := func(h *pb.PeerHeader, term uint64) string {
		_, err := client.AppendEntries(t.Context(), &pb.AppendEntriesRequest{Header: h, Term: term})
		if status.Code(err) != codes.FailedPrecondition && status.Code(err) != codes.InvalidArgument {
			t.Fatalf("got %.200v", err)
		}
		return err.Error()
	}
	const repeat = 50
	for i := range uint64(repeat) {
		for _, id := range []string{"other", strings.Repeat("\x01", 1<<10), strings.Repeat("\x01", 4<<20)} {
			for _, from := range []uint64{2, 1000 + i} {
				if len(id) > 1<<10 && i > 0 {
					continue // once is enough for the size
				}
				if text := heartbeat(&pb.PeerHeader{ClusterId: id, From: from, To: 1}, 1); len(text) > 8<<10 {
					t.Fatalf("a cluster ID of %d bytes was answered with %d bytes", len(id), len(text))
				}
			}
		}
		heartbeat(&pb.PeerHeader{ClusterId: "test", From: 1000 + i, To: 1}, 1)
		heartbeat(good, math.MaxUint64)
	}
	must(t, a.stopServing())
	out := a.log.String()
	// One for node 2, one for all strangers, and one for the malformed message.
	if n := strings.Count(out, "level=WARN"); n != 3 {
		t.Errorf("%d warnings, want 3:\n%.2000s", n, out)
	}
	if len(out) > 32<<10 {
		t.Errorf("the log has %d bytes", len(out))
	}
	must(t, a.Close())
}

func TestWarningsComeBack(t *testing.T) {
	var w warnings
	if !w.allow(2, "x") || w.allow(2, "x") || !w.allow(3, "x") || !w.allow(2, "y") {
		t.Error("the first warning of a kind and peer must pass, and the next one must not")
	}
	w.last[warning{2, "x"}] = time.Now().Add(-warnEvery)
	if !w.allow(2, "x") || w.allow(2, "x") {
		t.Error("the warning did not come back")
	}
}

// A peer that answers every other request must not cause two lines for each.
func TestFlappingPeerIsReportedRarely(t *testing.T) {
	la, lb := listen(t), listen(t)
	a := newEnd(t, 1, 2, la, lb.Addr().String(), nil)
	b := newEnd(t, 2, 1, lb, la.Addr().String(), nil)
	b.rec.reply = func(_ context.Context, m raft.Message) (raft.Message, error) {
		if m.Sequence()%2 == 0 {
			return nil, errors.New("refused")
		}
		return echo(m), nil
	}
	const calls = 100
	for seq := uint64(1); seq <= calls; seq++ {
		a.to2(raft.VoteRequest{Seq: seq, Term: 1})
		eventually(t, "the call", func() bool { return a.rec.ended() == int(seq) })
	}
	must(t, a.Close())
	must(t, b.Close())
	a.rec.checkEnds(t, calls, calls/2)
	for _, msg := range []string{"replication failed", "the peer answers again"} {
		if n := strings.Count(a.log.String(), msg); n != 1 {
			t.Errorf("%q was logged %d times, want once", msg, n)
		}
	}
}
