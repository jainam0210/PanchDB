package integration

import (
	"context"
	"math"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/jainam0210/PanchDB/internal/pb"
)

// peerOf calls the peer service of a node.
func (c *cluster) peerOf(id uint64) pb.RaftPeerClient {
	c.t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+c.p[id].peer, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(17<<20)))
	must(c.t, err)
	c.t.Cleanup(func() { _ = conn.Close() })
	return pb.NewRaftPeerClient(conn)
}

// running fails the test if a node has ended.
func (c *cluster) running(id uint64) {
	c.t.Helper()
	select {
	case err := <-c.p[id].exit:
		c.p[id].exit <- err // for kill
		c.t.Fatalf("node %d ended: %v", id, err)
	default:
	}
}

// Requests that no correct peer sends must be refused before they change anything:
// the leader and the term stay, and every node goes on.
func TestMalformedPeerRequests(t *testing.T) {
	e2e(t)
	t.Parallel()
	c := newCluster(t, 3, "")
	cl := connect(t, 10*time.Second, c.endpoints()...)
	_, err := cl.Put(t.Context(), []byte("k"), []byte("v"))
	must(t, err)
	c.converged()
	leader := c.leader(0)
	to := c.follower()
	st, err := c.status(to)
	must(t, err)
	term, last := st.GetHeader().GetTerm(), st.GetLastLogIndex()
	info, err := os.Stat(c.p[to].log)
	must(t, err)

	peer, header := c.peerOf(to), &pb.PeerHeader{ClusterId: t.Name(), From: leader, To: to}
	huge := &pb.PeerHeader{ClusterId: strings.Repeat("\x01", 16<<20), From: leader, To: to}
	appends := func(q *pb.AppendEntriesRequest) error { _, err := peer.AppendEntries(t.Context(), q); return err }
	for _, x := range []struct {
		name string
		err  error
		want codes.Code
	}{
		{"an entry that the log cannot take", appends(&pb.AppendEntriesRequest{Header: header, Term: term, PrevLogIndex: last, PrevLogTerm: term,
			Entries: []*pb.Entry{{Index: last + 1, Term: term, Type: pb.EntryType_ENTRY_TYPE_COMMAND, Data: make([]byte, 16<<20)}}}), codes.InvalidArgument},
		{"a cluster ID of 16 MiB", appends(&pb.AppendEntriesRequest{Header: huge, Term: term}), codes.FailedPrecondition},
		{"a heartbeat with the highest term", appends(&pb.AppendEntriesRequest{Header: header, Term: math.MaxUint64}), codes.InvalidArgument},
		{"a commit index out of range", appends(&pb.AppendEntriesRequest{Header: header, Term: term, LeaderCommit: math.MaxUint64}), codes.InvalidArgument},
		{"a vote with the highest term", func() error {
			_, err := peer.RequestVote(t.Context(), &pb.RequestVoteRequest{Header: header, Term: math.MaxUint64})
			return err
		}(), codes.InvalidArgument},
		{"a pre-vote with the highest term", func() error {
			_, err := peer.PreVote(t.Context(), &pb.PreVoteRequest{Header: header, Term: math.MaxUint64})
			return err
		}(), codes.InvalidArgument},
	} {
		if status.Code(x.err) != x.want {
			t.Errorf("%s: %.300v, want %s", x.name, x.err, x.want)
		}
	}
	after, err := os.Stat(c.p[to].log)
	must(t, err)
	if grown := after.Size() - info.Size(); grown > 16<<10 {
		t.Errorf("the refusals added %d bytes to the log", grown)
	}
	_, err = cl.Put(t.Context(), []byte("k"), []byte("w"))
	must(t, err)
	c.converged()
	for id := range c.p {
		c.running(id)
		st, err := c.status(id)
		must(t, err)
		if st.GetHeader().GetTerm() != term {
			t.Errorf("node %d has term %d, want %d", id, st.GetHeader().GetTerm(), term)
		}
	}
}

// yes is a peer that agrees to everything, until it is told to spoil its replies.
type yes struct {
	pb.UnimplementedRaftPeerServer
	cluster string
	id      uint64
	spoil   *atomic.Pointer[func(*pb.AppendEntriesResponse)]
	spoilt  *atomic.Int64
	hold    *atomic.Bool // no reply to entries while it is set
}

// fakePeers replaces nodes 2 and 3 of a cluster.
func (c *cluster) fakePeers(y yes) {
	c.t.Helper()
	for id := uint64(2); id <= 3; id++ {
		c.kill(id)
		l, err := net.Listen("tcp", c.p[id].peer)
		must(c.t, err)
		s := grpc.NewServer(grpc.MaxRecvMsgSize(17 << 20))
		y.id = id
		pb.RegisterRaftPeerServer(s, y)
		go func() { _ = s.Serve(l) }()
		c.t.Cleanup(s.Stop)
	}
}

func (y yes) header() *pb.PeerHeader { return &pb.PeerHeader{ClusterId: y.cluster, From: y.id, To: 1} }

func (y yes) PreVote(_ context.Context, q *pb.PreVoteRequest) (*pb.PreVoteResponse, error) {
	return &pb.PreVoteResponse{Header: y.header(), Seq: q.Seq, Term: q.Term, Granted: true}, nil
}

func (y yes) RequestVote(_ context.Context, q *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	return &pb.RequestVoteResponse{Header: y.header(), Seq: q.Seq, Term: q.Term, Granted: true}, nil
}

func (y yes) AppendEntries(ctx context.Context, q *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	if len(q.Entries) > 0 && y.hold.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	r := &pb.AppendEntriesResponse{Header: y.header(), Seq: q.Seq, Term: q.Term, RequestTerm: q.Term, Success: true,
		PrevLogIndex: q.PrevLogIndex, EntryCount: uint64(len(q.Entries)), ReadRound: q.ReadRound, LastLogIndex: q.PrevLogIndex + uint64(len(q.Entries))}
	if f := y.spoil.Load(); f != nil {
		(*f)(r)
		y.spoilt.Add(1)
	}
	return r, nil
}

// A leader must live through replies that do not belong to its requests, take none
// of them for an answer, and go on as soon as the peers are correct again.
func TestMalformedPeerReplies(t *testing.T) {
	e2e(t)
	for name, spoil := range map[string]func(*pb.AppendEntriesResponse){
		"read round too high":  func(r *pb.AppendEntriesResponse) { r.ReadRound += 1000 },
		"entry count too high": func(r *pb.AppendEntriesResponse) { r.EntryCount += 1000 },
		"previous index":       func(r *pb.AppendEntriesResponse) { r.PrevLogIndex += 1000 },
		"request term":         func(r *pb.AppendEntriesResponse) { r.RequestTerm++ },
		"sequence":             func(r *pb.AppendEntriesResponse) { r.Seq += 1000 },
		"highest term":         func(r *pb.AppendEntriesResponse) { r.Term, r.Success = math.MaxUint64, false },
		"only a header": func(r *pb.AppendEntriesResponse) {
			h := r.Header
			proto.Reset(r)
			r.Header = h
		},
	} {
		t.Run(strings.ReplaceAll(name, " ", "_"), func(t *testing.T) {
			t.Parallel()
			c := newCluster(t, 3, "")
			var bad atomic.Pointer[func(*pb.AppendEntriesResponse)]
			var spoilt atomic.Int64
			c.fakePeers(yes{cluster: t.Name(), spoil: &bad, spoilt: &spoilt, hold: new(atomic.Bool)})
			cl := connect(t, patience, c.p[1].client)
			_, err := cl.Put(t.Context(), []byte("k"), []byte("v"))
			must(t, err)
			bad.Store(&spoil)
			// Nobody confirms this write while the replies are bad.
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if _, err := cl.Put(ctx, []byte("k"), []byte("w")); err == nil {
				t.Error("a write succeeded although no peer confirmed it")
			}
			if spoilt.Load() == 0 {
				t.Error("no reply was spoilt")
			}
			c.running(1)
			bad.Store(nil)
			_, err = cl.Put(t.Context(), []byte("k"), []byte("x"))
			must(t, err)
			c.running(1)
			st, err := c.status(1)
			must(t, err)
			if st.GetHeader().GetTerm() > 1<<62 {
				t.Errorf("the term is %d", st.GetHeader().GetTerm())
			}
		})
	}
}

// A committed command that does not decode must still stop the node. It cannot know
// what the others made of it, and going on could make the states differ.
func TestUndecodableCommittedEntryStopsTheNode(t *testing.T) {
	e2e(t)
	t.Parallel()
	c := newCluster(t, 3, "")
	c.leader(0)
	c.converged()
	st, err := c.status(1)
	must(t, err)
	term, last := st.GetHeader().GetTerm(), st.GetLastLogIndex()
	c.kill(2)
	c.kill(3)
	// The reply may be lost as the node stops.
	_, _ = c.peerOf(1).AppendEntries(t.Context(), &pb.AppendEntriesRequest{
		Header: &pb.PeerHeader{ClusterId: t.Name(), From: 2, To: 1}, Term: term + 1000, PrevLogIndex: last, PrevLogTerm: term, LeaderCommit: last + 1,
		Entries: []*pb.Entry{{Index: last + 1, Term: term + 1000, Type: pb.EntryType_ENTRY_TYPE_COMMAND, Data: []byte("bad")}},
	})
	select {
	case err := <-c.p[1].exit:
		c.p[1].cmd = nil
		if err == nil {
			t.Error("the node ended with exit code 0")
		}
	case <-time.After(patience):
		t.Fatal("the node goes on after a command that it cannot decode")
	}
	b, err := os.ReadFile(c.p[1].log)
	must(t, err)
	if !strings.Contains(string(b), "kv: decode at") {
		t.Error("the log does not say why the node stopped")
	}
}
