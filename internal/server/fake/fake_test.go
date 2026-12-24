package fake

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/server/apierr"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type env struct {
	*testing.T
	srv     *Server
	kv      pb.KVClient
	cluster pb.ClusterClient
	session uint64
	seq     uint64
}

// start runs the server on a real port and connects a real gRPC client.
func start(t *testing.T) *env {
	t.Helper()
	return startWith(t, Options{NodeID: 7})
}

func startWith(t *testing.T, opts Options) *env {
	t.Helper()
	srv := New(opts)
	addr, stop, err := srv.Start("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	e := &env{T: t, srv: srv, kv: pb.NewKVClient(conn), cluster: pb.NewClusterClient(conn)}
	r, err := e.kv.RegisterSession(t.Context(), &pb.RegisterSessionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	e.session = r.GetSessionId()
	return e
}

func (e *env) next() *pb.WriteId {
	e.seq++
	return &pb.WriteId{SessionId: e.session, Sequence: e.seq}
}

func (e *env) put(id *pb.WriteId, k, v string) (*pb.PutResponse, error) {
	return e.kv.Put(e.Context(), &pb.PutRequest{Id: id, Key: []byte(k), Value: []byte(v)})
}

func (e *env) mustPut(k, v string) {
	e.Helper()
	if _, err := e.put(e.next(), k, v); err != nil {
		e.Fatal(err)
	}
}

func (e *env) wantValue(k, want string) {
	e.Helper()
	if v, ok := e.srv.Value(k); !ok || string(v) != want {
		e.Fatalf("%s is %q (exists %v), want %q", k, v, ok, want)
	}
}

func wantReason(t *testing.T, err error, want pb.ErrorReason) {
	t.Helper()
	if got := apierr.Detail(err).GetReason(); got != want {
		t.Fatalf("got %v (%v), want %v", got, err, want)
	}
}

func TestPutGetDelete(t *testing.T) {
	e := start(t)
	r, err := e.put(e.next(), "a", "1")
	if err != nil || r.GetExisted() {
		t.Fatalf("first put: %v %v", r, err)
	}
	if h := r.GetHeader(); h.GetNodeId() != 7 || h.GetLeaderHint() != 7 || h.GetAppliedIndex() == 0 {
		t.Fatalf("header %v", h)
	}
	if r, err = e.put(e.next(), "a", "2"); err != nil || !r.GetExisted() {
		t.Fatalf("overwrite: %v %v", r, err)
	}
	for c, stale := range map[pb.Consistency]bool{
		pb.Consistency_CONSISTENCY_UNSPECIFIED: false, pb.Consistency_CONSISTENCY_LINEARIZABLE: false,
		pb.Consistency_CONSISTENCY_LOG: false, pb.Consistency_CONSISTENCY_STALE: true,
	} {
		g, err := e.kv.Get(t.Context(), &pb.GetRequest{Key: []byte("a"), Consistency: c})
		if err != nil || !g.GetFound() || string(g.GetValue()) != "2" || g.GetStale() != stale {
			t.Fatalf("get %v: %v %v", c, g, err)
		}
	}
	for _, existed := range []bool{true, false} {
		d, err := e.kv.Delete(t.Context(), &pb.DeleteRequest{Id: e.next(), Key: []byte("a")})
		if err != nil || d.GetExisted() != existed {
			t.Fatalf("delete: %v %v, want existed=%v", d, err, existed)
		}
	}
	if g, err := e.kv.Get(t.Context(), &pb.GetRequest{Key: []byte("a")}); err != nil || g.GetFound() {
		t.Fatalf("get after delete: %v %v", g, err)
	}
}

func TestCompareAndSwap(t *testing.T) {
	e := start(t)
	cas := func(q *pb.CompareAndSwapRequest) *pb.CompareAndSwapResponse {
		t.Helper()
		q.Id, q.Key = e.next(), []byte("k")
		r, err := e.kv.CompareAndSwap(t.Context(), q)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	absent := &pb.CompareAndSwapRequest_ExpectAbsent{ExpectAbsent: true}
	value := func(v string) *pb.CompareAndSwapRequest_ExpectedValue {
		return &pb.CompareAndSwapRequest_ExpectedValue{ExpectedValue: []byte(v)}
	}
	// An empty expected value must not match a missing key.
	if r := cas(&pb.CompareAndSwapRequest{Expectation: value(""), NewValue: []byte("x")}); r.GetSwapped() || r.GetCurrentState() != pb.CurrentState_CURRENT_STATE_ABSENT {
		t.Fatalf("empty matched missing: %v", r)
	}
	if r := cas(&pb.CompareAndSwapRequest{Expectation: absent, NewValue: []byte("")}); !r.GetSwapped() {
		t.Fatalf("create failed: %v", r)
	}
	if r := cas(&pb.CompareAndSwapRequest{Expectation: absent, NewValue: []byte("y")}); r.GetSwapped() || r.GetCurrentState() != pb.CurrentState_CURRENT_STATE_RETURNED || len(r.GetCurrentValue()) != 0 {
		t.Fatalf("absent matched an empty value: %v", r)
	}
	if r := cas(&pb.CompareAndSwapRequest{Expectation: value(""), NewValue: []byte("z")}); !r.GetSwapped() || r.GetCurrentState() != pb.CurrentState_CURRENT_STATE_UNSPECIFIED {
		t.Fatalf("swap failed: %v", r)
	}
	if r := cas(&pb.CompareAndSwapRequest{Expectation: value("no"), NewValue: []byte("w")}); r.GetSwapped() || string(r.GetCurrentValue()) != "z" {
		t.Fatalf("mismatch: %v", r)
	}
	for _, q := range []*pb.CompareAndSwapRequest{
		{Id: e.next(), Key: []byte("k")},
		{Id: e.next(), Key: []byte("k"), Expectation: &pb.CompareAndSwapRequest_ExpectAbsent{}},
	} {
		_, err := e.kv.CompareAndSwap(t.Context(), q)
		wantReason(t, err, pb.ErrorReason_ERROR_REASON_INVALID)
	}
}

func TestCompareAndSwapOmitsLongValues(t *testing.T) {
	e := start(t)
	mismatch := func(id *pb.WriteId) *pb.CompareAndSwapResponse {
		t.Helper()
		r, err := e.kv.CompareAndSwap(t.Context(), &pb.CompareAndSwapRequest{
			Id: id, Key: []byte("k"), NewValue: []byte("new"),
			Expectation: &pb.CompareAndSwapRequest_ExpectedValue{ExpectedValue: []byte("no")},
		})
		if err != nil || r.GetSwapped() {
			t.Fatalf("got %v %v, want a mismatch", r, err)
		}
		return r
	}

	e.mustPut("k", strings.Repeat("v", 4096))
	if r := mismatch(e.next()); r.GetCurrentState() != pb.CurrentState_CURRENT_STATE_RETURNED || len(r.GetCurrentValue()) != 4096 {
		t.Fatalf("4 KiB: %v with %d bytes, want it returned", r.GetCurrentState(), len(r.GetCurrentValue()))
	}
	e.mustPut("k", strings.Repeat("v", 4097))
	id := e.next()
	if r := mismatch(id); r.GetCurrentState() != pb.CurrentState_CURRENT_STATE_OMITTED || r.GetCurrentValue() != nil {
		t.Fatalf("4 KiB + 1: %v with %d bytes, want it omitted", r.GetCurrentState(), len(r.GetCurrentValue()))
	}

	// Another session changes the key. A retry still gets the first reply.
	other, err := e.kv.RegisterSession(t.Context(), &pb.RegisterSessionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.put(&pb.WriteId{SessionId: other.GetSessionId(), Sequence: 1}, "k", "short"); err != nil {
		t.Fatal(err)
	}
	if r := mismatch(id); r.GetCurrentState() != pb.CurrentState_CURRENT_STATE_OMITTED || r.GetCurrentValue() != nil {
		t.Fatalf("retry: %v, want the stored result", r)
	}
	if r := mismatch(e.next()); string(r.GetCurrentValue()) != "short" {
		t.Fatalf("new request: %v, want the new value", r)
	}
}

func TestScanSizeCap(t *testing.T) {
	const half = 1 << 20
	scan := func(e *env, after string) (keys string, more bool) {
		e.Helper()
		r, err := e.kv.Scan(e.Context(), &pb.ScanRequest{StartAfter: []byte(after)})
		if err != nil {
			e.Fatal(err)
		}
		for _, p := range r.GetPairs() {
			keys += string(p.GetKey())
		}
		return keys, r.GetMore()
	}

	t.Run("exactly 2 MiB fits", func(t *testing.T) {
		e := start(t)
		e.mustPut("a", strings.Repeat("x", half-1))
		e.mustPut("b", strings.Repeat("x", half-1))
		if keys, more := scan(e, ""); keys != "ab" || more {
			t.Fatalf("got %q more=%v", keys, more)
		}
	})
	t.Run("one byte more does not", func(t *testing.T) {
		e := start(t)
		e.mustPut("a", strings.Repeat("x", half-1))
		e.mustPut("b", strings.Repeat("x", half))
		e.mustPut("c", "")
		if keys, more := scan(e, ""); keys != "a" || !more {
			t.Fatalf("first page %q more=%v", keys, more)
		}
		// start_after is exclusive, and the last page has no more.
		if keys, more := scan(e, "a"); keys != "bc" || more {
			t.Fatalf("second page %q more=%v", keys, more)
		}
		if keys, more := scan(e, "c"); keys != "" || more {
			t.Fatalf("after the last key %q more=%v", keys, more)
		}
		// It need not be an existing key.
		if keys, _ := scan(e, "aa"); keys != "bc" {
			t.Fatalf("after a missing key %q", keys)
		}
	})
	t.Run("an oversized first pair is returned alone", func(t *testing.T) {
		limits := kv.DefaultLimits()
		limits.MaxValueBytes = 3 << 20
		e := startWith(t, Options{NodeID: 7, Limits: limits})
		e.mustPut("a", strings.Repeat("x", 3<<20))
		e.mustPut("b", "1")
		if keys, more := scan(e, ""); keys != "a" || !more {
			t.Fatalf("first page %q more=%v", keys, more)
		}
		if keys, more := scan(e, "a"); keys != "b" || more {
			t.Fatalf("second page %q more=%v", keys, more)
		}
	})
}

func TestBatchAndScan(t *testing.T) {
	e := start(t)
	put := func(k string) *pb.BatchOp {
		return &pb.BatchOp{Op: &pb.BatchOp_Put{Put: &pb.BatchPut{Key: []byte(k), Value: []byte(k)}}}
	}
	del := &pb.BatchOp{Op: &pb.BatchOp_Delete{Delete: &pb.BatchDelete{Key: []byte("p2")}}}
	r, err := e.kv.Batch(t.Context(), &pb.BatchRequest{Id: e.next(), Ops: []*pb.BatchOp{put("p3"), put("p1"), put("p2"), del, put("q"), put("p0")}})
	if err != nil || fmt.Sprint(r.GetExisted()) != "[false false false true false false]" {
		t.Fatalf("batch: %v %v", r, err)
	}
	_, err = e.kv.Batch(t.Context(), &pb.BatchRequest{Id: e.next(), Ops: []*pb.BatchOp{put("new"), {}}})
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_INVALID)
	if _, ok := e.srv.Value("new"); ok {
		t.Fatal("an invalid batch was partly applied")
	}

	keys := func(q *pb.ScanRequest) (string, bool) {
		t.Helper()
		s, err := e.kv.Scan(t.Context(), q)
		if err != nil {
			t.Fatal(err)
		}
		out := ""
		for _, p := range s.GetPairs() {
			out += string(p.GetKey()) + " "
		}
		return out, s.GetMore()
	}
	if got, more := keys(&pb.ScanRequest{Prefix: []byte("p"), Limit: 2}); got != "p0 p1 " || !more {
		t.Fatalf("first page %q %v", got, more)
	}
	if got, more := keys(&pb.ScanRequest{Prefix: []byte("p"), Limit: 2, StartAfter: []byte("p1")}); got != "p3 " || more {
		t.Fatalf("second page %q %v", got, more)
	}
	if got, _ := keys(&pb.ScanRequest{}); got != "p0 p1 p3 q " {
		t.Fatalf("all keys %q", got)
	}
	_, err = e.kv.Scan(t.Context(), &pb.ScanRequest{Limit: 1001})
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_INVALID)
}

func TestSessions(t *testing.T) {
	e := start(t)
	id := &pb.WriteId{SessionId: e.session, Sequence: 5}
	if _, err := e.put(id, "a", "1"); err != nil {
		t.Fatal(err)
	}
	r, err := e.put(id, "a", "changed")
	if err != nil || r.GetExisted() {
		t.Fatalf("a retry must return the stored result, got %v %v", r, err)
	}
	e.wantValue("a", "1")
	_, err = e.put(&pb.WriteId{SessionId: e.session, Sequence: 4}, "a", "old")
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_STALE_REQUEST)
	_, err = e.put(&pb.WriteId{SessionId: 999, Sequence: 1}, "a", "x")
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_SESSION_EXPIRED)
	_, err = e.put(nil, "a", "x")
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_INVALID)
	e.wantValue("a", "1")
	e.srv.ExpireSessions()
	_, err = e.put(id, "a", "x")
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_SESSION_EXPIRED)
}

func TestScriptedFailures(t *testing.T) {
	e := start(t)
	e.mustPut("a", "0")

	e.srv.Script(Rule{Method: Put, Action: NotLeader, LeaderHint: 3, Count: 2})
	for range 2 {
		_, err := e.put(e.next(), "a", "1")
		wantReason(t, err, pb.ErrorReason_ERROR_REASON_NOT_LEADER)
		if h := apierr.Detail(err).GetHeader().GetLeaderHint(); h != 3 {
			t.Fatalf("leader hint %d, want 3", h)
		}
	}
	e.wantValue("a", "0")
	e.mustPut("a", "2") // the rule is used up

	e.srv.Script(Rule{Action: NotLeader, Count: -1})
	if _, err := e.kv.Get(t.Context(), &pb.GetRequest{Key: []byte("a"), Consistency: pb.Consistency_CONSISTENCY_STALE}); err != nil {
		t.Fatalf("a follower must serve stale reads: %v", err)
	}
	_, err := e.kv.Get(t.Context(), &pb.GetRequest{Key: []byte("a")})
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_NOT_LEADER)
	e.srv.ClearScript()

	e.srv.Script(Rule{Action: Overloaded})
	_, err = e.put(e.next(), "a", "3")
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_OVERLOADED)
	e.wantValue("a", "2")

	// The two kinds of broken connection look the same but differ in effect.
	for _, tc := range []struct {
		action Action
		after  string
	}{{DropRequest, "2"}, {LoseReply, "4"}} {
		e.srv.Script(Rule{Action: tc.action})
		id := e.next()
		_, err = e.put(id, "a", "4")
		if status.Code(err) != codes.Unavailable || apierr.Detail(err) != nil {
			t.Fatalf("got %v, want a bare Unavailable", err)
		}
		e.wantValue("a", tc.after)
		if r, err := e.put(id, "a", "4"); err != nil || !r.GetExisted() {
			t.Fatalf("retry: %v %v", r, err)
		}
		e.mustPut("a", "2")
	}

	e.srv.Script(Rule{Method: Put, Action: OutcomeUnknown}, Rule{Method: Get, Action: OutcomeUnknown})
	_, err = e.put(e.next(), "a", "5")
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_OUTCOME_UNKNOWN)
	_, err = e.kv.Get(t.Context(), &pb.GetRequest{Key: []byte("a")})
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_READ_FAILED)

	e.srv.Script(Rule{Action: ExpireSession})
	_, err = e.put(e.next(), "a", "6")
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_SESSION_EXPIRED)
	e.wantValue("a", "5")
}

func TestDelayRespectsDeadline(t *testing.T) {
	e := start(t)
	e.srv.Script(Rule{Method: Put, Delay: time.Hour})
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err := e.kv.Put(ctx, &pb.PutRequest{Id: e.next(), Key: []byte("a")})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("got %v", err)
	}
	if _, ok := e.srv.Value("a"); ok {
		t.Fatal("the write was applied after its deadline")
	}
}

func TestStatusAndMembers(t *testing.T) {
	e := start(t)
	e.mustPut("a", "1")
	s, err := e.cluster.Status(t.Context(), &pb.StatusRequest{})
	if err != nil || s.GetRole() != pb.Role_ROLE_LEADER || s.GetKeys() != 1 || s.GetSessions() != 1 || s.GetRequestsOk() != 2 {
		t.Fatalf("status: %v %v", s, err)
	}
	m, err := e.cluster.Members(t.Context(), &pb.MembersRequest{})
	if err != nil || len(m.GetMembers()) != 1 || m.GetMembers()[0].GetNodeId() != 7 {
		t.Fatalf("members: %v %v", m, err)
	}
}
