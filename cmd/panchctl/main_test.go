package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/server/fake"
	"github.com/jainam0210/PanchDB/tests/testnet"
)

func TestRun(t *testing.T) {
	for _, tc := range []struct {
		args string
		code int
		want string
	}{
		{"--help", exitOK, ""},
		{"nope", exitUsage, "nope"},
		{"get", exitUsage, "accepts 1 arg"},
		{"put k", exitUsage, "accepts 2 arg"},
		{"fault", exitUsage, "subcommand"},
		{"get k --output xml", exitUsage, "--output"},
		{"get k --consistency eventual", exitUsage, "--consistency"},
		{"get k --timeout 0s", exitUsage, "--timeout"},
		{"get k --timeout x", exitUsage, "timeout"},
		{"get k --endpoints localhost", exitUsage, "host:port"},
		{"get k --endpoints=", exitUsage, "--endpoints"},
		{"cas k a", exitUsage, "accepts 3 arg"},
		{"cas --absent k a b", exitUsage, "accepts 2 arg"},
		{"batch", exitUsage, "at least one"},
		{"batch put a", exitUsage, "argument 1"},
		{"batch delete a put b", exitUsage, "argument 3"},
		{"snapshot x", exitUsage, "not a node ID"},
		{"fault isolate", exitUsage, "accepts 1 arg"},
		{"fault isolate 0", exitUsage, "not a node ID"},
		{"fault link 1", exitUsage, "accepts 2 arg"},
		{"fault link 1 1", exitUsage, "same node"},
		{"fault link 1 2 --drop 2", exitUsage, "--drop"},
		{"fault link 1 2 --drop NaN", exitUsage, "--drop"},
		{"fault link 1 2 --delay 1us", exitUsage, "--delay"},
	} {
		t.Run(tc.args, func(t *testing.T) {
			var out, errOut bytes.Buffer
			if code := run(strings.Fields(tc.args), &out, &errOut); code != tc.code || !strings.Contains(errOut.String(), tc.want) {
				t.Fatalf("exit %d, stderr %q; want %d and %q", code, errOut.String(), tc.code, tc.want)
			}
		})
	}
}

// stub is a fake node that also records the admin calls it gets.
type stub struct {
	*fake.Server
	pb.UnimplementedAdminServer
	addr string

	mu      sync.Mutex
	faults  []*pb.PeerFault
	cleared int
}

func (s *stub) SetFault(_ context.Context, q *pb.SetFaultRequest) (*pb.SetFaultResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults = append(s.faults, q.GetFault())
	return &pb.SetFaultResponse{}, nil
}

func (s *stub) ClearFaults(context.Context, *pb.ClearFaultsRequest) (*pb.ClearFaultsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleared++
	return &pb.ClearFaultsResponse{}, nil
}

func (s *stub) TriggerSnapshot(context.Context, *pb.TriggerSnapshotRequest) (*pb.TriggerSnapshotResponse, error) {
	return &pb.TriggerSnapshotResponse{Header: &pb.ResponseHeader{NodeId: 2}, SnapshotIndex: 5, SnapshotTerm: 1}, nil
}

func startStub(t *testing.T, id uint64) *stub {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &stub{addr: l.Addr().String(), Server: fake.New(fake.Options{NodeID: id, Members: []*pb.Member{{NodeId: 1}, {NodeId: 2}, {NodeId: 3}}})}
	g := grpc.NewServer()
	s.Register(g)
	pb.RegisterAdminServer(g, s)
	done := make(chan struct{})
	go func() { defer close(done); _ = g.Serve(l) }()
	t.Cleanup(func() { g.Stop(); <-done })
	return s
}

// ctl runs a command against endpoints and checks its exit code.
func ctl(t *testing.T, want int, endpoints string, args ...string) (stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	if code := run(append(args, "--endpoints", endpoints), &out, &errOut); code != want {
		t.Fatalf("%v: exit %d, want %d\n%s%s", args, code, want, out.String(), errOut.String())
	}
	return out.String(), errOut.String()
}

// ctlAnswered is ctl for a command that is retried until its deadline. The
// deadline can end in the middle of an attempt, and more often on a busy machine.
// panchctl then reports a timeout and not the answer of the attempts before. That
// is right, but not what these tests are about, so the command runs again.
func ctlAnswered(t *testing.T, want int, endpoints string, args ...string) (stdout, stderr string) {
	t.Helper()
	for try := 1; ; try++ {
		var out, errOut bytes.Buffer
		code := run(append(args, "--endpoints", endpoints), &out, &errOut)
		if first, _, _ := strings.Cut(errOut.String(), "\n"); strings.HasSuffix(first, "timed out") && try < 20 {
			continue
		}
		if code != want {
			t.Fatalf("%v: exit %d, want %d\n%s%s", args, code, want, out.String(), errOut.String())
		}
		return out.String(), errOut.String()
	}
}

func TestDataCommands(t *testing.T) {
	s := startStub(t, 1)
	for _, x := range []struct {
		code           int
		args           []string
		stdout, stderr string
	}{
		{exitNoMatch, []string{"get", "k"}, "", "key not found"},
		{exitNoMatch, []string{"get", "k", "--output", "json"}, `"found": false`, ""},
		{exitOK, []string{"put", "k", "v 1"}, "OK", ""},
		{exitOK, []string{"get", "k"}, "v 1\n", ""},
		{exitOK, []string{"get", "k", "--consistency", "stale", "--output", "json"}, `"value": "v 1"`, ""},
		{exitNoMatch, []string{"cas", "k", "no", "2"}, "", `the current value is "v 1"`},
		{exitNoMatch, []string{"cas", "k", "no", "2", "--output", "json"}, `"current": "returned"`, ""},
		{exitNoMatch, []string{"cas", "none", "no", "2"}, "", "does not exist"},
		{exitOK, []string{"cas", "k", "v 1", "2"}, "OK", ""},
		{exitNoMatch, []string{"cas", "--absent", "k", "3"}, "", "current value"},
		{exitOK, []string{"cas", "--absent", "new", "3"}, "OK", ""},
		{exitOK, []string{"batch", "put", "b1", "x", "put", "b2", "\xff", "delete", "new"}, "3 operations", ""},
		{exitOK, []string{"scan", "b", "--limit", "1"}, `b1` + "\tx\n(more keys", ""},
		{exitOK, []string{"scan", "b", "--start-after", "b1", "--output", "json"}, `"base64": "/w=="`, ""},
		{exitOK, []string{"delete", "k"}, "OK", ""},
		{exitOK, []string{"delete", "k", "--output", "json"}, `"existed": false`, ""},
		{exitFailure, []string{"put", "", "v"}, "", "key is empty"},
	} {
		out, errOut := ctl(t, x.code, s.addr, x.args...)
		if !strings.Contains(out, x.stdout) || !strings.Contains(errOut, x.stderr) {
			t.Errorf("%v wrote %q and %q, want %q and %q", x.args, out, errOut, x.stdout, x.stderr)
		}
	}
	s.Script(fake.Rule{Method: fake.Put, Action: fake.LoseReply, Count: -1})
	ctl(t, exitUncertain, s.addr, "put", "k", "v", "--timeout", "300ms")
	s.ClearScript()
	s.Script(fake.Rule{Action: fake.Overloaded, Count: -1})
	ctlAnswered(t, exitFailure, s.addr, "put", "k", "v", "--timeout", "300ms")
	down := testnet.Reserve(t)
	ctl(t, exitUnavailable, down, "put", "k", "v", "--timeout", "300ms")
	ctl(t, exitUnavailable, down, "get", "k", "--timeout", "300ms")
}

// Every endpoint has its row, also one that refuses connections and one that
// accepts them and never answers.
func TestStatusHasARowForEveryEndpoint(t *testing.T) {
	up := startStub(t, 2)
	down := testnet.Reserve(t)
	silent := testnet.Listen(t, "127.0.0.1:0")
	defer silent.Close()
	all := strings.Join([]string{down, up.addr, silent.Addr().String()}, ",")
	out, _ := ctl(t, exitOK, all, "status", "--output", "json", "--timeout", "500ms")
	var rows []map[string]json.RawMessage
	if err := json.Unmarshal([]byte(out), &rows); err != nil || len(rows) != 3 {
		t.Fatalf("%d rows, %v, in %s", len(rows), err, out)
	}
	for i, endpoint := range strings.Split(all, ",") {
		var got, reason string
		_ = json.Unmarshal(rows[i]["endpoint"], &got)
		_ = json.Unmarshal(rows[i]["error"], &reason)
		_, answered := rows[i]["status"]
		if got != endpoint || answered != (endpoint == up.addr) || (reason == "") != answered {
			t.Errorf("row %d is %s", i, rows[i])
		}
	}
	var st pb.StatusResponse
	if err := protojson.Unmarshal(rows[1]["status"], &st); err != nil || st.GetHeader().GetNodeId() != 2 || st.GetRole() != pb.Role_ROLE_LEADER {
		t.Errorf("status %v, %v", &st, err)
	}
	if !strings.Contains(string(rows[1]["status"]), "snapshotIndex") {
		t.Error("a field with the value zero is missing")
	}

	out, _ = ctl(t, exitOK, all, "status", "--timeout", "500ms")
	if strings.Count(out, "no answer") != 2 || !strings.Contains(out, "own view") {
		t.Errorf("text output:\n%s", out)
	}
	out, _ = ctl(t, exitUnavailable, down, "status", "--output", "json")
	if !strings.Contains(out, `"error"`) {
		t.Errorf("no row when every node is down: %s", out)
	}
}

func TestClusterAndFaultCommands(t *testing.T) {
	one, two := startStub(t, 1), startStub(t, 2)
	both := one.addr + "," + two.addr
	if out, _ := ctl(t, exitOK, both, "members"); strings.Count(out, "\n") != 4 {
		t.Errorf("members:\n%s", out)
	}
	if out, _ := ctl(t, exitOK, two.addr, "leader", "--output", "json"); !strings.Contains(out, `"node": 2`) {
		t.Errorf("leader: %s", out)
	}
	if out, _ := ctl(t, exitOK, both, "snapshot", "2"); !strings.Contains(out, "index 5") {
		t.Errorf("snapshot: %s", out)
	}
	ctl(t, exitFailure, both, "snapshot", "3")

	ctl(t, exitOK, both, "fault", "isolate", "1")
	ctl(t, exitOK, both, "fault", "link", "2", "3")
	ctl(t, exitOK, both, "fault", "link", "2", "1", "--drop", "0.5", "--delay", "20ms")
	ctl(t, exitOK, both, "fault", "link", "2", "1", "--delay", "0s")
	for _, x := range []struct {
		s    *stub
		want []*pb.PeerFault
	}{
		{one, []*pb.PeerFault{{PeerId: 2, BlockInbound: true, BlockOutbound: true}, {PeerId: 3, BlockInbound: true, BlockOutbound: true}}},
		{two, []*pb.PeerFault{{PeerId: 3, BlockOutbound: true}, {PeerId: 1, DropProbability: 0.5, DelayMs: 20}, {PeerId: 1}}},
	} {
		if len(x.s.faults) != len(x.want) {
			t.Fatalf("got %v, want %v", x.s.faults, x.want)
		}
		for i, f := range x.s.faults {
			if f.String() != x.want[i].String() {
				t.Errorf("fault %d is %v, want %v", i, f, x.want[i])
			}
		}
	}
	ctl(t, exitOK, both, "fault", "clear")
	down := testnet.Reserve(t)
	_, errOut := ctl(t, exitUnavailable, down+","+both, "fault", "clear")
	if one.cleared != 2 || two.cleared != 2 || !strings.Contains(errOut, down) {
		t.Errorf("cleared %d and %d times; %s", one.cleared, two.cleared, errOut)
	}
	ctl(t, exitUnavailable, down+","+one.addr, "fault", "isolate", "2")
}

// Errors are one short sentence. The text of gRPC appears only with --verbose,
// and neither the exit codes nor the names in the JSON output depend on it.
func TestErrorsAreShort(t *testing.T) {
	s := startStub(t, 1)
	down := testnet.Reserve(t)
	silent := testnet.Listen(t, "127.0.0.1:0")
	defer silent.Close()
	for _, x := range []struct {
		name     string
		code     int
		rule     fake.Rule
		endpoint string
		args     string
		want     string
	}{
		{"isolated", exitUnavailable, fake.Rule{Action: fake.NotLeader}, s.addr, "get k", "node 1 is not the leader and knows of no leader"},
		{"leader elsewhere", exitUnavailable, fake.Rule{Action: fake.NotLeader, LeaderHint: 3}, s.addr, "get k", "node 1 is not the leader, but node 3 is"},
		{"overloaded", exitFailure, fake.Rule{Action: fake.Overloaded}, s.addr, "put k v", "node 1 has too many waiting requests"},
		{"lost reply", exitUncertain, fake.Rule{Method: fake.Put, Action: fake.LoseReply}, s.addr, "put k v", "the write may or may not have been applied: connection failed"},
		{"lost leader", exitUncertain, fake.Rule{Method: fake.Put, Action: fake.OutcomeUnknown}, s.addr, "put k v", "the write may or may not have been applied: node 1 stopped being the leader before the write was confirmed"},
		{"down", exitUnavailable, fake.Rule{}, down, "get k", "no leader answered: connection refused"},
		{"silent", exitUnavailable, fake.Rule{}, silent.Addr().String(), "get k", "no leader answered: timed out"},
		{"faults", exitUnavailable, fake.Rule{}, s.addr + "," + down, "fault clear", "faults are cleared on 1 of 2 nodes: " + down + ": connection refused"},
	} {
		t.Run(x.name, func(t *testing.T) {
			x.rule.Count = -1
			s.Script(x.rule)
			defer s.ClearScript()
			args := append(strings.Fields(x.args), "--timeout", "300ms")
			call := ctlAnswered
			if x.name == "silent" {
				call = ctl // here the timeout is the answer
			}
			if _, got := call(t, x.code, x.endpoint, args...); got != "panchctl: "+x.want+"\n" {
				t.Errorf("got %q, want %q", got, x.want)
			}
			_, got := call(t, x.code, x.endpoint, append(args, "--verbose")...)
			short, details, _ := strings.Cut(got, "\n")
			if short != "panchctl: "+x.want || !strings.Contains(details, "rpc error: code = ") {
				t.Errorf("--verbose gave %q", got)
			}
		})
	}
	for _, output := range []string{"text", "json"} {
		out, _ := ctl(t, exitOK, s.addr+","+down, "status", "--output", output)
		if !strings.Contains(out, "connection refused") || strings.Contains(out, "transport:") {
			t.Errorf("status:\n%s", out)
		}
		out, _ = ctl(t, exitOK, s.addr+","+down, "status", "--output", output, "--verbose")
		if !strings.Contains(out, "transport: Error while dialing") {
			t.Errorf("status --verbose:\n%s", out)
		}
	}
}
