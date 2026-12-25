package main

import (
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/server/fake"
)

func TestProbes(t *testing.T) {
	s := fake.New(fake.Options{})
	addr, stop, err := s.Start("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	c := pb.NewKVClient(conn)
	r, err := c.RegisterSession(t.Context(), &pb.RegisterSessionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	// Each probe prints what it saw, or fails. An empty want is a failure.
	probe := func(op, value, want string) {
		t.Helper()
		got, err := check(c, op, "demo", value, r.SessionId)
		if (want == "") != (err != nil) || !strings.Contains(got, want) {
			t.Fatalf("%s gave %q, %v, want %q", op, got, err, want)
		}
	}
	probe("missing", "", "no value")
	probe("refuse-write", "v", "") // the node accepts it
	probe("stale", "wrong", "")
	probe("stale", "v", "v")
	probe("get", "v", "v")
	probe("refuse-read", "", "")
	s.Script(fake.Rule{Action: fake.NotLeader, Count: 2})
	probe("refuse-write", "v", "not the leader")
	probe("refuse-read", "", "not the leader")
	s.Script(fake.Rule{Action: fake.OutcomeUnknown, Count: 2})
	probe("refuse-write", "v", "not confirmed")
	probe("refuse-read", "", "no majority")
	s.Script(fake.Rule{Action: fake.DropRequest, Count: 2})
	probe("refuse-write", "v", "") // a broken connection is no refusal
	probe("refuse-read", "", "")
}
