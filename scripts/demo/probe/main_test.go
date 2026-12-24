package main

import (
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
	if err := check(c, "missing", "demo", "", 0); err != nil {
		t.Fatal(err)
	}
	r, err := c.RegisterSession(t.Context(), &pb.RegisterSessionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if check(c, "minority", "demo", "v", r.SessionId) == nil {
		t.Fatal("accepted successful write")
	}
	if check(c, "stale", "demo", "wrong", 0) == nil {
		t.Fatal("accepted wrong value")
	}
	if err := check(c, "get", "demo", "v", 0); err != nil {
		t.Fatal(err)
	}
	s.Script(fake.Rule{Method: fake.Put, Action: fake.NotLeader})
	if check(c, "minority", "demo", "v", r.SessionId) == nil {
		t.Fatal("accepted strong read")
	}
	s.Script(fake.Rule{Action: fake.NotLeader, Count: 2})
	if err := check(c, "minority", "demo", "v", r.SessionId); err != nil {
		t.Fatal(err)
	}
}
