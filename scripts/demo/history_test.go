package demo

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/server/fake"
	"github.com/jainam0210/PanchDB/tests/linear"
)

var address = flag.String("leader", "", "live demo leader")
var history = flag.String("history", "", "new file for synthetic operation history")

func TestConcurrentHistory(t *testing.T) {
	addr, path := *address, *history
	if addr == "" && path == "" {
		var stop func()
		var err error
		addr, stop, err = fake.New(fake.Options{}).Start("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer stop()
		path = filepath.Join(t.TempDir(), "history.json")
	}
	if addr == "" || path == "" {
		t.Fatal("need both leader and history")
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	c := pb.NewKVClient(conn)
	var rec linear.Recorder
	var wg sync.WaitGroup
	prefix := fmt.Sprintf("history-%d-", time.Now().UnixNano())
	start := make(chan struct{})
	for id := range 4 {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		session, err := c.RegisterSession(ctx, &pb.RegisterSessionRequest{})
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() {
			select {
			case <-start:
			case <-t.Context().Done():
				return
			}
			for step := range 64 {
				key := fmt.Sprintf("%s%d", prefix, (id+step/2)%8)
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				var err error
				if step%2 == 0 {
					value := fmt.Sprintf("synthetic-%d-%d", id, step)
					done := rec.Begin(id, linear.Request{Kind: linear.Put, Key: key, Value: value})
					var r *pb.PutResponse
					r, err = c.Put(ctx, &pb.PutRequest{Id: &pb.WriteId{SessionId: session.SessionId, Sequence: uint64(step/2 + 1)}, Key: []byte(key), Value: []byte(value)})
					out := linear.Reply{Existed: r.GetExisted()}
					if err != nil {
						out.Outcome = linear.Uncertain
					}
					done(out)
				} else {
					done := rec.Begin(id, linear.Request{Kind: linear.Get, Key: key})
					var r *pb.GetResponse
					r, err = c.Get(ctx, &pb.GetRequest{Key: []byte(key)})
					out := linear.Reply{Found: r.GetFound(), Value: string(r.GetValue())}
					if err != nil {
						out.Outcome = linear.Failed
					}
					done(out)
				}
				cancel()
				if err != nil {
					t.Error("history call failed")
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	err = json.NewEncoder(f).Encode(rec.History())
	if closeErr := f.Close(); err != nil || closeErr != nil {
		t.Fatalf("history: %v %v", err, closeErr)
	}
	if verdict := rec.Check(10 * time.Second); verdict != linear.Linearizable {
		t.Fatalf("history verdict %s", verdict)
	}
	if len(rec.History()) != 4*64 {
		t.Fatal("incomplete history")
	}
}
