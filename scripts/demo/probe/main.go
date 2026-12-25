// Command probe asks one node directly, without following redirects, and prints
// what the node answered. It exits with 1 if the answer is not the expected one.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/server/apierr"
)

func main() {
	addr := flag.String("address", "", "target endpoint")
	op := flag.String("op", "get", "get, stale, missing, reserve, refuse-write or refuse-read")
	key := flag.String("key", "", "synthetic key")
	value := flag.String("value", "", "expected or proposed value")
	session := flag.Uint64("session", 0, "reserved session")
	flag.Parse()
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	var seen string
	if err == nil {
		seen, err = check(pb.NewKVClient(conn), *op, *key, *value, *session)
		conn.Close()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(seen)
}

// refusal says in plain words why a node did not carry out a request. ok is false
// if the error does not show that the node refused.
func refusal(err error, write bool) (text string, ok bool) {
	if err == nil {
		return "", false
	}
	switch apierr.Detail(err).GetReason() {
	case pb.ErrorReason_ERROR_REASON_NOT_LEADER:
		return "refused, because it is not the leader", true
	case pb.ErrorReason_ERROR_REASON_READ_FAILED:
		return "refused, because no majority confirmed that it still leads", !write
	case pb.ErrorReason_ERROR_REASON_OUTCOME_UNKNOWN:
		return "not confirmed, because it lost its leadership before a majority had the write", write
	case pb.ErrorReason_ERROR_REASON_PROPOSAL_DROPPED:
		return "refused, because another leader replaced the write", write
	}
	return "no answer within 3 seconds", status.Code(err) == codes.DeadlineExceeded
}

func check(c pb.KVClient, op, key, value string, session uint64) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	q := &pb.GetRequest{Key: []byte(key), Consistency: pb.Consistency_CONSISTENCY_LINEARIZABLE}
	switch op {
	case "reserve":
		r, err := c.RegisterSession(ctx, &pb.RegisterSessionRequest{})
		return fmt.Sprint(r.GetSessionId()), err
	case "stale", "missing":
		q.Consistency = pb.Consistency_CONSISTENCY_STALE
	case "get":
	case "refuse-write":
		if session == 0 {
			return "", errors.New("missing session")
		}
		_, err := c.Put(ctx, &pb.PutRequest{Id: &pb.WriteId{SessionId: session, Sequence: 1}, Key: q.Key, Value: []byte(value)})
		if text, ok := refusal(err, true); ok {
			return text, nil
		}
		return "", fmt.Errorf("the node did not refuse the write, error: %v", err)
	case "refuse-read":
		r, err := c.Get(ctx, q)
		if text, ok := refusal(err, false); ok {
			return text, nil
		}
		return "", fmt.Errorf("the node did not refuse the read, value: %q, error: %v", r.GetValue(), err)
	default:
		return "", errors.New("unknown probe")
	}
	r, err := c.Get(ctx, q)
	if err != nil {
		return "", err
	}
	if r.Stale != (op != "get") || r.Found != (op != "missing") || string(r.Value) != value {
		return "", fmt.Errorf("the node returned found=%t, value %q", r.Found, r.Value)
	}
	if !r.Found {
		return "no value", nil
	}
	return string(r.Value), nil
}
