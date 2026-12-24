// Command probe checks a specific replica without leader redirects.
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
	op := flag.String("op", "get", "get, stale, missing, reserve or minority")
	key := flag.String("key", "", "synthetic key")
	value := flag.String("value", "", "expected or proposed value")
	session := flag.Uint64("session", 0, "reserved session")
	flag.Parse()
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err == nil {
		err = check(pb.NewKVClient(conn), *op, *key, *value, *session)
		conn.Close()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func refused(err error, write bool) bool {
	if err == nil {
		return false
	}
	switch apierr.Detail(err).GetReason() {
	case pb.ErrorReason_ERROR_REASON_NOT_LEADER:
		return true
	case pb.ErrorReason_ERROR_REASON_READ_FAILED:
		return !write
	case pb.ErrorReason_ERROR_REASON_OUTCOME_UNKNOWN, pb.ErrorReason_ERROR_REASON_PROPOSAL_DROPPED:
		return write
	}
	return status.Code(err) == codes.DeadlineExceeded
}

func check(c pb.KVClient, op, key, value string, session uint64) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	q := &pb.GetRequest{Key: []byte(key), Consistency: pb.Consistency_CONSISTENCY_LINEARIZABLE}
	switch op {
	case "reserve":
		r, err := c.RegisterSession(ctx, &pb.RegisterSessionRequest{})
		if err != nil {
			return err
		}
		fmt.Println(r.SessionId)
		return nil
	case "stale", "missing":
		q.Consistency = pb.Consistency_CONSISTENCY_STALE
	case "get":
	case "minority":
		if session == 0 {
			return errors.New("missing session")
		}
		_, err := c.Put(ctx, &pb.PutRequest{Id: &pb.WriteId{SessionId: session, Sequence: 1}, Key: q.Key, Value: []byte(value)})
		if !refused(err, true) {
			return errors.New("isolated node failed write refusal check")
		}
		readCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		_, err = c.Get(readCtx, q)
		if !refused(err, false) {
			return errors.New("isolated node failed read refusal check")
		}
		return nil
	default:
		return errors.New("unknown probe")
	}
	r, err := c.Get(ctx, q)
	if err != nil {
		return err
	}
	if r.Stale != (op != "get") || r.Found != (op != "missing") || string(r.Value) != value {
		return errors.New("replica read mismatch")
	}
	return nil
}
