// Package panch adapts the gRPC KV contract to the benchmark runner.
package panch

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/jainam0210/PanchDB/benchmarks/load"
	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/server/apierr"
)

func Open(addresses []string, mode string) (func() load.Worker, func(), error) {
	var connections []*grpc.ClientConn
	var clients []pb.KVClient
	closeAll := func() {
		for _, c := range connections {
			c.Close()
		}
	}
	for _, addr := range addresses {
		c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			closeAll()
			return nil, nil, err
		}
		connections = append(connections, c)
		clients = append(clients, pb.NewKVClient(c))
	}
	consistency := map[string]pb.Consistency{"linearizable": pb.Consistency_CONSISTENCY_LINEARIZABLE, "log": pb.Consistency_CONSISTENCY_LOG, "stale": pb.Consistency_CONSISTENCY_STALE}[mode]
	next := 0
	return func() load.Worker {
		w := &worker{clients: clients, index: next, mode: consistency}
		next = (next + 1) % len(clients)
		return w.do
	}, closeAll, nil
}

type worker struct {
	clients           []pb.KVClient
	index             int
	mode              pb.Consistency
	session, sequence uint64
}

func (w *worker) do(ctx context.Context, key, value []byte) load.Outcome {
	w.sequence++
	possible := false
	for ctx.Err() == nil {
		c := w.clients[w.index]
		var err error
		sent := false
		if value == nil {
			var r *pb.GetResponse
			r, err = c.Get(ctx, &pb.GetRequest{Key: key, Consistency: w.mode})
			if err == nil && !r.Found {
				return load.Failure
			}
		} else {
			if w.session == 0 {
				var reg *pb.RegisterSessionResponse
				reg, err = c.RegisterSession(ctx, &pb.RegisterSessionRequest{})
				if err == nil {
					w.session = reg.SessionId
					w.sequence = 1
				}
			}
			if err == nil {
				sent = true
				_, err = c.Put(ctx, &pb.PutRequest{Key: key, Value: value, Id: &pb.WriteId{SessionId: w.session, Sequence: w.sequence}})
			}
		}
		if err == nil {
			return load.Success
		}
		detail := apierr.Detail(err)
		switch detail.GetReason() {
		case pb.ErrorReason_ERROR_REASON_NOT_LEADER, pb.ErrorReason_ERROR_REASON_SHUTTING_DOWN, pb.ErrorReason_ERROR_REASON_PROPOSAL_DROPPED, pb.ErrorReason_ERROR_REASON_READ_FAILED:
		case pb.ErrorReason_ERROR_REASON_OVERLOADED, pb.ErrorReason_ERROR_REASON_INVALID, pb.ErrorReason_ERROR_REASON_STALE_REQUEST:
			if possible {
				w.session = 0
				return load.Uncertain
			}
			return load.Failure
		case pb.ErrorReason_ERROR_REASON_SESSION_EXPIRED:
			w.session = 0
			return load.Uncertain
		default:
			possible = possible || sent
		}
		w.index = (w.index + 1) % len(w.clients)
		select {
		case <-ctx.Done():
		case <-time.After(25 * time.Millisecond):
		}
	}
	if possible {
		w.session = 0
		return load.Uncertain
	}
	return load.Failure
}
