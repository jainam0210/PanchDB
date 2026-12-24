// Command etcdbench links only the external client and the common generator.
package main

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/jainam0210/PanchDB/benchmarks/load"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func main() { os.Exit(load.Main("etcdbench", os.Args[1:], os.Stdout, os.Stderr, open)) }

func open(endpoints []string, mode string) (func() load.Worker, func(), error) {
	if mode != "linearizable" || len(endpoints) != 3 {
		return nil, nil, errors.New("comparison requires linearizable reads and three endpoints")
	}
	client, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: 5 * time.Second})
	if err != nil {
		return nil, nil, err
	}
	return func() load.Worker {
		return func(ctx context.Context, key, value []byte) load.Outcome {
			if value == nil {
				r, err := client.Get(ctx, string(key))
				if err != nil || r.Count != 1 {
					return load.Failure
				}
			} else if _, err := client.Put(ctx, string(key), string(value)); err != nil {
				// A transport error cannot establish whether the proposal committed.
				return load.Uncertain
			}
			return load.Success
		}
	}, func() { client.Close() }, nil
}
