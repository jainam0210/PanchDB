// Command etcdbench links only the external client and the common generator.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/jainam0210/PanchDB/benchmarks/load"
	"github.com/jainam0210/PanchDB/internal/vfs"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func main() {
	var dirs string
	open := func(endpoints []string, mode string) (load.Database, error) {
		return open(endpoints, mode, strings.Split(dirs, ","))
	}
	os.Exit(load.Main("etcdbench", os.Args[1:], os.Stdout, os.Stderr, open, func(f *flag.FlagSet) {
		f.StringVar(&dirs, "data-dirs", "", "data directory of each endpoint on this machine, in the same order, comma-separated (required)")
	}))
}

func open(endpoints []string, mode string, dirs []string) (load.Database, error) {
	if mode != "linearizable" || len(endpoints) != 3 {
		return load.Database{}, errors.New("comparison requires linearizable reads and three endpoints")
	}
	// etcd does not say where its data is.
	if len(dirs) != len(endpoints) {
		return load.Database{}, fmt.Errorf("%d data directories for %d endpoints", len(dirs), len(endpoints))
	}
	filesystems := map[string]string{}
	for i, dir := range dirs {
		// The member directory exists once etcd has used it as its data directory.
		name, err := vfs.Filesystem(dir + "/member")
		if err != nil {
			return load.Database{}, err
		}
		filesystems[endpoints[i]] = name
	}
	client, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: 5 * time.Second})
	if err != nil {
		return load.Database{}, err
	}
	worker := func(ctx context.Context, key, value []byte) load.Outcome {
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
	return load.Database{
		NewWorker: func() load.Worker { return worker }, Close: func() { client.Close() }, Filesystems: filesystems,
	}, nil
}
