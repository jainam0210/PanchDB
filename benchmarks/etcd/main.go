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

// pinned is the only etcd version that is compared: the one of the client in go.mod.
const pinned = "3.6.5"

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
	// A follower would forward each request to the leader. The client of PanchDB finds
	// the leader and stays with it, so this one does the same.
	control, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: 5 * time.Second})
	if err != nil {
		return load.Database{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	members := map[string]member{}
	for _, e := range endpoints {
		if members[e], err = status(ctx, control, e); err != nil {
			return load.Database{}, errors.Join(err, control.Close())
		}
	}
	leader, err := findLeader(members)
	if err != nil {
		return load.Database{}, errors.Join(err, control.Close())
	}
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{leader}, DialTimeout: 5 * time.Second})
	if err != nil {
		return load.Database{}, errors.Join(err, control.Close())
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
		NewWorker: func() load.Worker { return worker }, Filesystems: filesystems,
		Close: func() { client.Close(); control.Close() },
		Check: func(ctx context.Context) error {
			now, err := status(ctx, control, leader)
			if err != nil {
				return err
			}
			return stillLeads(members[leader], now)
		},
	}, nil
}

// member is what one member says about itself and its leader.
type member struct {
	version          string
	id, leader, term uint64
}

func status(ctx context.Context, c *clientv3.Client, endpoint string) (member, error) {
	s, err := c.Status(ctx, endpoint)
	if err != nil {
		return member{}, fmt.Errorf("status of %s: %w", endpoint, err)
	}
	return member{s.Version, s.Header.MemberId, s.Leader, s.RaftTerm}, nil
}

// findLeader returns the endpoint of the leader. All members must have the pinned
// version and agree on the leader and its term.
func findLeader(members map[string]member) (string, error) {
	leader := ""
	var first member
	for endpoint, s := range members {
		if s.version != pinned {
			return "", fmt.Errorf("%s runs etcd %s, want %s", endpoint, s.version, pinned)
		}
		if first.version == "" {
			first = s
		}
		if s.leader != first.leader || s.term != first.term {
			return "", errors.New("the members do not agree on a leader")
		}
		if s.id == s.leader {
			leader = endpoint
		}
	}
	if leader == "" {
		return "", errors.New("no endpoint is the leader")
	}
	return leader, nil
}

// stillLeads compares the terms too. A leader that lost its place and won it back
// has another one, and the requests in between were forwarded or failed.
func stillLeads(before, now member) error {
	if now.leader != before.leader || now.term != before.term {
		return fmt.Errorf("the leader changed during the run: member %x in term %d, now %x in term %d",
			before.leader, before.term, now.leader, now.term)
	}
	return nil
}
