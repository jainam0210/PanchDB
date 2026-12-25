package config

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const minimal = `
cluster_id: test
node_id: 1
data_dir: data/1
members:
  - {id: 1, peer_address: "127.0.0.1:7001", client_address: "127.0.0.1:8001"}
`

func TestParseMinimalKeepsDefaults(t *testing.T) {
	c, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if c.Sync != SyncAlways || c.FaultInjection || c.PeerListen != "127.0.0.1:7001" {
		t.Errorf("unsafe or wrong defaults: %+v", c)
	}
	if got := c.Timing.Ticks(c.Timing.ElectionTimeoutMin); got != 50 {
		t.Errorf("minimum election timeout is %d ticks, want 50", got)
	}
	if c.Snapshot.Entries != 10_000 || c.Limits.KVLimits().MaxValueBytes != 1<<20 {
		t.Errorf("wrong thresholds: %+v %+v", c.Snapshot, c.Limits)
	}
	if c.Snapshot.MaxIncomingBytes != 1<<30 || c.Limits.GroupCommitEvents != 1024 || c.Limits.PendingProposals != 4096 || c.Limits.PendingBytes != 64<<20 {
		t.Errorf("wrong defaults: %+v %+v", c.Snapshot, c.Limits)
	}
}

func TestParseOverridesOneNestedField(t *testing.T) {
	c, err := Parse([]byte(minimal + "timing: {heartbeat: 20ms}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if time.Duration(c.Timing.Heartbeat) != 20*time.Millisecond || time.Duration(c.Timing.Tick) != 10*time.Millisecond {
		t.Errorf("got %+v", c.Timing)
	}
}

func TestParseRejects(t *testing.T) {
	swap := func(old, repl string) string { return strings.Replace(minimal, old, repl, 1) }
	for name, tc := range map[string]struct{ in, want string }{
		"empty":             {"", "empty"},
		"unknown field":     {minimal + "snyc: never\n", "snyc"},
		"unknown nested":    {minimal + "timing: {hartbeat: 20ms}\n", "hartbeat"},
		"duplicate field":   {minimal + "node_id: 2\n", "already defined"},
		"two documents":     {minimal + "---\nnode_id: 2\n", "one YAML document"},
		"trailing garbage":  {minimal + "---\n{", "one YAML document"},
		"no cluster":        {swap("cluster_id: test", ""), "cluster_id"},
		"no node id":        {swap("node_id: 1", ""), "node_id"},
		"negative node id":  {swap("node_id: 1", "node_id: -1"), "uint64"},
		"no data dir":       {swap("data_dir: data/1", ""), "data_dir"},
		"not a member":      {swap("node_id: 1", "node_id: 2"), "not listed"},
		"two members":       {minimal + `  - {id: 2, peer_address: "h:1", client_address: "h:2"}`, "want 1, 3 or 5"},
		"bad member":        {swap(`"127.0.0.1:7001"`, `":7001"`), "needs a host"},
		"bad port":          {minimal + "client_listen: 127.0.0.1:0\n", "port"},
		"same listeners":    {minimal + "client_listen: 127.0.0.1:7001\n", "both"},
		"number as time":    {minimal + "timing: {tick: 10}\n", "not a duration"},
		"zero tick":         {minimal + "timing: {tick: 0s}\n", "tick must be positive"},
		"not a multiple":    {minimal + "timing: {heartbeat: 15ms}\n", "multiple"},
		"4 heartbeats":      {minimal + "timing: {heartbeat: 100ms, election_timeout_min: 490ms}\n", "5 heartbeats"},
		"no election range": {minimal + "timing: {election_timeout_max: 500ms}\n", "more than"},
		"bad sync":          {minimal + "sync: sometimes\n", "sometimes"},
		"zero limit":        {minimal + "limits: {batch_ops: 0}\n", "batch_ops"},
		"zero snapshot":     {minimal + "snapshot: {entries: 0}\n", "snapshot"},
		"zero incoming":     {minimal + "snapshot: {max_incoming_bytes: 0}\n", "max_incoming_bytes"},
		"zero proposals":    {minimal + "limits: {pending_proposals: 0}\n", "pending_proposals"},
		"many proposals":    {minimal + "limits: {pending_proposals: 4097}\n", "pending_proposals"},
		"zero pending":      {minimal + "limits: {pending_bytes: 0}\n", "pending_bytes"},
		"zero group commit": {minimal + "limits: {group_commit_events: 0}\n", "group_commit_events"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(tc.in))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error containing %q", err, tc.want)
			}
		})
	}
}

func TestPendingProposalsRange(t *testing.T) {
	for _, n := range []int{1, 4096} {
		c, err := Parse([]byte(fmt.Sprintf("%slimits: {pending_proposals: %d}\n", minimal, n)))
		if err != nil || c.Limits.PendingProposals != n {
			t.Errorf("%d pending proposals: %v", n, err)
		}
	}
}

func TestDuplicateMembers(t *testing.T) {
	in := strings.Split(minimal, "members:")[0] + `members:
  - {id: 1, peer_address: "h:1", client_address: "h:11"}
  - {id: 1, peer_address: "h:2", client_address: "h:12"}
  - {id: 3, peer_address: "h:2", client_address: "h:13"}
`
	_, err := Parse([]byte(in))
	if err == nil || !strings.Contains(err.Error(), "id 1 appears twice") || !strings.Contains(err.Error(), "h:2 appears twice") {
		t.Fatalf("both problems should be reported, got %v", err)
	}
}

func TestExactlyFiveHeartbeatsIsAccepted(t *testing.T) {
	if _, err := Parse([]byte(minimal + "timing: {heartbeat: 100ms}\n")); err != nil {
		t.Fatal(err)
	}
}

func TestLocalExamplesAreValid(t *testing.T) {
	files, err := filepath.Glob("../../deployments/local/*.yaml")
	if err != nil || len(files) != 3 {
		t.Fatalf("found %v, %v; want 3 example files", files, err)
	}
	for _, f := range files {
		if _, err := Load(f); err != nil {
			t.Error(err)
		}
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "none.yaml")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("got %v", err)
	}
}
