package raft

import (
	"math/rand/v2"
	"strings"
	"testing"
)

func validConfig() Config {
	return Config{
		ID: 1, Peers: []NodeID{2, 3},
		ElectionTicksMin: 50, ElectionTicksMax: 100, HeartbeatTicks: 5,
		MaxBatchBytes: 1 << 20, MaxBatchEntries: 1024, MaxPendingReads: 1024,
		SnapshotTail: 1000, Rand: rand.New(rand.NewPCG(1, 2)),
	}
}

func TestConfigValidate(t *testing.T) {
	if err := validConfig().Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	single := validConfig()
	single.Peers = nil
	if err := single.Validate(); err != nil {
		t.Fatalf("cluster of one rejected: %v", err)
	}
	for name, tc := range map[string]struct {
		change func(*Config)
		want   string
	}{
		"zero id":         {func(c *Config) { c.ID = 0 }, "must not be 0"},
		"two nodes":       {func(c *Config) { c.Peers = c.Peers[:1] }, "cluster size"},
		"self as peer":    {func(c *Config) { c.Peers = []NodeID{1, 2} }, "twice"},
		"zero peer":       {func(c *Config) { c.Peers = []NodeID{0, 2} }, "must not be 0"},
		"no heartbeat":    {func(c *Config) { c.HeartbeatTicks = 0 }, "heartbeat"},
		"short election":  {func(c *Config) { c.ElectionTicksMin = 24 }, "5 heartbeats"},
		"no spread":       {func(c *Config) { c.ElectionTicksMax = 50 }, "exceed"},
		"no batch":        {func(c *Config) { c.MaxBatchEntries = 0 }, "batch"},
		"no reads":        {func(c *Config) { c.MaxPendingReads = 0 }, "read"},
		"no random input": {func(c *Config) { c.Rand = nil }, "random"},
	} {
		t.Run(name, func(t *testing.T) {
			c := validConfig()
			tc.change(&c)
			err := c.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error containing %q", err, tc.want)
			}
		})
	}
}
