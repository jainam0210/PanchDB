package raft

import (
	"errors"
	"fmt"
)

// Rand is the only source of randomness. IntN returns a value in [0, n) for
// n > 0. *math/rand/v2.Rand satisfies it. Production seeds it from the system;
// the simulator seeds it from the run's seed.
type Rand interface {
	IntN(n int) int
}

// Config is fixed for the life of a Core.
type Config struct {
	ID NodeID
	// Peers lists the other members, without ID. It is empty for a cluster of
	// one. The cluster size is len(Peers) + 1.
	Peers []NodeID

	// The election timeout is drawn uniformly from
	// [ElectionTicksMin, ElectionTicksMax], and redrawn at each timer reset.
	ElectionTicksMin int
	ElectionTicksMax int
	HeartbeatTicks   int

	// Limits for one append. A single entry larger than MaxBatchBytes is still
	// sent, alone.
	MaxBatchBytes   int
	MaxBatchEntries int

	// MaxPendingReads bounds the reads that wait for a round or for the first
	// commit of the term. A read beyond it fails at once.
	MaxPendingReads int

	// SnapshotTail is how many entries before a snapshot to keep when
	// compacting, so that a slightly slow follower needs no snapshot.
	SnapshotTail uint64

	Rand Rand
}

// Validate reports the first problem that would make the core misbehave.
func (c Config) Validate() error {
	if c.ID == 0 {
		return errors.New("raft: node ID must not be 0")
	}
	if n := len(c.Peers) + 1; n != 1 && n != 3 && n != 5 {
		return fmt.Errorf("raft: cluster size is %d, want 1, 3 or 5", n)
	}
	seen := map[NodeID]bool{c.ID: true}
	for _, p := range c.Peers {
		if p == 0 {
			return errors.New("raft: peer ID must not be 0")
		}
		if seen[p] {
			return fmt.Errorf("raft: node ID %d appears twice", p)
		}
		seen[p] = true
	}
	switch {
	case c.HeartbeatTicks < 1:
		return errors.New("raft: heartbeat ticks must be at least 1")
	case c.ElectionTicksMin < 5*c.HeartbeatTicks:
		return errors.New("raft: minimum election ticks must be at least 5 heartbeats")
	case c.ElectionTicksMax <= c.ElectionTicksMin:
		return errors.New("raft: maximum election ticks must exceed the minimum")
	case c.MaxBatchBytes < 1 || c.MaxBatchEntries < 1:
		return errors.New("raft: batch limits must be positive")
	case c.MaxPendingReads < 1:
		return errors.New("raft: pending read limit must be positive")
	case c.Rand == nil:
		return errors.New("raft: a random source is required")
	}
	return nil
}

// Restored is the durable state a node starts from. node.OpenStorage builds it.
//
// Entries are contiguous and start at PrevIndex + 1. The log on disk drops
// whole segments and keeps a tail, so it usually starts before the snapshot
// ends. These always hold, and New panics otherwise:
//
//   - PrevIndex <= SnapshotIndex <= PrevIndex + len(Entries)
//   - if the log holds an entry at SnapshotIndex, its term is SnapshotTerm
//   - if PrevIndex == SnapshotIndex, then PrevTerm == SnapshotTerm
//
// Everything here is already synced. The core treats the whole log as persisted
// and expects no Persisted event for it. The commit index starts at
// SnapshotIndex, and nothing after it may be applied until a Commit says so.
type Restored struct {
	Meta          Meta
	SnapshotIndex uint64
	SnapshotTerm  uint64
	PrevIndex     uint64
	PrevTerm      uint64
	Entries       []Entry
}
