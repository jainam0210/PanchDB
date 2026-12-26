# Distributed systems foundations

One section for each concept: what it means, an example, and the code of PanchDB that implements it. Use this file to look things up. To learn the subject in order, take the [learning guide](LEARNING_GUIDE.md).

| Agreement | Consistency | Durability |
|---|---|---|
| [1 Distributed systems](#1-distributed-systems) | [10 Linearizability](#10-linearizability) | [16 Write-ahead logging](#16-write-ahead-logging) |
| [2 Consensus](#2-consensus) | [11 Sequential consistency](#11-sequential-consistency) | [17 Durability](#17-durability) |
| [3 Replicated state machines](#3-replicated-state-machines) | [12 Eventual consistency](#12-eventual-consistency) | [18 Crash consistency](#18-crash-consistency) |
| [4 Leader election](#4-leader-election) | [13 The CAP theorem](#13-the-cap-theorem) | [19 Snapshots](#19-snapshots) |
| [5 Terms and voting](#5-terms-and-voting) | [14 Network partitions](#14-network-partitions) | [20 Log compaction](#20-log-compaction) |
| [6 Quorums](#6-quorums) | [15 Fault tolerance](#15-fault-tolerance) | [21 Idempotency](#21-idempotency) |
| [7 Log replication](#7-log-replication) | | [22 Request deduplication](#22-request-deduplication) |
| [8 Commitment](#8-commitment) | | |
| [9 Raft safety properties](#9-raft-safety-properties) | | |

---

## 1. Distributed systems

Several computers work on one task and communicate only by messages. Three things make this harder than one computer:

- **Partial failure.** One part stops while the others go on.
- **No answer is ambiguous.** The other side may be dead, slow or unreachable, and you cannot tell which.
- **No shared clock.** "Which came first?" has no simple answer.

**Example.** A client sends a write and gets no reply. The write was lost, or it was done and the reply was lost.

**In PanchDB.** Every request to another node ends either with a response or with `SendFailed` ([`peer.finish`](../internal/transport/peer.go)). The core reacts to both and never concludes from `SendFailed` that nothing happened ([`Core.onSendFailed`](../internal/raft/replication.go)). Order comes from terms and log indexes, and not from clocks.

## 2. Consensus

Several nodes agree on one value, or on one sequence of values, although some may fail. Three promises: all nodes that decide, decide the same; only a value that somebody proposed is chosen; and if enough nodes work and messages arrive, a decision is reached at some time.

**Example.** Two clients write `colour` at the same time, red and blue. All nodes must agree which write is entry 8 and which is entry 9.

**In PanchDB.** [Raft](https://raft.github.io/raft.pdf), in [internal/raft](../internal/raft). Each index of the log is one decision. The third promise needs luck with timing: no algorithm can guarantee it if messages may take arbitrarily long. Raft uses random timeouts to make it very likely.

## 3. Replicated state machines

If all copies start in the same state and apply the same commands in the same order, they end in the same state. The commands must be deterministic.

**Example.** `put a 1`, then `cas a 1 2`, gives `a = 2` on every node.

**In PanchDB.** [`machine.Apply`](../internal/kv/state.go) takes entries strictly in order, and uses no clock, random number or configuration. Limits such as the size of the session table are constants ([`MaxSessions`](../internal/kv/machine.go)). At the end of the soak test, the state files of all nodes had the same SHA-256 ([soak.txt](../tests/integration/results/soak.txt)).

## 4. Leader election

One node decides the order. If it fails, the others choose a new one by majority.

**Example.** Node 1 stops. After 500 to 1,000 ms, node 3 asks node 2 for its vote and leads term 2.

**In PanchDB.** [`Core.startPreVote`](../internal/raft/election.go) asks first without obligation, and [`Core.startElection`](../internal/raft/election.go) then starts the real election. [`Core.resetElectionTimer`](../internal/raft/election.go) draws the random timeout. [Step 6](LEARNING_GUIDE.md#step-6-leader-election) has a trace.

## 5. Terms and voting

A term is the number of an election and serves as a logical clock. Each node votes at most once in a term, so a term has at most one leader.

**Example.** A leader of term 2 returns after a partition and sends a message. The others are in term 3 and refuse. From the refusal it learns the new term and becomes a follower.

**In PanchDB.** [`Core.becomeFollower`](../internal/raft/election.go) takes over a higher term, [`Core.onVoteRequest`](../internal/raft/election.go) gives the vote, and [`metadata.Save`](../internal/wal/meta.go) makes both durable before the reply leaves.

## 6. Quorums

A quorum is a group that is large enough to decide. Raft uses majorities, because any two majorities have a node in common. What one majority has seen, the next one learns from that node.

**Example.** Of five nodes, 1, 2 and 3 confirm a write, and later 3, 4 and 5 elect a leader. Node 3 is in both groups and votes only for a candidate that has the write.

| Nodes | Majority | May fail |
|---|---|---|
| 3 | 2 | 1 |
| 4 | 3 | 1 |
| 5 | 3 | 2 |

**In PanchDB.** `c.quorum` decides in four places: votes ([`Core.onVoteResponse`](../internal/raft/election.go)), commitment ([`Core.advanceCommit`](../internal/raft/replication.go)), reads ([`Core.confirmedRound`](../internal/raft/read.go)) and the leader's own check ([`Core.leaderTick`](../internal/raft/election.go)).

## 7. Log replication

The leader sends its entries to the followers. Each message names the entry before the new ones, and the follower accepts only if it has that entry.

**Example.** The leader sends "after (6, term 1): entry 7". A follower whose log ends at 5 refuses and says where its log ends. The leader then starts at 6.

**In PanchDB.** [`Core.sendAppend`](../internal/raft/replication.go), [`Core.onAppendRequest`](../internal/raft/replication.go), and [`Core.nextAfterConflict`](../internal/raft/replication.go) for the way back. [Step 9](LEARNING_GUIDE.md#step-9-log-replication) and [step 10](LEARNING_GUIDE.md#step-10-log-conflicts) have traces.

## 8. Commitment

An entry is committed when no future leader can be without it. Only then may it change the state and be confirmed to a client.

**Example.** In a cluster of three, entry 7 is synced on the leader and on one follower: committed. If the leader now dies, only that follower can win the election.

**The exception.** An entry of an earlier term on a majority is *not* yet committed. It becomes so together with the first entry of the current term (Figure 8 of the paper).

**In PanchDB.** [`Core.advanceCommit`](../internal/raft/replication.go), with the no-op from [`Core.becomeLeader`](../internal/raft/election.go).

## 9. Raft safety properties

The five properties of Figure 3 of the paper. The simulator checks the state of all nodes against them after every event ([check.go](../tests/sim/check.go)).

| Property | In one sentence | Kept by |
|---|---|---|
| Election safety | At most one leader in a term | one durable vote per term: [`Core.onVoteRequest`](../internal/raft/election.go) |
| Leader append-only | A leader never changes or deletes its own entries | [`Core.appendNew`](../internal/raft/replication.go) only adds; only a follower truncates |
| Log matching | Same index and term means the same entry, and the same log before it | the check of the previous entry: [`Core.onAppendRequest`](../internal/raft/replication.go) |
| Leader completeness | A committed entry is in the log of every later leader | [`Core.upToDate`](../internal/raft/election.go) and the term rule in [`Core.advanceCommit`](../internal/raft/replication.go) |
| State-machine safety | No two nodes apply different entries at one index | follows from the others, and from applying only committed entries, in order |

## 10. Linearizability

Every operation seems to happen at one moment between its call and its answer, and all operations fit into one order. For the user it looks like a single copy.

**Example.** Client A writes `x = 2` and gets OK. *After that*, client B reads `x`. B must see 2 or something newer. If B reads *while* A is still waiting, both the old and the new value are allowed.

**In PanchDB.** Writes take their place in the log. Reads use ReadIndex: [`Core.queueRead`](../internal/raft/read.go) and [`Node.Barrier`](../internal/node/node.go). A test records histories of real clients, and Porcupine searches for a valid order ([tests/linear](../tests/linear)).

## 11. Sequential consistency

Weaker than linearizability. There is still one order for all, and the operations of each client keep their own order. But this order need not agree with real time.

**Example.** A writes `x = 2` and gets OK. A minute later B reads 1. That is sequentially consistent, if B's reads never go backwards: B is just behind. It is not linearizable.

**In PanchDB.** No mode offers exactly this. A `stale` read sent always to the same node comes close while that node runs: its applied index only grows ([`Applier.Apply`](../internal/node/applier.go)). But a client's own confirmed write can be missing from it. After a restart, the node may even show an older state for a while. So the documentation promises neither.

## 12. Eventual consistency

If no new writes come, all copies become equal at some time. Until then, readers can see different values.

**Example.** After a write is confirmed, a stale read on a follower can return the old value until the next message brings the new commit index.

**In PanchDB.** This describes `--consistency stale` ([`Server.prepareRead`](../internal/server/kv.go)). It is stronger in one way: there are never conflicting versions to merge, because each node shows an earlier state of the same log. The reply names the applied index, so a client can see how old it is in entries.

## 13. The CAP theorem

During a network partition, a system cannot be both consistent (linearizable) and available (every live node answers). It must choose.

**Example.** Nodes 1 and 2 are cut off from node 3. A client asks node 3 for `colour`. It can answer "green", which may be out of date, or refuse. PanchDB refuses.

**What it does not say.** It is no choice for all time. Without a partition you have both. And it says nothing about speed.

**In PanchDB.** Consistency by default. Demo 4 shows the refusal. The `stale` mode chooses the other side, for one read at a time.

## 14. Network partitions

The network splits the nodes into groups that cannot reach each other. It can also fail in one direction only.

**Example.** The leader is alone on one side. For up to a second there are two nodes that think they lead, in different terms. Only the new one can confirm anything.

**In PanchDB.** No code detects a partition. The majority rules cover it, and [`Core.leaderTick`](../internal/raft/election.go) lets a lonely leader step down. For tests, faults are injected in the transport ([fault.go](../internal/transport/fault.go)): `panchctl fault isolate 3`, `panchctl fault link 1 2 --drop 0.5`. A real trace is in [step 17](LEARNING_GUIDE.md#step-17-network-partitions).

## 15. Fault tolerance

The system goes on although parts fail. It always refers to a list of faults. Without the list, the word means nothing.

**Example.** Three nodes tolerate the crash of one. They do not tolerate one that lies, or one that lost its disk and comes back under its old ID.

**In PanchDB.** The list is the [failure model](CONSISTENCY_AND_FAILURE_MODEL.md). One principle: a node that cannot be sure of its own state stops, and leaves the work to the others ([`logStore.fail`](../internal/wal/log.go)).

## 16. Write-ahead logging

First write down what you are going to do, and make that durable. Then do it. After a crash, read the log and do it again.

**Example.** `put colour red` is on disk as entry 3 before the map in memory changes.

**In PanchDB.** [`logStore.Append`](../internal/wal/log.go). The Raft log is also the write-ahead log. [`encodeFrame`](../internal/wal/format.go) adds checksums, and one frame is written for each fsync.

## 17. Durability

Data that was confirmed survives a crash and a power loss.

**Example.** After `write()` the data is in the memory of the operating system. A killed process does not lose it, a power loss does. Only after `fsync()` is it on the disk. For a new file, the directory needs an fsync as well.

**In PanchDB.** [`Driver.Process`](../internal/node/driver.go) releases nothing before the sync. [`disk.replace`](../internal/wal/meta.go) shows the full sequence for a file: write a new one, sync it, rename it, sync the directory. The cost was 2,471 writes/s with fsync against 27,013 without, with 16 clients on three nodes on one laptop ([sync modes](BENCHMARK_RESULTS.md#sync-always-against-never)).

## 18. Crash consistency

After a crash at *any* moment, the files make sense: either the state before or the state after each step, and never something in between that is taken for good.

**Example.** The power fails while the 24 bytes with term and vote are being replaced. The old file is still there under its name, because the new one was written under another.

**In PanchDB.** [`recoverLog`](../internal/wal/recovery.go) and [`invalidTail`](../internal/wal/recovery.go) decide between an interrupted write and damage. The tests cut the power at every single filesystem call of a run: `TestPowerLossAtEveryCall`, `TestRecoveryCrashes`. The model of the disk is in [memory.go](../internal/vfs/memory.go).

## 19. Snapshots

The complete state at one index, in one file. It replaces the entries up to that index.

**Example.** A snapshot at index 10,002 holds 258 keys and 69 sessions, although 10,002 entries led to it.

**In PanchDB.** [`image.WriteTo`](../internal/kv/image.go) writes the state, [`store.Save`](../internal/snapshot/store.go) stores it, checks it, and only then gives it its name. For a follower that is too far behind, [`peer.sendSnapshot`](../internal/transport/peer.go) sends it in pieces.

## 20. Log compaction

Deleting the entries that a snapshot covers, so that the log does not grow for ever.

**Example.** With a snapshot at 10,002 and a tail of 1,000, the entries through 9,002 may go. A follower that needs entry 9,500 still gets it from the log. One that needs entry 14 gets the snapshot.

**In PanchDB.** [`Core.onSnapshotTaken`](../internal/raft/snapshot.go) chooses the index, and [`logStore.CompactTo`](../internal/wal/log.go) deletes whole segments, oldest first, with a sync of the directory after each.

## 21. Idempotency

Doing something twice has the same effect as doing it once.

**Example.** "Set x to 5" is idempotent. "Add 1 to x" is not. Take care: even "set x to 5" does harm if the repeated copy arrives late, after somebody else has set x to 6.

**In PanchDB.** Raft's own messages are idempotent: a repeated AppendEntries finds its entries present and changes nothing ([`Core.onAppendRequest`](../internal/raft/replication.go)), and a repeated vote counts once ([`Core.votes`](../internal/raft/election.go)). Client commands are made so by the next concept.

## 22. Request deduplication

The server recognises a repeated request and returns the first result, and does not run it again.

**Example.** `cas x 1 2` succeeds, but the reply is lost. The retry would fail without deduplication, since x is now 2. With it, the client learns that its CAS succeeded.

**In PanchDB.** Session and sequence number, checked in [`image.apply`](../internal/kv/state.go). The table is part of the replicated state and of the snapshot. It covers retries within a live session, and the number of sessions is limited ([details](CONSISTENCY_AND_FAILURE_MODEL.md#retries)).
