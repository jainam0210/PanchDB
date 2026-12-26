# Architecture

This file describes how PanchDB is built: its parts, how a request passes through them, and which test guards which rule. It assumes that you know what Raft is. If you do not, start with the [learning guide](LEARNING_GUIDE.md). What the system promises is in [CONSISTENCY_AND_FAILURE_MODEL.md](CONSISTENCY_AND_FAILURE_MODEL.md), and the reasons for the choices are in [DESIGN_DECISIONS.md](DESIGN_DECISIONS.md).

Contents: [Components](#components) · [Five sequences](#five-sequences) · [Raft core](#raft-core) · [Runtime](#runtime) · [Storage](#storage) · [Recovery](#recovery) · [Peer transport](#peer-transport) · [Client services and library](#client-services-and-library) · [Metrics](#metrics) · [Deployment](#deployment) · [Tests with real processes](#tests-with-real-processes)

## Components

A cluster has three or five nodes. Each node is one `panchd` process with its own data directory. All nodes run the same code, and one of them is the leader.

```mermaid
flowchart LR
    CLI["panchctl<br/>pkg/client"] -->|gRPC| SRV
    subgraph node["one panchd process"]
        SRV["internal/server<br/>checks requests"] --> LOOP
        LOOP["internal/node<br/>event loop and driver"] --> CORE["internal/raft<br/>decides, no I/O"]
        CORE --> LOOP
        LOOP --> WAL["internal/wal<br/>log, term and vote"]
        LOOP --> APP["applier"]
        APP --> KV["internal/kv<br/>the map and sessions"]
        APP --> SNAP["internal/snapshot"]
        LOOP <--> TR["internal/transport"]
    end
    WAL --> DISK[("data directory")]
    SNAP --> DISK
    TR <-->|gRPC| PEERS["the other nodes"]
```

| Package | Job | Start reading at |
|---|---|---|
| [internal/raft](../internal/raft) | decides everything about elections, replication, commitment and reads | [`Core.Step`](../internal/raft/core.go) |
| [internal/node](../internal/node) | carries out the decisions in the right order, and runs the goroutines | [`Driver.Process`](../internal/node/driver.go), [`runLoop`](../internal/node/loop.go) |
| [internal/wal](../internal/wal) | the log on disk, and the file with term and vote | [`logStore.Append`](../internal/wal/log.go), [`recoverLog`](../internal/wal/recovery.go) |
| [internal/snapshot](../internal/snapshot) | files with the whole state | [`store.Save`](../internal/snapshot/store.go) |
| [internal/kv](../internal/kv) | keys, values, sessions, and what each command does | [`machine.Apply`](../internal/kv/state.go) |
| [internal/transport](../internal/transport) | messages between nodes, and injected faults | [`GRPC.Send`](../internal/transport/grpc.go) |
| [internal/server](../internal/server) | the services for clients and administration | [`Server.write`](../internal/server/kv.go), [`Server.prepareRead`](../internal/server/kv.go) |
| [internal/vfs](../internal/vfs) | the filesystem interface, with a real version and one that simulates a power loss | [vfs.go](../internal/vfs/vfs.go) |
| [internal/config](../internal/config), [internal/metrics](../internal/metrics) | the configuration file; Prometheus metrics | [`Default`](../internal/config/config.go) |
| [pkg/client](../pkg/client) | the Go client: finds the leader, retries, reports the outcome | [`write`](../pkg/client/client.go) |

The split has one purpose. The part that is hard to get right, `internal/raft`, has no goroutines, clock, disk or network. It gets events and returns effects. So a test can put it into any situation, and a simulator can repeat a run exactly.

## Five sequences

### A write

The leader syncs first, then a follower. With three nodes, the leader and one follower are a majority.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server (leader)
    participant L as Loop, driver, core (leader)
    participant D as Log (leader)
    participant F as Follower
    participant A as Applier (leader)
    C->>S: Put(key, value, session, sequence)
    S->>S: check limits, encode the command
    S->>L: Propose
    Note over L: everything that waits becomes one batch
    L->>D: Append entry 7, term 2, then fsync
    D-->>L: synced
    Note over L: Persisted(7): the leader counts itself
    L->>F: AppendEntries(prev 6, entry 7)
    F->>F: check, append, fsync
    F-->>L: success through 7
    Note over L: a majority holds 7: commit
    L->>A: entry 7
    A->>A: apply to the map
    A-->>S: result
    S-->>C: OK
    L->>F: the next message carries commit index 7
    F->>F: apply entry 7
```

The code: [`Server.write`](../internal/server/kv.go), [`Node.Propose`](../internal/node/node.go), [`loop.gather`](../internal/node/loop.go), [`Core.onPropose`](../internal/raft/replication.go), [`logStore.Append`](../internal/wal/log.go), [`Core.onPersisted`](../internal/raft/replication.go), [`Core.onAppendRequest`](../internal/raft/replication.go), [`Core.advanceCommit`](../internal/raft/replication.go), [`Applier.Apply`](../internal/node/applier.go), [`waiters.applied`](../internal/node/waiters.go).

### A linearizable read

A read writes nothing. But the leader must know that it still leads, and that it has applied everything that was confirmed before the read.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server (leader)
    participant L as Loop and core (leader)
    participant F as Follower
    participant A as Applier (leader)
    C->>S: Get(key)
    S->>L: Barrier
    Note over L: has an entry of this term committed? If not, wait
    Note over L: read index = commit index, 7. Next round, 12
    L->>F: heartbeat, round 12
    F-->>L: answer, round 12
    Note over L: a majority recognised this leader after the read arrived
    L-->>S: confirmed at index 7
    S->>A: wait until index 7 is applied
    A-->>S: applied
    S->>S: read the map
    S-->>C: value
```

The code: [`Server.prepareRead`](../internal/server/kv.go), [`Node.Barrier`](../internal/node/node.go), [`Core.onRead`](../internal/raft/read.go), [`Core.queueRead`](../internal/raft/read.go), [`Core.confirmedRound`](../internal/raft/read.go), [`appliedIndex.wait`](../internal/node/waiters.go).

### Failover

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Node 1 (leader, term 1)
    participant B as Node 2
    participant N as Node 3
    A->>B: heartbeats
    A->>N: heartbeats
    Note over A: crashes
    C->>A: Put
    Note over C: no answer, tries the other nodes
    Note over N: 500 to 1000 ms without a leader
    N->>B: PreVote for term 2, last entry (7, term 1)
    B-->>N: yes, I hear no leader either
    Note over N: term 2, votes for itself, syncs both
    N->>B: RequestVote for term 2
    B->>B: sync the vote
    B-->>N: granted
    Note over N: leader of term 2
    N->>B: heartbeat, then an empty entry of term 2
    B-->>N: success
    Note over N: committed: the entries of term 1 are committed with it
    C->>N: Put, same session and sequence
    N-->>C: OK
    Note over A: returns as a follower and gets what it missed
```

The code: [`Core.tick`](../internal/raft/election.go), [`Core.startPreVote`](../internal/raft/election.go), [`Core.startElection`](../internal/raft/election.go), [`Core.onVoteRequest`](../internal/raft/election.go), [`Core.becomeLeader`](../internal/raft/election.go), and the client's [`try`](../pkg/client/client.go).

### Recovery

```mermaid
sequenceDiagram
    participant M as panchd
    participant O as OpenStorage
    participant D as Data directory
    participant K as State machine
    participant R as Core
    M->>O: open
    O->>D: take the lock, check IDENTITY
    O->>D: read meta (term and vote)
    O->>D: read and verify the newest snapshot
    O->>D: scan the log, check every frame
    alt the last frame is incomplete
        O->>D: move its bytes to quarantine/
    else a frame before a valid one is damaged
        O-->>M: refuse to start, change nothing
    end
    O->>D: write IDENTITY, meta, snapshot and last segment again, to new files
    O-->>M: storage
    M->>K: load the snapshot
    M->>R: New(term, vote, snapshot position, log)
    Note over R: follower, commit index = snapshot index
    Note over K: later entries are applied when a leader says that they are committed
```

The code: [`OpenStorage`](../internal/node/storage.go), [`recoverLog`](../internal/wal/recovery.go), [`invalidTail`](../internal/wal/recovery.go), [`logStore.renew`](../internal/wal/recovery.go), [`openStore`](../internal/snapshot/store.go), [`Node.restore`](../internal/node/node.go).

### Snapshot installation

A leader deletes old entries once a snapshot covers them. A follower that needs one of them gets the snapshot.

```mermaid
sequenceDiagram
    participant L as Leader core
    participant T as Transport (leader)
    participant U as Transport (follower)
    participant W as Loop and driver (follower)
    participant P as Applier (follower)
    Note over L: the follower needs entry 14, the log starts at 9003
    L->>T: SnapshotRequest(index 10002, term 3)
    T->>U: chunks of 256 KiB
    U->>U: write to a staged file, fsync, verify
    U->>W: request that names the staged file
    W->>W: rename it, sync the directory: now it is current
    W->>W: start a new log after 10002, delete the old one
    W->>P: load the snapshot
    W-->>L: success through 10002
    L->>T: AppendEntries from 10003
```

The code: [`Core.sendSnapshot`](../internal/raft/snapshot.go), [`peer.sendSnapshot`](../internal/transport/peer.go), [`GRPC.receive`](../internal/transport/serve.go), [`Core.onSnapshotRequest`](../internal/raft/snapshot.go), [`batch.install`](../internal/node/driver.go), [`store.Install`](../internal/snapshot/staging.go), [`logStore.Reset`](../internal/wal/log.go), [`Applier.restore`](../internal/node/applier.go).

## Raft core

`internal/raft` is a pure state machine: `Step(event)` changes memory and returns effects. `internal/node.Driver` carries the effects out in the order given in the package documentation. The design follows the extended Raft paper by Ongaro and Ousterhout ("In Search of an Understandable Consensus Algorithm"). PreVote, CheckQuorum and ReadIndex follow Ongaro's dissertation.

| File | Holds |
|---|---|
| `core.go` | state, `New`, `Step`, `Status` |
| `log.go` | in-memory log, addressed from the point of compaction |
| `election.go` | ticks, timer, PreVote, RequestVote, CheckQuorum, role changes |
| `replication.go` | AppendEntries on both sides, progress per peer, commitment |
| `read.go` | ReadIndex rounds |
| `snapshot.go` | compaction, sending and installing snapshots |

Three properties hold by construction:

- `Step` derives `Meta`, `Commit` and `RoleChange` from the state before and after, so no path can change them silently.
- A request handler returns its response, so each request is answered exactly once.
- The core uses no maps outside `Config.Validate`, so map order cannot reach the output. `TestPurity` checks this and the list of imports.

### Figure 2, line by line

| Rule in Figure 2 | Function | Test |
|---|---|---|
| **State.** `currentTerm`, `votedFor` and log are persistent and updated before a reply | `Step` returns `Meta`, `TruncateFrom` and `Append` with the reply; the driver syncs first | `TestVoteRequest`, `TestRestartAfterVoting` |
| `commitIndex` starts at 0 (here: at the snapshot) | `New` | `TestRestartExposesNothing` |
| `lastApplied`, and applying entries up to `commitIndex` | outside the core, in `node.Applier` | not in this package |
| `nextIndex` starts at last index + 1, `matchIndex` at 0 | `becomeLeader` | `TestNewLeaderAppendsNoOp` |
| **AppendEntries 1.** Refuse a stale term | `onAppendRequest` | `TestStaleRequestsAreAnsweredWithTheCurrentTerm` |
| 2\. Refuse if the log has no matching entry at `prevLogIndex` | `onAppendRequest` | `TestAppendRequest` |
| 3\. On a conflict, delete that entry and all after it | `onAppendRequest`, `truncateFrom` | `TestAppendRequest`, `TestDelayedShorterAppend` |
| 4\. Append only what is missing | `onAppendRequest` | `TestAppendRequest` |
| 5\. `commitIndex = min(leaderCommit, last new entry)`, never lower | `onAppendRequest` | `TestAppendRequest`, `TestDelayedShorterAppend` |
| **RequestVote 1.** Refuse a stale term | `onVoteRequest` | `TestVoteRequest`, `TestStaleRequestsAreAnsweredWithTheCurrentTerm` |
| 2\. Vote once per term, only for an up-to-date log | `onVoteRequest`, `upToDate` | `TestVoteRequest`, `TestVoteUsesSnapshotPosition` |
| **All servers.** A higher term makes the node a follower | `becomeFollower` | `TestHigherTerm` |
| **Followers.** Election after a timeout without a leader's message or a granted vote | `tick`, `resetElectionTimer` | `TestTimerReset`, `TestStaleCandidate` |
| **Candidates.** New term, vote for itself, new timer, ask everybody | `startElection` | `TestElectionHappyPath` |
| Majority of votes makes a leader | `onVoteResponse`, `votes` | `TestDuplicateVotesCountOnce` |
| An append from the new leader makes a follower | `followLeader` | `TestCandidateFollowsLeaderOfItsTerm` |
| A timeout starts another attempt | `tick`, `startPreVote` | `TestSplitVote` |
| **Leaders.** Heartbeats on election and while idle | `becomeLeader`, `leaderTick` | `TestElectionHappyPath`, `TestHeartbeatInterval` |
| Append a client command to the log; answer after it is applied | `onPropose`; the answer is up to the runtime | `TestPropose` |
| Send entries from `nextIndex` | `replicate`, `sendAppend` | `TestOneBatchInFlight`, `TestBatchLimits` |
| Success raises `matchIndex` and `nextIndex` | `matched` | `TestOneBatchInFlight`, `TestStaleFailures` |
| A mismatch lowers `nextIndex` and retries | `nextAfterConflict` | `TestConflictSkipsTerms`, `TestFigure7` |
| Commit N if a majority holds it and its term is the current one | `advanceCommit` | `TestFigure8`, `TestCommitOnlyInTheCurrentTerm` |

Differences from the figure, all required by SPEC section 5: a timeout starts a PreVote round before a real election; the leader counts itself only after its own sync; a mismatch skips a whole term; and the InstallSnapshot chunks of Figure 13 are handled by the transport, so the core sees one message.

### Rules beyond Figure 2

| Rule | Function | Test |
|---|---|---|
| PreVote changes nothing on the receiver, and is refused while a leader is live or by a leader | `onPreVoteRequest` | `TestPreVoteRequest` |
| A node that hears nobody does not raise its term | `startPreVote` | `TestOneWayLinks`, `TestElectionHappyPath` |
| Votes and PreVotes of another round, term or role do not count | `onPreVoteResponse`, `onVoteResponse` | `TestDelayedVoteReplies` |
| A leader without a quorum steps down | `leaderTick` | `TestCheckQuorum`, `TestOneWayLinks` |
| Two leaders in one term, or a change at or below the commit index, is fatal | `followLeader`, `truncateFrom`, `onAppendRequest` | `TestTwoLeadersInOneTermIsFatal`, `TestConflictBelowCommitIsFatal` |
| A new leader appends a no-op | `becomeLeader` | `TestNewLeaderAppendsNoOp` |
| A stale failure does not lower `next`, and `next` stays above `match` | `onAppendResponse`, `nextAfterConflict` | `TestStaleFailures` |
| One request with entries per peer; after a failure, retry at the next heartbeat | `replicate`, `onSendFailed` | `TestOneBatchInFlight`, `TestSendFailed` |
| The leader sends and counts only entries it has synced | `replicate`, `advanceCommit` | `TestLeaderSendsOnlyPersistedEntries`, `TestLeaderCountsItselfOnlyAfterItsSync` |
| `Persisted` counts only while the log still holds that entry | `onPersisted` | `TestPersistedOfAReplacedEntryIsIgnored` |
| A read needs a round sent after it arrived | `queueRead`, `advanceReads`, `confirmedRound` | `TestReadNeedsARound`, `TestRoundAlreadySentConfirmsNothing` |
| Reads wait for the first commit of the term | `committedInTerm`, `releaseWaitingReads` | `TestReadWaitsForTheNoOp` |
| A mismatch still confirms a round | `onAppendResponse` | `TestMismatchConfirmsARound` |
| A reply to a request of an earlier term changes nothing, unless its own term is higher | `answersThisLeader` | `TestRefusedOldAppendConfirmsNothing`, `TestRefusedOldSnapshotChangesNothing`, `TestRepliesToOldRequestsAreIgnored` |
| Pending reads fail with leadership, and are bounded | `failAllReads`, `onRead` | `TestReadsFailWithLeadership`, `TestIsolatedLeaderServesNoRead`, `TestReadQueueIsBounded` |
| Compaction keeps a tail, and needs a committed snapshot | `onSnapshotTaken` | `TestSnapshotTaken` |
| A snapshot at or below the commit index is ignored; otherwise the suffix stays only if the logs match | `onSnapshotRequest` | `TestInstallSnapshot` |
| An append that starts below the snapshot is trimmed | `onAppendRequest` | `TestAppendBelowSnapshot` |
| A peer that needs a compacted entry gets one snapshot transfer at a time | `replicate`, `sendSnapshot` | `TestSnapshotMode`, `TestSnapshotTransferFails` |

`TestRandomNetwork` also runs clusters of 1, 3 and 5 cores under seeded faults, and checks election safety, log matching, leader completeness, state-machine safety and read freshness. It simulates the effects of the driver, not files; the simulator of SPEC section 13 covers those.

## Runtime

`internal/node` runs the synchronous `Driver` and `Applier` in goroutines. The ordering rules stay in those two, which the simulator tests. The goroutines only move work between them.

```text
 clients ──► proposals, reads ─┐                    ┌─► requests to peers
 peers ────► messages ─────────┼─► event loop ──────┤
 ticker ───► tick ─────────────┘   (Driver: sync)   └─► apply queue ─► applier ─► waiters, readers
                                                                          │
                                                                          └─► snapshot worker (one at a time)
```

| File | Holds |
|---|---|
| `node.go` | `Open`, `Start`, `Stop`, `Propose`, `Barrier`, `Status` |
| `loop.go` | the event loop, group commit, handlers for the transport |
| `apply_loop.go` | the queue to the applier, the snapshot worker |
| `waiters.go` | pending proposals, the applied index that readers wait for |
| `observe.go`, `metrics.go` | timing of appends and syncs, the metrics interface |

**A write.** `Propose` takes one of the `pending_proposals` slots and as many of the `pending_bytes` as its command has, or fails with `OVERLOADED`. It keeps both until the outcome is known, also if the client has left. The loop collects everything that is waiting into one batch, and the driver syncs it once. The waiter is registered under its index and term before the batch is applied. If the applier reaches that index with the same term, the caller gets the stored result. With another term, the proposal was replaced (`PROPOSAL_DROPPED`). If leadership is lost first, the outcome is `OUTCOME_UNKNOWN`.

**A linearizable read.** `Barrier` gets a read index from the core, which needs a quorum round that started after the read, and then waits until the applier has reached that index. It holds a slot from the start to the end, so that a slow applier cannot collect reads without bound. If the node loses its leadership while a confirmed read waits for the applier, the read may finish. Only then does the handler read the map. In `log` mode the read commits a `BARRIER` entry instead.

**Shutdown.** New work is refused, the loop stops, the waiters are ended, the transport closes, the applier and the snapshot worker end, and the storage is closed last. A write that was never proposed ends as `SHUTTING_DOWN`, any other as `OUTCOME_UNKNOWN`. A fatal error takes the same path, and `cmd/panchd` ends the process with exit code 1. The first error counts, also if it comes from a sync that was under way when the shutdown began.

**A snapshot on request.** One snapshot is saved at a time. Callers that arrive meanwhile share the next one, whose image is made after they asked.

| Property | Test |
|---|---|
| A read waits for a slow applier | `TestReadWaitsForTheApplier` (node) |
| Pending proposals and a follower's backlog are bounded | `TestPendingProposalsAreBounded`, `TestFollowerBacklog` (node) |
| Stopping during writes, snapshots and elections neither hangs nor leaks | `TestShutdownRaces` (node), `TestStopUnderLoad` (server) |
| A node that does not lead refuses at once, also while it waits for its disk | `TestFollowerRefusesDuringASlowSync` (node) |
| Pending proposals are bounded by bytes, and reads until they end | `TestPendingBytesAreBounded`, `TestWaitingReadsAreBounded` (node) |
| A failed sync stops the node | `TestFailedSyncStopsTheNode` (node) |
| A storage error after the start of a shutdown is still reported | `TestLateStorageErrorIsReported` (node), `TestExitCodeOfALateStorageError` (panchd) |
| Snapshot calls share the next snapshot, which covers what was applied when they began | `TestSnapshotCallersShareTheNext` (node) |
| A confirmed read that outlives the leadership never sees a state older than its index | `TestConfirmedReadAfterStepDown` (node) |
| Compaction frees the log that was read at the start | `TestStartupLogIsReleased` (node) |
| A snapshot above the incoming limit is reported | `TestSnapshotAboveTheIncomingLimit` (node) |

## Storage

Everything durable is in one directory. SPEC section 6 has the full format.

| File | Content | How it changes |
|---|---|---|
| `IDENTITY` | cluster, node, format version | written at the start |
| `meta` | term and vote, 24 bytes | replaced as a whole: new file, fsync, rename, fsync of the directory ([`disk.replace`](../internal/wal/meta.go)) |
| `wal/<sequence>-<first index>.seg` | log entries in frames, one frame for each fsync | only appended to, up to 16 MiB; a conflict cuts the end off |
| `snap/<index>-<term>.snap` | all keys, values and sessions at one index | written once, verified, then renamed |
| `quarantine/` | incomplete ends of the log | for a person to look at |
| `LOCK` | nothing | held while the process runs |

The Raft log is the only write-ahead log. The map is in memory and is rebuilt from the snapshot and the log. Each frame has two checksums, one for the header and one for the payload ([`encodeFrame`](../internal/wal/format.go)).

After 10,000 applied entries or 64 MiB, a node saves a snapshot and drops the entries behind it, except for the last 1,000 ([`onSnapshotTaken`](../internal/raft/snapshot.go)). Whole segments are deleted, so the log on disk can start earlier than the log in memory.

## Recovery

`node.OpenStorage` recovers a data directory, in production and in the simulator. It trusts nothing that it finds to be durable: a failed sync leaves data that can be read but is never written. So it writes the identity, the metadata, the newest snapshot and the last segment again, each to a new file that replaces the old one.

A frame is valid only in its segment and at its offset, because the checksum of its header covers both. So recovery can tell a torn write from damage before a synced frame, whatever bytes a client has stored.

| Property | Test |
|---|---|
| What a node starts with survives a power loss right after the start, whichever call failed before | `TestRecoveredStateIsDurable`, `TestInitializedNodeIsDurable` (node) |
| The name of a new segment and of `meta` is durable before the node acts on it | `TestSegmentName`, `TestMetaName` (node) |
| A copy of a frame in a torn value is no frame, and damage before a synced frame is corruption | `TestEmbeddedFrame`, `TestDamageBeforeASyncedFrame` (wal) |
| Recovery reads the log a bounded number of times | `TestRecoveryReadsAreLinear` (wal) |
| Another format version is refused as such, and nothing changes | `TestOlderVersion` (wal), `TestOlderFormat` (node) |
| A log without segments or with a gap is refused; a missing last segment is not noticed | `TestMissingSegments` (node) |
| A segment that comes back is deleted behind the snapshot, and refused after a truncation | `TestReturnedSegmentBehindTheSnapshot`, `TestReturnedSegmentAfterTruncation` (node) |
| A snapshot that fails its check never gets a final name | `TestReadBackFailure` (node) |

## Peer transport

`internal/transport` has one sender goroutine per peer. It takes requests from a bounded queue and starts up to 16 calls. Each request ends once: with a response, or with `SendFailed` for a full queue, a fault, a deadline, a missing snapshot or shutdown. Snapshots go through a client stream in chunks of 256 KiB. The receiver writes, syncs and verifies a staged file before the core hears of it.

Before a message reaches the core, the transport checks cluster, sender and addressee, that entries are contiguous and fit into the log, and that no term or index is above 2^62. A reply must also repeat the fields of its request, such as the sequence, the entry count and the read round. The core treats a malformed message as a fatal error, so a refused reply ends the request with `SendFailed` instead. `TestMalformedPeerReplies` shows it with real processes. Warnings about refused messages are limited, one of a kind for each peer in 10 seconds. Faults are applied in the same place for requests, chunks and replies. `TestEveryFieldCrossesTheWire` sends every message with every field set, which catches a field that the mapping forgets.

## Client services and library

A server bounds the memory of a request before it is decoded. The receive limit is the largest request that the configured limits allow. A codec counts the operations of a batch in the encoded bytes, because an empty one takes 2 bytes there and about a hundred times as much when it is decoded. Few large requests are decoded at the same time, and each connection has a limited number of streams and small headers. The number of connections is not limited, so clients that open many of them can still use much memory. `TestWorstRequestsAtOnce` measures 64 requests at once.

The handlers in `internal/server` check limits, encode a command and propose it. They never look at the state to decide a write; in particular, CAS is compared at apply time (`TestCompetingCompareAndSwap`). Both linearizable read modes pass the same table of tests.

`pkg/client` checks the size of a request, and the number of operations of a batch, before it sends anything. No node would read a larger one, and the client could not tell that from a lost request. For a cluster with other limits, set `MaxBatchOps` and `MaxRequestBytes`.

`pkg/client` keeps a pool of sessions with one outstanding write each. All attempts of a write use the same session and sequence. The outcome depends on all attempts, not on the last one:

| Attempts so far | Final failure | Result |
|---|---|---|
| each refused by PanchDB with a definite reason | invalid | `ErrInvalid` |
| | overloaded | `ErrOverloaded` |
| | no leader until the deadline | `ErrUnavailable` |
| | session expired | a new session, and the write starts over |
| one ended without such a reason, or with `OUTCOME_UNKNOWN` | any | `ErrUncertain` |

A write that is retried within a live session takes effect at most once.

## Metrics

`internal/node` measures through the interface `node.Metrics` and does not know Prometheus. `metrics.Node` implements it, and `cmd/panchd` serves the registry at `/metrics` on `metrics_listen`. Prometheus reads it once per second, and Grafana shows one dashboard for the cluster. The names, and what is easy to misread about them, are in [deployments/README.md](../deployments/README.md).

| Property | Test |
|---|---|
| No method of the KV service and no error reason is counted as `other`, an unknown outcome of a write is `uncertain`, not `failed`, and "not the leader" is `redirected` | `TestNoRealOutcomeIsCountedAsOther` (server) |
| Request counters start at zero, so that a rate includes the first second of a new leader | `TestRequestCountersStartAtZero` (metrics) |
| The lag of a peer is not reported until the peer has confirmed a position to this leader | `TestLagIsUnknownUntilThePeerConfirmsAPosition` (node) |
| No label takes a value from outside | `TestNamesAndLabels` (metrics) |
| A torn tail of 0 bytes is counted | `TestEmptyTornTailIsReported` (node) |

## Deployment

There are two ways to run a cluster on one machine. Both give the same ports: for node i, clients use `800i` and metrics are at `900i`.

| | Native | Compose |
|---|---|---|
| Start | `make up` | `make up MODE=compose` |
| Processes | started by [cluster.py](../scripts/cluster.py) | one container for each node, from [compose.yaml](../compose.yaml) |
| Data | `.data/native-3/node1` and so on | one volume for each node |
| First start | `--init` once; a missing directory is refused later | `--init-if-empty`, for disposable data only ([why](CONSISTENCY_AND_FAILURE_MODEL.md#--init-if-empty-hides-a-lost-disk)) |
| Monitoring | needs `prometheus` and `grafana` on the machine | comes with the images |

The image is built from scratch and holds only the binaries. The process runs as a user without rights ([Dockerfile](../Dockerfile)). The topology files are generated by [topology.py](../scripts/topology.py), so three and five nodes cannot drift apart. All published ports are bound to 127.0.0.1.

## Tests with real processes

`make e2e` builds `panchd` and `panchctl` and runs `tests/integration`: restarts and failover under load, an isolated leader that is frozen while it is replaced, a follower that needs a snapshot, a lost reply, linearizability under random faults, and the memory budget. The raw measurement behind the memory limit is in `tests/integration/results/memory.txt`.

`make soak` runs `TestSoak` for `BUDGET` (default 30 minutes): mixed load with kills, restarts, freezes, partitions, lossy links and frequent snapshots. The history is checked in windows of a second or two. Each window uses keys that nobody has written before, so it can be checked alone. An inconclusive window fails the run. At the end every node takes a snapshot at the same index, and the files must be equal byte by byte, which covers values, sessions and stored results. Then all nodes are killed, restarted and compared again. Node 1 is never restarted, so a leak would show in its memory and goroutines, which are recorded every 10 seconds in `tests/integration/results/soak.csv`.

In the recorded run, the memory of node 1 rises and falls with the retained log, which the node keeps in memory until a snapshot lets it compact. It does not follow the time: over the 180 samples of node 1 in `soak.csv`, the correlation of the heap is 0.83 with the log size and 0.00 with the time. The number of goroutines stays level. The number of keys grows during the run, because every window writes new ones. The run cannot exclude a leak so slow that 30 minutes do not show it.

These tests use `kill -9`, which does not test a power loss: the page cache survives it. Only the simulator drops data that was not synced. The random runs are not a schedule that replays exactly. A seed fixes the calls and faults, not how the processes interleave.
