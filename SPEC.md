# PanchDB: implementation specification

Status: binding for all agents. Section 18 lists where it differs from the first plan of the project. Design rationale is in `docs/DESIGN_DECISIONS.md`.

The project is PanchDB, with the binaries `panchd`, `panchctl` and `panchbench`.

## 1. Product in one paragraph

A persistent, replicated key-value database in Go. A fixed cluster of 1, 3 or 5 nodes runs our own Raft implementation over gRPC. Writes are acknowledged only after they are durable on a majority, committed and applied. Default reads are linearizable. Any minority of nodes can crash without losing acknowledged writes or stopping service. Educational, not production-grade.

## 2. Non-negotiable rules

1. No consensus library and no storage engine library: no HashiCorp Raft, etcd Raft, Dragonboat, Bolt, Badger, Pebble, Redis or similar. Do not read or copy another Raft key-value store's source. The Raft paper, Ongaro's dissertation and course notes are fine, with attribution.
2. `internal/raft` is a pure deterministic library: no goroutines, locks, channels, I/O, logging, wall clock or global randomness. Map iteration order must never affect its output.
3. Nothing that depends on a disk write leaves the node before that write is synced.
4. A failed write or fsync on consensus state stops the process. Never retry fsync.
5. Anything that affects state-machine output is in the log entry or is a compile-time constant. It is never per-node configuration, a clock or a random number.
6. No fabricated numbers. No claim of "proven", "exactly-once" or "production-ready".
7. No functional scope is dropped without the owner's approval.

## 3. Scope

**Core:** PUT, GET, DELETE; custom Raft; durable log and metadata; linearizable reads; failover; recovery; partitions; client library; CLI; metrics; fault injection; benchmarks.

**Extensions in scope:** snapshots, log compaction and InstallSnapshot; client sessions with request deduplication; compare-and-swap; atomic batches; prefix scans; PreVote and CheckQuorum.

**Out of scope:** TTL, dynamic membership, TLS and auth, disk-backed engines, sharding, multi-key transactions beyond atomic batches, leader leases, a custom web UI.

## 4. Layout and ownership boundaries

```text
cmd/panchd/  cmd/panchctl/  cmd/panchbench/
proto/                    .proto files; generated Go code is committed under internal/pb
internal/raft/            pure consensus core
internal/wal/             segmented log, metadata file
internal/snapshot/        snapshot file format and store
internal/vfs/             small filesystem interface, OS implementation, crash-simulating memory implementation
internal/kv/              state machine, command codec, sessions
internal/node/            driver (executes effects), event loop, applier, waiters
internal/transport/       gRPC peer transport, fault-injection wrapper
internal/server/          client-facing gRPC services, status, admin
internal/config/  internal/metrics/
pkg/client/               public client library
tests/sim/                deterministic cluster simulator and invariant checkers
tests/linear/             history recorder, Porcupine model
tests/integration/        real processes, kill -9, partitions
tests/mutations/          patch files that each break one rule, plus a runner
benchmarks/               scripts, raw results, plots; etcd comparison in its own Go module
deployments/              Prometheus and Grafana provisioning
scripts/demo/             one script per demonstration
```

Direct dependencies: grpc, protobuf, prometheus/client_golang, cobra, a YAML library. Test only: porcupine, goleak. Anything else needs a line in DESIGN_DECISIONS. Use the current stable Go release (1.27 series when this was written) and pin exact versions in `go.mod`.

## 5. Consensus core

### 5.1 Shape

```go
func New(cfg Config, r Restored) *Core
func (c *Core) Step(ev Event) Effects
```

`Config`: node ID, peer IDs, election ticks (min, max), heartbeat ticks, batch limits, the snapshot tail length, and an injected seeded random source.
`Restored`: metadata, snapshot index and term, the index and term just before the first log entry, log entries. The log on disk drops whole segments and keeps a tail, so it usually starts before the snapshot index. The commit index still starts at the snapshot index.

| Event | Meaning |
|---|---|
| `Tick` | one logical clock step |
| `Recv{From, Call, Msg}` | a peer request or response arrived; a snapshot arrives as an InstallSnapshot request naming a staged file (section 7) |
| `SendFailed{To, Seq}` | a peer call failed or timed out |
| `Propose{ID, Data}` | client command |
| `Read{ID}` | linearizable read request |
| `Persisted{Index, Term}` | log is durable through this entry |
| `SnapshotTaken{Index, Term}` | local snapshot is durable and verified; the core answers with `CompactTo` |

| Effect | Rule |
|---|---|
| `Meta` | persist term and vote |
| `Install`, `TruncateFrom`, `Append` | change the durable log, in this order |
| `Send{To, Call, Msg}` | release only after the effects above are synced |
| `Commit` | new commit index, for the applier |
| `Proposals` | accepted at (index, term), or rejected as not leader |
| `Reads` | ready at read index, or failed |
| `RoleChange` | for logs and metrics |
| `CompactTo` | the log may drop entries through this index; carry out after the log changes above are synced |

`Call` is an opaque token that the runtime gives each request it delivers. The core answers every request exactly once, in the same `Step`, with a `Send` that carries the same `Call`. `Call` is 0 for responses in `Recv` and for requests in `Send`. It never goes over the network. The echoed sequence number cannot replace it, because sequence numbers restart when a peer restarts.

The runtime ends every request it releases with a response or `SendFailed`, including requests it drops itself.

### 5.2 State

Persistent: `currentTerm`, `votedFor`, log. Volatile: role, known leader, `commitIndex`, election timer. Leader only, per peer: `nextIndex`, `matchIndex`, progress mode (probe, replicate, snapshot), one in-flight append with its sequence number, last contact tick, highest acknowledged read round.

`commitIndex` is not persisted. After a restart it starts at the snapshot index and advances only when a leader says so (or, in a one-node cluster, after that node's new no-op commits). This is how recovery avoids exposing uncommitted entries.

### 5.3 Elections

- Randomised timeout, redrawn each time the timer is reset.
- **Reset the timer only when** granting a real vote, accepting a message from the current term's leader, or starting an election. Never on a rejected or stale message.
- **PreVote first.** The prospective candidate asks with `term + 1` but changes no state. A peer grants it only if the proposed term is greater than its own, the candidate's log is up to date, and it has not heard from a live leader within the minimum election timeout. A leader always refuses. PreVote persists nothing.
- **RequestVote** follows Figure 2 of the paper exactly. The "recently heard from a leader" rule applies to PreVote only.
- Log freshness: compare last term, then last index. Snapshot index and term count when the log is empty.
- The vote is synced before the reply. The candidate syncs its new term and self-vote before sending requests.
- Votes are counted per peer in a set, so duplicates do not count twice. Responses from another term or role are ignored.
- Any message with a higher term makes the node a follower in that term, except a PreVote request or a granted PreVote response, whose term is hypothetical.
- **CheckQuorum:** a leader without contact from a majority within one maximum election timeout steps down.
- A new leader immediately appends a no-op in its term.

### 5.4 Replication

- One in-flight data append per peer, holding a batch (default at most 1 MiB or 1024 entries). Empty heartbeats may overlap it. Batching supplies throughput; a pipeline is a documented possible improvement.
- Receiver: reject a stale term; check `prevLogIndex` and `prevLogTerm`; walk the entries; **truncate only at the first real term conflict**; append only what is missing. A delayed shorter append must never shorten the log.
- `commitIndex = max(commitIndex, min(leaderCommit, prevLogIndex + len(entries)))`. Do not use the receiver's last log index.
- If `prevLogIndex` is below the receiver's snapshot index, the prefix through the snapshot is known to match. Trim it and continue.
- Truncating at or below `commitIndex` is a fatal assertion failure.
- Failure replies carry the conflict term and its first index, or the receiver's log end. The leader uses them to skip a whole term.
- AppendEntries and InstallSnapshot replies echo the request's term next to the responder's own. A higher own term makes the leader step down. After that check, the leader ignores a reply completely if the echoed term is not its current term: no read round, `matchIndex`, `nextIndex`, in-flight slot or CheckQuorum contact. The responder's own term is not enough, because it refuses a delayed request of an earlier term with the current one.
- Append responses also echo the request's sequence number, `prevLogIndex` and entry count.
  - Success: `matchIndex = max(matchIndex, prev + count)`.
  - Failure: ignore unless it answers the current in-flight probe and `prev > matchIndex`. `nextIndex` never drops to or below `matchIndex`.
- A peer that needs a compacted entry moves to snapshot mode.

### 5.5 Commitment

The leader counts itself only after `Persisted`. It finds the largest N where a majority has `matchIndex >= N` **and `term(N) == currentTerm`**. Older entries commit only through a later current-term entry.

### 5.6 Linearizable reads (ReadIndex)

1. If the leader has not committed an entry in its own term, the read waits. The queue is bounded.
2. Record `readIndex = commitIndex` and assign the read to the **next** heartbeat round. A round that has already been sent cannot confirm it.
3. The read is confirmed when a majority, including self, answers that round or a later one in the same term. A log-mismatch rejection of a request of the same term still counts, also from a peer with an empty log, because it recognises the leader. A refusal of a request of an earlier term never counts (section 5.4).
4. Wait until the local applied index is at least `readIndex`, then read the state machine.
5. On loss of leadership, every read that is not confirmed yet fails. A failed read is always safe to retry. A confirmed read may finish, although the node is a follower by then: the majority answered after the read had arrived, so `readIndex` covers every write acknowledged before it. Step 4 still holds for it.

Reads that arrive together share one round. A read counts against the bound from its admission until it finishes or is cancelled, so also while it waits for the applier.

Read modes:

| Mode | Guarantee | Mechanism |
|---|---|---|
| `linearizable` (default) | linearizable | ReadIndex |
| `log` | linearizable | a barrier entry through the log; build it first, keep it for comparison |
| `stale` | none beyond the local applied prefix | any node; reply sets `stale=true` and gives the applied index |

No clock-based leases.

## 6. Durable storage

### 6.1 Files

```text
data/
  IDENTITY                       format version of the directory, cluster ID, node ID
  LOCK                           flock; a second process refuses to start
  meta                           term, vote, CRC
  wal/<seq>-<firstIndex>.seg
  snap/<index>-<term>.snap
  quarantine/                    discarded torn tails, kept for inspection
```

`panchd` refuses an empty data directory unless started with `--init`. Compose uses `--init-if-empty`, and the risk is documented (section 6.6).

### 6.2 Metadata

Written only when term or vote changes: write `meta.tmp`, fsync it, rename over `meta`, fsync the directory. A bad CRC in `meta` is corruption, so the node refuses to start. Each start writes the file again (section 6.5). When one step changes both metadata and log, metadata is synced first.

### 6.3 Log format

- Segment header: magic, format version, segment sequence, `prevIndex`, `prevTerm`, header CRC.
- The format version is 2. A directory or a segment of another version is refused with a message that names both versions. It is not taken for corruption, nothing is changed, and there is no migration.
- **One frame per fsync.** Frame header: magic, payload length, first index, entry count, payload CRC32C, header CRC32C. The header CRC also covers the segment sequence and the offset of the frame in the file. They are not stored. So a frame is valid only at its own place, and a copy of it inside a value is not a frame. Payload: length-prefixed entries, each with index, term, type and data.
- The next frame is written only after the previous frame's fsync succeeded.
- A frame payload holds at most 16 MiB, a constant of the format. A larger batch is split into several frames, each synced before the next is written, and nothing of the batch is released before the last sync. A crash may keep a prefix of it.
- An initialised directory always has at least one segment. Initialisation creates the first one before `IDENTITY`.
- Rotate at 16 MiB. Finish and sync the old segment, then create the new one. In every new segment, write and fsync the header, then fsync the directory, before the first frame is written.
- Length fields are bounded before any allocation.
- The Raft log is the only write-ahead log. An in-memory index holds uncompacted entries.

### 6.4 Truncation

Delete whole later segments from newest to oldest, and fsync the directory after each deletion. The first segment stays, if need be without entries. Then truncate the boundary segment and fsync it. A crash at any point leaves a valid prefix.

If the cut falls inside a frame that holds several entries, the segment is not shortened in place, because that would mean rewriting a synced frame. Write the header and the entries to keep to a temporary file, with one fsync per frame, rename it over the segment, and fsync the directory. A crash leaves either the old segment or the new one.

One directory fsync after several deletions is not enough: unsynced deletions may survive a crash in any combination and leave a gap. The same rule applies when the whole log is discarded (newest to oldest) and when it is compacted (oldest to newest). When it is discarded, the new segment is created first, with the next sequence number, and then the old ones are deleted.

### 6.5 Recovery

**Nothing found at a start is known to be durable.** The last fsync of the process before may have failed. The data is then readable, but the kernel can have marked it clean, and a second fsync reports success without writing it. The same holds for names and the fsync of a directory. So recovery never fsyncs what it found. It writes `IDENTITY`, `meta`, the newest snapshot and the accepted content of the last segment to new files: temporary file, fsync, rename, fsync the directory. Older segments and snapshots need no copy, because nothing is written after a failed fsync. Copying the snapshot takes time and free space in proportion to its size.

1. Take the lock, check identity, read `meta`, and remove `*.tmp`.
2. Load and verify the newest snapshot, if any.
3. No segment at all is corruption: refuse to start. Otherwise scan the segments in order. Check continuity of sequence, index, `prevIndex` and `prevTerm`. Where a segment does not continue the one before:
   - **It starts at or before the snapshot index:** the segments before it are leftovers of an unfinished compaction or discard. Delete them once all checks are done.
   - **Otherwise:** corruption. Refuse to start.

   On an invalid segment header:
   - **Last segment but not the only one, and no valid frame exists anywhere in the file:** treat it as an unfinished creation. Copy the file to `quarantine/`, log a warning, increment a metric, delete it, fsync the directory.
   - **Any other case:** corruption. Refuse to start.
4. On an invalid frame:
   - **Any valid frame exists after it:** corruption. The bad frame must have been synced. Refuse to start. Valid means valid at its own place (section 6.3), so bytes within the torn frame do not count. The search reads the rest of the file about once.
   - **Not in the last segment:** corruption. Refuse to start. A segment before an unfinished one does not count as the last segment.
   - **It is the final frame:** treat it as a torn write. Copy the bytes to `quarantine/`, log a warning, increment a metric, and leave them out of the new last segment.
5. Compare the log with the snapshot's (index, term). The log matches if it holds that entry, or if its first segment starts right after it with an equal `prevIndex` and `prevTerm`. If it does not match and the log ends before the snapshot index or has a different term there, discard the log and start from the snapshot. This is the state left by a crash during snapshot installation. A log that starts after `snapshot index + 1` is a gap: go to step 6.
6. If neither the snapshot nor the log covers a needed prefix, refuse to start.

Recovery checks the snapshot and every segment before it changes the log or deletes a segment. If anything is corrupt, it refuses to start and leaves all segments as they were.

**Residual risks, to be documented:**

- Bit rot in the final synced frame looks the same as a torn write. The bytes are quarantined and the event is loud, but that node may drop an entry it had acknowledged.
- A missing last segment is not detected, because nothing records which segment is the newest. A missing segment in the middle, or a log without any segment, is.
- A CRC is no signature. Somebody who can predict the segment and the offset at which a value will be stored can forge a frame in it. If that write is then torn, the node refuses to start. It never accepts the forged frame as an entry.

### 6.6 Failure model

Covered: process crash, `kill -9`, OS crash or power loss when the disk honours fsync, minority node loss, message loss, delay, duplication and reordering.

Not covered: Byzantine nodes, disks that lie about fsync, loss of a majority's disks, silent memory corruption.

**Replacing a wiped node under its old ID is unsafe.** It has forgotten its vote and its acknowledged entries. A safe replacement needs a membership change, which is out of scope. The documentation must say this plainly, and no command may suggest wiping one node as a repair.

`kill -9` tests do not test power loss, because the page cache survives. Power loss is tested only in simulation, with the memory filesystem that drops unsynced data. State this wherever durability evidence is described.

Two cases need a failed fsync of a directory, then a restart of the process, and then a power loss. Neither has a simple repair:

- **A removed segment comes back.** After a compaction or a discard, the snapshot covers it, and recovery deletes it. After a truncation it can contradict the segments written since. Recovery cannot tell this from corruption and refuses to start. The node loses nothing silently, but it stays down.
- **The data directory disappears.** The fsync of its parent failed when it was created. Its name cannot be made again as for a file, because it may be a mount point. The node then refuses the missing directory, or counts as wiped with `--init-if-empty`.

### 6.7 Sync modes

`always` is the default. `never` exists only for benchmarks, prints a warning at startup and is shown in status.

## 7. Snapshots

- Trigger after 10,000 applied entries or 64 MiB of log, both configurable per node, plus an admin command. Calls that arrive while a snapshot is being saved share the next one. It covers what was applied when each of them began.
- The applier makes a shallow copy of the map and sessions (values are immutable), so consensus is not blocked. A worker encodes and writes it.
- File: header with format version, last included index and term, sessions, sorted key-value pairs, whole-file CRC32C. Each session is stored with its last sequence, last-used index and stored result, exactly as computed at apply time.
- Write to a temporary file, fsync, **read back and verify**, rename, fsync the directory, and only then compact. A file that fails the check never gets its final name, so the older snapshot and the log stay usable. A damaged file that has a final name is corruption, and the node refuses to start. The core decides how far, and emits `CompactTo`. Keep a tail of 1,000 entries so slightly slow followers do not need a snapshot. Delete only whole segments.
- InstallSnapshot is a client-streaming RPC with bounded chunks. The receiver writes a temporary file, syncs and verifies it, then gives the core one `Recv` whose InstallSnapshot request names this staged file. If the core emits `Install`, the driver first makes the staged file the current snapshot, durably, and then changes the log. Otherwise the driver deletes the staged file.
- The core ignores a snapshot at or below its `commitIndex`. If the log contains the snapshot's last (index, term), it keeps the suffix. Otherwise it discards the whole log.
- An incoming snapshot has a size limit, by default 1 GiB. A larger one is refused with an error, before or while it is received, and the current snapshot, the log and the state stay as they are. The limit applies to received files only, so a cluster whose snapshots outgrow it cannot bring back a follower that needs one. **Set it (`snapshot.max_incoming_bytes`) above the expected data size on every node.** A node whose own snapshot exceeds its limit logs an error and counts it in a metric, but keeps the snapshot and goes on.
- State-machine replacement is atomic to readers. The follower acknowledges only after everything is durable.
- One snapshot transfer per peer at a time, with a deadline.

## 8. State machine

Commands: `BARRIER`, `REGISTER_SESSION`, `PUT`, `DELETE`, `CAS`, `BATCH`. State: a map from key to value, plus the session table. An `RWMutex` protects it: the applier writes, reads share. The leader's no-op is not a command: it is a log entry type that the core creates, and applying it only advances the applied index.

- PUT returns whether the key existed. DELETE of a missing key succeeds with `existed=false`.
- CAS expects either a specific value or absence. A mismatch is a successful, committed operation with `swapped=false` and one of three distinct cases: key absent, value returned, or value omitted because it is longer than 4 KiB. That limit is a compile-time constant used at apply time, and the case and value are part of the stored result, so a retry gets the same reply as the first attempt. The comparison happens at apply time. It compares values, so it does not detect an A-B-A change; document this.
- BATCH holds puts and deletes only, applied in order in one log entry. Readers see all or none of it.
- SCAN returns matching keys in byte order with a limit (default 100, maximum 1,000) and a `more` flag. A reply holds at most 2 MiB of keys plus values, a compile-time constant, but always at least one pair if any key matches. `more` is true when matching keys remain, whether the limit or the size stopped it. The next page passes the last key as the exclusive `start_after`. One call is consistent; a continuation is a new read. It is O(n log n) over the map; document this.
- Default limits: key 1 KiB, value 1 MiB, batch 128 operations and 1 MiB in total. The leader checks them before proposing. Apply does not check them again.

### Sessions

- `REGISTER_SESSION` commits an entry, and the session ID is that entry's index.
- Every write carries (session, sequence). A session has one outstanding write. The client library keeps a pool of sessions for concurrency.
- At apply time: same sequence returns the cached result; a lower one returns `STALE_REQUEST` without applying; a higher one applies, and gaps are allowed.
- An unknown session returns `SESSION_EXPIRED` and is not applied.
- At most 10,000 sessions, a **compile-time constant**. Evict the one with the lowest last-used log index.
- Guarantee to document: a write retried within a live session takes effect at most once. Never call it exactly-once.

## 9. Node runtime

- **One event-loop goroutine owns the core.** Everything else sends it events through bounded channels.
- **Driver:** a synchronous function that takes a batch of events, steps the core through them, executes the effects in the order of section 5.1, and returns what may now be released. The event loop and the simulator both use the same driver code.
- The loop drains waiting events and gives them to the driver as one batch. The driver merges adjacent appends into one frame and one fsync (group commit). Metadata, truncation or installation forces a flush first. All sends from the batch wait for its sync.
- After a stall, collapse missed ticks into one, so a slow fsync does not cause a burst of elections.
- **Applier goroutine:** applies in index order and completes waiters.
- **One sender goroutine per peer**, with bounded queues. Heartbeats may be dropped and replaced by newer ones.
- Waiters are keyed by index and term. If a different term is applied at that index, the proposal definitely did not commit there. On step-down, unresolved waiters return `OUTCOME_UNKNOWN`.
- At most `limits.pending_proposals` pending proposals, from 1 to 4,096 and by default 4,096, and at most `limits.pending_bytes` of commands in them, by default 64 MiB. Beyond either, return `RESOURCE_EXHAUSTED` before proposing. A configuration whose byte limit is below the largest possible entry is refused.
- Shutdown: stop accepting requests, fail waiters, stop the loop, close files, join every goroutine. goleak checks this. The first storage error is reported and gives a non-zero exit code, also if it happens after shutdown has begun or in the snapshot worker.

Defaults: tick 10 ms, heartbeat 50 ms, election timeout 500 to 1000 ms. Reject a configuration whose minimum election timeout is less than 5 heartbeats.

## 10. APIs

```text
RaftPeer: PreVote, RequestVote, AppendEntries, InstallSnapshot(stream)
KV:       RegisterSession, Put, Delete, CompareAndSwap, Batch, Get, Scan
Cluster:  Status, Members
Admin:    SetFault, ClearFaults, TriggerSnapshot
```

- Peer and client services listen on separate ports. Every peer request carries the cluster ID and sender ID, and mismatches are refused.
- The transport checks every peer message before the core sees it. A reply must repeat the sequence number of its request, and the reply to an append or a snapshot also its term and position, with the entry count and the read round. A term or index above 2^62 is refused, and so is an entry that is larger than the log accepts. A refused reply counts as `SendFailed`. A committed entry that does not decode still stops the node.
- A refused peer message is logged without any oversized content, and the same warning about the same peer at most once in 10 seconds. All senders that are not peers count as one.
- A server receives client messages up to the largest request that its limits allow, by default about 2 MiB, with at most 128 streams on each connection and 16 KiB of headers. It refuses a batch with too many operations before decoding them, and decodes at most 4 requests above 64 KiB at the same time. The number of connections is not limited.
- A status reply shows one state: applied <= commit <= last, and a role that belongs to its term.
- Admin fault calls work only with `fault_injection: true`. The server logs a warning when it is on.
- Client replies include node ID, term, applied index and leader hint.
- Listen addresses default to loopback. In Compose, ports are published on `127.0.0.1` only.
- The leader hint is a **node ID**. The client maps it to an address from its own endpoint list, because a container's internal address is not reachable from the host.

Config (YAML): cluster ID, node ID, data directory, listen and peer addresses, timings, snapshot thresholds and incoming limit, request limits, group-commit size, sync mode, metrics address, fault injection. Unknown fields are errors.

## 11. Client library and CLI

Each write has one of three outcomes:

| Outcome | Go API |
|---|---|
| Confirmed | `nil` error and a result |
| Definitely not applied | typed error such as `ErrInvalid`, `ErrOverloaded` |
| Unknown | `ErrUncertain`, wrapping the last cause |

- Retries reuse the same session and sequence, within the caller's deadline (default 5 s). Backoff is exponential with jitter, 25 ms to 400 ms.
- If a write was possibly sent and the deadline passes, or its session expired, return `ErrUncertain`. Never turn it into a plain failure.
- Before the first attempt, check the encoded size of every request, reads included, and the number of operations of a batch. A request above the limit is `ErrInvalid` and is never sent. The limits are options, which must match a cluster with other limits than the default ones.
- Follow the leader hint, otherwise rotate through endpoints.

CLI: `put`, `get`, `delete`, `cas`, `batch`, `scan`, `status`, `members`, `leader`, `snapshot`, `fault`. Options: `--endpoints`, `--timeout`, `--output text|json`, `--consistency linearizable|log|stale`, `--verbose`, and `--max-ops` for `batch`. Errors are one short sentence, and `--verbose` adds the full text with the details of gRPC. Exit codes: 0 success, 1 definite failure, 2 usage, 3 key not found or CAS mismatch, 4 uncertain, 5 cluster unavailable.

`status` queries every endpoint and labels each row as that node's own view. `panchbench` holds the load generator.

## 12. Observability

- Prometheus: role, term, commit, applied and last log index, elections started and won, leader changes, per-peer lag and failures, request counts and latency by operation and result, fsync and append latency, frame batch size, log bytes, snapshot size and duration, recovery duration, torn tails, keys, sessions, plus standard Go and process metrics. No keys or client IDs as labels.
- Structured `slog` logs for node start and shutdown, role and term changes, elections started, won and lost, failed replication, commit advancement, resolved log conflicts, recovery, and snapshots created and installed. Never log values. Heartbeats are debug only.
- Grafana dashboard provisioned from files, behind a Compose profile.

## 13. Simulator

- Single-threaded, virtual time, one seed. It runs the real core, driver, log, snapshot store and state machine. Only the network, clock and filesystem are simulated.
- Faults: drop, delay, duplicate and reorder messages; symmetric and one-way partitions; crash and restart; clock-rate differences; fsync errors; crash at every filesystem call.
- `vfs` memory filesystem on crash: unsynced data may be lost, partly kept or torn, and an unsynced rename, creation or deletion may be undone. Unsynced name changes survive in any combination, not only in the order they were made.
- After a failed fsync of a file or a directory, the changes stay visible or vanish, chosen by the seed. In both cases no later fsync makes them durable. Only writing the data or changing the name again does.
- Some faults aim at calls that are hit too rarely by chance: truncation, and file creation, write and rename during recovery. The activity report counts them.
- A node may refuse to start only in the truncation case of section 6.6, and only if the filesystem confirms that a removed segment came back. Every such refusal is counted. Any other one fails the run.
- A failure prints the seed and an event trace. `make sim SEED=n` replays it, and two runs of the same seed must produce the same trace hash.

Check after every event: election safety; leader append-only; log matching; leader completeness; state-machine safety; commit and applied index never go backwards in one run; every acknowledged write is in every later leader's log. After healing, the cluster must elect a leader, commit a new write and converge within a bounded virtual time.

Named scenarios are also required: paper Figures 7 and 8, split vote, stale candidate, delayed vote replies, delayed append failure after newer success, delayed shorter append, isolated leader read, restart after voting, snapshot during partition, crash during install, one-way link failure.

## 14. Other verification

- **Linearizability:** real processes, concurrent clients, random `kill -9`, restarts and partitions; check with Porcupine, partitioned by key. An uncertain write stays open until the end of the history. Failed reads are dropped. A checker timeout is **inconclusive**, never a pass. Batches and scans span keys, so check them with small unpartitioned histories.
- **Mutation catalogue:** each file in `tests/mutations/` breaks one rule. The suite must catch every one within a fixed seed budget, or the test is strengthened. Minimum set:
  1. commit an older-term entry by counting replicas
  2. skip the log freshness check
  3. reply to a vote before syncing
  4. skip the log fsync
  5. truncate on any overlap
  6. use the last log index in the commit formula
  7. count duplicate votes
  8. serve a read without a quorum round
  9. let an already-sent round confirm a read
  10. serve a read before the no-op commits
  11. let a stale failure lower `nextIndex`
  12. omit sessions from the snapshot
  13. compact before the snapshot is durable
  14. omit the directory fsync after rename
  15. count the leader before its own sync
  16. compare CAS before proposing
- **Fuzzing:** log, snapshot and command decoders.
- **Race detector** on everything. **goleak** in the node, transport and client packages.
- **Memory budget:** a test loads 100,000 keys of 100 bytes and fails above a limit set from the first honest measurement plus a margin.
- CI runs a short seed set, the real-process tests, and the image build with demo 1. A longer local run is recorded with its seed range and commit.
- **Soak:** `make soak` runs mixed load and faults on real processes for 30 minutes, checks linearizability in windows, and compares the state of all nodes at the end. An inconclusive window is not a pass.

`make check` = format, vet, lint, unit, race, short simulation. Until the simulator exists, `make check` prints that the simulation is not included, and `make sim` fails. `make e2e` = real processes. `make mutants`, `make sim-long`, `make soak`, `make bench`, `make demo-N`.

## 15. Benchmarks

- Closed-loop load generator in Go with fixed seeds, warm-up, measured window, and full latency histograms. Raw results go to `benchmarks/results/` with commit, environment and command.
- Matrix: 1, 3 and 5 nodes; read-only, write-only, 95/5 and 50/50; clients 1, 4, 16, 64; values 100 B, 1 KiB, 16 KiB. Full matrix for 3 nodes, a documented subset for the rest. Three trials each.
- Separate experiments: sync `always` against `never`; the three read modes; added network delay through fault injection; group-commit batch size; failover (at least 20 leader kills: detection, election, first successful write, uncertain requests); recovery against log size, with and without a snapshot; compaction disk usage.
- etcd comparison: same machine, three nodes, durable writes and linearizable reads on both sides, same generator through a small adapter. Requests go directly to the etcd leader, which must stay the leader for the whole run. The databases alternate trial by trial, each with a fresh cluster. Another etcd version than the pinned one is refused. Explain the results; do not aim to win.
- Every data directory must be on a disk. The scripts and load generators refuse tmpfs, where a sync is not durable, and record the filesystem of each directory.
- Report the latency of reads and of writes separately.
- State the main limitations in every report: all nodes share one laptop, one SSD and no real network; the load is closed-loop, which hides how long requests at a fixed rate would wait during a stall; and recovery reads a warm page cache.

## 16. Deployment

Multi-stage image, non-root user, distroless or similar. Compose: three nodes, named volumes, health checks, `monitoring` profile. A second file for five nodes. Native scripts do the same without Docker. The reset command names the volumes it will delete and asks for confirmation.

Demo scripts 1 to 8 show: basic operation, leader failover, follower recovery, a network partition, recovery of the whole cluster from disk, a concurrent workload with a linearizability check, snapshot recovery, and the dashboard during a failure. Each asserts its result and exits non-zero if the behaviour is wrong.

## 17. Done means

`make check`, `make e2e`, `make mutants` and all demos pass from a fresh clone. Everything in the scope of section 3 exists, with the deployment, metrics, demonstrations, benchmarks and documentation that this file describes. All review findings are closed as FIXED, REJECTED with evidence, or DEFERRED with a reason. Every number in the documentation traces to a raw file.

## 18. Differences from the first plan

| First plan | Here | Reason |
|---|---|---|
| Two names for the file of questions and answers | one file, `docs/TECHNICAL_QA.md` | same content |
| PreVote and CheckQuorum absent | included | basic Raft can lose a stable leader under partial network failures |
| A benchmark command in the CLI | separate `panchbench` | keeps the CLI small |
| Wiped-node replacement not mentioned | documented as unsafe | it breaks Raft's assumptions |
| Session registration not specified | required for writes | makes expiry safe |
