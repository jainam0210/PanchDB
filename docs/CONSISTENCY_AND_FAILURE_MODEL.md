# Consistency and failure model

This file says what PanchDB promises, under which conditions, and what it does not cover. It keeps two things apart:

- **By design** means that the rule follows from the algorithm and from the code, if the code has no bug.
- **Tested** names a test or a recorded run that would have shown a violation, and did not. A test covers what it ran. It is evidence and no guarantee.

New to the subject? Read the [learning guide](LEARNING_GUIDE.md) first. The components are described in [ARCHITECTURE.md](ARCHITECTURE.md).

## The short version

| Question | Answer |
|---|---|
| What does "OK" for a write mean? | The write is on the synced log of a majority of the nodes, and the leader has applied it. |
| What does a default read return? | The newest confirmed value: it sees every write that was confirmed before the read began. |
| What if a write ends without an answer? | Nobody knows yet whether it took effect. The client says `ErrUncertain`. |
| How many nodes may be down? | One of three, or two of five. With more down, the cluster stops answering. It does not give wrong answers. |
| Can I replace a node that lost its disk? | **No, not under its old ID.** See [below](#never-restart-a-wiped-node). |
| Is it safe on an open network? | No. There is no encryption and no login. |

## What must be true

### Nodes and membership

- The members are fixed in the configuration file. Nodes cannot join or leave while the cluster exists.
- Nodes may stop, crash or be slow. They do not lie: a node that runs other code or sends forged messages (a Byzantine node) is not covered.
- Each node has its own data directory. A lock file stops a second process from using it.

### Network

- Messages may be lost, delayed, repeated or reordered, and links may fail in one direction only.
- Messages are not forged or changed. The peer port trusts whoever connects and names the right cluster and node ID.

### Storage

- When fsync returns success, the data survives a power loss. A disk that lies about this is not covered.
- When fsync returns an error, nothing is known about the data. PanchDB then stops the process and never tries that fsync again ([`logStore.fail`](../internal/wal/log.go)).
- Damaged bytes are detected with checksums. A checksum finds accidents. It is no protection against somebody who edits the files.

### Clocks

- Clocks influence only speed, such as how soon an election starts. No safety rule depends on a clock. Reads use no time-based lease.

## Writes

A write is a put, a delete, a compare-and-swap (CAS) or a batch.

| Promise | By design | Tested |
|---|---|---|
| A confirmed write is durable on a majority | The leader answers after the entry is committed and applied. Each node syncs an entry before it counts ([`Driver.Process`](../internal/node/driver.go), [`advanceCommit`](../internal/raft/replication.go)) | `TestNoAckBeforeApply`, `TestAppendSyncBeforeReply` and `TestLeaderWaitsForPersisted` in [tests/sim](../tests/sim); `TestRestarts` in [tests/integration](../tests/integration) |
| All nodes apply the same writes in the same order | Raft's log matching and leader completeness | Checked after every event of the simulator ([check.go](../tests/sim/check.go)); equal state files on all nodes at the end of the [soak](../tests/integration/results/soak.txt) |
| A batch takes effect completely or not at all | It is one log entry and changes the state in one step ([`image.write`](../internal/kv/state.go)) | `TestSessionsAndBatch`, `TestLinearizableBatchesAndScans` |
| A CAS compares with the state at its place in the log | The comparison is in the state machine, not in the request handler | `TestCASAtApply`, `TestCompetingCompareAndSwap` |

### The three outcomes of a write

The client library keeps them apart ([`attempts.err`](../pkg/client/client.go)):

1. **No error.** The write is committed and applied.
2. **`ErrUncertain`.** It may have taken effect, or may still do so later. This happens when a reply is lost, or when the leader fails after it has accepted the write. Read the key to find out, or do not depend on the write.
3. **Any other error**, such as `ErrInvalid`, `ErrOverloaded` or `ErrUnavailable`. The write did not take effect and never will.

One uncertain attempt makes the whole call uncertain, whatever the last attempt said (`TestOnceUncertainAlwaysUncertain`).

### Retries

- The client gives each write a session and a sequence number. All attempts of one call carry the same pair. The state machine remembers the last sequence and result of each session, and answers a repeated write from there ([`image.apply`](../internal/kv/state.go)).
- So a write that is retried **within a live session** takes effect at most once, also after a change of leader, a restart or a snapshot (`TestLostReply`, `TestSnapshotSessionRetry`).
- This protects the retries inside one call of the library. It does not protect a program that crashes and sends its write again: the new process has a new session.
- The cluster keeps 10,000 sessions ([`MaxSessions`](../internal/kv/machine.go)). A new one then removes the one that was used least recently. If that happens between two attempts, the result is `ErrUncertain`.
- CAS compares values and not versions. If a value changed from A to B and back to A, a CAS that expects A succeeds.

## Reads

The caller chooses one of three modes for each read.

| Mode | Promise | How |
|---|---|---|
| `linearizable` (default) | sees every write that was confirmed before the read began | The leader notes its commit index, asks a majority whether it still leads, waits until it has applied that index, and then reads ([`queueRead`](../internal/raft/read.go), [`Node.Barrier`](../internal/node/node.go)) |
| `log` | the same | A marker goes through the log like a write. Slower; kept to compare with |
| `stale` | an older state that existed, with no bound on its age | Any node answers from its memory. The reply is marked as stale and names the applied index |

**By design**, the two strong modes and all writes together are linearizable: there is one order of all operations that fits what every client saw, and it respects real time.

**Tested** with a checker that was not written for this project, [Porcupine](https://github.com/anishathalye/porcupine):

- on real processes under faults: `TestLinearizable` and the [soak](../tests/integration/results/soak.txt);
- in the simulator at the end of every seed ([recorded run](../tests/sim/results/long.txt));
- and the checks notice when a rule is broken: a leader that skips the majority question is caught by `TestIsolatedLeaderRead` ([mutation 08](../tests/mutations/08.patch)).

Limits of the `stale` mode: two stale reads can go to different nodes, so the second can be older than the first. It is meant for debugging and for data whose age does not matter.

A scan returns pairs from one moment. If the result is split into pages, each page is its own read, so writes between two pages can show.

## When parts fail

| Situation | What happens | Tested |
|---|---|---|
| A follower stops | Nothing changes for clients. It catches up when it returns | `TestRestarts`, demo 3 |
| The leader stops | No answers until a new one is elected. In 20 measured kills on one laptop the first confirmed write came after 732 ms (median) and 1,053 ms (worst); see [the conditions](BENCHMARK_RESULTS.md#failover) | `TestRestarts`, demo 2 |
| The leader is cut off from the others | It cannot confirm writes or strong reads. Without contact to a majority for the longest election timeout (1 s by default) it steps down. The others elect a new leader | `TestIsolatedLeader` in both [internal/node](../internal/node) and [tests/integration](../tests/integration) |
| The network splits | The side with a majority goes on. The other side refuses writes and strong reads | `TestPartitions`, demo 4 |
| No majority is left | No writes and no strong reads. Stale reads still work. When a majority is back, the cluster goes on | the [soak](../tests/integration/results/soak.txt) killed two of three nodes 117 times |
| All nodes stop | After the restart, all confirmed writes are there | `TestFullRestart`, demo 5 |
| A link works in one direction only | A leader that hears no answers steps down. A node that nobody hears does not disturb the others, because it asks before it starts an election | `TestOneWayLinks`, `TestOneWayFault` |
| A follower is far behind | It gets a snapshot, then the newer entries | `TestLaggingFollowerGetsASnapshot`, demo 7 |
| A write or fsync fails | The process stops with exit code 1 | `TestFailedSyncStopsTheNode`, `TestSyncFailureStops` |

In the words of the CAP theorem: during a partition PanchDB keeps consistency and gives up availability on the minority side.

A cluster that is slow is not a cluster that is safe to hurry. With a slow disk, elections can start although no node is down. This costs time and not data.

## Restart and recovery

| Promise | By design | Tested |
|---|---|---|
| A torn last write does not stop a node | The incomplete last frame goes to `quarantine/`, with a warning and a metric. It was never confirmed, unless it is [bit rot](#damage-to-the-last-frame) ([`invalidTail`](../internal/wal/recovery.go)) | `TestTornRecovery`, `TestPowerLossAtEveryCall` |
| Damage in the middle of the log is refused | A valid frame after a bad one means that the bad one had been synced. The node does not start and changes nothing | `TestDamageBeforeASyncedFrame`, `TestCorruptStorageRefusesTwice` |
| A restart does not show unconfirmed data | The commit index starts at the snapshot and rises only when a leader says so | `TestRestartExposesNothing` |
| What a node starts with is durable | Recovery writes everything that it relies on to new files. It does not trust the last fsync of the process before ([`logStore.renew`](../internal/wal/recovery.go)) | `TestRecoveredStateIsDurable` |

### `kill -9` is not a power loss

`kill -9` ends the process, but the operating system keeps the written data in its page cache and stores it later. So a test with `kill -9` passes even if the program never calls fsync.

| | Process killed | Power lost |
|---|---|---|
| Synced data | stays | stays |
| Written, not synced | stays | may be gone, in part or in full |
| Where it is tested | real processes: `make e2e`, `make soak`, demos | **only in simulation**, with a filesystem in memory that drops unsynced data ([memory.go](../internal/vfs/memory.go)) |

No real machine was switched off to test PanchDB. The evidence for power loss is as good as this model of a disk.

## Known limitations

### Never restart a wiped node

**A node that lost its data directory must not come back under its old ID.** It has forgotten two things that the others rely on:

- **Its vote.** It could vote a second time in the same term, and two leaders could be elected.
- **The entries it confirmed.** The leader counted this node in a majority. Without its copy, a confirmed write may exist on a minority only, and can be lost.

A safe replacement needs a change of membership, and PanchDB has none. If one node of a cluster is lost for good, the others go on, but the failure that the cluster can still survive is used up. To repair it, read all data from the running cluster, and write it into a new cluster with a new `cluster_id`.

### `--init-if-empty` hides a lost disk

An empty data directory means one of two things: the node is new, or its disk is gone. `panchd` cannot tell which.

| Start option | Empty directory | Use it |
|---|---|---|
| none | **refuses to start** | always, for a node that ran before |
| `--init` | creates a node; refuses a used directory | once, by hand, for a new node |
| `--init-if-empty` | creates a node without a warning | only where all data is disposable |

The Compose files use `--init-if-empty`, so that one command starts a demo. If a volume is lost there, the node silently comes back without its memory, which is the unsafe case above.

**The safer setting:** start each node once with `--init`, and then always without an option. For Compose, run the first start with `--init` in `command:`, then remove it from the file. The native scripts do it this way: `make up` creates a new set of directories once and refuses to replace a missing one ([cluster.py](../scripts/cluster.py)). To reset a demo, reset the whole cluster with `make reset`.

### Damage to the last frame

The log is written in frames, one for each fsync. If the last frame is invalid, recovery takes it for a write that was interrupted, and sets it aside. But if that frame had been synced and a bit changed later, it looks exactly the same. The node then forgets entries that it had confirmed, and starts.

The bytes stay in `quarantine/`, the log has a warning, and `panchdb_torn_tails_total` counts it. If you see this after a clean stop, suspect the disk. The other nodes of the majority still have the entries, and the leader sends them again. Until then there is one copy less than was promised. If another node fails in that time, a confirmed write can be lost.

### Two rare states after a failed directory sync

Both need three things in a row: the fsync of a directory fails, the process starts again, and then the power fails.

- A log file that a truncation had removed can come back. If it contradicts the newer files, the node refuses to start. It loses nothing silently, but it stays down (decision D120, `TestReturnedSegmentAfterTruncation`).
- The name of the data directory itself can disappear, if its creation was not synced (decision D121). The node then refuses the empty directory, or counts as wiped with `--init-if-empty`.

### Storage and size

- The last log file can be missing without being noticed, because nothing records which file is the newest. A gap in the middle, or a log without any file, is noticed (`TestMissingSegments`).
- The whole state is in memory. The data must fit into the memory of every node.
- Each start copies the newest snapshot once. This takes time and free space in proportion to its size.
- A follower refuses a snapshot above `snapshot.max_incoming_bytes` (1 GiB by default) and then cannot catch up. A node that makes such a snapshot logs it and counts it in `panchdb_snapshot_oversize_total` (`TestSnapshotAboveTheIncomingLimit`).
- A scan sorts all keys that match, on each call ([`machine.Scan`](../internal/kv/state.go)). A scan over many keys is slow.
- Somebody who can predict where a value will be stored can build a value that looks like a log frame. If that write is then torn, the node refuses to start. It does not accept the forged entry.
- Files of another format version are refused. There is no migration.

### Load

- Memory for requests is limited for each connection, but the number of connections is not limited. With 512 puts of 1 MiB at once over 16 connections, a node peaked at 1,102 MiB ([pending.txt](../tests/integration/results/pending.txt); one machine, followers that confirmed nothing).
- Reads wait for the disk when there are writes. See [the measurement](BENCHMARK_RESULTS.md#write-latency-and-fsync) and [the reason](TECHNICAL_QA.md#story-7-reads-that-slow-down-under-writes).
- One request with entries is under way to each follower at a time. On a slow network this limits the throughput of writes.

### Security

- No TLS, no login and no access rights, on all ports. The demo clusters listen on the local machine only.
- With `fault_injection: true`, any client can cut a node off. The demo configurations enable it. The default is off.
- A term just below 2^62 from a faulty peer is accepted, and then no later election works. Larger numbers are refused (decision D132). A malicious peer is out of scope.

## Not covered at all

- Nodes that lie, and messages that are forged.
- Disks that report a sync that did not happen.
- Loss of the disks of a majority.
- Memory errors that change data in a running node.
- Adding, removing or replacing members.
- Backups, and going back to an earlier state.
- Several data centres. Nothing was measured on a real network.

## Evidence

All runs were on one machine. The commit IDs in these files are from before the history was rewritten; [this table](history/README.md#commit-ids-in-raw-files) translates them. The source hash in `soak.txt` and `long.txt` names the Go code that ran.

| Evidence | What ran | Result | File |
|---|---|---|---|
| Simulator, random faults | 69,034 seeds in 30 minutes, 3 and 5 simulated nodes, half in each of two fault profiles. Includes power loss, disk errors, partitions and old messages | all passed | [long.txt](../tests/sim/results/long.txt) |
| Soak | 30 minutes, 3 real processes, ten kinds of fault in turn, mixed load | 1,169 windows, all linearizable, none inconclusive. 737,933 calls confirmed, 139 failed, 228 uncertain. State files with the same hash on all nodes | [soak.txt](../tests/integration/results/soak.txt) |
| Mutations | 33 versions of the code, each with one rule broken | each caught by the test that is meant for it | [mutants.txt](../tests/sim/results/mutants.txt) |
| Largest requests | 64 at once, one node | peak memory rose by at most 432 MiB | [requests.txt](../tests/integration/results/requests.txt) |

What this does not show:

- The simulator runs the real consensus core, storage code and state machine, but not the real goroutines, gRPC, disk or clock. The real processes run all of that, but with `kill -9` and without a power loss.
- A seed replays exactly in the simulator. With real processes it fixes the calls and the faults, not their exact timing.
- In random runs alone, some broken rules stayed unnoticed: mutations 15, 21, 24 and 25 were caught only by their own test. So a bug of a kind that nobody thought of can remain.
- Two reviews found bugs in code that had passed its tests at the time. They are listed in [docs/history](history/README.md).
