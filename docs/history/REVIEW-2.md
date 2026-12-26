# Review 2: independent review of step 6b

Reviewed: commit 7a6bfd2 on `review/round-1`. `REVIEW.md` was not read. No repository file was changed except this one. All experiments are in `.handoff/review-claude/x/` (untracked), and paths starting with `x/` below are relative to `.handoff/review-claude/`.

## Summary

| ID | Severity | Finding |
|---|---|---|
| C1 | High | Recovery trusts data whose fsync failed, and the memory filesystem hides it |
| C2 | High | One 16 MiB batch request makes a node use 1.6 GB, and the client's retry takes it to every node |
| C3 | Medium | A value that contains a valid log frame turns a torn write into a permanent refusal to start |
| C4 | Medium | A snapshot gets its final name before it is verified, so one bad write blocks every restart |
| C5 | Medium | A log with missing segments, even with all of them missing, is accepted without a warning |
| C6 | Medium | Malformed peer messages pass the transport checks: some panic the core, one ends all elections |
| C7 | Medium | Two directory syncs needed after a process crash can be deleted and no test fails |
| C8 | Medium | The etcd comparison sends PanchDB requests to the leader and etcd requests to all members |
| C9 | Low | Oversized client requests give the wrong error, after a full timeout |
| C10 | Low | The limit of 4,096 pending proposals does not bound memory |
| C11 | Low | A refused peer message is logged whole: 16 MiB in, 84 MB of log out |
| C12 | Low | The random simulator never reaches some storage faults |
| C13 | Low | Benchmark reports mix reads with writes and do not state three limits of the method |

---

## C1 (High): recovery trusts data whose fsync failed

**Status (step 8a):** FIXED. The memory filesystem now models failed syncs of data and of names (D115). Recovery writes what it relies on to new files (D116). Two cases that need a failed directory sync, a restart and a power loss have no simple fix and are documented in SPEC 6.6 (D120, D121). Tests: `TestFailedFileSync`, `TestFailedDirectorySync`, `TestRecoveredStateIsDurable`, `TestInitializedNodeIsDurable`, and mutation 26.

**Where:** `internal/wal/recovery.go:84-92`. Hidden by `internal/vfs/memory.go:388-389`. The choice is D35 in DESIGN_DECISIONS.

**Failure**
1. A node appends an entry. The write succeeds, and the fsync fails once with an I/O error. The node stops, as SPEC rule 4 requires.
2. The operator or a supervisor restarts the process. The machine does not reboot, so the page cache survives.
3. On Linux the page can still be readable but marked clean after a failed fsync. Recovery reads the frame, finds it valid, and calls `Sync` on the segment. The call succeeds without writing the page.
4. The node treats the entry as durable and can acknowledge it to the leader.
5. The power fails. The entry is gone, although it may have counted towards a majority.

Step 3 is a retry of a failed fsync, spread over two processes. The comment in `internal/vfs/vfs.go:28-29` describes exactly this hazard.

**Why no test sees it:** when the memory filesystem injects an error in `Sync`, it also throws away the visible unsynced data. A real kernel need not do that. `TestFailedSyncLosesSuccessfulWrite` pins this kinder behaviour.

**Reproduction:** `x/fsync` has a memory filesystem that keeps the data readable after a failed fsync but never makes it durable.
- `TestFailedFsyncThenRestart` (`x/fsync/internal/wal/zz_test.go`): after the restart the log ends at 2. After the power loss it ends at 1, with 54 bytes moved to quarantine.
- If entry 3 is appended before the power loss, the node refuses to start: `wal: corrupt: valid frame at 144 after damage`.
- Simulator, 552 random fault seeds: 4 failed (240, 352 and 416 among them). All four were refusals to start (`damaged non-final segment`). The checker did not report a lost acknowledged write in this run.

**Fix:** do not re-fsync the last segment at recovery. Write its accepted content to a new file, fsync, rename, and sync the directory. Make the memory filesystem keep the data visible after a failed `Sync`. A trial of both (`x/fsyncfix`) passed 544 seeds. Metadata and snapshots are already written this way.

**Limits:** this needs an fsync error, then a restart without a reboot, then a power loss. The behaviour of step 3 depends on the kernel and filesystem. I simulated it and did not reproduce it on a real disk.

## C2 (High): one batch request can exhaust a node's memory

**Status (step 8b):** FIXED. The receive limit follows from the configured limits (D128), the operations of a batch are counted before they are decoded (D129), and streams, headers and concurrent decoding are bounded (D130). `pkg/client` refuses such a batch itself (D131). Tests: `TestWorstRequestsAtOnce` and `TestLargestLegalRequests` against a real process, `TestCodecDecodesOrRefuses`, `TestTooManyOps`, `TestFewLargeRequestsAreDecodedAtOnce`, `TestLargestLegalRequestsFit`, `TestOversizedRequestsAreNotSent`, and mutation 30. The peak memory for 64 requests at once is in `tests/integration/results/requests.txt`, and that of the old code in `requests-before.txt` next to it. `zzwire-before-memory.txt` there repeats the measurement below on the code after step 8a, without the case of four batches. The number of connections is still not limited, so more requests at once take more memory.

**Where:** `internal/server/server.go:99` (17 MiB messages, no bound on concurrent requests), `internal/server/kv.go:152-164` (the batch is converted in full before `Check` at line 66).

**Failure**
1. A client sends a batch of many very small operations. gRPC decodes the whole message first, and each 4-byte operation becomes several Go objects. The 128-operation limit applies only after that.
2. Memory use is about 100 times the message size.
3. If the kernel kills the node, the client sees a broken connection. That counts as "may have been sent", so `pkg/client/client.go` rotates and sends the same batch to the next node.

A follower is affected in the same way as the leader, because decoding comes before the leadership check.

**Reproduction:** `bin/zzwire <dir> memory` in `x/exp`, against a real `panchd` (peak RSS from `/proc`):

| Request | Reply | Peak RSS |
|---|---|---|
| none | | 18 MB |
| one 16 MiB put | INVALID | 70 MB |
| eight 16 MiB puts at once | INVALID | 419 MB |
| one 16 MiB batch of empty operations | INVALID | 1,628 MB |
| four such batches at once | INVALID | 7,277 MB |

`bin/zzwire <dir> cascade` starts three nodes, each limited to 2.5 GB of address space, and makes one `Batch` call with 2.3 million one-byte keys through `pkg/client`. All three processes died because they could not get memory. The call returned `ErrUncertain`, and a normal put failed afterwards. The limit was on address space, which is stricter than a limit on resident memory.

**Fix:** lower the receive limit on the client port to what the configured limits need (about 2 MiB with the defaults). Set `grpc.MaxConcurrentStreams`. Check the operation count before decoding fully, or at least refuse in `pkg/client` when there are too many operations. The peer port has the same decoding pattern, but only peers use it.

## C3 (Medium): a value that contains a frame blocks recovery

**Status (step 8a):** FIXED. The header checksum covers the segment and the offset (D117), and the format version is 2 (D118). Tests: `TestEmbeddedFrame`, `TestDamageBeforeASyncedFrame`, `TestSearchFindsEveryOffset`, `TestRecoveryReadsAreLinear`, `TestOlderVersion`.

**Where:** `internal/wal/recovery.go:165-199`.

**Failure**
1. A client stores a value that contains the bytes of a valid log frame, for example a backup of a segment file.
2. The power fails while that entry is being written, so the last frame is torn but the embedded frame is complete.
3. Recovery searches the torn tail, finds the embedded frame, and concludes that valid data follows damage.
4. The node refuses to start, every time. The write was never acknowledged, so this should have been an ordinary torn tail.

**Reproduction:** `TestEmbeddedFrame` in `x/exp/internal/wal/zz_test.go`. With a plain value the tail is quarantined. With an embedded frame: `wal: corrupt: valid frame at 134 after damage`.

The same search is quadratic if the value contains many valid frame headers with wrong payload checksums. For values of 128, 256 and 512 KiB recovery took 0.06, 0.16 and 0.88 seconds (`TestSlowTail`).

**Fix:** include the segment sequence and the frame offset in the header checksum, so that a frame is valid only at its own place. This changes the format. SPEC 6.5 says "any valid frame" and needs the same clarification.

## C4 (Medium): a snapshot is renamed before it is verified

**Status (step 8a):** FIXED. A snapshot is verified under its temporary name. A damaged file with a final name is still refused. Tests: `TestReadBackFailure`, `TestSnapshotVerification`.

**Where:** `internal/snapshot/store.go:142-156` and `73-78`.

**Failure**
1. The disk stores one bit of a new snapshot wrongly.
2. `publish` renames the file to its final name, then reads it back, finds the damage and stops the node. This part is right.
3. At the next start, `Open` picks the newest name and fails: `verify newest snapshot: snapshot: corrupt`. So does every later start.

The older snapshot and the complete log are still there, because nothing was pruned or compacted. The node could recover fully, but needs manual repair.

**Reproduction:** `TestBadReadBack` in `x/exp/internal/node/zz_test.go`.

**Fix:** verify the temporary file before the rename, as `Finish` in `staging.go:79` already does for received snapshots. Keep the refusal for a damaged file that already has its final name: falling back silently would hide real corruption.

**Limit of the read-back:** on a real disk it is normally served from the page cache. It finds errors made before the data reaches the cache, not errors of the medium.

## C5 (Medium): missing segments are accepted without a warning

**Status (step 8a):** FIXED. An initialised directory always has a segment, and none is corruption (D119). A missing last segment is not detected, and SPEC 6.5 says so. Tests: `TestMissingSegments`, `TestThereIsAlwaysASegment`.

**Where:** `internal/wal/recovery.go:24-62`.

**Failure**
1. A node has voted in term 1 and holds 3 synced entries.
2. All `.seg` files disappear, for example after a mistaken cleanup or an incomplete restore. `meta` and `IDENTITY` remain.
3. `OpenStorage` succeeds with an empty log. The recovery report is all zeros and nothing is logged as a warning.
4. The node votes and acknowledges as if it had never stored the entries. With one more such loss, acknowledged writes can disappear.

Losing only the last segment is not detected either. Losing a middle one is.

**Reproduction:** `TestAllSegmentsMissing` in `x/exp/internal/node/zz_test.go`.

A crash alone does not cause this, so it is outside the pure crash model. But the code does detect a lost `meta` and a lost snapshot, and this case is as easy to hit.

**Fix:** always keep at least one segment after initialization and after `Reset`, and treat zero segments in an initialized directory as corruption. To detect a lost last segment, record the newest segment sequence durably, or state in the documentation that this loss is not detected.

## C6 (Medium): malformed peer messages reach the core

**Status (step 8b):** FIXED. The transport compares each reply with its request (D133), refuses terms and indexes above 2^62 (D132) and entries that the log does not accept, before the core sees anything. A committed command that does not decode still stops the node. Tests: `TestMalformedPeerRequests`, `TestMalformedPeerReplies` and `TestUndecodableCommittedEntryStopsTheNode` against real processes, `TestRepliesMustAnswerTheirRequest`, `TestNumbersOutOfRangeAreRefused`, `TestCheckAppend`, and mutation 29. The cases below, repeated on the code after step 8a: `zzwire-before-reply.txt`, `zzwire-before-wire.txt` and `zzwire-before-term.txt` in `tests/integration/results/`.

**Where:** `internal/transport/convert.go:80-96` (requests), `internal/transport/peer.go:211-223` (only the header of a reply is checked), assertions at `internal/raft/replication.go:111` and `:139`.

The comment on `checkAppend` says that a peer must not be able to cause a panic with one bad message. That does not hold. All results are from real `panchd` processes (`bin/zzwire <dir> reply`, `wire` and `term`):

| Message | Result |
|---|---|
| append reply with a read round that is too high | the leader panics: `node 2 answered round 1000, but the newest is 0` |
| append reply with an entry count that is too high | the leader panics: `node 3 confirmed 1001, but the log ends at 1` |
| append request with a 16 MiB entry | the follower stops: `wal append: invalid entry at index 1` |
| committed entry with an undecodable command | the follower stops: `kv: decode at 1: invalid request` |
| one heartbeat with term 2^64-1 | no process stops, but no leader can be elected any more |

**The last case in steps:** node 1 saves the term and passes it on in its replies. All three nodes were pre-candidates in term 18446744073709551615 at the end of the test, and puts failed. The next term overflows to 0, so no node grants a pre-vote. The term is in `meta`, so a restart should not help. I did not test the restart.

**Limits:** no correct node sends these, and SPEC excludes Byzantine nodes and authentication. The realistic causes are a bug, a version mismatch, or another program on the peer port, which listens on `0.0.0.0` in the compose files.

**Fix:** check replies in `accept` against the request they answer: same `Seq`, `RequestTerm`, `PrevLogIndex`, `EntryCount` and `ReadRound`. In `checkAppend`, limit the size of an entry to what the log accepts. Refuse terms and indexes near 2^64 in all requests. Extend `TestCheckAppend` with these cases.

## C7 (Medium): two directory syncs in recovery are untested

**Status (step 8a):** FIXED. Both tests exist, as `TestSegmentName` and `TestMetaName`. The two calls themselves are gone with C1. Mutations 23 and 24 remove the directory syncs that do their work now.

**Where:** `internal/wal/recovery.go:65-67` and `internal/wal/meta.go:141-143`.

Mutants B and D delete these calls. The unit tests and 2,000 random fault seeds pass for each. Both calls are needed:
- **Log:** `kill -9` hits between the header sync and the directory sync of a new segment. The process restarts, appends to that segment and acknowledges. Then the power fails. The segment's name was never durable, and the synced entry was lost in 13 of 20 simulated power losses.
- **Metadata:** `kill -9` hits after the rename of `meta` but before the directory sync. The process restarts with term 5 and its vote, and answers with them. After a power loss the vote was forgotten in 10 of 20 cases, so the node could vote twice in one term.

**Reproduction:** `TestSegmentName` and `TestMetaName`, in `x/m/B-no-dirsync-recovery` and `x/m/D-meta-no-dirsync-open`. Both pass on the unmodified code.

**Fix:** add both tests, and add both mutations to `tests/mutations/manifest.tsv`.

## C8 (Medium): the etcd comparison is uneven

**Status (step 8b):** FIXED. Requests go to the etcd leader only, and a run in which it changes fails (D136). The databases alternate trial by trial, each with a fresh cluster, and another etcd version is refused. Tests: `TestFindLeader`, `TestStillLeads`, `TestRunIsChecked`, `TestWatch`, `test_comparison_alternates_on_fresh_clusters`, `test_only_the_pinned_etcd_is_compared`.

**Where:** `benchmarks/panch/client.go:48-52` and `108`, `benchmarks/etcd/main.go:45`, `benchmarks/run.py:220-226`.

- **Request routing:** a PanchDB worker moves on only after an error, so after warm-up every request goes straight to the leader. The etcd client 3.6.5 uses `round_robin` over the three endpoints. About two thirds of its requests reach a follower first and need one more hop. The README does not say so. The effect favours PanchDB.
- **Order:** all PanchDB runs come first, then all etcd runs, and the trials of one database share a cluster. Any drift of the machine or the disk falls on one side only.
- **Version:** the README requires etcd 3.6.5. The version is recorded but not enforced.

**Fix:** give the etcd client only the leader's endpoint, or run both ways and report both. Alternate the databases per trial with a fresh cluster each time. Fail if the version differs. Until then, state the routing difference next to every comparison.

Durability and read consistency are fair: etcd runs with its default fsync settings and linearizable reads, and the harness refuses tmpfs.

## C9 (Low): oversized client requests give the wrong error

**Status (step 8b):** FIXED. The client checks the encoded size of every request, reads included, before the first attempt (D131). Tests: `TestOversizedRequestsAreNotSent`, `TestLargestLegalRequests`. The cases below, repeated on the code after step 8a: `tests/integration/results/zzwire-before-errors.txt`.

**Where:** `pkg/client/client.go:314-335`, `pkg/client/kv.go:109-128`.

`write` checks only the sum of key and value bytes, and `read` checks nothing. When gRPC then refuses the message for its size, the error has no `ErrorDetail`, so the client takes it for an unknown outcome and keeps retrying.

| Call (timeout 5 s) | Expected | Got |
|---|---|---|
| `Get` with an 18 MiB key | `ErrInvalid` at once | `ErrUnavailable` after 5 s |
| `Batch` with 4 million one-byte keys | `ErrInvalid` at once | `ErrUncertain` after 5.4 s, although nothing was sent |
| `Put` with an 18 MiB value | `ErrInvalid` at once | correct |

**Reproduction:** `bin/zzwire <dir> errors`.

**Fix:** check `proto.Size` of the whole request before the first attempt, for reads as well as writes.

## C10 (Low): pending proposals are bounded by count, not by bytes

**Status (step 8a):** FIXED. `limits.pending_bytes`, by default 64 MiB (D123). Test: `TestPendingBytesAreBounded`.

**Measured again (step 8b):** the reviewer's `zzwire pending`, which sends everything on one connection, now peaks at 383 to 395 MB for 256, 512 and 1,024 pending puts alike. After step 8a alone it was 610, 612 and 985 MB, because the refused requests were still received and decoded. The raw output is in `zzwire-after-pending.txt` and `zzwire-before-pending.txt` in `tests/integration/results/`. `TestPendingWritesMemory` repeats this for one and for many connections, and requires that the same load, sent again and again, does not raise the peak. Its record is `tests/integration/results/pending.txt`. It also shows the limit of the fix: what arrives at the same moment is not bounded across connections, so 512 puts of 1 MiB at once on 16 connections still peak at about 1.1 GiB.

**Where:** `internal/node/node.go:319` (`slots.take` in `Propose`), SPEC line 259.

**Failure:** the leader can still elect itself and send heartbeats, but its followers do not confirm entries, for example because their disks hang. Clients keep writing 1 MiB values, which are valid. Every proposal keeps its slot and stays in the log in memory.

**Reproduction:** `bin/zzwire <dir> pending`: peak RSS was 884 MB with 256 pending puts, 1,286 MB with 512 and 2,279 MB with 1,024. The limit is 4,096.

**Fix:** also bound the bytes that are pending, and return `OVERLOADED` above that. SPEC asks only for the count, so this needs a decision by the owner.

## C11 (Low): refused peer messages are logged whole

**Status (step 8b):** FIXED. A cluster ID above 1 KiB is neither logged nor returned, and equal warnings about one peer are limited (D134). Tests: `TestRefusalsAreShortAndRare`, `TestWarningsComeBack`, `TestFlappingPeerIsReportedRarely`, `TestMalformedPeerRequests`. The growth of the log, repeated on the code after step 8a: `tests/integration/results/zzwire-before-errors.txt`.

**Where:** `internal/transport/grpc.go:163` and `internal/transport/serve.go:22-23`.

**Failure:** a message for another cluster is logged with its complete cluster ID, which can fill the message. One message with a 16 MiB ID made the log grow by 83,886,223 bytes. The same text goes into the gRPC status, which broke the connection with `COMPRESSION_ERROR`. There is also no rate limit, so a node with a wrong `cluster_id` adds a warning for every heartbeat it sends.

**Reproduction:** `bin/zzwire <dir> errors`.

**Fix:** refuse a cluster ID above the 1 KiB limit without printing it, and log each refused sender once, as `tooLarge` does.

## C12 (Low): storage faults that the random simulator never produces

**Status (step 8a):** FIXED. A missing prefix is an error, tested by `TestMissingPrefixIsAnError`. Random seeds now reach faults in `Truncate`, and in `Create`, `Write` and `Rename` during recovery (D126). A run of 100 or more mixed seeds fails if one of these kinds is missing.

I counted the injected faults over 558 seeds of the unmodified code (`x/census-base.log`):
- **Never seen:** any fault in `Truncate`. During recovery: faults in `Create`, `Write` and `Rename`, so random runs never interrupt the quarantine copy. Directed tests in `internal/node` do cover crashes there.
- **Rare:** a log discarded in favour of a snapshot, 3 times.

**Consequence:** a new bug in these paths would be found only by a directed test. Mutants B and D (C7) are examples of recovery bugs that random seeds miss.

**The question about `check.go`:** at `tests/sim/check.go:186`, a missing prefix gives a nil log. `commit(nil)` then succeeds, so the check would be skipped silently. I found no way to reach this today, because a position enters `held` only in the same call that stores its prefix. A later change could break that without notice. **Fix:** return an error if the prefix is missing.

A related gap at line 144: images are compared only if one was recorded at exactly the same index. The comparison after healing covers the final state.

## C13 (Low): what the benchmark reports leave out

**Status (step 8b):** FIXED. Plots show reads and writes separately. The README, every result, manifest and plot say that the load is closed-loop and what that hides, and that recovery reads a warm page cache. The group-commit run warms up in the same process (D137). Tests: `test_reads_and_writes_are_plotted_apart`, `test_every_report_states_its_limits`, `test_warmed_is_called_between_warmup_and_result`, `test_group_commit_warms_up_in_the_same_process`.

- **Mixed latencies:** `benchmarks/plot.py:26-38` merges reads and writes into one histogram before taking percentiles. In the 95/5 mix the p50 describes only reads and the p99 mostly writes. **Fix:** report them separately. The raw files already have both.
- **Closed loop:** each worker waits for its reply before the next request. During a stall no new requests are issued, so the p99 understates what clients with a fixed rate would see. The README does not mention this. **Fix:** say so.
- **Recovery times:** the follower restarts after `kill -9`, so the log is read from the page cache. A restart after a reboot will be slower. **Fix:** say so.
- **Group commit:** the measured run uses `warmup="0s"` in a new process (`run.py:138`), so it includes registering the sessions and finding the leader. **Fix:** warm up in the same process.

---

## Mutations

**Status (step 8a):** B, D and K are in the catalogue as 23, 24 and 25. `TestCrashDuringSyncTears` covers U. `TestCompactBeforePrune` pins the order of M. X stays as it is: the file is synced before its rename, so nothing is exposed early.

I invented 24 mutations. Each ran against `./internal/... ./tests/sim ./tests/linear ./cmd/...`. 18 were caught and 6 survived. The survivors then ran on 1,000 to 2,000 random fault seeds each, and all of them passed again.

**Survivors**

| Mutation | Harmful? | Meaning |
|---|---|---|
| B: no directory sync when the log is opened | yes | see C7 |
| D: no directory sync when `meta` is opened | yes | see C7 |
| K: in a batch, deletes from operation 101 on are applied as puts | yes | no test has a delete that late in a batch, although 128 operations are allowed. Add one to the state-machine tests. |
| U: in the memory filesystem, a crash during fsync keeps all data instead of half | weakens the tests | no test pins that a crash during fsync can tear the data. Add one to `vfs_test.go`. |
| M: old snapshots are pruned before the log is compacted | probably not | the newest snapshot is already verified at that point. The order in SPEC is just not tested. |
| X: one fsync for all frames of a rewritten segment | no | the file is synced before its rename, so nothing is exposed early |

**Caught**

| Area | Mutations |
|---|---|
| Log and metadata | A: no sync of the surviving tail at recovery. C: a torn frame hides a later valid one. E: no check of the log's term against `meta`. W: header and first frame share one sync |
| Snapshots | F: fall back to an older snapshot. G: no read-back. H: received file not synced |
| State machine | I: a retry does not refresh the session. J: a retry applies a delete again |
| Driver | L: `Persisted` reported for truncated entries. N: `KeepSuffix` ignored |
| Checkers | O: the majority check looks up the wrong prefix. P: no check of the restored image. Q: uncertain writes must apply. R: uncertain operations closed too early |
| Benchmark | S: warm-up counted. T: uncertain calls not recorded |
| Memory filesystem | V: data stays visible after a failed fsync. Caught by the tests that pin the behaviour criticised in C1 |

Only `TestFaults` caught A, so it depends on the choice of seeds.

---

## Checked and found sound

- **Recovery:** the rules for torn and corrupt frames, apart from C3. Damage in any segment but the last refuses to start. All checks finish before any file is changed. `TruncateFrom`, `Reset` and `CompactTo` sync the directory after each removal, and a crash at each call left an accepted state.
- **Driver order:** metadata first, then install, truncate, append and sync, and only then sends, commits and replies.
- **State machine:** no clock, random number or configuration in `Apply`. Session eviction has a fixed order. A retry returns the cached result of a CAS or batch. The scan limits are constants. The configurable limits apply only before the proposal.
- **Linearizability:** an uncertain write may be applied at any later time or never. Failed reads are dropped, and histories with operations on several keys are not split by key. An inconclusive result fails the simulator, the end-to-end test and the soak test. In a real-process run of 3 seeds, the readers that stay on one node completed 9,749 reads, so they do add evidence.
- **Benchmark harness:** warm-up is excluded, failed and uncertain calls are counted separately, and the histogram has no upper cutoff.
- **Storage decoders:** lengths are checked before memory is allocated. The six existing fuzz targets ran for 40 seconds each without a failure. `FuzzFrame` also repairs the checksums, so it reaches the code behind them.
- **Client input:** a missing session, an empty operation, an unknown consistency, a long key and a scan limit that is too high all give `INVALID` with details. A truncated message gives `Internal`, without a panic.
- **Snapshot transfer:** size, order of the chunks, checksum and position are checked before the core hears of the file. A malformed transfer is deleted.
- **Metrics:** no keys or client IDs in labels.

## Not checked

- `make check`, `make mutants`, the soak test and the other end-to-end tests were not run. I ran the unit tests, the simulator and `TestLinearizable`, without the race detector.
- No benchmark was run, and etcd is not installed here. C8 and C13 come from reading the code and the etcd client's source.
- No real disk faults or power losses. All such evidence is from the memory filesystem.
- `internal/raft` was read only where peer messages enter it, not reviewed as a whole.
- `scripts/` and the demos were read only in part. The soak test, `tests/sim/scenarios_test.go` and `network_test.go` were not read in full.
- The snapshot stream was reviewed by reading and with the existing tests, not with malformed streams against a real process.
