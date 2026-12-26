# Step 6 independent review

Reviewed `7a6bfd2d488c370a6198b8bdbde732c69baafee9` on `review/round-1` against SPEC. All runs used the HEAD archive in `.handoff/review-codex` with Go 1.27.5. The probes and mutation overlays live only in that copy. No fixes are included.

**Summary** — Six Medium and two Low findings. I found no High issue or case where D114 falsely reports a possibly committed write as definitely refused. I would address the hidden disk error (X1), the lifetime of pending reads (X3–X4) and the recovery ambiguity (X6) first. Five of nine new mutations survived the repository tests.

## Findings

### X1 · Medium · Shutdown hides a failed WAL sync

**Status (step 8a):** FIXED. The first storage error is recorded apart from the stop signal, also when it comes from the snapshot worker, and `panchd` exits with code 1. Tests: `TestLateStorageErrorIsReported`, `TestExitCodeOfALateStorageError`.

**Where** — `internal/node/node.go:257–285`, `internal/node/loop.go:84–86,153–159`, `cmd/panchd/main.go:131–136`.

**Failure** — A leader is syncing a proposal when shutdown calls `stop(nil)`. That consumes `stopOnce`. When the sync fails, the driver returns no effects and the loop calls `stop(err)`. The second call cannot record or log the error. The caller correctly gets an unknown outcome, but `Stop` returns nil and the daemon can exit successfully after a storage failure.

**Reproduction** — In `TestProbeStop`, elect one node, register a session, use the existing `heldFS` to block the next PUT at file sync, and wait for the held signal. Call `BeginStop`, inject `vfs.FaultError` on `OpSync`, release the gate and join. The race-enabled run printed `write=node: the outcome of the proposal is unknown stop=<nil> injected failures=1`.

**Suggested fix** — Use the once guard to close the stop signal. Record the first non-nil worker error independently and include it in the result after joining all workers. Include the snapshot worker's join path in `internal/node/apply_loop.go:118–124`, which currently only logs a late error. Exercise both orders of shutdown and the failure. Never retry the sync.

### X2 · Low · Status can report an impossible applied index

**Status (step 8b):** FIXED. A status reply reads the applied index first and then one published status for everything else (D135). Tests: `TestStatusIsConsistent`, which failed in 8 of 8 runs on the old code, and `TestStatusRoleBelongsToItsTerm`, which failed in 5 of 8, because a wrong pair exists only at the moment of a role change.

**Where** — `internal/server/cluster.go:28–35`, `internal/server/kv.go:25–31`, `internal/node/loop.go:170–188`.

**Failure** — Status loads the previous batch's commit and log end. The loop publishes a new commit and the applier advances. Then `headerNow()` reads the new applied index and loads status again. One reply mixes these two instants. A role change can similarly pair an old role with a new term and hint. This is a reporting inconsistency, with no evidence the applier actually passed commit.

**Reproduction** — `TestProbeStatus` ran a single-node server, issued 300 registrations in one goroutine and repeatedly called its real Status method in another. The race-enabled run captured `last=3 commit=3 applied=4`. The interleaving is timing dependent.

**Suggested fix** — Read applied position and machine counts together, then take one published Raft status for the header, role and progress. The loop publishes commit before it queues apply. Test applied ≤ commit ≤ last and consistent term/role reporting under load.

### X3 · Medium · A read waiting for apply survives loss of leadership

**Status (step 8a):** REJECTED. The majority confirmed the leadership after the read had arrived, so its index covers every write acknowledged before, and the result is linearizable. SPEC 5.6 now says that a confirmed read may finish after a step-down. `TestConfirmedReadAfterStepDown` checks that such a read never sees a state older than its index.

**Where** — `internal/raft/read.go:55–70,94–103`, `internal/node/loop.go:191–206,246–253`, `internal/node/node.go:364–375`, `internal/node/waiters.go:132–148`.

**Failure** — A leader commits its no-op but the applier stalls before applying it. A majority confirms the read's round. The core and loop retire the read and the handler waits on the applied index. The leader loses quorum and steps down. The handler only watches apply progress, caller cancellation and shutdown. Once the gate opens it returns success as a follower. SPEC §5.6 step 5 requires failure of pending reads. This violates that requirement if pending includes waiting for apply, as the order of steps 4 and 5 suggests. The quorum had already confirmed the read, so this sequence alone does not show a stale result.

**Reproduction** — `TestProbeRead` used the real three-node loop with gated Apply. A context hook observed entry into the apply wait before isolation. After CheckQuorum reported follower, the probe opened the gate. All 12 barriers succeeded. Before release it recorded `role=follower applied=0 commit=1`.

**Suggested fix** — Carry a leadership term and loss signal from confirmation through the apply wait. Fail the old term's pending barriers on step-down, including a confirmation and role change in one driver batch. A role-only recheck misses loss followed by re-election.

### X4 · Medium · Confirmed reads escape the pending-read bound

**Status (step 8a):** FIXED. A read holds a slot from its admission until it finishes or is cancelled (D125). Test: `TestWaitingReadsAreBounded`.

**Where** — `internal/raft/read.go:16–25,55–70`, `internal/node/loop.go:191–206`, `internal/node/node.go:349–375`, `internal/server/kv.go:173–191`.

**Failure** — While apply is blocked, healthy peers keep acknowledging new read rounds. Each confirmation frees a core slot and removes the loop's record. Every RPC still holds its handler, request and wait on `appliedIndex`. Even sequential admission of new reads can accumulate arbitrarily many concurrent waiters when callers set no deadline. The bounded input channel and core queue only limit earlier phases.

**Reproduction** — The same `TestProbeRead` set `MaxPendingReads=1`. It started each next call only after the preceding one entered the apply wait. The race-enabled run recorded `confirmed waits=12 limit=1`, with no overload response.

**Suggested fix** — Reserve a bounded read slot at admission and retain it through completion or cancellation of the apply wait. Keep the bound for work still owned by the core. Test saturation with a healthy quorum and a closed apply gate, then check release on completion, cancellation, term loss and shutdown.

### X5 · Medium · Restart pins compacted log data in memory

**Status (step 8a):** FIXED. The node drops its view of the startup log once the core is built. Test: `TestStartupLogIsReleased`.

**Where** — `internal/node/storage.go:211–218`, `internal/node/node.go:205–226`, `internal/wal/log.go:70–82,182–201`.

**Failure** — Startup stores a view of the recovered log in `Storage.Restored.Entries`. The node keeps the Storage object after constructing the core. Later compaction replaces the WAL and core slices, yet that startup view still references all original command data, including overwritten values. Retention scales with the log present at restart and lasts for the lifetime of that node. It does not grow by another copy on each compaction.

**Reproduction** — `TestProbeRetained` used 128 KiB segments and a zero tail. Overwrite one key 16 times with 256 KiB values, restart, replace it with one byte, take a snapshot and wait for compaction. The probe summed reachable entry data, with `current WAL=164 restored data still reachable=4194770 KV=4` in bytes. This measures reachable payload, not process RSS.

**Suggested fix** — Drop the production node's reference to the restored entry slice after successful core initialization. Keep the startup metadata used for reporting. Add a restart-and-compact case to memory tests.

### X6 · Medium · A torn final write can prevent restart when a value contains a WAL backup

**Status (step 8a):** FIXED, together with C3 of REVIEW-2.md. A frame is valid only at its own place (D117, D118). Tests: `TestEmbeddedFrame`, `TestDamageBeforeASyncedFrame`, `TestRecoveryReadsAreLinear`.

**Where** — `internal/wal/recovery.go:165–199`, called from `internal/node/storage.go:202–209`. This is a conflict between the recovery rule in SPEC §6.5 and the failure model in §6.6.

**Failure** — A valid PUT stores binary data containing an earlier segment. A crash tears the final frame after the embedded frame but before the end of the PUT. Recovery scans inside that value for frame magic. The embedded frame passes its own checksum, so recovery treats it as evidence of a later synced frame and refuses startup. No actual frame followed the torn one. The node stays down on repeated restarts, even though its earlier log was intact.

**Reproduction** — `TestProbeNested` used the memory filesystem, a no-op and a registration in the first segment, then a PUT with the first segment's bytes followed by 1,024 padding bytes in the second segment. Inject `FaultCrashDuring` on its frame write and reopen with `RestartKeepAll`. Startup returned `wal: corrupt: valid frame at 153 after damage`. With equal-length zero bytes in place of the segment, recovery retained both entries and quarantined 606 bytes. This simulated a partial write with the surviving bytes retained.

**Suggested fix** — Clarify what counts as a later frame. Where the outer header checksum and length are valid, distinguish bytes within its declared payload from subsequent frames. For ambiguous damage, keep refusing startup unless the format can establish frame boundaries independently. Test both an embedded frame in a torn payload and genuine corruption followed by a synced frame.

### X7 · Low · Configuration bypasses the 4,096 pending-proposal ceiling

**Status (step 8b):** FIXED. `pending_proposals` must be from 1 to 4,096 in the configuration and in `node.Open`. Tests: `TestPendingProposalsRange` in both packages, `TestParseRejects`.

**Where** — `internal/config/config.go:229–242`, `internal/server/server.go:167–175`, `internal/node/node.go:137–166,319–323`.

**Failure** — SPEC §9 says at most 4,096 proposals. Validation only enforces positivity. With `limits.pending_proposals` set to 4,097, hold the leader's WAL sync and submit small commands while the first is stuck. The caller's cancellation leaves the slot held while the command can still commit. The node accepts proposal 4,097, exceeding the specified memory bound. Default configuration respects the ceiling.

**Reproduction** — `TestProbePendingCap` used one node with 4,097 configured slots and canceled callers sending barriers. It observed `slots=4097 queued=4096` while one command was in sync.

**Suggested fix** — Validate the range 1 through 4,096 in configuration and node construction. Test the default, a smaller limit and the first disallowed setting.

### X8 · Medium · Canceled snapshot calls accumulate during a slow save

**Status (step 8a):** FIXED. Reproduced first: with one save stuck, the requests of 500 cancelled calls were all still held. Waiting callers now share the next snapshot (D124). Test: `TestSnapshotCallersShareTheNext`.

**Where** — `internal/node/apply_loop.go:104–113,142–151,192–211,249–275`, `internal/server/cluster.go:101–110`.

**Failure** — Start a manual snapshot and stall its worker during image encoding or file sync. Each subsequent TriggerSnapshot call can hand a request to the applier. It appends the request to `s.waiting` and returns from `startIfDue` because `s.saving` is true. The RPC can then time out. Nothing removes its request or buffered reply channel. A single caller repeating this sequence can grow the slice for the duration of the stall, even with only one live RPC at a time. The list is eventually released if saving resumes.

**Reproduction** — Source trace only. A focused test can gate the first save, submit and cancel each later call after handoff, and check the retained waiter count before releasing the worker.

**Suggested fix** — Coalesce callers waiting for the next snapshot onto a shared completion signal and result, or bound admission and remove canceled waiters. Preserve the requirement that the image covers the position applied when each call began.

## Additional mutation trials

**Status (step 8a):** M1, M4 and M5 are in the catalogue as 20, 21 and 22, each with a named detector. **Step 8b:** M3 and M7 are there as 27 and 28. Their detectors are `TestOnceUncertainAlwaysUncertain` and `TestSnapshotChunksMustBeInOrder`.

Each trial makes one change outside the catalogue in `tests/mutations/manifest.tsv`. For example, M1 ran as `GOMAXPROCS=5 SIM_SEEDS=1-1000 go test -overlay .experiments/M1.json -count=1 -timeout 4m ./...`. Each later trial used its own numbered overlay. A survivor passed this command. The race run, extra probes and real-process tests are separate.

Five mutations survived and four were caught. All nine simulation runs completed. The first M4 setup matched two expressions and stopped before changing either. I narrowed it to the serializer and ran M4, M8 and M9 separately. The results below use completed runs only.

| Trial | Change | Repository result and detector |
|---|---|---|
| M1 | Recheck leadership after sending to `n.proposals` and return `ErrNotLeader` on loss | Survived |
| M2 | Clear `maybeSent` on `NOT_LEADER` | Caught by `pkg/client.TestOutcomesOfAWrite/reply_lost,_then_no_leader` |
| M3 | Clear `maybeSent` on `SHUTTING_DOWN` or `READ_FAILED` | Survived. Extra `TestProbeOutcomes` detected it |
| M4 | Serialize a successful CAS session result with `Swapped=false` | Survived. Extra `TestProbeCache` detected it |
| M5 | Apply a lost-term marker to waiters of every term | Survived |
| M6 | Ignore a higher responder term on a snapshot reply unless the echoed term matches | Caught by `internal/raft.TestHigherTerm/SnapshotResponse` in all four roles |
| M7 | Omit the snapshot chunk offset comparison | Survived |
| M8 | Return `ErrShuttingDown` for proposals in a failed driver batch | Caught by `internal/node.TestFailedSyncStopsTheNode` |
| M9 | Translate `ErrOutcomeUnknown` to `NOT_LEADER` in the server | Caught by `internal/server.TestLogsHaveEveryEventAndNoValues` |

### What the survivors missed

- **M1** — Pause the caller immediately after enqueue. Let the leader append, lose leadership and publish the new role before the caller runs again. A second role check could now give a definite refusal even if the entry commits on the next leader. Assert that a queued attempt is resolved by the loop or waiter. `TestFollowerRefusesDuringASlowSync` starts on a follower and never exercises that interval.
- **M3** — A timeout followed by shutdown can become a plain availability error in the mutant. Add shutdown to the lost-reply cases. The extra probe also exercised the shared read-failure branch, which the actual server uses for reads.
- **M4** — The existing snapshot tests exercise retained PUT, batch and CAS mismatch results. A successful CAS needs its own assertion after restore. An image comparison can miss the bug if both images are encoded by the same faulty serializer.
- **M5** — Queue an old step-down, accept a new-term proposal while apply is held, then consume that marker through `Node.applyStep`. Assert the new waiter remains pending. `TestWaiters` supplies its own correct predicate, bypassing the changed production predicate at `internal/node/apply_loop.go:158`.
- **M7** — The existing round-trip tests use the production sender, which supplies sequential offsets. They do not independently test the receiver's offset check.

## Verification

The unmodified archive passed `make check` and `make e2e`. Selected actual output follows. Full logs are `check.log` and `.experiments/e2e.log` under the archive. The first run includes vet, staticcheck, unit and race tests, goleak in the packages that enable it, and simulation. The second includes real process restarts, partitions, lost replies, snapshot catch-up, memory budget and linearizability seeds 1–3. Killing processes leaves the page cache intact. Power loss was simulated only.

```text
    faults_test.go:166: fault schedule: seeds 1 to 1000, 1000 passed in 30.047s, 33 seeds/s, 153575 events/s
--- PASS: TestFaults (30.05s)
--- PASS: TestSeeds (0.19s)
check: ok
```

```text
--- PASS: TestLaggingFollowerGetsASnapshot (7.13s)
--- PASS: TestFullRestart (5.32s)
--- PASS: TestLostReply (0.74s)
--- PASS: TestLinearizableBatchesAndScans (11.16s)
--- PASS: TestMemoryBudget (31.56s)
PASS
```

The targeted probes are observations, so a passing probe can record a defect. Raw observations are in `.experiments/probe.log` (X1–X5 and D114), `probe2.log` (X6–X7) and `probe3.log` (sessions and client retries). The individual mutation logs are `.experiments/M1.log` through `M9.log`. The coverage claims here refer to the original revision and the stated runs only.

## Checked and found sound

- In the default sync mode, I found no vote, append acknowledgement, commit, read result or client success released ahead of a required sync. I followed real and hypothetical terms, vote freshness and per-peer counting through `internal/raft/election.go` and `core.go`, then `internal/node/driver.go:163–311` and `loop.go:153–220`. An earlier group flush precedes a new metadata change, install or truncation. The step's metadata precedes its log work. Split frames sync separately. Feedback is clipped on truncation or cleared on reset. The driver withholds the whole output on failure. The leader counts its own durable position.
- I checked shorter delayed appends, real conflicts, follower commit bounds, current-term majority commit, old successes, duplicate failures, the in-flight sequence and the echoed term. The higher responder term takes priority. ReadIndex waits for a current-term commit, records the commit index and targets the next round. Same-term mismatches can confirm a round. Earlier requests cannot.
- **D114 in both directions** — `internal/node/node.go:302–338,349–375`, `internal/node/loop.go:133–205`, `internal/raft/replication.go:7–15`. In `TestProbeWin`, blocking the election no-op sync left the published role follower. The write and read returned `ErrNotLeader`, both queues stayed empty and no registration appeared after promotion. In `TestProbeLoss`, blocking the higher-term metadata sync left the published role leader. One write and one read queued. Both were refused by the core after release, with the log still ending at the no-op. The check is a hint for admission. It makes no decision about a proposal after enqueue. I found no D114 path that gives a definite refusal for an attempt that can still commit. A refusal applies only to that attempt. M1 illustrates why a second check after enqueue would be unsafe.
- **Apply and leadership changes** — `TestReadWaitsForTheApplier` and the gated probe held reads behind commit until local apply advanced. The core fails reads still waiting for the no-op or quorum on step-down. X3 concerns the later wait. For writes, the loop installs waiters before handing committed ranges to the applier. The applier matches index and term, returns dropped only for a conflicting committed term, and abandons unresolved old-term or snapshot-covered waiters as unknown. The shutdown drain waits for the loop to exit before it distinguishes unresolved proposals from untouched queue entries.
- **Recovery and snapshot interleavings** — I traced lock and identity checks, metadata recovery, newest snapshot verification and WAL continuity through `OpenStorage`. The commit and applied positions start at the snapshot. A surviving suffix needs a fresh commit. A transfer is staged before the loop checks its term and index, so an election or intervening append can make it obsolete. A matching boundary keeps the suffix. Otherwise the driver durably publishes the snapshot before resetting the WAL. A concurrent older local save rechecks its position before publishing. If pruning overtakes the applier, `internal/node/applier.go:61–107` loads a newer image and skips covered entries. I checked the crash tests, `TestInstallDuringLocalSave`, `TestApplier`, catch-up and shutdown tests. I found no path that acknowledged an unsynced install.
- **Sessions** — `internal/kv/state.go:132–164` uses the registration index as ID, refreshes last use on committed retries, rejects lower sequences and executes only higher ones. `internal/kv/image.go` preserves sequence, last use and result. In `TestProbeCache`, a successful CAS was retried at a full session table, snapshotted, restored and retried after another registration. It retained `Swapped=true` and session 2 was evicted as expected. The M4 version lost that result. `TestSnapshotSessionRetry` preserves an intervening overwrite across simulated power loss. `internal/server/server_test.go:220–257` uses the same session for sequence 21 on a replacement leader after 20 writes on its predecessor. The current-term commit rule and ordered apply place a retry after the inherited committed prefix.
- **Timeout followed by refusal** — In `pkg/client/client.go:223–265,281–303,327–357`, a timeout without error detail or an explicit unknown result sets `maybeSent`. Later refusals cannot clear it. `TestProbeOutcomes` tried both first errors followed by each reason number 0 through 10, ending the context on the second attempt. All 22 cases reused the same session and sequence and returned `ErrUncertain` on the original code. This includes a timeout followed by D114's `NOT_LEADER`, overload, shutdown, dropped proposal, invalid, expired and stale results. The client can start a fresh session on expiry or stale sequence only if all earlier attempts were definite refusals. A failure during registration alone cannot have issued the key mutation. A later successful retry can return the cached result. I found no false definite failure across those paths.
- **Concurrency** — I checked sender cancellation and joins, reply channels, waiter locking, proposal-slot release and the ordering of loop exit, peer close, applier join and storage close. I found no data race, deadlock or goroutine left after the exercised shutdown paths. The memory budget test loads a fresh cluster. It does not cover X5, and shutdown leak checks do not bound live waiters during X4 or X8.

## Not checked

Malformed and oversized request review is excluded at the owner's request. I did not run the long simulation, soak, demos, full existing mutation catalogue or physical power-loss tests. I did not force every combination of snapshot installation, election and shutdown, or a successful CAS retry on a replacement leader that had itself just installed the snapshot. The component and failover checks above cover those transitions separately. X8 is based on source inspection. No checker timeout was counted as a pass.
