# Architecture

Only the Raft core is described so far. Later steps add the other sections.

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
