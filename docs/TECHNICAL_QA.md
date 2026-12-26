# Technical questions and answers

Questions about this project and their answers. Each has two parts:

- **Short answer:** the main point in simple words.
- **Details:** more depth, with links to the code.

New to the terms? The [learning guide](LEARNING_GUIDE.md) explains them from zero. All measured numbers come from [BENCHMARK_RESULTS.md](BENCHMARK_RESULTS.md): one laptop, one SSD, no real network, values of 1 KiB unless stated.

- [The project](#the-project): questions 1 to 3
- [Elections](#elections): 4 to 10
- [Replication and commitment](#replication-and-commitment): 11 to 15
- [Failures](#failures): 16 to 20
- [Reads and consistency](#reads-and-consistency): 21 to 23
- [Storage](#storage): 24 to 31
- [Clients](#clients): 32 to 34
- [Engineering and testing](#engineering-and-testing): 35 to 38
- [Performance and future](#performance-and-future): 39 to 42
- [The seven stories](#the-seven-stories)

---

## The project

### 1. Why build a distributed database?

**Short answer:** To understand how systems like etcd keep data safe when machines fail. A key-value store is the smallest useful example: the commands are simple, so all the difficulty is in keeping several copies the same. The project shows that part from the inside: elections, logs, crashes, and how to test something that fails only in rare moments. It is a learning project. For real use, etcd is the better choice.

**Details:** The scope was fixed at the start in [SPEC.md](../SPEC.md): own Raft, own log, no consensus or storage library. What it deliberately lacks is in [the failure model](CONSISTENCY_AND_FAILURE_MODEL.md#known-limitations).

### 2. What problem does consensus solve?

**Short answer:** Several machines must agree on one order of changes, although some of them can crash and messages can be lost. If each machine decided alone, the copies would drift apart. Consensus gives a list that all agree on, and nothing on that list is ever taken back. With the same list, every machine can compute the same state.

**Details:** This is the replicated state machine. The agreed list is the Raft log ([raftLog](../internal/raft/log.go)), and the state is the map ([`machine.Apply`](../internal/kv/state.go)). See [step 1](LEARNING_GUIDE.md#step-1-the-key-value-state-machine) and [step 9](LEARNING_GUIDE.md#step-9-log-replication).

### 3. Why use Raft?

**Short answer:** Raft was designed to be understood. It splits the problem into parts that you can study one by one: elect a leader, copy the log, keep it safe. The paper says exactly what each node stores and how it reacts to each message, so the code can be compared with it line by line. Paxos solves the same problem, but it leaves more to the person who builds it.

**Details:** The comparison with Figure 2 of the paper, line by line with a test for each, is in [ARCHITECTURE.md](ARCHITECTURE.md#figure-2-line-by-line). Beyond the figure there are PreVote, CheckQuorum and ReadIndex from Ongaro's dissertation (decisions D2, D10 and D11). Membership changes were left out: they add risk and do not help the goal.

---

## Elections

### 4. How does leader election work?

**Short answer:** The leader sends a heartbeat every 50 milliseconds. A follower that hears nothing for a random time between half a second and one second asks the others whether they would vote for it. If a majority agrees, it raises the term, votes for itself, and asks for real votes. Whoever gets a majority leads. Each node has one vote per term and stores it on disk before it answers.

**Details:** [`Core.tick`](../internal/raft/election.go), [`Core.startPreVote`](../internal/raft/election.go), [`Core.startElection`](../internal/raft/election.go), [`Core.onVoteRequest`](../internal/raft/election.go), [`Core.becomeLeader`](../internal/raft/election.go). The diagram is [here](ARCHITECTURE.md#failover). In 20 measured failovers the election itself took about 5 ms. The wait for the timeout was nearly all of the time.

### 5. Why are terms necessary?

**Short answer:** A term is the number of an election. It tells old messages from new ones without using clocks. If a node sees a higher term, it knows that it missed something and steps back. If it sees a lower one, it refuses the message. And because each node votes only once per term, there is at most one leader in each.

**Details:** [`Core.becomeFollower`](../internal/raft/election.go) is the only way into a higher term. Terms also identify entries: the same index and term always mean the same entry. The term is stored in its own small file, which is replaced as a whole ([`metadata.Save`](../internal/wal/meta.go)).

### 6. Why are election timeouts randomized?

**Short answer:** If all followers waited the same time, they would all start an election at the same moment, each vote for itself, and nobody would win. With random times, one of them is usually first and has won before the others wake up. If two do collide, they draw new times and try again.

**Details:** [`Core.resetElectionTimer`](../internal/raft/election.go) draws from 500 to 1,000 ms. The random source is passed in from outside, so that a test with the same seed gives the same run. `TestTimeoutIsRandomInRange`.

### 7. How does a candidate's log affect voting?

**Short answer:** A node refuses to vote for a candidate whose log is behind its own. It compares the term of the last entry first, and then the length. This protects confirmed data. A confirmed entry is on a majority, and a winner needs votes from a majority. So at least one voter has the entry, and that voter refuses anyone who lacks it.

**Details:** [`Core.upToDate`](../internal/raft/election.go). Term first, length second: a longer log with old terms can hold entries that were never confirmed. If the log is empty after a snapshot, the position of the snapshot counts (`TestVoteUsesSnapshotPosition`). [Mutation 02](../tests/mutations/02.patch) removes the check, and `TestStaleCandidate` notices.

### 8. What happens during split votes?

**Short answer:** Nobody has a majority, so nobody leads in that term. The candidates wait for a new random time and try again with the next term. Nothing is lost, it only takes a little longer. With three nodes this is rare.

**Details:** `TestSplitVote` in [scenarios_test.go](../tests/sim/scenarios_test.go) forces one with five nodes. While there is no leader, clients get no answer and retry.

### 9. What do PreVote and CheckQuorum add?

**Short answer:** Both are about nodes with a bad network. PreVote is a trial election without a new term. A node that was cut off cannot raise its term all the time and disturb the others when it returns. CheckQuorum is for the leader: if it does not hear from a majority for a second, it steps down, so that its clients look for a better one.

**Details:** [`Core.onPreVoteRequest`](../internal/raft/election.go) refuses while a leader is alive. [`Core.leaderTick`](../internal/raft/election.go) counts the reachable peers. In the partition of [step 17](LEARNING_GUIDE.md#step-17-network-partitions) the isolated node stays in term 2 while the others go on in term 3. Tests: `TestOneWayLinks`, `TestCheckQuorum`.

### 10. How many nodes can fail?

**Short answer:** With three nodes, one. With five, two. You always need a majority to go on. Four nodes also survive only one failure, so an even number costs more and gives nothing. If too many nodes are down, the cluster stops answering. It does not start to give wrong answers.

**Details:** The quorum is `n/2 + 1` ([core.go](../internal/raft/core.go)). In the measurements, five nodes gave 2,426 writes/s against 2,505 with three (16 clients). On separate machines this would look different, because here all nodes share one disk ([table](BENCHMARK_RESULTS.md#cluster-size)).

---

## Replication and commitment

### 11. How does log replication work?

**Short answer:** The leader gives each write a number and appends it to its log. It syncs it to disk, then sends it to the followers together with the position of the entry before. A follower accepts it only if it has exactly that entry before. It syncs and answers. When a majority has it, the leader applies the write and answers the client.

**Details:** [`Core.onPropose`](../internal/raft/replication.go), [`Core.onPersisted`](../internal/raft/replication.go), [`Core.sendAppend`](../internal/raft/replication.go), [`Core.onAppendRequest`](../internal/raft/replication.go), [`Core.onAppendResponse`](../internal/raft/replication.go). One request with entries is under way per follower. While it runs, new writes collect and go together in the next one.

### 12. What is the log matching property?

**Short answer:** If two logs have an entry with the same number and the same term, then these entries are equal, and so is everything before them. It holds because a leader creates only one entry per number in its term, and because every follower checks the entry before each new one. So one comparison is enough to know that whole logs agree.

**Details:** The check is `c.log.matches(m.PrevLogIndex, m.PrevLogTerm)` in [`Core.onAppendRequest`](../internal/raft/replication.go). If it fails, the leader goes back one whole term at a time ([`Core.nextAfterConflict`](../internal/raft/replication.go)). `TestFigure7` runs the six different logs of Figure 7 of the paper.

### 13. When is a log entry committed?

**Short answer:** When a majority of the nodes has it safely on disk, and it is from the current leader's own term. From then on no future leader can be without it. The leader counts itself too, but only after its own disk sync. Only committed entries change the database and get an answer.

**Details:** [`Core.advanceCommit`](../internal/raft/replication.go). It sorts what each node holds and takes the value that a majority has reached. The leader's own value is `c.persisted`, which moves only after the fsync (`TestLeaderCountsItselfOnlyAfterItsSync`). The followers learn of it with the next message.

### 14. Why can older-term entries not always be committed by counting replicas?

**Short answer:** Because an old entry can be on a majority and still be overwritten. Another node may have a newer term at the end of its log, win the next election, and replace the old entry. So a leader counts copies only for entries of its own term. When one of those is committed, everything before it is safe too. That is why a new leader first writes an empty entry.

**Details:** This is Figure 8 of the Raft paper. [Step 11](LEARNING_GUIDE.md#step-11-quorum-commitment) goes through it with a table. In code it is one condition in [`Core.advanceCommit`](../internal/raft/replication.go). [Mutation 01](../tests/mutations/01.patch) removes it, and `TestFigure8` fails. Even our own test checker got this wrong once: [story 1](#story-1-the-checker-that-was-wrong-at-seed-70017).

### 15. What if the logs of two nodes disagree?

**Short answer:** The leader's log wins. The follower looks for the first entry with the same number but another term, deletes from there on, and takes the leader's entries. That is safe, because such an entry was never committed. But it deletes only on a real conflict. An old message that arrives late must not shorten the log.

**Details:** [`Core.onAppendRequest`](../internal/raft/replication.go), [`Core.truncateFrom`](../internal/raft/replication.go). To cut a committed entry stops the program at once. A real trace is in [step 10](LEARNING_GUIDE.md#step-10-log-conflicts). Test: `TestDelayedShorterAppend`.

---

## Failures

### 16. What happens when a leader crashes?

**Short answer:** The followers notice the silence after half a second to a second, and one of them is elected. It has every confirmed write, because otherwise it would not have won. Clients get a broken connection and retry until they find the new leader. In 20 kills on one laptop, the first new write went through after about 0.7 seconds, and 1.05 at worst.

**Details:** Median 732 ms, worst 1,053 ms, with write-only load of 4 clients ([failover](BENCHMARK_RESULTS.md#failover)). When the old leader returns, it starts as a follower. The five diagrams are in [ARCHITECTURE.md](ARCHITECTURE.md#failover).

### 17. What happens when a leader becomes isolated?

**Short answer:** It still thinks that it leads, but it can do no harm. It cannot confirm writes, because it needs a majority. It cannot answer strong reads, because it asks a majority first. After a second without contact it steps down. The others have elected a new leader with a higher term. When the network heals, the old one follows, and its unconfirmed entries are replaced.

**Details:** [`Core.leaderTick`](../internal/raft/election.go), [`Core.confirmedRound`](../internal/raft/read.go). Tests: `TestIsolatedLeader` with real processes, `TestIsolatedLeaderRead` in the simulator. `make demo-4` shows it live.

### 18. Why does the minority partition reject writes?

**Short answer:** Because it cannot know what the other side is doing. If both sides accepted writes, there would be two different truths, and one of them would have to be thrown away later. Only one side can have a majority, so only that side may go on. The minority says no. That is unpleasant but honest.

**Details:** There is no code that detects a partition. The write is simply never committed. The client gets `ErrUnavailable` if the write was refused, or `ErrUncertain` if the old leader had already accepted it.

### 19. How does a lagging follower recover?

**Short answer:** Usually it just gets the entries that it missed. The leader keeps the last thousand entries even after it cleans up. If the follower was away for longer, the entries it needs are gone. Then the leader sends a snapshot of the whole state, and after that the newer entries.

**Details:** [`Core.replicate`](../internal/raft/replication.go) decides, [`Core.sendSnapshot`](../internal/raft/snapshot.go) starts the transfer. In [step 18](LEARNING_GUIDE.md#step-18-snapshots-and-compaction) a follower at entry 13 gets a snapshot at 10,002. Test: `TestLaggingFollowerGetsASnapshot`; demo 7.

### 20. A node lost its disk. Can it just be started again?

**Short answer:** No, not under its old number. It has forgotten whom it voted for and which writes it had confirmed. The others count on both. It could help to elect a leader without a confirmed write, and that write would be gone. A safe replacement needs a change of membership, which PanchDB does not have. You would copy the data into a new cluster.

**Details:** `panchd` refuses an empty directory unless you pass `--init`. The option `--init-if-empty` skips this protection and is only for disposable demos. See [the warning](CONSISTENCY_AND_FAILURE_MODEL.md#never-restart-a-wiped-node) and [the safer setting](CONSISTENCY_AND_FAILURE_MODEL.md#--init-if-empty-hides-a-lost-disk).

---

## Reads and consistency

### 21. Why are leader-local reads potentially unsafe?

**Short answer:** The leader may no longer be the leader. If it was cut off, the others can have elected a new one and accepted new writes. The old one does not know that yet. If it answered from its own memory, the client would get an old value although a newer one was confirmed. So it has to ask first.

**Details:** Mutation [08](../tests/mutations/08.patch) lets the leader skip the question. `TestIsolatedLeaderRead` and random simulation both notice. Clock-based leases are the other common solution. We did not use them, because they depend on clocks (decision D10).

### 22. How are linearizable reads implemented?

**Short answer:** With ReadIndex. The leader notes how far the log is committed. Then it sends a heartbeat round and waits until a majority answers: that shows that it still led when the read arrived. Then it waits until it has applied everything up to the noted point, and reads its memory. This needs one round of messages, but nothing is written to disk.

**Details:** [`Core.onRead`](../internal/raft/read.go), [`Core.queueRead`](../internal/raft/read.go), [`Node.Barrier`](../internal/node/node.go). Two traps: the round must start *after* the read arrived (`TestReadNeedsARound`), and a new leader must first commit an entry of its own (`TestReadWaitsForTheNoOp`). Read-only with 16 clients: 31,582 reads/s against 2,485 when reads go through the log; the CPU was slowed by heat in the first case ([table](BENCHMARK_RESULTS.md#read-modes)).

### 23. What is the CAP theorem?

**Short answer:** When the network splits, a system has to choose. Either every node answers, and then some answers may be wrong. Or all answers are right, and then some nodes must refuse. PanchDB chooses right answers. The side without a majority refuses. As long as the network works, you do not have to choose.

**Details:** C means linearizability, and A means that every live node answers. PanchDB offers a way out per read: `--consistency stale` answers on any node, marks the result as stale and gives no promise about its age. See [CAP](DISTRIBUTED_SYSTEMS_FOUNDATIONS.md#13-the-cap-theorem).

---

## Storage

### 24. What is write-ahead logging?

**Short answer:** Before you act on a change, you write it to the end of a log and make sure that it is really on the disk. After a crash you read the log and do the changes again. Writing at the end is fast and simple, and an interrupted write can only damage the last piece, which you can recognise and drop.

**Details:** [`logStore.Append`](../internal/wal/log.go), format in [format.go](../internal/wal/format.go). The Raft log is the only log. The database itself lives in memory, so it needs no second one (decision D5).

### 25. How does persistence interact with consensus?

**Short answer:** Raft is safe only if nodes remember what they promised. A vote and a confirmed entry are promises. So the rule is: first sync to disk, and only then send the message. In the code one place, the driver, enforces that order for everything. If a sync fails, the process stops, because it no longer knows what it has promised.

**Details:** [`Driver.Process`](../internal/node/driver.go) returns messages only after all disk work of the batch succeeded. The core says what to store, and the driver stores it and then reports back with `Persisted`. Tests cut the power at each single filesystem call: `TestPowerLossAtEveryCall`, `TestVoteSyncCuts`.

### 26. Why not simply try a failed fsync again?

**Short answer:** Because the second try can lie. On Linux, after a failed fsync, the system may drop the data or mark it as clean. The next fsync then says "all fine" although nothing was written. So after one failure you cannot trust that file any more. The node stops, and the other nodes carry on.

**Details:** [`logStore.fail`](../internal/wal/log.go), decision D8. The same trap exists across a restart, and we fell into it: [story 4](#story-4-trusting-data-after-a-failed-fsync).

### 27. What happens after a full cluster restart?

**Short answer:** Each node reads its snapshot and its log, and starts as a follower. Nobody knows at first which of the last entries count, so nobody shows them. Then a leader is elected, writes one empty entry, and with that everything before it is committed too. All confirmed writes are there again.

**Details:** [`OpenStorage`](../internal/node/storage.go), and `New` in [core.go](../internal/raft/core.go), which sets the commit index to that of the snapshot. Tests: `TestFullRestart`, `TestRestartExposesNothing`. Demo 5.

### 28. What is a snapshot?

**Short answer:** A file with the complete state at one moment: all keys and values, and also the client sessions. It carries the number of the last log entry that it includes. A node can start from it and replay only the entries after it. It is also what a leader sends to a follower that has fallen far behind.

**Details:** [`image.WriteTo`](../internal/kv/image.go), [`store.Save`](../internal/snapshot/store.go). The file is written under a temporary name, synced, read back and checked before it gets its real name. The image is a copy of the map taken under a lock; the file is written while the node goes on.

### 29. Why is log compaction necessary?

**Short answer:** The log grows with every write, even if you always change the same key. Without cleaning up, the disk fills and each restart takes longer. So from time to time the node saves a snapshot and drops the entries that it covers. It keeps the last thousand, for followers that are only a little behind.

**Details:** After 10,000 entries or 64 MiB ([`Default`](../internal/config/config.go)). [`Core.onSnapshotTaken`](../internal/raft/snapshot.go), [`logStore.CompactTo`](../internal/wal/log.go). With 16,384 writes of 4 KiB to 256 keys, the files of a node shrank from 68.1 to 18.9 MB ([table](BENCHMARK_RESULTS.md#disk-use-before-and-after-compaction)).

### 30. How do you tell a torn write from a damaged disk?

**Short answer:** Each write has a checksum, and the next one starts only after the previous one is safely stored. So if the last piece is broken, it was interrupted, and nobody was told about it. It is set aside. But if a broken piece has a good one after it, it had been complete once, and something damaged it. Then the node refuses to start, because it would have to guess.

**Details:** [`invalidTail`](../internal/wal/recovery.go), decision D9. One case cannot be told apart: a synced last frame that goes bad later ([limit](CONSISTENCY_AND_FAILURE_MODEL.md#damage-to-the-last-frame)).

### 31. Why is all data in memory? Why no LSM tree or B-tree?

**Short answer:** Because the project is about consensus, and a map in memory is the simplest state machine that works. The log and the snapshots make it durable. The price is that all data must fit into memory, and that each snapshot writes everything. Large data would need a storage engine on disk below it.

**Details:** [`machine`](../internal/kv/state.go). With 100,000 keys of 16 bytes and values of 100 bytes, the nodes peaked at 98 to 109 MiB of memory ([memory.txt](../tests/integration/results/memory.txt)). A scan sorts all matching keys on every call.

---

## Clients

### 32. What happens if a client times out after a write?

**Short answer:** The client cannot know whether the write happened. Perhaps only the answer was lost. The library retries with the same request number, so the write is not done twice. If the time runs out completely, it returns a special error, "uncertain". It would be wrong to report a failure, because the write may still take effect.

**Details:** [`attempts.err`](../pkg/client/client.go). There are three outcomes: confirmed, uncertain, and definitely not done. One uncertain attempt makes the whole call uncertain (`TestOnceUncertainAlwaysUncertain`). The program `panchctl` uses exit code 4 for it.

### 33. How does request deduplication work?

**Short answer:** Each client has a session, and each write in it has a number. The database remembers the last number and its result for each session. If the same number comes again, it returns the stored result and changes nothing. This memory is part of the replicated state, so a new leader knows it too, and so does a node that starts from a snapshot.

**Details:** [`image.apply`](../internal/kv/state.go). There are at most 10,000 sessions, and the least recently used one goes first. So the promise is: at most once, *within a live session*. A program that crashes and sends its write again has a new session and is not covered.

### 34. What limits protect a node from its clients?

**Short answer:** Everything that a client can fill has a limit: the size of a key, a value and a batch, the number of waiting writes and their total size, waiting reads, and the size of a request before it is even decoded. Above a limit the node says "overloaded" or "invalid" at once. One thing is still open: the number of connections.

**Details:** [`Limits`](../internal/kv/command.go), [`slots.take`](../internal/node/waiters.go), [`tooManyOps`](../internal/server/codec.go), and [story 5](#story-5-a-small-request-that-used-gigabytes). With 512 puts of 1 MiB at once over 16 connections, a node still peaked at 1,102 MiB ([pending.txt](../tests/integration/results/pending.txt)).

---

## Engineering and testing

### 35. What concurrency problems were encountered?

**Short answer:** The interesting ones were not classic data races. They were about order. A follower held client requests while it waited for its disk, although it was only going to refuse them. A status answer mixed numbers from two moments. A shutdown could hide a disk error that came at the same time. And waiting snapshot requests piled up during a slow save.

**Details:** [Story 3](#story-3-the-odd-line-on-the-dashboard) has the first. The others are X2, X1 and X8 in [REVIEW.md](history/REVIEW.md), with the fixes in [`Server.Status`](../internal/server/cluster.go), [`Node.stop`](../internal/node/node.go) and [`Node.nextSavePoint`](../internal/node/apply_loop.go). Tests: `TestFollowerRefusesDuringASlowSync`, `TestStatusIsConsistent`, `TestLateStorageErrorIsReported`, `TestSnapshotCallersShareTheNext`.

### 36. How were race conditions prevented?

**Short answer:** Mostly by design. One goroutine owns the consensus state, and everything else talks to it through channels. So there are no locks in the core and nothing to forget. The slow work, applying and writing snapshots, runs in other goroutines that get finished pieces in a fixed order. And all tests also run with Go's race detector.

**Details:** [`Node.runLoop`](../internal/node/loop.go) owns the core, [`Node.runApplier`](../internal/node/apply_loop.go) owns the order of applying. The core has no goroutines, clock or I/O at all, and `TestPurity` checks that. `make check` includes `make race`. `goleak` looks for goroutines that never end. The race detector sees only what a test runs, so this is evidence and no guarantee.

### 37. How was linearizability tested?

**Short answer:** Clients record every call: when it started, when it ended, and what came back. Meanwhile we kill, freeze and cut off nodes. Then a checker called Porcupine looks for one order of all calls that explains the answers. If there is none, there is a bug. We do this with real processes, and in a simulator that can replay every failure exactly.

**Details:** The recorded soak ran for 30 minutes on three real processes with ten kinds of faults: 1,169 windows, all linearizable, none inconclusive ([soak.txt](../tests/integration/results/soak.txt)). The simulator passed 69,034 seeds in 30 minutes ([long.txt](../tests/sim/results/long.txt)). Code: [tests/linear](../tests/linear), [linearizable_test.go](../tests/integration/linearizable_test.go), [tests/sim](../tests/sim). A checker that runs out of time counts as a failure of the run, not as a pass.

### 38. How do you know that the tests are any good?

**Short answer:** We tested them. There is a list of 33 broken versions of the code. Each one breaks a single rule, for example "vote before you sync". For each, one named test must fail. All 33 are caught. This shows more than code coverage, because covered code can still be wrong without anyone noticing.

**Details:** [tests/mutations](../tests/mutations/README.md), results in [mutants.txt](../tests/sim/results/mutants.txt). Each broken version that the simulator can run is also tried with 1,000 random seeds. Four of them were *not* found that way: 15, 21, 24 and 25. So random testing alone has blind spots.

---

## Performance and future

### 39. What are the performance bottlenecks?

**Short answer:** For writes, the disk. Each write waits for two disk syncs in a row, one on the leader and one on a follower. With one client that is about 2.7 milliseconds. Many clients share a sync, so the throughput grows from about 350 to 8,400 writes per second. For reads it is the processor, and the round of messages. And when there are writes, the reads wait for the disk too.

**Details:** 354 writes/s and p50 2.68 ms with 1 client; 8,377 writes/s and p50 7.33 ms with 64 clients. Without fsync it is 27,013 against 2,471 writes/s (16 clients; that mode is not durable). With 25 ms of added delay in each direction, 198 writes/s with 16 clients, because only one request per follower is under way ([report](BENCHMARK_RESULTS.md)). For the reads see [story 7](#story-7-reads-that-slow-down-under-writes).

### 40. How does it compare with etcd?

**Short answer:** In one small test on one laptop, writes were about equal, and etcd was a little ahead. For pure reads etcd was clearly faster. But this is one laptop, one disk, no network, and one kind of load. It hides etcd's strengths, such as several requests in flight. And etcd has years of use and many features that PanchDB lacks. The comparison is not a win for PanchDB.

**Details:** Three nodes, 16 clients, 1 KiB: writes 2,530/s against 2,645/s for etcd 3.6.5, reads 31,662/s against 38,595/s. The mixed loads have no stable order. The report lists [where the comparison is imperfect](BENCHMARK_RESULTS.md#where-the-comparison-is-still-imperfect).

### 41. How could the system be improved?

**Short answer:** Three things first. Let the leader write its disk and send to the followers at the same time. Allow several requests in flight per follower, which matters on a real network. And move the disk writes out of the event loop, so that reads do not wait for them. After that, changing the members of the cluster while it runs.

**Details:** The first would change decision D13, which sends an entry only after the leader has synced it. Raft allows the overlap (section 10.2.1 of Ongaro's dissertation), but the present order was easier to reason about. Smaller ones: a sorted index for scans, versions for CAS, a limit for connections. None of them was tried, so there are no numbers.

### 42. What would be required for production deployment?

**Short answer:** A lot. Encryption and login. Adding and replacing nodes, because today a lost disk means a new cluster. Backup and restore. Data larger than memory. Upgrades without a stop. Tests on several real machines, with real power failures. And time: years of use find what tests do not. If you need this today, use etcd.

**Details:** The gaps are listed in [the failure model](CONSISTENCY_AND_FAILURE_MODEL.md#known-limitations). Power loss was tested only in simulation. The longest run with real processes was 30 minutes.

---

## The seven stories

Each has the same shape: what happened, the cause, the lesson.

### Story 1: The checker that was wrong at seed 70017

**Short answer:** At seed 70017 our simulator reported that a leader lacked a committed write. It looked like a serious bug in the consensus code. It was not. The *checker* was wrong. It counted a write as committed because three of five nodes had it. But that was an old entry, spread by a later leader, and Raft says that such an entry does not count yet. The database was right and the test was wrong. The lesson: when a test fails, suspect both sides.

**What happened.** With five nodes, entry 12 of term 1 had reached nodes 5 and 1 in term 1. Node 3 had led term 2 without it. Then node 1, the leader of term 3, copied it to node 2, so three of five had it. At this moment the checker took the entry for committed in term 1. It looked back at the later leaders and stopped the run: "leader completeness: leader in term 2 lacked 12". That leader was node 3.

**Who was right?** To find out, the run was continued from this moment, with the counting corrected and only nodes 3, 4 and 5 connected. Node 3 won term 4, and its own entry 12, of term 2, replaced the old one on node 5. No other check failed, because Raft allows this (section 5.4.2 of the paper). So the entry had never been committed, and node 3 had done nothing wrong as the leader of term 2.

**The cause.** The checker counted the copies that existed at one moment. That is just the mistake of Figure 8 in the Raft paper: an entry of an old term on a majority is not committed. The same rule that the code has to follow had been broken in the test. The old checker also had the opposite flaw: it needed the leader of that term to be up, so a crash could hide a real loss.

**What was changed.** An entry of term T now counts as committed once a majority have each held it durably *while their own term was T*. The checker keeps this as history (decision D62, [check.go](../tests/sim/check.go)). `TestOldEntrySpreadByLaterLeader` plays the events of the seed and of the continuation, and also the version in which the copy arrives in term 1 and *does* count.

**The lesson.** A checker is a second implementation of the rules, and it can be wrong. Do not weaken it until the alarm stops. Find out which side is right, and keep the case as a test.

### Story 2: The stale reply that random testing found

**Short answer:** A long random run of the Raft core failed. A node had been leader, lost, and become leader again later. Then a very late reply to one of its *old* messages arrived, and it took it for an answer to the present. That could have confirmed a read that nobody had confirmed. The fix: each reply now repeats the term of its request.

**What happened.** The leader sends a request in an early term. It is delayed. Elections pass, and the same node leads again. Now the old request reaches a follower. The follower refuses it, and as Raft demands, the refusal carries the *current* term. To the leader this looks like a fresh answer from a peer that recognises it.

**The cause.** The leader checked the term of the reply, but not the term of the request that was being answered. The false answer could confirm a read round, count as contact with a majority, or free a slot for the next message.

**What was changed.** Append and snapshot replies echo the term of the request, and the leader ignores a reply to a request of another term ([`Core.answersThisLeader`](../internal/raft/replication.go), decision D48). Tests: `TestRefusedOldAppendConfirmsNothing`, `TestRefusedOldSnapshotChangesNothing`, `TestOldTermReplies`.

**A second part.** When this rule was broken on purpose (mutation 17), the random simulator did *not* notice at first. With its frequent crashes and short delays, a reply to an earlier term almost never reached a node that led again. So it got a second fault profile, "storm": messages that outlive an election, leaders that are cut off with a slow clock, and one node that often leads again (decision D63). In the recorded run, it finds the mutation at seed 971 ([mutants.txt](../tests/sim/results/mutants.txt)).

**The lesson.** People test the cases that they imagine. Random testing finds others, but only if its faults leave room for them. Check that too.

### Story 3: The odd line on the dashboard

**Short answer:** Nothing was broken. All tests passed. But on the dashboard, the latency of one node climbed. The cause was a single read that the node only had to *redirect*. A redirect needs no work at all, so why was it slow? The follower put each request into the queue of its event loop, and that loop waits while the disk syncs. So the client waited for a slow disk just to hear "I am not the leader". Now a follower refuses at once.

**What happened.** In the latency graph, the p99 line of one node climbed. Only one request was behind it: a read that the node had redirected, because it was not the leader. There were few requests in the window of the graph, so a single slow one was enough to move the p99. Reproduced on a running cluster, slow reads ended together with a slow write of the log.

**The cause.** A follower has one event loop. It handles messages, and it waits for each fsync. Every client request went through this loop, also on a node that was certain to refuse it. With a slow sync, the refusal was slow.

**What was changed.** A node that did not lead after the last batch of its loop refuses before it queues anything ([`Node.leads`](../internal/node/node.go), used in [`Node.Propose`](../internal/node/node.go) and [`Node.Barrier`](../internal/node/node.go); decision D114). The information can be a moment old. That is safe: it can only refuse too much, and the client asks again. `TestFollowerRefusesDuringASlowSync` blocks the disk and expects the refusal anyway.

**The lesson.** Follow up small oddities, even if every test is green. And a high percentile over few requests can be one single request, so look for that request.

### Story 4: Trusting data after a failed fsync

**Short answer:** We had the rule "never retry a failed fsync, stop the process". Good. But then somebody starts the process again. The new process reads the log, finds the data, syncs it, and gets "OK". That *is* a retry, only spread over two processes. The data may never reach the disk. And our simulated disk did not show it, because it was kinder than a real one. We made the simulated disk harsher, and changed recovery.

**What happened.** The second review described the sequence ([finding C1](history/REVIEW-2.md)): an fsync fails, the process stops and is restarted, the machine stays on. The operating system can still show the data although it has marked it as stored. The restarted node can then confirm the entry to the leader. If the power fails now, the entry is gone, although it may have been counted for a majority.

**The cause.** There were two. Recovery called fsync again on the old file (decision D35). And the simulated filesystem threw the unsynced data away when a sync failed, so the dangerous state, *visible but not durable*, never occurred in a test.

**What was changed.** The memory filesystem now keeps such data visible or drops it, at random, and no later sync makes it durable ([memory.go](../internal/vfs/memory.go), D115). Recovery trusts nothing: it copies the good content into *new* files and syncs those ([`logStore.renew`](../internal/wal/recovery.go), D116). `TestRecoveredStateIsDurable` checks it with a fault at each call, and mutation 26 brings the old bug back to see that it is caught.

**Honest limits.** This was reasoned out and simulated. It was not reproduced on a real disk. Two rare cases remain and are [documented](CONSISTENCY_AND_FAILURE_MODEL.md#two-rare-states-after-a-failed-directory-sync).

**The lesson.** A simulator is only as good as its pessimism. When you fake a disk, fake the worst that a real one may do.

### Story 5: A small request that used gigabytes

**Short answer:** A single request of 16 megabytes made a node use about 1.6 gigabytes of memory. It was a batch with four million *empty* operations. On the wire, an empty operation takes a few bytes. Decoded, it becomes a Go object that is about a hundred times larger. We had a limit of 128 operations, but we checked it after decoding. Worse, if a node died of it, the client sent the same request to the next node. Now we count before we decode.

**What happened.** The second review measured a peak of 1,628 MB for one such batch ([finding C2](history/REVIEW-2.md)). Measured again before the fix, it was 1,573,844 kB, and the answer was a polite "the limit is 128" ([zzwire-before-memory.txt](../tests/integration/results/zzwire-before-memory.txt)). If a node dies from it, the client sees a broken connection. It cannot know whether its write happened, so it goes to the next node, with the same request.

**The cause.** The limit existed, but in the wrong place. gRPC decodes the whole message before the handler sees it.

**What was changed.** The largest accepted request now follows from the configured limits (D128). A codec counts the operations in the raw bytes and does not decode a batch with too many ([`tooManyOps`](../internal/server/codec.go), D129). Few large requests are decoded at once (D130). The client refuses such a batch itself (D131). For 64 batches at once, each of the largest size that is accepted now (about 2 MiB) and full of empty puts, the peak rose by 9,651 MiB before and by 126 MiB after ([before](../tests/integration/results/requests-before.txt), [after](../tests/integration/results/requests.txt)).

**The lesson.** A limit protects only from the point where it is checked. Ask for each input: what does it cost *before* I look at it? And ask what your retry does with a request that kills servers.

### Story 6: A stored value that could block a restart

**Short answer:** Our recovery had a clever rule: if there is a valid record after a broken one, the disk is damaged, so refuse to start. But what if a customer stores a *copy of a log file* as a value? Then the bytes of a valid record are inside a normal write. If the power fails during that write, recovery finds the "valid record" in the broken part and refuses to start, for ever. Now each record's checksum includes its position, so a copy somewhere else is not valid.

**What happened.** Both reviews found this independently. The write had never been confirmed. It should have been dropped as an ordinary torn write. The node stayed down instead, at every start.

**The cause.** Data and format were not kept apart. The search for "a valid frame after the damage" looked at bytes that a client controls.

**What was changed.** The checksum of a frame's header also covers the number of its file and its offset in the file ([`place.checksum`](../internal/wal/format.go), D117). They are not stored, because the reader knows them. The format version went up to 2 (D118). Tests: `TestEmbeddedFrame`, `TestDamageBeforeASyncedFrame`.

**Honest limits.** A checksum is no signature. Somebody who can predict where a value will be stored could still forge a frame. The node would then refuse to start after a torn write. It would not accept the forged data.

**The lesson.** Users store everything, also your own file format. If you search through bytes that come from outside, they can answer you.

### Story 7: Reads that slow down under writes

**Short answer:** Strong reads do not touch the disk. Still, they get much slower when there are writes: with 16 clients the median goes from about half a millisecond to one and a half with 5 percent writes, and to six with half writes. The reason is the event loop. Each read needs a majority to confirm the leader, and that message waits in the same loop that is busy syncing the disk. The fix would be to move the disk work out of the loop.

**What happened.** The final measurements showed it: linearizable reads with 16 clients on three nodes took 0.461 ms (p50) alone, 1.57 ms with 5% writes, and 6.04 ms with 50% writes in the first pass ([write latency and fsync](BENCHMARK_RESULTS.md#write-latency-and-fsync)).

**The cause.** [`loop.process`](../internal/node/loop.go) handles a batch and calls [`Driver.Process`](../internal/node/driver.go), which returns only after the fsync. A read round that arrives meanwhile has to wait, on the leader and on the followers. This simple order is what makes the code easy to check: nothing leaves before the disk is done.

**What would fix it.** None of this is built or measured.

- **Write the log in another goroutine.** The loop goes on with heartbeats and read rounds during an fsync. Messages that depend on the unsynced data must still wait, so each message has to know what it depends on. This makes the ordering rules harder, and the simulator would have to cover them.
- **Leader leases.** The leader answers without asking for a short time after each confirmed round. This is fast, but it trusts clocks, and decision D10 rejected it.
- **Reads on followers.** They spread the load, but each still needs a read index from the leader.

The first is the preferred one: it keeps the guarantees, and it does not depend on clocks.

**The lesson.** "Reads do not need the disk" was true for the algorithm and false for the program. Measure mixed loads, not only pure ones.
