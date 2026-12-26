# Learning guide

This guide takes you from "I have never heard of consensus" to "I can explain this code and find a bug in it". It assumes that you can read simple Go. It assumes nothing about databases or distributed systems.

## How to use it

Each of the 20 steps has the same parts:

- **Picture:** an everyday comparison.
- **The real thing:** the proper terms, in **bold** where they first appear.
- **In the code:** what to read, in which order.
- **See it:** commands for a running cluster.
- **Common mistake:** what people get wrong when they build this.
- **Check yourself:** questions. Answer aloud before you open the answers.

Take the steps in order, because each uses the ones before. Do not try to understand every line of a file at the first visit. Read the functions that the step names, and go on.

| Step | Topic | Time | Step | Topic | Time |
|---|---|---|---|---|---|
| [1](#step-1-the-key-value-state-machine) | Key-value state machine | 40 min | [11](#step-11-quorum-commitment) | Quorum commitment | 60 min |
| [2](#step-2-the-persistent-log) | Persistent log | 40 min | [12](#step-12-applying-entries) | Applying entries | 45 min |
| [3](#step-3-write-ahead-logging-and-fsync) | Write-ahead logging, fsync | 60 min | [13](#step-13-strong-reads) | Strong reads | 60 min |
| [4](#step-4-remote-calls) | Remote calls | 40 min | [14](#step-14-client-retries) | Client retries | 50 min |
| [5](#step-5-the-state-of-a-node) | State of a node | 50 min | [15](#step-15-leader-failover) | Leader failover | 40 min |
| [6](#step-6-leader-election) | Leader election | 60 min | [16](#step-16-recovery-of-a-node) | Recovery of a node | 60 min |
| [7](#step-7-terms-and-votes) | Terms and votes | 45 min | [17](#step-17-network-partitions) | Network partitions | 45 min |
| [8](#step-8-heartbeats) | Heartbeats | 30 min | [18](#step-18-snapshots-and-compaction) | Snapshots, compaction | 60 min |
| [9](#step-9-log-replication) | Log replication | 60 min | [19](#step-19-testing-for-correctness) | Correctness testing | 75 min |
| [10](#step-10-log-conflicts) | Log conflicts | 50 min | [20](#step-20-measuring-and-watching) | Measuring, watching | 45 min |

That is about 17 hours, plus 5 to 10 hours for the [exercises](#debugging-exercises). The times are rough guesses for a first reading and were not measured. One or two steps a day is a good pace.

## The picture that we will use

A small office keeps one list of facts, such as "the colour is red". People come to the counter to ask for a fact or to change one.

One clerk with one notebook would do, until the clerk is ill or the notebook burns. So there are **three clerks**, each with an own notebook. Now they have a new problem: the three notebooks must say the same.

Their rules, in short:

1. The clerks elect a **boss**. Only the boss accepts changes.
2. The boss writes a change into the own notebook, and tells the others to write it down too.
3. When two of the three have it **in ink**, the change counts. Only then does the customer hear "done".
4. If the boss is not heard from for a while, the others elect a new one.

The whole of PanchDB is these four rules, plus everything that can go wrong with them.

| In the office | In PanchDB | Term |
|---|---|---|
| clerk | a `panchd` process | node |
| notebook | files in the data directory | log |
| numbered line in the notebook | one change | log entry, with an index |
| boss | the node that accepts writes | leader |
| "boss number 4" | election number | term |
| two of three | more than half | majority, quorum |
| in ink | synced to the disk | durable |
| the list of facts on the wall | the map in memory | state machine |

## Before you start

You need Linux, Go (the version in [go.mod](../go.mod)), Make and Python 3.

```bash
make build        # builds bin/panchd and bin/panchctl
make up           # starts three nodes on this machine
bin/panchctl status
```

You should see one leader and two followers:

```text
Each row is that node's own view. The rows can disagree.
ENDPOINT        NODE  ROLE      TERM  LEADER  COMMIT  APPLIED  LAST  SNAPSHOT  KEYS  SESSIONS  NOTES
127.0.0.1:8001  1     leader    1     1       1       1        1     0         0     0         fault injection enabled
127.0.0.1:8002  2     follower  1     1       1       1        1     0         0     0         fault injection enabled
127.0.0.1:8003  3     follower  1     1       1       1        1     0         0     0         fault injection enabled
```

This table is your window into the system. You will understand every column by step 18. The leader can be another node for you: an election is a race. **In the traces below, node 1 leads first.** They come from one real session of commands. Your numbers can differ a little.

At the end, `make down` stops the cluster and keeps its data. `make reset` deletes the data after you type `RESET`.

Some useful commands for later:

```bash
pkill -9 -f native-3/node1.yaml      # kill node 1 at once, like a crash
make up                              # start what is missing
bin/panchctl fault isolate 1         # cut node 1 off from the other nodes
bin/panchctl fault clear             # heal the network
```

---

## Step 1: the key-value state machine

*About 40 minutes.*

**Picture.** The list of facts on the wall. A clerk changes it only by following a written instruction: "write red next to colour". Two clerks who start with an empty wall and follow the same instructions in the same order end with the same wall.

**The real thing.** The list is a map from keys to values. The rule "same start, same commands, same order, same result" makes it a **state machine**. For this to hold, each command must be **deterministic**: it may not use the clock, a random number or a setting of this one machine. This is the idea on which everything else rests. If we get the same commands in the same order to all nodes, we have copies. We never copy the map itself in normal operation.

The commands are put, delete, compare-and-swap (**CAS**: "write blue, but only if it says red now") and batch.

**In the code.**

1. [`Command`](../internal/kv/command.go): what an instruction looks like.
2. [`machine.Apply`](../internal/kv/state.go): takes the next instruction. Note the check that no index is skipped.
3. [`image.write`](../internal/kv/state.go): what each command does to the map.
4. [`codec.Encode`](../internal/kv/codec.go): turns a command into bytes, because it will go to disk and over the network.

**See it.**

```bash
bin/panchctl put colour red
bin/panchctl cas colour red blue       # OK
bin/panchctl cas colour red green      # not swapped: the current value is "blue"
bin/panchctl batch put a 1 put b 2 delete colour
bin/panchctl scan
```

**Common mistake.** To check the CAS when the request arrives, and to send "write blue" to all nodes. Two clients could both pass the check before either write is done. Here the comparison is part of the command and happens in `Apply`, when its turn has come. [Exercise 9](#exercise-9-two-winners) shows the bug.

**Why it exists.** It is the only part that a user cares about. All others make sure that it gets the same commands everywhere.

**Check yourself.**

1. Why must `Apply` not use the current time?
2. `MaxSessions` is a constant in the code and not a setting. Why?

<details><summary>Answers</summary>

1. Each node applies the command at another moment. With the clock in the result, the copies would differ.
2. It decides which session is removed when the table is full, so it changes the result of a command. If one node had another value in its configuration, its state would drift away from the others.

</details>

---

## Step 2: the persistent log

*About 40 minutes.*

**Picture.** The wall is wiped every night. But the notebook stays. In the morning the clerk reads it from the first line and does everything again. The wall is back.

A new line goes to the end. Nobody edits an old line.

**The real thing.** The notebook is the **log**: a list of **entries** that only grows at its end. Each entry has an **index** (1, 2, 3 …), a **term** (step 7) and the data of one command. The map is in memory and is lost when the process ends. The log is on disk. Doing the entries again is called **replay**.

Why not write the map itself to disk? A change in the middle of a big file can be interrupted halfway, and then the file is neither old nor new. Adding to the end can only leave an incomplete *end*, which is easy to see and to drop.

**In the code.**

1. [`Entry`](../internal/raft/types.go): index, term, type and data.
2. [`logStore.Append`](../internal/wal/log.go) and `appendFrame` below it: how entries reach the file.
3. [`encodeFrame`](../internal/wal/format.go): the bytes. Entries that are written together form one **frame** with a **checksum**, a number computed from the bytes. If a byte changes, the number does not fit any more.

**See it.** Each write adds to the log:

```bash
bin/panchctl put colour red; bin/panchctl put colour blue; bin/panchctl put size 10
bin/panchctl status
ls -l .data/native-3/node1/wal
```

On a new cluster this gives:

```text
127.0.0.1:8001  1     leader    1     1       7       7        7     0         2     3
```

Three writes, but index 7? Let us count:

| Index | Term | Entry |
|---|---|---|
| 1 | 1 | empty entry of the new leader (step 11) |
| 2 | 1 | open session 2 (step 14) |
| 3 | 1 | put colour red |
| 4 | 1 | open session 4 |
| 5 | 1 | put colour blue |
| 6 | 1 | open session 6 |
| 7 | 1 | put size 10 |

Each run of `panchctl` is a new client and opens a session of its own. The map has 2 keys, but the log remembers all 3 writes.

**Common mistake.** To treat the log as a debug log. It is the truth. The map is only a fast way to look things up.

**Check yourself.**

1. The process is killed. What is lost, the map or the log?
2. Why does an entry have a number, if the order in the file already says where it belongs?

<details><summary>Answers</summary>

1. The map. It is built again from the log.
2. Nodes talk about entries: "do you have number 6?" Also the start of the log is deleted at some time (step 18), so the position in the file is not the number.

</details>

---

## Step 3: write-ahead logging and fsync

*About 60 minutes.*

**Picture.** The clerk writes with a pencil that fades within a minute, unless it is sprayed with fixative. Spraying takes much longer than writing. A careful clerk says "done" only after spraying. A clever clerk collects a few lines and sprays them all at once.

**The real thing.** When a program writes to a file, the operating system keeps the bytes in memory, in the **page cache**, and stores them some time later. If the power fails before that, they are gone. The call **fsync** waits until the disk has them. Data that survives a power loss is **durable**.

A **write-ahead log** (WAL) follows one rule: first make the change durable in the log, then act on it. In PanchDB "act" means every step that somebody else can see: an answer to a client, a vote, a message to a peer.

fsync is slow. On the test machine the median was [1.05 ms](BENCHMARK_RESULTS.md#write-latency-and-fsync) (one writer, one laptop SSD). So writes that wait at the same time share one: **group commit**. With 64 clients on three nodes, a limit of one event per batch gave 700 writes/s, and the default limit gave 8,401 ([measured on one laptop](BENCHMARK_RESULTS.md#group-commit)).

**What if fsync fails?** Then nobody knows what is on the disk. On Linux, a second fsync may report success although the data was never written. So PanchDB never tries again. The process stops. The other nodes go on.

**In the code.**

1. [`writeSync`](../internal/wal/log.go): write, then fsync.
2. [`logStore.fail`](../internal/wal/log.go): after an error, this log refuses all work.
3. [`loop.gather`](../internal/node/loop.go): collects everything that waits, for one fsync.
4. [`Driver.Process`](../internal/node/driver.go): read the long comment. This is where "first durable, then visible" lives.
5. [vfs.go](../internal/vfs/vfs.go): what the code may expect of a disk.

**A directory is a file too.** If you create a file and fsync it, the *content* is safe, but the *name* may not be. The name is stored in the directory, which needs an own fsync ([`disk.syncDir`](../internal/wal/meta.go)).

**See it.** Metrics are at port 9001 for node 1:

```bash
curl -s 127.0.0.1:9001/metrics | grep -E 'panchdb_fsync_duration_seconds_(sum|count)'
bin/panchctl put x 1
curl -s 127.0.0.1:9001/metrics | grep -E 'panchdb_fsync_duration_seconds_(sum|count)'
```

The count grows. Sum divided by count is the mean time.

**Common mistake.** To test durability with `kill -9`. The page cache belongs to the operating system and survives the process. So the test passes even without any fsync. Only a power loss shows the bug. PanchDB simulates one ([step 19](#step-19-testing-for-correctness)).

**Check yourself.**

1. A program writes, does not call fsync, and is killed with `kill -9`. Is the data lost?
2. Why is it right to stop the whole process after one failed fsync?
3. With 64 clients, why is the throughput much higher than with 1, if each fsync takes the same time?

<details><summary>Answers</summary>

1. No. The operating system still has it and will store it. It would be lost in a power failure.
2. The node cannot know which data is durable, but it must know this to vote and to confirm entries. When it stops, the other nodes still form a majority.
3. Many writes share one fsync.

</details>

---

## Step 4: remote calls

*About 40 minutes.*

**Picture.** The clerks sit in different rooms and send notes by a messenger. The messenger can lose a note, be slow, or deliver a copy twice. If you get no answer, you cannot tell whether your note was lost, the answer was lost, or the other clerk is at lunch.

**The real thing.** Calling a function on another machine is a **remote procedure call** (RPC). PanchDB uses **gRPC**. The messages are described in `.proto` files, and a tool generates the Go code from them (**Protocol Buffers**).

A local call either returns or the program is dead. A remote call has a third result: *no answer*. Most of this project deals with that third result.

A **timeout** turns "no answer" into an error after some time. It does not tell you what happened on the other side.

**In the code.**

1. [raft.proto](../proto/panchdb/v1/raft.proto): the four calls between nodes. Read the comments. [kv.proto](../proto/panchdb/v1/kv.proto): the calls for clients.
2. [`peer.run`](../internal/transport/peer.go): one goroutine for each other node takes requests from a queue and sends them. So a slow node cannot block the others.
3. [`peer.finish`](../internal/transport/peer.go): each request ends once, with an answer or with "failed".
4. [`checkRequest`](../internal/transport/convert.go), [`checkReply`](../internal/transport/convert.go): what comes from outside is checked before the core sees it.

**See it.** Lose half of the messages from node 1 to node 2, and delay the rest:

```bash
bin/panchctl fault link 1 2 --drop 0.5 --delay 20ms
for i in 1 2 3 4 5; do bin/panchctl put k$i v$i; done
bin/panchctl status
bin/panchctl fault clear
```

The writes still work, because the third node answers.

**Common mistake.** To treat a timeout as "it did not happen". The change may be done, and only the answer was lost. [Step 14](#step-14-client-retries) deals with this.

**Check yourself.**

1. You send "add 1 to the counter" and get no answer. Is it safe to send it again?
2. Why does each peer have its own queue and goroutine?

<details><summary>Answers</summary>

1. No. If only the answer was lost, the counter goes up twice. You need a way to recognise the second copy.
2. If one peer hangs, messages to the others still leave in time. Otherwise one slow node could delay heartbeats to all.

</details>

---

## Step 5: the state of a node

*About 50 minutes.*

**Picture.** What does a clerk have to remember overnight? The notebook, the number of the current boss election, and whom they voted for. What may a clerk forget? Who the boss is, and how far everybody has got. They can ask again in the morning.

**The real thing.** The algorithm by which the nodes agree is **Raft**. A node is in one of these **roles**:

- **Follower:** listens to the leader.
- **Candidate:** wants to become leader. PanchDB has a step before it, the **pre-candidate** (step 6).
- **Leader:** accepts writes and sends them to the others.

| Survives a restart | Forgotten at a restart |
|---|---|
| current term, my vote | my role, who leads |
| log | commit index (step 11) |
| snapshot (step 18) | for each peer: how far its log is |

**The most important design choice of this project** is that the Raft logic is a **pure** piece of code. It gets one **event** ("this message arrived", "10 ms went by") and returns **effects** ("store this", "send that"). It has no thread, no clock, no disk and no network. Another part, the **driver**, carries the effects out in a safe order.

Why? You can test such code with a list of events, and get the same result each time. Bugs in distributed systems usually need a rare order of events. Here a test can produce any order.

**In the code.**

1. [doc.go](../internal/raft/doc.go) of the core: the contract, on one page.
2. [`Event`](../internal/raft/event.go) and [`Effects`](../internal/raft/effects.go): everything that goes in and out.
3. [`Core`](../internal/raft/core.go), then [`Core.Step`](../internal/raft/core.go).
4. [`loop.process`](../internal/node/loop.go): the real event loop. One goroutine owns the core, so the core needs no locks.

**See it.** Every row of `panchctl status` is one node's own view. During a failure they disagree, and that is normal. For what a node *does*, look at its log:

```bash
grep -E 'role changed|election' .data/native-3/node1.log
```

**Common mistake.** To update the state in many goroutines under a lock. Then the order of events depends on the scheduler, and a failure cannot be repeated.

**Check yourself.**

1. Why must the vote be on disk?
2. Why may a node forget the commit index?
3. What would you lose if the core wrote to the disk itself?

<details><summary>Answers</summary>

1. A node that restarts and forgets its vote could vote again in the same term, for somebody else. Two leaders could win.
2. It is only knowledge about others. The next leader says how far the log is committed. Until then the node does not show any entry as confirmed.
3. The tests could not control the order of disk and network work so easily, and a run could not be repeated exactly.

</details>

---

## Step 6: leader election

*About 60 minutes.*

**Picture.** The boss calls "all well!" every few minutes. If a clerk hears nothing for a while, they first ask around: "I hear no boss. Would you vote for me?" If a majority says yes, the clerk announces election number 5 and asks for real votes. Two of three votes, the own vote included, make a boss.

What if two clerks announce themselves at the same moment? Each might get one vote, and nobody wins. So every clerk waits a *random* time before trying. Usually one is clearly first.

**The real thing.**

1. A follower that hears no leader for its **election timeout** starts. The timeout is random, here from 500 to 1,000 ms, and is drawn again each time.
2. **PreVote:** it asks "would you vote for me in term T+1?" and changes nothing yet.
3. With a majority of yes, it raises its **term**, votes for itself, stores both, and sends **RequestVote**.
4. With a majority of votes it is leader and tells the others at once.

A node gives its vote only if the candidate's log is **at least as up to date** as its own. This is the rule that keeps confirmed data: compare the term of the last entry, and if equal, the length. A confirmed entry is on a majority. A winner needs votes from a majority. Two majorities share at least one node, and that node refuses anybody who lacks the entry.

**In the code** ([election.go](../internal/raft/election.go), from top to bottom):

1. [`Core.tick`](../internal/raft/election.go), [`Core.resetElectionTimer`](../internal/raft/election.go): there are only three reasons to reset the timer.
2. [`Core.startPreVote`](../internal/raft/election.go), [`Core.onPreVoteRequest`](../internal/raft/election.go).
3. [`Core.startElection`](../internal/raft/election.go), [`Core.onVoteRequest`](../internal/raft/election.go), [`Core.upToDate`](../internal/raft/election.go).
4. [`Core.onVoteResponse`](../internal/raft/election.go), [`Core.becomeLeader`](../internal/raft/election.go).

**A trace.** Node 1 leads term 1, and all logs end at (index 7, term 1). Node 1 is killed.

| Moment | Node 2 | Node 3 |
|---|---|---|
| start | follower, term 1 | follower, term 1 |
| its timer ends first | | pre-candidate, still term 1: "would you vote for me in term 2? My log ends at (7, 1)" |
| | hears no leader either; (7, 1) is as good as its own: yes | |
| | | two of three: candidate, term 2, vote for 3, **sync**, RequestVote |
| | term 2, vote for 3, **sync**, granted | |
| | | two of three: leader of term 2 |

**See it.**

```bash
grep -h -E 'role changed|election' .data/native-3/node*.log | sort | tail
```

From the start of a real cluster (time shortened):

```text
{"time":"…44.979","msg":"role changed","from":"follower","to":"pre_candidate","term":0}
{"time":"…45.098","msg":"election started","term":1}
{"time":"…45.099","msg":"election started","term":1}
{"time":"…45.108","msg":"election won","term":1}
{"time":"…45.108","msg":"election lost","term":1}
```

Two nodes started 1 ms apart in the same term. One won and the other lost. Only one *can* win, because the third node has one vote.

**Common mistake.** To reset the timer on every message. Then a candidate that can never win keeps the others from trying. [Exercise 2](#exercise-2-the-candidate-with-the-old-notebook) is about another classic: forgetting to compare the logs.

**Check yourself.**

1. Five nodes, two are down. Can a leader be elected?
2. Why random timeouts?
3. What is PreVote good for?

<details><summary>Answers</summary>

1. Yes. Three of five are a majority.
2. So that candidates rarely start at the same time and split the votes. If it happens anyway, they try again with new random times.
3. A node that was cut off would otherwise raise its term again and again. When it returned with its high term, it would force the working leader to step down. With PreVote it cannot raise its term, because nobody answers.

</details>

---

## Step 7: terms and votes

*About 45 minutes.*

**Picture.** Each election has a number. A note from "boss number 3" is worthless when you know of boss number 4. Nobody needs a clock to see which order is newer.

**The real thing.** The **term** is a number that only grows. Each message carries the sender's term.

- A message with a *lower* term comes from the past. It is refused.
- A message with a *higher* term means "you missed something". The receiver takes over the term and becomes a follower.
- In one term, a node votes for at most one candidate. So a term has at most one leader. Some terms have none.

Terms replace clocks. Clocks of different machines are never exactly equal, and "later" cannot be trusted. A higher term is later without doubt.

**In the code.**

1. [`Core.becomeFollower`](../internal/raft/election.go): the only place where a higher term is taken over.
2. The vote and the term are one small file: [`metadata.Save`](../internal/wal/meta.go). It is replaced as a whole, so it is always completely old or completely new.
3. [`batch.step`](../internal/node/driver.go): `Meta` is saved before any message leaves.

**See it.** The 24 bytes of the file, here from a node in term 5 that voted for node 3:

```bash
xxd .data/native-3/node1/meta
```

```text
00000000: 504d 5431 0500 0000 0000 0000 0300 0000  PMT1............
00000010: 0000 0000 8873 e7f8                      .....s..
```

`PMT1` names the format. Then come 8 bytes for the term (`05`), 8 bytes for the vote (`03`), and 4 bytes of checksum.

**Common mistake.** To answer a vote request first and store the vote a moment later. If the power fails in between, the node votes twice in one term. [Exercise 3](#exercise-3-a-vote-written-in-pencil) shows it.

**Check yourself.**

1. Can two nodes believe at the same time that they are the leader?
2. Why is that not a disaster?

<details><summary>Answers</summary>

1. Yes, in *different* terms. An old leader that is cut off does not know yet that a new one was elected.
2. The old one cannot reach a majority. It cannot confirm a write, and it cannot confirm a strong read. After a while it steps down.

</details>

---

## Step 8: heartbeats

*About 30 minutes.*

**Picture.** "All well!" from the boss, every few minutes. It keeps the others from starting an election. It also works the other way: a boss who hears no answers knows that they talk to an empty room, and steps down.

**The real thing.** A **heartbeat** is an AppendEntries message without entries. The leader sends one to each follower every 50 ms. It carries the term, the commit index, and a number for reads (step 13).

A follower that hears one resets its election timer. The timeout is 10 to 20 times the interval, so a few lost heartbeats do no harm.

**CheckQuorum:** a leader that hears from no majority for 1,000 ms steps down.

**In the code.** [`Core.leaderTick`](../internal/raft/election.go) does both. [`Core.followLeader`](../internal/raft/election.go) is the other side. The times are in [`Default`](../internal/config/config.go).

**See it.** Cut the leader off and watch it give up (use the leader's number):

```bash
bin/panchctl leader
bin/panchctl fault isolate 1
sleep 2
bin/panchctl status
bin/panchctl fault clear
```

**Common mistake.** An election timeout close to the heartbeat interval. Then a short pause, such as a slow disk, starts an election although nothing is broken.

**Check yourself.**

1. What does a shorter election timeout improve, and what does it make worse?
2. Why does the leader step down by itself? The others elect a new one anyway.

<details><summary>Answers</summary>

1. A crash is noticed sooner. But short pauses are mistaken for crashes more often.
2. So that clients that are connected to it get a clear refusal soon, and go to the new leader. Otherwise their writes would wait.

</details>

---

## Step 9: log replication

*About 60 minutes.*

**Picture.** The boss dictates: "After line 6, which was made under boss 2, write line 7." A clerk whose last line is not "6, boss 2" says "stop, mine is different". So two notebooks that agree on one line agree on everything before it.

**The real thing.** The leader sends **AppendEntries**: new entries, and the index and term of the entry *before* them (`prevLogIndex`, `prevLogTerm`). The follower accepts them only if it has exactly that entry. This gives the **log matching property**: if two logs have an entry with the same index and term, they are equal up to that point.

For each follower the leader keeps two numbers:

- **nextIndex:** what to send next. A guess.
- **matchIndex:** up to where the follower is known to be equal. A fact.

**A trace.** One write on a healthy cluster, term 1. All logs end at 6, and everything through 6 is committed.

| # | Who | What |
|---|---|---|
| 1 | leader (node 1) | puts entry (7, term 1) into its log and syncs it |
| 2 | leader | sends to 2 and 3: prev = (6, term 1), entries = [7], commit = 6 |
| 3 | node 2 | has (6, term 1). Appends 7, syncs, answers "success, prev 6, 1 entry" |
| 4 | leader | matchIndex of node 2 is now 6 + 1 = 7 |
| 5 | leader | itself and node 2 have 7. That is a majority: commit = 7. Applies it, answers the client |
| 6 | node 3 | answers a little later. Nothing more is needed |
| 7 | leader | the next message says commit = 7, and the followers apply it |

Between 5 and 7 the followers are one step behind. In the real session, `status` came at just that moment:

```text
127.0.0.1:8001  1     leader    1     1       7       7        7
127.0.0.1:8002  2     follower  1     1       6       6        7
127.0.0.1:8003  3     follower  1     1       6       6        7
```

LAST is 7 everywhere, but the followers do not know yet that 7 is committed.

**In the code** ([replication.go](../internal/raft/replication.go)): [`Core.onPropose`](../internal/raft/replication.go) → [`Core.onPersisted`](../internal/raft/replication.go) → [`Core.replicate`](../internal/raft/replication.go) → [`Core.sendAppend`](../internal/raft/replication.go) → on the follower [`Core.onAppendRequest`](../internal/raft/replication.go) → back on the leader [`Core.onAppendResponse`](../internal/raft/replication.go) → [`Core.matched`](../internal/raft/replication.go).

**See it.** Stop one follower, write, and let it return:

```bash
pkill -9 -f native-3/node2.yaml       # any follower
for i in 1 2 3; do bin/panchctl put late$i x; done
bin/panchctl status
make up
bin/panchctl status                   # LAST is equal again
```

**Common mistake.** On an old, delayed message that ends earlier than the log, to cut the log to that length. The follower would delete entries that it has confirmed. [Exercise 4](#exercise-4-the-late-letter).

**Check yourself.**

1. Why does the leader send the entry *before* the new ones?
2. A follower gets the same message twice. What happens the second time?

<details><summary>Answers</summary>

1. So that the follower can check that both logs are equal up to there. Without it, a gap or a different history would go unnoticed.
2. It already has these entries with the same terms, skips them, and answers success again.

</details>

---

## Step 10: log conflicts

*About 50 minutes.*

**Picture.** The boss wrote line 11 and fell ill before anybody else copied it. A new boss is elected, and *their* line 11 says something else. When the first boss comes back, line 11 in the old notebook must be torn out. That is fine: no customer was ever told "done" for it.

**The real thing.** An entry that is not committed can be replaced. When a follower finds an entry with the same index and another *term*, it deletes this entry and everything after it, and takes the leader's.

How does the leader find the point where the logs agree? It starts at the end. If the follower refuses, it goes back. To save time it skips a whole term for each refusal ([`Core.nextAfterConflict`](../internal/raft/replication.go)).

**A trace from the real session.** Node 3 leads term 2, and all logs end at 10.

1. Node 3 is cut off. A client sends it a write with `panchctl put`. The client is new, so it first opens a session ([step 14](#step-14-client-retries)). This **session registration** is the entry that node 3 appends at **(11, term 2)**. Nobody else gets it, so it is never committed. The client waits for its session in vain and gets an error. It never sent the put itself, so the put is in no log.
2. Nodes 1 and 2 elect node 1 in term 3. Its first entry is **(11, term 3)**. Then come 12 and 13 for a new write: the registration of its session, and the put.
3. The network heals. Node 3 gets the entries of term 3.

| Index | 10 | 11 | 12 | 13 |
|---|---|---|---|---|
| node 1, leader | term 2 | **term 3** | term 3 | term 3 |
| node 2 | term 2 | **term 3** | term 3 | term 3 |
| node 3, before | term 2 | **term 2** | | |
| node 3, after | term 2 | term 3 | term 3 | term 3 |

The log of node 3 says:

```text
{"msg":"role changed","from":"pre_candidate","to":"follower","term":3}
{"msg":"log conflict resolved","truncated_from":11,"last_index":11}
```

**In the code.** The loop in [`Core.onAppendRequest`](../internal/raft/replication.go), [`Core.truncateFrom`](../internal/raft/replication.go), and on disk [`logStore.TruncateFrom`](../internal/wal/log.go). Note the assertion: to cut at or below the commit index stops the program. That must never happen, so if it does, something is badly wrong.

**See it.** Repeat the trace. This assumes that node 3 leads. If `bin/panchctl leader` names another node, use its number for 3 and in the port 8003.

```bash
bin/panchctl leader
bin/panchctl fault isolate 3
bin/panchctl --endpoints 127.0.0.1:8003 --timeout 300ms put lost secret   # fails
sleep 2
bin/panchctl put colour yellow                                           # the new leader takes it
bin/panchctl fault clear; sleep 1
grep 'log conflict' .data/native-3/node3.log
bin/panchctl get lost                                                    # key not found
```

**Common mistake.** To compare the *data* of entries or only the index. The term decides: index and term together name one entry for all time.

**Check yourself.**

1. Is it a loss of data that entry (11, term 2) disappeared?
2. Could (10, term 2) be replaced in the same way?

<details><summary>Answers</summary>

1. No. It was only the registration of a session. It was never committed and never confirmed to a client. The client got an error.
2. No. It was committed, so it is on a majority. Every later leader must have it, because of the voting rule of step 6.

</details>

---

## Step 11: quorum commitment

*About 60 minutes. This is the hardest step. Read it twice.*

**Picture.** A change counts when two of the three clerks have it in ink. The boss counts too, but only after spraying the own notebook.

**The real thing.** An entry is **committed** when it can never be lost again. The leader finds the highest index that a majority holds, and moves its **commit index** there. A **quorum** is a majority: 2 of 3, or 3 of 5. Any two majorities share a node. That one fact carries the whole algorithm.

There is a trap. *A majority having an entry is not enough, if the entry is from an earlier term.*

**The trap, step by step** (Figure 8 of the [Raft paper](https://raft.github.io/raft.pdf)). Five nodes. S1 to S5 all have entry 1.

| Step | What happens | Who has what at index 2 |
|---|---|---|
| a | S1 leads **term 2**, writes entry 2, gives it to S2, crashes | S1, S2: term 2 |
| b | S5 leads **term 3** (votes of S3, S4, S5), writes another entry 2, crashes | S5: term 3 |
| c | S1 leads **term 4** and gives its old entry to S3 | S1, S2, **S3**: term 2. A majority! |
| d | S1 crashes. S5 stands for election. Its last entry has term 3, higher than term 2. S2, S3, S4 vote for it. It replaces entry 2 everywhere | all: term 3 |

If S1 had called entry 2 committed in step c, a confirmed write would now be gone.

**The rule:** a leader counts copies only for entries of *its own* term. Once one of those is committed, everything before it is too. In step c, S1 would have to get an entry of term 4 onto a majority. Then S5, whose log ends in term 3, could not win any more.

This is why each new leader first writes an empty entry, a **no-op**. It has something of its own term to commit, and the old entries are committed with it.

**In the code.** [`Core.advanceCommit`](../internal/raft/replication.go) is ten lines long. The whole step is in `c.log.term(n) == c.meta.Term`. [`Core.becomeLeader`](../internal/raft/election.go) appends the no-op.

**See it.** After every change of leader, LAST grows by one although nobody wrote. In the session, a restart of the whole cluster took it from 12077 to 12078, with term 4.

You can watch the trap in a test: `go test -count=1 -v ./tests/sim -run '^TestFigure8$'`.

**Common mistake.** The missing term check. [Exercise 1](#exercise-1-the-majority-that-was-not-enough). A second one: the leader counts itself before its own fsync (`TestLeaderWaitsForPersisted`).

**Check yourself.**

1. Three nodes. The leader has synced entry 9, both followers have not. Committed?
2. A new leader sees that all three nodes hold entry 9 of an earlier term. May it say "committed"?
3. Why do confirmed writes survive every election?

<details><summary>Answers</summary>

1. No. One of three is no majority.
2. Not from the count alone. It first commits an entry of its own term, and entry 9 with it.
3. A committed entry is on a majority. A new leader needs votes from a majority. At least one voter has the entry and refuses a candidate whose log is behind.

</details>

---

## Step 12: applying entries

*About 45 minutes.*

**Picture.** Lines in the notebook are plans. Only when a line counts does a clerk change the wall. And always in order: line 8 waits for line 7.

**The real thing.** To **apply** an entry means to run its command on the state machine. Two numbers belong together: the **commit index** (what may be applied) and the **applied index** (what has been). Applied is never higher than committed.

Only the leader answers the client. It waits until it has applied the entry, because only then does it know the result, for example whether a CAS succeeded.

**In the code.**

1. [`Node.runApplier`](../internal/node/apply_loop.go): an own goroutine, so that a large batch does not hold up heartbeats.
2. [`Applier.Apply`](../internal/node/applier.go): one item after the other.
3. [`waiters.applied`](../internal/node/waiters.go): finds the client that waits for this index. Look at the comparison of the term. The client's entry may have been replaced by another one at the same index.

**See it.** The columns COMMIT and APPLIED of `status`. They differ only for moments.

**Common mistake.** To remember a waiting client by the index alone. After a change of leader, another client's entry can stand there, and the wrong client hears "done".

**Check yourself.**

1. Why must entries be applied in the same order everywhere?
2. A follower has entry 7 in its log, with commit index 6. May it apply 7?

<details><summary>Answers</summary>

1. "put a 1, put a 2" and "put a 2, put a 1" leave different values.
2. No. Entry 7 may still be replaced.

</details>

---

## Step 13: strong reads

*About 60 minutes.*

**Picture.** A customer asks the boss for the colour. The boss looks at the wall: "red". But what if the boss was locked in the cellar for an hour, a new boss was elected, and the colour is now green? A careful boss first calls out: "Am I still the boss?" When a majority says yes, the wall can be trusted.

**The real thing.** The promise is called **linearizability**. The system behaves as if there were a single copy, and each operation happened at one moment between its call and its answer. In practice: once a write is confirmed, every read that starts later sees it or something newer.

A leader that simply reads its map can break the promise, because it may have been replaced without knowing it. PanchDB uses **ReadIndex**:

1. Has this leader committed an entry of its own term? If not, wait. Before that it may not know the newest commit.
2. Note the commit index. This is the **read index**.
3. Send a heartbeat round *that starts now*, and wait for a majority. An answer to an earlier round does not count: it may be older than the read.
4. Wait until the applied index reaches the read index.
5. Read the map.

This needs one exchange of messages and no disk. Reads that arrive together share a round.

**In the code.** [`Core.onRead`](../internal/raft/read.go), [`Core.queueRead`](../internal/raft/read.go) (`round: c.round + 1` is the point about step 3), [`Core.confirmedRound`](../internal/raft/read.go), then [`Node.Barrier`](../internal/node/node.go) for step 4 and [`Server.prepareRead`](../internal/server/kv.go) for the modes.

**See it.** In the session, node 3 was cut off, and the others had confirmed `colour = yellow`:

```bash
bin/panchctl --endpoints 127.0.0.1:8003 --consistency stale get colour
bin/panchctl --endpoints 127.0.0.1:8003 get colour
```

```text
green
panchctl: node 3 is not the leader and knows of no leader
```

The stale read gives an old value. The strong read refuses. That is the difference between the modes: a wrong answer against no answer.

**What it costs.** Read-only, 16 clients, 1 KiB, three nodes on one laptop: 31,582 strong reads/s, 2,485 through the log, and 59,435 stale ones ([table and conditions](BENCHMARK_RESULTS.md#read-modes)).

**Common mistake.** "I am the leader, so I may answer." [Exercise 6](#exercise-6-the-boss-in-the-cellar) and [exercise 7](#exercise-7-the-new-boss-answers-too-soon).

**Check yourself.**

1. Why does a round that was already sent not count?
2. A read does not write anything. Why does it need other nodes?
3. Can a stale read return a value that was never committed?

<details><summary>Answers</summary>

1. Its answers may have been given before the read arrived. A new leader could have been elected after that, and could have confirmed a write.
2. Only a majority can say that no newer leader exists.
3. No. It reads the applied state, and only committed entries are applied. The value was right at some time, but may be old.

</details>

---

## Step 14: client retries

*About 50 minutes.*

**Picture.** You post a letter: "Please transfer 100." No answer comes. If you write again, the bank may pay twice. If you do not, it may never pay. The way out is a number on the letter: "This is letter 5 of customer 42." The bank keeps the last number of each customer, and its answer. A second letter 5 gets the same answer again, and no money moves.

**The real thing.** The customer number is a **session**. The letter number is a **sequence number**. To recognise a repeated request is **deduplication**. An operation that can be repeated without harm is **idempotent**.

The table of sessions is part of the replicated state. That is essential: if the leader dies after it has done the write, the *new* leader must also recognise the retry.

Some cases stay open. If all attempts time out, the client library returns `ErrUncertain`: "maybe". This is an honest answer. The write may still happen later.

**In the code.**

1. [`image.apply`](../internal/kv/state.go): `if c.Sequence > x.sequence` runs a new write. For an equal number the stored result is returned.
2. [`try`](../pkg/client/client.go) in the client: which errors lead to which reaction. `maybeSent` is set as soon as one attempt ends without a clear refusal.
3. [`write`](../pkg/client/client.go): all attempts of a call carry the same number.

**See it.** `bin/panchctl put a 1; bin/panchctl status` and watch SESSIONS. A test loses the reply of a write on purpose and lets the client retry: `TestLostReply` in [tests/integration](../tests/integration).

**Common mistake.** To keep the session table outside the snapshot. After a restart, an old retry would run again. [Exercise 8](#exercise-8-the-forgotten-customers).

**Check yourself.**

1. Why does the *client* choose the sequence number, and not the server?
2. The library tells you `ErrUncertain` for "set colour to blue". What can you do?
3. Your program crashes after a put and sends it again after its restart. Does the session help?

<details><summary>Answers</summary>

1. Only the client knows that two requests are the same request.
2. Read the key. If it is blue, your write or an equal one took effect. If not, it may still be under way. For a plain put it is usually fine to do it again. For more care, use compare-and-swap.
3. No. The restarted program has a new session, and the cluster takes the put for a new one.

</details>

---

## Step 15: leader failover

*About 40 minutes.*

**Picture.** The boss faints. For a moment nobody accepts changes. The others notice the silence, elect a new boss, and work goes on. The new boss has every change that counted.

**The real thing.** You know all parts now. **Failover** puts them together: silence (step 8), election (6), no-op (11), retry by the client (14).

**A trace from the real session.** Node 1 leads term 1. Everything through 7 is committed. Then:

```bash
pkill -9 -f native-3/node1.yaml
bin/panchctl put colour green
bin/panchctl status
```

```text
OK
127.0.0.1:8001  -     -         -     -       -       -        -     -         -     -         no answer: connection refused
127.0.0.1:8002  2     follower  2     3       9       9        10    0         2     4         fault injection enabled
127.0.0.1:8003  3     leader    2     3       10      10       10    0         2     4         fault injection enabled
```

| Index | Term | Entry |
|---|---|---|
| 1 to 7 | 1 | as before |
| 8 | 2 | no-op of the new leader, node 3 |
| 9 | 2 | open session 9 |
| 10 | 2 | put colour green |

The command simply took a little longer. The client tried node 1, then the others, until there was a leader. After `make up`, node 1 returns as a *follower* of term 2 and gets 8 to 10.

**How long does it take?** In 20 kills under load, the first confirmed write came after 732 ms (median) and 1,053 ms at worst ([conditions](BENCHMARK_RESULTS.md#failover)). Nearly all of it is the election timeout.

**In the code.** The [sequence diagram](ARCHITECTURE.md#failover) lists the functions.

**See it.** `make demo-2` explains each step while it runs.

**Common mistake.** To let the old leader come back as a leader. It starts as a follower, always.

**Check yourself.**

1. The leader dies after it committed a write, but before it answered. Is the write lost?
2. What does the client see?

<details><summary>Answers</summary>

1. No. It is on a majority, and the new leader has it.
2. A broken connection. It retries with the same session and number. The new leader recognises the write and returns its stored result.

</details>

---

## Step 16: recovery of a node

*About 60 minutes.*

**Picture.** A clerk returns after an accident. First: is this my notebook? Is the last line complete, or did the pen stop in the middle? A half line at the *end* is normal. A half line in the *middle*, with good lines after it, means that somebody damaged the book. Then the clerk does not guess, but calls for help.

**The real thing.** **Recovery** decides which data to trust.

- An incomplete last frame is a **torn write**. fsync never returned, so nobody was told about it. It is put aside.
- A bad frame with a good one after it cannot be torn: the next frame is only written after the previous one was synced. So this is **corruption**, and the node refuses to start.

One more trap: after a failed fsync and a restart, the data can still be *readable*, but it was never stored. So recovery does not trust the last file. It writes the good content to a new file, syncs that, and puts it in place of the old one ([the story behind this](TECHNICAL_QA.md#story-4-trusting-data-after-a-failed-fsync)).

After recovery the node is a follower. Its commit index is that of its snapshot, or 0. It has more entries in its log, but does not know which of them count, until a leader says so.

**In the code.** [`OpenStorage`](../internal/node/storage.go), [`recoverLog`](../internal/wal/recovery.go), [`invalidTail`](../internal/wal/recovery.go) (the decision torn or corrupt), [`logStore.renew`](../internal/wal/recovery.go).

**See it.** Kill a follower and break the end of its log. Do this only on this test cluster.

```bash
pkill -9 -f native-3/node2.yaml                       # a follower
SEG=$(ls .data/native-3/node2/wal/*.seg | tail -1)
printf 'half a frame' >> $SEG
make up
grep -E 'torn|quarantine|recovered' .data/native-3/node2.log | tail -3
ls .data/native-3/node2/quarantine
```

The node starts and puts the 12 bytes aside.

**Common mistake.** To cut the log at the first bad record, wherever it is. That silently deletes confirmed entries. [Exercise 10](#exercise-10-the-ink-that-was-never-dry) is about the trap with fsync.

**Check yourself.**

1. Why may a torn last frame be dropped without asking?
2. The disk of a node is replaced by an empty one. May the node start again under its old ID?

<details><summary>Answers</summary>

1. The node never told anybody that it has these entries, because it does so only after fsync. (If a synced frame rots later, it looks the same. That is a [known limit](CONSISTENCY_AND_FAILURE_MODEL.md#damage-to-the-last-frame).)
2. **No.** It has forgotten its vote and its confirmed entries. It could help to elect a leader without a confirmed write. See [the warning](CONSISTENCY_AND_FAILURE_MODEL.md#never-restart-a-wiped-node).

</details>

---

## Step 17: network partitions

*About 45 minutes.*

**Picture.** The corridor is blocked. Two clerks are on one side, one on the other, and nobody knows whether the others are ill or only unreachable. The two may go on: they are a majority. The one must say: "Sorry, I cannot help you now."

**The real thing.** In a **network partition**, groups of nodes cannot reach each other. If both sides accepted writes, there would be two truths: a **split brain**. The majority rule excludes this, because two groups cannot both have more than half.

The **CAP theorem** says that during a partition a system must give up one of two things: consistency (one truth) or availability (every node answers). PanchDB gives up availability on the smaller side. Outside a partition you have both.

**A trace.** This is the session of step 10 as a client sees it. Node 3 leads term 2 and is cut off.

| Time | Node 3, alone | Nodes 1 and 2 |
|---|---|---|
| 0 | leader of term 2; accepts a write but cannot commit it | followers |
| up to 1 s | hears no majority, steps down | their timers end; node 1 wins term 3 |
| after | asks for a PreVote again and again. Its term stays **2** | confirm new writes |
| healed | hears term 3, becomes a follower, replaces entry 11 | go on without a break |

```text
127.0.0.1:8001  1     leader         3     1       13      13       13
127.0.0.1:8002  2     follower       3     1       13      13       13
127.0.0.1:8003  3     pre_candidate  2     0       10      10       11
```

LEADER 0 means "I know of none".

**In the code.** No function is called "partition". The same rules do it: [`Core.leaderTick`](../internal/raft/election.go), [`Core.startPreVote`](../internal/raft/election.go), [`Core.advanceCommit`](../internal/raft/replication.go). The faults are injected in [fault.go](../internal/transport/fault.go).

**See it.** `make demo-4`.

**Common mistake.** To cut only one direction in your head, or in your tests. Real links can fail one way. A node that can send but not receive would disturb a cluster without PreVote (`TestOneWayLinks`).

**Check yourself.**

1. Four nodes are split into 2 and 2. Who goes on?
2. So why does nobody use four nodes?

<details><summary>Answers</summary>

1. Nobody. A majority of four is three.
2. Four nodes survive one failure, just like three, but need one more copy of everything.

</details>

---

## Step 18: snapshots and compaction

*About 60 minutes.*

**Picture.** After a year the notebook has ten thousand pages, and it takes all morning to redo them. So the clerk takes a photo of the wall, writes "as of line 10,002" on it, checks that the photo is sharp, and only *then* throws the old pages away. A colleague who was away for months gets a copy of the photo, not ten thousand pages.

**The real thing.** The photo is a **snapshot**: the whole state at one index. To delete the entries that it covers is **log compaction**. If a follower needs an entry that the leader has deleted, the leader sends the snapshot (**InstallSnapshot**).

The order matters: write the snapshot, sync it, *read it back and check it*, and delete the log only then. The leader keeps the last 1,000 entries, so that a follower that is only a little behind does not need the whole snapshot.

The snapshot holds the sessions too, not only the keys.

**A trace from the real session.** Node 2 is down, and its log ends at 13. Then 64 clients write 12,000 values.

```text
127.0.0.1:8001  1     leader    3     1       12077   12077    12077  10002
127.0.0.1:8002  -     -         -     -       -       -        -      -        no answer: connection refused
127.0.0.1:8003  3     follower  3     1       12077   12077    12077  10002
```

1. 13 old entries + 64 sessions + 12,000 writes = 12,077. That is LAST.
2. The leader saved a snapshot at 10,002 and dropped the entries through 9,002.
3. Node 2 returns and needs entry 14. The leader does not have it any more, and sends the snapshot (531,388 bytes).
4. Node 2 replaces its log by the snapshot and gets the entries after 10,002 in the normal way.

```text
{"msg":"log replaced by a snapshot","index":10002,"term":3}
{"msg":"snapshot installed","index":10002,"term":3}
```

**In the code.** Saving: [`snapshotter.startIfDue`](../internal/node/apply_loop.go), [`store.Save`](../internal/snapshot/store.go), [`Core.onSnapshotTaken`](../internal/raft/snapshot.go), [`logStore.CompactTo`](../internal/wal/log.go). Installing: the [sequence diagram](ARCHITECTURE.md#snapshot-installation).

**See it.** `make demo-7`, or by hand with the load generator:

```bash
pkill -9 -f native-3/node2.yaml       # a follower
bin/panchbench --endpoints 127.0.0.1:8001,127.0.0.1:8003 --workload write-only \
  --clients 64 --size 2048 --warmup 0s --duration 60s --count 12000 --out /tmp/fill.json
make up
bin/panchctl status
grep snapshot .data/native-3/node2.log | tail
```

**Common mistake.** To delete the log first, or to trust a snapshot that was never read back.

**Check yourself.**

1. The power fails after the snapshot is written, but before the log is shortened. What happens?
2. Why must the snapshot contain the sessions?

<details><summary>Answers</summary>

1. Nothing bad. Both exist, and recovery uses the snapshot and the entries after it. The log is shortened later.
2. Otherwise a node that starts from a snapshot does not recognise a retried write and runs it again. Its state would also differ from the others.

</details>

---

## Step 19: testing for correctness

*About 75 minutes.*

**Picture.** You cannot test a fire drill by reading the plan. You ring the bell at random moments, block a staircase, and afterwards ask everybody what they saw. If the stories do not fit together, the plan has a hole. And to test the inspectors, you hide a mistake on purpose and see whether they find it.

**The real thing.** PanchDB is tested in four ways:

1. **Unit tests** for single rules, next to the code.
2. **Deterministic simulation.** Three or five nodes in one goroutine, with a fake clock, network and disk. A random number, the **seed**, decides everything: delays, crashes, power losses. The same seed gives exactly the same run. If a seed fails, you can replay it as often as you like.
3. **Real processes** that are killed, frozen and cut off.
4. **Mutations.** One rule is broken on purpose, and the test for it must fail. This tests the tests.

How do you decide whether a run was correct? The simulator checks rules after each event, for example "at most one leader per term" ([check.go](../tests/sim/check.go)). And the clients write down when they called what and what they got. A **linearizability checker** (Porcupine) looks for one order of all operations that explains these answers.

**In the code.** [tests/sim/README.md](../tests/sim/README.md) first, then [sim.go](../tests/sim/sim.go) and [check.go](../tests/sim/check.go). The scenarios in [scenarios_test.go](../tests/sim/scenarios_test.go) read like stories. For real processes: [linearizable_test.go](../tests/integration/linearizable_test.go).

**See it.**

```bash
make sim SEED=46                                          # one seed, twice, same result
go test -count=1 -v ./tests/sim -run '^TestSplitVote$'    # one story
make sim                                                  # 1,000 seeds
```

The recorded long run: 69,034 seeds in 30 minutes, all passed ([long.txt](../tests/sim/results/long.txt)). This is strong evidence, and no guarantee. A test finds only what it reaches. The [stories](TECHNICAL_QA.md#the-seven-stories) tell what it missed.

**Common mistake.** To trust a green test that cannot fail. The checker itself had a bug: it raised a false alarm at seed 70017 ([the story](TECHNICAL_QA.md#story-1-the-checker-that-was-wrong-at-seed-70017)).

**Check yourself.**

1. Why is it worth so much that a failure can be replayed?
2. The simulator does not use gRPC or real goroutines. What covers those?

<details><summary>Answers</summary>

1. You can add output and try a fix on exactly the same run. A failure that comes once a week can hardly be repaired.
2. The tests with real processes and the race detector. Neither replaces the other.

</details>

---

## Step 20: measuring and watching

*About 45 minutes.*

**Picture.** A good office has a board at the door: who is boss, how long is the queue, how fast is the spray drying. When something is odd, you look there first.

**The real thing.**

- **Metrics** are numbers over time. Each node offers them at `/metrics`, **Prometheus** collects them, and **Grafana** draws them.
- **Throughput** is how many operations per second. **Latency** is how long one takes. Use percentiles: **p50** is the middle, and 99% are faster than the **p99**. A mean hides the slow ones.
- A **benchmark** measures under stated conditions. A number without its conditions is worth nothing.

**In the code.** [metrics.go](../internal/metrics/metrics.go), [deployments/README.md](../deployments/README.md) for what is easy to misread, and [BENCHMARK_RESULTS.md](BENCHMARK_RESULTS.md) for the report. Read its limitations first: all nodes shared one laptop, one SSD and no real network.

**See it.** With Docker: stop the native cluster first, because both use the same ports.

```bash
make down
make monitoring MODE=compose
```

Open <http://127.0.0.1:3000/d/panchdb/panchdb-cluster>. Then run `make demo-8 MODE=compose` and watch the roles change.

**Common mistake.** To measure the database, and in fact to measure a hot laptop. The report names the runs that were slowed by heat.

**Check yourself.**

1. 64 clients give many more writes/s than one, but each write takes longer. Is that a contradiction?
2. Why does a metric count "redirected" apart from "failed"?

<details><summary>Answers</summary>

1. No. Many writes share an fsync, so more get done. But each waits for its turn.
2. A client that asks a follower first is sent to the leader. That is normal and no failure. Counted together, a healthy cluster would look broken.

</details>

---

## Two walks through the whole system

Do these after step 20, with the editor open. They connect everything.

### The life of one put

Follow `panchctl put colour green` through the files. Set yourself 60 to 90 minutes.

1. [`dataCommands`](../cmd/panchctl/data.go) parses the command and calls [`Client.Put`](../pkg/client/kv.go).
2. [`write`](../pkg/client/client.go) takes a session and the next sequence number. [`try`](../pkg/client/client.go) picks a node. If it is a follower, the answer names the leader, and the client goes there.
3. [`Server.Put`](../internal/server/kv.go), [`Server.write`](../internal/server/kv.go): limits are checked.
4. [`Node.Propose`](../internal/node/node.go): encodes the command, takes a slot, puts it into a channel, and waits.
5. [`loop.gather`](../internal/node/loop.go), [`loop.process`](../internal/node/loop.go): the event loop makes a batch.
6. [`Driver.Process`](../internal/node/driver.go) → [`Core.Step`](../internal/raft/core.go) → [`Core.onPropose`](../internal/raft/replication.go): the entry gets its index and term.
7. [`logStore.Append`](../internal/wal/log.go): write and fsync. Then [`Core.onPersisted`](../internal/raft/replication.go) returns the messages for the peers.
8. [`GRPC.Send`](../internal/transport/grpc.go), and on the other node [`GRPC.AppendEntries`](../internal/transport/serve.go) → [`Node.HandleRequest`](../internal/node/loop.go) → its own loop, driver and disk.
9. The answer arrives in [`Core.onAppendResponse`](../internal/raft/replication.go). [`Core.advanceCommit`](../internal/raft/replication.go) sees a majority.
10. [`Applier.Apply`](../internal/node/applier.go) → [`machine.Apply`](../internal/kv/state.go) changes the map. [`waiters.applied`](../internal/node/waiters.go) wakes step 4, and the answer goes back.

### What each crash leaves behind

For the same put, suppose that the leader of three nodes dies at a given moment and stays down. Cover the right columns and think first.

| The leader dies | Will the write take effect? | What the client learns |
|---|---|---|
| before the entry is synced | not from this attempt | no answer; its retry does the write |
| after its own sync, before it sent anything | not from this attempt: the others elect a leader without it, and the entry is replaced later | the same |
| after one follower synced it, before the answer arrived | yes, if a node that has it becomes leader. In a three-node cluster only that follower can win, as its log is longer | its retry finds the write done, or does it |
| after the commit, before the answer to the client | yes | its retry gets the stored result |
| after the answer | yes | it already knows |

If the old leader comes back quickly, it can win the election again with an entry that only it has. Then the first attempt takes effect after all. In every case the write takes effect at most once, because the retry carries the same number.

---

## Debugging exercises

Each exercise breaks one rule of the code. You see a failing test and have to find the cause. They follow real [mutations](../tests/mutations/README.md) of this project.

**Preparation.** Work in a copy, never in your own checkout. You need `git` and `patch`.

```bash
git clone . /tmp/panch-exercises
cd /tmp/panch-exercises
```

**For each exercise:**

```bash
patch -s -p1 < tests/mutations/01.patch                     # break it. Do not read the patch!
go test -count=1 ./tests/sim -run '^TestFigure8$' | head -5  # see it fail
# ... find the bug, repair it, run the test again ...
git checkout -- internal                                    # clean up for the next one
```

Tips:

- Start with the first line of the failure and with the test itself. What did it expect?
- A simulator failure prints a trace of everything that happened. Its first number is the virtual time in milliseconds. `send 1->3 raft.AppendRequest` is a message from node 1 to node 3. `state 1/1 leader term=4 … end=3/4 commit=2` means: node 1 in its first life, leader of term 4, its log ends at index 3 of term 4, and the commit index is 2.
- Give yourself 30 minutes before you open a hint.

### Exercise 1: the majority that was not enough

Patch `01`, test `./tests/sim`, `^TestFigure8$`. Needs step 11.

```text
--- FAIL: TestFigure8 (0.01s)
    --- FAIL: TestFigure8/d (0.00s)
        scenarios_test.go:157: counted old-term replicas or missed term 4
```

The last state in the trace: `148 state 1/1 leader term=4 vote=1 end=3/4 commit=2`. Which entry is at index 2, and may this leader commit it now?

<details><summary>Hint</summary>

Entry 2 has term 2. The leader has term 4. Which function moves the commit index?

</details>

<details><summary>Answer</summary>

[`Core.advanceCommit`](../internal/raft/replication.go) lost its check of the term: `c.log.term(n) == c.meta.Term`. The leader counts copies of an old entry. In branch (d) of Figure 8 that entry is replaced later, and a confirmed write is gone.

</details>

### Exercise 2: the candidate with the old notebook

Patch `02`, test `./tests/sim`, `^TestStaleCandidate$`. Needs step 6.

```text
--- FAIL: TestStaleCandidate (0.00s)
    scenarios_test.go:283: incorrect pre-vote for request 2
```

A node was asked for its vote and said yes. What should it have compared first?

<details><summary>Hint</summary>

Read [`Core.upToDate`](../internal/raft/election.go), and look for its callers.

</details>

<details><summary>Answer</summary>

[`Core.onPreVoteRequest`](../internal/raft/election.go) and [`Core.onVoteRequest`](../internal/raft/election.go) do not call `upToDate` any more. A candidate without the newest confirmed entries can win. It would then replace them in the other logs.

</details>

### Exercise 3: a vote written in pencil

Patch `03`, test `./tests/sim`, `^TestVoteSyncCuts$/^file$`. Needs steps 3 and 7.

```text
--- FAIL: TestVoteSyncCuts (0.00s)
    --- FAIL: TestVoteSyncCuts/file (0.00s)
        mutation_test.go:48: vote file sync cut hit=false reply=true stopped=false
```

The test wants to cut the power at the moment when the file with the vote is synced. `hit=false` says that this moment never came. `reply=true` says that the vote was sent.

<details><summary>Hint</summary>

Follow [`metadata.Save`](../internal/wal/meta.go) to the place where the file is written. Compare it with how other files are written.

</details>

<details><summary>Answer</summary>

[`metadata.store`](../internal/wal/meta.go) writes the file without fsync. After a power loss the vote is gone, and the node can vote for somebody else in the same term.

</details>

### Exercise 4: the late letter

Patch `05`, test `./tests/sim`, `^TestDelayedShorterAppend$`. Needs step 9.

```text
--- FAIL: TestDelayedShorterAppend (0.00s)
    scenarios_test.go:350: append of 2 entries truncated the matching suffix
```

A follower has more entries than an old message contains. The message arrives late. What should happen to the entries after it?

<details><summary>Hint</summary>

When is a follower allowed to delete an entry? Read the loop in [`Core.onAppendRequest`](../internal/raft/replication.go).

</details>

<details><summary>Answer</summary>

The loop skips only entries up to the commit index, and not all entries that already match. So it cuts the log at the first entry above the commit index, although nothing is in conflict. The follower throws away entries that it has confirmed. Only a different term at the same index is a reason to cut.

</details>

### Exercise 5: one clerk, two votes

Patch `07`, test `./tests/sim`, `^TestDuplicateVote$`. Needs steps 4 and 6.

```text
--- FAIL: TestDuplicateVote (0.00s)
    --- FAIL: TestDuplicateVote/vote (0.00s)
        scenarios_test.go:267: one peer's repeated vote grant advanced the election
```

There are five nodes. The network delivered one answer twice.

<details><summary>Hint</summary>

Does the candidate count answers, or does it count nodes?

</details>

<details><summary>Answer</summary>

[`Core.onVoteResponse`](../internal/raft/election.go) marks *some* peer that has not voted, and not the peer that sent the answer. A copy of one vote counts as a second vote. Two candidates could each believe that they have a majority.

</details>

### Exercise 6: the boss in the cellar

Patch `08`, test `./tests/sim`, `^TestIsolatedLeaderRead$`. Needs step 13.

```text
--- FAIL: TestIsolatedLeaderRead (0.00s)
    scenarios_test.go:369: isolated leader served read or failed CheckQuorum
```

A leader that nobody can reach answered a strong read. Who confirmed to it that it still leads?

<details><summary>Hint</summary>

[`Core.advanceReads`](../internal/raft/read.go) releases reads whose round is "done". Who says which round is done?

</details>

<details><summary>Answer</summary>

[`Core.confirmedRound`](../internal/raft/read.go) returns the newest round that was *sent*, and not the newest that a majority *answered*. So the leader confirms itself, and returns old data while another leader accepts writes.

</details>

### Exercise 7: the new boss answers too soon

Patch `10`, test `./tests/sim`, `^TestReadWaitsForNoOp$`. Needs steps 11 and 13.

```text
--- FAIL: TestReadWaitsForNoOp (0.00s)
    scenarios_test.go:602: premature read or unexpected no-op commit
```

The last state: `182 state 1/1 leader term=1 … end=1/1 commit=0`. This leader is the right one, and a majority confirms it. Why must the read still wait?

<details><summary>Hint</summary>

What does a new leader know about its commit index?

</details>

<details><summary>Answer</summary>

[`Core.committedInTerm`](../internal/raft/read.go) always says yes. A new leader has all confirmed entries in its log, but its commit index can still be behind. A read at that index would miss writes that the leader before it had confirmed. It must first commit its own no-op.

</details>

### Exercise 8: the forgotten customers

Patch `12`, test `./tests/sim`, `^TestSnapshotSessionRetry$`. Needs steps 14 and 18.

```text
--- FAIL: TestSnapshotSessionRetry (0.00s)
    mutation_test.go:285: proposal 0 rejected, mismatched or failed (status 3)
```

A client did a write, the node saved a snapshot and restarted, and the client sent the same write again. The trace shows `snap=5`: the node started from a snapshot.

<details><summary>Hint</summary>

What must the state of a node contain so that it recognises a repeated write? Where is that written to the file?

</details>

<details><summary>Answer</summary>

[`image.WriteTo`](../internal/kv/image.go) leaves out the sessions. After the restart the session is unknown, and the retry is refused as expired. The client can no longer learn the result of its first attempt. The states of the nodes also differ, depending on who started from a snapshot.

</details>

### Exercise 9: two winners

Patch `16`, test `./tests/sim`, `^TestCASAtApply$`. Needs steps 1 and 12.

```text
--- FAIL: TestCASAtApply (0.00s)
    mutation_test.go:262: two absent-key CAS requests did not serialize at apply
```

Two clients say "create this key, but only if it does not exist". Both are told that they succeeded.

<details><summary>Hint</summary>

Both commands are in the same batch. At which moment is the key looked up for each?

</details>

<details><summary>Answer</summary>

[`Applier.apply`](../internal/node/applier.go) does the comparison for all entries of a batch before it applies the first one. The second CAS looks at a state in which the first has not happened yet. The comparison belongs into [`image.write`](../internal/kv/state.go), when the command's turn has come.

</details>

### Exercise 10: the ink that was never dry

Patch `26`, test `./internal/node`, `^TestRecoveredStateIsDurable$`. Needs steps 3 and 16. This is the hardest one, and it was a real bug of this project.

```text
--- FAIL: TestRecoveredStateIsDurable (0.47s)
    --- FAIL: TestRecoveredStateIsDurable/append/1 (0.02s)
        durable_test.go:106: fault=5 stop=8 seed=0: started with
            {Meta:{Term:2 VotedFor:3} … {Index:7 Term:1 …
            and after a power loss with
            {Meta:{Term:2 VotedFor:3} …
```

An fsync fails, and the process stops, as it should. It starts again and reads its log: all entries are there. It syncs the file, which succeeds. Then the power fails, and the last entries are gone.

<details><summary>Hint</summary>

Two lines in [`vfs.go`](../internal/vfs/vfs.go) describe what a successful fsync after a failed one is worth. What does recovery rely on?

</details>

<details><summary>Answer</summary>

[`logStore.renew`](../internal/wal/recovery.go) calls fsync on the old file. After an earlier failure the kernel may treat the data as already written, although it is not. The second fsync then succeeds and does nothing. The right version copies the good content to a *new* file and syncs that. The full story is [here](TECHNICAL_QA.md#story-4-trusting-data-after-a-failed-fsync).

</details>

---

## Where to go from here

- [TECHNICAL_QA.md](TECHNICAL_QA.md): questions about this project, with short answers, details and seven stories about bugs.
- [DISTRIBUTED_SYSTEMS_FOUNDATIONS.md](DISTRIBUTED_SYSTEMS_FOUNDATIONS.md): each concept on its own, to look things up.
- [DESIGN_DECISIONS.md](DESIGN_DECISIONS.md): why it is built this way.
- The [Raft paper](https://raft.github.io/raft.pdf). After this guide you can read all of it. Compare its Figure 2 with [our table](ARCHITECTURE.md#figure-2-line-by-line).
