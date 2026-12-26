# Deterministic simulator

It runs the real core, driver, log, snapshot store, applier and state machine in
one goroutine per cluster. Only the network, the clock and the filesystem are
simulated.

```text
make sim                        fault seeds 1 to 1000, part of make check
make sim SEED=n                 replay one seed twice, with its trace on failure
make sim-long SEEDS=1-100000 BUDGET=30m
                                many seeds, recorded in results/long.txt
go test -count=1 -v ./tests/sim named scenarios, sweeps and 200 fault seeds
```

A named scenario has its own fixed seed and is replayed by its test name, for
example `go test -count=1 -v ./tests/sim -run '^TestFigure7$/^f$'`.

## How it works

The clock advances to the next event. Insertion order breaks ties. A seed
drives the cluster generator, the client generator and the election generator
of each process. Requests get separate local call tokens on every delivery.
Dropped calls time out, late responses can still arrive, and restarting a caller
invalidates its old calls.

A power loss keeps synced data, and any mixture of unsynced bytes and names. A
process crash keeps the page cache, as with kill -9. TestPowerLossAtEveryCall
enumerates the calls on one measured trajectory, then replays once per cut. This
samples crash outcomes at each cut, it does not enumerate them.

There are two schedules:

- **TestSeeds** plays one fixed sequence of loss, partition, crash and disk fault
  with 1, 3 or 5 nodes. Each run is repeated and must give the same trace.
- **TestFaults** draws everything from the seed for 3 and 5 nodes: segment size,
  log tail, batch size, link noise, clock rates, clients and a stream of faults.
  Half of the seeds go to each of two profiles.

The **mixed** profile has faults of every kind: partitions (one node, a random
split, single links, one or both directions), message loss, duplication and
delay, changing clock rates, crashes between calls, a failed or interrupted
filesystem call (also during recovery), snapshots that are saved while the node
goes on, and stalls after which the driver gets everything that arrived as one
batch.

The **storm** profile aims at messages that outlive the term they were sent in.
Some messages, or second copies of them, take longer than an election. Leaders
are cut off again and again, with a slow clock so that they notice late. One node
has the fastest clock while it is connected, so the same node often leads again.
There are few crashes, because a restart forgets what is under way.

The clients of TestFaults send puts, deletes, CAS, barriers and ReadIndex reads,
and in one mixed seed of four also batches and scans. They retry an unanswered write on
other nodes with the same session and sequence, while the first attempt may still
commit.

## What it checks

Safety checks follow [Ongaro and Ousterhout, Figure 3 and sections 5.3–5.4](https://raft.github.io/raft.pdf)
and run after every event. The checker retains observed log prefixes across
restarts and compaction. It compares commands, application order and state images
including sessions. Commit and applied index monotonicity are scoped to one
process lifetime.

An entry of term T counts as committed once a majority of the nodes have each
held it durably while their own term was T, even if no node knows it yet and even
if some of them, or the leader, are down by then. The copies need not exist at
the same moment. A copy received in a later term does not count (section 5.4.2
and Figure 8, see D62). What this misses: a node that stores an entry and changes
its term within one driver batch is seen only afterwards, so its copy does not
count. Commits that nodes report and acknowledged writes are checked separately.

`nextIndex` must stay above `matchIndex` (SPEC section 5.4).

At the end all faults stop. One virtual deadline covers an election, a fresh
client's successful PUT, and agreement of all nodes through the log end. Then
Porcupine checks the client history. A timeout there is inconclusive and fails
the seed.

A group of seeds also fails if some kind of fault or client outcome never
happened in it. Each profile has its own list. The totals count what was observed, not what was scheduled. For
example, a partition counts once it has dropped a message. The fixed schedule
needs a leadership change, a recovery and a confirmed PUT before healing.

TestProcessReplay compares one seed of each schedule and profile in two fresh
processes.

## What it does not cover

- Real goroutines, gRPC, real disks and clocks. The runtime around the driver is
  tested in `internal/node` and, with real processes, in `tests/integration`.
- The applier runs in the same step as the driver, so a read never has to wait
  for the applied index.
- Entries near the 16 MiB frame limit, the snapshot size limit, and a full
  session table. Tests in `internal/` cover the first two and eviction.
- Anything a seed did not reach. Passing seeds are evidence, not proof.

## Fixtures

The figures use preloaded durable logs. Figure 7 exercises each follower
against the new leader. Figure 8 starts from the conflicting logs after
the term-3 election, then exercises the old-term majority and both endings.
