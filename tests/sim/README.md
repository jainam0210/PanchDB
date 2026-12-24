# Deterministic simulator

From the module root, run `go test -count=1 -v ./tests/sim`. For a single
workload seed use `SEED=19 go test -count=1 -v ./tests/sim -run '^TestSeeds$'`.
The default seed list is in TestSeeds. A named scenario has its own fixed
seed and is replayed by its test name, for example
`go test -count=1 -v ./tests/sim -run '^TestFigure7$/^f$'`.
A skipped real-node test provides no simulation evidence. While Step 1
stubs are present, TestReplay exercises the queue with scripted messages.

The clock advances to the next event. Insertion order breaks ties. A seed
drives the cluster generator and per-process election generators. Requests
get separate local call tokens on every delivery. Dropped calls time out,
late responses can still arrive, and restarting a caller invalidates its
old RPCs. Power loss explores unsynced names and bytes on the memory
filesystem. A process crash preserves the page cache, as with kill -9.
TestPowerLossAtEveryCall enumerates the calls on one measured trajectory,
then replays once per cut. This samples crash outcomes at each cut.

Safety checks follow [Ongaro and Ousterhout, Figure 3 and sections 5.3–5.4](https://raft.github.io/raft.pdf).
The checker retains observed log prefixes across restarts and compaction.
It compares commands, application order and deterministic state images
including sessions. Commit and applied index monotonicity are scoped to one
process lifetime. Healing has one virtual deadline for election, a fresh
registered client's successful PUT, and agreement through the log end.
TestSeeds repeats each run and compares trace hashes. Failures print the
seed and event trace. After the clock stops, Porcupine checks the workload's
GET and PUT history. A timeout is inconclusive and fails the test. No keys or values are printed.

The figures use preloaded durable logs. Figure 7 exercises each follower
against the new leader. Figure 8 starts from the conflicting logs after
the term-3 election, then exercises the old-term majority and both endings.

TestProcessReplay compares seed 19 in two fresh test processes. It runs
the scripted example and, once the node implementations are present, the
real seed workload. The default seed group requires a leadership change
within a cluster, a crash followed by recovery, and a confirmed PUT before
healing. Independent replays of one seed still check that seed's safety,
history and bounded healing. The group conditions do not apply to an
individual replay, which may be a one-member cluster.
