# PanchDB

PanchDB is a small distributed key-value database, written in Go to learn how such systems work. Three or five nodes keep the same data. It is designed so that when one stops, the others go on and no confirmed write is lost.

It has its own implementation of [Raft](https://raft.github.io/raft.pdf), its own log on disk, snapshots, a Go client, a command line, a dashboard, and a simulator. The simulator runs the consensus code, the log, the snapshots and the state machine through crashes, power losses and broken networks. Tests with real processes cover the rest, such as the goroutines, gRPC, the server and the client.

**This is an educational project.** AI coding agents were used to build it, under [fixed rules](CLAUDE.md) and with reviews ([how it was checked](#how-it-was-checked)). It has no encryption, no login and a fixed set of nodes. For real data, use [etcd](https://etcd.io).

![The dashboard while the leader is stopped for 30 seconds](docs/images/dashboard-failover.png)

Node 2 leads and is killed with `docker compose kill`. Node 1 takes over within about a second, and the clients go on with two of three nodes. After 30 seconds node 2 returns as a follower and catches up. The load is 8 clients that read and write equally, on one laptop. [The whole dashboard](docs/images/dashboard-failover-full.png).

## Start

You need Linux, Go (the version in [go.mod](go.mod)), Make and Python 3.10 or newer.

```bash
git clone https://github.com/jainam0210/PanchDB.git && cd PanchDB
make up                               # builds, and starts three nodes on this machine
bin/panchctl put colour blue
bin/panchctl get colour
bin/panchctl status
```

`make down` stops the nodes and keeps the data. `make reset` deletes it after a question. With Docker: `make up MODE=compose`. With the dashboard: `make monitoring MODE=compose`, then open <http://127.0.0.1:3000/d/panchdb/panchdb-cluster>.

## See it survive a crash

`make demo-2` kills the leader and checks what happens. This is a part of its output:

```text
Step 2: Crash the leader, node 1
  Fault:    kill -9, sent to the process of node 1
  Expected: nodes 2 and 3 elect a new leader. Each election has a number, the term, which was 3
            and must now be higher
  Observed: node 1 no longer answers, and node 2 leads in term 4

Step 3: Read the earlier values
  Check:    ask the new leader, node 2, for all 3 values
  Expected: every write that was confirmed before the crash is still there
  Observed: node 2 returned sample-0, sample-1, sample-2
...
Conclusion: The cluster replaced its crashed leader and lost no confirmed write.
Result: PASS
```

There are [eight demos](scripts/demo): basics, leader crash, follower crash, isolated leader, full restart, concurrent clients, snapshot, and the dashboard. Run them with `make demo-1` to `make demo-8`.

## Use it

```bash
bin/panchctl put colour blue
bin/panchctl cas colour blue green                    # only if it is blue now
bin/panchctl batch put a 1 put b 2 delete colour      # all or nothing
bin/panchctl scan
bin/panchctl --consistency stale get a                # any node, may be old
bin/panchctl fault isolate 1                          # cut node 1 off
bin/panchctl fault clear
```

```go
c, err := client.New(client.Options{
	Endpoints: []string{"127.0.0.1:8001", "127.0.0.1:8002", "127.0.0.1:8003"},
})
if err != nil {
	log.Fatal(err)
}
defer c.Close()

_, err = c.Put(ctx, []byte("colour"), []byte("blue"))
switch {
case errors.Is(err, client.ErrUncertain):
	log.Fatal("the write may or may not have taken effect: ", err)
case err != nil:
	log.Fatal("the write did not take effect: ", err)
}

r, err := c.Get(ctx, []byte("colour"), client.Linearizable)
```

The package is [pkg/client](pkg/client). It finds the leader and retries. A write that is retried within a live session takes effect at most once.

## How it works

```mermaid
flowchart LR
    C["client"] -->|"1 write"| L
    subgraph n1["node 1, leader"]
        L["server and Raft"] -->|"2 append, fsync"| D1[("log")]
        L -->|"5 apply"| M1["map in memory"]
    end
    subgraph n2["node 2, follower"]
        F2["Raft"] --> D2[("log")]
    end
    subgraph n3["node 3, follower"]
        F3["Raft"] --> D3[("log")]
    end
    L -->|"3 entry"| F2
    L -->|"3 entry"| F3
    F2 -->|"4 synced"| L
    L -->|"6 OK"| C
```

The leader writes each change to its log and sends it to the others. When a majority has it on disk, the change counts, and the client gets its answer. Reads ask a majority whether the leader still leads, so they never return old data by default.

The consensus code in [internal/raft](internal/raft) has no goroutines, clock, disk or network. It takes events and returns effects. So the simulator runs the same code as the real nodes, and can replay any run exactly. More in [ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Results

**One laptop, one SSD, no real network.** Three nodes, values of 1 KiB, fsync on, linearizable reads. Median of the trials.

| Load | Clients | Throughput | Median latency |
|---|---|---|---|
| Writes | 1 | 354/s | 2.68 ms |
| Writes | 64 | 8,377/s | 7.33 ms |
| Reads | 16 | 32,984/s | 0.461 ms |
| 95% reads, 5% writes | 16 | 7,551/s | 1.57 ms for reads, 3.97 ms for writes |

After the leader is killed, the first write is confirmed after 732 ms in the median and 1,053 ms at worst (20 kills, 4 clients that write).

The processor was slowed by heat during the read runs. Reads get slower when there are writes; [the reason](docs/TECHNICAL_QA.md#story-7-reads-that-slow-down-under-writes) is known. A small comparison with etcd found similar write throughput and clearly faster reads in etcd. The conditions, all tables and the raw files are in [BENCHMARK_RESULTS.md](docs/BENCHMARK_RESULTS.md).

## How it was checked

- **Simulator:** 69,034 random fault schedules in 30 minutes with crashes, power losses, disk errors and partitions ([record](tests/sim/results/long.txt)).
- **Real processes:** 30 minutes of load while nodes were killed, frozen and cut off. All 1,169 recorded windows of client calls were linearizable, checked with [Porcupine](https://github.com/anishathalye/porcupine) ([record](tests/integration/results/soak.txt)).
- **Broken on purpose:** 33 versions of the code, each with one rule broken. The test meant for each one fails ([record](tests/sim/results/mutants.txt)).
- **Two independent reviews by different AI models** found bugs that the tests had missed. Each review focused mainly on the parts that the other model had written, and neither covered everything. Each finding, and what was done about it, is in [docs/history](docs/history/README.md).

This is evidence and no guarantee. Power loss was tested only in the simulator, not on real machines.

```bash
make check      # format, lint, tests, race detector, 1,000 simulated runs
make e2e        # real processes
```

## Limitations

- **Never restart a node that lost its disk under its old ID.** It could cause the loss of confirmed writes. [Why, and what to do](docs/CONSISTENCY_AND_FAILURE_MODEL.md#never-restart-a-wiped-node).
- No TLS, no login. The demo configuration also allows fault injection. Keep it on your own machine.
- Fixed membership of nodes. No backup, no upgrade of the file format.
- All data must fit into memory.
- Never measured on a real network.

The [complete list](docs/CONSISTENCY_AND_FAILURE_MODEL.md#known-limitations) is longer.

## Read more

| | |
|---|---|
| [Learning guide](docs/LEARNING_GUIDE.md) | from zero to this code in 20 steps, with exercises |
| [Questions and answers](docs/TECHNICAL_QA.md) | 42 questions and seven stories about bugs |
| [Foundations](docs/DISTRIBUTED_SYSTEMS_FOUNDATIONS.md) | each concept with the code that implements it |
| [Architecture](docs/ARCHITECTURE.md) | components and sequence diagrams |
| [Consistency and failure model](docs/CONSISTENCY_AND_FAILURE_MODEL.md) | what is promised, and what is not |
| [Design decisions](docs/DESIGN_DECISIONS.md) | what was chosen, and why |
| [Specification](SPEC.md) | the rules that the code follows |
| [Operations](deployments/README.md) | ports, monitoring, data |

## Licence

[MIT](LICENSE), Copyright (c) 2026 Jainam Modi. The Go modules it uses have MIT, BSD or Apache 2.0 licences. Raft is by Diego Ongaro and John Ousterhout.
