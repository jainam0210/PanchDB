# Reproducing the experiments

**All nodes share one laptop, one SSD and no real network.** These experiments measure a local system, including competition between clients and servers for CPU and disk. The published results are in [docs/BENCHMARK_RESULTS.md](../docs/BENCHMARK_RESULTS.md).

**The load is closed-loop.** Each client sends its next request only after it has the reply to the last one. When the database stalls, few requests are made, so the stall adds a few slow calls and not one for every request that would have arrived in the meantime. The percentiles therefore hide how long requests that arrive at a fixed rate would have waited, and the throughput is what these clients asked for, not the capacity at a given latency. **Recovery reads a warm page cache.** The follower is killed and started again on a running machine, so its files are still in memory. The times do not include the disk reads after a reboot. Every result, manifest and plot repeats these limits.

From the repository root use the native prerequisites in [deployments](../deployments/README.md). Stop existing test clusters and monitoring first. The suites launch isolated temporary native clusters under .data, reuse the local ports and stop their own processes on exit. Use a clean checkout and retain the manifest with the raw files. Record the host CPU, SSD, OS, power settings and background load alongside any report. No comparison should be made from a failed or partial run.

```sh
make ops-test
make bench-smoke
make bench
make bench EXPERIMENT=failover
make bench EXPERIMENT=all
make plots RUN=benchmarks/results/REPLACE_WITH_RUN_DIRECTORY
```

`make bench-smoke` runs every suite once and briefly to show that it works. Its output is labelled as a smoke test, goes to .cache/bench-smoke, which git ignores, and must not be quoted. The default experiment is matrix. The full suite includes etcd and needs the etcd 3.6.5 executable on PATH. The pinned client lives in its own module. Go builds it with `make bench-etcd`. The suite refuses another server version. The databases take turns on the same host, one trial each, with a fresh cluster and fresh data for every trial, and each of them begins half of the pairs. A cluster has three local members, default durable etcd writes, PanchDB sync always and default linearizable reads. Both use benchmarks/load with identical trial seeds, values, clients and timing. etcd uses loopback client ports 2301–2303 and peer ports 2401–2403. Requests go straight to the etcd leader, as the client of PanchDB does it, because a follower would forward each of them. `etcdbench` checks before the measurement, every second and at its end that the same member still leads in the same term, and that all members have the pinned version. Otherwise the run fails without a result file. Automatic MVCC compaction retains 10000 revisions. Consider differences in MVCC history, sessions, retries, batching, compaction and shared disk pressure when explaining observed distributions.

| EXPERIMENT | Protocol |
|---|---|
| matrix | Three trials per point. All four mixes at 1, 4, 16, 64 clients and 100, 1024, 16384 bytes on three nodes. One and five nodes use all mixes at 1 and 16 clients with 1024 bytes. |
| sync | Restart fresh clusters with always and never. Never is unsafe outside disposable benchmarks. |
| reads | Read-only with linearizable, log and stale. Stale can return an older prefix. |
| delay | Add 0, 5 or 25 ms per directed link using the peer fault wrapper. Clear faults on exit. |
| group | Vary `limits.group_commit_events` (1, 4, 16, 64, 1024) with 64 write-only clients and everything else fixed. 1 turns group commit off on every node. The limit counts events, which include messages and ticks and not only writes, so entries per frame stay below it. The load warms up in the same process and prints a line when it begins to measure. The frame entry sum and count of the leader are sampled then and after the load, so the first few milliseconds of the measured interval can be missing from them. |
| failover | Kill the current leader during active writes, wait for a new leader, restart and await catch-up, repeated 20 times. Use the kill request timestamp as origin. Detection is the first observed failed Status on the victim. Election is the first observed higher-term majority leader. First write is completion of the first successful write invoked after the kill request. Polls include process and CLI overhead. The trace also captures calls spanning the kill and uncertainty through the end of the window. |
| recovery | Populate matching WAL sizes by writing fixed counts of 4096-byte values with high automatic snapshot thresholds. Crash and restart a follower with or without a manual snapshot. Record actual WAL bytes, recovery duration and time to catch up. |
| compaction | Record follower WAL bytes and allocated file bytes before and after verified snapshots across the same populations. Small logs may retain every segment. |
| etcd | Run each mix with 16 clients and 1024-byte values on each database. |

## Final measurements

`benchmarks/final.py` runs these suites unchanged and adds what they do not record: the environment, the raw fsync latency of the disk, and one sample per second of temperature, clocks, throttling, disk and processes. It keeps the node logs, removes personal paths, and saves everything in `benchmarks/results/final`. It never builds anything, and stops if a binary changed. `benchmarks/report.py` makes every table and plot of the report from these files, and holds the rules for repeats. `report.py --check` lists the points that meet one. The commands are at the end of the report. The sensors and core numbers are those of one laptop.

## Where the data is

A sync on tmpfs returns at once and makes nothing durable, so numbers from there would be wrong. `panchbench` asks every node for the filesystem of its data directory, refuses to start if one is in memory or not known, and records all of them as `Filesystems` in the result. `etcdbench` does the same with the directories given in `--data-dirs`, because etcd does not report them. `benchmarks/run.py` also checks `.data` before it starts anything, and records it in the manifest. A layered filesystem such as overlayfs is recorded by its own name, whatever is below it.

## Single run

```sh
make build
bin/panchbench --endpoints 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 \
  --workload 95/5 --clients 16 --size 1024 --seed 1 --warmup 2s --duration 10s
```

Use only a disposable keyspace. The generator overwrites keys in its prefix. The four workloads are read-only, write-only, 95/5 and 50/50, with reads first. The generator preloads the read set, discards warmup calls and runs one sequential stream per worker. Keys are uniform and each stream has a fixed seed. Scheduling changes how many calls fit in the window. Each operation includes retries, and a client retires its session on ambiguity. Calls admitted before the deadline drain before the run ends. A nonzero --count caps admissions and fails if the target is missed. Fixed-count population runs omit warmup. Use --trace for a JSONL stream of timestamped outcomes.

Raw JSON under benchmarks/results includes the command, revision, filesystem of every data directory, host, runtime, configuration, elapsed nanoseconds, outcome counts and sparse microsecond histograms split by operation and outcome. Durations in Config are nanoseconds. Successful calls per elapsed second include drain time. SVG plots use nearest-rank percentiles over successful calls, with one plot for reads and one for writes, and show failed and uncertain counts separately. Each bar names its raw input. Report the variation between trials, check the failure and uncertainty distributions and state the limitations at the top of this page with every report. The plotting command reads an experiment directory containing manifest.json. It never contacts the cluster.
