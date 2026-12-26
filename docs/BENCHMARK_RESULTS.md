# Benchmark results

Measured on 2026-12-26 at commit `7df4644f07eae43d68356f779a1956fa207761c8`. The history of the repository was rewritten once to remove a private planning file, so the raw files name the old ID, `afb3402`. Every table and plot here is made by `benchmarks/report.py` from the raw files in [benchmarks/results/final](../benchmarks/results/final/README.md). Numbers in the text come from these tables, or name their file.

**Read these limits first.** All nodes share one laptop, one SSD and no real network. The load is closed-loop: each client sends its next request only after the last reply, so the latencies hide how long requests that arrive at a fixed rate would have waited during a stall. Recovery reads a warm page cache. The numbers describe this machine and not a deployment.

## Objectives

1. How do throughput and latency change with the workload, the number of clients, the size of the values and the number of nodes?
2. What does durability cost, and how does the latency of a write relate to the raw fsync latency of the disk?
3. What do the read modes, network delay and group commit change?
4. How long do writes stop after the leader is killed?
5. How do recovery time and disk use grow with the log, and what does a snapshot change?
6. Where does PanchDB stand next to etcd under equal conditions, and why? The aim is to explain, not to win.

## Main results

Three nodes, values of 1 KiB, sync `always`, linearizable reads. Median of the trials.

- **Writes:** 354/s with one client (p50 2.68 ms) and 8,377/s with 64 clients (p50 7.33 ms, p99 11.8 ms). The raw fsync of this SSD has a p50 of 1.05 ms.
- **Durability:** without fsync, which is **not durable**, the same load reaches 27,013 writes/s in place of 2,471.
- **Group commit:** with 64 clients, 700 writes/s when every event has its own fsync, and 8,401 with the default limit.
- **Reads:** with 16 clients, 31,582 linearizable reads/s, against 2,485 when each read goes through the log. The CPU was throttled during the first number.
- **Failover:** over 20 leader kills, the first write was confirmed after 732 ms in the median and 1,053 ms at worst.
- **etcd 3.6.5:** write-only throughput is close, 2,530/s for PanchDB and 2,645/s for etcd. etcd is faster at reads, 38,595/s against 31,662/s.

## Conditions

| | |
|---|---|
| Machine | ASUS Zenbook 14 UX3405MA, on AC power, battery at 98% and charging |
| CPU | Intel Core Ultra 7 155H: 6 performance cores (12 threads), 8 efficiency cores, 2 low-power efficiency cores |
| Power | profile `performance`, `intel_pstate` active, governor `powersave` with energy preference `performance`, turbo on |
| Memory | 14 GiB, no swap in use |
| Disk | NVMe SSD MTFDKBA1T0QFM-1BD1AABGB, firmware V3MA101, volatile write cache on, no I/O scheduler |
| Filesystem | ext4, `rw,relatime`, 72% full |
| System | Ubuntu 26.04.1 LTS, Linux 7.0.0-48-generic |
| Software | Go 1.27.5, etcd 3.6.5 (official binary, built with Go 1.24.7), Python 3.14.4 |
| Timing | tick 10 ms, heartbeat 50 ms, election timeout 500 to 1000 ms (random) |
| Nodes | sync `always`, group commit up to 1024 events, snapshot after 10,000 entries or 64 MiB of log, 1,000 entries kept, segments of 16 MiB |
| Load | 256 keys chosen uniformly, 2 s warm-up, 10 s window, 3 trials, fixed seeds |

The complete record, with a node configuration, the versions of all modules and the SHA-256 of each binary, is in [environment.json](../benchmarks/results/final/environment.json). The binaries were built once from the clean commit, and their hashes were the same after the last run.

The machine was not completely quiet. mongod, docker, containerd, the package updater and a file indexer were running. In the pauses before the experiments, everything else together used at most about 0.1 CPU cores. The package updater ran from 09:49:53 to 09:49:59, before the matrix began, so the short experiments ran first and the matrix after them.

### How to read the tables

Each cell is the median of the trials with the minimum and maximum in brackets. Percentiles are computed for each trial and never averaged. Reads and writes are always separate. "Calls/s" counts successful calls.

The rules for repeats were fixed before the first run. A point is measured again, once, if a trial was throttled or if its throughput differs by more than 20% between trials. "Throttled" means that the CPU was slowed down by heat for more than 100 ms in the window, or that the clock of the performance cores was more than 10% below that of the other trials. A repeat without throttling replaces a throttled first pass, **even if it is worse**. In all other cases both are shown together. All first passes are kept.

- † the trials shown differ by more than 20% of their median.
- ‡ a trial was throttled, in the repeat too. All six trials are included.
- § measured again because a first trial was throttled. Only the repeat is shown.
- ¶ measured again because the trials differed by more than 20%. All six are included.

## Raw fsync latency

One append and one fsync on an append-only file, as the log does it. The probe ran before the experiments and after the first pass.

<!-- table fsync -->
| pass | bytes | writers | fsync/s, all writers | p50 ms | p95 ms | p99 ms |
|---|---|---|---|---|---|---|
| before | 1,024 | 1 | 918 (908 to 930) | 1.05 (1.05 to 1.05) | 1.22 (1.18 to 1.22) | 1.43 (1.40 to 1.58) |
| before | 4,096 | 1 | 901 (881 to 904) | 1.07 (1.06 to 1.07) | 1.22 (1.20 to 1.23) | 1.46 (1.42 to 1.49) |
| before | 16,384 | 1 | 907 (899 to 908) | 1.06 (1.06 to 1.07) | 1.22 (1.22 to 1.23) | 1.48 (1.47 to 1.48) |
| before | 65,536 | 1 | 870 (868 to 873) | 1.08 (1.08 to 1.08) | 1.29 (1.28 to 1.30) | 1.75 (1.75 to 1.76) |
| before | 4,096 | 3 | 1,431 (1,429 to 1,435) | 2.03 (2.03 to 2.03) | 2.25 (2.22 to 2.25) | 2.80 (2.78 to 2.83) |
| before | 4,096 | 5 | 2,341 (2,333 to 2,349) | 2.06 (2.06 to 2.07) | 2.38 (2.36 to 2.42) | 3.19 (3.07 to 3.23) |
| after | 1,024 | 1 | 918 (916 to 923) | 1.05 (1.05 to 1.05) | 1.21 (1.20 to 1.22) | 1.39 (1.38 to 1.42) |
| after | 4,096 | 1 | 921 (919 to 923) | 1.06 (1.06 to 1.06) | 1.20 (1.18 to 1.20) | 1.43 (1.39 to 1.43) |
| after | 16,384 | 1 | 913 (912 to 915) | 1.06 (1.06 to 1.06) | 1.21 (1.21 to 1.21) | 1.43 (1.42 to 1.45) |
| after | 65,536 | 1 | 877 (845 to 881) | 1.07 (1.07 to 1.07) | 1.29 (1.25 to 1.30) | 1.72 (1.71 to 1.73) |
| after | 4,096 | 3 | 1,429 (1,425 to 1,430) | 2.05 (2.04 to 2.05) | 2.25 (2.25 to 2.31) | 2.82 (2.81 to 2.94) |
| after | 4,096 | 5 | 2,329 (2,318 to 2,330) | 2.08 (2.07 to 2.08) | 2.41 (2.40 to 2.51) | 3.24 (3.14 to 3.29) |
<!-- end -->

![Raw fsync latency](../benchmarks/results/final/plots/fsync.svg)

The two passes agree, so the disk was the same at both times. The size hardly matters up to 64 KiB. With three or five writers at once, the p50 doubles to about 2 ms, because all of them share one disk and one ext4 journal. This matters here: the nodes of a cluster are such writers.

## Workload matrix, three nodes

Values of 1 KiB:

<!-- table matrix-1024 -->
| workload, clients | calls/s | read p50 ms | read p95 ms | read p99 ms | write p50 ms | write p95 ms | write p99 ms | failed / uncertain |
|---|---|---|---|---|---|---|---|---|
| read-only, 1 | 4,014 (4,010 to 4,043) | 0.254 (0.253 to 0.254) | 0.294 (0.293 to 0.294) | 0.429 (0.422 to 0.437) | n/a | n/a | n/a | 0 / 0 |
| read-only, 4‡ | 12,258 (11,774 to 12,718) | 0.313 (0.303 to 0.318) | 0.458 (0.427 to 0.528) | 0.639 (0.556 to 0.773) | n/a | n/a | n/a | 0 / 0 |
| read-only, 16‡ | 32,984 (32,705 to 33,260) | 0.461 (0.458 to 0.463) | 0.701 (0.689 to 0.709) | 0.941 (0.907 to 0.989) | n/a | n/a | n/a | 0 / 0 |
| read-only, 64‡ | 80,992 (80,311 to 81,198) | 0.734 (0.729 to 0.738) | 1.24 (1.23 to 1.26) | 1.59 (1.55 to 1.63) | n/a | n/a | n/a | 0 / 0 |
| write-only, 1 | 354 (354 to 355) | n/a | n/a | n/a | 2.68 (2.67 to 2.69) | 3.35 (3.35 to 3.37) | 3.81 (3.80 to 3.91) | 0 / 0 |
| write-only, 4 | 708 (704 to 712) | n/a | n/a | n/a | 5.59 (5.59 to 5.60) | 8.04 (7.95 to 8.05) | 9.26 (9.16 to 9.26) | 0 / 0 |
| write-only, 16 | 2,505 (2,492 to 2,559) | n/a | n/a | n/a | 6.02 (5.93 to 6.13) | 8.92 (8.63 to 9.01) | 10.1 (10.0 to 10.4) | 0 / 0 |
| write-only, 64 | 8,377 (8,327 to 8,385) | n/a | n/a | n/a | 7.33 (7.32 to 7.36) | 10.0 (10.0 to 10.2) | 11.8 (11.7 to 12.1) | 0 / 0 |
| 95/5, 1 | 2,578 (2,516 to 2,628) | 0.258 (0.257 to 0.260) | 0.297 (0.297 to 0.298) | 0.333 (0.331 to 0.339) | 2.69 (2.68 to 2.70) | 3.77 (3.74 to 3.89) | 5.37 (5.35 to 5.84) | 0 / 0 |
| 95/5, 4 | 5,052 (5,005 to 5,061) | 0.344 (0.340 to 0.345) | 2.51 (2.51 to 2.53) | 3.29 (3.26 to 3.44) | 2.80 (2.79 to 2.85) | 4.79 (4.78 to 4.92) | 6.00 (5.91 to 6.29) | 0 / 0 |
| 95/5, 16§ | 7,551 (7,374 to 7,784) | 1.57 (1.54 to 1.57) | 4.67 (4.62 to 4.68) | 5.75 (5.73 to 5.82) | 3.97 (3.91 to 4.03) | 6.97 (6.97 to 7.03) | 8.23 (8.09 to 8.32) | 0 / 0 |
| 95/5, 64§ | 13,740 (13,558 to 13,907) | 4.64 (4.57 to 4.66) | 7.32 (7.32 to 7.38) | 9.00 (8.59 to 10.1) | 6.30 (6.28 to 6.31) | 9.69 (9.65 to 9.86) | 11.2 (11.1 to 14.5) | 0 / 0 |
| 50/50, 1 | 620 (609 to 634) | 0.283 (0.279 to 0.284) | 0.324 (0.324 to 0.327) | 0.358 (0.357 to 0.362) | 2.73 (2.73 to 2.75) | 3.71 (3.54 to 3.91) | 4.30 (4.27 to 5.10) | 0 / 0 |
| 50/50, 4 | 1,050 (1,045 to 1,061) | 2.32 (2.31 to 2.32) | 4.95 (4.77 to 4.96) | 6.12 (6.07 to 6.19) | 4.83 (4.78 to 4.91) | 7.51 (7.48 to 7.51) | 8.95 (8.83 to 8.95) | 0 / 0 |
| 50/50, 16§† | 1,412 (1,383 to 1,706) | 7.46 (7.00 to 7.54) | 13.5 (12.7 to 16.8) | 98.6 (56.2 to 102) | 7.85 (7.76 to 7.86) | 17.0 (15.6 to 18.9) | 100 (53.1 to 101) | 0 / 0 |
| 50/50, 64 | 8,554 (8,260 to 8,555) | 7.10 (7.09 to 7.14) | 10.9 (10.8 to 10.9) | 12.4 (12.1 to 12.6) | 7.22 (7.22 to 7.25) | 11.3 (11.1 to 11.3) | 13.5 (12.7 to 13.7) | 0 / 0 |
<!-- end -->

![Throughput of three nodes](../benchmarks/results/final/plots/throughput.svg)

![Median latency of three nodes](../benchmarks/results/final/plots/latency.svg)

Values of 100 B:

<!-- table matrix-100 -->
| workload, clients | calls/s | read p50 ms | read p95 ms | read p99 ms | write p50 ms | write p95 ms | write p99 ms | failed / uncertain |
|---|---|---|---|---|---|---|---|---|
| read-only, 1 | 4,040 (4,027 to 4,077) | 0.251 (0.249 to 0.252) | 0.294 (0.294 to 0.295) | 0.447 (0.445 to 0.448) | n/a | n/a | n/a | 0 / 0 |
| read-only, 4‡ | 12,511 (11,889 to 13,285) | 0.302 (0.289 to 0.312) | 0.477 (0.413 to 0.551) | 0.657 (0.540 to 0.763) | n/a | n/a | n/a | 0 / 0 |
| read-only, 16‡ | 33,994 (33,795 to 34,488) | 0.449 (0.445 to 0.450) | 0.674 (0.660 to 0.685) | 0.908 (0.852 to 0.946) | n/a | n/a | n/a | 0 / 0 |
| read-only, 64‡ | 83,275 (82,416 to 84,299) | 0.715 (0.707 to 0.723) | 1.20 (1.18 to 1.21) | 1.56 (1.51 to 1.62) | n/a | n/a | n/a | 0 / 0 |
| write-only, 1 | 364 (363 to 365) | n/a | n/a | n/a | 2.61 (2.61 to 2.62) | 3.30 (3.29 to 3.30) | 3.74 (3.61 to 3.76) | 0 / 0 |
| write-only, 4 | 705 (702 to 705) | n/a | n/a | n/a | 5.54 (5.54 to 5.56) | 8.41 (8.40 to 8.41) | 9.52 (9.50 to 9.69) | 0 / 0 |
| write-only, 16 | 2,541 (2,525 to 2,589) | n/a | n/a | n/a | 5.95 (5.85 to 6.04) | 9.01 (8.72 to 9.07) | 10.2 (9.92 to 10.3) | 0 / 0 |
| write-only, 64 | 9,182 (9,109 to 9,244) | n/a | n/a | n/a | 6.90 (6.87 to 6.94) | 9.64 (9.57 to 9.77) | 10.9 (10.9 to 11.2) | 0 / 0 |
| 95/5, 1 | 2,642 (2,608 to 2,646) | 0.255 (0.252 to 0.255) | 0.291 (0.290 to 0.292) | 0.317 (0.316 to 0.318) | 2.71 (2.67 to 2.73) | 3.99 (3.54 to 4.03) | 5.38 (5.03 to 5.44) | 0 / 0 |
| 95/5, 4‡ | 5,172 (4,059 to 5,262) | 0.332 (0.329 to 0.339) | 2.50 (2.48 to 2.61) | 3.22 (3.17 to 11.0) | 2.73 (2.71 to 2.81) | 4.72 (4.69 to 12.5) | 5.85 (5.61 to 14.9) | 0 / 0 |
| 95/5, 16 | 7,499 (7,389 to 7,790) | 1.52 (1.52 to 1.57) | 4.74 (4.72 to 4.77) | 5.96 (5.83 to 6.27) | 4.01 (3.94 to 4.07) | 6.97 (6.96 to 6.98) | 8.47 (8.38 to 8.58) | 0 / 0 |
| 95/5, 64 | 13,444 (13,406 to 13,459) | 4.61 (4.59 to 4.63) | 7.61 (7.58 to 7.77) | 13.9 (13.5 to 14.3) | 6.34 (6.33 to 6.38) | 10.2 (10.2 to 10.3) | 15.5 (14.8 to 16.3) | 0 / 0 |
| 50/50, 1 | 646 (639 to 653) | 0.276 (0.275 to 0.277) | 0.320 (0.319 to 0.321) | 0.352 (0.352 to 0.374) | 2.64 (2.63 to 2.64) | 3.48 (3.39 to 3.58) | 4.15 (4.05 to 4.79) | 0 / 0 |
| 50/50, 4 | 1,068 (1,066 to 1,078) | 2.32 (2.29 to 2.32) | 4.83 (4.79 to 4.93) | 5.96 (5.92 to 6.14) | 4.74 (4.71 to 4.74) | 7.51 (7.44 to 7.57) | 8.90 (8.69 to 9.00) | 0 / 0 |
| 50/50, 16§ | 2,422 (2,406 to 2,433) | 5.92 (5.89 to 5.98) | 9.58 (9.54 to 9.73) | 11.2 (10.9 to 11.3) | 6.87 (6.83 to 6.88) | 10.6 (10.6 to 10.8) | 12.2 (11.8 to 12.9) | 0 / 0 |
| 50/50, 64 | 8,441 (8,396 to 8,453) | 7.02 (7.01 to 7.04) | 10.7 (10.7 to 10.7) | 12.3 (11.8 to 12.5) | 7.23 (7.23 to 7.26) | 11.4 (11.3 to 11.5) | 13.2 (12.9 to 14.3) | 0 / 0 |
<!-- end -->

Values of 16 KiB:

<!-- table matrix-16384 -->
| workload, clients | calls/s | read p50 ms | read p95 ms | read p99 ms | write p50 ms | write p95 ms | write p99 ms | failed / uncertain |
|---|---|---|---|---|---|---|---|---|
| read-only, 1 | 3,775 (3,767 to 3,791) | 0.272 (0.271 to 0.273) | 0.314 (0.313 to 0.314) | 0.382 (0.381 to 0.388) | n/a | n/a | n/a | 0 / 0 |
| read-only, 4‡ | 10,812 (10,760 to 10,896) | 0.360 (0.357 to 0.362) | 0.504 (0.502 to 0.513) | 0.643 (0.629 to 0.667) | n/a | n/a | n/a | 0 / 0 |
| read-only, 16‡ | 29,010 (28,857 to 29,146) | 0.524 (0.523 to 0.528) | 0.784 (0.776 to 0.788) | 1.02 (0.996 to 1.04) | n/a | n/a | n/a | 0 / 0 |
| read-only, 64‡ | 60,873 (60,400 to 61,524) | 0.972 (0.964 to 0.980) | 1.57 (1.55 to 1.58) | 1.90 (1.84 to 1.95) | n/a | n/a | n/a | 0 / 0 |
| write-only, 1 | 312 (303 to 313) | n/a | n/a | n/a | 3.32 (3.31 to 3.33) | 3.68 (3.63 to 3.73) | 4.56 (4.51 to 4.59) | 0 / 0 |
| write-only, 4 | 607 (600 to 614) | n/a | n/a | n/a | 6.62 (6.28 to 6.76) | 8.27 (8.17 to 8.32) | 9.69 (9.68 to 9.73) | 0 / 0 |
| write-only, 16 | 2,051 (2,049 to 2,055) | n/a | n/a | n/a | 7.49 (7.47 to 7.51) | 10.1 (10.1 to 10.2) | 12.6 (12.3 to 13.4) | 0 / 0 |
| write-only, 64 | 6,438 (6,370 to 6,523) | n/a | n/a | n/a | 9.33 (9.22 to 9.37) | 13.1 (12.8 to 13.4) | 20.7 (18.8 to 23.3) | 0 / 0 |
| 95/5, 1 | 2,362 (2,352 to 2,371) | 0.283 (0.282 to 0.284) | 0.330 (0.327 to 0.330) | 0.391 (0.388 to 0.394) | 2.88 (2.87 to 2.89) | 3.59 (3.46 to 3.67) | 13.0 (12.1 to 15.0) | 0 / 0 |
| 95/5, 4 | 4,642 (4,463 to 4,665) | 0.392 (0.389 to 0.396) | 2.43 (2.40 to 2.50) | 3.40 (3.39 to 3.56) | 3.12 (3.10 to 3.23) | 5.26 (5.24 to 5.49) | 6.49 (6.47 to 7.30) | 0 / 0 |
| 95/5, 16 | 7,312 (7,088 to 7,425) | 1.69 (1.67 to 1.74) | 4.55 (4.49 to 4.59) | 5.93 (5.88 to 5.97) | 4.67 (4.66 to 4.82) | 8.12 (8.05 to 8.32) | 9.94 (9.81 to 10.5) | 0 / 0 |
| 95/5, 64 | 13,659 (13,574 to 13,750) | 4.25 (4.19 to 4.30) | 7.58 (7.57 to 7.58) | 8.82 (8.74 to 8.95) | 7.46 (7.45 to 7.48) | 11.3 (11.1 to 11.5) | 13.3 (12.8 to 14.3) | 0 / 0 |
| 50/50, 1 | 582 (573 to 591) | 0.313 (0.313 to 0.313) | 0.367 (0.364 to 0.367) | 0.463 (0.463 to 0.463) | 2.98 (2.95 to 2.99) | 3.60 (3.59 to 3.65) | 4.36 (4.27 to 4.44) | 0 / 0 |
| 50/50, 4 | 991 (987 to 998) | 2.29 (2.25 to 2.30) | 4.48 (4.45 to 4.49) | 5.78 (5.63 to 5.80) | 5.88 (5.87 to 5.90) | 8.20 (8.20 to 8.27) | 9.69 (9.68 to 9.70) | 0 / 0 |
| 50/50, 16 | 2,345 (2,341 to 2,363) | 6.08 (5.42 to 6.25) | 8.74 (8.68 to 8.91) | 11.4 (11.3 to 11.5) | 7.47 (7.45 to 7.47) | 9.95 (9.82 to 10.2) | 12.3 (12.1 to 12.6) | 0 / 0 |
| 50/50, 64 | 7,661 (7,647 to 7,735) | 7.85 (7.84 to 7.90) | 12.0 (11.5 to 12.1) | 17.3 (16.2 to 17.4) | 8.27 (8.25 to 8.27) | 11.6 (11.1 to 11.8) | 20.7 (19.6 to 21.5) | 0 / 0 |
<!-- end -->

**The point 50/50 with 16 clients and 1 KiB is misleading.** The first pass gave 2,465 calls/s (2,423 to 2,468). It had to be repeated, because one trial ran at a low clock, and the repeat gave 1,412. The rule says that the repeat is shown. During the whole repeat, the SSD was slow: it completed about 500 to 600 flushes per second at 0.72 to 0.90 ms each, where 850 at 0.52 ms are normal. The points next to it, with 100 B and 16 KiB, agree with the first pass. See [slow phases of the SSD](#slow-phases-of-the-ssd).

### Write latency and fsync

<!-- table write-fsync -->
| nodes | clients | write p50 ms | raw fsync p50 ms, one writer | ratio | raw fsync p50 ms, one writer per node | ratio |
|---|---|---|---|---|---|---|
| 1 | 1 | 1.29 | 1.05 | 1.2 | 1.05 | 1.2 |
| 1 | 16 | 2.32 | 1.05 | 2.2 | 1.05 | 2.2 |
| 3 | 1 | 2.68 | 1.05 | 2.6 | 2.04 | 1.3 |
| 3 | 4 | 5.59 | 1.05 | 5.3 | 2.04 | 2.7 |
| 3 | 16 | 6.02 | 1.05 | 5.7 | 2.04 | 3.0 |
| 3 | 64 | 7.33 | 1.05 | 7.0 | 2.04 | 3.6 |
| 5 | 1 | 3.24 | 1.05 | 3.1 | 2.07 | 1.6 |
| 5 | 16 | 6.20 | 1.05 | 5.9 | 2.07 | 3.0 |
<!-- end -->

- **One node, one client** pays for one fsync and about 0.2 ms of other work.
- **Three nodes, one client** pay for two fsyncs in a row. The leader syncs an entry before it sends it, and a follower syncs it before it answers. Two times 1.05 ms are 2.1 ms of the 2.68 ms.
- **Five nodes** need the answers of two followers, while four followers sync at the same time on one disk. That fits the higher latency.
- **More clients** wait for work that is already under way. One frame is written per fsync, and one request with entries is in flight to each follower. A new write first waits for these and then for its own turn. With 16 clients a write takes about three of the 2 ms that an fsync takes when all three nodes sync at once.
- **Throughput grows much more than latency.** From 1 to 64 clients it rises from 354 to 8,377 writes/s, while the p50 rises from 2.68 to 7.33 ms, because the waiting writes share the next fsync.

The first two points follow from the code and the measured fsync latency. The explanation for many clients is consistent with the numbers, but the time of a single write was not traced through its stages.

**Reads slow down when there are writes.** Linearizable reads with 16 clients take 0.461 ms alone, 1.57 ms with 5% writes, and 6.04 ms with 50% writes in the first pass. A linearizable read writes nothing, but a majority must confirm the leader. The event loop of each node handles these messages and waits during its own fsync, so the read waits for the disk too.

## Cluster size

One and five nodes were measured with a subset: 1 and 16 clients, 1 KiB, all four workloads.

<!-- table nodes -->
| workload, clients, nodes | calls/s | read p50 ms | read p95 ms | read p99 ms | write p50 ms | write p95 ms | write p99 ms | failed / uncertain |
|---|---|---|---|---|---|---|---|---|
| read-only, 1, 1§ | 10,535 (10,417 to 10,637) | 0.0970 (0.0960 to 0.0980) | 0.128 (0.128 to 0.128) | 0.180 (0.179 to 0.187) | n/a | n/a | n/a | 0 / 0 |
| read-only, 1, 3 | 4,014 (4,010 to 4,043) | 0.254 (0.253 to 0.254) | 0.294 (0.293 to 0.294) | 0.429 (0.422 to 0.437) | n/a | n/a | n/a | 0 / 0 |
| read-only, 1, 5‡ | 3,802 (3,765 to 3,821) | 0.253 (0.252 to 0.254) | 0.328 (0.325 to 0.355) | 0.517 (0.506 to 0.527) | n/a | n/a | n/a | 0 / 0 |
| read-only, 16, 1‡ | 56,477 (55,151 to 57,846) | 0.258 (0.252 to 0.265) | 0.497 (0.486 to 0.504) | 0.666 (0.648 to 0.684) | n/a | n/a | n/a | 0 / 0 |
| read-only, 16, 3‡ | 32,984 (32,705 to 33,260) | 0.461 (0.458 to 0.463) | 0.701 (0.689 to 0.709) | 0.941 (0.907 to 0.989) | n/a | n/a | n/a | 0 / 0 |
| read-only, 16, 5‡ | 27,784 (27,404 to 28,123) | 0.523 (0.512 to 0.532) | 0.958 (0.955 to 0.969) | 1.22 (1.19 to 1.23) | n/a | n/a | n/a | 0 / 0 |
| write-only, 1, 1§ | 736 (735 to 737) | n/a | n/a | n/a | 1.29 (1.28 to 1.29) | 1.76 (1.75 to 1.77) | 2.00 (1.97 to 2.01) | 0 / 0 |
| write-only, 1, 3 | 354 (354 to 355) | n/a | n/a | n/a | 2.68 (2.67 to 2.69) | 3.35 (3.35 to 3.37) | 3.81 (3.80 to 3.91) | 0 / 0 |
| write-only, 1, 5 | 308 (308 to 308) | n/a | n/a | n/a | 3.24 (3.24 to 3.25) | 4.30 (4.29 to 4.32) | 4.92 (4.89 to 4.95) | 0 / 0 |
| write-only, 16, 1 | 6,732 (6,708 to 6,789) | n/a | n/a | n/a | 2.32 (2.30 to 2.32) | 2.69 (2.65 to 2.72) | 3.48 (3.47 to 3.52) | 0 / 0 |
| write-only, 16, 3 | 2,505 (2,492 to 2,559) | n/a | n/a | n/a | 6.02 (5.93 to 6.13) | 8.92 (8.63 to 9.01) | 10.1 (10.0 to 10.4) | 0 / 0 |
| write-only, 16, 5 | 2,426 (2,395 to 2,440) | n/a | n/a | n/a | 6.20 (6.13 to 6.43) | 9.13 (9.01 to 9.26) | 10.5 (10.5 to 10.7) | 0 / 0 |
| 95/5, 1, 1§ | 6,363 (6,301 to 6,379) | 0.0990 (0.0990 to 0.0990) | 0.129 (0.129 to 0.129) | 0.161 (0.160 to 0.165) | 1.29 (1.29 to 1.29) | 1.51 (1.45 to 1.51) | 1.86 (1.74 to 1.86) | 0 / 0 |
| 95/5, 1, 3 | 2,578 (2,516 to 2,628) | 0.258 (0.257 to 0.260) | 0.297 (0.297 to 0.298) | 0.333 (0.331 to 0.339) | 2.69 (2.68 to 2.70) | 3.77 (3.74 to 3.89) | 5.37 (5.35 to 5.84) | 0 / 0 |
| 95/5, 1, 5 | 2,514 (2,490 to 2,545) | 0.256 (0.256 to 0.257) | 0.316 (0.315 to 0.317) | 0.439 (0.431 to 0.460) | 2.70 (2.68 to 2.71) | 3.72 (3.70 to 3.72) | 4.32 (4.24 to 4.39) | 0 / 0 |
| 95/5, 16, 1 | 15,158 (15,116 to 15,268) | 0.382 (0.382 to 0.389) | 2.64 (2.64 to 2.66) | 2.97 (2.93 to 3.01) | 1.61 (1.60 to 1.62) | 2.82 (2.81 to 2.85) | 3.25 (3.22 to 3.27) | 0 / 0 |
| 95/5, 16, 3§ | 7,551 (7,374 to 7,784) | 1.57 (1.54 to 1.57) | 4.67 (4.62 to 4.68) | 5.75 (5.73 to 5.82) | 3.97 (3.91 to 4.03) | 6.97 (6.97 to 7.03) | 8.23 (8.09 to 8.32) | 0 / 0 |
| 95/5, 16, 5 | 6,936 (6,934 to 7,066) | 1.87 (1.79 to 1.87) | 5.10 (5.06 to 5.13) | 6.27 (6.26 to 6.36) | 4.36 (4.35 to 4.37) | 7.23 (7.22 to 7.31) | 8.52 (8.49 to 8.59) | 0 / 0 |
| 50/50, 1, 1 | 1,390 (1,348 to 1,404) | 0.114 (0.114 to 0.116) | 0.215 (0.181 to 0.230) | 0.314 (0.309 to 0.326) | 1.29 (1.29 to 1.30) | 1.55 (1.50 to 1.60) | 1.91 (1.81 to 1.96) | 0 / 0 |
| 50/50, 1, 3 | 620 (609 to 634) | 0.283 (0.279 to 0.284) | 0.324 (0.324 to 0.327) | 0.358 (0.357 to 0.362) | 2.73 (2.73 to 2.75) | 3.71 (3.54 to 3.91) | 4.30 (4.27 to 5.10) | 0 / 0 |
| 50/50, 1, 5§ | 588 (576 to 595) | 0.285 (0.282 to 0.291) | 0.346 (0.343 to 0.359) | 0.530 (0.506 to 0.538) | 2.97 (2.96 to 2.99) | 4.05 (4.03 to 4.06) | 4.75 (4.62 to 4.75) | 0 / 0 |
| 50/50, 16, 1 | 6,753 (6,747 to 6,770) | 2.37 (2.37 to 2.38) | 2.83 (2.79 to 2.83) | 3.40 (3.40 to 3.50) | 2.43 (2.43 to 2.44) | 2.90 (2.87 to 2.91) | 3.49 (3.46 to 3.52) | 0 / 0 |
| 50/50, 16, 3§† | 1,412 (1,383 to 1,706) | 7.46 (7.00 to 7.54) | 13.5 (12.7 to 16.8) | 98.6 (56.2 to 102) | 7.85 (7.76 to 7.86) | 17.0 (15.6 to 18.9) | 100 (53.1 to 101) | 0 / 0 |
| 50/50, 16, 5 | 2,298 (2,284 to 2,302) | 6.83 (6.83 to 6.84) | 10.5 (10.5 to 10.6) | 11.7 (11.4 to 11.8) | 7.07 (7.06 to 7.08) | 10.6 (10.6 to 10.7) | 12.1 (12.0 to 12.2) | 0 / 0 |
<!-- end -->

![Cluster size](../benchmarks/results/final/plots/nodes.svg)

One node needs no messages and only its own fsync. Going from one to three nodes costs about half of the write throughput with one client and more with 16. Going from three to five costs little, 2,505 to 2,426 writes/s with 16 clients. On separate machines the nodes would not share a disk, so this comparison would look different.

### Resources

Sampled once per second during the window. Disk flushes are those of the whole SSD.

<!-- table resources -->
| nodes, workload, clients | CPU cores, all nodes | CPU cores, load generator | memory of the largest node, MB | disk flushes/s | flushes per write |
|---|---|---|---|---|---|
| 1, read-only, 1 | 1.13 (1.13 to 1.13) | 1.05 (1.04 to 1.05) | 25.7 (24.2 to 27.3) | 0.222 (0.111 to 1.000) | n/a |
| 1, read-only, 16 | 2.79 (2.77 to 2.81) | 3.43 (3.37 to 3.50) | 31.4 (29.6 to 32.8) | 0.111 (0.111 to 0.222) | n/a |
| 1, write-only, 1 | 0.174 (0.173 to 0.177) | 0.107 (0.103 to 0.107) | 53.6 (46.3 to 65.6) | 738 (737 to 738) | 1.00 (1.00 to 1.00) |
| 1, write-only, 16 | 0.494 (0.494 to 0.503) | 0.403 (0.394 to 0.413) | 71.8 (64.0 to 76.0) | 844 (842 to 851) | 0.125 (0.125 to 0.125) |
| 1, 95/5, 1 | 0.720 (0.720 to 0.723) | 0.653 (0.648 to 0.659) | 68.0 (56.3 to 78.6) | 321 (314 to 321) | 1.00 (1.00 to 1.00) |
| 1, 95/5, 16 | 0.854 (0.840 to 0.855) | 0.918 (0.909 to 0.922) | 53.0 (37.7 to 65.7) | 659 (653 to 660) | 0.874 (0.865 to 0.877) |
| 1, 50/50, 1 | 0.254 (0.251 to 0.256) | 0.181 (0.174 to 0.183) | 58.3 (54.2 to 71.9) | 692 (688 to 696) | 1.00 (0.999 to 1.00) |
| 1, 50/50, 16 | 0.525 (0.525 to 0.527) | 0.470 (0.465 to 0.472) | 65.7 (52.3 to 80.7) | 804 (804 to 807) | 0.239 (0.238 to 0.240) |
| 3, read-only, 1 | 2.69 (2.68 to 2.71) | 0.592 (0.590 to 0.593) | 28.2 (27.4 to 28.9) | 0.111 (0.111 to 0.111) | n/a |
| 3, read-only, 16 | 5.15 (5.13 to 5.16) | 2.59 (2.58 to 2.61) | 84.5 (65.6 to 105) | 0.167 (0.111 to 2.11) | n/a |
| 3, write-only, 1 | 0.491 (0.486 to 0.496) | 0.0611 (0 to 0.0611) | 74.8 (66.0 to 82.9) | 830 (824 to 830) | 2.35 (2.32 to 2.35) |
| 3, write-only, 16 | 0.631 (0.627 to 0.631) | 0.192 (0.191 to 0.194) | 72.6 (45.1 to 74.0) | 852 (851 to 853) | 0.340 (0.333 to 0.342) |
| 3, 95/5, 1 | 1.75 (1.73 to 1.84) | 0.384 (0.376 to 0.396) | 72.8 (68.8 to 183) | 322 (320 to 331) | 2.50 (2.48 to 2.53) |
| 3, 95/5, 16 | 1.42 (1.38 to 1.44) | 0.538 (0.535 to 0.552) | 71.7 (49.3 to 83.0) | 801 (775 to 811) | 2.13 (2.13 to 2.13) |
| 3, 50/50, 1 | 0.637 (0.621 to 0.647) | 0.103 (0.0989 to 0.103) | 86.6 (82.7 to 98.4) | 776 (774 to 781) | 2.47 (2.47 to 2.48) |
| 3, 50/50, 16 | 0.448 (0.448 to 0.543) | 0.122 (0.120 to 0.149) | 72.1 (61.3 to 80.0) | 500 (493 to 593) | 0.708 (0.705 to 0.713) |
| 5, read-only, 1 | 4.42 (4.41 to 4.47) | 0.595 (0.591 to 0.599) | 27.9 (26.5 to 28.2) | 0.111 (0.111 to 1.000) | n/a |
| 5, read-only, 16 | 8.20 (8.17 to 8.23) | 2.32 (2.27 to 2.35) | 31.3 (29.8 to 32.8) | 0.111 (0.111 to 1.22) | n/a |
| 5, write-only, 1 | 0.760 (0.750 to 0.760) | 0.0544 (0.0533 to 0.0555) | 48.4 (39.2 to 55.4) | 900 (897 to 904) | 2.92 (2.92 to 2.94) |
| 5, write-only, 16 | 0.991 (0.972 to 0.992) | 0.200 (0.194 to 0.200) | 78.5 (73.3 to 83.7) | 854 (854 to 855) | 0.352 (0.350 to 0.357) |
| 5, 95/5, 1 | 2.93 (2.88 to 2.96) | 0.399 (0.391 to 0.401) | 54.8 (50.4 to 59.6) | 395 (374 to 402) | 3.08 (3.06 to 3.10) |
| 5, 95/5, 16 | 2.16 (2.13 to 2.23) | 0.534 (0.527 to 0.542) | 55.9 (43.3 to 72.6) | 835 (830 to 842) | 2.43 (2.42 to 2.44) |
| 5, 50/50, 1 | 1.04 (1.03 to 1.11) | 0.0978 (0.0978 to 0.104) | 49.2 (39.9 to 59.0) | 853 (840 to 860) | 2.87 (2.84 to 2.90) |
| 5, 50/50, 16 | 1.22 (1.22 to 1.23) | 0.214 (0.214 to 0.216) | 66.9 (61.8 to 68.6) | 846 (845 to 847) | 0.742 (0.735 to 0.745) |
<!-- end -->

Read-only load is limited by the CPU, and write load by the disk: write-only runs use less than one CPU core for all nodes together. The flushes per write show the group commit. With one client and one node each write has its own flush. With 16 clients about eight writes share one.

## Sync always against never

`never` skips the fsync. **It is not durable:** a power failure can lose confirmed writes. It is here only to show what durability costs. Write-only, 16 clients.

<!-- table sync -->
| mode | calls/s | write p50 ms | write p95 ms | write p99 ms | failed / uncertain |
|---|---|---|---|---|---|
| always | 2,471 (2,424 to 2,483) | 6.09 (6.00 to 6.34) | 9.10 (8.99 to 9.33) | 15.4 (15.1 to 15.7) | 0 / 0 |
| never (**not durable**)‡ | 27,013 (26,457 to 27,654) | 0.563 (0.549 to 0.573) | 0.857 (0.842 to 0.877) | 1.24 (1.19 to 1.29) | 0 / 0 |
<!-- end -->

![Sync always against never](../benchmarks/results/final/plots/sync.svg)

## Read modes

Read-only, 16 clients.

<!-- table reads -->
| read mode | calls/s | read p50 ms | read p95 ms | read p99 ms | failed / uncertain |
|---|---|---|---|---|---|
| linearizable‡ | 31,582 (31,062 to 32,369) | 0.457 (0.448 to 0.464) | 0.856 (0.832 to 0.877) | 1.08 (1.05 to 1.11) | 0 / 0 |
| log | 2,485 (2,482 to 2,524) | 6.16 (6.04 to 6.18) | 9.22 (9.05 to 9.35) | 10.4 (10.1 to 10.5) | 0 / 0 |
| stale‡ | 59,435 (58,540 to 60,019) | 0.243 (0.242 to 0.247) | 0.472 (0.469 to 0.485) | 0.631 (0.615 to 0.660) | 0 / 0 |
<!-- end -->

![Read modes](../benchmarks/results/final/plots/reads.svg)

- **log** puts each read through the log, so it costs as much as a write.
- **linearizable** gives the same guarantee with one exchange of messages with a majority and no fsync. Reads that arrive together share an exchange.
- **stale** asks one node, which answers from its memory. The clients are spread over all nodes. The answer can be old.

## Added network delay

The delay is added to every message between nodes, in each direction. Write-only, 16 clients.

<!-- table delay -->
| added delay per direction, ms | calls/s | write p50 ms | write p95 ms | write p99 ms | failed / uncertain |
|---|---|---|---|---|---|
| 0§ | 2,491 (2,466 to 2,503) | 6.00 (5.99 to 6.08) | 9.06 (9.00 to 9.09) | 14.9 (10.1 to 16.2) | 0 / 0 |
| 5 | 843 (842 to 845) | 18.8 (18.6 to 18.8) | 22.9 (22.9 to 22.9) | 24.7 (24.6 to 25.1) | 0 / 0 |
| 25‡ | 198 (194 to 200) | 85.8 (66.5 to 89.1) | 102 (98.8 to 107) | 106 (103 to 125) | 0 / 0 |
<!-- end -->

![Added network delay](../benchmarks/results/final/plots/delay.svg)

A write needs one round trip to a follower, which is 10 ms and 50 ms here. The p50 is 1.7 to 1.9 times that. With one request in flight to each follower, a new write waits for the rest of the current round trip before its own begins. This is a clear cost of the simple design. Several requests in flight should remove most of this wait, but that was not tried.

## Group commit

The limit is on events per batch, and an event is a write, a message or a tick. Write-only, 64 clients.

<!-- table group -->
| events per batch, at most | calls/s | write p50 ms | write p95 ms | write p99 ms | failed / uncertain | entries per frame, leader |
|---|---|---|---|---|---|---|
| 1 | 700 (697 to 702) | 91.2 (91.0 to 91.7) | 101 (100 to 101) | 105 (104 to 105) | 0 / 0 | 1.00 (1.00 to 1.00) |
| 4 | 2,141 (2,086 to 2,148) | 29.8 (29.8 to 29.8) | 33.5 (33.4 to 33.8) | 38.3 (38.0 to 39.1) | 0 / 0 | 3.16 (3.15 to 3.16) |
| 16 | 5,990 (5,984 to 6,001) | 10.3 (10.1 to 10.9) | 14.1 (13.9 to 14.1) | 15.9 (15.6 to 16.0) | 0 / 0 | 9.82 (9.80 to 9.84) |
| 64‡ | 8,380 (5,794 to 8,432) | 7.32 (7.28 to 8.38) | 10.1 (9.84 to 18.7) | 12.0 (11.8 to 109) | 0 / 0 | 16.0 (15.9 to 16.1) |
| 1024§ | 8,401 (8,334 to 8,439) | 7.30 (7.30 to 7.36) | 10.0 (9.85 to 10.0) | 11.8 (11.8 to 11.8) | 0 / 0 | 16.0 (15.9 to 16.2) |
<!-- end -->

![Group commit](../benchmarks/results/final/plots/group.svg)

With a limit of 1, each write has its own fsync on the leader. Above 64 a higher limit changes nothing, because 64 clients cannot have more than 64 writes waiting. In fact, only 16 share a frame. The others are at a different stage, for example on the way to the followers.

## Failover

Twenty times, the leader was killed with SIGKILL under a write-only load of 4 clients with a timeout of 400 ms per call. All 20 kills led to one election each and a new leader.

<!-- table failover -->
| ms after the kill | kills | min | median | p90 | max | source |
|---|---|---|---|---|---|---|
| first failed status call | 20 | 3.84 | 104 | 105 | 105 | harness, polls every 100 ms |
| first candidate starts an election | 20 | 541 | 665 | 866 | 973 | node logs |
| a new leader has won | 20 | 546 | 671 | 871 | 977 | node logs |
| the harness sees the new leader | 20 | 633 | 741 | 952 | 1,053 | harness, polls every 100 ms |
| first confirmed write | 20 | 561 | 732 | 886 | 1,053 | call trace |
| longest pause between confirmed writes | 20 | 561 | 734 | 892 | 1,054 | call trace |
<!-- end -->

![Twenty leader kills](../benchmarks/results/final/plots/failover.svg)

- **Detection.** The first failed status call is seen after about 104 ms, but this is mostly the harness, which asks every 100 ms. The followers notice the silence only through their election timeout. The start of the first election in the logs is the best measure of that. The check before an election (PreVote) is not logged, so the true moment lies slightly earlier.
- **Election.** Once started, it is won in about 5 ms. The random timeout of 500 to 1000 ms is nearly all of the failover time. A shorter timeout would make failover faster, and elections during a slow disk phase more likely.
- **First confirmed write.** It follows the election by 7 to 83 ms, in which the clients find the new leader. The clients retry every 25 ms.
- The harness sees the new leader late, for the same reason as above. So its number can be higher than the time of the first write.

<!-- table failover-calls -->
| calls that ended after the kill | total | per kill: min | median | max |
|---|---|---|---|---|
| uncertain | 80 | 4 | 4.00 | 4 |
| failed | 36 | 0 | 0 | 4 |
<!-- end -->

**Uncertain** means that the client does not know whether the write took effect. At each kill, every one of the 4 clients had one such call. **Failed** means that the write was certainly not sent. This happened in the 9 kills in which the election took longer than two timeouts of 400 ms. Both counts follow from the number of clients and the timeout, and say nothing about lost data. This experiment does not check for lost writes. The tests in `tests/` do that.

<details>
<summary>Each kill</summary>

<!-- table failover-kills -->
| kill | elections started | started ms | won ms | first write ms | uncertain | failed |
|---|---|---|---|---|---|---|
| kill-01 | 1 | 605 | 608 | 636 | 4 | 0 |
| kill-02 | 1 | 622 | 627 | 664 | 4 | 0 |
| kill-03 | 1 | 836 | 841 | 859 | 4 | 4 |
| kill-04 | 1 | 676 | 682 | 721 | 4 | 0 |
| kill-05 | 1 | 552 | 556 | 587 | 4 | 0 |
| kill-06 | 1 | 918 | 922 | 962 | 4 | 4 |
| kill-07 | 1 | 557 | 560 | 640 | 4 | 0 |
| kill-08 | 1 | 802 | 807 | 859 | 4 | 4 |
| kill-09 | 1 | 635 | 639 | 667 | 4 | 0 |
| kill-10 | 1 | 866 | 871 | 886 | 4 | 4 |
| kill-11 | 1 | 655 | 660 | 743 | 4 | 0 |
| kill-12 | 1 | 549 | 554 | 561 | 4 | 0 |
| kill-13 | 1 | 856 | 862 | 885 | 4 | 4 |
| kill-14 | 1 | 839 | 844 | 882 | 4 | 4 |
| kill-15 | 1 | 843 | 847 | 861 | 4 | 4 |
| kill-16 | 1 | 831 | 836 | 869 | 4 | 4 |
| kill-17 | 1 | 973 | 977 | 1,053 | 4 | 4 |
| kill-18 | 1 | 595 | 600 | 651 | 4 | 0 |
| kill-19 | 1 | 541 | 546 | 590 | 4 | 0 |
| kill-20 | 1 | 619 | 624 | 641 | 4 | 0 |
<!-- end -->

</details>

## Recovery

A follower is killed after a number of writes of 4 KiB, with or without a snapshot, and started again.

<!-- table recovery -->
| writes of 4 KiB | snapshot | log at the start, MB | files of the node, MB | storage recovery, ms | started and caught up, ms |
|---|---|---|---|---|---|
| 2,048 | no | 8.51 (8.51 to 8.51) | 8.52 (8.52 to 8.52) | 20.0 (18.4 to 20.9) | 113 (112 to 132) |
| 2,048 | yes | 8.51 (8.51 to 8.51) | 9.58 (9.58 to 9.58) | 23.0 (22.2 to 25.8) | 111 (31.8 to 113) |
| 8,192 | no | 34.0 (34.0 to 34.0) | 34.1 (34.1 to 34.1) | 27.8 (27.6 to 30.7) | 112 (112 to 141) |
| 8,192 | yes | 17.3 (17.3 to 17.3) | 18.3 (18.3 to 18.4) | 24.0 (23.9 to 29.4) | 111 (37.1 to 114) |
| 16,384 | no | 68.1 (68.1 to 68.1) | 68.1 (68.1 to 68.1) | 45.7 (45.6 to 47.6) | 161 (158 to 218) |
| 16,384 | yes | 17.8 (17.8 to 17.9) | 18.9 (18.9 to 18.9) | 27.3 (24.8 to 31.1) | 112 (33.2 to 114) |
<!-- end -->

![Recovery](../benchmarks/results/final/plots/recovery.svg)

"Storage recovery" is what the node measures: reading the snapshot and the log. It grows with the log, from 20.0 ms for 8.51 MB to 45.7 ms for 68.1 MB. A snapshot bounds it, because the log behind it is removed. For the smallest log the snapshot does not help, as nothing can be removed yet. "Started and caught up" includes the start of the process and the polling of the harness every 100 ms, so most of its values are near 112 ms. It is not exact enough to compare the cases.

This is a good case for snapshots: there are only 256 keys, so the snapshot has about 1 MB. With many different keys it would grow with the data.

## Disk use before and after compaction

<!-- table compaction -->
| writes of 4 KiB | log before, MB | log after, MB | files before, MB | files after, MB | freed |
|---|---|---|---|---|---|
| 2,048 | 8.51 (8.51 to 8.51) | 8.51 (8.51 to 8.51) | 8.52 (8.52 to 8.52) | 9.58 (9.58 to 9.58) | -12.4 (-12.4 to -12.4) % |
| 8,192 | 34.0 (34.0 to 34.0) | 17.3 (17.3 to 17.3) | 34.1 (34.1 to 34.1) | 18.3 (18.3 to 18.4) | 46.1 (46.1 to 46.2) % |
| 16,384 | 68.1 (68.1 to 68.1) | 17.8 (17.8 to 17.8) | 68.1 (68.1 to 68.1) | 18.9 (18.9 to 18.9) | 72.2 (72.2 to 72.3) % |
<!-- end -->

![Disk use](../benchmarks/results/final/plots/compaction.svg)

The log shrinks only by whole segments of 16 MiB, and the last 1,000 entries stay for slow followers. So about 17 MB remain however long the log was. With 2,048 writes the log is still in one segment. Nothing is removed, and the snapshot makes the files larger.

## Comparison with etcd

Both databases ran three nodes on this machine with durable writes and linearizable reads, 16 clients and values of 1 KiB. They used the same load generator, seeds and timing. They took turns trial by trial, each with a fresh cluster. Requests went straight to the leader of each.

<!-- table etcd -->
| workload, database | calls/s | read p50 ms | read p95 ms | read p99 ms | write p50 ms | write p95 ms | write p99 ms | failed / uncertain |
|---|---|---|---|---|---|---|---|---|
| read-only, PanchDB‡ | 31,662 (30,916 to 32,210) | 0.457 (0.449 to 0.466) | 0.854 (0.844 to 0.882) | 1.08 (1.05 to 1.11) | n/a | n/a | n/a | 0 / 0 |
| read-only, etcd 3.6.5‡ | 38,595 (38,126 to 38,871) | 0.385 (0.383 to 0.392) | 0.651 (0.640 to 0.660) | 0.978 (0.954 to 0.992) | n/a | n/a | n/a | 0 / 0 |
| write-only, PanchDB | 2,530 (2,498 to 2,561) | n/a | n/a | n/a | 6.00 (5.91 to 6.07) | 8.96 (8.70 to 9.04) | 9.97 (9.91 to 10.4) | 0 / 0 |
| write-only, etcd 3.6.5 | 2,645 (2,610 to 2,658) | n/a | n/a | n/a | 5.98 (5.93 to 6.05) | 8.51 (8.48 to 8.78) | 10.8 (10.4 to 11.5) | 0 / 0 |
| 95/5, PanchDB | 7,052 (7,028 to 7,075) | 1.56 (1.55 to 1.58) | 4.88 (4.85 to 4.97) | 12.7 (12.2 to 13.2) | 4.12 (4.07 to 4.18) | 7.52 (7.39 to 8.17) | 14.8 (14.5 to 15.1) | 0 / 0 |
| 95/5, etcd 3.6.5§† | 8,216 (5,928 to 8,745) | 1.16 (1.13 to 1.55) | 5.22 (4.91 to 11.0) | 7.15 (6.65 to 14.0) | 3.34 (3.02 to 3.73) | 6.05 (5.54 to 12.4) | 7.46 (7.10 to 15.0) | 0 / 0 |
| 50/50, PanchDB | 2,461 (2,450 to 2,471) | 6.00 (5.91 to 6.03) | 10.0 (9.87 to 10.1) | 10.8 (10.7 to 10.9) | 6.87 (6.86 to 6.88) | 10.4 (10.4 to 10.4) | 11.4 (11.3 to 11.5) | 0 / 0 |
| 50/50, etcd 3.6.5 | 2,529 (2,355 to 2,544) | 7.16 (7.11 to 7.59) | 11.9 (11.7 to 13.3) | 13.8 (13.7 to 20.4) | 5.50 (5.38 to 5.55) | 7.84 (7.84 to 9.51) | 10.1 (9.40 to 17.4) | 0 / 0 |
<!-- end -->

![PanchDB and etcd](../benchmarks/results/final/plots/etcd.svg)

![Write latency of PanchDB and etcd](../benchmarks/results/final/plots/etcd-latency.svg)

**For 95/5, compare only within one pass.** Only etcd met the rule for a repeat, so the table and the plots show etcd from the repeat and PanchDB from the first pass. The repeat ran both databases, and this table has both passes:

<!-- table etcd-passes -->
| workload, database, pass | calls/s | read p50 ms | read p95 ms | read p99 ms | write p50 ms | write p95 ms | write p99 ms | failed / uncertain | ms per disk flush |
|---|---|---|---|---|---|---|---|---|---|
| read-only, PanchDB, first | 31,726 (30,961 to 31,958) | 0.457 (0.453 to 0.465) | 0.849 (0.847 to 0.882) | 1.08 (1.05 to 1.11) | n/a | n/a | n/a | 0 / 0 | n/a |
| read-only, PanchDB, repeat | 31,598 (30,916 to 32,210) | 0.457 (0.449 to 0.466) | 0.859 (0.844 to 0.880) | 1.08 (1.07 to 1.10) | n/a | n/a | n/a | 0 / 0 | n/a |
| read-only, etcd 3.6.5, first | 38,592 (38,538 to 38,598) | 0.385 (0.384 to 0.387) | 0.652 (0.640 to 0.655) | 0.979 (0.954 to 0.992) | n/a | n/a | n/a | 0 / 0 | n/a |
| read-only, etcd 3.6.5, repeat | 38,636 (38,126 to 38,871) | 0.383 (0.383 to 0.392) | 0.650 (0.643 to 0.660) | 0.978 (0.958 to 0.992) | n/a | n/a | n/a | 0 / 0 | n/a |
| 95/5, PanchDB, first | 7,052 (7,028 to 7,075) | 1.56 (1.55 to 1.58) | 4.88 (4.85 to 4.97) | 12.7 (12.2 to 13.2) | 4.12 (4.07 to 4.18) | 7.52 (7.39 to 8.17) | 14.8 (14.5 to 15.1) | 0 / 0 | 0.517 (0.514 to 0.519) |
| 95/5, PanchDB, repeat | 7,622 (7,044 to 7,775) | 1.56 (1.54 to 1.57) | 4.64 (4.63 to 4.87) | 5.75 (5.74 to 12.2) | 4.02 (3.98 to 4.21) | 7.02 (6.93 to 7.51) | 8.34 (7.87 to 15.1) | 0 / 0 | 0.514 (0.513 to 0.515) |
| 95/5, etcd 3.6.5, first | 6,192 (5,688 to 6,734) | 1.33 (1.15 to 1.46) | 11.6 (6.76 to 12.1) | 14.8 (13.2 to 14.9) | 3.66 (3.65 to 3.79) | 13.5 (10.8 to 13.5) | 16.0 (14.2 to 16.1) | 0 / 0 | 0.811 (0.795 to 0.814) |
| 95/5, etcd 3.6.5, repeat | 8,216 (5,928 to 8,745) | 1.16 (1.13 to 1.55) | 5.22 (4.91 to 11.0) | 7.15 (6.65 to 14.0) | 3.34 (3.02 to 3.73) | 6.05 (5.54 to 12.4) | 7.46 (7.10 to 15.0) | 0 / 0 | 0.798 (0.760 to 0.814) |
<!-- end -->

- **Write-only and 50/50:** throughput within about 5%. The spread of the trials overlaps for 50/50, and for write-only etcd is slightly ahead.
- **95/5:** PanchDB was ahead in the first pass and etcd in the repeat. There is no stable order.
- **Read-only:** etcd answers 22% more reads, with lower latency and less CPU in the servers. Both were throttled by heat.
- **Mixed 50/50:** etcd has faster writes (p50 5.50 against 6.87 ms), and PanchDB has faster reads (6.00 against 7.16 ms).

<!-- table etcd-resources -->
| workload, database | CPU cores, all nodes | CPU cores, load generator | memory of the largest node, MB | disk flushes/s | disk MB/s | flushes per write |
|---|---|---|---|---|---|---|
| read-only, PanchDB | 5.47 (5.42 to 5.48) | 2.21 (2.18 to 2.21) | 27.8 (26.9 to 28.2) | 0.111 (0.111 to 0.222) | 0.0118 (0.00637 to 0.0523) | n/a |
| read-only, etcd 3.6.5 | 5.05 (5.03 to 5.10) | 2.55 (2.53 to 2.57) | 57.1 (56.4 to 58.1) | 0.111 (0.111 to 0.222) | 0.0150 (0.00865 to 0.0555) | n/a |
| write-only, PanchDB | 0.627 (0.625 to 0.633) | 0.196 (0.190 to 0.198) | 58.1 (57.1 to 58.5) | 858 (857 to 859) | 33.2 (32.8 to 33.3) | 0.340 (0.335 to 0.344) |
| write-only, etcd 3.6.5 | 0.745 (0.743 to 0.751) | 0.228 (0.220 to 0.228) | 76.0 (74.9 to 76.5) | 1,150 (1,139 to 1,153) | 34.6 (34.1 to 35.5) | 0.436 (0.433 to 0.436) |
| 95/5, PanchDB | 1.36 (1.36 to 1.37) | 0.509 (0.503 to 0.509) | 36.2 (35.9 to 37.1) | 727 (727 to 750) | 18.0 (17.1 to 18.2) | 2.12 (2.08 to 2.13) |
| 95/5, etcd 3.6.5 | 1.44 (1.06 to 1.55) | 0.594 (0.442 to 0.641) | 75.8 (69.9 to 77.0) | 1,069 (808 to 1,157) | 11.6 (9.53 to 12.8) | 2.69 (2.67 to 2.70) |
| 50/50, PanchDB | 0.767 (0.762 to 0.768) | 0.207 (0.206 to 0.208) | 57.6 (57.5 to 60.1) | 855 (854 to 856) | 28.7 (28.6 to 29.0) | 0.697 (0.692 to 0.704) |
| 50/50, etcd 3.6.5 | 0.756 (0.705 to 0.757) | 0.228 (0.213 to 0.232) | 89.1 (88.6 to 89.4) | 1,187 (1,118 to 1,188) | 23.0 (21.7 to 23.2) | 0.945 (0.942 to 0.945) |
<!-- end -->

### Differences in design

| | PanchDB | etcd |
|---|---|---|
| Leader's own disk write | before it sends the entry | [in parallel](https://github.com/etcd-io/raft) with the followers |
| Requests with entries in flight | one for each follower | [several](https://pkg.go.dev/go.etcd.io/raft/v3) (pipelining, with flow control) |
| State | in memory, rebuilt from snapshot and log | [a B+ tree on disk](https://etcd.io/docs/v3.6/learning/persistent-storage-files/) next to its log |
| History | newest value only | all revisions until compaction, here 10,000 |
| Repeated writes | a session and a sequence number in each write | none in the plain `Put` that was used |
| Heartbeat, election timeout | 50 ms, 500 to 1000 ms | [100 ms, 1000 ms](https://etcd.io/docs/v3.6/tuning/) by default |

These differences pull in both directions. etcd overlaps its disk writes and network round trips, and PanchDB does less work for each write: 0.340 disk flushes per write against 0.436. On one shared SSD the first advantage is probably smaller than on separate machines, since all nodes wait for the same disk. With real network delay, etcd should gain from having several requests in flight. Neither was measured here. We did not profile either database, so the reason for the faster reads of etcd is open.

### Differences in maturity

etcd has been used in production for years, by Kubernetes among others. It has transactions, watches, leases, authentication, TLS, membership changes and tools for operation. PanchDB is an educational project with a fixed membership. It has atomic batches and compare-and-set, and none of the others. Similar throughput at one point of one workload does not make them comparable as products.

### Where the comparison is still imperfect

- It covers one point: 3 nodes, 16 clients, 1 KiB, 256 keys, runs of 10 seconds. It says nothing about large data, long runs, or the cost of compaction and defragmentation in etcd.
- All nodes share one SSD and have no network, which hides the main advantage in the design of etcd.
- Both ran with their defaults. Neither was tuned.
- The clients differ. etcd uses its official client, and PanchDB a thin adapter around its gRPC interface.
- The official etcd binary was built with Go 1.24.7, PanchDB with Go 1.27.5.
- The trials of etcd vary more than those of PanchDB, and three trials are few.
- The failover of etcd was not measured.

## Repeated runs

No run was discarded. 31 points were measured again, and both passes are in the raw files.

<!-- table repeats -->
| experiment | point | reason | calls/s, first | calls/s, repeat | the same in the repeat | shown |
|---|---|---|---|---|---|---|
| matrix | n1-95_5-1-1024 | low clock without heat, 1 of 3 trials | 6,378 (6,334 to 6,391) | 6,363 (6,301 to 6,379) | none | repeat |
| matrix | n1-read-only-1-1024 | low clock without heat, 1 of 3 trials | 10,508 (10,341 to 10,540) | 10,535 (10,417 to 10,637) | none | repeat |
| matrix | n1-read-only-16-1024 | heat, 3 of 3 trials | 55,473 (55,151 to 57,846) | 56,683 (56,271 to 56,887) | heat, 3 of 3 trials | all six |
| matrix | n1-write-only-1-1024 | low clock without heat, 1 of 3 trials | 747 (742 to 756) | 736 (735 to 737) | none | repeat |
| matrix | n3-50_50-16-100 | low clock without heat, 1 of 3 trials | 2,424 (2,419 to 2,442) | 2,422 (2,406 to 2,433) | none | repeat |
| matrix | n3-50_50-16-1024 | low clock without heat, 1 of 3 trials | 2,465 (2,423 to 2,468) | 1,412 (1,383 to 1,706) | spread 23% | repeat |
| matrix | n3-95_5-16-1024 | low clock without heat, 1 of 3 trials | 7,560 (7,514 to 7,612) | 7,551 (7,374 to 7,784) | none | repeat |
| matrix | n3-95_5-4-100 | low clock without heat, 1 of 3 trials; spread 27% | 4,497 (4,059 to 5,262) | 5,197 (5,147 to 5,208) | heat, 2 of 3 trials | all six |
| matrix | n3-95_5-64-1024 | low clock without heat, 1 of 3 trials | 13,555 (13,553 to 13,569) | 13,740 (13,558 to 13,907) | none | repeat |
| matrix | n3-read-only-16-100 | heat, 3 of 3 trials | 34,294 (34,045 to 34,488) | 33,867 (33,795 to 33,943) | heat, 3 of 3 trials | all six |
| matrix | n3-read-only-16-1024 | heat, 3 of 3 trials | 33,154 (33,064 to 33,260) | 32,753 (32,705 to 32,904) | heat, 3 of 3 trials | all six |
| matrix | n3-read-only-16-16384 | heat, 3 of 3 trials | 29,075 (28,978 to 29,146) | 28,863 (28,857 to 29,042) | heat, 3 of 3 trials | all six |
| matrix | n3-read-only-4-100 | heat, 3 of 3 trials | 13,137 (13,060 to 13,285) | 11,894 (11,889 to 11,963) | heat, 3 of 3 trials | all six |
| matrix | n3-read-only-4-1024 | heat, 3 of 3 trials | 12,700 (12,574 to 12,718) | 11,932 (11,774 to 11,941) | heat, 3 of 3 trials | all six |
| matrix | n3-read-only-4-16384 | heat, 3 of 3 trials | 10,837 (10,828 to 10,896) | 10,781 (10,760 to 10,796) | heat, 3 of 3 trials | all six |
| matrix | n3-read-only-64-100 | heat, 3 of 3 trials | 83,994 (83,650 to 84,299) | 82,828 (82,416 to 82,900) | heat, 3 of 3 trials | all six |
| matrix | n3-read-only-64-1024 | heat, 3 of 3 trials | 81,171 (80,813 to 81,191) | 80,760 (80,311 to 81,198) | heat, 3 of 3 trials | all six |
| matrix | n3-read-only-64-16384 | heat, 3 of 3 trials | 60,806 (60,400 to 61,524) | 60,941 (60,725 to 61,200) | heat, 3 of 3 trials | all six |
| matrix | n5-50_50-1-1024 | low clock without heat, 1 of 3 trials; spread 35% | 556 (379 to 575) | 588 (576 to 595) | none | repeat |
| matrix | n5-read-only-1-1024 | heat, 3 of 3 trials | 3,794 (3,765 to 3,811) | 3,810 (3,788 to 3,821) | heat, 2 of 3 trials | all six |
| matrix | n5-read-only-16-1024 | heat, 3 of 3 trials | 27,860 (27,707 to 28,123) | 27,432 (27,404 to 28,032) | heat, 3 of 3 trials | all six |
| sync | sync-never | heat, 3 of 3 trials | 26,734 (26,457 to 27,548) | 27,088 (26,938 to 27,654) | heat, 3 of 3 trials | all six |
| reads | reads-linearizable | heat, 3 of 3 trials | 31,516 (31,359 to 32,369) | 31,647 (31,062 to 32,284) | heat, 3 of 3 trials | all six |
| reads | reads-stale | heat, 3 of 3 trials | 59,548 (59,218 to 60,019) | 59,322 (58,540 to 59,767) | heat, 2 of 3 trials | all six |
| delay | delay-0 | low clock without heat, 1 of 3 trials | 2,499 (2,432 to 2,514) | 2,491 (2,466 to 2,503) | none | repeat |
| delay | delay-25 | low clock without heat, 1 of 3 trials | 195 (194 to 197) | 200 (199 to 200) | low clock without heat, 1 of 3 trials | all six |
| group | group-1024 | low clock without heat, 1 of 3 trials; spread 39% | 8,198 (5,087 to 8,308) | 8,401 (8,334 to 8,439) | none | repeat |
| group | group-64 | low clock without heat, 1 of 3 trials; spread 31% | 8,378 (5,794 to 8,395) | 8,382 (8,348 to 8,432) | low clock without heat, 1 of 3 trials | all six |
| etcd | etcd-95_5 | low clock without heat, 1 of 3 trials | 6,192 (5,688 to 6,734) | 8,216 (5,928 to 8,745) | spread 34% | repeat |
| etcd | etcd-read-only | heat, 3 of 3 trials | 38,592 (38,538 to 38,598) | 38,636 (38,126 to 38,871) | heat, 3 of 3 trials | all six |
| etcd | panch-read-only | heat, 3 of 3 trials | 31,726 (30,961 to 31,958) | 31,598 (30,916 to 32,210) | heat, 3 of 3 trials | all six |
<!-- end -->

- **Heat.** Loads that are limited by the CPU bring this laptop to over 100 °C. The repeats were throttled as well, so these numbers are those of a hot laptop. The spread within a pass is small. Read-only with 4 clients was 6% (1 KiB) and 9% (100 B) slower in the repeat. The laptop may have been hotter then, but we did not check that.
- **A low clock without heat.** The processor lowers its clock when it has little to do. In runs that wait for the disk this changed nothing visible: most of these repeats agree with the first pass.
- Two points became **worse or less clear** through the repeat: 50/50 with 16 clients and 1 KiB, and 95/5 for etcd. Both are explained above.

The same point, write-only with 16 clients on three nodes, was measured in several experiments on different clusters. The throughput and the p50 agree well, and the p99 does not always:

<!-- table drift -->
| experiment | calls/s | write p50 ms | write p99 ms |
|---|---|---|---|
| matrix | 2,505 (2,492 to 2,559) | 6.02 (5.93 to 6.13) | 10.1 (10.0 to 10.4) |
| sync | 2,471 (2,424 to 2,483) | 6.09 (6.00 to 6.34) | 15.4 (15.1 to 15.7) |
| delay | 2,499 (2,432 to 2,514) | 6.09 (6.04 to 6.10) | 10.3 (10.0 to 10.3) |
| etcd | 2,530 (2,498 to 2,561) | 6.00 (5.91 to 6.07) | 9.97 (9.91 to 10.4) |
| repeats/sync | 2,539 (2,502 to 2,550) | 5.95 (5.92 to 6.07) | 10.0 (9.96 to 10.4) |
| repeats/delay | 2,491 (2,466 to 2,503) | 6.00 (5.99 to 6.08) | 14.9 (10.1 to 16.2) |
<!-- end -->

<details>
<summary>The machine during the runs</summary>

<!-- table machine -->
| experiment | minutes | CPU °C, median / max | SSD °C, max | P-core clock GHz, median | package throttled, ms | CPU cores used by others in the pause before |
|---|---|---|---|---|---|---|
| sync | 1.8 | 61 / 103 | 55 | 3.05 | 20335 | 0.0200 |
| reads | 2.6 | 79 / 104 | 50 | 3.33 | 28301 | 0.0300 |
| delay | 2.5 | 61 / 87 | 48 | 2.51 | 0 | 0.0200 |
| group | 3.8 | 64 / 72 | 55 | 2.84 | 0 | 0.0250 |
| matrix | 42.5 | 71 / 103 | 58 | 3.10 | 225555 | 0.0200 |
| failover | 3.0 | 61 / 67 | 58 | 2.52 | 0 | 0.0200 |
| recovery | 2.1 | 62 / 69 | 56 | 2.75 | 0 | 0.0200 |
| compaction | 1.3 | 60 / 72 | 56 | 2.71 | 0 | 0.0200 |
| etcd | 6.8 | 67 / 104 | 56 | 2.87 | 39669 | 0.0950 |
| repeats/sync | 1.8 | 61 / 102 | 55 | 2.87 | 20402 | 0.0600 |
| repeats/reads | 2.6 | 81 / 103 | 49 | 3.44 | 32355 | 0.0300 |
| repeats/matrix | 14.6 | 93 / 104 | 59 | 3.19 | 228545 | 0.0200 |
| repeats/etcd | 3.7 | 77 / 103 | 57 | 3.21 | 42512 | 0.0200 |
| repeats/group | 1.8 | 67 / 91 | 57 | 2.94 | 0 | 0.0200 |
| repeats/delay | 2.5 | 61 / 74 | 58 | 2.46 | 0 | 0.0200 |
<!-- end -->

</details>

## Unexplained

### Slow phases of the SSD

In a few trials the SSD needed much longer for a flush, although the load was the same as in other trials. The table lists all trials of PanchDB with values up to 1 KiB in which this is visible.

<!-- table slow-ssd -->
Median of all 189 trials: 0.518 ms per flush. Above 0.6 ms:

| experiment | trial | start, UTC | ms per flush | flushes/s | calls/s |
|---|---|---|---|---|---|
| group | group-64-3 | 04:13:41 | 0.739 | 615 | 5,794 |
| group | group-1024-1 | 04:13:54 | 0.707 | 542 | 5,087 |
| matrix | n5-95_5-1-1024-2 | 04:59:59 | 0.640 | 374 | 2,490 |
| matrix | n5-50_50-1-1024-3 | 05:01:32 | 0.762 | 548 | 379 |
| repeats/matrix | n3-50_50-16-1024-1 | 05:34:55 | 0.841 | 493 | 1,383 |
| repeats/matrix | n3-50_50-16-1024-2 | 05:35:09 | 0.722 | 593 | 1,706 |
| repeats/matrix | n3-50_50-16-1024-3 | 05:35:23 | 0.895 | 500 | 1,412 |
<!-- end -->

The database only waited longer here. Why the SSD slowed down is unexplained. It was not hot, with at most 59 °C, and we cannot see its internal work.

### Other open points

- **Two levels of write p99.** Identical write-only runs with 16 clients have a p99 of either about 10 or about 15 ms, on different clusters, at the same throughput and flush time. The 95/5 runs of PanchDB next to etcd show something similar.
- **95/5 with 4 clients and 100 B.** Two trials of the first pass reached 4,059 and 4,497 calls/s, and the others about 5,200. The flush time was normal.
- **etcd in 95/5** varies from 5,688 to 8,745 calls/s. Its flushes also take longer, 0.80 ms against 0.52 ms for PanchDB.
- **Delay of 25 ms.** The p50 of the trials lies between 66.5 and 89.1 ms at nearly the same throughput. The way in which the clients fall into groups may be the cause, but we did not check it.
- **Fixed cost of recovery.** About 20 ms remain even for a small log. We did not split them up.

## Limitations

- One laptop, one SSD, no real network, a closed loop, and a warm page cache, as described at the top. The nodes also compete with the load generator for the CPU.
- Results limited by the CPU were measured on a throttled processor.
- The trials of a matrix point ran one after the other on the same cluster. Their spread is smaller than that between separate days or clusters.
- The windows are 10 seconds long and the data has 256 keys. Long runs and large data were not measured.
- Partitions were not measured. SPEC section 15 does not ask for them, and the tests cover their correctness.
- fsync is trusted: whether the SSD keeps its promise in a power failure was not tested.

## Reproduce

Use a clean checkout of commit `1319b05`, with etcd 3.6.5 on `PATH`, and stop other programs. That commit has the same database code and the same suites as the measured one. It adds `final.py` and `report.py`, and does not contain the results yet. `final.py` reads the sensors and core numbers of this laptop, so another machine needs changes at the top of that file. It refuses to overwrite results or to run with changed files, so it cannot start in a later commit, where the results are part of the repository.

```sh
make build bench-etcd
python3 benchmarks/final.py environment
python3 benchmarks/final.py fsync before
systemd-inhibit --what=idle:sleep python3 benchmarks/final.py run sync reads delay group matrix failover recovery compaction etcd
python3 benchmarks/final.py fsync after
python3 benchmarks/report.py --check
```

The last command lists the points that meet a rule for repeats. Repeat them by experiment, for example:

```sh
python3 benchmarks/final.py repeat sync sync-never
python3 benchmarks/final.py repeat matrix n3-50_50-16-1024 n3-read-only-64-1024
python3 benchmarks/final.py verify
```

The first pass took about 75 minutes and the repeats 27. To make the tables and plots again from the raw files alone:

```sh
python3 benchmarks/report.py
```
