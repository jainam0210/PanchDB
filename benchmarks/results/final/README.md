# Raw files of the final measurements

Measured on 2026-12-26 at commit `7df4644f07eae43d68356f779a1956fa207761c8`. The history of the repository was rewritten once to remove a private planning file, so the raw files name the old ID, `afb3402`. The report is [docs/BENCHMARK_RESULTS.md](../../../docs/BENCHMARK_RESULTS.md), with the conditions and limits.

| Path | Content |
|---|---|
| `environment.json` | machine, system, versions, node configuration, hashes of the binaries |
| `fsync/` | raw fsync latency, before the experiments and after the first pass |
| `<experiment>/*.json` | one file per trial, as `benchmarks/run.py` wrote it, with full histograms |
| `<experiment>/manifest.json` | command, commit and system of the experiment |
| `<experiment>/monitor.jsonl` | one sample per second: temperature, clocks, throttling, disk, processes |
| `<experiment>/logs/` | logs of the nodes |
| `failover/*.jsonl`, `failover/*-events.json` | every call of the clients, and the times of the kill |
| `repeats/<experiment>/` | second measurements. `note.txt` names the points for which they were made; the other files there are not used in the main tables |
| `tables.md`, `plots/` | made by `python3 benchmarks/report.py` from the files above |

The only change to the raw files is a replacement of text: the path of the repository and of the home directory were removed, and the name of the computer is `bench-host`. No measured value was touched.
