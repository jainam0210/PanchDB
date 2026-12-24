# Demonstrations

Use the [local prerequisites and reset procedure](../../deployments/README.md). Run `make demo-1` through `make demo-8` from the checkout. Append `MODE=compose` for Docker. Each demo starts or reuses the three-node disposable cluster, reserves a fresh key prefix and leaves the cluster available for inspection. Run one demo at a time. Each needs Lane A’s server and CLI. A failed condition, timeout or inconclusive checker exits nonzero. If interrupted during a partition, clear the faults with `bin/panchctl fault clear` before continuing.

| Demo | Assertions |
|---|---|
| 1 | Elect one leader, put, get and delete, then check the replicated value and absence on every replica. |
| 2 | Kill the leader, elect a different leader in a higher term, check earlier acknowledgements, resume writes and restore the original process. |
| 3 | Stop a follower, write through the majority and verify the restarted follower catches up. |
| 4 | Reserve a session, isolate the leader, confirm a replacement, check that a direct minority write and strong read fail while local reads work, heal and check all copies. |
| 5 | Stop every process, reuse existing storage and verify every earlier acknowledgement. |
| 6 | Run mixed load, then record a separate bounded concurrent history and check it with Porcupine. The history uses synthetic data only. |
| 7 | Stop a follower, exceed a WAL segment and the retained tail, force a snapshot, observe compaction and check the receiver’s installation counter and state after restart. |
| 8 | Open the printed dashboard URL. Check Grafana provisioning, Prometheus scrapes, traffic under increasing concurrency, leader failure, replacement and follower return. Native mode also needs local monitoring binaries. |

Demo load files and the synthetic history go under benchmarks/results/demo-*. All nodes share one laptop, one SSD and no real network.
