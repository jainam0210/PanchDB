# Design decisions

Phase 0 choices are binding. Agents add later decisions below them, with the same columns. To change a Phase 0 choice, stop and ask the owner.

## Phase 0

| ID | Decision | Alternatives considered | Why |
|---|---|---|---|
| D1 | Go, current stable release | Rust, Java | Built-in race detector, fuzzing and benchmarking; common in this field |
| D2 | Raft, fixed membership | Multi-Paxos, joint consensus | Well specified; membership changes add risk without helping the core goal |
| D3 | Pure event-in, effects-out core, one goroutine owning it | Mutex around shared state with concurrent handlers | No lock ordering, no timer races, and the same code runs in a deterministic simulator |
| D4 | Driver shared by production and the simulator | Separate test driver | Persist-before-send ordering is where many bugs live, so it must be the tested code |
| D5 | The Raft log is the only write-ahead log | Second log for the state machine | Memory state is rebuilt from snapshot plus log, so a second log adds nothing |
| D6 | One checksummed frame per fsync | One record per entry | A bad frame followed by a good one must be corruption, not a torn write |
| D7 | Term and vote in a separate, atomically replaced file | Metadata records inside the log | They change only at elections, and recovery is easier to reason about |
| D8 | Stop the process on any write or fsync error | Retry | After a failed fsync, Linux may drop the dirty pages and report success on the next call |
| D9 | Refuse to start on corruption; quarantine a torn final frame | Truncate at the first bad record | Truncating could discard acknowledged data without notice |
| D10 | ReadIndex for default reads; log barrier kept as a second mode | Leader leases | Neither depends on clocks, and the barrier is a simple baseline to compare against |
| D11 | PreVote and CheckQuorum | Basic Raft only | Prevents disruption by a rejoining node and removes leaders that lost their quorum |
| D12 | One in-flight append per peer, with batching | Pipelining | Much simpler handling of stale replies; batching keeps throughput reasonable |
| D13 | Leader syncs its log before sending | Send and sync in parallel | Simple ordering rule; the parallel version is a known possible improvement |
| D14 | Registered sessions, ID = log index, fixed table size | Client-chosen IDs with no registration | An evicted client-chosen ID could be applied twice; a registered one fails cleanly |
| D15 | In-memory map, shallow copy for snapshots | B-tree, LSM tree | The focus is consensus; the data set must fit in memory |
| D16 | Leader hint is a node ID; the client retries | Server-side forwarding | Works across Docker and host addresses, and keeps servers simple |
| D17 | Fault injection inside our transport | iptables, Toxiproxy | No root, deterministic, and clients can still reach an isolated leader |
| D18 | Mutation catalogue | Coverage targets | Shows that the tests can detect the specific bugs that matter |
| D19 | Prometheus and Grafana | Custom web dashboard | Avoids generic front-end work |
| D20 | MIT licence, Copyright (c) 2026 Jainam Modi | none | Owner's choice |

## Later decisions

| ID | Date | Decision | Alternatives considered | Why |
|---|---|---|---|---|
