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
| D21 | 2026-12-24 | buf, protoc-gen-go, protoc-gen-go-grpc and staticcheck are built from pinned modules under `tools/`, outside the main `go.mod`; buf has its own module | System `protoc`; one tools module | No root and no unpinned downloads; buf needs a pre-release protobuf that must not reach our generator |
| D22 | 2026-12-24 | `go.yaml.in/yaml/v3` for configuration | `gopkg.in/yaml.v3` | The maintained continuation of the same library, with strict field checks |
| D23 | 2026-12-24 | The leader's no-op is a raft entry type, not a kv command | `NOOP` in the command codec | The core creates it and must not know the codec |
| D24 | 2026-12-24 | The core emits `CompactTo`, and `Restored` carries the log's own start as well as the snapshot position | Driver decides what to compact | Core and disk agree on the tail; the log on disk usually starts before the snapshot ends |
| D25 | 2026-12-24 | A received snapshot reaches the core as `Recv` with a `SnapshotRequest` that names a staged, verified file | A separate event | Terms, stale checks and the reply work like for any other message |
| D26 | 2026-12-24 | `Recv` and `Send` carry an opaque `Call` token besides `Seq` | Match replies by peer and `Seq` | `Seq` restarts when a peer restarts, so it is not unique |
| D27 | 2026-12-24 | The driver takes a batch of events | One event per call, with group commit in the event loop | The simulator then tests group commit, which is ordering code |
| D28 | 2026-12-24 | Sync the log directory after every single file removal | One directory sync after several removals | Unsynced removals can survive a crash in any combination and leave a gap |
| D29 | 2026-12-24 | A scan reply holds at most 2 MiB of keys plus values, but at least one matching pair; `more` and the exclusive `start_after` continue it | Item limit only; streaming | 1,000 values of 1 MiB would be about 1 GB, above the 4 MiB that gRPC clients accept by default |
| D30 | 2026-12-24 | A CAS mismatch reports absent, returned or omitted (longer than 4 KiB), decided at apply time and stored in the session | Return the full value; look at the key again on a retry | 10,000 sessions could each hold 1 MiB; a second look would give a retry a different reply |
| D31 | 2026-12-24 | A last segment with an invalid header is quarantined only if it holds no valid frame anywhere; header and directory are synced before the first frame | Refuse always; quarantine always | A crash during creation is normal, but a valid frame proves that the header was synced |
| D32 | 2026-12-24 | Until the simulator exists, `make check` prints that it is not included, and `make sim` fails | A `sim` target that passes with no tests | An empty pass would look like evidence |
| D33 | 2026-12-24 | Little-endian versioned records with CRC32C, fixed-width decimal filenames, 16 MiB frame payload maximum | Native encoding or unbounded frames | Stable byte order, sortable names and bounded decoder allocations. |
| D34 | 2026-12-24 | Truncate at frame boundaries, atomically replace a segment for a cut inside a frame, syncing the retained frames individually | In-place frame edits | Never risk a committed prefix on a torn rewrite. |
| D35 | 2026-12-24 | Sync recovered names and surviving log tail before reuse | Trust the page cache on restart | A process crash may have left visible operations without their final sync. |
| D36 | 2026-12-24 | Versioned header and trailing CRC32C over header plus streamed opaque body, default incoming size cap 1 GiB when MaxBytes is zero | Buffer the file or accept unbounded transfers | Keep stream memory bounded and support zero-value options. |
| D37 | 2026-12-24 | Unique temporary names per run, recheck position under publication lock after encoding | Hold lock through encoding | Installation can overtake a slow worker without regressing Latest. |
| D38 | 2026-12-24 | Versioned binary commands and streamed image records with fixed-width lengths, checked against format capacity | Apply leader request limits on decode | Restore stays independent of per-node limits. Encoded commands fit one WAL entry. |
| D39 | 2026-12-24 | All uses of a live session refresh its last-used index, including stale and duplicate writes | Refresh only on mutations | Matches the Step 1 fake server and gives deterministic eviction. |
| D40 | 2026-12-24 | Track surviving append ranges until feedback and coalesce compactions and pruning at batch end | Remember only the final flush | Early flushes retain feedback, resets suppress obsolete indexes, and pruning uses the newest verified snapshot. |
| D41 | 2026-12-24 | The leader sends entries when they are `Persisted`, never on `Propose` | Send in the Step of the proposal and let the driver hold it | D13 then holds inside the core, and all proposals that share a sync share one request per peer |
| D42 | 2026-12-24 | After a failed request, a peer gets entries again only at the next heartbeat | Retry at once | A peer that refuses connections, or one that lost its disk, would cause a tight loop |
| D43 | 2026-12-24 | The election timer is paused while leading and continues after stepping down | Reset it on stepping down | Keeps the list of reasons to reset the timer to the three in SPEC section 5.3 |
| D44 | 2026-12-24 | A read round starts at once if none is under way; otherwise reads wait for the current round to be confirmed, or for the next heartbeat | One round per read; heartbeats only | Reads under load share rounds, and a single read does not wait for a heartbeat |
| D45 | 2026-12-24 | CheckQuorum counts a reply to an append or snapshot of the current term as contact, and a new leader starts with a full window | Count any message of the peer | Only such a reply shows that the peer still follows this leader |
| D46 | 2026-12-24 | A PreVote grant counts only for the round that asked for it, by sequence number | Accept any grant for the same term | A delayed grant may be older than the peer's contact with the current leader, and would start a disruptive election |
| D47 | 2026-12-24 | A mismatch at or below the commit index is a fatal assertion, like a truncation there | Reject the request as an ordinary mismatch | A leader without a committed entry means that safety is already broken |
| D48 | 2026-12-24 | Append and snapshot replies echo the request's term, and a leader ignores a reply whose echoed term is not its current one, after checking the reply's own term for a higher one | Trust every reply of the current term; tell a refusal from a mismatch by its conflict fields | A delayed request of an earlier term is refused with the current term, which the same node may lead again. The refusal would confirm a read round, count as contact, or free a slot after a restart reused its sequence number. Conflict fields are also empty for a peer with an empty log |
| D49 | 2026-12-24 | IDENTITY is a small binary record with a format version and a CRC32C. It is written last, and a damaged one is reported as corruption, not as a wrong directory | Text file without a checksum | One flipped bit must not send the operator looking for another node's directory |
| D50 | 2026-12-24 | Opening the log takes the current term. An entry or snapshot of a later term than the metadata is corruption, found before anything is repaired | Let the core's assertion find it after the repair | Metadata is always synced first, so such a node has lost a term or vote and could vote twice |
| D51 | 2026-12-24 | The data directory is created one level at a time, and each parent is synced before the next level | `MkdirAll`, then one sync | A process crash in between could leave a parent that no later start would sync |
| D52 | 2026-12-24 | The simulator is one goroutine per cluster with a virtual clock; ties run in insertion order, and every random draw comes from PCG generators seeded by the run's seed | Real goroutines with a fake clock | One seed is one schedule, and a failure replays exactly |
| D53 | 2026-12-24 | Two schedules: a short fixed one (`TestSeeds`), and one that draws settings, clients and faults of every kind at random times for 3 and 5 nodes (`TestFaults`) | Extend the first | The first aims at known situations; the second has to reach those nobody thought of |
| D54 | 2026-12-24 | A simulated node can stall. It then gets everything that arrived as one driver batch, with the missed ticks collapsed into one | Deliver single events only | Group commit and early flushes are ordering code and need batches with mixed events |
| D55 | 2026-12-24 | Simulated clients retry an unanswered write on other nodes with the same session and sequence, while the first attempt may still commit | Retire the session after one attempt | Only this reaches deduplication across leaders, restarts and snapshots |
| D56 | 2026-12-24 | One fault seed in four also uses batches and scans, with fewer operations | Use them in every seed | They make the history indivisible for Porcupine, and an inconclusive check fails the seed |
| D57 | 2026-12-24 | A group of fault seeds fails if some kind of fault or client outcome never happened. Totals count what was observed, not what was scheduled | Trust the schedule | A schedule that silently stops producing faults would still pass |
| D58 | 2026-12-24 | `go test` runs 200 fault seeds, `make sim` 1,000, and `make sim-long` up to a time limit | The same number everywhere | `make check` also runs the suite under the race detector, which is much slower |
| D59 | 2026-12-24 | The mutation runner runs the named detector alone, then the random schedule alone. A miss of the random schedule is reported but does not fail the run | Run the whole suite and look for the detector among the failures | A panic in an earlier test would end the run before the detector; some rules have several guards that random runs do not get past |
| D60 | 2026-12-24 | The catalogue also has two variants of mutation 14, for snapshots and for new segments, and mutation 17: the leader ignores the echoed request term (D48) | Only the 16 of SPEC section 14 | They break different calls, and each needs its own detector |
| D61 | 2026-12-24 | Mutation 16 is modelled in the applier, which compares against the state before the batch | Wait for the code that proposes client requests | That code does not exist before step 3A. The mutation has to be repeated there |
| D62 | 2026-12-24 | The simulator counts an entry of term T as committed once a majority have each held it durably while their own term was T. This is kept as history, so later crashes, terms and truncations do not matter | Count the copies that exist now and compare with a node that leads term T (the first version) | An entry of an old term can be on a majority and still be overwritten, if a later leader spread it (Figure 8 and section 5.4.2 of the paper). The first version called such an entry committed at seed 70017. It also needed the leader of term T to be up, which hid losses after its crash. Given up: a node that stores an entry and changes its term within one driver batch is seen only afterwards, so that copy does not count |
| D63 | 2026-12-24 | A second fault profile, storm, gets half of the seeds: messages that outlive an election, leaders cut off with a slow clock, and one node that often leads again | One profile with more of everything | With frequent crashes and short delays, a reply to an earlier term almost never reached a node that led again, and seeds could not find mutation 17 |
| D64 | 2026-12-24 | The simulator also checks that `nextIndex` stays above `matchIndex` | Safety checks only | A violation only resends entries, so nothing else would notice mutation 11 |
