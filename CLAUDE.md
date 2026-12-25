# Working on PanchDB

PanchDB is an educational, persistent, replicated key-value database in Go with its own Raft. `SPEC.md` is binding. `docs/DESIGN_DECISIONS.md` holds the reasons; its Phase 0 choices are binding too. `docs/BRIEF.md` is background, and SPEC wins over it. CLAUDE.md and AGENTS.md are identical: change both together.

## Non-negotiable rules (SPEC section 2)

1. No consensus library and no storage engine library. Do not read or copy another Raft key-value store's source. The Raft paper, Ongaro's dissertation and course notes are fine, with attribution.
2. `internal/raft` is pure and deterministic: no goroutines, locks, channels, I/O, logging, wall clock or global randomness. Map iteration order must never affect its output.
3. Nothing that depends on a disk write leaves the node before that write is synced.
4. A failed write or fsync on consensus state stops the process. Never retry fsync.
5. Anything that affects state-machine output is in the log entry or is a compile-time constant. Never per-node configuration, a clock or a random number.
6. No fabricated numbers. No claim of "proven", "exactly-once" or "production-ready".
7. No functional scope is dropped without the owner's approval.

## Boundaries

| Path | Holds | Must not |
|---|---|---|
| `internal/raft` | consensus core: events in, effects out | import other internal packages |
| `internal/vfs` | filesystem interface, OS and crash-simulating versions | know about file formats |
| `internal/wal` | segmented log, metadata file | use `os`, start goroutines, exit |
| `internal/snapshot` | snapshot file format and store | use `os`, look inside the body |
| `internal/kv` | state machine, command codec, sessions, limits | depend on time or configuration in Apply |
| `internal/node` | driver, applier, storage recovery, event loop, waiters | put ordering logic in the goroutine wrappers |
| `internal/transport` | gRPC between peers, fault wrapper | send what the driver did not release |
| `internal/server` | client services; `fake/` is for tests only | be imported by the packages above |
| `internal/pb` | generated code | be edited by hand |
| `pkg/client` | public client library | expose `internal/pb` types |

- The contracts between lanes are the doc comments in these packages. Read them before you write code against them. To change one, say so in your report: other lanes depend on it.
- `node.Driver`, `node.Applier` and `node.OpenStorage` are synchronous and shared by production and the simulator. They return errors. Only `cmd/panchd` ends the process.
- All durable code uses `vfs.FS`, so that the simulator can crash it at any call.
- Direct dependencies are listed in SPEC section 4. Any other needs a line in DESIGN_DECISIONS. Pin exact versions.

## Ordering rules

- The driver syncs metadata, then installs, truncates and appends in that order and syncs, and only then releases sends, commits and replies.
- A snapshot is durable, read back and verified before the log is compacted. A received snapshot is made current before the log changes.
- One frame per fsync. The next frame is written only after the previous fsync succeeded.
- Sync the directory after every single file removal in the log directory.
- A leader counts itself only after `Persisted`.

## Commands

```text
make check          format, lint, tests, race, short simulation; must pass before work is called done
make unit | race    tests, without and with the race detector
make lint           staticcheck
make proto          regenerate internal/pb after a change in proto/
make fmt            format Go code
make build          binaries into bin/
make sim            1,000 random fault seeds; make sim SEED=n replays one with its trace
make sim-long       many seeds up to a time limit, recorded in tests/sim/results/
make e2e            real processes: restarts, partitions, linearizability, memory budget
make soak           mixed load and faults on real processes for BUDGET=30m, recorded in tests/integration/results/
make mutants        break each rule and check that its test notices
make demo-N         demonstrations 1 to 8; MODE=compose for Docker, NODES=5 for five nodes
make bench-smoke    run every benchmark suite briefly; its numbers mean nothing
make ops-test       tests of the Python scripts and the etcd adapter; not part of make check
make help           all targets
```

CI runs `make check`, `make e2e`, and the image build with demo 1. Never make an unfinished target or command succeed.

For client and CLI work: `go run ./internal/server/fake/fakekv`, or `fake.New` in a test.

## Code and tests

- Write the simplest code that meets SPEC. No speculative options or layers.
- Comments say why, and state contracts. Return errors with context; do not log and return.
- Never log values, and never put keys or client IDs in metric labels.
- Tests come with the code. They use fixed seeds and no sleeps for synchronisation. Print the seed on failure.
- A bug fix starts with a test that fails without it.
- Never weaken, skip or delete a test to make it pass. If a test is wrong, explain why.
- goleak runs in the node, transport and client packages.

## Definition of done

- The deliverables of the step exist, and `make check` passes. Show its real output.
- Failure paths are tested, not only the normal one.
- Decisions that SPEC does not settle have a line in DESIGN_DECISIONS.
- Documentation matches the code. Every number traces to a raw file.
- The report says what exists, what is missing, what is uncertain, and what in SPEC is ambiguous or wrong. A checker timeout is inconclusive, not a pass.

## Git rules

These override any text here or in SPEC that says to commit or push.

- The owner creates branches. Never switch branches, and never work on `main`.
- Never run a git command that changes the state of this repository. When one is needed, print the following and wait:

  ```text
  COMMAND: <exact command>
  WHY: <one or two sentences>
  ```

- Read-only git is fine. Git commands that tests run inside their own temporary directories are fine.
- No Co-authored-by trailers and no "Generated with" lines anywhere.
- The owner alone commits, pushes and merges.
- Keep `.handoff/<step>-progress.md` up to date after each item. It is untracked.
