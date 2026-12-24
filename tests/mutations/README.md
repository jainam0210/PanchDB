# Mutation catalogue

Run `go run ./tests/mutations` from the module root after adding the reviewed
patches `01.patch` through `16.patch` from the merged lanes. Each patch uses
unified diff paths with an `a/` and a `b/` prefix. The runner requires GNU patch.
Missing patches fail the run.

The runner checks an unmodified copy first. Each mutation starts from a fresh
copy of the current module under `/tmp`, with no Git metadata. It runs
`go test -json -count=1 -timeout=5m ./...` with the default short seed set in
`tests/sim/TestSeeds` and the named scenarios. An inherited SEED is cleared.
The exact test or subtest in [manifest.tsv](manifest.tsv) must fail in
`tests/sim`. Other failures alone earn no credit. A surviving mutant,
build failure, skipped simulation or test timeout fails the run.

The manifest records expected coverage. Actual detection requires a run
with the patches. No rule relies solely on the random schedules.

- **01** uses Figure 8(c). The term-2 entry reaches a majority while the
  term-4 no-op remains local. The leader must leave index 2 uncommitted.
- **02** requests both pre-votes and votes with an older last term despite
  a longer log, then a shorter log with the same last term. A fresh
  candidate is the positive control.
- **07** delivers three copies of one peer's grant to a five-member
  candidate. Self plus that peer cannot form a majority in either round.

The vote sweep interrupts file sync and directory sync separately. The
snapshot sweep also checks the reference run for durable readback before
segment removal. The CAS scenario batches two proposals from separate
sessions in the shared driver. A mutation confined to a future client RPC
handler will also need coverage at that handler's boundary.
