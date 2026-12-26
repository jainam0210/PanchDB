# History

These files record how earlier versions were checked. They describe the code of their time. Under each finding, a status line says what was done about it. The current behaviour is in [ARCHITECTURE.md](../ARCHITECTURE.md) and [SPEC.md](../../SPEC.md).

| File | Content |
|---|---|
| [ISSUES.md](ISSUES.md) | 10 problems that the owner found by using the cluster, the demos and the dashboard |
| [REVIEW.md](REVIEW.md) | first independent review: findings X1 to X8, and mutations M1 to M9 |
| [REVIEW-2.md](REVIEW-2.md) | second independent review: findings C1 to C13, and mutations A to X |

Both reviews looked at the same commit. The second was written without reading the first. Paths that start with `.handoff/` or `x/` name working copies that are not in the repository. The same is true of the tests that the reviewers wrote only to show a finding, such as `TestProbeStop`. The tests that stayed are named in the status lines.

## Commit IDs in raw files

The history of the repository was rewritten once to remove a private planning file. This changed every commit ID. Documents use the new IDs. Raw result files were not touched, so they name the old ones:

| ID in raw files | ID now | Raw files |
|---|---|---|
| `0ec4c27` | `9d6ae4e` | [tests/sim/results](../../tests/sim/results), [tests/integration/results](../../tests/integration/results) |
| `afb3402` | `7df4644` | [benchmarks/results/final](../../benchmarks/results/final/README.md) |

`-dirty` after an ID means that the run used changes that were committed afterwards.
