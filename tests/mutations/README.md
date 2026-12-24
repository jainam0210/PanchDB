# Mutation catalogue

`make mutants` breaks one rule at a time and checks that a test notices. It needs
GNU patch. The last recorded run is in `tests/sim/results/mutants.txt`.

[manifest.tsv](manifest.tsv) names the rule and the detector of each patch.
Patches 01 to 16 are the list of SPEC section 14. 14a and 14b omit the directory
sync at two other places, and 17 ignores the echoed request term. 16a, 18 and 19
break the code around the core. Their detectors are in the package of that code.

The runner first requires the whole suite to pass on an unmodified copy. Each
mutation then gets a fresh copy of the module in the temporary directory, without
Git metadata, and two separate runs:

1. The named detector alone. It must run and fail itself. A survivor, a build
   failure, a skip or a timeout fails the run.
2. TestFaults alone on seeds 1 to `MUTANT_SEEDS` (default 1000). The first seed
   that fails is reported. A miss is reported too and does not fail the run.
   This run is left out if the detector is outside the simulator, because the
   simulator does not run the code that the patch changes.

Notes on some patches:

- **02** removes the check from PreVote and from RequestVote, because either one
  alone still stops most stale candidates.
- **11** removes three guards. A stale failure is ignored, a failure at or below
  `matchIndex` is ignored, and `nextIndex` has a floor above `matchIndex`. Each
  alone is enough to hold the rule, so removing one changes nothing visible. A
  low `nextIndex` only resends entries, which is safe. So random seeds find it
  only through the check that `nextIndex` stays above `matchIndex`.
- **15** marks a proposal as persisted when it is appended. Counting the end of
  the log only in `advanceCommit` changes nothing visible, because peers receive
  synced entries only. Random seeds cannot catch 15. The core counts too early
  between two calls of Step, but the driver returns the commit, the replies and
  the requests of a batch only after the last sync, and nothing if a sync fails.
  A peer can confirm the entry only after it was sent, which is after the sync.
  Only the order and size of requests within one batch change. The directed test
  looks at the core between two steps.
- **16** compares a CAS with the state before its batch, in the applier. **16a**
  does it where it is most tempting, in the request handler: it compares with the
  current state and proposes a plain put.
- **17** also removes the assertion on read rounds, so that the detector sees the
  wrong read and not only a panic. With the assertion in place, the storm profile
  runs into it within a few seeds.

A patch must apply without fuzz. After a change near one, regenerate it from an
edited copy with `diff -u`, with `a/` and `b/` before the paths.
