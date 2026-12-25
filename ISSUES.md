1. [ux] make reset prints a Python traceback when I answer anything except RESET
   Expected: a short "cancelled" message
   Status: FIXED. `make reset` prints "cancelled, nothing was deleted" and ends with exit code 0. Test: `test_cancelled_reset_prints_one_line`.

2. [ux] HIGH: the demos pass but do not explain themselves
   Got: demo 4 prints only "Leader changed from 3 to 2". Demo 7 never mentions the snapshot.
   Expected: each demo states what it will show, prints each step with the command or
   fault, the observed result and the expected result, then ends with a one-line
   conclusion and a clear PASS. Build commands should be hidden.
   Status: FIXED. All 8 demos are narrated. Tests: `scripts/test_demo.py`, `TestProbes`. Demos 2, 4 and 5 were seen to fail on five broken builds.

3. [ux] status and errors show raw gRPC text
   Got: "no answer: connection error: desc = transport: Error while dialing..."
   Expected: "no answer: connection refused"
   Status: FIXED. "no answer: connection refused"; `--verbose` shows the full text. Test: `TestErrorsAreShort`.

4. [ux] a get on an isolated node prints "rpc error: code = FailedPrecondition..."
   Expected: "node 1 is not the leader and knows of no leader"
   Status: FIXED. "node 1 is not the leader and knows of no leader". Test: `TestErrorsAreShort`.

5. [slow] every demo rebuilds the Docker image and prints about 60 lines of build output
   Expected: build once, quietly, and show output only if it fails
   Status: FIXED. The image is built only when its sources changed, without output unless it fails. Tests: `scripts/test_build.py`.

6. [ux] the image is called panchdb:step-3, which is an internal name
   Expected: panchdb:dev or a version number
   Status: FIXED. `panchdb:dev`. Test: `TestImageName`.

7. [ui] HIGH: "Raft roles" and "Leader and availability" cannot be read
   Got: up to 12 overlapping lines at 0 or 1, and you cannot tell who leads
   Expected: one coloured row per node over time (state timeline), plus a large
   "Current leader: node N" and "Nodes up: 3/3" at the top
   Status: FIXED. Large values at the top, and one row for each node. Test: `TestDashboardShowsTheStateFirst`.

8. [bug] throughput shows "RegisterSession failed" when nothing failed
   Got: about 25 failures/s while node 2 led, and none once node 1 led
   Likely cause: the CLI asks node 1 first, and "not the leader" counts as a failure
   Expected: redirects are counted separately from failures
   Status: FIXED. The likely cause was right. Result `redirected` in metrics, dashboard and status. Test: `TestNoRealOutcomeIsCountedAsOther`.

9. [bug] lag for a node that is down is far too high
   Got: 17K to 22K entries, the whole log, though node 2 missed only the last few thousand
   Likely cause: a new leader does not know a follower's position until it replies
   Expected: "unknown" until the first reply, then the real lag
   Status: FIXED. The likely cause was right. No sample until the node has confirmed a position to the new leader. Test: `TestLagIsUnknownUntilThePeerConfirmsAPosition`.

10. [ui] the failover dip is not visible in throughput, and overlapping lines hide
    Put behind RegisterSession
    Expected: a shorter averaging window, client operations separated from
    RegisterSession, "node 1" instead of "1" in legends, and the time of a leader
    change marked on the graphs
   Status: FIXED. Averages over 3 s, a graph of its own for RegisterSession, node names, and marks for leader changes. Tests: `TestDashboardSeparatesClientOperations`, `TestDashboardMarksLeadersAndNamesNodes`, `TestRequestCountersStartAtZero`.
