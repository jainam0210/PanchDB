from common import (compare, crash, crash_command, demo, fill, names, peers, restarting, start_command)

with demo(3, "A follower crashes and catches up",
          "The cluster keeps working while one node that is not the leader is down. When that node "
          "returns, it gets everything that it missed.",
          "The cluster worked on without the node, which caught up after its return.") as d:
    c = d.c
    leader = c.leader()
    follower = peers(c, leader)[0]
    with restarting(c, follower) as majority:
        with d.step(f"Crash node {follower}, which is not the leader", fault=crash_command(c, follower),
                    expected=f"node {follower} stops answering, and {names(majority)} go on") as s:
            crash(c, follower)
            s.observed(f"node {follower} no longer answers, and node {c.leader(majority)} leads")
        records = fill(d, 12, ids=majority)
        compare(d, records, f"Start node {follower} again and compare all copies",
                start_command(c, follower), lambda: c.start(follower))
