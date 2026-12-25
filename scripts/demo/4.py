from common import compare, converge, demo, names, panchctl, peers, probe, replace, require, term_of

with demo(4, "The leader is cut off from the others",
          "A leader that cannot reach the other nodes refuses reads and writes, because the others "
          "may have moved on without it. Meanwhile the majority chooses a new leader and works on.",
          "The isolated node refused reads and writes, and the majority worked on.") as d:
    c = d.c
    key = c.prefix+"0"
    records = {key: "before"}
    with d.step("Store a value", command=panchctl("put", key, "before"),
                expected="confirmed, and copied to all nodes") as s:
        answer = c.ctl("put", key, "before").stdout.strip()
        index = converge(c, records)
        s.observed(f"{answer}, and all nodes have it at log position {index}")
    old = c.leader()
    term = term_of(c, old)
    session = int(probe(old, "reserve"))  # so that the write below needs nothing else from the others
    majority = peers(c, old)
    try:
        with d.step(f"Cut the leader, node {old}, off from the other nodes", fault=panchctl("fault", "isolate", old),
                    expected=f"node {old} still runs and answers us, but nothing passes between it and {names(majority)}") as s:
            c.ctl("fault", "isolate", old)
            require(old in c.status([old]), f"node {old} does not answer")
            s.observed(f"node {old} is isolated and still answers us")
        with d.step("Read from the isolated node", check=f"ask node {old} directly for the current value",
                    expected="refused. It cannot know whether the others have changed the value") as s:
            s.observed(f'{probe(old, "refuse-read", key)}')
        with d.step("Write to the isolated node", check=f'ask node {old} directly to store "forbidden"',
                    expected="not confirmed, because one node is not a majority") as s:
            s.observed(probe(old, "refuse-write", key, "forbidden", session))
        with d.step("Look at the other nodes", command=panchctl("status", ids=majority),
                    expected=f"{names(majority)} have elected a new leader, in a higher term than {term}") as s:
            new = replace(c, old, term, majority)
            s.observed(f"node {new} leads in term {term_of(c, new)}")
        with d.step("Write to the majority", command=panchctl("put", key, "after", ids=majority),
                    expected=f"confirmed, because {names(majority)} are a majority") as s:
            answer = c.ctl("put", key, "after", ids=majority).stdout.strip()
            records[key] = "after"
            s.observed(f'{answer}, and node {new} now returns "{probe(new, "get", key, "after")}"')
        with d.step("Ask the isolated node again",
                    check=f"ask node {old} for the current value, and then for its own copy, which may be outdated",
                    expected='the first read is refused, and the second gives the outdated "before". '
                             "That is why the first one has to be refused") as s:
            refused = probe(old, "refuse-read", key)
            s.observed(f'current value: {refused}. Own copy: "{probe(old, "stale", key, "before")}"')
        compare(d, records, "Repair the connection and compare all copies",
                panchctl("fault", "clear"), lambda: c.ctl("fault", "clear"))
    finally:
        c.ctl("fault", "clear")  # also when a step failed
