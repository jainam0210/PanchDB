from common import (compare, crash, crash_command, demo, fill, names, panchctl, probe, replace,
                    restarting, start_command, term_of)

with demo(2, "The leader crashes",
          "When the leader crashes, the other nodes choose a new one by themselves. No confirmed "
          "write is lost, and the cluster accepts writes again.",
          "The cluster replaced its crashed leader and lost no confirmed write.") as d:
    c = d.c
    records = fill(d)
    old = c.leader()
    term = term_of(c, old)
    with restarting(c, old) as majority:
        with d.step(f"Crash the leader, node {old}", fault=crash_command(c, old),
                    expected=f"{names(majority)} elect a new leader. Each election has a number, the "
                             f"term, which was {term} and must now be higher") as s:
            crash(c, old)
            new = replace(c, old, term, majority)
            s.observed(f"node {old} no longer answers, and node {new} leads in term {term_of(c, new)}")
        with d.step("Read the earlier values", check=f"ask the new leader, node {new}, for all {len(records)} values",
                    expected="every write that was confirmed before the crash is still there") as s:
            got = [probe(new, "get", key, value) for key, value in records.items()]
            s.observed(f"node {new} returned {', '.join(got)}")
        key = c.prefix+"resumed"
        with d.step(f"Write while node {old} is down", command=panchctl("put", key, "ok", ids=majority),
                    expected=f"confirmed, because {names(majority)} are a majority") as s:
            s.observed(c.ctl("put", key, "ok", ids=majority).stdout.strip())
            records[key] = "ok"
        compare(d, records, f"Start node {old} again and compare all copies",
                start_command(c, old), lambda: c.start(old))
