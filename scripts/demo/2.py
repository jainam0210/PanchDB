from common import converge, populate, probe, replace, start, stopped

c = start()
records = populate(c)
old = c.leader()
term = int(c.status()[old]["header"]["term"])
with stopped(c, old) as majority:
    new = replace(c, old, term, majority)
    for key, value in records.items():
        probe(new, "get", key, value)
    records[c.prefix+"resumed"] = "ok"
    c.ctl("put", c.prefix+"resumed", "ok", ids=majority)
converge(c, records)
