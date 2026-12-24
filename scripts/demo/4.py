from common import converge, peers, populate, probe, replace, require, start

c = start()
records = populate(c, 1)
converge(c, records)
old = c.leader()
term = int(c.status()[old]["header"]["term"])
session = int(probe(old, "reserve"))
majority = peers(c, old)
key = next(iter(records))
try:
    c.ctl("fault", "isolate", old)
    new = replace(c, old, term, majority)
    records[key] = "majority"
    c.ctl("put", key, records[key], ids=majority)
    probe(old, "stale", key, "sample-0")
    probe(old, "minority", key, "forbidden", session)
    require(old in c.status([old]), "isolated process unavailable")
    probe(old, "stale", key, "sample-0")
    probe(new, "get", key, records[key])
finally:
    c.ctl("fault", "clear")
converge(c, records)
