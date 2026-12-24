from common import converge, populate, probe, start

c = start()
records = populate(c, 1)
key, value = next(iter(records.items()))
c.ctl("get", key)
probe(c.leader(), "get", key, value)
converge(c, records)
c.ctl("delete", key)
c.ctl("get", key, codes=(3,))
converge(c, {key: None})
