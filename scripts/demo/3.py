from common import converge, peers, populate, start, stopped

c = start()
follower = peers(c, c.leader())[0]
with stopped(c, follower) as majority:
    records = populate(c, 12, ids=majority)
converge(c, records)
