from common import converge, fetch, load, peers, populate, start, stopped, wait_for

c = start()
leader = c.leader()
follower = peers(c, leader)[0]
with stopped(c, follower) as majority:
    records = populate(c, 4, ids=majority)
    load(c, 8, ids=majority, count=4096)
    before = c.status([leader])[leader]
    index = int(before["commitIndex"])
    c.ctl("snapshot", ids=[leader], timeout=60)

    def compacted():
        s = c.status([leader])[leader]
        return (int(s.get("snapshotIndex", 0)) >= index and
                int(s.get("logBytes", 0)) < int(before["logBytes"]))
    wait_for("verified snapshot and WAL reduction", compacted, 60)


def installed():
    lines = fetch(f"http://127.0.0.1:900{follower}/metrics").decode().splitlines()
    return any(line.startswith("panchdb_snapshots_installed_total ") and
               float(line.split()[1]) >= 1 for line in lines)


wait_for("received snapshot installation", installed, 60)
converge(c, records)
