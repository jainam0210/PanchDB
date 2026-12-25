from common import (compare, crash, crash_command, demo, fetch, load, names, panchctl, peers,
                    populate, require, restarting, start_command, wait_for)


def number(status, name):
    return int(status.get(name, 0))


def received(node):
    """How many snapshots a node got from a leader since it started."""
    for line in fetch(f"http://127.0.0.1:900{node}/metrics").decode().splitlines():
        if line.startswith("panchdb_snapshots_installed_total "):
            return int(float(line.split()[1]))
    raise RuntimeError(f"node {node} has no counter of received snapshots")


with demo(7, "A node returns after the log was shortened",
          "Nodes replace old log entries by a snapshot, one file with the whole current data, so that "
          "the log does not grow forever. A node that was away for too long gets the snapshot.",
          "The node had missed too much of the log and caught up with the leader's snapshot.") as d:
    c = d.c
    leader = c.leader()
    follower = peers(c, leader)[0]
    with restarting(c, follower) as majority:
        behind = number(c.status([follower])[follower], "lastLogIndex")
        with d.step(f"Crash node {follower}, which is not the leader", fault=crash_command(c, follower),
                    expected=f"node {follower} stops answering, and {names(majority)} go on") as s:
            crash(c, follower)
            s.observed(f"node {follower} no longer answers. Its log ends at about position {behind}")
        with d.step("Write a lot while it is down",
                    command=f'{panchctl("put", c.prefix+"0", "sample-0", ids=majority)}   (4 of these, then 4096 '
                            "writes of 8 KiB with bin/panchbench)",
                    expected="the cluster confirms every write") as s:
            records = populate(c, 4, ids=majority)
            load(c, 8, ids=majority, count=4096)
            before = c.status([leader])[leader]
            index = number(before, "commitIndex")
            s.observed(f"4100 of 4100 writes confirmed. The log of the leader, node {leader}, ends at position {index}")
        with d.step("Take a snapshot on the leader", command=panchctl("snapshot", ids=[leader]),
                    expected=f"a snapshot at position {index} or later, and a smaller log") as s:
            c.ctl("snapshot", ids=[leader], timeout=60)

            def compacted():
                now = c.status([leader])[leader]
                return number(now, "snapshotIndex") >= index and number(now, "logBytes") < number(before, "logBytes") and now
            now = wait_for("a verified snapshot and a smaller log", compacted, 60)
            snapshot = number(now, "snapshotIndex")
            s.observed(f"snapshot index {snapshot}. The log shrank from {number(before, 'logBytes')/1e6:.1f} MB "
                       f"to {number(now, 'logBytes')/1e6:.1f} MB")
        with d.step(f"Start node {follower} again", command=start_command(c, follower),
                    expected=f"the leader sends it the snapshot, because the log no longer starts early enough for position {behind+1}") as s:
            c.start(follower)
            count = wait_for("a received snapshot", lambda: received(follower), 60)
            has = number(c.status([follower])[follower], "snapshotIndex")
            require(has >= index, f"the snapshot of node {follower} is at {has}, but the leader sent one at {snapshot}")
            s.observed(f"node {follower} received {count} snapshot{'s' if count > 1 else ''} from the leader since its start "
                       f"(panchdb_snapshots_installed_total is {count}), and its snapshot index is now {has}")
        compare(d, records)
