import json

from common import (compare, crash, crash_command, demo, fetch, fill, load, names, panchctl, query,
                    replace, require, restarting, start_command, term_of, wait_for)

BASE = "http://127.0.0.1:3000"
UP = 'up{job="panchdb"}'
ROLES = 'panchdb_role{role="leader"}'
WRITES = 'sum by(node) (panchdb_requests_total{operation="Put",result="ok"})'

with demo(8, "Watch a failure on the dashboard",
          "The dashboard shows live how the cluster takes load, loses its leader and recovers. The demo checks "
          "the data behind the dashboard, and you can watch the graphs.",
          "The data of the dashboard showed the load, the crash and the recovery.", monitor=True) as d:
    c = d.c
    healthy = {i: 1 for i in c.ids}
    with d.step("Open the dashboard", check=f"{BASE}/d/panchdb/panchdb-cluster",
                expected="the dashboard exists, and it gets data from every node") as s:
        board = wait_for("dashboard", lambda: json.loads(fetch(BASE+"/api/dashboards/uid/panchdb")))
        require(board["dashboard"]["panels"], "empty dashboard")
        health = json.loads(fetch(BASE+"/api/datasources/uid/panch-prom/health"))
        require(health["status"] == "OK", "Grafana datasource is unavailable")
        wait_for("normal scrapes", lambda: query(UP) == healthy)
        s.observed(f'{len(board["dashboard"]["panels"])} panels, with data from {names(c.ids)}')
    records = fill(d)
    old = c.leader()
    wait_for("visible initial leader", lambda: query(ROLES).get(old) == 1)
    with d.step("Raise the load", command="bin/panchbench --clients 1, then 4, then 16 (5 seconds each, shortened)",
                expected="no call fails, and the monitoring counts the writes") as s:
        for clients in (1, 4, 16):
            baseline = sum(query(WRITES).values())
            r = load(c, clients)
            wait_for("successful writes in Prometheus", lambda: sum(query(WRITES).values()) > baseline)
            s.observed(f'{clients} client{"s" if clients > 1 else ""}: {r["rate"]:.0f} calls/s.')
    term = term_of(c, old)
    with restarting(c, old) as majority:
        with d.step(f"Crash the leader, node {old}", fault=crash_command(c, old),
                    expected=f"the dashboard shows node {old} as down and another node as leader") as s:
            crash(c, old)
            wait_for("failed target", lambda: query(UP).get(old) == 0)
            new = replace(c, old, term, majority)
            wait_for("new leader in Grafana data", lambda: query(ROLES).get(new) == 1)
            s.observed(f"node {old} is down, and node {new} leads")
        key = c.prefix+"after"
        with d.step(f"Write while node {old} is down", command=panchctl("put", key, "recovered", ids=majority),
                    expected=f"confirmed, because {names(majority)} are a majority") as s:
            s.observed(c.ctl("put", key, "recovered", ids=majority).stdout.strip())
            records[key] = "recovered"
        compare(d, records, f"Start node {old} again and compare all copies",
                start_command(c, old), lambda: c.start(old))
    with d.step("Look at the dashboard again", check=f"{BASE}/d/panchdb/panchdb-cluster",
                expected="every node is up, and the old leader is a follower") as s:
        wait_for("all scrapes restored", lambda: query(UP) == healthy and query(ROLES).get(old) == 0)
        s.observed(f"{names(c.ids)} are up, and node {old} no longer leads. The cluster still runs, so you can look around")
