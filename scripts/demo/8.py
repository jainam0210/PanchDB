import json

from common import (converge, fetch, load, populate, query, replace, require,
                    start, stopped, wait_for)

c = start(monitor=True)
base = "http://127.0.0.1:3000"
print("Open", base+"/d/panchdb/panchdb-cluster", flush=True)
board = wait_for("dashboard", lambda: json.loads(fetch(base+"/api/dashboards/uid/panchdb")))
require(board["dashboard"]["panels"], "empty dashboard")
health = json.loads(fetch(base+"/api/datasources/uid/panch-prom/health"))
require(health["status"] == "OK", "Grafana datasource is unavailable")
up = 'up{job="panchdb"}'
roles = 'panchdb_role{role="leader"}'
healthy = {i: 1 for i in c.ids}
wait_for("normal scrapes", lambda: query(up) == healthy)
records = populate(c)
old = c.leader()
wait_for("visible initial leader", lambda: query(roles).get(old) == 1)
writes = 'sum by(node) (panchdb_requests_total{operation="Put",result="ok"})'
for clients in (1, 4, 16):
    baseline = sum(query(writes).values())
    load(c, clients)
    wait_for("successful writes in Prometheus", lambda: sum(query(writes).values()) > baseline)
term = int(c.status()[old]["header"]["term"])
with stopped(c, old) as majority:
    wait_for("failed target", lambda: query(up).get(old) == 0)
    new = replace(c, old, term, majority)
    wait_for("new leader in Grafana data", lambda: query(roles).get(new) == 1)
    c.ctl("put", c.prefix+"after", "recovered", ids=majority)
    records[c.prefix+"after"] = "recovered"
converge(c, records)
wait_for("all scrapes restored", lambda: query(up) == healthy and query(roles).get(old) == 0)
