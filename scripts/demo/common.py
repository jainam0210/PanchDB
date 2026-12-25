"""Shared checks. Each demo owns the local test cluster for its duration."""
import argparse
import json
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cluster import Cluster, ROOT, endpoint, fetch, require, wait_for


def start(monitor=False):
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["native", "compose"], default="native")
    parser.add_argument("--nodes", choices=[3, 5], type=int, default=3)
    args = parser.parse_args()
    c = Cluster(args.nodes, args.mode)
    c.up(monitor)
    c.prefix = f"demo-{time.time_ns()}-"
    c.results = ROOT/"benchmarks/results"/c.prefix.rstrip("-")
    return c


def probe(i, op, key="", value="", session=0):
    try:
        p = subprocess.run([ROOT/"bin/probe", "--address", endpoint(i), "--op", op,
                            "--key", key, "--value", value, "--session", str(session)],
                           capture_output=True, text=True, timeout=9)
    except subprocess.TimeoutExpired:
        raise TimeoutError(f"{op} probe timed out on node {i}") from None
    require(p.returncode == 0, f"{op} probe failed on node {i}")
    return p.stdout.strip()


def converge(c, records):
    def caught_up():
        views = c.status()
        if len(views) != len(c.ids):
            return False
        index = max(int(s.get("lastLogIndex", 0)) for s in views.values())
        return (sum(s["role"] == "ROLE_LEADER" for s in views.values()) == 1 and
                len({s["header"].get("term", "0") for s in views.values()}) == 1 and
                all(int(s["header"].get("appliedIndex", 0)) == int(s.get("commitIndex", 0)) == index
                    for s in views.values()) and index)
    index = wait_for("equal log, commit and applied indexes", caught_up, 60)
    for key, value in records.items():
        for i in c.ids:
            if value is None:
                probe(i, "missing", key)
            else:
                probe(i, "stale", key, value)
    print(f"All replicas agree through index {index}")


def populate(c, n=3, ids=None):
    records = {c.prefix+str(i): f"sample-{i}" for i in range(n)}
    for key, value in records.items():
        c.ctl("put", key, value, ids=ids)
    return records


def peers(c, node):
    return [i for i in c.ids if i != node]


@contextmanager
def stopped(c, node):
    c.stop(node, kill=True)
    try:
        wait_for("node unreachable", lambda: node not in c.status([node]))
        yield peers(c, node)
    finally:
        c.start(node)


def replace(c, old, term, ids):
    new = c.leader(ids, after=term)
    require(old != new, "leader did not change")
    print(f"Leader changed from {old} to {new}")
    return new


def load(c, clients, *, ids=None, count=0):
    path = c.results/f"load-{clients}.json"
    args = [ROOT/"bin/panchbench", "--endpoints", ",".join(map(endpoint, ids or c.ids)),
            "--prefix", c.prefix+"load-", "--clients", str(clients), "--out", path,
            "--keys", "128", "--warmup", "0s" if count else "1s",
            "--duration", "150s" if count else "5s", "--count", str(count),
            "--workload", "write-only" if count else "50/50",
            "--size", "8192" if count else "100"]
    subprocess.run(args, check=True, timeout=180, cwd=ROOT)
    r = json.loads(path.read_text())
    require(r["Successful"] and not r["Failed"] and not r["Uncertain"], "load errors")
    if count:
        require(r["Successful"] == count, "short write run")
    else:
        require(set(r["LatencyUS"]) == {"get/successful", "put/successful"}, "incomplete mix")
        samples = sorted((int(us), n) for hist in r["LatencyUS"].values()
                         for us, n in hist.items())
        total = 0
        for us, n in samples:
            total += n
            if total*100 >= 95*r["Successful"]:
                print(f'{clients} clients, {r["Successful"]*1e9/r["ElapsedNS"]:.1f} calls/s, p95 {us} us')
                break


def query(expr):
    url = "http://127.0.0.1:9090/api/v1/query?" + urlencode({"query": expr})
    data = json.loads(fetch(url))
    require(data["status"] == "success", "Prometheus query failed")
    return {int(s["metric"]["node"]): float(s["value"][1]) for s in data["data"]["result"]}
