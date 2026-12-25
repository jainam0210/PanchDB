"""Shared checks and narration. Each demo owns the local test cluster for its duration."""
import argparse
import json
import os
import subprocess
import sys
import textwrap
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cluster import Cluster, ROOT, endpoint, fetch, quiet, require, wait_for

BACKGROUND = ("PanchDB keeps a full copy of the data on every node. One node, the leader, puts all "
              "writes in one order, the log. A write counts once a majority of the nodes has stored it.")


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


def say(label, text):
    """Print a labelled paragraph, wrapped with a hanging indent."""
    print(textwrap.fill(f"{label:<10}{text}", 96, initial_indent="  ", subsequent_indent=" "*12,
                        break_long_words=False, break_on_hyphens=False), flush=True)


def verdict(word, code):
    """Colour only for a person at a terminal."""
    colour = sys.stdout.isatty() and "NO_COLOR" not in os.environ
    return f"\033[1;{code}m{word}\033[0m" if colour else word


class Step:
    def __init__(self):
        self.seen = []

    def observed(self, text):
        self.seen.append(text)


class Demo:
    def __init__(self):
        self.count = 0
        self.printed = True  # whether the current step has its observed result

    @contextmanager
    def step(self, title, *, expected, command=None, fault=None, check=None):
        """Print one step. The body does the work and calls observed() on the result."""
        self.count += 1
        self.printed = False
        print(f"\nStep {self.count}: {title}", flush=True)
        for label, text in (("Command:", command), ("Fault:", fault), ("Check:", check)):
            if text:
                say(label, text)
        say("Expected:", expected)
        s = Step()
        yield s
        require(s.seen, "the step observed nothing")
        say("Observed:", " ".join(s.seen))
        self.printed = True


@contextmanager
def demo(number, title, shows, conclusion, monitor=False):
    """Tell what a demo shows, run it, and end with a conclusion and PASS or FAIL."""
    print(f"Demo {number}: {title}\n")
    print(textwrap.fill("This demo shows: "+shows, 96))
    print(textwrap.fill("Background: "+BACKGROUND, 96), flush=True)
    d = Demo()

    def failed(reason):
        if not d.printed:
            say("Observed:", reason)
        where = f"step {d.count}" if d.count else "the start of the cluster"
        print(f"\nConclusion: the demo did not show this, because {where} failed.\n"
              f"Result: {verdict('FAIL', 31)}", flush=True)

    try:
        d.c = start(monitor)
        print(f"\nThe cluster is running: {len(d.c.ids)} nodes, and node {d.c.leader()} is the leader.", flush=True)
        yield d
    except KeyboardInterrupt:
        failed("interrupted")
        raise SystemExit(130) from None
    except (RuntimeError, OSError, subprocess.SubprocessError) as e:
        failed(str(e))
        raise SystemExit(1) from None
    except BaseException as e:
        failed(f"error in the demo itself: {e!r}")
        raise
    print(f"\n{textwrap.fill('Conclusion: '+conclusion, 96)}\nResult: {verdict('PASS', 32)}", flush=True)


def probe(i, op, key="", value="", session=0):
    try:
        p = subprocess.run([ROOT/"bin/probe", "--address", endpoint(i), "--op", op,
                            "--key", key, "--value", value, "--session", str(session)],
                           capture_output=True, text=True, timeout=9)
    except subprocess.TimeoutExpired:
        raise TimeoutError(f"node {i} did not answer in time") from None
    require(p.returncode == 0, f"node {i}: {p.stderr.strip()}")
    return p.stdout.strip()


def names(ids):
    ids = [str(i) for i in ids]
    return "node "+ids[0] if len(ids) == 1 else "nodes "+", ".join(ids[:-1])+" and "+ids[-1]


def panchctl(*args, ids=None):
    """The command as a reader can type it."""
    only = " --endpoints "+",".join(map(endpoint, ids)) if ids else ""
    return " ".join(["bin/panchctl"+only, *map(str, args)])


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
    return index


def compare(d, records, title="Compare the copies on all nodes", command=None, change=None):
    """The last step of most demos. change is what the step does first."""
    gone = all(v is None for v in records.values())
    what = "no node has the key" if gone else (
        "every node has the value" if len(records) == 1 else f"every node has all {len(records)} values")
    with d.step(title, command=command, check="ask each node on its own what it has stored",
                expected=f"all nodes are at the same log position, and {what}") as s:
        if change:
            change()
        index = converge(d.c, records)
        values = "none has the key" if gone else (
            f'each returned "{next(iter(records.values()))}"' if len(records) == 1
            else f"each returned all {len(records)} values")
        s.observed(f"{names(d.c.ids)} are at log position {index}, and {values}")


def populate(c, n=3, ids=None):
    records = {c.prefix+str(i): f"sample-{i}" for i in range(n)}
    for key, value in records.items():
        c.ctl("put", key, value, ids=ids)
    return records


def fill(d, n=3, ids=None):
    """The step that stores the values which the demo checks later."""
    with d.step(f"Store {n} values" if n > 1 else "Store a value", command=panchctl("put", d.c.prefix+"0", "sample-0", ids=ids)
                + (f"   (and {n-1} more like it)" if n > 1 else ""),
                expected="the cluster confirms every write") as s:
        records = populate(d.c, n, ids)
        s.observed(f"{n} of {n} writes confirmed" if n > 1 else "OK")
    return records


def peers(c, node):
    return [i for i in c.ids if i != node]


@contextmanager
def restarting(c, node):
    """Let a demo stop a node, and start it again however the demo ends."""
    try:
        yield peers(c, node)
    finally:
        c.start(node)  # does nothing if it runs


def crash(c, node):
    c.stop(node, kill=True)
    wait_for(f"node {node} to stop answering", lambda: node not in c.status([node]))


def crash_command(c, node):
    """How a reader could stop the node in the same way."""
    if c.mode == "compose":
        return f"docker compose -p panchdb{len(c.ids)} kill node{node}"
    return f"kill -9, sent to the process of node {node}"


def start_command(c, node):
    if c.mode == "compose":
        return f"docker compose -p panchdb{len(c.ids)} start node{node}"
    return f"bin/panchd --config {(c.dir/f'node{node}.yaml').relative_to(ROOT)}"


def replace(c, old, term, ids):
    new = c.leader(ids, after=term)
    require(old != new, "leader did not change")
    return new


def term_of(c, node):
    return int(c.status([node])[node]["header"]["term"])


def load(c, clients, *, ids=None, count=0):
    """Run a load and return its results, with the rate and the 95th percentile."""
    path = c.results/f"load-{clients}.json"
    args = [ROOT/"bin/panchbench", "--endpoints", ",".join(map(endpoint, ids or c.ids)),
            "--prefix", c.prefix+"load-", "--clients", str(clients), "--out", path,
            "--keys", "128", "--warmup", "0s" if count else "1s",
            "--duration", "150s" if count else "5s", "--count", str(count),
            "--workload", "write-only" if count else "50/50",
            "--size", "8192" if count else "100"]
    quiet(args, 180)
    r = json.loads(path.read_text())
    require(r["Successful"] and not r["Failed"] and not r["Uncertain"],
            f'load errors: {r["Successful"]} calls succeeded, {r["Failed"]} failed, {r["Uncertain"]} are uncertain')
    if count:
        require(r["Successful"] == count, "short write run")
    else:
        require(set(r["LatencyUS"]) == {"get/successful", "put/successful"}, "incomplete mix")
    samples = sorted((int(us), n) for hist in r["LatencyUS"].values() for us, n in hist.items())
    total = 0
    for us, n in samples:
        total += n
        if total*100 >= 95*r["Successful"]:
            r["p95"] = us
            break
    r["rate"] = r["Successful"]*1e9/r["ElapsedNS"]
    return r


def query(expr):
    url = "http://127.0.0.1:9090/api/v1/query?" + urlencode({"query": expr})
    data = json.loads(fetch(url))
    require(data["status"] == "success", "Prometheus query failed")
    return {int(s["metric"]["node"]): float(s["value"][1]) for s in data["data"]["result"]}
