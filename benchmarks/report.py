"""Make every table and plot of the final report from the raw files in benchmarks/results/final.

The rules for repeats were fixed before the first run. The output depends on nothing but
the raw files. Tables go to tables.md there and into docs/BENCHMARK_RESULTS.md, between
its table markers.
"""
import argparse
import collections
import html
import itertools
import json
import math
import re
import statistics
from datetime import datetime, timezone
from pathlib import Path

import run
from plot import percentile

FINAL = run.ROOT/"benchmarks/results/final"
DOCUMENT = run.ROOT/"docs/BENCHMARK_RESULTS.md"
TRIALS = range(1, 4)
WIDE = .20           # (max - min) / median of the throughput
THROTTLED_MS = 100   # growth of the package throttle time in a window
SLOW = .90           # share of the clock of the other trials
SLOW_FLUSH = .6      # ms, only to list the trials with a slow SSD; no rule depends on it
TICK = 100           # user and system time are counted in 1/100 s
LINK = "loopback, one laptop, one SSD, closed loop"


# --- raw files --------------------------------------------------------------

def matrix_point(n, mix, clients, size):
    return f"n{n}-{mix.replace('/', '_')}-{clients}-{size}"


def expected(exp):
    """The points that a complete experiment has."""
    mixes = [m.replace("/", "_") for m in run.MIXES]
    return {
        "matrix": [matrix_point(*r[:4]) for r in run.matrix() if r[4] == 1],
        "sync": ["sync-always", "sync-never"],
        "reads": ["reads-linearizable", "reads-log", "reads-stale"],
        "delay": ["delay-0", "delay-5", "delay-25"],
        "group": [f"group-{g}" for g in run.GROUPS],
        "etcd": [f"{d}-{m}" for d in ("panch", "etcd") for m in mixes],
        "recovery": [f"recovery-{c}-snap{s}" for c in run.POPULATIONS for s in (0, 1)],
        "compaction": [f"compaction-{c}-snap1" for c in run.POPULATIONS],
    }[exp]


def ns(text):
    """Nanoseconds since 1970 of an RFC 3339 time. datetime alone keeps only microseconds."""
    m = re.fullmatch(r"(.*?)(?:\.(\d+))?(Z|[+-]\d\d:\d\d)", text)
    whole = datetime.fromisoformat(m[1]+m[3].replace("Z", "+00:00"))
    return int(whole.timestamp())*10**9 + int((m[2] or "0").ljust(9, "0"))


def monitor(directory):
    path = directory/"monitor.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def window(samples, start, end):
    """The samples in the interval, with one more on each side."""
    inside = [i for i, s in enumerate(samples) if start <= s["t"] <= end]
    if not inside:
        return []
    return samples[max(0, inside[0]-1):inside[-1]+2]


def health(samples):
    if not samples:
        return {"throttle_ms": 0, "mhz": None, "max_c": None}
    clocks = [s["clocks"]["P"]["mhz"] for s in samples[1:-1] or samples if s["clocks"]["P"]["mhz"]]
    return {"throttle_ms": samples[-1]["throttle_ms"]["package"]-samples[0]["throttle_ms"]["package"],
            "mhz": statistics.median(clocks) if clocks else None,
            "max_c": max(s["package_c"] for s in samples)}


def resources(samples):
    """CPU in cores, memory and disk work while a run was measured."""
    if len(samples) < 2:
        return None
    a, b = samples[0], samples[-1]
    seconds = (b["t"]-a["t"])/1e9
    out = {"flushes_per_s": (b["disk"]["flushes"]-a["disk"]["flushes"])/seconds,
           "mb_per_s": (b["disk"]["sectors"]-a["disk"]["sectors"])*512/1e6/seconds,
           "servers": 0, "load": 0, "rss_mb": 0}
    flushes = b["disk"]["flushes"]-a["disk"]["flushes"]
    out["ms_per_flush"] = (b["disk"]["flush_ms"]-a["disk"]["flush_ms"])/flushes if flushes else None
    for name, p in b["processes"].items():
        q = a["processes"].get(name)
        if q and q["pid"] == p["pid"]:
            kind = "load" if name.endswith("bench") else "servers"
            out[kind] += (p["cpu"]-q["cpu"])/TICK/seconds
            if kind == "servers":
                out["rss_mb"] = max(out["rss_mb"], p["rss"]*1024/1e6)
    return out


def measure(path, samples, commit):
    raw = json.loads(path.read_text())
    if raw["Commit"] != commit or raw["Revision"].endswith("-dirty"):
        raise ValueError(f"{path}: made by {raw['Revision']}, want {commit}")
    out = {"name": path.stem, "trial": raw["Config"]["Trial"], "failed": raw["Failed"],
           "uncertain": raw["Uncertain"], "ops": raw["Successful"]*1e9/raw["ElapsedNS"], "raw": raw}
    for outcome in ("Successful", "Failed", "Uncertain"):
        hists = {k.split("/")[0]: {int(us): n for us, n in h.items()}
                 for k, h in raw["LatencyUS"].items() if k.endswith("/"+outcome.lower())}
        if sum(sum(h.values()) for h in hists.values()) != raw[outcome]:
            raise ValueError(f"{path}: the histogram does not match the counts")
        if outcome == "Successful":
            for op, h in hists.items():
                out[op] = {p: percentile(h, p/100)/1000 for p in (50, 95, 99)}
                out[op+"_ops"] = sum(h.values())*1e9/raw["ElapsedNS"]
    start = ns(raw["Start"])
    inside = window(samples, start, start+raw["ElapsedNS"])
    out["health"] = health(inside)
    # Only samples from within the window: the load generator ends right after it.
    out["resources"] = resources([s for s in inside if start <= s["t"] <= start+raw["ElapsedNS"]])
    return out


def load(directory, commit):
    """All trials of an experiment by point."""
    samples = monitor(directory)
    points = collections.defaultdict(list)
    for path in sorted(directory.glob("*.json")):
        if path.stem != "manifest" and not path.stem.endswith(("-events", "-frames", "-storage")):
            points[path.stem.rsplit("-", 1)[0]].append(measure(path, samples, commit))
    return dict(points)


# --- repeats ----------------------------------------------------------------

def spread(values):
    return (max(values)-min(values))/statistics.median(values)


def throttled(trials):
    """The trials that ran while the machine was slowed down."""
    out = []
    for t in trials:
        others = [o["health"]["mhz"] for o in trials if o is not t and o["health"]["mhz"]]
        slow = others and t["health"]["mhz"] and t["health"]["mhz"] < SLOW*statistics.median(others)
        if t["health"]["throttle_ms"] > THROTTLED_MS or slow:
            out.append(t)
    return out


def wide(trials):
    return spread([t["ops"] for t in trials]) > WIDE


def reason(trials):
    """Why a point is measured again. Both kinds of throttling count as one in the rules."""
    out = []
    if hot := sum(t["health"]["throttle_ms"] > THROTTLED_MS for t in trials):
        out.append(f"heat, {hot} of {len(trials)} trials")
    elif slow := len(throttled(trials)):
        out.append(f"low clock without heat, {slow} of {len(trials)} trials")
    if wide(trials):
        out.append(f"spread {spread([t['ops'] for t in trials]):.0%}")
    return "; ".join(out) or "none"


def choose(first, again=None):
    """The trials that the tables use, and a mark for the reader."""
    if not again:
        return first, "‡" if throttled(first) else "†" if wide(first) else ""
    if throttled(first) and not throttled(again):
        return again, "§†" if wide(again) else "§"
    return first+again, "‡" if throttled(first+again) else "¶"


MARKS = ("† the trials shown differ by more than 20% of their median. "
         "‡ a trial was throttled, in the repeat too: the CPU was too hot, or its clock was more than 10% below that of "
         "the other trials; all six trials are included. "
         "§ measured again, because a first trial was throttled in that sense; only the repeat is shown. "
         "¶ measured again, because the trials differed by more than 20%; all six are included.")


# The history was rewritten once to remove a private planning file. The raw files
# keep the ID that the commit had when they were made.
REWRITTEN = {"afb34025f99ff92a403926ab01909fc1de091540":
             "7df4644f07eae43d68356f779a1956fa207761c8"}


def commit_label(commit):
    new = REWRITTEN.get(commit)
    return f"commit {new[:7]} ({commit[:7]} in the raw files)" if new else f"commit {commit[:7]}"


class Results:
    def __init__(self, directory=FINAL):
        self.dir = directory
        self.environment = json.loads((directory/"environment.json").read_text())
        self.commit = self.environment["commit"]
        self.label = commit_label(self.commit)
        self.first, self.again, self.used = {}, {}, {}
        for exp in ("matrix", "sync", "reads", "delay", "group", "etcd", "recovery", "compaction"):
            if not (directory/exp).exists():
                continue
            first = load(directory/exp, self.commit)
            if set(first) != set(expected(exp)) or any(len(t) != len(TRIALS) for t in first.values()):
                raise ValueError(f"{exp} is not complete")
            again = {}
            if (directory/"repeats"/exp).exists():
                again = load(directory/"repeats"/exp, self.commit)
                wanted = (directory/"repeats"/exp/"note.txt").read_text().split()[1:]
                again = {p: t for p, t in again.items() if p in wanted}
            self.first[exp], self.again[exp] = first, again
            self.used[exp] = {p: choose(t, again.get(p)) if exp not in ("recovery", "compaction") else (t, "")
                              for p, t in first.items()}

    def flagged(self):
        for exp, points in self.first.items():
            if exp in ("recovery", "compaction"):
                continue
            for p, trials in points.items():
                if throttled(trials) or wide(trials):
                    yield exp, p, trials


# --- text -------------------------------------------------------------------

def show(v):
    if v == 0:
        return "0"
    if abs(v) >= 100:
        return f"{v:,.0f}"
    return f"{v:.{max(0, 2-math.floor(math.log10(abs(v))))}f}"


def cell(values):
    values = [v for v in values if v is not None]
    if not values:
        return "n/a"
    return f"{show(statistics.median(values))} ({show(min(values))} to {show(max(values))})"


def table(head, rows):
    lines = ["| "+" | ".join(head)+" |", "|"+"---|"*len(head)]
    return "\n".join(lines+["| "+" | ".join(map(str, r))+" |" for r in rows])


def values(trials, *keys):
    out = []
    for t in trials:
        for k in keys:
            t = t.get(k) if t else None
        out.append(t)
    return out


def row(label, chosen, ops):
    trials, mark = chosen
    out = [label+mark, cell(values(trials, "ops"))]
    for op in ops:
        out += [cell(values(trials, op, p)) for p in (50, 95, 99)]
    return out+[f"{sum(t['failed'] for t in trials)} / {sum(t['uncertain'] for t in trials)}"]


def head(first, ops):
    names = {"get": "read", "put": "write"}
    return [first, "calls/s"]+[f"{names[o]} p{p} ms" for o in ops for p in (50, 95, 99)]+["failed / uncertain"]


NAMES = {"read-only": "read-only", "write-only": "write-only", "95_5": "95/5", "50_50": "50/50"}
SIZE_NAMES = {100: "100 B", 1024: "1 KiB", 16384: "16 KiB"}


def fsync_rows(directory):
    out = {}
    for name in ("before", "after"):
        path = directory/f"{name}.json"
        if not path.exists():
            continue
        groups = collections.defaultdict(list)
        for c in json.loads(path.read_text())["cases"]:
            hist = collections.Counter()
            for r in c["results"]:
                hist.update({int(k): v for k, v in r["fsync_us"].items()})
            rate = sum(r["calls"]*1e9/r["elapsed_ns"] for r in c["results"])
            groups[c["size"], c["writers"]].append(
                {"rate": rate, **{p: percentile(hist, p/100)/1000 for p in (50, 95, 99)}})
        out[name] = groups
    return out


def events(directory):
    """One row for each leader kill, from the harness, its call trace and the logs of the nodes."""
    logs = collections.defaultdict(list)
    for path in sorted((directory/"logs").glob("*-node*.log")):
        node = int(path.stem.rsplit("node", 1)[1])
        for line in path.read_text().splitlines():
            if line.startswith("{"):
                e = json.loads(line)
                logs[node].append((ns(e["time"]), e["msg"], e))
    out = []
    for path in sorted(directory.glob("*-events.json")):
        e = json.loads(path.read_text())
        kill, until = e["kill_ns"], e["kill_ns"]+5*10**9
        calls = [json.loads(x) for x in path.with_name(path.name.replace("-events.json", ".jsonl"))
                 .read_text().splitlines()]
        after = [c for c in calls if c["EndNS"] >= kill]
        ended = sorted(c["EndNS"] for c in calls if c["Outcome"] == "successful")
        def logged(message):
            return sorted(t for n, rows in logs.items() if n != e["old"]
                          for t, m, _ in rows if m == message and kill <= t <= until)
        started, won = logged("election started"), logged("election won")
        out.append({
            "name": path.name.removesuffix("-events.json"),
            "probe": (e["detected_ns"]-kill)/1e6, "polled": (e["elected_ns"]-kill)/1e6,
            "started": (started[0]-kill)/1e6 if started else None, "elections": len(started),
            "won": (won[0]-kill)/1e6 if won else None, "write": (e["first_write_ns"]-kill)/1e6,
            "gap": max(b-a for a, b in itertools.pairwise(ended) if b > kill)/1e6,
            "failed": sum(c["Outcome"] == "failed" for c in after),
            "uncertain": sum(c["Outcome"] == "uncertain" for c in after)})
        if out[-1]["uncertain"] != e["uncertain"]:
            raise ValueError(f"{path}: the trace does not match the summary")
    if len(out) != run.KILLS:
        raise ValueError("failover is not complete")
    return out


def storage(directory):
    out = collections.defaultdict(list)
    for path in sorted(directory.glob("*-storage.json")):
        r = json.loads(path.read_text())
        out[path.stem.removesuffix("-storage").rsplit("-", 1)[0]].append(r)
    return out


def tables(r):
    out = {}
    if (r.dir/"fsync").exists():
        out["fsync"] = table(
            ["pass", "bytes", "writers", "fsync/s, all writers", "p50 ms", "p95 ms", "p99 ms"],
            [[name, f"{size:,}", writers, cell(values(t, "rate")), *(cell(values(t, p)) for p in (50, 95, 99))]
             for name, groups in fsync_rows(r.dir/"fsync").items() for (size, writers), t in groups.items()])
    if "matrix" in r.used:
        m = r.used["matrix"]
        both = ("get", "put")
        for size in run.SIZES:
            out[f"matrix-{size}"] = table(head("workload, clients", both), [
                row(f"{mix}, {c}", m[matrix_point(3, mix, c, size)], both) for mix in run.MIXES for c in run.CLIENTS])
        out["nodes"] = table(head("workload, clients, nodes", both), [
            row(f"{mix}, {c}, {n}", m[matrix_point(n, mix, c, 1024)], both)
            for mix in run.MIXES for c in (1, 16) for n in (1, 3, 5)])
        rows = []
        for n, mix, c in itertools.product((1, 3, 5), run.MIXES, (1, 16)):
            trials, _ = m[matrix_point(n, mix, c, 1024)]
            res = [t["resources"] for t in trials if t["resources"]]
            per = [t["resources"]["flushes_per_s"]/t["put_ops"] for t in trials if t.get("put_ops") and t["resources"]]
            rows.append([f"{n}, {mix}, {c}", *(cell([x[k] for x in res]) for k in ("servers", "load", "rss_mb", "flushes_per_s")), cell(per)])
        out["resources"] = table(["nodes, workload, clients", "CPU cores, all nodes", "CPU cores, load generator",
                                  "memory of the largest node, MB", "disk flushes/s", "flushes per write"], rows)
    for exp, label, op in (("sync", "mode", ("put",)), ("reads", "read mode", ("get",)), ("delay", "added delay per direction, ms", ("put",))):
        if exp in r.used:
            names = {"always": "always", "never": "never (**not durable**)"}
            out[exp] = table(head(label, op), [
                row(names.get(p.split("-", 1)[1], p.split("-", 1)[1]), v, op)
                for p, v in ((p, r.used[exp][p]) for p in expected(exp))])
    if "group" in r.used:
        rows = []
        for p in expected("group"):
            trials, mark = r.used["group"][p]
            entries = []
            for d in (r.dir/"group", r.dir/"repeats/group"):
                for path in sorted(d.glob(p+"-?-frames.json")):
                    if mark == "§" and d == r.dir/"group" or d != r.dir/"group" and p not in r.again["group"]:
                        continue
                    f = json.loads(path.read_text())
                    entries.append((f["after"]["sum"]-f["before"]["sum"])/(f["after"]["count"]-f["before"]["count"]))
            rows.append(row(p.split("-")[1], (trials, mark), ("put",))+[cell(entries)])
        out["group"] = table(head("events per batch, at most", ("put",))+["entries per frame, leader"], rows)
    if (r.dir/"failover").exists():
        e = events(r.dir/"failover")
        def line(label, key, source):
            v = [x[key] for x in e if x[key] is not None]
            return [label, len(v), show(min(v)), show(statistics.median(v)), show(percentile(collections.Counter(v), .9)), show(max(v)), source]
        out["failover"] = table(["ms after the kill", "kills", "min", "median", "p90", "max", "source"], [
            line("first failed status call", "probe", "harness, polls every 100 ms"),
            line("first candidate starts an election", "started", "node logs"),
            line("a new leader has won", "won", "node logs"),
            line("the harness sees the new leader", "polled", "harness, polls every 100 ms"),
            line("first confirmed write", "write", "call trace"),
            line("longest pause between confirmed writes", "gap", "call trace")])
        out["failover-calls"] = table(["calls that ended after the kill", "total", "per kill: min", "median", "max"], [
            [k, sum(x[k] for x in e), min(x[k] for x in e), show(statistics.median(x[k] for x in e)), max(x[k] for x in e)]
            for k in ("uncertain", "failed")])
        out["failover-kills"] = table(["kill", "elections started", "started ms", "won ms", "first write ms", "uncertain", "failed"], [
            [x["name"], x["elections"], show(x["started"]) if x["started"] else "n/a", show(x["won"]) if x["won"] else "n/a",
             show(x["write"]), x["uncertain"], x["failed"]] for x in e])
    mb = 1e6
    if "recovery" in r.used:
        s = storage(r.dir/"recovery")
        out["recovery"] = table(["writes of 4 KiB", "snapshot", "log at the start, MB", "files of the node, MB",
                                 "storage recovery, ms", "started and caught up, ms"], [
            [f"{c:,}", "yes" if k else "no", cell([x["after"]["log"]/mb for x in t]), cell([x["after"]["disk"]/mb for x in t]),
             cell([x["recovery_s"]*1000 for x in t]), cell([x["ready_ns"]/1e6 for x in t])]
            for c in run.POPULATIONS for k in (0, 1) for t in [s[f"recovery-{c}-snap{k}"]]])
    if "compaction" in r.used:
        s = storage(r.dir/"compaction")
        out["compaction"] = table(["writes of 4 KiB", "log before, MB", "log after, MB", "files before, MB", "files after, MB", "freed"], [
            [f"{c:,}", *(cell([x[w][f]/mb for x in t]) for f in ("log", "disk") for w in ("before", "after")),
             cell([100*(1-x["after"]["disk"]/x["before"]["disk"]) for x in t])+" %"]
            for c in run.POPULATIONS for t in [s[f"compaction-{c}-snap1"]]])
    if "etcd" in r.used:
        for op, name in (("ops", "etcd"),):
            out[name] = table(head("workload, database", ("get", "put")), [
                row(f"{m}, {'etcd 3.6.5' if d == 'etcd' else 'PanchDB'}", r.used["etcd"][f"{d}-{m.replace('/', '_')}"], ("get", "put"))
                for m in run.MIXES for d in ("panch", "etcd")])
        rows = []
        for m, d in itertools.product(run.MIXES, ("panch", "etcd")):
            trials, _ = r.used["etcd"][f"{d}-{m.replace('/', '_')}"]
            res = [t["resources"] for t in trials if t["resources"]]
            per = [t["resources"]["flushes_per_s"]/t["put_ops"] for t in trials if t.get("put_ops") and t["resources"]]
            rows.append([f"{m}, {'etcd 3.6.5' if d == 'etcd' else 'PanchDB'}",
                         *(cell([x[k] for x in res]) for k in ("servers", "load", "rss_mb", "flushes_per_s", "mb_per_s")), cell(per)])
        out["etcd-resources"] = table(["workload, database", "CPU cores, all nodes", "CPU cores, load generator",
                                       "memory of the largest node, MB", "disk flushes/s", "disk MB/s", "flushes per write"], rows)
        again = r.dir/"repeats/etcd"
        if again.exists():
            # The repeat ran both databases in turn, so each pass is a fair pair. The table above may mix passes.
            passes = {"first": r.first["etcd"], "repeat": load(again, r.commit)}
            out["etcd-passes"] = table(head("workload, database, pass", ("get", "put"))+["ms per disk flush"], [
                row(f"{NAMES[m]}, {'etcd 3.6.5' if d == 'etcd' else 'PanchDB'}, {k}", (t[f"{d}-{m}"], ""), ("get", "put"))
                + [cell(values(t[f"{d}-{m}"], "resources", "ms_per_flush")) if m != "read-only" else "n/a"]
                for m in ("read-only", "95_5") if f"etcd-{m}" in passes["repeat"] for d in ("panch", "etcd") for k, t in passes.items()])
    if "fsync" in out and "matrix" in r.used:
        f = fsync_rows(r.dir/"fsync")
        raw = {w: statistics.median(t[50] for g in f.values() for t in g[size, w]) for size, w in ((1024, 1), (4096, 3), (4096, 5))}
        rows = []
        for n, clients in ((1, (1, 16)), (3, run.CLIENTS), (5, (1, 16))):
            for c in clients:
                p50 = statistics.median(values(r.used["matrix"][matrix_point(n, "write-only", c, 1024)][0], "put", 50))
                rows.append([n, c, show(p50), show(raw[1]), f"{p50/raw[1]:.1f}", show(raw[n]), f"{p50/raw[n]:.1f}"])
        out["write-fsync"] = table(["nodes", "clients", "write p50 ms", "raw fsync p50 ms, one writer", "ratio",
                                    "raw fsync p50 ms, one writer per node", "ratio"], rows)
    if all(e in r.used for e in ("sync", "reads", "group", "etcd")):
        def rate(e, p):
            return statistics.median(values(r.used[e][p][0], "ops"))
        pairs = [("sync never (not durable) / always", ("sync", "sync-never"), ("sync", "sync-always")),
                 ("reads, linearizable / log", ("reads", "reads-linearizable"), ("reads", "reads-log")),
                 ("reads, stale / linearizable", ("reads", "reads-stale"), ("reads", "reads-linearizable")),
                 ("group commit, 1024 / 1 events", ("group", "group-1024"), ("group", "group-1")),
                 *((f"PanchDB / etcd, {NAMES[m]}", ("etcd", "panch-"+m), ("etcd", "etcd-"+m)) for m in ("read-only", "write-only", "50_50"))]
        out["ratios"] = table(["median calls/s", "first", "second", "ratio"],
                              [[k, show(rate(*a)), show(rate(*b)), f"{rate(*a)/rate(*b):.2f}"] for k, a, b in pairs])
    # Trials of PanchDB with writes of 1 KiB or less during which the SSD was slow.
    rows, normal = [], []
    for d in sorted([*r.dir.glob("*/monitor.jsonl"), *r.dir.glob("repeats/*/monitor.jsonl")]):
        if d.parent.name in ("matrix", "sync", "delay", "group", "etcd"):
            for p, trials in load(d.parent, r.commit).items():
                for t in trials:
                    ms = (t["resources"] or {}).get("ms_per_flush")
                    if t.get("put_ops") and ms and not p.startswith("etcd-") and p != "sync-never" and not p.endswith("-16384"):
                        normal.append(ms)
                        if ms > SLOW_FLUSH:
                            when = datetime.fromtimestamp(ns(t["raw"]["Start"])/1e9, timezone.utc)
                            rows.append((when, [str(d.parent.relative_to(r.dir)), t["name"], f"{when:%H:%M:%S}", show(ms),
                                                show(t["resources"]["flushes_per_s"]), show(t["ops"])]))
    if normal:
        out["slow-ssd"] = (f"Median of all {len(normal)} trials: {show(statistics.median(normal))} ms per flush. Above {SLOW_FLUSH} ms:\n\n"
                           + table(["experiment", "trial", "start, UTC", "ms per flush", "flushes/s", "calls/s"], [x for _, x in sorted(rows)]))
    same = [("matrix", matrix_point(3, "write-only", 16, 1024)), ("sync", "sync-always"), ("delay", "delay-0"), ("etcd", "panch-write-only")]
    if all(e in r.first for e, _ in same):
        out["drift"] = table(["experiment", "calls/s", "write p50 ms", "write p99 ms"], [
            [e, cell(values(r.first[e][p], "ops")), cell(values(r.first[e][p], "put", 50)), cell(values(r.first[e][p], "put", 99))]
            for e, p in same] + [
            [f"repeats/{e}", cell(values(t, "ops")), cell(values(t, "put", 50)), cell(values(t, "put", 99))]
            for e, p in same if (r.dir/"repeats"/e).exists() for t in [load(r.dir/"repeats"/e, r.commit).get(p)] if t])
    rows = []
    for exp, p, trials in r.flagged():
        again = r.again[exp].get(p)
        rows.append([exp, p, reason(trials), cell(values(trials, "ops")), cell(values(again, "ops")) if again else "not repeated",
                     reason(again) if again else "n/a", {"": "first", "§": "repeat", "§†": "repeat"}.get(r.used[exp][p][1], "all six")])
    out["repeats"] = table(["experiment", "point", "reason", "calls/s, first", "calls/s, repeat", "the same in the repeat", "shown"], rows) if rows else "No point met a rule for repeats."
    rows = []
    for d in sorted([*r.dir.glob("*/monitor.jsonl"), *r.dir.glob("repeats/*/monitor.jsonl")], key=lambda p: monitor(p.parent)[0]["t"]):
        s = monitor(d.parent)
        idle = s[:run_pause(s)]
        clocks = [x["clocks"]["P"]["mhz"] for x in s if x["clocks"]["P"]["mhz"]]
        cores = [sum(c["busy"] for c in x["clocks"].values())/TICK for x in idle[1:]]
        rows.append([str(d.parent.relative_to(r.dir)), f"{(s[-1]['t']-s[0]['t'])/6e10:.1f}",
                     f"{statistics.median(x['package_c'] for x in s):.0f} / {max(x['package_c'] for x in s):.0f}",
                     f"{max(x['ssd_c'] for x in s):.0f}", f"{statistics.median(clocks)/1000:.2f}",
                     s[-1]["throttle_ms"]["package"]-s[0]["throttle_ms"]["package"],
                     show(statistics.median(cores)) if cores else "n/a"])
    if rows:
        out["machine"] = table(["experiment", "minutes", "CPU °C, median / max", "SSD °C, max", "P-core clock GHz, median",
                                "package throttled, ms", "CPU cores used by others in the pause before"], rows)
    return out


def run_pause(samples):
    """How many samples come before the first process of the experiment."""
    return next((i for i, s in enumerate(samples) if s["processes"]), len(samples))


def insert(text, made):
    """Replace what is between the table markers of the document."""
    def one(m):
        if m[1] not in made:
            raise ValueError(f"no table {m[1]}")
        return f"<!-- table {m[1]} -->\n{made[m[1]]}\n<!-- end -->"
    return re.sub(r"<!-- table (\S+) -->\n.*?<!-- end -->", one, text, flags=re.S)


# --- plots ------------------------------------------------------------------

COLORS = ("#257de0", "#f47230", "#00b894")  # checked for colour blindness as a set
INK, SOFT, GRID = "#191919", "#666666", "#e4e4e4"


class Chart:
    """Panels of dots, lines or bars in one static SVG. Whiskers show min and max of the trials."""

    def __init__(self, title, unit, names, note, panels, log=False, bars=False, joined=False, x_title="", reference=None):
        # panels: {title: {series: {x label: [values]}}}
        self.parts = []
        self.log, self.bars, self.joined, self.names = log, bars, joined, names
        across = min(len(panels), 2)
        w, h, left, top = (430 if across > 1 else 760), 230, 64, 100 if len(panels) > 1 else 84
        down = math.ceil(len(panels)/across)
        width, height = across*(w+left)+30, top+down*(h+66)+40
        for i, name in enumerate(names if len(names) > 1 else []):
            x = left+i*190
            self.parts += [f'<rect x="{x}" y="52" width="12" height="12" rx="3" fill="{COLORS[i]}"/>', self.text(x+18, 62, name)]
        every = [v for p in panels.values() for s in p.values() for vs in s.values() for v in vs]
        if reference:
            every.append(reference[1])
        for i, (name, series) in enumerate(panels.items()):
            self.panel(left+(i % across)*(w+left), top+(i//across)*(h+66), w, h, name, series, every, reference, x_title)
        notes = [self.text(16, height-14-14*i, line, SOFT, 11) for i, line in enumerate(reversed(note.split("\n")))]
        self.svg = "\n".join([f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" height="{height}" '
                              'font-family="system-ui, sans-serif" font-size="12">', f"<title>{html.escape(title)}</title>",
                              f"<desc>{html.escape(run.LIMIT)}</desc>", '<rect width="100%" height="100%" fill="#ffffff"/>',
                              self.text(16, 24, title, INK, 16), self.text(16, 42, unit, SOFT), *self.parts, *notes, "</svg>"])+"\n"

    @staticmethod
    def text(x, y, s, fill=INK, size=12, anchor="start"):
        return f'<text x="{x:.1f}" y="{y:.1f}" fill="{fill}" font-size="{size}" text-anchor="{anchor}">{html.escape(str(s))}</text>'

    def ticks(self, every):
        if self.log:
            low, high = math.floor(math.log10(min(every))), math.ceil(math.log10(max(every)))
            return [10**e for e in range(low, max(high, low+1)+1)]
        raw = max(every)*1.1/4
        step = next(m*10**math.floor(math.log10(raw)) for m in (1, 2, 2.5, 5, 10) if m*10**math.floor(math.log10(raw)) >= raw)
        return [step*i for i in range(5)]

    def panel(self, x0, y0, w, h, title, series, every, reference, x_title):
        ticks = self.ticks(every)
        def y(v):
            if self.log:
                a, b = math.log10(ticks[0]), math.log10(ticks[-1])
                return y0+h-(math.log10(v)-a)/(b-a)*h
            return y0+h-v/ticks[-1]*h
        for t in ticks:
            self.parts += [f'<line x1="{x0}" y1="{y(t):.1f}" x2="{x0+w}" y2="{y(t):.1f}" stroke="{GRID}"/>',
                           self.text(x0-8, y(t)+4, f"{t:,g}", SOFT, 11, "end")]
        if title:
            self.parts.append(self.text(x0, y0-8, title, INK, 13))
        labels = list(dict.fromkeys(x for s in series.values() for x in s))
        slot = w/len(labels)
        for i, label in enumerate(labels):
            self.parts.append(self.text(x0+slot*(i+.5), y0+h+18, label, SOFT, 11, "middle"))
        if x_title:
            self.parts.append(self.text(x0+w/2, y0+h+35, x_title, SOFT, 11, "middle"))
        width = min(34, (slot-14)/len(self.names)-2)
        for name, points in series.items():
            i = self.names.index(name)
            path = []
            for label, vs in points.items():
                offset = (i-(len(self.names)-1)/2)*(width+2 if self.bars else 6)
                x, m = x0+slot*(labels.index(label)+.5)+offset, statistics.median(vs)
                if self.bars:
                    top = min(y(m), y0+h-1)
                    self.parts += [f'<path d="M{x-width/2:.1f},{y0+h} V{top+3:.1f} q0,-3 3,-3 H{x+width/2-3:.1f} q3,0 3,3 V{y0+h} Z" fill="{COLORS[i]}"/>'
                                   if y0+h-top > 4 else f'<rect x="{x-width/2:.1f}" y="{top:.1f}" width="{width:.1f}" height="{y0+h-top:.1f}" fill="{COLORS[i]}"/>',
                                   self.text(x, min(y(max(vs)), top)-5, show(m), INK, 10, "middle")]
                else:
                    path.append((x, y(m)))
                self.parts.append(f'<line x1="{x:.1f}" y1="{y(min(vs)):.1f}" x2="{x:.1f}" y2="{y(max(vs)):.1f}" stroke="{INK if self.bars else COLORS[i]}" stroke-width="1.5"/>')
            if self.joined:  # only where the labels are steps of one quantity
                self.parts.append(f'<polyline fill="none" stroke="{COLORS[i]}" stroke-width="2" points="'+" ".join(f"{a:.1f},{b:.1f}" for a, b in path)+'"/>')
            if path:
                self.parts += [f'<circle cx="{a:.1f}" cy="{b:.1f}" r="4" fill="{COLORS[i]}" stroke="#ffffff" stroke-width="1.5"/>' for a, b in path]
        if reference:
            self.parts += [f'<line x1="{x0}" y1="{y(reference[1]):.1f}" x2="{x0+w}" y2="{y(reference[1]):.1f}" stroke="{INK}" stroke-dasharray="5 4"/>',
                           self.text(x0+w, y(reference[1])-5, reference[0], INK, 11, "end")]


def plots(r):
    out = {}
    foot = f"{r.label} · median, whiskers min to max of the trials\n{LINK}"
    sync_p50 = None
    if (r.dir/"fsync").exists():
        f = fsync_rows(r.dir/"fsync")
        base = [t[50] for g in f.values() for t in g[1024, 1]]
        sync_p50 = (f"raw fsync of 1 KiB, p50 {show(statistics.median(base))} ms", statistics.median(base))
        names = [f"p{p}" for p in (50, 95, 99)]
        out["fsync"] = Chart("Raw fsync latency of the SSD", "milliseconds, both passes together", names, foot, {"": {
            f"p{p}": {f"{size//1024} KiB x {w}": [t[p] for g in f.values() for t in g[size, w]] for size, w in next(iter(f.values()))}
            for p in (50, 95, 99)}}, bars=True, x_title="bytes of one append x writers at the same time")
    if "matrix" in r.used:
        m = r.used["matrix"]
        sizes = [SIZE_NAMES[s] for s in run.SIZES]
        def grid(get):
            return {mix: {SIZE_NAMES[s]: {str(c): get(m[matrix_point(3, mix, c, s)][0], mix) for c in run.CLIENTS} for s in run.SIZES} for mix in run.MIXES}
        out["throughput"] = Chart("Throughput of three nodes", "successful calls per second, log scale", sizes, foot,
                                  grid(lambda t, _: values(t, "ops")), log=True, joined=True, x_title="clients")
        latency = grid(lambda t, mix: values(t, "get" if mix == "read-only" else "put", 50))
        out["latency"] = Chart("Median latency of three nodes", "milliseconds, log scale: reads of read-only, writes of the other workloads", sizes, foot,
                               {("reads, " if k == "read-only" else "writes, ")+k: v for k, v in latency.items()}, log=True, joined=True, x_title="clients", reference=sync_p50)
        nodes = ["1 node", "3 nodes", "5 nodes"]
        out["nodes"] = Chart("Cluster size", "successful calls per second, values of 1 KiB, log scale", nodes, foot, {
            f"{c} client{'s' if c > 1 else ''}": {f"{n} node{'s' if n > 1 else ''}": {mix: values(m[matrix_point(n, mix, c, 1024)][0], "ops") for mix in run.MIXES} for n in (1, 3, 5)}
            for c in (1, 16)}, log=True)
    if "sync" in r.used:
        out["sync"] = Chart("Cost of durability: sync always against never", "successful writes per second; never is NOT durable", ["writes"], foot,
                            {"": {"writes": {"always (durable)": values(r.used["sync"]["sync-always"][0], "ops"), "never (NOT durable)": values(r.used["sync"]["sync-never"][0], "ops")}}}, bars=True)
    if "reads" in r.used:
        out["reads"] = Chart("Read modes", "successful reads per second", ["reads"], foot, {"": {"reads": {
            k: values(r.used["reads"]["reads-"+k][0], "ops") for k in ("linearizable", "log", "stale")}}}, bars=True)
    if "delay" in r.used:
        out["delay"] = Chart("Added network delay", "write latency in milliseconds", ["p50", "p99"], foot, {"": {
            f"p{p}": {f"{d} ms": values(r.used["delay"][f"delay-{d}"][0], "put", p) for d in (0, 5, 25)} for p in (50, 99)}}, bars=True, x_title="added delay in each direction")
    if "group" in r.used:
        out["group"] = Chart("Group commit", "successful writes per second, 64 clients", ["writes"], foot, {"": {"writes": {
            str(g): values(r.used["group"][f"group-{g}"][0], "ops") for g in run.GROUPS}}}, bars=True, x_title="events that may share one fsync, at most")
    if (r.dir/"failover").exists():
        e = events(r.dir/"failover")
        names = ["election started", "election won", "first confirmed write"]
        out["failover"] = Chart("Twenty leader kills", "milliseconds after the kill", names,
                                f"{r.label} · each mark is one kill\n{LINK}", {"": {
                                    n: {x["name"].removeprefix("kill-"): [x[k]] for x in e if x[k]} for n, k in zip(names, ("started", "won", "write"))}}, x_title="kill")
    if "recovery" in r.used:
        s = storage(r.dir/"recovery")
        names = ["without a snapshot", "with a snapshot"]
        out["recovery"] = Chart("Recovery of a killed follower", "milliseconds of storage recovery, warm page cache", names, foot, {"": {
            n: {f"{c:,}": [x["recovery_s"]*1000 for x in s[f"recovery-{c}-snap{k}"]] for c in run.POPULATIONS} for k, n in enumerate(names)}}, bars=True, x_title="writes of 4 KiB before the crash")
    if "compaction" in r.used:
        s = storage(r.dir/"compaction")
        out["compaction"] = Chart("Disk use of one node", "megabytes of its files", ["before", "after"], foot, {"": {
            w: {f"{c:,}": [x[w]["disk"]/1e6 for x in s[f"compaction-{c}-snap1"]] for c in run.POPULATIONS} for w in ("before", "after")}}, bars=True, x_title="writes of 4 KiB")
    if "etcd" in r.used:
        dbs = {"PanchDB": "panch", "etcd 3.6.5": "etcd"}
        # A repeat replaces one database only, if only that one met a rule.
        mixed = [NAMES[m] for m in NAMES if ("§" in r.used["etcd"]["panch-"+m][1]) != ("§" in r.used["etcd"]["etcd-"+m][1])]
        if mixed:
            foot += f" · {', '.join(mixed)}: the databases are from different passes, see etcd-passes"
        def compare(get):
            return {n: {mix: get(r.used["etcd"][f"{d}-{mix.replace('/', '_')}"][0]) for mix in run.MIXES} for n, d in dbs.items()}
        out["etcd"] = Chart("PanchDB and etcd, three nodes", "successful calls per second, 16 clients, 1 KiB, durable, linearizable, log scale", list(dbs), foot,
                            {"": compare(lambda t: values(t, "ops"))}, log=True)
        writes = [m for m in run.MIXES if m != "read-only"]
        out["etcd-latency"] = Chart("PanchDB and etcd: write latency", "milliseconds, 16 clients, 1 KiB", list(dbs), foot, {
            f"p{p}": {n: {mix: values(r.used["etcd"][f"{d}-{mix.replace('/', '_')}"][0], "put", p) for mix in writes} for n, d in dbs.items()} for p in (50, 99)}, bars=True)
    return {k: c.svg for k, c in out.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="only list the points that meet a rule for repeats")
    parser.add_argument("--dir", type=Path, default=FINAL)
    args = parser.parse_args()
    r = Results(args.dir)
    if args.check:
        for exp, p, trials in r.flagged():
            print(exp, p, f"spread {spread([t['ops'] for t in trials]):.0%}", [round(t["ops"]) for t in trials],
                  [t["health"] for t in trials], "REPEATED" if p in r.again[exp] else "")
        return
    made = tables(r)
    (args.dir/"tables.md").write_text("Made by benchmarks/report.py from the raw files here. Median (min to max) of the trials.\n\n"+MARKS
                                      +"".join(f"\n\n## {k}\n\n{v}" for k, v in made.items())+"\n")
    (args.dir/"plots").mkdir(exist_ok=True)
    for name, svg in plots(r).items():
        (args.dir/"plots"/f"{name}.svg").write_text(svg)
    if args.dir == FINAL and DOCUMENT.exists():
        DOCUMENT.write_text(insert(DOCUMENT.read_text(), made))


if __name__ == "__main__":
    main()
