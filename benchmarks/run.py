"""Run SPEC 15 on isolated native clusters, writing raw observations only."""
import argparse
import itertools
import json
import platform
import re
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from cluster import Cluster, ROOT, endpoint, fetch, require, wait_for

# benchmarks/load has the same text.
LIMIT = (
    "All nodes share one laptop, one SSD and no real network. "
    "The load is closed-loop: each client sends its next request only after the last reply, "
    "so during a stall few requests are made, and the latencies hide how "
    "long requests that arrive at a fixed rate would have waited. "
    "Recovery reads a warm page cache: a killed process leaves its files in memory, "
    "so the times do not include the disk reads after a reboot.")
WARMUP_DONE = "warm-up finished"
CLIENTS = [1, 4, 16, 64]
GROUPS = [1, 4, 16, 64, 1024]
MIXES = ["read-only", "write-only", "95/5", "50/50"]
SIZES = [100, 1024, 16384]
TRIALS = range(1, 4)
KILLS = 20
POPULATIONS = [2048, 8192, 16384]
WINDOW, WARMUP = "10s", "2s"
SMOKE = False
EXPERIMENTS = ("matrix", "sync", "reads", "delay", "group", "failover",
               "recovery", "compaction", "etcd")


def matrix():
    for n in (1, 3, 5):
        for mix, clients, size, trial in itertools.product(MIXES, CLIENTS, SIZES, TRIALS):
            subset = clients in (1, 16) and size == 1024
            if subset and clients == 16 if SMOKE else n == 3 or subset:
                yield n, mix, clients, size, trial


def filesystem(path):
    """A sync on tmpfs is not durable, so no experiment may keep its data there."""
    name = subprocess.check_output(["stat", "--file-system", "--format=%T", path], text=True).strip()
    require(name not in ("tmpfs", "ramfs"), f"{path} is on {name}, where a sync is not durable")
    return name


@contextmanager
def fresh(n=3, **settings):
    # Never attach a fault or kill to a cluster started outside the suite.
    for i in range(1, n+1):
        for base in (7000, 8000, 9000):
            with socket.socket() as s:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                s.bind(("127.0.0.1", base+i))
    with tempfile.TemporaryDirectory(dir=ROOT/".data") as d:
        c = Cluster(n, directory=Path(d), cluster=f"bench-{Path(d).name}", **settings)
        try:
            c.up()
            views = c.status()
            require(len(views) == n, "missing status before experiment")
            for s in views.values():
                require(s["clusterId"] == c.settings["cluster"], "wrong cluster")
                require(s["syncMode"] == settings.get("sync", "always"), "wrong sync mode")
            yield c
        finally:
            c.down()


def metric(i, name):
    for line in fetch(f"http://127.0.0.1:900{i}/metrics").decode().splitlines():
        if line.startswith("panchdb_" + name + " "):
            return float(line.split()[1])
    raise RuntimeError("missing metric " + name)


def applied(c, index):
    def ready():
        status = c.status()
        return len(status) == len(c.ids) and all(
            int(s["header"].get("appliedIndex", 0)) >= index for s in status.values())
    wait_for(f"all applied through {index}", ready, 60)


def record(directory, name, **fields):
    with (directory/(name+".json")).open("x") as f:
        json.dump(fields, f, indent=2)


def command(directory, name, c, trial, mix="write-only", clients=16, size=1024,
            mode="linearizable", duration=None, warmup=None, count=0, etcd=False):
    addresses = [f"127.0.0.1:230{i}" if etcd else endpoint(i) for i in c.ids]
    # panchbench asks the nodes for the filesystem of their data. etcd does not say.
    extra = ["--data-dirs", ",".join(str(c.dir/f"e{i}") for i in c.ids)] if etcd else []
    return [str(ROOT/"bin"/("etcdbench" if etcd else "panchbench")),
            "--endpoints", ",".join(addresses), "--trial", str(trial), "--seed", str(trial),
            "--workload", mix, "--clients", str(clients), "--size", str(size),
            "--consistency", mode, "--duration", duration or WINDOW, "--warmup", warmup or WARMUP,
            "--count", str(count), "--out", str(directory/(name+".json")), *extra]


def run(directory, name, *args, warmed=None, **kwargs):
    """warmed is called when the load begins to measure, after its warm-up."""
    cmd = command(directory, name, *args, **kwargs)
    if warmed is None:
        subprocess.run(cmd, check=True, timeout=300, cwd=ROOT)
    else:
        with subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, text=True) as proc:
            try:
                require(proc.stdout.readline().strip() == WARMUP_DONE, "the load did not begin")
                warmed()
                proc.communicate(timeout=300)
            finally:
                if proc.poll() is None:
                    proc.kill()
        require(proc.returncode == 0, f"{name}: the load failed")
    data = json.loads((directory/(name+".json")).read_text())
    if kwargs.get("count"):
        require(data["Successful"] == kwargs["count"], "incomplete log population")
    return data


def workload_matrix(d):
    for n, rows in itertools.groupby(matrix(), lambda row: row[0]):
        with fresh(n) as c:
            for _, mix, clients, size, trial in rows:
                name = f"n{n}-{mix.replace('/', '_')}-{clients}-{size}-{trial}"
                run(d, name, c, trial, mix, clients, size)


def separate(d, experiment):
    cases = {"sync": ["always", "never"], "reads": ["linearizable", "log", "stale"],
             "delay": [0, 5, 25], "group": GROUPS}
    for setting, trial in itertools.product(cases[experiment], TRIALS):
        with fresh(sync=setting if experiment == "sync" else "always",
                   group_commit=setting if experiment == "group" else 1024) as c:
            name = f"{experiment}-{setting}-{trial}"
            if experiment == "reads":
                run(d, name, c, trial, "read-only", mode=setting)
            elif experiment == "delay":
                try:
                    for a, b in itertools.permutations(c.ids, 2):
                        c.ctl("fault", "link", a, b, "--delay", f"{setting}ms")
                    run(d, name, c, trial)
                finally:
                    c.ctl("fault", "clear")
            elif experiment == "group":
                leader = c.leader()
                def frames():
                    return {k: metric(leader, "frame_entries_"+k) for k in ("sum", "count")}
                before = {}
                run(d, name, c, trial, clients=64, warmed=lambda: before.update(frames()))
                after = frames()
                require(c.leader() == leader and after["count"] > before["count"],
                        "invalid frame interval")
                record(d, name+"-frames", before=before, after=after, leader=leader,
                       group_commit_events=setting)
            else:
                run(d, name, c, trial)


def failover(d):
    with fresh() as c:
        for trial in range(1, KILLS+1):
            name = f"kill-{trial:02}"
            trace = d/(name+".jsonl")
            cmd = command(d, name, c, trial, clients=4, duration="6s", warmup="1s")
            proc = subprocess.Popen(cmd+["--trace", str(trace), "--timeout", "400ms"], cwd=ROOT)
            try:
                wait_for("active writes", lambda: trace.exists() and trace.stat().st_size, 10)
                old = c.leader()
                term = int(c.status()[old]["header"]["term"])
                survivors = [i for i in c.ids if i != old]
                kill = time.time_ns()
                c.stop(old, kill=True)
                wait_for("failed Status", lambda: old not in c.status([old]))
                detected = time.time_ns()
                new = c.leader(survivors, after=term)
                elected = time.time_ns()
                require(proc.wait(timeout=15) == 0, "failover load failed")
                events = [json.loads(row) for row in trace.read_text().splitlines()]
                first = min(e["EndNS"] for e in events
                            if e["StartNS"] >= kill and e["Outcome"] == "successful")
                require(any(e["EndNS"] <= kill and e["Outcome"] == "successful"
                            for e in events), "no successful pre-kill write")
                record(d, name+"-events", old=old, new=new, kill_ns=kill,
                       detected_ns=detected, elected_ns=elected, first_write_ns=first,
                       uncertain=sum(e["Outcome"] == "uncertain" and e["EndNS"] >= kill
                                     for e in events))
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    proc.wait(timeout=10)
            c.start(old)
            c.leader()
            applied(c, int(c.status()[new]["commitIndex"]))


def storage(d, experiment):
    recovery = experiment == "recovery"
    for trial, count, snap in itertools.product(TRIALS, POPULATIONS,
                                                [False, True] if recovery else [True]):
        with fresh(threshold=10000000, log_bytes=1 << 40) as c:
            name = f"{experiment}-{count}-snap{int(snap)}-{trial}"
            follower = next(i for i in c.ids if i != c.leader())
            run(d, name, c, trial, size=4096, warmup="0s", duration="180s", count=count)
            index = int(c.status()[c.leader()]["commitIndex"])
            applied(c, index)

            def usage():
                status = c.status([follower])[follower]
                return dict(log=int(status["logBytes"]),
                            snapshot=int(status.get("snapshotIndex", 0)),
                            disk=sum(p.stat().st_blocks*512 for p in
                                     (c.dir/f"node{follower}").rglob("*") if p.is_file()))
            before = usage()
            if snap:
                c.ctl("snapshot", follower, ids=[follower], timeout=60)
                wait_for("durable snapshot", lambda: usage()["snapshot"] >= index)
                if count >= 8192:
                    wait_for("whole segment removal", lambda: usage()["log"] < before["log"])
            after = usage()
            observations = dict(before=before, after=after, entries=count)
            if recovery:
                c.stop(follower, kill=True)
                start = time.monotonic_ns()
                c.start(follower)
                applied(c, index)
                observations.update(ready_ns=time.monotonic_ns()-start,
                                    recovery_s=metric(follower, "recovery_duration_seconds_sum"))
            record(d, name+"-storage", **observations)


def compare(d):
    # One trial of each database in turn, so that a change of the machine during the
    # experiment affects both. Neither is always the first, and each trial has fresh
    # data, so that none of them inherits the history of another.
    for n, (mix, trial) in enumerate(itertools.product(MIXES, TRIALS)):
        for etcd in (False, True) if n % 2 == 0 else (True, False):
            with comparison_cluster(etcd) as c:
                label = "etcd" if etcd else "panch"
                run(d, f"{label}-{mix.replace('/', '_')}-{trial}", c, trial, mix, etcd=etcd)


def etcd_version():
    """The version on PATH, which must be the one that the client is pinned to."""
    text = subprocess.check_output(["etcd", "--version"], text=True)
    found = re.search(r"^etcd Version: (\S+)$", text, re.MULTILINE)
    pinned = re.search(r"^\s*go\.etcd\.io/etcd/client/v3 v(\S+)$",
                       (ROOT/"benchmarks/etcd/go.mod").read_text(), re.MULTILINE)
    require(found and pinned and found[1] == pinned[1],
            f"etcd {found and found[1]} is on PATH, want {pinned and pinned[1]}")
    return text


@contextmanager
def comparison_cluster(etcd):
    if not etcd:
        with fresh() as c:
            yield c
        return
    with tempfile.TemporaryDirectory(dir=ROOT/".data") as tmp:
        c = Cluster(directory=Path(tmp))
        peers = ",".join(f"e{i}=http://127.0.0.1:240{i}" for i in c.ids)
        try:
            for i in c.ids:
                peer, client = f"http://127.0.0.1:240{i}", f"http://127.0.0.1:230{i}"
                c.launch(f"e{i}", ["etcd", "--name", f"e{i}", "--data-dir", f"{tmp}/e{i}",
                                   "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
                                   "--initial-cluster", peers, "--listen-client-urls", client,
                                   "--advertise-client-urls", client, "--auto-compaction-mode",
                                   "revision", "--auto-compaction-retention", "10000"])
            for i in c.ids:
                wait_for("etcd quorum", lambda: json.loads(fetch(
                    f"http://127.0.0.1:230{i}/health"))["health"] == "true")
                require(c.running(f"e{i}"), "etcd exited")
            yield c
        finally:
            for i in c.ids:
                c.terminate(f"e{i}")


def smoke():
    """Everything once and briefly, to show that the suites work. Too short to measure."""
    global SMOKE, TRIALS, KILLS, POPULATIONS, WINDOW, WARMUP, LIMIT
    SMOKE, TRIALS, KILLS, POPULATIONS, WINDOW, WARMUP = True, range(1, 2), 2, [8192], "1s", "200ms"
    LIMIT = "SMOKE TEST, NOT A MEASUREMENT. " + LIMIT


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true",
                        help="check briefly that the suites work, with output in .cache/bench-smoke")
    parser.add_argument("experiment", choices=(*EXPERIMENTS, "all"))
    args = parser.parse_args()
    results = ROOT/"benchmarks/results"
    if args.smoke:
        smoke()
        results = ROOT/".cache/bench-smoke"
    data = ROOT/".data"
    data.mkdir(exist_ok=True)
    kind = filesystem(data)
    etcd = etcd_version() if args.experiment in ("etcd", "all") else None
    for exp in EXPERIMENTS if args.experiment == "all" else [args.experiment]:
        d = results/f"{exp}-{time.time_ns()}"
        d.mkdir(parents=True)
        record(d, "manifest", experiment=exp, smoke=args.smoke, command=sys.argv, environment=platform.uname()._asdict(),
               commit=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
               revision=subprocess.check_output(["git", "describe", "--always", "--dirty",
                                                "--abbrev=12"], text=True).strip(),
               etcd=etcd if exp == "etcd" else None,
               data_directory=str(data), data_filesystem=kind, limitation=LIMIT)
        if exp == "matrix":
            workload_matrix(d)
        elif exp == "failover":
            failover(d)
        elif exp in ("compaction", "recovery"):
            storage(d, exp)
        elif exp == "etcd":
            compare(d)
        else:
            separate(d, exp)


if __name__ == "__main__":
    main()
