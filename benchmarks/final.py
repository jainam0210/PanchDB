"""Record the final measurements: environment, raw fsync latency, and the suites of run.py under a monitor.

The suites run unchanged. This script adds what they do not record, and moves their raw
files to benchmarks/results/final without personal paths. It never builds anything.
"""
import argparse
import hashlib
import json
import multiprocessing
import os
import platform
import re
import shutil
import socket
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path

import report
import run

ROOT = run.ROOT
FINAL = ROOT/"benchmarks/results/final"
DATA = ROOT/".data"
CPU = Path("/sys/devices/system/cpu")
# Intel Core Ultra 7 155H: the last two efficiency cores are the slow ones of the low-power island.
CORES = {"P": range(0, 12), "E": range(12, 20), "LPE": range(20, 22)}
BINARIES = ("panchd", "panchctl", "panchbench", "etcdbench")
SERVICES = ("mongod", "docker", "containerd", "unattended-upgrades", "apt-daily.timer",
            "apt-daily-upgrade.timer", "fwupd-refresh.timer", "anacron.timer", "thermald")
# (bytes of one append, writers at the same time)
FSYNC_CASES = [(1024, 1), (4096, 1), (16384, 1), (65536, 1), (4096, 3), (4096, 5)]
FSYNC_SECONDS = 8
SEGMENT = 16 << 20
PAUSE = 30
FORK = multiprocessing.get_context("fork")


# --- personal data ----------------------------------------------------------

def scrub(text, root=str(ROOT), home=str(Path.home()), host=socket.gethostname()):
    """Remove the paths of this machine and its name. Nothing else changes."""
    text = text.replace(root+"/", "").replace(root, ".").replace(home, "~")
    return re.sub(rf'("(?:Host|node)": ?)"{re.escape(host)}"', r'\1"bench-host"', text)


def scrub_tree(directory):
    for path in directory.rglob("*"):
        if path.is_file():
            old = path.read_text()
            new = scrub(old)
            if new != old:
                path.write_text(new)


# --- monitor ----------------------------------------------------------------

def number(path):
    return int(Path(path).read_text())


def sensor(name):
    for h in Path("/sys/class/hwmon").iterdir():
        if (h/"name").read_text().strip() == name:
            return h/"temp1_input"
    return None


def role(command):
    """A short name for a process of an experiment, or None."""
    program = Path(command[0]).name
    if program == "panchd":
        return Path(command[command.index("--config")+1]).stem
    if program == "etcd" and "--name" in command:
        return "etcd-" + command[command.index("--name")+1]
    return program if program in ("panchbench", "etcdbench") else None


class Monitor(threading.Thread):
    """Sample the machine once a second, and keep the node logs that run.py deletes."""

    def __init__(self, directory, interval=1.0):
        super().__init__(daemon=True)
        self.dir, self.interval = directory, interval
        self.done = threading.Event()
        self.error = None
        self.package, self.ssd = sensor("coretemp"), sensor("nvme")
        self.busy = {}
        (directory/"logs").mkdir(parents=True)

    def clocks(self):
        """The clock of each kind of core, weighted by busy time. An idle core tells nothing."""
        now = {}
        for line in Path("/proc/stat").read_text().splitlines():
            if re.match(r"cpu\d", line):
                name, *f = line.split()
                f = list(map(int, f))
                now[int(name[3:])] = sum(f[:3])+sum(f[5:8])  # not idle and not iowait
        out = {}
        for kind, cores in CORES.items():
            work = {c: now[c]-self.busy.get(c, now[c]) for c in cores}
            total = sum(work.values())
            out[kind] = {"busy": total, "mhz": round(sum(
                number(CPU/f"cpu{c}/cpufreq/scaling_cur_freq")*w for c, w in work.items() if w)
                / total/1000) if total else None}
        self.busy = now
        return out

    def processes(self):
        out = {}
        for p in Path("/proc").iterdir():
            if not p.name.isdigit():
                continue
            try:
                if (p/"comm").read_text().strip() not in ("panchd", "etcd", "panchbench", "etcdbench"):
                    continue
                name = role((p/"cmdline").read_bytes().decode().split("\0"))
                f = (p/"stat").read_text().rsplit(")", 1)[1].split()
                if name:
                    # user and system time in ticks, resident memory in KiB
                    out[name] = {"pid": int(p.name), "cpu": int(f[11])+int(f[12]), "rss": int(f[21])*4}
            except (OSError, IndexError, ValueError):
                continue  # it ended meanwhile
        return out

    def sample(self):
        throttle = {}
        for kind in ("package", "core"):
            throttle[kind] = max(number(CPU/f"cpu{c}/thermal_throttle/{kind}_throttle_total_time_ms")
                                 for c in CORES["P"])
        disk = next(line.split()[3:] for line in Path("/proc/diskstats").read_text().splitlines()
                    if line.split()[2] == "nvme0n1")
        return {"t": time.time_ns(), "package_c": number(self.package)/1000, "ssd_c": number(self.ssd)/1000,
                "clocks": self.clocks(), "throttle_ms": throttle,
                "disk": {"writes": int(disk[4]), "sectors": int(disk[6]), "flushes": int(disk[15]),
                         "flush_ms": int(disk[16])},
                "processes": self.processes(), "load1": os.getloadavg()[0]}

    def keep_logs(self):
        for source in DATA.glob("tmp*/*.log"):
            target = self.dir/"logs"/f"{source.parent.name}-{source.name}"
            try:
                if not target.exists():
                    os.link(source, target)  # the content outlives the file that run.py removes
            except FileNotFoundError:
                continue

    def run(self):
        try:
            with (self.dir/"monitor.jsonl").open("a") as f:
                while not self.done.is_set():
                    start = time.monotonic()
                    self.keep_logs()
                    f.write(json.dumps(self.sample(), separators=(",", ":"))+"\n")
                    f.flush()
                    self.done.wait(max(0, self.interval-(time.monotonic()-start)))
        except Exception as e:  # reported by the main thread
            self.error = e

    def stop(self):
        self.done.set()
        self.join()
        if self.error:
            raise RuntimeError("the monitor failed") from self.error


# --- raw fsync latency ------------------------------------------------------

def append_and_sync(path, size, seconds, barrier, results):
    """Append as the log does: one write, one fsync, a new file after 16 MiB."""
    data = os.urandom(size)
    hist, calls = Counter(), 0
    f = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    os.fsync(f)
    barrier.wait()
    start = time.perf_counter_ns()
    end = start+int(seconds*1e9)
    written = 0
    while (before := time.perf_counter_ns()) < end:
        if written+size > SEGMENT:
            os.close(f)
            os.unlink(path)
            f, written = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644), 0
            os.fsync(f)
            continue
        os.write(f, data)
        middle = time.perf_counter_ns()
        os.fsync(f)
        hist[(time.perf_counter_ns()-middle)//1000] += 1
        written += size
        calls += 1
    elapsed = time.perf_counter_ns()-start
    os.close(f)
    os.unlink(path)
    results.put({"calls": calls, "elapsed_ns": elapsed, "fsync_us": dict(sorted(hist.items()))})


def fsync_probe(name):
    directory = FINAL/"fsync"
    directory.mkdir(parents=True, exist_ok=True)
    work = DATA/"fsync-probe"
    work.mkdir(parents=True)
    out = {"filesystem": run.filesystem(work), "seconds": FSYNC_SECONDS, "start_ns": time.time_ns(),
           "method": "write then fsync on an append-only file, a new file after 16 MiB; "
                     "only the fsync call is timed; buckets are microseconds", "cases": []}
    try:
        for size, writers in FSYNC_CASES:
            for trial in report.TRIALS:
                barrier, results = FORK.Barrier(writers), FORK.Queue()
                jobs = [FORK.Process(target=append_and_sync, args=(
                    work/f"w{i}", size, FSYNC_SECONDS, barrier, results)) for i in range(writers)]
                for j in jobs:
                    j.start()
                rows = [results.get(timeout=60) for _ in jobs]
                for j in jobs:
                    j.join()
                out["cases"].append({"size": size, "writers": writers, "trial": trial, "results": rows})
    finally:
        shutil.rmtree(work)
    (directory/f"{name}.json").write_text(json.dumps(out))


# --- environment ------------------------------------------------------------

def output(*command):
    p = subprocess.run(command, capture_output=True, text=True, cwd=ROOT)
    return p.stdout.strip() or p.stderr.strip()


def hashes():
    files = {b: ROOT/"bin"/b for b in BINARIES} | {"etcd": Path(shutil.which("etcd"))}
    return {k: hashlib.sha256(p.read_bytes()).hexdigest() for k, p in files.items()}


def read(path):
    try:
        return Path(path).read_text().strip()
    except OSError as e:
        return f"not readable: {e.strerror}"


def environment():
    run.require(not output("git", "status", "--porcelain", "--untracked-files=no"), "tracked files changed")
    commit = output("git", "rev-parse", "HEAD")
    build = {b: output("go", "version", "-m", str(ROOT/"bin"/b)).split("\n", 1)[1] for b in BINARIES}
    for text in build.values():
        run.require(f"vcs.revision={commit}" in text and "vcs.modified=false" in text,
                    "a binary was not built from the clean commit")
    sys.path.insert(0, str(ROOT/"scripts"))
    from topology import config
    dmi = Path("/sys/class/dmi/id")
    nvme = Path("/sys/class/nvme/nvme0")
    return {
        "time": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "commit": commit,
        "tree": "clean, except for the new untracked files of this step",
        "binaries_sha256": hashes(), "binaries_build": build,
        "machine": {k: read(dmi/k) for k in ("sys_vendor", "product_name", "bios_version")},
        "cpu": {"lscpu": output("lscpu"), "performance_threads": "0-11", "efficiency_cores": "12-19",
                "low_power_efficiency_cores": "20-21",
                "driver": read(CPU/"cpu0/cpufreq/scaling_driver"), "pstate": read(CPU/"intel_pstate/status"),
                "governor": sorted({read(p) for p in CPU.glob("cpu*/cpufreq/scaling_governor")}),
                "energy_preference": sorted({read(p) for p in CPU.glob("cpu*/cpufreq/energy_performance_preference")}),
                "max_khz": {k: read(CPU/f"cpu{c[0]}/cpufreq/cpuinfo_max_freq") for k, c in CORES.items()},
                "turbo_disabled": read(CPU/"intel_pstate/no_turbo")},
        "power": {"profile": output("powerprofilesctl", "get"), "ac_online": read("/sys/class/power_supply/AC0/online"),
                  "battery": read("/sys/class/power_supply/BAT0/status"), "charge": read("/sys/class/power_supply/BAT0/capacity")},
        "memory": output("free", "-h"),
        "disk": {"model": read(nvme/"model"), "firmware": read(nvme/"firmware_rev"),
                 "write_cache": read("/sys/block/nvme0n1/queue/write_cache"),
                 "scheduler": read("/sys/block/nvme0n1/queue/scheduler"),
                 "filesystem": output("findmnt", "-no", "FSTYPE,OPTIONS", "-T", str(DATA)),
                 "usage": output("df", "-h", "--output=size,used,avail,pcent", str(DATA))},
        "os": output("sh", "-c", ". /etc/os-release; echo $PRETTY_NAME"), "kernel": platform.release(),
        "go": output("go", "version"), "python": platform.python_version(), "etcd": output("etcd", "--version"),
        "services": {s: output("systemctl", "is-active", s) for s in SERVICES}
                    | {"localsearch-3 (user)": output("systemctl", "--user", "is-active", "localsearch-3.service")},
        "uptime": output("uptime"), "node_config": config(3, 1, ".data/<run>/node1"),
        "timing_defaults": "tick 10ms, heartbeat 50ms, election timeout 500ms to 1000ms",
    }


# --- experiments ------------------------------------------------------------

def monitored(exp, target, action, note=None):
    """Run action, which leaves one new directory of run.py, and keep it as target."""
    run.require(not target.exists(), f"{target} exists")
    results = ROOT/"benchmarks/results"
    staging = ROOT/".cache"/f"final-{exp}-{time.time_ns()}"
    staging.mkdir(parents=True)
    if note:
        (staging/"note.txt").write_text(note+"\n")
    before = set(results.glob(f"{exp}-*"))
    monitor = Monitor(staging)
    monitor.start()
    try:
        time.sleep(PAUSE)  # cools the machine, and shows what else uses it
        action()
    finally:
        monitor.stop()
    new, = set(results.glob(f"{exp}-*"))-before
    for p in staging.iterdir():
        shutil.move(p, new/p.name)
    staging.rmdir()
    scrub_tree(new)
    target.parent.mkdir(parents=True, exist_ok=True)
    new.rename(target)
    print(time.strftime("%H:%M:%S"), "saved", target.relative_to(ROOT), flush=True)


def experiment(exp):
    monitored(exp, FINAL/exp, lambda: subprocess.run(
        [sys.executable, "benchmarks/run.py", exp], cwd=ROOT, check=True))


def repeat(exp, points):
    """Measure the points again with the functions of run.py, on fresh clusters."""
    if exp == "matrix":
        rows = [r for r in run.matrix() if report.matrix_point(*r[:4]) in points]
        run.require(len(rows) == len(points)*len(run.TRIALS), "unknown point")
        run.matrix = lambda: iter(rows)
    elif exp == "group":
        run.GROUPS = [int(p.rsplit("-", 1)[1]) for p in points]
    elif exp == "etcd":
        run.MIXES = [m for m in run.MIXES if any(p.split("-", 1)[1] == m.replace("/", "_") for p in points)]
    # The small suites are repeated as a whole.

    def action():
        argv, sys.argv = sys.argv, ["benchmarks/run.py", exp]
        try:
            run.main()
        finally:
            sys.argv = argv
    monitored(exp, FINAL/"repeats"/exp, action, "repeats: "+" ".join(points))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("environment")
    sub.add_parser("fsync").add_argument("name", choices=["before", "after"])
    sub.add_parser("run").add_argument("experiments", nargs="+", choices=run.EXPERIMENTS)
    p = sub.add_parser("repeat")
    p.add_argument("experiment", choices=["matrix", "sync", "reads", "delay", "group", "etcd"])
    p.add_argument("points", nargs="+")
    sub.add_parser("verify", help="check that the binaries are the ones that were recorded")
    args = parser.parse_args()
    DATA.mkdir(exist_ok=True)
    if args.action == "environment":
        FINAL.mkdir(parents=True, exist_ok=True)
        with (FINAL/"environment.json").open("x") as f:
            f.write(scrub(json.dumps(environment(), indent=2)))
        return
    recorded = json.loads((FINAL/"environment.json").read_text())
    run.require(hashes() == recorded["binaries_sha256"], "the binaries changed")
    if args.action == "fsync":
        fsync_probe(args.name)
    elif args.action == "run":
        for exp in args.experiments:
            experiment(exp)
    elif args.action == "repeat":
        repeat(args.experiment, args.points)
    else:
        print("binaries unchanged")


if __name__ == "__main__":
    main()
