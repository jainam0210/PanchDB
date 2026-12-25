"""Run from a checkout with make build. Native process management uses Linux /proc."""
import argparse
import json
import os
import shutil
import signal
import subprocess
import time
from pathlib import Path
from urllib.request import urlopen

from topology import MON, ROOT, config, prometheus


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def wait_for(description, check, timeout=30):
    end = time.monotonic() + timeout
    last = None
    while True:
        try:
            result = check()
            if result:
                return result
        except (ConnectionError, TimeoutError, subprocess.TimeoutExpired, OSError) as e:
            last = e
        remaining = end - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"gave up after {timeout} s of waiting for {description}"
                               + (f", last error: {last}" if last else ""))
        time.sleep(min(.1, remaining))


def quiet(args, timeout):
    """Run a command, and show its output only if it fails."""
    name = " ".join(map(str, args))
    try:
        return subprocess.run(args, cwd=ROOT, check=True, timeout=timeout, text=True, errors="replace",
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT).stdout
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as e:
        out = e.stdout or ""
        print(out if isinstance(out, str) else out.decode(errors="replace"), flush=True)
        why = f"exit code {e.returncode}" if isinstance(e, subprocess.CalledProcessError) else f"no end after {timeout} s"
        raise RuntimeError(f"{name}: {why}") from None


def fetch(url):
    with urlopen(url, timeout=2) as r:
        return r.read()


def endpoint(i):
    return f"127.0.0.1:800{i}"


def identity(pid):
    # start time survives exec, and distinguishes a reused PID
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        # The main thread can be a zombie while others still end, for example in
        # an fsync. Until they have, the process keeps its ports and files.
        if fields[0] == "Z" and len(os.listdir(f"/proc/{pid}/task")) <= 1:
            return None
        return fields[19]
    except (FileNotFoundError, ProcessLookupError):
        return None


class Cancelled(RuntimeError):
    """The user did not confirm."""


class Cluster:
    def __init__(self, n=3, mode="native", directory=None, **settings):
        self.ids = list(range(1, n+1))
        self.mode = mode
        self.dir = directory or ROOT / ".data" / f"native-{n}"
        self.settings = settings
        self.children = {}
        file = "compose.yaml" if n == 3 else "compose-5.yaml"
        self.compose_cmd = ["docker", "compose", "-p", f"panchdb{n}", "-f", ROOT/file]

    def compose(self, *args):
        quiet([*self.compose_cmd, *args], 180)

    def ctl(self, *args, ids=None, timeout=5, codes=(0,)):
        endpoints = ",".join(map(endpoint, ids or self.ids))
        try:
            p = subprocess.run([ROOT/"bin/panchctl", "--endpoints", endpoints,
                                "--timeout", f"{timeout}s", *map(str, args)],
                               capture_output=True, text=True, timeout=timeout+2)
        except subprocess.TimeoutExpired:
            raise TimeoutError(f"{args[0]} exceeded its deadline") from None
        require(p.returncode in codes, f"panchctl {args[0]} ended with exit code {p.returncode}. {p.stderr.strip()}")
        return p

    def status(self, ids=None):
        p = self.ctl("status", "--output", "json", ids=ids, timeout=1, codes=(0, 1, 5))
        rows = json.loads(p.stdout)
        expected = {endpoint(i) for i in ids or self.ids}
        require(isinstance(rows, list) and len(rows) == len(expected)
                and {r["endpoint"] for r in rows} == expected,
                "expected exactly one status row per endpoint")
        views = {}
        for row in rows:
            if row.get("error"):
                continue
            s = row["status"]
            i = int(s["header"]["nodeId"])
            require(i in (ids or self.ids) and endpoint(i) == row["endpoint"]
                    and i not in views, "unexpected node or duplicate status")
            views[i] = s
        return views

    def leader(self, ids=None, after=0):
        ids = ids or self.ids

        def elected():
            views = self.status(ids)
            leaders = [i for i, s in views.items() if s["role"] == "ROLE_LEADER"]
            if len(views) == len(ids) and len(leaders) == 1:
                i = leaders[0]
                if int(views[i]["header"]["term"]) > after:
                    return i
        return wait_for(f"one leader among {ids} past term {after}", elected)

    def running(self, name):
        if name in self.children:
            self.children[name].poll()
        path = self.dir / f"{name}.pid"
        if path.exists():
            pid, start = json.loads(path.read_text())
            if pid > 1 and start and identity(pid) == start:
                return pid
        return None

    def launch(self, name, args, **env):
        if self.running(name):
            return
        with (self.dir / f"{name}.log").open("ab") as log:
            p = subprocess.Popen(args, cwd=ROOT, start_new_session=True,
                                 stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                 env={**os.environ, **env})
        self.children[name] = p
        (self.dir / f"{name}.pid").write_text(json.dumps([p.pid, identity(p.pid)]))

    def terminate(self, name, kill=False):
        pid = self.running(name)
        if pid:
            os.kill(pid, signal.SIGKILL if kill else signal.SIGTERM)
            wait_for(f"{name} exit", lambda: not self.running(name), 15)

    def start(self, i, initial=False):
        if self.mode == "compose":
            self.compose("start", f"node{i}")
            return
        name = f"node{i}"
        data = self.dir / name
        path = self.dir / f"{name}.yaml"
        if initial:
            path.write_text(config(len(self.ids), i, data, **self.settings))
        args = [ROOT/"bin/panchd", "--config", path]
        if initial:
            args.append("--init")
        self.launch(name, args)

    def stop(self, i, kill=False):
        if self.mode == "compose":
            self.compose("kill" if kill else "stop", f"node{i}")
        else:
            self.terminate(f"node{i}", kill)

    def up(self, monitor=False):
        if self.mode == "compose":
            profile = ["--profile", "monitoring"] if monitor else []
            self.compose(*profile, "up", "-d", "--wait", "--wait-timeout", "90")
        else:
            self.dir.mkdir(parents=True, exist_ok=True)
            initial = not any(self.dir.glob("node*.yaml"))
            for i in self.ids:
                self.start(i, initial=initial)
            if monitor:
                self.monitor()
        leader = self.leader()
        if self.mode == "native":
            require(all(self.running(f"node{i}") for i in self.ids),
                    f"native node exited, see logs in {self.dir}")
        return leader

    def monitor(self):
        path = self.dir / "prometheus.yaml"
        path.write_text(prometheus(len(self.ids), False))
        self.launch("prometheus", ["prometheus", f"--config.file={path}",
                                   "--web.listen-address=127.0.0.1:9090",
                                   f"--storage.tsdb.path={self.dir}/prometheus"])
        home = os.environ.get("GRAFANA_HOME", "/usr/share/grafana")
        self.launch("grafana", ["grafana", "server", "--homepath", home],
                    GF_PATHS_PROVISIONING=str(MON/"provisioning"),
                    GF_PATHS_DATA=str(self.dir/"grafana"),
                    GF_PATHS_LOGS=str(self.dir), GF_SERVER_HTTP_ADDR="127.0.0.1",
                    GF_AUTH_ANONYMOUS_ENABLED="true", GF_AUTH_ANONYMOUS_ORG_ROLE="Viewer",
                    GF_DASHBOARDS_MIN_REFRESH_INTERVAL="1s",
                    PROM_URL="http://127.0.0.1:9090", BOARD_PATH=str(MON/"boards"))
        for url in ("9090/-/ready", "3000/api/health"):
            wait_for(url, lambda: fetch("http://127.0.0.1:" + url))

    def down(self):
        if self.mode == "compose":
            self.compose("--profile", "monitoring", "down")
        else:
            for i in self.ids:
                self.stop(i)
            for name in ("grafana", "prometheus"):
                self.terminate(name)

    def reset(self):
        if self.mode == "compose":
            targets = [f"panchdb{len(self.ids)}_data{i}" for i in self.ids]
        else:
            require(not self.dir.is_symlink() and self.dir.resolve() == self.dir,
                    "refusing symlinked data directory")
            targets = [str(self.dir)]
        print("Will permanently delete", *targets, sep="\n")
        try:
            answer = input("Type RESET to delete the whole cluster: ")
        except (EOFError, KeyboardInterrupt):
            print()
            answer = ""
        if answer != "RESET":
            raise Cancelled("cancelled, nothing was deleted")
        self.down()
        if self.mode == "compose":
            quiet(["docker", "volume", "rm", *targets], 30)
        elif self.dir.exists():
            shutil.rmtree(self.dir)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["up", "down", "reset", "status"])
    parser.add_argument("--mode", choices=["compose", "native"], default="native")
    parser.add_argument("--nodes", choices=[3, 5], type=int, default=3)
    parser.add_argument("--monitoring", action="store_true")
    args = parser.parse_args(argv)
    cluster = Cluster(args.nodes, args.mode)
    if args.action == "up":
        print(f"Leader is node {cluster.up(args.monitoring)}", flush=True)
    elif args.action == "status":
        print(json.dumps(cluster.status(), indent=2))
        cluster.leader()
    elif args.action == "reset":
        try:
            cluster.reset()
        except Cancelled as e:
            print(e)
    else:
        cluster.down()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
