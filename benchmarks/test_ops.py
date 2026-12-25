import itertools
import json
import sys
import tempfile
import unittest
from contextlib import contextmanager
from unittest.mock import Mock, patch
import xml.etree.ElementTree as xml
from pathlib import Path

import plot
import run


class Experiments(unittest.TestCase):
    def test_matrix(self):
        rows = list(run.matrix())
        full = set(itertools.product([3], run.MIXES, run.CLIENTS, run.SIZES, run.TRIALS))
        subset = set(itertools.product([1, 5], run.MIXES, [1, 16], [1024], run.TRIALS))
        self.assertEqual(set(rows), full | subset)
        self.assertEqual(len(rows), len(full | subset))

    def test_data_in_memory_is_refused(self):
        with patch.object(run.subprocess, "check_output", return_value="tmpfs\n"):
            with self.assertRaisesRegex(RuntimeError, "not durable"):
                run.filesystem("/somewhere")
        self.assertTrue(run.filesystem(run.ROOT))

    def test_group_commit_varies_only_its_limit(self):
        seen = []

        @contextmanager
        def fresh(**settings):
            seen.append(settings["group_commit"])
            yield Mock(ids=[1, 2, 3], leader=Mock(return_value=1))
        counts = iter(range(1000))
        with patch.object(run, "fresh", fresh), patch.object(run, "run") as load, \
                patch.object(run, "metric", side_effect=lambda *_: next(counts)), \
                patch.object(run, "record") as record:
            load.side_effect = lambda *_, warmed, **__: warmed()
            run.separate(Path("unused"), "group")
        self.assertEqual(set(seen), set(run.GROUPS))
        self.assertIn(1, seen)  # group commit off
        self.assertEqual({c.kwargs["clients"] for c in load.call_args_list}, {64})
        self.assertEqual([c.kwargs["group_commit_events"] for c in record.call_args_list], seen)

    def test_group_commit_warms_up_in_the_same_process(self):
        c = Mock(ids=[1, 2, 3], leader=Mock(return_value=1))
        with patch.object(run, "fresh") as fresh, patch.object(run, "run") as load, \
                patch.object(run, "metric", side_effect=itertools.count()), \
                patch.object(run, "record") as record:
            fresh.return_value.__enter__.return_value = c
            load.side_effect = lambda *_, warmed, **__: warmed()
            run.separate(Path("unused"), "group")
        self.assertEqual(load.call_count, len(run.GROUPS)*len(run.TRIALS))
        for call in load.call_args_list:
            self.assertNotIn("warmup", call.kwargs)  # so it has the usual one
        for call in record.call_args_list:
            self.assertGreater(call.kwargs["after"]["count"], call.kwargs["before"]["count"])

    def test_warmed_is_called_between_warmup_and_result(self):
        for line, code, ok in ((run.WARMUP_DONE, 0, True), ("something else", 0, False),
                               (run.WARMUP_DONE, 1, False)):
            script = f"import sys, pathlib; print({line!r}, flush=True); " \
                     f"pathlib.Path(sys.argv[1]).write_text('{{}}'); sys.exit({code})"
            with tempfile.TemporaryDirectory() as d:
                cmd = [sys.executable, "-c", script, str(Path(d)/"x.json")]
                called = []
                with patch.object(run, "command", return_value=cmd):
                    if ok:
                        run.run(Path(d), "x", warmed=lambda: called.append(1))
                        self.assertEqual(called, [1])
                    else:
                        with self.assertRaises(RuntimeError):
                            run.run(Path(d), "x", warmed=lambda: called.append(1))

    def test_comparison_alternates_on_fresh_clusters(self):
        order, clusters = [], []

        @contextmanager
        def cluster(etcd):
            clusters.append(etcd)
            yield Mock(etcd=etcd)

        def load(_, name, c, trial, mix, etcd):
            self.assertEqual(c.etcd, etcd)
            order.append((mix, trial, etcd))
        with patch.object(run, "comparison_cluster", cluster), patch.object(run, "run", load):
            run.compare(Path("unused"))
        self.assertEqual(clusters, [etcd for *_, etcd in order])  # one for each trial
        pairs = list(zip(order[::2], order[1::2]))
        self.assertEqual([a[:2] for a, _ in pairs], list(itertools.product(run.MIXES, run.TRIALS)))
        for a, b in pairs:
            self.assertEqual((a[:2], a[2]), (b[:2], not b[2]))
        first = [a[2] for a, _ in pairs]
        self.assertEqual(first.count(True), first.count(False))

    def test_only_the_pinned_etcd_is_compared(self):
        def version(v):
            return patch.object(run.subprocess, "check_output",
                                return_value=f"etcd Version: {v}\nGit SHA: x\nGo Version: go1\n")
        with version("3.6.5"):
            self.assertIn("3.6.5", run.etcd_version())
        for other in ("3.6.6", "3.6.50", "3.5.5"):
            with version(other), self.assertRaisesRegex(RuntimeError, other):
                run.etcd_version()

    def test_every_report_states_its_limits(self):
        for text in ("closed-loop", "warm page cache", "one laptop"):
            self.assertIn(text, run.LIMIT)
            self.assertIn(text, (run.ROOT/"benchmarks/README.md").read_text())
        source = (run.ROOT/"benchmarks/load/load.go").read_text()
        self.assertIn(json.dumps(run.LIMIT), source)
        self.assertIn(json.dumps(run.WARMUP_DONE), source)

    def test_reads_and_writes_are_plotted_apart(self):
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            run.record(d, "manifest", commit="test", limitation=run.LIMIT)
            run.record(d, "test", Successful=4, Failed=0, Uncertain=0, ElapsedNS=1000,
                       LatencyUS={"put/successful": {"900": 2}, "get/successful": {"10": 2}})
            data = plot.series(d)
            for p in (50, 95, 99):
                self.assertEqual(data[f"p{p} successful put latency (us)"]["test"], 900)
                self.assertEqual(data[f"p{p} successful get latency (us)"]["test"], 10)
                self.assertNotIn(f"p{p} successful latency (us)", data)
            plot.render(d, d/"out")
            for p in (d/"out").glob("*.svg"):
                shown = [t.text for t in xml.parse(p).iter("{http://www.w3.org/2000/svg}text")]
                self.assertIn(run.LIMIT, " ".join(shown))
                self.assertLess(max(map(len, shown)), 140)

    def test_result_is_read_from_where_it_was_written(self):
        def load(cmd, **_):
            Path(cmd[cmd.index("--out")+1]).write_text('{"Successful": 7}')
        for etcd in (False, True):
            with tempfile.TemporaryDirectory() as d, patch.object(run.subprocess, "run", load):
                c = Mock(ids=[1, 2, 3], dir=Path(d))
                self.assertEqual(run.run(Path(d), "x", c, 1, etcd=etcd), {"Successful": 7})

    def test_snapshot_names_its_follower(self):
        # Without a node ID, panchctl asks for the leader, and only the endpoint
        # of the follower is given.
        with tempfile.TemporaryDirectory() as d:
            state = {"snapshotIndex": 0, "logBytes": 100}
            c = Mock(ids=[1, 2, 3], dir=Path(d), leader=Mock(return_value=1))
            c.status.side_effect = lambda ids=None: {
                i: dict(state, commitIndex=9, header={"appliedIndex": 9}) for i in ids or c.ids}
            c.ctl.side_effect = lambda *args, **kw: state.update(snapshotIndex=9, logBytes=1)

            @contextmanager
            def fresh(**settings):
                state.update(snapshotIndex=0, logBytes=100)
                yield c
            with patch.object(run, "fresh", fresh), patch.object(run, "run"), patch.object(run, "record"):
                run.storage(Path(d), "compaction")
            self.assertTrue(c.ctl.call_args_list)
            for call in c.ctl.call_args_list:
                self.assertEqual((call.args, call.kwargs["ids"]), (("snapshot", 2), [2]))

    def test_plot(self):
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            run.record(d, "manifest", commit="test", limitation=run.LIMIT)
            run.record(d, "test", Successful=2, Failed=0, Uncertain=1, ElapsedNS=1000,
                       LatencyUS={"put/successful": {"10": 1, "40": 1},
                                  "put/uncertain": {"100": 1}})
            run.record(d, "test-events", kill_ns=3, detected_ns=4, elected_ns=5,
                       first_write_ns=6, uncertain=1)
            run.record(d, "test-frames", before={"sum": 1, "count": 1},
                       after={"sum": 5, "count": 3})
            run.record(d, "test-storage", before={"disk": 1, "log": 1},
                       after={"disk": 1, "log": 1}, ready_ns=2, recovery_s=1)
            self.assertEqual(plot.series(d)["p95 successful put latency (us)"]["test"], 40)
            plot.render(d, d/"out")
            for p in (d/"out").glob("*.svg"):
                xml.parse(p)
                self.assertIn(run.LIMIT, p.read_text())
            path = d/"test.json"
            raw = json.loads(path.read_text())
            raw["Successful"] += 1
            path.write_text(json.dumps(raw))
            with self.assertRaises(ValueError):
                plot.series(d)
