import itertools
import json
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
            run.separate(Path("unused"), "group")
        self.assertEqual(set(seen), set(run.GROUPS))
        self.assertIn(1, seen)  # group commit off
        self.assertEqual({c.kwargs["clients"] for c in load.call_args_list}, {64})
        self.assertEqual([c.kwargs["group_commit_events"] for c in record.call_args_list], seen)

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
            self.assertEqual(plot.series(d)["p95 successful latency (us)"]["test"], 40)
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
