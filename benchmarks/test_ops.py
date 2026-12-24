import itertools
import json
import tempfile
import unittest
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
