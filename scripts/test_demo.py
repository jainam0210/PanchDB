import runpy
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

DEMO = Path(__file__).resolve().parent/"demo"
sys.path.insert(0, str(DEMO))
import common


class DemoChecks(unittest.TestCase):
    def test_replication_waits_for_all_appliers(self):
        cluster = Mock(ids=[1, 2, 3])
        views = {i: {"role": "ROLE_FOLLOWER", "header": {"term": "2", "appliedIndex": "4"},
                     "commitIndex": "4", "lastLogIndex": "4"} for i in cluster.ids}
        views[2]["role"] = "ROLE_LEADER"
        views[3]["header"]["appliedIndex"] = "3"
        cluster.status.return_value = views
        with patch.object(common, "wait_for", side_effect=lambda _, check, t: check() or
                          self.fail("not converged")), patch.object(common, "probe") as probe:
            with self.assertRaisesRegex(AssertionError, "not converged"):
                common.converge(cluster, {"k": "v"})
            probe.assert_not_called()
            views[3]["header"]["appliedIndex"] = "4"
            common.converge(cluster, {"k": "v"})
            self.assertEqual(probe.call_count, 3)

    def test_partition_heals_on_failed_assertion(self):
        c = Mock(ids=[1, 2, 3], prefix="test-")
        c.leader.side_effect = [1, 2]
        c.status.return_value = {1: {"header": {"term": "1"}}}
        with patch.object(common, "start", return_value=c), patch.object(common, "converge"), \
                patch.object(common, "probe", side_effect=["7", None, RuntimeError("minority")]):
            with self.assertRaisesRegex(RuntimeError, "minority"):
                runpy.run_path(str(DEMO/"4.py"))
            c.ctl.assert_called_with("fault", "clear")

    def test_restart_on_failure(self):
        c = Mock(ids=[1, 2, 3])
        c.status.return_value = {}
        with self.assertRaisesRegex(RuntimeError, "write failed"):
            with common.stopped(c, 2):
                raise RuntimeError("write failed")
        c.start.assert_called_once_with(2)
