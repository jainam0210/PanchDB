import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cluster import Cluster, wait_for


class TestCluster(unittest.TestCase):
    def test_reset_cancel(self):
        for mode in ("native", "compose"):
            c = Cluster(mode=mode)
            with patch("builtins.input", return_value="n"), patch.object(c, "down") as down:
                with self.assertRaisesRegex(RuntimeError, "cancelled"):
                    c.reset()
                down.assert_not_called()

    def test_process_lifetime(self):
        with tempfile.TemporaryDirectory() as d:
            c = Cluster(directory=Path(d))
            c.launch("test", ["sleep", "60"])
            self.assertTrue(c.running("test"))
            c.terminate("test")
            self.assertFalse(c.running("test"))

    def test_deadline(self):
        with self.assertRaises(TimeoutError):
            wait_for("impossible", lambda: False, timeout=0)

    def test_unreachable_needs_an_error_row(self):
        c = Cluster()
        with patch.object(c, "ctl") as ctl:
            for text in ("", "[]", '[{"endpoint":"127.0.0.1:8002","error":"unavailable"}]'):
                ctl.return_value.stdout = text
                ctl.return_value.returncode = 5
                with self.assertRaises((RuntimeError, ValueError)):
                    c.status([1])
            ctl.return_value.stdout = '[{"endpoint":"127.0.0.1:8001","error":"unavailable"}]'
            self.assertEqual(c.status([1]), {})

    def test_leader_uses_role_and_term(self):
        c = Cluster()
        with patch.object(c, "ctl") as ctl:
            ctl.return_value.stdout = """[
              {"endpoint":"127.0.0.1:8002","status":{"role":"ROLE_LEADER",
                "header":{"nodeId":"2","term":"11"}}},
              {"endpoint":"127.0.0.1:8003","status":{"role":"ROLE_FOLLOWER",
                "header":{"nodeId":"3","term":"11","leaderHint":"3"}}}
            ]"""
            self.assertEqual(c.leader([2, 3], after=10), 2)

    def test_confirmed_reset_scopes_deletion(self):
        with tempfile.TemporaryDirectory() as d:
            sentinel = Path(d)/"other"
            sentinel.touch()
            c = Cluster(directory=Path(d)/"native-3")
            c.dir.mkdir()
            with patch("builtins.input", return_value="RESET"):
                c.reset()
            self.assertTrue(sentinel.exists())
            self.assertFalse(c.dir.exists())
        c = Cluster(5, "compose")
        with patch("builtins.input", return_value="RESET"), patch("subprocess.run") as run:
            c.reset()
            self.assertEqual(run.call_args.args[0], ["docker", "volume", "rm"] +
                             [f"panchdb5_data{i}" for i in range(1, 6)])
