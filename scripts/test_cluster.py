import contextlib
import io
import platform
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import topology
from cluster import Cluster, main, wait_for


class TestCluster(unittest.TestCase):
    def test_reset_cancel(self):
        for mode in ("native", "compose"):
            c = Cluster(mode=mode)
            with patch("builtins.input", return_value="n"), patch.object(c, "down") as down:
                with self.assertRaisesRegex(RuntimeError, "cancelled"):
                    c.reset()
                down.assert_not_called()

    def test_cancelled_reset_prints_one_line(self):
        for answer in ("n", "", "reset", EOFError(), KeyboardInterrupt()):
            for mode in ("native", "compose"):
                out = io.StringIO()
                with patch("builtins.input", side_effect=[answer]), patch.object(Cluster, "down") as down, \
                        patch("shutil.rmtree") as rmtree, patch("subprocess.run") as run, contextlib.redirect_stdout(out):
                    self.assertEqual(main(["reset", "--mode", mode]), 0)  # else make adds an error line
                for call in (down, rmtree, run):
                    call.assert_not_called()
                self.assertEqual(out.getvalue().splitlines()[-1], "cancelled, nothing was deleted")

    def test_process_lifetime(self):
        with tempfile.TemporaryDirectory() as d:
            c = Cluster(directory=Path(d))
            c.launch("test", ["sleep", "60"])
            self.assertTrue(c.running("test"))
            c.terminate("test")
            self.assertFalse(c.running("test"))

    def test_dying_process_still_counts_as_running(self):
        # After kill -9 the main thread is a zombie while another one can still
        # finish an fsync. Until that ends, the process holds its ports and lock.
        # Here the main thread ends alone (exit, not exit_group).
        number = {"x86_64": 60, "aarch64": 93}[platform.machine()]
        code = ("import ctypes, threading, time; threading.Thread(target=time.sleep, args=(60,)).start(); "
                f"ctypes.CDLL(None).syscall({number}, 0)")
        with tempfile.TemporaryDirectory() as d:
            c = Cluster(directory=Path(d))
            c.launch("test", [sys.executable, "-c", code])
            pid = c.children["test"].pid
            wait_for("a zombie main thread", lambda: ") Z " in Path(f"/proc/{pid}/stat").read_text())
            try:
                self.assertTrue(c.running("test"))
            finally:
                c.children["test"].kill()
            wait_for("the end", lambda: not c.running("test"))
            c.children["test"].wait(timeout=10)

    def test_checked_in_files_are_generated(self):
        with tempfile.TemporaryDirectory() as d:
            for n in (3, 5):
                topology.generate(n, Path(d))
            files = [p.relative_to(d) for p in Path(d).rglob("*") if p.is_file()]
            self.assertEqual(len(files), 3 + 5 + 2 + 2)
            for name in files:
                self.assertEqual((topology.ROOT/name).read_text(), (Path(d)/name).read_text(),
                                 f"{name}: run python3 scripts/topology.py")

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
