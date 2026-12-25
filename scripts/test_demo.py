import contextlib
import io
import re
import runpy
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

DEMO = Path(__file__).resolve().parent/"demo"
sys.path.insert(0, str(DEMO))
import common


def cluster(**kwargs):
    return Mock(ids=[1, 2, 3], prefix="test-", mode="native", **kwargs)


def run(script, c, **patches):
    """Run a demo against a mocked cluster. Returns its output and exit code."""
    out, code = io.StringIO(), 0
    with contextlib.ExitStack() as stack:
        stack.enter_context(contextlib.redirect_stdout(out))
        for name, value in {"start": Mock(return_value=c), "converge": Mock(return_value=9), **patches}.items():
            stack.enter_context(patch.object(common, name, value))
        try:
            runpy.run_path(str(DEMO/script))
        except SystemExit as e:
            code = e.code
    return out.getvalue(), code


class Narration(unittest.TestCase):
    def tell(self, body, tty=False):
        out = io.StringIO()
        out.isatty = lambda: tty
        code = 0
        with contextlib.redirect_stdout(out), patch.object(common, "start", return_value=cluster()):
            try:
                with common.demo(1, "Title", "What it shows.", "What it showed.") as d:
                    body(d)
            except SystemExit as e:
                code = e.code
        return out.getvalue(), code

    def good(self, d):
        with d.step("First", command="do it", expected="this") as s:
            s.observed("that")

    def test_a_demo_explains_every_step(self):
        text, code = self.tell(self.good)
        self.assertEqual(code, 0)
        order = ["Demo 1: Title", "This demo shows: What it shows.", "Step 1: First", "Command:  do it",
                 "Expected: this", "Observed: that", "Conclusion: What it showed.", "Result: PASS"]
        places = [text.find(part) for part in order]
        self.assertNotIn(-1, places, text)
        self.assertEqual(places, sorted(places))

    def test_a_failure_says_what_was_seen_and_fails(self):
        def bad(d):
            self.good(d)
            with d.step("Second", fault="break it", expected="this"):
                raise RuntimeError("something else")
        text, code = self.tell(bad)
        self.assertEqual(code, 1)
        for part in ("Fault:    break it", "Observed: something else", "step 2 failed", "Result: FAIL"):
            self.assertIn(part, text)
        self.assertNotIn("PASS", text)

    def test_a_step_without_a_result_fails(self):
        def silent(d):
            with d.step("First", expected="this"):
                pass
        self.assertEqual(self.tell(silent)[1], 1)

    def test_colour_only_on_a_terminal(self):
        self.assertNotIn("\033", self.tell(self.good)[0])
        with patch.dict("os.environ"):
            common.os.environ.pop("NO_COLOR", None)
            self.assertIn("\033", self.tell(self.good, tty=True)[0])

    def test_every_demo_is_told(self):
        for n in range(1, 9):
            with patch.object(common, "demo", side_effect=SystemExit) as told, self.assertRaises(SystemExit):
                runpy.run_path(str(DEMO/f"{n}.py"))
            number, _, shows, conclusion = told.call_args.args
            self.assertEqual(number, n)
            self.assertIn(len(re.findall(r"\.(?= |$)", shows)), (1, 2), f"demo {n} must say in one or two sentences what it shows")
            self.assertLessEqual(len("Conclusion: "+conclusion), 96, f"the conclusion of demo {n} is longer than one line")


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

    def partition(self, **answers):
        """Run demo 4. Node 1 leads and is isolated, then node 2 leads."""
        c = cluster()
        c.leader.side_effect = lambda ids=None, after=0: 2 if ids else 1
        c.status.side_effect = lambda ids=None: {i: {"header": {"term": "5" if i == 1 else "6"}} for i in ids or c.ids}
        c.ctl.return_value.stdout = "OK\n"
        told = {"reserve": "7", "refuse-read": "refused, because of a test", "refuse-write": "not confirmed in a test",
                "get": "after", "stale": "before", **answers}

        def probe(node, op, *_):
            if isinstance(told[op], Exception):
                raise told[op]
            return told[op]
        return c, *run("4.py", c, probe=probe)

    def test_partition_shows_the_refusal_and_the_majority(self):
        c, text, code = self.partition()
        self.assertEqual(code, 0, text)
        read = text.index("Observed: refused, because of a test")
        write = text.index("Observed: OK, and node 2 now returns \"after\"")
        self.assertLess(read, write)
        self.assertIn("Observed: node 2 leads in term 6", text)

    def test_partition_heals_on_failed_assertion(self):
        for op in ("refuse-read", "refuse-write"):
            c, text, code = self.partition(**{op: RuntimeError("the node did not refuse")})
            self.assertEqual(code, 1)
            self.assertIn("Observed: the node did not refuse", text)
            self.assertIn("Result: FAIL", text)
            c.ctl.assert_called_with("fault", "clear")

    def snapshot(self, installed):
        """Run demo 7. Node 2 leads, and node 1 misses the writes."""
        c = cluster(dir=common.ROOT/".data/test")
        c.leader.return_value = 2
        def status(ids=None):
            if c.stop.called and not c.start.called and ids == [1]:
                return {}
            view = {"lastLogIndex": "50", "commitIndex": "4711", "logBytes": "9000000"}
            if c.start.called or any(a.args[0] == "snapshot" for a in c.ctl.call_args_list):
                view.update(snapshotIndex="4711", logBytes="2000000")
            return {i: view for i in ids or c.ids}
        c.status.side_effect = status

        def wait_for(what, check, timeout=0):
            result = check()
            if not result:
                raise TimeoutError(f"waiting for {what}")
            return result
        page = f"panchdb_snapshots_installed_total {installed}\n".encode()
        return run("7.py", c, load=Mock(), fetch=Mock(return_value=page), wait_for=wait_for,
                   start_command=Mock(return_value="start it"))

    def test_catch_up_shows_the_snapshot(self):
        text, code = self.snapshot(installed=1)
        self.assertEqual(code, 0, text)
        self.assertIn("snapshot index 4711", text)
        self.assertIn("node 1 received 1 snapshot from the leader", " ".join(text.split()))

    def test_catch_up_without_a_snapshot_fails(self):
        text, code = self.snapshot(installed=0)
        self.assertEqual(code, 1)
        self.assertIn("Observed: waiting for a received snapshot", text)

    def test_restart_on_failure(self):
        c = Mock(ids=[1, 2, 3])
        with self.assertRaisesRegex(RuntimeError, "write failed"):
            with common.restarting(c, 2):
                raise RuntimeError("write failed")
        c.start.assert_called_once_with(2)
