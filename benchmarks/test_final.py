import json
import unittest

import final
import report


def trial(ops, mhz=3000, throttle=0):
    return {"ops": ops, "health": {"mhz": mhz, "throttle_ms": throttle}}


class Final(unittest.TestCase):
    def test_personal_data_is_removed_and_nothing_else(self):
        raw = json.dumps({"Host": "ada", "node": "ada", "Output": "/home/ada-l/src/db/benchmarks/x.json",
                          "Dir": "/home/ada-l/src/db", "Tool": "/home/ada-l/.cache/etcd", "Commit": "ada1"})
        self.assertEqual(json.loads(final.scrub(raw, "/home/ada-l/src/db", "/home/ada-l", "ada")), {
            "Host": "bench-host", "node": "bench-host", "Output": "benchmarks/x.json",
            "Dir": ".", "Tool": "~/.cache/etcd", "Commit": "ada1"})

    def test_processes_are_named_by_their_role(self):
        self.assertEqual(final.role(["/x/bin/panchd", "--config", "/x/node2.yaml"]), "node2")
        self.assertEqual(final.role(["etcd", "--name", "e1"]), "etcd-e1")
        self.assertIsNone(final.role(["etcd", "--version"]))


class Report(unittest.TestCase):
    def test_wide_spread(self):
        self.assertFalse(report.wide([trial(100), trial(110), trial(119)]))
        self.assertTrue(report.wide([trial(90), trial(100), trial(111)]))

    def test_throttled(self):
        slow = trial(100, mhz=2600)
        self.assertEqual(report.throttled([trial(100), slow, trial(100)]), [slow])
        hot = trial(100, throttle=101)
        self.assertEqual(report.throttled([trial(100), trial(100, throttle=100), hot]), [hot])
        self.assertEqual(report.throttled([trial(100, mhz=None)]*3), [])

    def test_reason_names_heat_before_a_low_clock(self):
        self.assertEqual(report.reason([trial(100), trial(100, mhz=2600), trial(100)]), "low clock without heat, 1 of 3 trials")
        self.assertEqual(report.reason([trial(100), trial(100, throttle=500), trial(130)]), "heat, 1 of 3 trials; spread 30%")
        self.assertEqual(report.reason([trial(100)]*3), "none")

    def test_repeats_are_never_picked_by_their_result(self):
        first, again = [trial(1), trial(2), trial(3)], [trial(4), trial(4), trial(4)]
        self.assertEqual(report.choose(first), (first, "†"))
        self.assertEqual(report.choose(first, again), (first+again, "¶"))
        hot = [trial(4, throttle=500), trial(4), trial(4)]
        steady = [trial(1), trial(1), trial(1)]
        self.assertEqual(report.choose(hot, steady), (steady, "§"))
        # The repeat replaces a throttled first pass even if it is worse and wide.
        self.assertEqual(report.choose(hot, first), (first, "§†"))
        self.assertEqual(report.choose(hot, hot)[1], "‡")
        self.assertEqual(len(report.choose(hot, hot)[0]), 6)

    def test_times_keep_nanoseconds(self):
        self.assertEqual(report.ns("1970-01-01T05:30:01.000000007+05:30"), 1_000_000_007)
        self.assertEqual(report.ns("1970-01-01T00:00:02Z"), 2_000_000_000)

    def test_window_has_one_sample_more_on_each_side(self):
        samples = [{"t": t} for t in range(10)]
        self.assertEqual([s["t"] for s in report.window(samples, 3, 5)], [2, 3, 4, 5, 6])
        self.assertEqual(report.window(samples, 20, 30), [])

    def test_label_names_the_new_and_the_old_commit(self):
        self.assertEqual(report.commit_label("0123456789"), "commit 0123456")
        for old, new in report.REWRITTEN.items():
            self.assertEqual(report.commit_label(old), f"commit {new[:7]} ({old[:7]} in the raw files)")

    def test_cell_shows_median_and_range(self):
        self.assertEqual(report.cell([3.14159, 1000, 0.01234]), "3.14 (0.0123 to 1,000)")
        self.assertEqual(report.cell([None]), "n/a")

    def test_document_gets_its_tables(self):
        text = "a\n<!-- table x -->\nold\n<!-- end -->\nb"
        self.assertEqual(report.insert(text, {"x": "new"}), "a\n<!-- table x -->\nnew\n<!-- end -->\nb")
        with self.assertRaises(ValueError):
            report.insert(text, {})


if __name__ == "__main__":
    unittest.main()
