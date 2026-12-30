import unittest

from evaluate import capture, check_budget
from profile_lab import percentiles, trial, union


class Accounting(unittest.TestCase):
    def setUp(self):
        self.case = {"observed": {"exit_B": 7}, "reads": [[0, 5], [8, 1]],
                     "ranges": [[0, 7, 1, 2, 3, 4, 1], [4, 4, 1, 2, 3, 6, 0]],
                     "expected": [2, 11, 8]}

    def test_payload(self):
        row = trial(self.case, 9)
        self.assertEqual(row["outside_reads_B"], 3)
        self.assertEqual(row["duplicate_B"], 3)
        self.assertEqual(row["after_exit_B"], 4)
        self.assertEqual(row["distinct_requested_B"], 6)

    def test_missing_get(self):
        self.case["ranges"].pop()
        with self.assertRaises(ValueError):
            trial(self.case, 9)

    def test_inconsistent_exit(self):
        self.case["observed"]["exit_B"] = 12
        with self.assertRaises(ValueError):
            trial(self.case, 9)

    def test_past_end(self):
        with self.assertRaises(ValueError):
            union([(2, 2)], 3)

    def test_latency(self):
        self.assertEqual(percentiles(range(1000, 21000, 1000)), [10.5, 19])

    def test_missing_workload(self):
        with self.assertRaises(ValueError):
            check_budget({}, {"reader": {}}, {})

    def test_overspend(self):
        with self.assertRaisesRegex(ValueError, "outside"):
            check_budget({"reader": {"fetched_B": 2}}, {"reader": {"fetched_B": 1}}, {})

    def test_reference(self):
        data = capture()
        for name in ("verified", "verified2"):
            row = data["trials"][name]
            self.assertEqual(row["app"]["seek_s"], 80)
            self.assertEqual(row["idle_B"], 0)
            self.assertLess(row["payload_B"], data["size_B"])


    def test_undercount(self):
        row = {"fetched_B": 1, "range_GETs": 1, "cache_peak_B": 1}
        with self.assertRaisesRegex(ValueError, "incomplete cold reads"):
            check_budget({"x": row}, {"x": row}, {"x": {"distinct_requested_B": 2}})
