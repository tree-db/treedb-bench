import unittest

from guard import ROWS, compare, measurements, parse


class Guard(unittest.TestCase):
    def setUp(self):
        self.rows = [f"case{i}\t0\t{int(i == 1)}" for i in range(229)]

    def cases(self):
        return parse(["test\tpsql_exit\texact", *self.rows])

    def test_lost_case(self):
        baseline = self.cases()
        self.rows[1] = "case1\t0\t0"
        self.rows[2] = "case2\t0\t1"
        with self.assertRaises(ValueError):
            compare(baseline, self.cases())

    def test_reordered_schedule(self):
        baseline = self.cases()
        self.rows[0], self.rows[1] = self.rows[1], self.rows[0]
        with self.assertRaisesRegex(ValueError, "schedule changed"):
            compare(baseline, self.cases())

    def test_missing(self):
        self.rows.pop()
        with self.assertRaises(ValueError):
            self.cases()

    def test_duplicate(self):
        self.rows[2] = self.rows[1]
        with self.assertRaises(ValueError):
            self.cases()

    def test_error(self):
        self.rows[3] = "case3\t124\t0"
        with self.assertRaises(ValueError):
            self.cases()

    def test_gain(self):
        baseline = self.cases()
        self.rows[2] = "case2\t0\t1"
        self.assertEqual(compare(baseline, self.cases()), ["case2"])

    def test_complete_metrics(self):
        lines = [f"{row}-1 10 1.25 ns/op 2 B/op 0 allocs/op 0.5 observed_ratio" for row in ROWS]
        self.assertEqual(len(measurements(lines)), 14)
        for bad in (lines[:-1], lines + lines[:1], [line.replace("1.25", "NaN") for line in lines]):
            with self.assertRaises(ValueError):
                measurements(bad)
