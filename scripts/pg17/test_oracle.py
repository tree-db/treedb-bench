import unittest

from oracle import Case, cases, compare, evaluate, freeze, summary


class Oracle(unittest.TestCase):
    def setUp(self):
        self.base = dict(rows=[[1], [2], [1]], types=[23], affected=3, state="IDLE", error=None)

    def test_wrong_equal_length_and_multiplicity(self):
        for rows in ([[1], [2], [3]], [[1], [2], [2]], [[1], [2]]):
            self.assertEqual(compare(self.base, dict(self.base, rows=rows), False), ["rows"])

    def test_value_types(self):
        for left, right in ((None, ""), ("1", 1), (True, 1), (b"A", "41"), ([], {})):
            self.assertNotEqual(freeze(left), freeze(right))

    def test_metadata(self):
        for field, value in (("state", "INERROR"), ("error", "23505"), ("types", [20]), ("affected", 2)):
            self.assertEqual(compare(self.base, dict(self.base, **{field: value})), [field])

    def test_wrong_error(self):
        self.assertEqual(compare(dict(self.base, error="22000"), dict(self.base, error="22P02")), ["error"])

    def test_only_explicit_unordered(self):
        alt = dict(self.base, rows=[[2], [1], [1]])
        self.assertEqual(compare(self.base, alt), ["rows"])
        self.assertEqual(compare(self.base, alt, False), [])
        self.assertEqual(compare(self.base, self.base), [])

    def test_no_false_green(self):
        for status in ("cascade", "unsupported", "setup", "timeout", "mismatch", "invalid-control"):
            self.assertFalse(summary([{"status": "match"}, {"status": status}])["passed"])
        self.assertFalse(summary([])["passed"])
        self.assertTrue(summary([{"status": "match"}])["passed"])

    def test_diagnostic_categories(self):
        case = Case("fixture", "SELECT 1")
        for sqlstate, status in [("0A000", "unsupported"), ("57014", "timeout"), ("XX000", "mismatch")]:
            result = evaluate(case, self.base, dict(self.base, error=sqlstate))
            self.assertEqual(result["status"], status)
        wrong = dict(self.base, error="42P01")
        self.assertEqual(evaluate(case, wrong, wrong)["status"], "invalid-control")

    def test_catalog(self):
        names = [case.name for group in cases().values() for case in group]
        self.assertEqual(len(names), len(set(names)))
        self.assertGreater(len(names), 25)
