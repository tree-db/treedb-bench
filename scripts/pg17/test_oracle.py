import unittest
from unittest.mock import MagicMock, patch
import sys

from oracle import Case, cases, compare, evaluate, freeze, session, summary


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

    def test_timeout_skips_cleanup_sql(self):
        driver = MagicMock()
        conn = driver.connect.return_value.__enter__.return_value
        conn.info.server_version = 170005
        conn.closed = False
        conn.close.side_effect = lambda: setattr(conn, "closed", True)
        conn.execute.side_effect = [None, None, TimeoutError("no response")]
        with patch.dict(sys.modules, psycopg=driver):
            with self.assertRaises(TimeoutError):
                session("private", [], {"versions": {}}, "reference")
        conn.close.assert_called_once_with()
        self.assertEqual(conn.execute.call_count, 3)

    def test_catalog(self):
        names = [case.name for group in cases().values() for case in group]
        self.assertEqual(len(names), len(set(names)))
        self.assertGreater(len(names), 25)

    def simulate(self, candidate, inject=False):
        import oracle
        statements = [Case("write", "INSERT INTO t VALUES (1)"), Case("order", "SELECT a FROM t")]
        report = {"results": []}
        with patch.object(oracle, "cases", return_value={"group": statements}), patch.object(
                oracle, "session", side_effect=[[self.base, self.base], candidate]):
            oracle.run(report, "ref", "candidate", inject)
        return report

    def test_zero_row_write_cascades(self):
        report = self.simulate([dict(self.base, affected=0), dict(self.base, rows=[])])
        self.assertEqual(report["counts"], {"mismatch": 1, "cascade": 1})

    def test_injection_preserves_missing_row(self):
        for rows in ([], [[]]):
            report = self.simulate([self.base, dict(self.base, rows=rows)], True)
            self.assertEqual(report["results"][-1]["candidate"]["rows"], rows)
            self.assertEqual(report["calibration"], "injection-failed")
            self.assertFalse(report["passed"])

    def test_cleanup_or_timeout_keeps_completed_observations(self):
        import oracle
        for failure, count in ((TimeoutError, 1), (RuntimeError, 2)):
            def partial(dsn, group, report, side, observed=None):
                if side == "reference":
                    return [self.base, self.base]
                observed.extend([dict(self.base, rows=[])] * count)
                raise failure("private")

            report = {"results": []}
            group = [Case("one", "SELECT 1"), Case("two", "SELECT 2")]
            with patch.object(oracle, "cases", return_value={"g": group}), patch.object(
                    oracle, "session", side_effect=partial):
                oracle.run(report, "ref", "candidate", False)
            self.assertEqual(report["counts"]["mismatch"], count)
            self.assertEqual(report["failures"][0]["side"], "candidate")
            self.assertFalse(report["passed"])
            self.assertNotIn("private", str(report))
