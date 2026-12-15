import unittest
from run import validate, comparable, plan, ARMS


class Matrix(unittest.TestCase):
    def setUp(self):
        self.record = dict(arm="postgres", suite="ycsb", workload="A", status="passed",
                           clients=1, records=1000, rep=1, seed=42, profile="durable", engine_sha="abc",
                           completed=100, planned=100, errors=0, verified=True, qps=10,
                           warmup_trace="456", trace="123", checksum="verified")

    def test_invalid_cell(self):
        validate(self.record)
        for k, v in (("completed", 0), ("errors", 1), ("verified", False), ("qps", 0),
                     ("status", "unsupported"), ("profile","fast"), ("qps", float("inf"))):
            with self.subTest(k=k):
                with self.assertRaises(ValueError):
                    validate(dict(self.record, **{k: v}))

    def test_comparison(self):
        arms = [dict(self.record, arm=a) for a in ARMS]
        self.assertTrue(comparable(arms, ARMS))
        self.assertFalse(comparable(arms[:-1], ARMS))
        self.assertFalse(comparable(arms + arms[:1], ARMS))
        for k in ("engine_sha", "trace", "warmup_trace", "seed", "profile", "checksum", "workload", "clients"):
            self.assertFalse(comparable(arms[1:] + [dict(arms[0], **{k: "wrong"})], ARMS))

    def test_plan(self):
        cells = list(plan("full", ["ycsb"], ARMS))
        self.assertEqual(len(cells), 3*7*3*6*6)
        self.assertEqual(len(set(cells)), len(cells))
        self.assertNotEqual(cells[0].arm, cells[6].arm)

    def test_missing_provenance(self):
        for field in ("engine_sha", "clients", "arm", "workload", "seed", "records"):
            with self.subTest(field=field):
                rows = [dict(self.record, arm=a) for a in ARMS]
                for row in rows:
                    del row[field]
                self.assertFalse(comparable(rows, ARMS))

    def test_reject_write_without_readback(self):
        for suite, workload in (("sql", "update"), ("sql","mixed_rw")):
            row = dict(self.record, suite=suite, workload=workload, trace=None)
            with self.assertRaises(ValueError):
                validate(row)
