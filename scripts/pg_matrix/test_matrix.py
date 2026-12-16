import unittest
from run import validate, comparable, plan, ARMS


class Matrix(unittest.TestCase):
    def setUp(self):
        self.record = dict(arm="postgres", suite="ycsb", workload="A", status="passed",
                           clients=1, records=1000, rep=1, seed=42, profile="durable", engine_sha="abc",
                           completed=100, planned=100, errors=0, verified=True, qps=10,
                           warmup_trace="456", trace="123", checksum="verified")

    def test_artifact_identity(self):
        from hashlib import sha256
        from pathlib import Path
        import tempfile
        import run

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files = ["bin/server", "extension/helper.so"]
            for name in files:
                (root / name).parent.mkdir()
                (root / name).write_bytes(b"known")
            stamp = root / "stamp"
            digest = sha256(b"known").hexdigest()
            stamp.write_text("".join(f"{digest}  {name}\n" for name in files))
            self.assertEqual(run.check_artifacts(root, stamp, files), dict.fromkeys(files, digest))
            with self.assertRaises(ValueError):
                run.check_artifacts(root, stamp, files[:1])
            (root / files[1]).write_bytes(b"replaced")
            with self.assertRaises(ValueError):
                run.check_artifacts(root, stamp, files)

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

    def test_document_type_casts(self):
        from run import document_plan
        sql = "select id,bucket,payload from pgwire_t where id>=$1 and id<$2 order by id"
        fn = document_plan(lambda *_: (sql, 2))
        self.assertEqual(fn("pgwire_t", "range8"),
                         ("select id::bigint,bucket::bigint,payload::bytea from pgwire_t where id>=$1 and id<$2 order by id", 2))
        with self.assertRaises(ValueError):
            document_plan(lambda *_: ("select * from t", 0))("t", "point")

    def test_mixed_writer_count(self):
        from run import sql_operations
        self.assertEqual(sql_operations("mixed_rw", 4, 50), 175)
        self.assertEqual(sql_operations("mixed_rw", 8, 5), 45)
        self.assertEqual(sql_operations("update", 4, 50), 200)

    def test_complete_coverage(self):
        from run import groups
        rows = [dict(self.record, arm=a) for a in ARMS]
        self.assertTrue(list(groups(rows))[0]["comparable"])
        self.assertFalse(list(groups(rows[1:]))[0]["comparable"])

    def test_quantiles(self):
        from run import percentiles
        self.assertEqual(percentiles(range(100,0,-1)), {"50":50,"95":95,"99":99})
