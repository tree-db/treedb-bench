import json
from pathlib import Path
import unittest

import run


class ProbeTest(unittest.TestCase):
    def test_local_only(self):
        self.assertEqual(run.validate("postgresql://user@127.0.0.1:5555/db?sslmode=disable"), 5555)
        for target in ("db.example.com:5555/db", "127.0.0.1/db", "127.0.0.1:5555/db?host=remote"):
            with self.assertRaises(ValueError):
                run.validate("postgresql://" + target)

    def test_redact(self):
        exc = RuntimeError("postgresql://user:pw@example")
        exc.diag = type("Diag", (), {"message_primary": "secret password"})
        exc.pgcode = "XX000"
        self.assertEqual(run.diagnostics(exc), [{"exception": "RuntimeError", "sqlstate": "XX000"}])

    def test_deterministic_embedding(self):
        self.assertEqual(run.vector("MIRA!"), run.vector("mira"))
        self.assertAlmostEqual(sum(x*x for x in run.vector(run.FACT)), 1)

    def test_retained_failure(self):
        r = json.loads(Path(__file__).with_name("baseline.json").read_text())
        self.assertEqual(r["hindsight"], run.REVISION)
        ref = r["arms"]["REFERENCE"]
        self.assertEqual((ref["stage"], len(ref["samples"])), ("verified", 3))
        actual = r["arms"]["CANDIDATE"]
        self.assertEqual((actual["stage"], actual["samples"]), ("migrate", []))
        self.assertIn("PG_TRY_ADVISORY_LOCK", actual["causes"][-1]["primary"])
        self.assertFalse(r["qualified"])
