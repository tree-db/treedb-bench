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

    def test_missing_dependency(self):
        error = ModuleNotFoundError("sensitive contents", name="asyncpg")
        self.assertEqual(run.diagnostics(error), [{"exception": "ModuleNotFoundError", "module": "asyncpg"}])
        self.assertNotIn("module", run.diagnostics(ImportError(name="postgres://example"))[0])

    def test_worker_timeout(self):
        import tempfile
        import subprocess
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "result.json"
            error = subprocess.TimeoutExpired("worker", 1)
            self.assertEqual(run.interrupted(path, error)["status"], "setup")
            state = dict(status="failed", samples=[{"retain_ns": 100, "recall_ns": 120}])
            run.checkpoint(path, state, "retain")
            row = run.interrupted(path, error)
            self.assertEqual(row["samples"], state["samples"])
            self.assertEqual((row["status"], row["stage"], row["exception"]), ("failed", "retain", "TimeoutExpired"))

    def test_failure_checkpoint_precedes_cleanup(self):
        import asyncio
        import subprocess
        import tempfile
        from unittest.mock import AsyncMock
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "result.json"
            engine = AsyncMock()
            engine.retain_async.return_value = [42]
            failure = RuntimeError("sensitive")
            failure.sqlstate = "42P01"
            engine.recall_async.side_effect = failure
            observed = []

            async def close():
                observed.append(run.interrupted(path, subprocess.TimeoutExpired("worker", 240)))
                raise ValueError("separate cleanup failure")

            engine.close.side_effect = close
            state = dict(status="failed", stage="initialize", samples=[])
            with self.assertRaises(RuntimeError):
                asyncio.run(run.exercise_engine(engine, state, 1, path, object))
            self.assertEqual(observed[0]["stage"], "recall")
            self.assertEqual(observed[0]["exception"], "TimeoutExpired")
            self.assertEqual(observed[0]["causes"], [{"exception": "RuntimeError", "sqlstate": "42P01"}])
            self.assertEqual(state["cleanup"][0]["exception"], "ValueError")

    def test_preflight(self):
        from unittest.mock import patch
        import contextlib
        import io
        import tempfile
        import sys
        with tempfile.TemporaryDirectory() as folder:
            args = ["probe", "--engine-sha", "a"*40, "--out", folder+"/out", "--source", folder]
            with patch.object(sys, "argv", args), patch.dict(run.os.environ, REFERENCE_DSN="remote-secret",
                    CANDIDATE_DSN="invalid"), patch.object(run.subprocess, "check_output",
                    side_effect=[run.REVISION, ""]), contextlib.redirect_stderr(io.StringIO()) as err:
                with self.assertRaises(SystemExit) as caught:
                    run.main()
                self.assertEqual(caught.exception.code, 2)
                self.assertNotIn("remote-secret", err.getvalue())
