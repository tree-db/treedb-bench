import unittest
from unittest.mock import patch
import run


class ClientTests(unittest.TestCase):
    def test_reject_missing_and_false_pass(self):
        for line in ("", "PASS", '{"status":"passed"}', '{"status":"passed","stage":"readback","value":"wrong"}'):
            self.assertEqual(run.parse(line, 0)["status"], "setup")
        line = '{"status":"passed","stage":"readback","value":"committed"}'
        self.assertEqual(run.parse(line, 1)["status"], "setup")
        self.assertEqual(run.parse(line, 0)["status"], "passed")

    def test_control_blocks_candidate(self):
        with patch.object(run, "probe", return_value={"status": "failed"}) as probe:
            out = run.pair("pgx", "ref", "target")
            self.assertEqual(probe.call_count, 1)
            self.assertEqual(out["candidate"]["status"], "blocked")

    def test_dsn_not_logged(self):
        msg = '{"status":"failed","stage":"insert","detail":"postgres://user:secret@example"}'
        self.assertNotIn("secret", str(run.parse(msg, 1)))

    def test_asyncpg_close_preserves_first_error(self):
        import asyncio
        import os
        import sys
        from unittest.mock import AsyncMock
        with patch.dict(os.environ, PROBE_TABLE="test", PROBE_DSN="unused"):
            import probe
        conn = AsyncMock()
        conn.execute.side_effect = RuntimeError("original")
        conn.close.side_effect = TimeoutError()
        with patch.dict(sys.modules, asyncpg=AsyncMock(connect=AsyncMock(return_value=conn))):
            with self.assertRaisesRegex(RuntimeError, "original"):
                asyncio.run(probe.asyncpg_probe())
        conn.close.assert_awaited_once_with(timeout=5)

    def test_verify_changes_before_undo(self):
        import os
        with patch.dict(os.environ, PROBE_TABLE="test", PROBE_DSN="unused", INJECT="0"):
            import probe
            steps = list(probe.statements())
        for i, (name, _, _) in enumerate(steps):
            if name in ("restore", "rollback"):
                self.assertEqual(steps[i-1][1:], (probe.select, "temporary" if name == "restore" else "uncommitted"))

    def test_readback_error_is_not_calibration(self):
        failure = run.parse('{"status":"failed","stage":"readback","sqlstate":null}', 1)
        self.assertFalse(run.calibrated(failure))
        injected = run.parse('{"status":"failed","stage":"readback","reason":"injected"}', 1)
        self.assertTrue(run.calibrated(injected))
        self.assertFalse(run.calibrated(dict(injected, sqlstate="08006")))
