#!/usr/bin/env python3
"""Unit tests for scripts/mongo_gateway_multi_trial_iqr.py."""

import csv
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import mongo_gateway_multi_trial_iqr as runner


class TestIQRStats(unittest.TestCase):
    def test_iqr_stats_three_trials(self):
        stats = runner.compute_iqr_stats([300.0, 100.0, 200.0])
        self.assertEqual(stats.count, 3)
        self.assertAlmostEqual(stats.minimum, 100.0)
        self.assertAlmostEqual(stats.q1, 150.0)
        self.assertAlmostEqual(stats.median, 200.0)
        self.assertAlmostEqual(stats.q3, 250.0)
        self.assertAlmostEqual(stats.maximum, 300.0)
        self.assertAlmostEqual(stats.iqr, 100.0)

    def test_iqr_stats_five_trials(self):
        stats = runner.compute_iqr_stats([50.0, 10.0, 40.0, 20.0, 30.0])
        self.assertEqual(stats.count, 5)
        self.assertAlmostEqual(stats.minimum, 10.0)
        self.assertAlmostEqual(stats.q1, 20.0)
        self.assertAlmostEqual(stats.median, 30.0)
        self.assertAlmostEqual(stats.q3, 40.0)
        self.assertAlmostEqual(stats.maximum, 50.0)
        self.assertAlmostEqual(stats.iqr, 20.0)

    def test_iqr_stats_empty_raises(self):
        with self.assertRaises(ValueError):
            runner.compute_iqr_stats([])


class TestMonotonicity(unittest.TestCase):
    def test_monotonic_non_increasing_passes(self):
        series = [
            (0, 1_200_000.0),
            (1, 1_050_000.0),
            (2, 1_000_000.0),
            (4, 900_000.0),
            (8, 800_000.0),
            (16, 460_000.0),
            (32, 300_000.0),
        ]
        ok, violations = runner.check_monotonic_non_increasing(series)
        self.assertTrue(ok)
        self.assertEqual(violations, [])

    def test_monotonic_detects_non_monotonic_jump(self):
        # Simulates the historical Dec 12 jitter at Idx=2 and Idx=16.
        series = [
            (0, 412_415.0),
            (1, 395_071.0),
            (2, 1_057_058.0),
            (4, 264_097.0),
            (8, 255_585.0),
            (16, 418_076.0),
            (32, 138_206.0),
        ]
        ok, violations = runner.check_monotonic_non_increasing(series)
        self.assertFalse(ok)
        self.assertEqual(len(violations), 2)
        self.assertIn("idx=2", violations[0])
        self.assertIn("idx=16", violations[1])


class TestPinnedEnvGeneration(unittest.TestCase):
    def test_pinned_env_vars_exact(self):
        env = runner.build_compare_env(indexes=16, out_dir="/tmp/mongo_iqr_t1_idx16")
        expected = {
            "TREEDB_OPEN_MODE": "standalone",
            "TREEDB_DOCUMENT_FORMAT": "bson",
            "TREEDB_DOCUMENT_FORMATS": "bson",
            "TREEDB_CLIENT_MODE": "driver-command-raw",
            "TREEDB_CLIENT_MODES": "driver-command-raw",
            "TREEDB_SPECS": "bson:driver-command-raw",
            "MONGO_CLIENT_MODE": "driver-command-raw",
            "MONGO_CLIENT_MODES": "driver-command-raw",
            "MONGO_WRITE_CONCERN": "w1_j",
            "DOC_EXTRA_INDEX_FIELDS": "32",
            "RANGE_INDEX": "true",
            "PREBUILD_DOCUMENTS": "true",
            "READS": "0",
            "RANGE_READS": "0",
            "UPDATES": "0",
            "DELETES": "0",
            "TREEDB_PROFILE": "command_wal_durable",
            "MONGO_IMAGE": "mongo:9.0.8",
            "MONGO_MODE": "docker",
            "MONGO_SETTLE_AFTER_LOAD": "true",
            "TREEDB_MAINTENANCE": "none",
            "TREEDB_READ_STATE": "settled",
            "CLEAN_CELL_DATA_AFTER_MEASURE": "true",
            "DOCS_LIST": "1000000",
            "BATCH_SIZE": "2500",
            "INSERT_PRODUCERS": "8",
            "INDEXES_LIST": "16",
            "PROFILE_TREEDB": "false",
            "OUT_DIR": "/tmp/mongo_iqr_t1_idx16",
        }
        for key, want in expected.items():
            self.assertEqual(env.get(key), want, f"env[{key!r}] mismatch")

    def test_pinned_env_profile_opt_in(self):
        env = runner.build_compare_env(
            indexes=32,
            out_dir="/tmp/mongo_iqr_prof_idx32",
            profile_treedb=True,
        )
        self.assertEqual(env["PROFILE_TREEDB"], "true")
        self.assertEqual(env["INDEXES_LIST"], "32")
        self.assertEqual(env["TREEDB_OPEN_MODE"], "standalone")


class TestResumeCheckpointing(unittest.TestCase):
    def _make_row(self, trial: int, idx: int, engine: str, trim_mode: str = "fstrim") -> dict:
        base_reply = 1_000_000.0 - idx * 20_000.0 + trial * 100.0
        if engine == "mongo":
            base_reply *= 0.35
        return {
            "trial": trial,
            "idx": idx,
            "engine": engine,
            "docs": 1_000_000,
            "batch_size": 2500,
            "insert_producers": 8,
            "reply_ops_per_sec": round(base_reply, 2),
            "settled_ops_per_sec": round(base_reply * 0.85, 2),
            "reply_duration_ms": 1000.0,
            "settle_checkpoint_ms": 200.0,
            "settled_duration_ms": 1200.0,
            "batch_p50_us": 12000.0,
            "batch_p95_us": 20000.0,
            "batch_p99_us": 25000.0,
            "physical_bytes": 500_000_000,
            "trim_mode": trim_mode,
            "command_wal_file_sync_calls": 51 if engine == "treedb" else "N/A",
            "command_wal_file_sync_ns": 65_000_000 if engine == "treedb" else "N/A",
            "command_wal_file_sync_errors": 0 if engine == "treedb" else "N/A",
            "mongod_version": "N/A" if engine == "treedb" else "db version v9.0.8",
            "mongo_fdatasync_latency": "N/A",
            "git_sha": "cabd070dbbac",
            "treedb_version": "v0.1.25-0.20261225-c6dffb4ad060",
            "timestamp_utc": "2026-12-25T20:00:00Z",
        }

    def test_resume_skips_completed_rows_without_duplicates(self):
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "results.csv"
            # Pre-seed: (1, 0, treedb), (1, 0, mongo) fully done, and (1, 2, treedb) partially done.
            runner.append_csv_row(csv_path, self._make_row(1, 0, "treedb"))
            runner.append_csv_row(csv_path, self._make_row(1, 0, "mongo"))
            runner.append_csv_row(csv_path, self._make_row(1, 2, "treedb"))

            invoked_cells = []

            def fake_cell_runner(trial, idx, env, trim_mode):
                invoked_cells.append((trial, idx))
                return {
                    "treedb": self._make_row(trial, idx, "treedb", trim_mode),
                    "mongo": self._make_row(trial, idx, "mongo", trim_mode),
                }

            runner.run_sweep(
                csv_path=csv_path,
                trials=[1, 2],
                indexes=[0, 2],
                resume=True,
                cell_runner=fake_cell_runner,
                nvme_hygiene_fn=lambda: "cooldown_30s",
            )

            # (1, 0) was completely done -> skipped!
            # (1, 2) had mongo missing -> invoked once, but treedb NOT duplicated!
            # (2, 0) and (2, 2) both missing -> invoked.
            self.assertEqual(invoked_cells, [(1, 2), (2, 0), (2, 2)])

            with csv_path.open("r", newline="", encoding="utf-8") as fh:
                rows = list(csv.DictReader(fh))

            # 2 trials * 2 indexes * 2 engines = 8 exact unique rows.
            self.assertEqual(len(rows), 8)
            keys = [(int(r["trial"]), int(r["idx"]), r["engine"]) for r in rows]
            self.assertEqual(len(keys), len(set(keys)))
            # Pre-seeded (1, 2, treedb) retained its original trim_mode="fstrim",
            # while newly executed (1, 2, mongo) got trim_mode="cooldown_30s".
            by_key = {(int(r["trial"]), int(r["idx"]), r["engine"]): r for r in rows}
            self.assertEqual(by_key[(1, 2, "treedb")]["trim_mode"], "fstrim")
            self.assertEqual(by_key[(1, 2, "mongo")]["trim_mode"], "cooldown_30s")

    def test_nvme_hygiene_fallback_to_cooldown_on_eperm(self):
        with mock.patch.object(runner, "_try_fstrim", return_value=False), \
             mock.patch.object(runner, "_run_sync") as mock_sync, \
             mock.patch.object(runner.time, "sleep") as mock_sleep:
            mode = runner.prepare_nvme_cell("/tmp", cooldown_sec=30)
            self.assertEqual(mode, "cooldown_30s")
            mock_sync.assert_called_once()
            mock_sleep.assert_called_once_with(30)

    def test_nvme_hygiene_uses_fstrim_when_permitted(self):
        with mock.patch.object(runner, "_try_fstrim", return_value=True), \
             mock.patch.object(runner.time, "sleep") as mock_sleep:
            mode = runner.prepare_nvme_cell("/tmp", cooldown_sec=30)
            self.assertEqual(mode, "fstrim")
            mock_sleep.assert_not_called()


class TestJSONExtractionAndMarkdownScorecard(unittest.TestCase):
    def test_extract_treedb_and_mongo_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            t_json = Path(tmp) / "treedb.json"
            t_json.write_text(
                json.dumps(
                    {
                        "target": "treedb",
                        "documents": 1000000,
                        "batch_size": 2500,
                        "insert_producers": 8,
                        "phases": [
                            {
                                "name": "load_insert_many",
                                "operations": 1000000,
                                "duration_ms": 750.0,
                                "ops_per_sec": 1333333.33,
                                "settled_checkpoint_duration_ms": 250.0,
                                "settled_duration_ms": 1000.0,
                                "settled_ops_per_sec": 1000000.0,
                                "latency_micros": {"p50": 11000.0, "p95": 22000.0, "p99": 30000.0},
                                "treedb_stats_delta": {
                                    "treedb.command_wal.file_sync.calls_total": "51",
                                    "treedb.command_wal.file_sync.ns_total": "64000000",
                                    "treedb.command_wal.file_sync.errors_total": "0",
                                },
                            }
                        ],
                        "treedb_stats_after_load": {
                            "treedb.command_wal.file_sync.calls_total": "52",
                            "treedb.command_wal.file_sync.ns_total": "65500000",
                            "treedb.command_wal.file_sync.errors_total": "0",
                        },
                    }
                ),
                encoding="utf-8",
            )
            row = runner.extract_engine_metrics(
                raw_json_path=t_json,
                trial=1,
                idx=2,
                engine="treedb",
                physical_bytes=412_000_000,
                trim_mode="fstrim",
                mongod_version="db version v9.0.8",
                git_sha="cabd070dbbac",
                treedb_version="v0.1.25-0.20261225-c6dffb4ad060",
            )
            self.assertAlmostEqual(row["reply_ops_per_sec"], 1333333.33)
            self.assertAlmostEqual(row["settled_ops_per_sec"], 1000000.0)
            self.assertEqual(row["command_wal_file_sync_calls"], 52)
            self.assertEqual(row["command_wal_file_sync_ns"], 65500000)
            self.assertEqual(row["command_wal_file_sync_errors"], 0)
            self.assertEqual(row["mongo_fdatasync_latency"], "N/A")

    def test_render_markdown_scorecard(self):
        rows = []
        data = {
            0: ([1_600_000, 1_620_000, 1_640_000], [1_200_000, 1_220_000, 1_240_000], [760_000, 780_000, 800_000], [550_000, 565_000, 580_000]),
            16: ([540_000, 560_000, 580_000], [450_000, 465_000, 480_000], [92_000, 96_000, 100_000], [84_000, 88_000, 92_000]),
            32: ([320_000, 340_000, 360_000], [290_000, 305_000, 320_000], [34_000, 35_000, 36_000], [31_000, 32_000, 33_000]),
        }
        for idx, (tr, ts, mr, ms) in data.items():
            for t in range(3):
                rows.append(
                    {
                        "trial": str(t + 1),
                        "idx": str(idx),
                        "engine": "treedb",
                        "docs": "1000000",
                        "batch_size": "2500",
                        "insert_producers": "8",
                        "reply_ops_per_sec": str(tr[t]),
                        "settled_ops_per_sec": str(ts[t]),
                        "reply_duration_ms": "1000.0",
                        "settle_checkpoint_ms": "200.0",
                        "settled_duration_ms": "1200.0",
                        "batch_p50_us": "10000",
                        "batch_p95_us": "20000",
                        "batch_p99_us": "25000",
                        "physical_bytes": "500000000",
                        "trim_mode": "fstrim",
                        "command_wal_file_sync_calls": "51",
                        "command_wal_file_sync_ns": "64000000",
                        "command_wal_file_sync_errors": "0",
                        "mongod_version": "N/A",
                        "mongo_fdatasync_latency": "N/A",
                        "git_sha": "cabd070dbbac",
                        "treedb_version": "v0.1.25-0.20261225-c6dffb4ad060",
                        "timestamp_utc": "2026-12-25T20:00:00Z",
                    }
                )
                rows.append(
                    {
                        "trial": str(t + 1),
                        "idx": str(idx),
                        "engine": "mongo",
                        "docs": "1000000",
                        "batch_size": "2500",
                        "insert_producers": "8",
                        "reply_ops_per_sec": str(mr[t]),
                        "settled_ops_per_sec": str(ms[t]),
                        "reply_duration_ms": "2000.0",
                        "settle_checkpoint_ms": "500.0",
                        "settled_duration_ms": "2500.0",
                        "batch_p50_us": "30000",
                        "batch_p95_us": "60000",
                        "batch_p99_us": "80000",
                        "physical_bytes": "700000000",
                        "trim_mode": "fstrim",
                        "command_wal_file_sync_calls": "N/A",
                        "command_wal_file_sync_ns": "N/A",
                        "command_wal_file_sync_errors": "N/A",
                        "mongod_version": "db version v9.0.8",
                        "mongo_fdatasync_latency": "N/A",
                        "git_sha": "cabd070dbbac",
                        "treedb_version": "v0.1.25-0.20261225-c6dffb4ad060",
                        "timestamp_utc": "2026-12-25T20:00:00Z",
                    }
                )

        md = runner.render_markdown_scorecard(
            rows,
            metadata={
                "host": "host111 (AMD Ryzen 7 9700X, Samsung SSD 990 EVO 2TB NVMe)",
                "mongod_version": "db version v9.0.8",
                "git_sha": "cabd070dbbac",
                "treedb_version": "v0.1.25-0.20261225-c6dffb4ad060",
                "csv_filename": "bson_multi_index_median_iqr_2026-12-25.csv",
            },
            pprof_summary={
                16: {"cpu_top": "runtime.memmove 14.2%", "mutex_top": "sync.(*Mutex).Unlock 2.1%"},
                32: {"cpu_top": "encodeIndexKey 22.8%", "mutex_top": "sync.(*Mutex).Unlock 3.4%"},
            },
        )
        self.assertIn("1,620,000", md)
        self.assertIn("1,220,000", md)
        self.assertIn("IQR", md)
        self.assertIn("PASS", md)
        self.assertIn("db version v9.0.8", md)
        self.assertIn("N/A", md)
        self.assertIn("PROFILE_TREEDB=true", md)
        self.assertIn("encodeIndexKey 22.8%", md)


if __name__ == "__main__":
    unittest.main()
