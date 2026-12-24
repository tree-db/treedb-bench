from pathlib import Path
import json
import tempfile
import unittest

from run import ARMS, Cell
from report import aggregate, load, paired, has_build_evidence


def cells(sha, measurements=(22, 19, 23)):
    rows = {}
    for rep, qps in enumerate(measurements, start=1):
        shift = rep - 1
        for arm in ARMS[shift:] + ARMS[:shift]:
            key = Cell("ycsb", "B", 64000, 4, rep, arm)
            rows[key] = dict(**key._asdict(), status="passed", qps=qps, engine_sha=sha, seed=42,
                             durability_setting={"postgres": "fsync+synchronous_commit+full_page_writes",
                                                 "pgwire-document": "durable"}.get(arm,"command-wal-durable"),
                             profile="durable", errors=0, planned=100, completed=100, verified=True,
                             trace="measurement", warmup_trace="warm", checksum="verified",
                             raw=dict(disk_bytes_before_cleanup=1234, engine_sha=sha, arm=arm, workload="B",
                                      status="passed", durability="durable",
                                      config=dict(records=64000, clients=4, ops=100, warmup_ops=10, seed=42,
                                                  payload_bytes=128, scan_length=8, load_batch=2000),
                                      load=dict(seconds=.5, attempted_rows=64000, acknowledged_rows=64000, errors=0),
                                      warmup=dict(planned=10, attempted=10, completed=10, timeouts=0, errors=0,
                                                  trace_checksum="warm"),
                                      verification=dict(passed=True, checked_rows=64000, actual_rows=64000,
                                                        expected_rows=64000, actual_checksum="verified",
                                                        expected_checksum="verified"),
                                      measurement=dict(seconds=100/qps, planned=100, attempted=100, completed=100,
                                                       timeouts=0, errors=0, conflicts=0,
                                                       ops_per_second=qps, trace_checksum="measurement",
                                                       latency_ns={"p50":1023, "p95":2047, "p99":4095,
                                                                   "log2_histogram":[0]*10+[50,45,5]+[0]*51})),
                             process_cpu_seconds=3, max_child_rss_kib=1024, disk_bytes_after_cell=1234)
    return rows


def capture(rows, **kwargs):
    return dict(engine_sha="a", cells=[k._asdict() for k in rows], seed=42,
                settings=dict(preset="full", ops=100), **kwargs)


def encode(rows):
    return "".join(json.dumps(r)+"\n" for r in rows.values())


class Report(unittest.TestCase):
    def test_reassembly(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            rows = cells("a")
            def read(data, ops=100):
                manifest = capture(data)
                manifest["settings"]["ops"] = ops
                (folder / "manifest.json").write_text(json.dumps(manifest))
                (folder / "results.jsonl").write_text(encode(data))
                return load([folder])

            self.assertEqual(read(rows)[1], rows)
            with self.assertRaisesRegex(ValueError, "rotated"):
                read(dict(sorted(rows.items(), key=lambda pair: pair[0].arm)))
            with self.assertRaisesRegex(ValueError, "configuration"):
                read(rows, 101)
            del rows[next(iter(rows))]
            with self.assertRaisesRegex(ValueError, "rotated"):
                read(rows)

    def test_sql_raw_repetition(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            rows = {}
            for k, r in cells("a").items():
                key = k._replace(suite="sql", workload="update")
                rows[key] = dict(r, **key._asdict(), seed=None, raw=dict(rep=key.rep))
            (folder / "manifest.json").write_text(json.dumps(capture(rows)))
            (folder / "results.jsonl").write_text(encode(rows))
            self.assertEqual(load([folder])[1], rows)
            rows[next(iter(rows))]["raw"]["rep"] = 2
            (folder / "results.jsonl").write_text(encode(rows))
            with self.assertRaisesRegex(ValueError, "repetition mismatch"):
                load([folder])

    def test_client_readback(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            rows = cells("a")
            (folder / "manifest.json").write_text(json.dumps(capture(rows)))
            for change in ("disk", "missing", "rate", "histogram", "p99", "trace"):
                rows = cells("a")
                row = next(iter(rows.values()))
                sample = row["raw"]["measurement"]
                if change == "disk":
                    row["disk_bytes_after_cell"] += 1
                elif change == "missing":
                    del row["raw"]["disk_bytes_before_cleanup"]
                elif change == "rate":
                    row["qps"] *= 2
                elif change == "histogram":
                    sample["latency_ns"]["log2_histogram"][10] -= 1
                elif change == "p99":
                    sample["latency_ns"]["p99"] -= 1
                elif change == "trace":
                    sample["trace_checksum"] = "different"
                (folder / "results.jsonl").write_text(encode(rows))
                with self.subTest(change=change), self.assertRaises(ValueError):
                    load([folder])

    def test_raw_ycsb_identity_and_verification(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder / "manifest.json").write_text(json.dumps(capture(cells("a"))))
            for field, wrong in [
                ("engine_sha", "stale"), ("arm", "wrong"), ("workload", "E"),
                ("cleanup_error", "teardown"), ("durability", "fast"), ("status", "failed"),
                ("config.clients", 1), ("config.records", 1), ("config.seed", 1),
                ("config.payload_bytes", 64), ("load.acknowledged_rows", 1),
                ("warmup.trace_checksum", "other"), ("warmup.errors", 1),
                ("measurement.timeouts", 1), ("measurement.attempted", 101),
                ("verification.actual_checksum", "other"), ("verification.checked_rows", 1),
                ("verification.passed", False),
            ]:
                rows = cells("a")
                target = next(iter(rows.values()))["raw"]
                keys = field.split(".")
                for key in keys[:-1]:
                    target = target[key]
                target[keys[-1]] = wrong
                (folder / "results.jsonl").write_text(encode(rows))
                with self.subTest(field=field), self.assertRaises(ValueError):
                    load([folder])

    def test_exact_medians(self):
        entry, = aggregate(cells("a"))
        self.assertTrue(entry["qualified"])
        self.assertEqual(entry["arms"]["postgres"]["qps"], dict(median=22, low=19, high=23))
        self.assertEqual(entry["arms"]["nativewire"]["p99_us"]["median"], 4.095)
        self.assertEqual(entry["arms"]["embedded-sql"]["qps"]["median"], 22)

    def test_no_survivor_bias(self):
        for field, value in (("status", "failed"), ("completed", 0), ("trace", "changed"),
                             ("profile", "relaxed"), ("errors", 1), ("engine_sha", "b")):
            rows = cells("a")
            rows[next(iter(rows))][field] = value
            entry, = aggregate(rows)
            self.assertFalse(entry["qualified"])
            self.assertNotIn("arms", entry)
        rows = cells("a")
        del rows[next(iter(rows))]
        entry, = aggregate(rows)
        self.assertFalse(entry["qualified"])
        entry, = aggregate(cells("a", (9,)))
        self.assertFalse(entry["qualified"])

    def test_cross_repetition_drift(self):
        for field, value in (("trace", "drift"), ("warmup_trace", "drift"), ("checksum", "drift"),
                             ("unit", "rows/s"), ("durability_setting","no-sync")):
            rows = cells("a")
            for key, row in rows.items():
                if key.rep == 2:
                    row[field] = value
            entry, = aggregate(rows)
            self.assertFalse(entry["qualified"], field)

    def test_matched_revisions(self):
        base = dict(benchmark="abc", integrations="def", host="one", engine_sha="a")
        final = dict(base, engine_sha="b")
        left, right = cells("a"), cells("b", (11, 9, 11))
        entry, = paired((base, left), (final, right))
        self.assertEqual(entry["arms"]["pgwire-document"]["qps_ratio"], .5)
        for k in ("host", "benchmark", "integrations"):
            with self.assertRaises(ValueError):
                list(paired((base, left), (dict(final, **{k:"changed"}), right)))
        for r in right.values():
            r["trace"] = "different"
        entry, = paired((base, left), (final, right))
        self.assertFalse(entry["qualified"])

    def test_requires_engine_and_extension_evidence(self):
        programs = ["pg_ycsb", "owner", "native-sql-bench", "treedb-pgwire", "treedb-native-server"]
        files = ["usr/lib/postgresql/17/lib/treedb_ipc.so", "usr/share/postgresql/17/extension/treedb_ipc.control",
                 "usr/share/postgresql/17/extension/treedb_ipc--0.1.sql"]
        meta = dict(engine_sha="a"*40, sha256=dict.fromkeys(programs+files, "1"*64),
                    binaries={k:dict(build_id=f"treedb-engine-{'a'*40}/{k}") for k in programs})
        self.assertTrue(has_build_evidence(meta))
        self.assertFalse(has_build_evidence(dict(meta, engine_sha="b"*40)))
        del meta["sha256"][files[0]]
        self.assertFalse(has_build_evidence(meta))

    def test_update_trace_changes_by_rep(self):
        def updates(sha):
            rows = {}
            for k, r in cells(sha).items():
                if k.arm in ("nativewire", "embedded-sql"):
                    continue
                key = k._replace(suite="sql", workload="update")
                rows[key] = dict(r, **key._asdict(), trace=f"rep-{key.rep}", seed=None,
                                 raw=dict(retries=0, p50_us=1, p95_us=2, p99_us=3))
            return rows

        left, right = updates("a"), updates("b")
        def compare():
            row, = paired((dict(engine_sha="a"), left), (dict(engine_sha="b"), right))
            return row["qualified"]

        self.assertTrue(compare())
        for k, r in right.items():
            if k.rep == 2:
                r["trace"] = "different"
        self.assertFalse(compare())
        right[next(iter(right))]["trace"] = "broken"
        row, = aggregate(right)
        self.assertFalse(row["qualified"])

    def test_artifact_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            folders = [Path(tmp) / k for k in ("one", "two")]
            rows = cells("a")
            for folder in folders:
                folder.mkdir()
                manifest = capture(rows, sha256={"owner":folder.name})
                (folder / "manifest.json").write_text(json.dumps(manifest))
                (folder / "results.jsonl").write_text(encode(rows))
            with self.assertRaisesRegex(ValueError, "different builds"):
                load(folders)

    def test_unplanned_result(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder / "manifest.json").write_text(json.dumps(dict(engine_sha="a", cells=[])))
            (folder / "results.jsonl").write_text(json.dumps(next(iter(cells("a").values())))+"\n")
            with self.assertRaises(ValueError):
                load([folder])

    def test_duplicate_or_wrong_sha(self):
        rows = cells("a")
        with tempfile.TemporaryDirectory() as d:
            folder = Path(d)
            (folder / "manifest.json").write_text(json.dumps(capture(rows)))
            result = folder / "results.jsonl"
            result.write_text("".join(json.dumps(r)+"\n" for r in rows.values()))
            with self.assertRaises(ValueError):
                load([folder, folder])
            result.write_text(json.dumps(dict(next(iter(rows.values())), engine_sha="b"))+"\n")
            with self.assertRaises(ValueError):
                load([folder])
