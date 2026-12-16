from pathlib import Path
import json
import tempfile
import unittest

from run import ARMS, Cell
from report import aggregate, load, paired, has_build_evidence


def cells(sha, measurements=(22, 19, 23)):
    rows = {}
    for rep, qps in enumerate(measurements, start=1):
        for arm in ARMS:
            key = Cell("ycsb", "B", 64000, 4, rep, arm)
            rows[key] = dict(**key._asdict(), status="passed", qps=qps, engine_sha=sha, seed=42,
                             durability_setting={"postgres": "fsync+synchronous_commit+full_page_writes",
                                                 "pgwire-document": "durable"}.get(arm,"command-wal-durable"),
                             profile="durable", errors=0, planned=100, completed=100, verified=True,
                             trace="measurement", warmup_trace="warm", checksum="verified",
                             raw=dict(measurement=dict(latency_ns={"p50":1000, "p95":2000, "p99":3000})),
                             process_cpu_seconds=3, max_child_rss_kib=1024, disk_bytes_after_cell=1234)
    return rows


class Report(unittest.TestCase):
    def test_exact_medians(self):
        entry, = aggregate(cells("a"))
        self.assertTrue(entry["qualified"])
        self.assertEqual(entry["arms"]["postgres"]["qps"], dict(median=22, low=19, high=23))
        self.assertEqual(entry["arms"]["nativewire"]["p99_us"]["median"], 3)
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

    def test_artifact_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            folders = [Path(tmp) / k for k in ("one", "two")]
            for folder, row in zip(folders, cells("a").values()):
                folder.mkdir()
                manifest = dict(engine_sha="a", sha256={"owner":folder.name})
                (folder / "manifest.json").write_text(json.dumps(manifest))
                (folder / "results.jsonl").write_text(json.dumps(row)+"\n")
            with self.assertRaises(ValueError):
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
            (folder / "manifest.json").write_text(json.dumps({"engine_sha":"a"}))
            result = folder / "results.jsonl"
            result.write_text("".join(json.dumps(r)+"\n" for r in rows.values()))
            with self.assertRaises(ValueError):
                load([folder, folder])
            result.write_text(json.dumps(dict(next(iter(rows.values())), engine_sha="b"))+"\n")
            with self.assertRaises(ValueError):
                load([folder])
