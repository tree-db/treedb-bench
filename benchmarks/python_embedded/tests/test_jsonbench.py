"""Unit and E2E parity tests for the JSONBench Bluesky Python embedded pack."""

from __future__ import annotations

import gzip
import json
import sys
from pathlib import Path

import pytest

_PKG_DIR = Path(__file__).resolve().parents[1]
if str(_PKG_DIR) not in sys.path:
    sys.path.insert(0, str(_PKG_DIR))

from jsonbench_datasets import (  # noqa: E402
    JSONBENCH_TIER_ROW_COUNTS,
    generate_synthetic_bluesky_jsonl,
    resolve_jsonbench_dataset,
    slice_bluesky_gz_to_jsonl,
)
from jsonbench_queries import (  # noqa: E402
    JSONBENCH_QUERIES,
    treedb_bluesky_collection_meta_json,
)
from jsonbench_runner import (  # noqa: E402
    _treedb,
    main as jsonbench_main,
)


def test_synthetic_bluesky_deterministic_and_gz_slicer(tmp_path: Path) -> None:
    p1 = tmp_path / "a.jsonl"
    p2 = tmp_path / "b.jsonl"
    n1, b1, h1 = generate_synthetic_bluesky_jsonl(p1, num_rows=200)
    n2, b2, h2 = generate_synthetic_bluesky_jsonl(p2, num_rows=200)
    assert (n1, b1, h1) == (n2, b2, h2)
    assert n1 == 200

    # Verify gzip slicing preserves exact prefix order and row count.
    gz1 = tmp_path / "file_0001.json.gz"
    gz2 = tmp_path / "file_0002.json.gz"
    lines = p1.read_bytes().splitlines(keepends=True)
    with gzip.open(gz1, "wb") as fh:
        fh.writelines(lines[:80])
    with gzip.open(gz2, "wb") as fh:
        fh.writelines(lines[80:])

    sliced = tmp_path / "sliced_120.jsonl"
    sn, sb, sh = slice_bluesky_gz_to_jsonl([gz2, gz1], sliced, num_rows=120)
    assert sn == 120
    assert sb == sum(len(x) for x in lines[:120])
    assert sliced.read_bytes() == b"".join(lines[:120])
    assert len(sh) == 64
    assert sliced.with_suffix(".jsonl.meta.json").is_file()


def test_treedb_bluesky_collection_meta_schema() -> None:
    meta_plain = json.loads(treedb_bluesky_collection_meta_json(with_aggregate_metadata=False))
    assert meta_plain["name"] == "bluesky"
    assert meta_plain["options"]["document_format"] == "json"
    cs = meta_plain["options"]["column_store"]
    assert cs["retained_payload"] == "non-column"
    assert cs["reconstruction"] == "retained-payload-and-columns"
    assert "aggregate_metadata" not in cs

    meta_agg = json.loads(treedb_bluesky_collection_meta_json(with_aggregate_metadata=True))
    agg_names = {a["name"] for a in meta_agg["options"]["column_store"]["aggregate_metadata"]}
    assert agg_names == {"event_count", "feed_event_hour_count"}


def test_jsonbench_synthetic_e2e_parity(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    pytest.importorskip("polars")
    pytest.importorskip("pyarrow")

    engines = ["duckdb", "duckdb:json_view", "polars", "sqlite"]
    if _treedb is not None:
        engines = ["treedb", "treedb:agg_meta", *engines]

    out_dir = tmp_path / "out"
    rc = jsonbench_main(
        [
            "--tier",
            "jb-synthetic",
            "--synthetic-rows",
            "400",
            "--engines",
            ",".join(engines),
            "--stages",
            "1,2,3a,3b,4b",
            "--queries",
            "all",
            "--tries",
            "2",
            "--oltp-lookups",
            "20",
            "--oltp-inserts",
            "20",
            "--allow-non-isolated",
            "--out",
            str(out_dir),
        ]
    )
    assert rc == 0, (out_dir / "summary.json").read_text()

    summary = json.loads((out_dir / "summary.json").read_text())
    assert summary["parity_status"] == "ok", summary.get("parity_error")
    assert set(summary["compared_queries"]) == {q.id for q in JSONBENCH_QUERIES}
    assert (out_dir / "jsonbench_report.md").is_file()

    # Every engine Stage 3B extracted all 400 rows with 5 columns and recorded real reopen_mode.
    for eng in engines:
        slug = eng.replace(":", "__")
        r3b = json.loads((out_dir / f"{slug}__stage_3b_extract.json").read_text())
        assert r3b["status"] == "ok"
        assert r3b["timings"]["rows_extracted"] == 400
        assert r3b["reopen_mode"] != "writable_v1"


def test_slicer_rejects_nonstandard_json_constants_and_validates_sidecar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gz = tmp_path / "file_0001.json.gz"
    lines = [
        b'{"did":"d1","time_us":1,"val":NaN}\n',
        b'{"did":"d2","time_us":2,"val":Infinity}\n',
        b'{"did":"d3","time_us":3}\n',
        b'{"did":"d4","time_us":4}\n',
    ]
    with gzip.open(gz, "wb") as fh:
        fh.writelines(lines)

    out = tmp_path / "bluesky_jb-1m.jsonl"
    n, _, orig_sha = slice_bluesky_gz_to_jsonl([gz], out, num_rows=2, skip_invalid=True)
    assert n == 2
    meta = json.loads(out.with_suffix(".jsonl.meta.json").read_text())
    assert meta["skipped_invalid_lines"] == 2
    assert b"NaN" not in out.read_bytes()
    assert b"Infinity" not in out.read_bytes()

    # Tampering with a cached slice without changing its byte size must fail
    # SHA-256 validation and rebuild from source_gz_dir (or raise if no source).
    monkeypatch.setitem(JSONBENCH_TIER_ROW_COUNTS, "jb-1m", 2)
    tampered = out.read_bytes().replace(b'"d3"', b'"d9"')
    assert len(tampered) == out.stat().st_size
    out.write_bytes(tampered)
    with pytest.raises(FileNotFoundError):
        resolve_jsonbench_dataset("jb-1m", tmp_path)
    rebuilt = resolve_jsonbench_dataset("jb-1m", tmp_path, source_gz_dir=tmp_path)
    assert rebuilt == out
    assert json.loads(out.with_suffix(".jsonl.meta.json").read_text())["sha256"] == orig_sha
    assert b'"d3"' in out.read_bytes()


def test_drop_caches_auto_and_incomplete_parity(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    out_dir = tmp_path / "drop_auto"
    rc = jsonbench_main(
        [
            "--tier",
            "jb-synthetic",
            "--synthetic-rows",
            "50",
            "--engines",
            "sqlite",
            "--stages",
            "1",
            "--drop-caches",
            "auto",
            "--allow-non-isolated",
            "--out",
            str(out_dir),
        ]
    )
    assert rc == 0
    r1 = json.loads((out_dir / "sqlite__stage_1_load.json").read_text())
    assert r1["status"] == "ok"
    assert r1["cache_state"] in ("cold", "warm_only_no_root")

    # Stage 3A with duckdb:json_view (ok) + sqlite without prior load (error)
    # must NOT report parity_status == "ok".
    parity_dir = tmp_path / "incomplete_parity"
    rc2 = jsonbench_main(
        [
            "--tier",
            "jb-synthetic",
            "--synthetic-rows",
            "50",
            "--engines",
            "duckdb:json_view,sqlite",
            "--stages",
            "3a",
            "--tries",
            "1",
            "--allow-non-isolated",
            "--out",
            str(parity_dir),
        ]
    )
    assert rc2 == 1
    summary = json.loads((parity_dir / "summary.json").read_text())
    assert summary["parity_status"] == "incomplete"
    assert summary["compared_queries"] == []
