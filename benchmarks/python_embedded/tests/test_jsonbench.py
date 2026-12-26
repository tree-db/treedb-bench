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
    generate_synthetic_bluesky_jsonl,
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

    # Every engine Stage 3B extracted all 400 rows with 5 columns.
    for eng in engines:
        slug = eng.replace(":", "__")
        r3b = json.loads((out_dir / f"{slug}__stage_3b_extract.json").read_text())
        assert r3b["status"] == "ok"
        assert r3b["timings"]["rows_extracted"] == 400
