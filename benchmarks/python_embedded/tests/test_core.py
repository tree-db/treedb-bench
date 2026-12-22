"""Unit tests for benchmarks/python_embedded core contracts, datasets, queries, and metrics."""

from __future__ import annotations

import datetime as dt
import decimal
import json
import re
import sys
from pathlib import Path

import jsonschema
import pyarrow.parquet as pq
import pytest

PKG_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = PKG_DIR.parent.parent
if str(PKG_DIR) not in sys.path:
    sys.path.insert(0, str(PKG_DIR))

from adapters.base import ALLOWED_STATUSES, EmbeddedAdapter, QueryOutcome, StageResult  # noqa: E402
from datasets import (  # noqa: E402
    build_prefix_slice,
    generate_synthetic_dataset,
    load_manifest,
    sha256_file,
    verify_sha256,
)
from metrics import (  # noqa: E402
    VmstatSwap,
    dir_size_bytes,
    peak_rss_bytes,
    swap_delta,
    try_drop_caches,
)
from queries import (  # noqa: E402
    CLICKBENCH_QUERIES,
    CLICKBENCH_QUERIES_LIST,
    OFFSET_TIE_SENSITIVE_QUERY_IDS,
    SPOTLIGHT_QUERY_IDS,
    STAGE_3B_COLUMNS,
    STAGE_4B_TABLE_NAME,
    build_stage_4b_workload,
    canonical_result_sha256,
    is_offset_tie_sensitive,
    results_match,
    stage_3b_row_limit_for_tier,
)


def _valid_result_payload() -> dict:
    return {
        "schema_version": "treedb_python_embedded_result/v1",
        "tier": "synthetic",
        "engine": "duckdb",
        "engine_version": "1.1.0",
        "stage": "clickbench_43",
        "durability_mode": "strict_durable",
        "cache_state": "warm_only_no_root",
        "git_shas": {"treedb_bench": "7722a27"},
        "hardware": {
            "os": "linux",
            "arch": "x86_64",
            "cpu_count": 8,
            "total_memory_bytes": 16 * 1024**3,
        },
        "timings": {
            "load_seconds": 0.25,
            "compact_seconds": None,
            "reopen_seconds": 0.05,
            "extract_seconds": None,
            "query_total_seconds": 1.1,
            "query_seconds_by_id": {"Q00": 0.01},
        },
        "disk_wal_excluded_bytes": 4096,
        "disk_total_bytes": 8192,
        "input_parquet_bytes": 2048,
        "peak_rss_bytes": 64 * 1024**2,
        "swap_in_delta": 0,
        "swap_out_delta": 0,
        "memory_limit_bytes": None,
        "reopen_mode": "cold_reopen",
        "status": "ok",
        "error": None,
        "parity_sha256": "a" * 64,
        "queries": [
            {
                "id": "Q00",
                "status": "ok",
                "elapsed_seconds": 0.01,
                "row_count": 1,
                "result_sha256": "b" * 64,
                "offset_tie_sensitive": False,
                "cache_state": "warm_only_no_root",
                "error": None,
            }
        ],
    }


def _load_schema() -> dict:
    with (PKG_DIR / "result.schema.json").open("r", encoding="utf-8") as fh:
        return json.load(fh)


def test_manifest_loading_and_contracts() -> None:
    manifest = load_manifest()
    assert manifest["schema_version"] == "treedb_python_embedded_manifest/v1"
    assert "hits.parquet" in manifest["dataset"]["source_url"]
    assert set(manifest["dataset"]["tiers"].keys()) == {
        "synthetic",
        "cb-100k",
        "cb-1m",
        "cb-10m",
        "cb-100m",
    }
    assert manifest["dataset"]["tiers"]["synthetic"]["row_count"] == 1000
    assert manifest["dataset"]["tiers"]["synthetic"]["network_required"] is False
    assert manifest["queries"]["source_ref"] == "7722a27"
    assert manifest["queries"]["source_path"] == "cmd/clickbench_treedb/queries.go"
    assert manifest["queries"]["query_count"] == 43
    assert tuple(manifest["queries"]["spotlight_ids"]) == SPOTLIGHT_QUERY_IDS
    assert tuple(manifest["stage_3b"]["projected_columns"]) == STAGE_3B_COLUMNS
    assert manifest["stage_4b"]["table_name"] == STAGE_4B_TABLE_NAME
    assert manifest["stage_4b"]["workload"]["point_lookups"] == 1000
    assert manifest["stage_4b"]["workload"]["single_row_inserts"] == 1000


def test_result_schema_validation_accepts_valid_and_rejects_missing_required() -> None:
    schema = _load_schema()
    valid = _valid_result_payload()
    jsonschema.validate(instance=valid, schema=schema)

    for required_field in (
        "durability_mode",
        "cache_state",
        "disk_wal_excluded_bytes",
        "disk_total_bytes",
        "input_parquet_bytes",
        "peak_rss_bytes",
        "swap_in_delta",
        "swap_out_delta",
        "memory_limit_bytes",
        "reopen_mode",
        "status",
        "error",
        "parity_sha256",
    ):
        broken = _valid_result_payload()
        del broken[required_field]
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(instance=broken, schema=schema)

    bad_status = _valid_result_payload()
    bad_status["status"] = "not_a_real_status"
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(instance=bad_status, schema=schema)

    # Validate $defs.sitePayload contract
    site_payload = {
        "schema_version": "treedb_python_embedded_site_payload/v1",
        "tier": "synthetic",
        "generated_at": "2026-12-22T00:00:00Z",
        "repos": {"treedb-bench": "7722a27"},
        "hardware": {
            "os": "linux",
            "arch": "x86_64",
            "cpu_count": 8,
            "total_memory_bytes": 16 * 1024**3,
        },
        "stages": {"clickbench_43": {"engines": {}}},
        "spotlight_queries": list(SPOTLIGHT_QUERY_IDS),
        "caveats": ["Synthetic fixture only."],
    }
    site_schema = {
        "$schema": schema["$schema"],
        "$defs": schema["$defs"],
        "$ref": "#/$defs/sitePayload",
    }
    jsonschema.validate(instance=site_payload, schema=site_schema)

    broken_site = dict(site_payload)
    del broken_site["caveats"]
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(instance=broken_site, schema=site_schema)


def test_queries_match_go_source_verbatim() -> None:
    go_path = REPO_ROOT / "cmd" / "clickbench_treedb" / "queries.go"
    content = go_path.read_text(encoding="utf-8")
    # Parse Go double-quoted string literals inside var clickbenchQueries = []string{ ... }
    match = re.search(r"var clickbenchQueries = \[\]string\{(.*?)\n\}", content, re.DOTALL)
    assert match is not None
    go_queries = [
        json.loads(lit)
        for lit in re.findall(r'("(?:\\.|[^"\\])*")', match.group(1))
    ]
    assert len(go_queries) == 43
    assert len(CLICKBENCH_QUERIES) == 43
    for idx, sql in enumerate(go_queries):
        qid = f"Q{idx:02d}"
        assert CLICKBENCH_QUERIES[qid] == sql, f"Mismatch on {qid}"
        assert CLICKBENCH_QUERIES_LIST[idx] == sql

    assert all(is_offset_tie_sensitive(qid) for qid in OFFSET_TIE_SENSITIVE_QUERY_IDS)
    assert not is_offset_tie_sensitive("Q00")


def test_canonical_digest_invariance_float_and_type_affinity() -> None:
    rows_a = [
        (1, 1234.5678, dt.date(2013, 7, 14), dt.datetime(2013, 7, 14, 12, 30, 0)),
        (2, 42.0, "2013-07-15", "2013-07-15 08:00:00"),
        (3, 0.0, None, "alpha"),
    ]
    # Reordered rows, Decimal/string/int affinity, -0.0, and ~1e-7 float drift.
    epoch_2013_07_14_1230 = int(
        dt.datetime(2013, 7, 14, 12, 30, 0, tzinfo=dt.timezone.utc).timestamp()
    )
    days_2013_07_14 = (dt.date(2013, 7, 14) - dt.date(1970, 1, 1)).days
    rows_b = [
        ("3", -0.0, None, "alpha"),
        ("1", 1234.5679, days_2013_07_14, epoch_2013_07_14_1230),
        (2, decimal.Decimal("42.0000001"), dt.date(2013, 7, 15), "2013-07-15T08:00:00Z"),
    ]
    cols = ["id", "metric", "EventDate", "EventTime"]
    dig_a = canonical_result_sha256(rows_a, columns=cols, coerce_numeric_strings=True)
    dig_b = canonical_result_sha256(rows_b, columns=cols, coerce_numeric_strings=True)
    assert dig_a == dig_b
    assert results_match(rows_a, rows_b, columns=cols, coerce_numeric_strings=True)

    # Different value must produce a different digest.
    rows_c = list(rows_a)
    rows_c[0] = (1, 1235.0, dt.date(2013, 7, 14), dt.datetime(2013, 7, 14, 12, 30, 0))
    assert canonical_result_sha256(rows_c, columns=cols, coerce_numeric_strings=True) != dig_a
    assert not results_match(rows_a, rows_c, columns=cols, coerce_numeric_strings=True)

    # Exact integer comparisons must never apply float tolerance.
    assert not results_match([(100000000,)], [(100000050,)])
    assert not results_match([(435090932899640449,)], [(435090932899640450,)])
    # Raw float tolerance before rounding: 1.234565 vs 1.2345651 (<1e-7) matches; 1.234561 vs 1.234564 (>1e-6) fails.
    assert results_match([(1.234565,)], [(1.2345651,)])
    assert not results_match([(1.234561,)], [(1.234564,)])
    # Numeric-looking SQL text must be preserved by default.
    assert not results_match([("001",)], [("1",)])
    # Timestamp offsets and fractional seconds must be preserved.
    assert not results_match(
        [("2013-07-14T12:00:00+01:00",)],
        [("2013-07-14T12:00:00Z",)],
        columns=["EventTime"],
    )
    assert results_match(
        [("2013-07-14T12:00:00+01:00",)],
        [("2013-07-14T11:00:00Z",)],
        columns=["EventTime"],
    )
    assert not results_match(
        [(dt.datetime(2013, 7, 14, 12, 0, 0, 100000, tzinfo=dt.timezone.utc),)],
        [(dt.datetime(2013, 7, 14, 12, 0, 0, 200000, tzinfo=dt.timezone.utc),)],
        columns=["EventTime"],
    )
    # Approximate-value boundary swap with exact keys must still match.
    assert results_match(
        [("A", 1.234565), ("B", 1.2345651)],
        [("B", 1.2345650), ("A", 1.2345652)],
    )
    # Cross-type numeric equality in unordered bucketing + order-independent bipartite matching.
    assert results_match([(42,)], [(decimal.Decimal("42"),)])
    assert results_match([(42,)], [(42.0,)])
    assert results_match([(True,)], [(1,)])
    assert results_match([(0.0,), (1.5e-6,)], [(0.75e-6,), (0.0,)])
    assert results_match([(0.0,), (1.5e-6,)], [(0.0,), (0.75e-6,)])
    # Duplicate rows exceeding Python's default recursion limit must match cleanly.
    assert results_match([(435090932899640449,)] * 1200, [(435090932899640449,)] * 1200)
    # Exactly equal float pair must still be reassignable during augmenting-path search.
    assert results_match([(1.234565,), (1.234564,)], [(1.234565,), (1.2345662,)])
    # Coerced decimal strings must use raw float tolerance, never rounded exact signatures.
    assert not results_match([("1.234561",)], [("1.234564",)], coerce_numeric_strings=True)
    assert results_match([("1.234565",)], [("1.2345651",)], coerce_numeric_strings=True)
    assert results_match([(42,)], [("42.0",)], coerce_numeric_strings=True)
    assert not results_match([(42.0,)], [("042",)], sort_rows=False)
    assert is_offset_tie_sensitive("Q08") and is_offset_tie_sensitive("Q23") and is_offset_tie_sensitive("Q32")


def test_synthetic_fixture_deterministic_and_non_empty_july_2013_counter62(tmp_path: Path) -> None:
    p1 = tmp_path / "synth1.parquet"
    p2 = tmp_path / "synth2.parquet"
    generate_synthetic_dataset(p1)
    generate_synthetic_dataset(p2)

    assert sha256_file(p1) == sha256_file(p2)
    import pyarrow as pa
    table = pq.read_table(p1)
    assert table.num_rows == 1000
    assert pa.types.is_timestamp(table.schema.field("EventTime").type)
    for col in STAGE_3B_COLUMNS:
        assert col in table.column_names

    counter_ids = table["CounterID"].to_pylist()
    event_dates = table["EventDate"].to_pylist()
    july_62 = [
        (cid, ed)
        for cid, ed in zip(counter_ids, event_dates)
        if cid == 62 and dt.date(2013, 7, 1) <= ed <= dt.date(2013, 7, 31)
    ]
    assert len(july_62) > 0

    sliced = tmp_path / "slice_100.parquet"
    build_prefix_slice(p1, sliced, 100)
    assert pq.read_table(sliced).num_rows == 100
    digest = sha256_file(sliced)
    assert verify_sha256(sliced, digest) == digest
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        verify_sha256(sliced, "0" * 64)


def test_stage_3b_and_4b_contracts() -> None:
    assert stage_3b_row_limit_for_tier("synthetic") is None
    assert stage_3b_row_limit_for_tier("cb-1m") is None
    assert stage_3b_row_limit_for_tier("cb-10m") == 1_000_000
    assert stage_3b_row_limit_for_tier("cb-100m") == 1_000_000
    with pytest.raises(ValueError):
        stage_3b_row_limit_for_tier("unknown-tier")

    w1 = build_stage_4b_workload(["row-1", "row-2", "row-3"], num_lookups=10, num_inserts=5)
    w2 = build_stage_4b_workload(["row-1", "row-2", "row-3"], num_lookups=10, num_inserts=5)
    assert w1 == w2
    assert w1.table_name == "hits_oltp"
    assert len(w1.lookup_ids) == 10
    assert len(w1.insert_rows) == 5
    assert w1.durable_inserts is True


def test_metrics_dir_sizes_rss_swap_and_drop_caches(tmp_path: Path) -> None:
    # TreeDB: excludes wal/
    tdb = tmp_path / "treedb"
    (tdb / "wal").mkdir(parents=True)
    (tdb / "index.db").write_bytes(b"a" * 100)
    (tdb / "wal" / "0001.log").write_bytes(b"w" * 40)
    t_sz = dir_size_bytes(tdb, "treedb")
    assert t_sz.total_bytes == 140
    assert t_sz.wal_excluded_bytes == 100

    # DuckDB: excludes *.wal
    ddb = tmp_path / "duckdb"
    ddb.mkdir()
    (ddb / "hits.duckdb").write_bytes(b"d" * 200)
    (ddb / "hits.duckdb.wal").write_bytes(b"w" * 50)
    d_sz = dir_size_bytes(ddb, "duckdb")
    assert d_sz.total_bytes == 250
    assert d_sz.wal_excluded_bytes == 200

    # SQLite: excludes *-wal and *-shm
    sq = tmp_path / "sqlite"
    sq.mkdir()
    (sq / "hits.db").write_bytes(b"s" * 300)
    (sq / "hits.db-wal").write_bytes(b"w" * 60)
    (sq / "hits.db-shm").write_bytes(b"m" * 32)
    s_sz = dir_size_bytes(sq, "sqlite")
    assert s_sz.total_bytes == 392
    assert s_sz.wal_excluded_bytes == 300

    assert peak_rss_bytes() > 0
    assert swap_delta(VmstatSwap(10, 20), VmstatSwap(13, 25)) == (3, 5)
    assert swap_delta(None, VmstatSwap(1, 2)) == (None, None)

    if sys.platform != "linux":
        assert try_drop_caches() == "warm_only_no_root"
    else:
        assert try_drop_caches(tmp_path / "missing_drop_caches") == "warm_only_no_root"


def test_adapter_base_and_stage_result_validation() -> None:
    assert set(ALLOWED_STATUSES) == {
        "ok",
        "skipped_unsupported",
        "warm_only_no_root",
        "oom",
        "error",
    }
    schema = _load_schema()
    res = StageResult(
        tier="synthetic",
        engine="duckdb",
        engine_version="1.1.0",
        durability_mode="strict_durable",
        cache_state="warm_only_no_root",
        git_shas={"treedb_bench": "7722a27"},
        hardware={
            "os": "darwin",
            "arch": "arm64",
            "cpu_count": 8,
            "total_memory_bytes": 16 * 1024**3,
        },
        timings={"load_seconds": 0.1},
        disk_wal_excluded_bytes=1024,
        disk_total_bytes=2048,
        input_parquet_bytes=512,
        peak_rss_bytes=123456,
        swap_in_delta=None,
        swap_out_delta=None,
        memory_limit_bytes=None,
        reopen_mode="cold_reopen",
        status="ok",
        parity_sha256="c" * 64,
        queries=[
            QueryOutcome(
                id="Q00",
                status="ok",
                elapsed_seconds=0.01,
                row_count=1,
                result_sha256="d" * 64,
            )
        ],
    )
    jsonschema.validate(instance=res.to_dict(), schema=schema)

    with pytest.raises(ValueError, match="Invalid status"):
        StageResult(
            **{
                **res.to_dict(),
                "status": "bad",
                "queries": [],
            }
        )

    assert hasattr(EmbeddedAdapter, "load")
    assert hasattr(EmbeddedAdapter, "run_query")
