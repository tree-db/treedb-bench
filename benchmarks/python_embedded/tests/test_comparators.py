"""Unit and parity tests for non-TreeDB embedded Python comparator adapters."""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import jsonschema
import pyarrow.parquet as pq
import pytest

PKG_DIR = Path(__file__).resolve().parent.parent
if str(PKG_DIR) not in sys.path:
    sys.path.insert(0, str(PKG_DIR))

from adapters.arrow_adapter import ArrowAdapter, is_available as arrow_available  # noqa: E402
from adapters.base import QueryOutcome, StageResult  # noqa: E402
from adapters.chdb_adapter import (  # noqa: E402
    ChDBAdapter,
    _build_hits_view_sql,
    _decode_json_compact,
    is_available as chdb_available,
)
from adapters.duckdb_adapter import DuckDBAdapter  # noqa: E402
from adapters.polars_adapter import PolarsAdapter  # noqa: E402
from adapters.sqlite_adapter import SQLiteAdapter, SQLiteUnsupportedQueryError  # noqa: E402
from datasets import generate_synthetic_dataset  # noqa: E402
from queries import (  # noqa: E402
    CLICKBENCH_QUERIES,
    SPOTLIGHT_QUERY_IDS,
    STAGE_3B_COLUMNS,
    canonical_result_sha256,
    is_offset_tie_sensitive,
)

# Queries whose ORDER BY + LIMIT 10 hits equal-count ties on the 1k synthetic fixture
# (Q18: multiple groups share COUNT(*)=4; Q32: WatchID is unique so all counts are 1).
# Compare row counts and top count value instead of arbitrary tie-break row identity.
_SYNTHETIC_LIMIT_TIE_COUNT_COL: dict[str, int] = {
    "Q18": 3,
    "Q32": 2,
}


def _assert_query_parity(
    *,
    label: str,
    qid: str,
    rows: list[tuple],
    cols: list[str] | None,
    ref_digest: str,
    ref_count: int,
    ref_rows: list[tuple],
) -> str:
    digest = canonical_result_sha256(rows, columns=cols)
    assert len(rows) == ref_count, f"{label} {qid} row count mismatch"
    if qid in _SYNTHETIC_LIMIT_TIE_COUNT_COL:
        c_idx = _SYNTHETIC_LIMIT_TIE_COUNT_COL[qid]
        assert sorted(int(r[c_idx]) for r in rows) == sorted(
            int(r[c_idx]) for r in ref_rows
        ), f"{label} {qid} top count multiset mismatch"
    else:
        assert digest == ref_digest, f"{label} {qid} digest mismatch"
    return digest


def _load_schema() -> dict:
    with (PKG_DIR / "result.schema.json").open("r", encoding="utf-8") as fh:
        return json.load(fh)


def _base_stage_result(
    *,
    engine: str,
    engine_version: str,
    durability_mode: str,
    reopen_mode: str,
    input_parquet_bytes: int,
    disk_wal_excluded_bytes: int | None,
    disk_total_bytes: int | None,
    queries: list[QueryOutcome],
    timings: dict,
    status: str = "ok",
    error: str | None = None,
    stage: str = "spotlight",
) -> StageResult:
    return StageResult(
        tier="synthetic",
        engine=engine,
        engine_version=engine_version,
        stage=stage,
        durability_mode=durability_mode,
        cache_state="warm_only_no_root",
        git_shas={"treedb_bench": "6834b2a"},
        hardware={
            "os": sys.platform,
            "arch": "arm64",
            "cpu_count": 4,
            "total_memory_bytes": 16 * 1024**3,
        },
        timings=timings,
        disk_wal_excluded_bytes=disk_wal_excluded_bytes,
        disk_total_bytes=disk_total_bytes,
        input_parquet_bytes=input_parquet_bytes,
        peak_rss_bytes=64 * 1024**2,
        swap_in_delta=None,
        swap_out_delta=None,
        memory_limit_bytes=None,
        reopen_mode=reopen_mode,
        status=status,
        error=error,
        parity_sha256=None,
        queries=queries,
    )


@pytest.fixture(scope="module")
def synthetic_parquet(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("pybench_synth") / "hits_synthetic_1k.parquet"
    generate_synthetic_dataset(path, num_rows=1000)
    return path


@pytest.fixture(scope="module")
def duckdb_reference(
    synthetic_parquet: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> dict[str, tuple[str, int, list[tuple]]]:
    """Run spotlight queries on DuckDB persistent as reference digest map."""
    work_dir = tmp_path_factory.mktemp("duckdb_ref")
    adapter = DuckDBAdapter(mode="persistent", threads=2)
    try:
        adapter.load(synthetic_parquet, work_dir)
        refs: dict[str, tuple[str, int, list[tuple]]] = {}
        for qid in SPOTLIGHT_QUERY_IDS:
            rows, cols = adapter.run_query(qid, CLICKBENCH_QUERIES[qid])
            digest = canonical_result_sha256(rows, columns=cols)
            refs[qid] = (digest, len(rows), rows)
        return refs
    finally:
        adapter.close()


@pytest.mark.parametrize(
    "mode",
    ["parquet_view", "persistent", "compacted", "compacted_zstd_sorted"],
)
def test_duckdb_modes_parity_and_schema(
    synthetic_parquet: Path,
    duckdb_reference: dict[str, tuple[str, int, list[tuple]]],
    tmp_path: Path,
    mode: str,
) -> None:
    work_dir = tmp_path / f"duckdb_{mode}"
    adapter = DuckDBAdapter(mode=mode, threads=2, memory_limit="1GB")
    schema = _load_schema()
    input_bytes = synthetic_parquet.stat().st_size

    try:
        load_s = adapter.load(synthetic_parquet, work_dir)
        compact_s = adapter.compact()
        reopen_s = adapter.reopen(work_dir)
        sizes = adapter.disk_sizes(work_dir)

        outcomes: list[QueryOutcome] = []
        q_timings: dict[str, float] = {}
        for qid in SPOTLIGHT_QUERY_IDS:
            t0 = time.perf_counter()
            rows, cols = adapter.run_query(qid, CLICKBENCH_QUERIES[qid])
            elapsed = time.perf_counter() - t0
            ref_digest, ref_count, ref_rows = duckdb_reference[qid]
            digest = _assert_query_parity(
                label=f"DuckDB {mode}",
                qid=qid,
                rows=rows,
                cols=cols,
                ref_digest=ref_digest,
                ref_count=ref_count,
                ref_rows=ref_rows,
            )
            q_timings[qid] = elapsed
            outcomes.append(
                QueryOutcome(
                    id=qid,
                    status="ok",
                    elapsed_seconds=elapsed,
                    row_count=len(rows),
                    result_sha256=digest,
                    offset_tie_sensitive=is_offset_tie_sensitive(qid),
                    cache_state="warm_only_no_root",
                )
            )

        if mode == "compacted_zstd_sorted":
            assert compact_s is not None and compact_s >= 0.0
        if mode == "compacted":
            assert compact_s is not None and compact_s >= 0.0
        if mode in ("persistent", "compacted", "compacted_zstd_sorted"):
            assert sizes.wal_excluded_bytes > 0
            assert sizes.total_bytes >= sizes.wal_excluded_bytes

        # Stage 3B projected extract
        s3b = adapter.run_stage_3b(STAGE_3B_COLUMNS, row_limit=100)
        assert s3b["status"] == "ok"
        assert s3b["row_count"] == 100
        assert s3b["column_names"] == list(STAGE_3B_COLUMNS)
        assert s3b["extract_format"] == "arrow"

        # Stage 4B OLTP (persistent exercises disk durability; parquet_view skips)
        if mode == "parquet_view":
            s4b = adapter.run_stage_4b(num_lookups=5, num_inserts=5, seed=42)
            assert s4b["status"] == "skipped_unsupported"
        elif mode == "persistent":
            s4b_first = adapter.run_stage_4b(num_lookups=25, num_inserts=20, seed=42)
            assert s4b_first["status"] == "ok"
            assert s4b_first["lookups_found"] == 25
            assert s4b_first["inserts_committed"] == 20
            assert s4b_first["durable_inserts"] is True
            s4b = adapter.run_stage_4b(num_lookups=25, num_inserts=5, seed=42)
            assert s4b["status"] == "ok"
            assert s4b["lookups_found"] == 25
            assert s4b["inserts_committed"] == 5
            assert s4b["durable_inserts"] is True
            gen_count = adapter.run_query(
                "CHECK_OLTP",
                "SELECT COUNT(*) FROM hits_oltp WHERE _id LIKE 'oltp-insert-%'",
            )[0][0][0]
            assert gen_count == 5

        result = _base_stage_result(
            engine=f"duckdb_{mode}",
            engine_version=adapter.engine_version(),
            durability_mode="ephemeral" if mode == "parquet_view" else "strict_durable",
            reopen_mode="in_memory" if mode == "parquet_view" else "cold_reopen",
            input_parquet_bytes=input_bytes,
            disk_wal_excluded_bytes=sizes.wal_excluded_bytes,
            disk_total_bytes=sizes.total_bytes,
            queries=outcomes,
            timings={
                "load_seconds": load_s,
                "compact_seconds": compact_s,
                "reopen_seconds": reopen_s,
                "extract_seconds": s3b["elapsed_seconds"],
                "query_total_seconds": sum(q_timings.values()),
                "query_seconds_by_id": q_timings,
            },
        )
        jsonschema.validate(instance=result.to_dict(), schema=schema)
    finally:
        adapter.close()


@pytest.mark.parametrize(
    "mode,streaming",
    [
        ("parquet_scan", False),
        ("parquet_scan", True),
        ("sorted_zstd", True),
    ],
)
def test_polars_modes_parity_and_schema(
    synthetic_parquet: Path,
    duckdb_reference: dict[str, tuple[str, int, list[tuple]]],
    tmp_path: Path,
    mode: str,
    streaming: bool,
) -> None:
    work_dir = tmp_path / f"polars_{mode}_{int(streaming)}"
    adapter = PolarsAdapter(mode=mode, streaming=streaming, row_group_size=122880)
    schema = _load_schema()
    input_bytes = synthetic_parquet.stat().st_size

    try:
        load_s = adapter.load(synthetic_parquet, work_dir)
        sorted_file = work_dir / "hits_sorted_zstd.parquet"
        if mode == "sorted_zstd":
            assert not sorted_file.exists(), "sorted_zstd should rewrite once in compact(), not load()"
        compact_s = adapter.compact()
        reopen_s = adapter.reopen(work_dir)
        sizes = adapter.disk_sizes(work_dir)

        if mode == "sorted_zstd":
            assert sorted_file.exists()
            assert pq.read_metadata(sorted_file).num_rows == 1000
            assert compact_s is not None and compact_s >= 0.0
        else:
            assert compact_s is None

        outcomes: list[QueryOutcome] = []
        q_timings: dict[str, float] = {}
        for qid in SPOTLIGHT_QUERY_IDS:
            t0 = time.perf_counter()
            rows, cols = adapter.run_query(qid, CLICKBENCH_QUERIES[qid])
            elapsed = time.perf_counter() - t0
            ref_digest, ref_count, ref_rows = duckdb_reference[qid]
            digest = _assert_query_parity(
                label=f"Polars {mode} streaming={streaming}",
                qid=qid,
                rows=rows,
                cols=cols,
                ref_digest=ref_digest,
                ref_count=ref_count,
                ref_rows=ref_rows,
            )
            q_timings[qid] = elapsed
            outcomes.append(
                QueryOutcome(
                    id=qid,
                    status="ok",
                    elapsed_seconds=elapsed,
                    row_count=len(rows),
                    result_sha256=digest,
                    offset_tie_sensitive=is_offset_tie_sensitive(qid),
                    cache_state="warm_only_no_root",
                )
            )

        s3b = adapter.run_stage_3b(STAGE_3B_COLUMNS, row_limit=100)
        assert s3b["status"] == "ok"
        assert s3b["row_count"] == 100
        assert s3b["column_names"] == list(STAGE_3B_COLUMNS)
        assert s3b["streaming"] is streaming

        s4b = adapter.run_stage_4b(num_lookups=10, num_inserts=10)
        assert s4b["status"] == "skipped_unsupported"

        result = _base_stage_result(
            engine=f"polars_{mode}",
            engine_version=adapter.engine_version(),
            durability_mode="ephemeral" if mode == "parquet_scan" else "strict_durable",
            reopen_mode="cold_reopen",
            input_parquet_bytes=input_bytes,
            disk_wal_excluded_bytes=sizes.wal_excluded_bytes,
            disk_total_bytes=sizes.total_bytes,
            queries=outcomes,
            timings={
                "load_seconds": load_s,
                "compact_seconds": compact_s,
                "reopen_seconds": reopen_s,
                "extract_seconds": s3b["elapsed_seconds"],
                "query_total_seconds": sum(q_timings.values()),
                "query_seconds_by_id": q_timings,
            },
        )
        jsonschema.validate(instance=result.to_dict(), schema=schema)
    finally:
        adapter.close()


@pytest.mark.parametrize("mode", ["wal_full", "wal_off"])
def test_sqlite_modes_parity_and_schema(
    synthetic_parquet: Path,
    duckdb_reference: dict[str, tuple[str, int, list[tuple]]],
    tmp_path: Path,
    mode: str,
) -> None:
    work_dir = tmp_path / f"sqlite_{mode}"
    adapter = SQLiteAdapter(mode=mode, batch_size=250)
    schema = _load_schema()
    input_bytes = synthetic_parquet.stat().st_size

    try:
        durability = "strict_durable" if mode == "wal_full" else "disable_wal"
        load_s = adapter.load(synthetic_parquet, work_dir, durability_mode=durability)
        compact_s = adapter.compact()
        reopen_s = adapter.reopen(work_dir)
        sizes = adapter.disk_sizes(work_dir)

        assert compact_s is not None and compact_s >= 0.0
        assert sizes.wal_excluded_bytes > 0
        assert sizes.total_bytes >= sizes.wal_excluded_bytes

        outcomes: list[QueryOutcome] = []
        q_timings: dict[str, float] = {}
        skipped_ids: set[str] = set()

        for qid in SPOTLIGHT_QUERY_IDS:
            t0 = time.perf_counter()
            try:
                rows, cols = adapter.run_query(qid, CLICKBENCH_QUERIES[qid])
            except SQLiteUnsupportedQueryError as exc:
                skipped_ids.add(qid)
                outcomes.append(
                    QueryOutcome(
                        id=qid,
                        status="skipped_unsupported",
                        elapsed_seconds=None,
                        row_count=None,
                        result_sha256=None,
                        offset_tie_sensitive=is_offset_tie_sensitive(qid),
                        cache_state="warm_only_no_root",
                        error=str(exc),
                    )
                )
                continue

            elapsed = time.perf_counter() - t0
            ref_digest, ref_count, ref_rows = duckdb_reference[qid]
            digest = _assert_query_parity(
                label=f"SQLite {mode}",
                qid=qid,
                rows=rows,
                cols=cols,
                ref_digest=ref_digest,
                ref_count=ref_count,
                ref_rows=ref_rows,
            )
            q_timings[qid] = elapsed
            outcomes.append(
                QueryOutcome(
                    id=qid,
                    status="ok",
                    elapsed_seconds=elapsed,
                    row_count=len(rows),
                    result_sha256=digest,
                    offset_tie_sensitive=is_offset_tie_sensitive(qid),
                    cache_state="warm_only_no_root",
                )
            )

        # Q42 (DATE_TRUNC), Q28 (REGEXP_REPLACE), Q18 (extract) are cleanly skipped.
        assert "Q42" in skipped_ids
        assert "Q28" in skipped_ids
        assert "Q18" in skipped_ids

        s3b = adapter.run_stage_3b(STAGE_3B_COLUMNS, row_limit=100)
        assert s3b["status"] == "ok"
        assert s3b["row_count"] == 100
        assert s3b["column_names"] == list(STAGE_3B_COLUMNS)
        assert s3b["extract_format"] == "fetchall"

        s4b_first = adapter.run_stage_4b(num_lookups=25, num_inserts=20, seed=42)
        assert s4b_first["status"] == "ok"
        assert s4b_first["lookups_found"] == 25
        assert s4b_first["inserts_committed"] == 20
        assert s4b_first["durable_inserts"] is True

        s4b = adapter.run_stage_4b(num_lookups=25, num_inserts=5, seed=42)
        assert s4b["status"] == "ok"
        assert s4b["lookups_found"] == 25
        assert s4b["inserts_committed"] == 5
        assert s4b["durable_inserts"] is True
        gen_count = adapter.run_query(
            "CHECK_OLTP",
            "SELECT COUNT(*) FROM hits_oltp WHERE _id GLOB 'oltp-insert-*'",
        )[0][0][0]
        assert gen_count == 5

        result = _base_stage_result(
            engine=f"sqlite_{mode}",
            engine_version=adapter.engine_version(),
            durability_mode=durability,
            reopen_mode="cold_reopen",
            input_parquet_bytes=input_bytes,
            disk_wal_excluded_bytes=sizes.wal_excluded_bytes,
            disk_total_bytes=sizes.total_bytes,
            queries=outcomes,
            timings={
                "load_seconds": load_s,
                "compact_seconds": compact_s,
                "reopen_seconds": reopen_s,
                "extract_seconds": s3b["elapsed_seconds"],
                "query_total_seconds": sum(q_timings.values()),
                "query_seconds_by_id": q_timings,
                "oltp_lookup_seconds": s4b["oltp_lookup_seconds"],
                "oltp_insert_seconds": s4b["oltp_insert_seconds"],
            },
        )
        jsonschema.validate(instance=result.to_dict(), schema=schema)
    finally:
        adapter.close()


def test_chdb_optional_guard(synthetic_parquet: Path, tmp_path: Path) -> None:
    adapter = ChDBAdapter()
    try:
        if not chdb_available():
            assert adapter.engine_version() == "not-installed"
            assert adapter.unavailable_result()["status"] == "skipped_unsupported"
            assert adapter.run_stage_3b(STAGE_3B_COLUMNS)["status"] == "skipped_unsupported"
            assert adapter.run_stage_4b()["status"] == "skipped_unsupported"
            with pytest.raises(NotImplementedError):
                adapter.load(synthetic_parquet, tmp_path / "chdb")
        else:
            adapter.load(synthetic_parquet, tmp_path / "chdb")
            rows, _ = adapter.run_query("Q00", CLICKBENCH_QUERIES["Q00"])
            assert rows == [(1000,)]
            for qid in ("Q18", "Q42"):
                q_rows, _ = adapter.run_query(qid, CLICKBENCH_QUERIES[qid])
                assert isinstance(q_rows, list)
    finally:
        adapter.close()


def test_chdb_view_sql_and_json_compact_decoding() -> None:
    int_sql = _build_hits_view_sql("/tmp/hits.parquet", "Int64")
    assert "toDateTime(EventTime, 'UTC') AS EventTime" in int_sql

    nullable_int_sql = _build_hits_view_sql("/tmp/hits.parquet", "Nullable(UInt64)")
    assert "toDateTime(EventTime, 'UTC') AS EventTime" in nullable_int_sql

    ts_sql = _build_hits_view_sql("/tmp/hits.parquet", "DateTime64(3, 'UTC')")
    assert "toDateTime(" not in ts_sql

    sample_payload = json.dumps(
        {
            "meta": [
                {"name": "c_u64", "type": "UInt64"},
                {"name": "c_i64", "type": "Nullable(Int64)"},
                {"name": "c_lc", "type": "LowCardinality(Int64)"},
                {"name": "c_null", "type": "UInt64"},
                {"name": "c_str", "type": "String"},
            ],
            "data": [["1000", "-42", "9007199254740993", None, "123"]],
        }
    )
    rows, cols = _decode_json_compact(sample_payload)
    assert cols == ["c_u64", "c_i64", "c_lc", "c_null", "c_str"]
    assert rows == [(1000, -42, 9007199254740993, None, "123")]
    assert type(rows[0][0]) is int
    assert type(rows[0][1]) is int
    assert type(rows[0][2]) is int
    assert rows[0][3] is None
    assert type(rows[0][4]) is str


def test_polars_streaming_v1_fallback() -> None:
    class _FakeV1LazyFrame:
        def __init__(self) -> None:
            self.calls: list[dict] = []

        def collect(self, **kwargs):
            self.calls.append(kwargs)
            if "engine" in kwargs:
                raise TypeError("collect() got an unexpected keyword argument 'engine'")
            return {"ok": True, "kwargs": kwargs}

    adapter = PolarsAdapter(mode="parquet_scan", streaming=True)
    lf = _FakeV1LazyFrame()
    result = adapter._collect(lf)
    assert result == {"ok": True, "kwargs": {"streaming": True}}
    assert lf.calls == [{"engine": "streaming"}, {"streaming": True}]


def test_duckdb_stage_3b_arrow_api_compat(
    synthetic_parquet: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FakeTable:
        num_rows = 2
        column_names = ["WatchID"]

    class _LegacyRel:
        def fetch_arrow_table(self):
            return _FakeTable()

    class _FakeConn:
        def sql(self, _query: str):
            return _LegacyRel()

        def close(self) -> None:
            pass

    adapter = DuckDBAdapter(mode="parquet_view")
    adapter._conn = _FakeConn()
    s3b = adapter.run_stage_3b(["WatchID"], row_limit=2)
    assert s3b["status"] == "ok"
    assert s3b["row_count"] == 2
    assert s3b["column_names"] == ["WatchID"]

    monkeypatch.setitem(sys.modules, "pyarrow", None)
    s3b_missing = adapter.run_stage_3b(["WatchID"], row_limit=2)
    assert s3b_missing["status"] == "skipped_unsupported"
    assert "pyarrow" in s3b_missing["error"].lower()


def test_sqlite_case_sensitive_like_parity_vs_duckdb(tmp_path: Path) -> None:
    import pyarrow as pa

    table = pa.table(
        {
            "WatchID": pa.array([1, 2, 3, 4], type=pa.int64()),
            "EventTime": pa.array([1373846400, 1373846401, 1373846402, 1373846403], type=pa.int64()),
            "EventDate": pa.array(["2013-07-15"] * 4, type=pa.string()),
            "UserID": pa.array([10, 20, 30, 40], type=pa.int64()),
            "SearchPhrase": pa.array(["alpha", "beta", "gamma", "delta"], type=pa.string()),
            "URL": pa.array(
                [
                    "https://GOOGLE.com/upper",
                    "https://google.com/lower",
                    "https://www.google.com/sub",
                    "https://WWW.GOOGLE.COM/UPPER",
                ],
                type=pa.string(),
            ),
            "Title": pa.array(
                [
                    "Google Upper URL",
                    "google lowercase title",
                    "Google Subdomain",
                    "GOOGLE ALL CAPS",
                ],
                type=pa.string(),
            ),
        }
    )
    parquet_path = tmp_path / "mixed_case_hits.parquet"
    pq.write_table(table, parquet_path)

    ddb = DuckDBAdapter(mode="persistent", threads=1)
    sq = SQLiteAdapter(mode="wal_full", batch_size=10)
    try:
        ddb.load(parquet_path, tmp_path / "ddb")
        sq.load(parquet_path, tmp_path / "sq")
        for qid in ("Q20", "Q21", "Q22", "Q23"):
            ddb_rows, ddb_cols = ddb.run_query(qid, CLICKBENCH_QUERIES[qid])
            sq_rows, sq_cols = sq.run_query(qid, CLICKBENCH_QUERIES[qid])
            assert canonical_result_sha256(sq_rows, columns=sq_cols) == canonical_result_sha256(
                ddb_rows, columns=ddb_cols
            ), f"Case-sensitive LIKE mismatch on {qid}"
    finally:
        ddb.close()
        sq.close()


def test_arrow_optional_scan_floor(
    synthetic_parquet: Path,
    duckdb_reference: dict[str, tuple[str, int, list[tuple]]],
    tmp_path: Path,
) -> None:
    adapter = ArrowAdapter()
    try:
        if not arrow_available():
            assert adapter.engine_version() == "not-installed"
            assert adapter.unavailable_result()["status"] == "skipped_unsupported"
            assert adapter.run_stage_3b(STAGE_3B_COLUMNS)["status"] == "skipped_unsupported"
            assert adapter.run_stage_4b()["status"] == "skipped_unsupported"
            return

        adapter.load(synthetic_parquet, tmp_path / "arrow")
        adapter.reopen(tmp_path / "arrow")
        rows, cols = adapter.run_query("Q00", CLICKBENCH_QUERIES["Q00"])
        digest = canonical_result_sha256(rows, columns=cols)
        assert digest == duckdb_reference["Q00"][0]

        with pytest.raises(NotImplementedError):
            adapter.run_query("Q09", CLICKBENCH_QUERIES["Q09"])

        s3b = adapter.run_stage_3b(STAGE_3B_COLUMNS, row_limit=100)
        assert s3b["status"] == "ok"
        assert s3b["row_count"] == 100
        assert s3b["column_names"] == list(STAGE_3B_COLUMNS)
        assert s3b["extract_format"] == "pyarrow_table"

        s4b = adapter.run_stage_4b()
        assert s4b["status"] == "skipped_unsupported"
    finally:
        adapter.close()
