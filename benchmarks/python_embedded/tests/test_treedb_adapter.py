"""Unit and integration tests for TreeDBAdapter and Stage 4C go_control."""

from __future__ import annotations

import datetime as dt
import json
import sys
from pathlib import Path
from typing import Any

import jsonschema
import pytest

PKG_DIR = Path(__file__).resolve().parent.parent
if str(PKG_DIR) not in sys.path:
    sys.path.insert(0, str(PKG_DIR))

from adapters import treedb_adapter  # noqa: E402
from adapters.treedb_adapter import (  # noqa: E402
    REOPEN_MODE_READ_ONLY_V1,
    REOPEN_MODE_WRITABLE_V1,
    TreeDBAdapter,
    build_hits_create_table_ddl,
    build_hits_ddl_for_parquet,
    convert_rows_to_arrow,
    is_treedb_available,
    normalize_durability_mode,
)
from datasets import generate_synthetic_dataset  # noqa: E402
from go_control.run_control import (  # noqa: E402
    build_clickbench_command,
    build_control_env,
    map_go_profile,
    normalize_control_report,
    normalize_go_engine,
    run_go_control,
    validate_query_selection,
)
from queries import (  # noqa: E402
    CLICKBENCH_QUERIES,
    SPOTLIGHT_QUERY_IDS,
    STAGE_3B_COLUMNS,
    canonical_result_sha256,
    results_match,
)


class _FakeQueryResult:
    def __init__(self, rows: list[tuple[Any, ...]], columns: list[tuple[str, str]] | None = None) -> None:
        self._rows = list(rows)
        self.columns = list(columns) if columns is not None else []
        self.rowcount = len(self._rows)
        self._idx = 0

    def fetchall(self) -> list[tuple[Any, ...]]:
        out = self._rows[self._idx :]
        self._idx = len(self._rows)
        return out

    def fetchone(self) -> tuple[Any, ...] | None:
        if self._idx >= len(self._rows):
            return None
        row = self._rows[self._idx]
        self._idx += 1
        return row


class _FakeCollection:
    def __init__(self, log: list[tuple[str, Any]], gc_error: str = "") -> None:
        self._log = log
        self._gc_error = gc_error

    def __enter__(self) -> "_FakeCollection":
        return self

    def __exit__(self, *_args: Any) -> bool:
        return False

    def compact_column_store(self, **kwargs: Any) -> dict[str, Any]:
        self._log.append(("compact_column_store", dict(kwargs)))
        return {
            "compacted": True,
            "parts_before": 4,
            "parts_after": 1,
            "asset_gc_ran": True,
            "asset_gc_error": self._gc_error,
        }


class _FakeDB:
    def __init__(self, log: list[tuple[str, Any]], gc_error: str = "") -> None:
        self._log = log
        self._gc_error = gc_error
        self._oltp_rows: dict[str, tuple[Any, ...]] = {}

    def __enter__(self) -> "_FakeDB":
        return self

    def __exit__(self, *_args: Any) -> bool:
        self.close()
        return False

    def execute(self, sql: str, params: Any = None) -> _FakeQueryResult:
        self._log.append(("execute", sql, params))
        upper = sql.strip().upper()
        if upper.startswith("INSERT INTO HITS_OLTP") and params is not None:
            row = tuple(params)
            self._oltp_rows[str(row[0])] = row
            return _FakeQueryResult([])
        if upper.startswith("SELECT _ID, USER_ID") and params is not None:
            row = self._oltp_rows.get(str(params[0]))
            return _FakeQueryResult([row] if row is not None else [])
        if upper.startswith("SELECT WATCHID, EVENTTIME"):
            return _FakeQueryResult(
                [
                    (
                        5000000000,
                        "2013-07-14T12:00:00",
                        "2013-07-14",
                        62,
                        435090932899640449,
                        213,
                        "treedb benchmark",
                        "https://www.google.com/search?q=treedb",
                    )
                ],
                [(c, "") for c in STAGE_3B_COLUMNS],
            )
        if upper.startswith("SELECT COUNT(*) FROM HITS"):
            return _FakeQueryResult([(1000,)], [("COUNT(*)", "")])
        return _FakeQueryResult([])

    def collection(self, name: str) -> _FakeCollection:
        self._log.append(("collection", name))
        return _FakeCollection(self._log, gc_error=self._gc_error)

    def checkpoint(self) -> None:
        self._log.append(("checkpoint", None))

    def compact_storage(self) -> str:
        self._log.append(("compact_storage", None))
        return '{"ok":true}'

    def close(self) -> None:
        self._log.append(("close", None))


class _FakeTreeDBModule:
    def __init__(self, gc_error: str = "") -> None:
        self.log: list[tuple[str, Any]] = []
        self.gc_error = gc_error

    def engine_version(self) -> str:
        return "v0.1.24"

    def open(self, path: str, **kwargs: Any) -> _FakeDB:
        self.log.append(("open", path, dict(kwargs)))
        return _FakeDB(self.log, gc_error=self.gc_error)


def test_import_guard_without_wheel(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(treedb_adapter, "_treedb", None)
    assert is_treedb_available() is False
    adapter = TreeDBAdapter()
    with pytest.raises(ImportError, match="treedb-embedded"):
        adapter.engine_version()


def test_durability_mode_normalization() -> None:
    assert normalize_durability_mode("command_wal_durable") == ("command_wal_durable", "strict_durable")
    assert normalize_durability_mode("strict_durable") == ("command_wal_durable", "strict_durable")
    assert normalize_durability_mode("no_wal_fast") == ("no_wal_fast", "disable_wal")
    assert normalize_durability_mode("disable_wal") == ("no_wal_fast", "disable_wal")
    assert normalize_durability_mode("command_wal_relaxed") == ("command_wal_relaxed", "relaxed_sync")
    with pytest.raises(ValueError, match="Unsupported durability_mode"):
        normalize_durability_mode("bogus_mode")


def test_build_hits_ddl_for_column_store() -> None:
    ddl = build_hits_create_table_ddl()
    assert "CREATE TABLE hits (" in ddl
    assert "ENGINE = column WITH (omit_primary_key_index = true) ORDER BY (CounterID, EventDate, UserID)" in ddl
    assert "PRIMARY KEY" not in ddl


def test_mock_adapter_full_lifecycle(tmp_path: Path) -> None:
    parquet_path = generate_synthetic_dataset(tmp_path / "hits_synthetic_1k.parquet", num_rows=20)
    db_dir = tmp_path / "treedb_dir"
    fake_mod = _FakeTreeDBModule()
    adapter = TreeDBAdapter(treedb_module=fake_mod, workers=2)

    assert adapter.engine_version() == "v0.1.24"
    load_sec = adapter.load(parquet_path, db_dir, durability_mode="command_wal_durable")
    assert load_sec >= 0.0

    # Verify open used sizing="columnar" and copy_from_roots.
    open_calls = [entry for entry in fake_mod.log if entry[0] == "open"]
    assert len(open_calls) == 1
    assert open_calls[0][2]["sizing"] == "columnar"
    assert open_calls[0][2]["profile"] == "command_wal_durable"
    assert open_calls[0][2]["allow_copy_from_file"] is True
    assert str(parquet_path.resolve().parent) in open_calls[0][2]["copy_from_roots"]

    # Verify COPY ... WITH (FORMAT parquet, WORKERS 2).
    exec_sqls = [entry[1] for entry in fake_mod.log if entry[0] == "execute"]
    assert any("ENGINE = column WITH (omit_primary_key_index = true)" in s for s in exec_sqls)
    assert any("COPY hits FROM" in s and "FORMAT parquet" in s and "WORKERS 2" in s for s in exec_sqls)

    # Compact invokes compact_column_store + compact_storage.
    compact_sec = adapter.compact()
    assert compact_sec >= 0.0
    compact_calls = [entry for entry in fake_mod.log if entry[0] == "compact_column_store"]
    assert len(compact_calls) == 1
    assert compact_calls[0][1] == {
        "merge_insert_only_parts": True,
        "global_sort_merge": True,
        "typed_column_compression": "auto",
        "auto_codec_profile": "balanced",
        "run_asset_gc": True,
    }
    assert any(entry[0] == "compact_storage" for entry in fake_mod.log)

    # Default reopen stays writable (for mutating stages 2, 4A, 4B).
    reopen_sec = adapter.reopen(db_dir)
    assert reopen_sec >= 0.0
    assert adapter.reopen_mode == REOPEN_MODE_WRITABLE_V1
    reopen_calls = [entry for entry in fake_mod.log if entry[0] == "open"]
    assert reopen_calls[-1][2]["read_only"] is False

    # Opt-in read_only=True reopen (used by Stages 3A/3B) prefers read_only_v1.
    reopen_ro_sec = adapter.reopen(db_dir, read_only=True)
    assert reopen_ro_sec >= 0.0
    assert adapter.reopen_mode == REOPEN_MODE_READ_ONLY_V1
    reopen_calls = [entry for entry in fake_mod.log if entry[0] == "open"]
    assert reopen_calls[-1][2]["read_only"] is True

    # Disk usage excludes wal/.
    (db_dir / "wal").mkdir(exist_ok=True)
    (db_dir / "data.bin").write_bytes(b"a" * 100)
    (db_dir / "wal" / "0001.log").write_bytes(b"b" * 250)
    usage = adapter.disk_usage()
    assert usage.wal_excluded_bytes == 100
    assert usage.total_bytes == 350

    # Query execution.
    rows, cols = adapter.run_query("Q00", CLICKBENCH_QUERIES["Q00"])
    assert rows == [(1000,)]
    assert cols == ["COUNT(*)"]

    # Stage 3B projected extract falls back cleanly to fetchall() on legacy fake handle.
    s3b = adapter.run_stage_3b(STAGE_3B_COLUMNS)
    assert s3b["status"] == "ok"
    assert s3b["row_count"] == 1
    assert s3b["extract_format"] == "fetchall"
    assert s3b["schema_cast_source"] == "manifest_explicit"
    assert s3b["pyarrow_available"] is True

    # Stage 4B hits_oltp (no standalone BEGIN/COMMIT/ROLLBACK).
    s4b = adapter.run_stage_4b(num_lookups=5, num_inserts=5, seed=123)
    assert s4b["status"] == "ok"
    assert s4b["lookup_hits"] == 5
    assert s4b["num_inserts"] == 5
    assert s4b["transaction_mode"] == "autocommit_cabi_v1"
    all_sqls = [entry[1].strip().upper() for entry in fake_mod.log if entry[0] == "execute"]
    assert not any(s.startswith(("BEGIN", "COMMIT", "ROLLBACK")) for s in all_sqls)
    assert any("CREATE TABLE IF NOT EXISTS HITS_OLTP" in s and "ENGINE = ROW" in s for s in all_sqls)
    assert any("CREATE INDEX IF NOT EXISTS IDX_HITS_OLTP_USER_ID" in s for s in all_sqls)

    adapter.close()


def test_compact_raises_loudly_on_asset_gc_error(tmp_path: Path) -> None:
    parquet_path = generate_synthetic_dataset(tmp_path / "hits_synthetic_1k.parquet", num_rows=5)
    fake_mod = _FakeTreeDBModule(gc_error="stale manifest retry limit exceeded")
    adapter = TreeDBAdapter(treedb_module=fake_mod)
    adapter.load(parquet_path, tmp_path / "db")
    with pytest.raises(RuntimeError, match="asset GC failed"):
        adapter.compact()
    adapter.close()


def test_convert_rows_to_arrow_explicit_types() -> None:
    pa = pytest.importorskip("pyarrow")
    table = convert_rows_to_arrow(
        [(5000000000, "2013-07-14T12:00:00", "2013-07-14", 62, 435090932899640449, 213, "hi", "https://x")],
        STAGE_3B_COLUMNS,
    )
    assert table.schema.field("WatchID").type == pa.int64()
    assert table.schema.field("EventTime").type == pa.timestamp("s", tz="UTC")
    assert table.schema.field("EventDate").type == pa.date32()
    assert table.schema.field("CounterID").type == pa.int32()
    assert table.schema.field("URL").type == pa.string()


def test_go_control_profile_mapping_and_schema_validation() -> None:
    assert map_go_profile("command_wal_durable") == "durable"
    assert map_go_profile("strict_durable") == "durable"
    assert map_go_profile("no_wal_fast") == "fast"
    assert map_go_profile("disable_wal") == "fast"
    with pytest.raises(ValueError, match="unsupported"):
        map_go_profile("command_wal_relaxed")
    with pytest.raises(ValueError, match="unsupported"):
        map_go_profile("relaxed_sync")
    with pytest.raises(ValueError, match="Unsupported"):
        map_go_profile("unknown_profile")

    env = build_control_env(block_cache_mb=256, gomemlimit="4GiB", base_env={"PATH": "/usr/bin"})
    assert env["TREEDB_COLUMN_BLOCK_CACHE_MB"] == "256"
    assert env["GOMEMLIMIT"] == "4GiB"

    cmd = build_clickbench_command(
        "/usr/local/bin/clickbench_treedb",
        "/tmp/db",
        "/tmp/out.json",
        profile="command_wal_durable",
        max_memory_gb=6,
        queries="0,4",
        tries=2,
    )
    assert "-profile" in cmd and cmd[cmd.index("-profile") + 1] == "durable"
    assert "-skip-load" in cmd
    assert "-max-memory-gb" in cmd and cmd[cmd.index("-max-memory-gb") + 1] == "6"

    raw_report = {
        "db_dir": "/tmp/db",
        "engine": "column",
        "profile": "durable",
        "disk_total_bytes": 4096,
        "disk_wal_excl_bytes": 2048,
        "queries": [
            {"index": 0, "name": "Q0", "status": "ok", "result_rows": 1, "median_sec": 0.012},
            {"index": 4, "name": "Q4", "status": "ok", "result_rows": 1, "median_sec": 0.025},
        ],
    }
    normalized = normalize_control_report(
        raw_report,
        tier="synthetic",
        input_parquet_bytes=1024,
        engine_version="v0.1.24",
        block_cache_mb=256,
        gomemlimit="4GiB",
        max_memory_gb=6,
    )
    assert normalized["status"] == "ok"
    assert normalized["durability_mode"] == "strict_durable"
    assert normalized["metadata"]["stage_1_parquet_load_status"] == "skipped_unsupported"
    assert [q["id"] for q in normalized["queries"]] == ["Q00", "Q04"]

    schema = json.loads((PKG_DIR / "result.schema.json").read_text(encoding="utf-8"))
    jsonschema.validate(instance=normalized, schema=schema)


def test_stage_4b_rejects_profile_mismatch_on_open_handle(tmp_path: Path) -> None:
    parquet_path = generate_synthetic_dataset(tmp_path / "hits_synthetic_1k.parquet", num_rows=5)
    fake_mod = _FakeTreeDBModule()
    adapter = TreeDBAdapter(treedb_module=fake_mod)
    adapter.load(parquet_path, tmp_path / "db", durability_mode="command_wal_durable")
    exec_count_before = sum(1 for entry in fake_mod.log if entry[0] == "execute")

    with pytest.raises(ValueError, match="does not match open handle profile"):
        adapter.run_stage_4b(num_lookups=2, num_inserts=2, durability_mode="no_wal_fast")

    # No writes or DDL executed before rejecting.
    assert sum(1 for entry in fake_mod.log if entry[0] == "execute") == exec_count_before

    # Defaulting (durability_mode=None) reuses the handle's actual profile.
    s4b = adapter.run_stage_4b(num_lookups=2, num_inserts=2)
    assert s4b["profile"] == "command_wal_durable"
    assert s4b["durability_mode"] == "strict_durable"
    exec_sqls = [entry[1] for entry in fake_mod.log if entry[0] == "execute"]
    assert any("DELETE FROM hits_oltp WHERE _id LIKE 'oltp-insert-%'" in sql for sql in exec_sqls)
    assert any("DELETE FROM hits_oltp WHERE _id = $1" in sql for sql in exec_sqls)

    # Reject explicit work_dir pointing to a different directory on an open handle.
    other_dir = tmp_path / "other_db"
    exec_count_before_dir = sum(1 for entry in fake_mod.log if entry[0] == "execute")
    with pytest.raises(ValueError, match="does not match open handle work_dir"):
        adapter.run_stage_4b(num_lookups=2, num_inserts=2, work_dir=other_dir)
    assert sum(1 for entry in fake_mod.log if entry[0] == "execute") == exec_count_before_dir
    adapter.close()


def test_stage_4b_reports_actual_effective_sizing(tmp_path: Path) -> None:
    parquet_path = generate_synthetic_dataset(tmp_path / "hits_synthetic_1k.parquet", num_rows=5)
    fake_mod = _FakeTreeDBModule()
    adapter = TreeDBAdapter(sizing="embedded", treedb_module=fake_mod)
    adapter.load(parquet_path, tmp_path / "db", durability_mode="command_wal_durable")

    s4b = adapter.run_stage_4b(num_lookups=2, num_inserts=2)
    assert s4b["sizing"] == "embedded"
    adapter.close()

    # Opening a fresh handle via Stage 4B forces STAGE_4B_SIZING_CHOICE ('columnar').
    fresh_adapter = TreeDBAdapter(sizing="embedded", treedb_module=fake_mod)
    s4b_fresh = fresh_adapter.run_stage_4b(
        num_lookups=2,
        num_inserts=2,
        work_dir=tmp_path / "db_fresh",
        durability_mode="no_wal_fast",
    )
    assert s4b_fresh["sizing"] == "columnar"
    assert s4b_fresh["profile"] == "no_wal_fast"
    assert s4b_fresh["durability_mode"] == "disable_wal"
    fresh_adapter.close()


def test_go_control_rejects_fast_for_durable_only_engines() -> None:
    assert normalize_go_engine("  Column  ") == "column"
    for engine in ("column", "COLUMN", " column_shredded ", "Hybrid"):
        for profile in ("fast", "no_wal_fast", "disable_wal"):
            with pytest.raises(ValueError, match="forces durable mode"):
                build_clickbench_command(
                    "/usr/local/bin/clickbench_treedb",
                    "/tmp/db",
                    "/tmp/out.json",
                    profile=profile,
                    engine=engine,
                )

    # Non-durable-only engines still allow fast mode.
    cmd = build_clickbench_command(
        "/usr/local/bin/clickbench_treedb",
        "/tmp/db",
        "/tmp/out.json",
        profile="no_wal_fast",
        engine=" ROW ",
    )
    assert cmd[cmd.index("-engine") + 1] == "row"
    assert cmd[cmd.index("-profile") + 1] == "fast"


def test_go_control_rejects_cold_cache_state() -> None:
    raw_report = {
        "db_dir": "/tmp/db",
        "engine": "column",
        "profile": "durable",
        "queries": [
            {"index": 0, "name": "Q0", "status": "ok", "result_rows": 1, "median_sec": 0.012},
        ],
    }
    with pytest.raises(ValueError, match="cache_state='cold' is rejected"):
        normalize_control_report(
            raw_report,
            tier="synthetic",
            input_parquet_bytes=1024,
            cache_state="cold",
        )
    with pytest.raises(ValueError, match="cache_state='cold' is rejected"):
        run_go_control(
            "/usr/local/bin/clickbench_treedb",
            "/tmp/db",
            tier="synthetic",
            input_parquet_bytes=1024,
            cache_state="cold",
        )


def test_go_control_rejects_empty_and_duplicate_query_selections() -> None:
    assert validate_query_selection("all") == "all"
    assert validate_query_selection("0, 4") == "0,4"
    assert validate_query_selection("Q0,Q4") == "0,4"

    for bad in ("", "   ", ",", " , , "):
        with pytest.raises(ValueError, match="non-empty|resolves to no query IDs"):
            validate_query_selection(bad)
        with pytest.raises(ValueError, match="non-empty|resolves to no query IDs"):
            build_clickbench_command(
                "/usr/local/bin/clickbench_treedb",
                "/tmp/db",
                "/tmp/out.json",
                queries=bad,
            )

    for dup in ("0,0", "0, 0", "Q0,0"):
        with pytest.raises(ValueError, match="duplicate query ID"):
            validate_query_selection(dup)
        with pytest.raises(ValueError, match="duplicate query ID"):
            build_clickbench_command(
                "/usr/local/bin/clickbench_treedb",
                "/tmp/db",
                "/tmp/out.json",
                queries=dup,
            )

    with pytest.raises(ValueError, match="contains no queries"):
        normalize_control_report(
            {"db_dir": "/tmp/db", "engine": "column", "profile": "durable", "queries": []},
            tier="synthetic",
            input_parquet_bytes=1024,
        )

    with pytest.raises(ValueError, match="Duplicate query ID"):
        normalize_control_report(
            {
                "db_dir": "/tmp/db",
                "engine": "column",
                "profile": "durable",
                "queries": [
                    {"index": 0, "name": "Q0", "status": "ok", "result_rows": 1, "median_sec": 0.01},
                    {"index": 0, "name": "Q0", "status": "ok", "result_rows": 1, "median_sec": 0.02},
                ],
            },
            tier="synthetic",
            input_parquet_bytes=1024,
        )


def test_live_treedb_adapter_synthetic_end_to_end(tmp_path: Path) -> None:
    if not is_treedb_available():
        pytest.skip("treedb-embedded wheel is not installed in this environment")

    parquet_path = generate_synthetic_dataset(tmp_path / "hits_synthetic_1k.parquet", num_rows=1000)
    db_dir = tmp_path / "treedb_command_wal_durable"
    adapter = TreeDBAdapter(profile="command_wal_durable", workers=2)
    try:
        load_sec = adapter.load(parquet_path, db_dir, durability_mode="command_wal_durable")
        assert load_sec >= 0.0
        compact_sec = adapter.compact()
        assert compact_sec >= 0.0
        assert adapter.last_compact_stats is not None
        assert adapter.last_compact_stats.get("asset_gc_error", "") == ""

        reopen_sec = adapter.reopen(db_dir)
        assert reopen_sec >= 0.0
        assert adapter.reopen_mode in (REOPEN_MODE_READ_ONLY_V1, REOPEN_MODE_WRITABLE_V1)

        usage = adapter.disk_usage()
        assert usage.total_bytes >= usage.wal_excluded_bytes
        assert usage.wal_excluded_bytes > 0

        rows, cols = adapter.run_query("Q00", CLICKBENCH_QUERIES["Q00"])
        assert rows == [(1000,)]

        # Cross-check spotlight queries against DuckDB if installed.
        # Q18 and Q32 have all-equal counts on the 1k synthetic fixture (no tie-breaker
        # in ORDER BY), so verify row counts and equal-count ties for those two and
        # exact canonical digest parity for the remaining 8 spotlight queries.
        duckdb = pytest.importorskip("duckdb")
        tie_only_on_synthetic = {"Q18", "Q32"}
        con = duckdb.connect()
        con.execute(f"CREATE TABLE hits AS SELECT * FROM read_parquet('{parquet_path}')")
        for qid in SPOTLIGHT_QUERY_IDS:
            sql = CLICKBENCH_QUERIES[qid]
            t_rows, t_cols = adapter.run_query(qid, sql)
            d_cur = con.execute(sql)
            d_cols = [desc[0] for desc in d_cur.description] if d_cur.description else None
            d_rows = d_cur.fetchall()
            if qid in tie_only_on_synthetic:
                assert len(t_rows) == len(d_rows) == 10
                continue
            assert results_match(t_rows, d_rows, columns=t_cols or d_cols), (
                f"{qid} mismatch vs DuckDB: treedb={t_rows[:3]} duckdb={d_rows[:3]}"
            )
            assert canonical_result_sha256(t_rows, columns=t_cols) == canonical_result_sha256(
                d_rows, columns=d_cols
            ), f"{qid} canonical digest mismatch vs DuckDB"
        con.close()

        # Stage 3B projected extract.
        s3b = adapter.run_stage_3b(STAGE_3B_COLUMNS)
        assert s3b["status"] == "ok"
        assert s3b["row_count"] == 1000

        # Stage 4B mixed workload on hits_oltp.
        s4b = adapter.run_stage_4b(num_lookups=50, num_inserts=50, seed=20261222)
        assert s4b["status"] == "ok"
        assert s4b["lookup_hits"] == 50
        assert s4b["num_inserts"] == 50
    finally:
        adapter.close()


def test_live_treedb_no_wal_fast_behavior(tmp_path: Path) -> None:
    if not is_treedb_available():
        pytest.skip("treedb-embedded wheel is not installed in this environment")

    parquet_path = generate_synthetic_dataset(tmp_path / "hits_synthetic_1k.parquet", num_rows=100)
    # ENGINE = column enforces durable-only in treedb.dev v0.1.24.
    col_adapter = TreeDBAdapter(profile="no_wal_fast", workers=2)
    try:
        with pytest.raises(Exception, match="durable-only"):
            col_adapter.load(parquet_path, tmp_path / "col_fast", durability_mode="no_wal_fast")
    finally:
        col_adapter.close()

    # ENGINE = row (Stage 4B) runs cleanly under no_wal_fast.
    row_adapter = TreeDBAdapter(profile="no_wal_fast", workers=2)
    try:
        s4b = row_adapter.run_stage_4b(
            num_lookups=25,
            num_inserts=25,
            seed=20261222,
            work_dir=tmp_path / "row_fast",
            durability_mode="no_wal_fast",
        )
        assert s4b["status"] == "ok"
        assert s4b["durability_mode"] == "disable_wal"
        assert s4b["lookup_hits"] == 25
        assert s4b["num_inserts"] == 25
    finally:
        row_adapter.close()


def test_go_control_main_returns_nonzero_on_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from go_control import run_control as rc

    out_file = tmp_path / "control.json"
    monkeypatch.setattr(
        rc,
        "run_go_control",
        lambda *args, **kwargs: {"status": "error", "stage": "4C", "error": "timeout"},
    )
    code = rc.main(
        [
            "--binary",
            "/usr/local/bin/clickbench_treedb",
            "--db-dir",
            str(tmp_path / "db"),
            "--tier",
            "synthetic",
            "--out",
            str(out_file),
        ]
    )
    assert code == 1
    assert out_file.exists()
    assert json.loads(out_file.read_text(encoding="utf-8"))["status"] == "error"


def test_reopen_falls_back_to_writable_on_kv_only_wheel(tmp_path: Path) -> None:
    parquet_path = generate_synthetic_dataset(tmp_path / "hits_synthetic_1k.parquet", num_rows=5)
    log: list[tuple[str, Any]] = []

    class _KVOnlyReadOnlyDB(_FakeDB):
        def execute(self, sql: str, params: Any = None) -> _FakeQueryResult:
            if sql.strip().upper() == "SELECT 1":
                raise RuntimeError(
                    "treedb: collections and SQL require a writable database in v1 (read_only=true is KV-only)"
                )
            return super().execute(sql, params)

    class _LegacyMod:
        def engine_version(self) -> str:
            return "v0.1.24"

        def open(self, path: str, **kwargs: Any) -> _FakeDB:
            log.append(("open", path, dict(kwargs)))
            if kwargs.get("read_only"):
                return _KVOnlyReadOnlyDB(log)
            return _FakeDB(log)

    adapter = TreeDBAdapter(treedb_module=_LegacyMod())
    adapter.load(parquet_path, tmp_path / "db")
    adapter.reopen(tmp_path / "db", read_only=True)
    assert adapter.reopen_mode == REOPEN_MODE_WRITABLE_V1
    open_calls = [entry[2]["read_only"] for entry in log if entry[0] == "open"]
    assert open_calls == [False, True, False]
    adapter.close()


def test_stage_3b_prefers_execute_arrow_and_falls_back_to_execute_columns(tmp_path: Path) -> None:
    pa = pytest.importorskip("pyarrow")
    import struct

    parquet_path = generate_synthetic_dataset(tmp_path / "hits_synthetic_1k.parquet", num_rows=5)

    # 1. Wheel with execute_arrow() returns Arrow C stream.
    class _ArrowDB(_FakeDB):
        def execute_arrow(self, sql: str, params: Any = None) -> Any:
            self._log.append(("execute_arrow", sql, params))
            return pa.table(
                {
                    "WatchID": pa.array([5000000000], type=pa.int64()),
                    "EventTime": pa.array([dt.datetime(2013, 7, 14, 12, 0, tzinfo=dt.timezone.utc)], type=pa.timestamp("s", tz="UTC")),
                    "EventDate": pa.array([dt.date(2013, 7, 14)], type=pa.date32()),
                    "CounterID": pa.array([62], type=pa.int32()),
                    "UserID": pa.array([435090932899640449], type=pa.int64()),
                    "RegionID": pa.array([213], type=pa.int32()),
                    "SearchPhrase": pa.array(["treedb"], type=pa.string()),
                    "URL": pa.array(["https://example.com"], type=pa.string()),
                }
            )

    class _ArrowMod:
        def __init__(self) -> None:
            self.log: list[tuple[str, Any]] = []

        def engine_version(self) -> str:
            return "v0.1.25"

        def open(self, path: str, **kwargs: Any) -> _FakeDB:
            self.log.append(("open", path, dict(kwargs)))
            return _ArrowDB(self.log)

    arrow_mod = _ArrowMod()
    adapter = TreeDBAdapter(treedb_module=arrow_mod)
    adapter.load(parquet_path, tmp_path / "arrow_db")
    s3b = adapter.run_stage_3b(STAGE_3B_COLUMNS)
    assert s3b["status"] == "ok"
    assert s3b["row_count"] == 1
    assert s3b["extract_format"] == "arrow_c_stream"
    assert s3b["schema_cast_source"] == "arrow_c_stream"
    assert s3b["pyarrow_available"] is True
    assert s3b["arrow_nbytes"] and s3b["arrow_nbytes"] > 0
    assert any(entry[0] == "execute_arrow" for entry in arrow_mod.log)
    adapter.close()

    # 2. Wheel without execute_arrow() but with execute_columns().
    # Includes CounterID (logical INTEGER -> int32) stored physically as int64.
    class _ColumnsDB(_FakeDB):
        def execute_columns(self, sql: str, params: Any = None) -> dict[str, Any]:
            self._log.append(("execute_columns", sql, params))
            return {
                "num_rows": 2,
                "columns": [
                    {
                        "name": "WatchID",
                        "type": "BIGINT",
                        "kind": "int64",
                        "null_bitmap": None,
                        "data": struct.pack("<2q", 11, 22),
                        "offsets": None,
                    },
                    {
                        "name": "CounterID",
                        "type": "INTEGER",
                        "kind": "int64",
                        "null_bitmap": None,
                        "data": struct.pack("<2q", 62, 101),
                        "offsets": None,
                    },
                    {
                        "name": "SearchPhrase",
                        "type": "TEXT",
                        "kind": "utf8",
                        "null_bitmap": None,
                        "data": b"abxyz",
                        "offsets": struct.pack("<3I", 0, 2, 5),
                    },
                ],
            }

    class _ColumnsMod:
        def __init__(self) -> None:
            self.log: list[tuple[str, Any]] = []

        def engine_version(self) -> str:
            return "v0.1.24"

        def open(self, path: str, **kwargs: Any) -> _FakeDB:
            self.log.append(("open", path, dict(kwargs)))
            return _ColumnsDB(self.log)

    cols_mod = _ColumnsMod()
    col_adapter = TreeDBAdapter(treedb_module=cols_mod)
    col_adapter.load(parquet_path, tmp_path / "cols_db")
    s3b_cols = col_adapter.run_stage_3b(["WatchID", "CounterID", "SearchPhrase"])
    assert s3b_cols["status"] == "ok"
    assert s3b_cols["row_count"] == 2
    assert s3b_cols["extract_format"] == "execute_columns"
    assert s3b_cols["schema_cast_source"] == "database_type_name"
    assert s3b_cols["pyarrow_available"] is True
    # WatchID: 2*8=16B, CounterID casted int64->int32: 2*4=8B (un-casted int64 would be +8B = 45B).
    assert s3b_cols["arrow_nbytes"] == 37
    assert any(entry[0] == "execute_columns" for entry in cols_mod.log)
    col_adapter.close()

    # 3. Wheel with fetchall() only, but native DatabaseTypeName populated in res.columns.
    class _TypedRowsDB(_FakeDB):
        def execute(self, sql: str, params: Any = None) -> _FakeQueryResult:
            if sql.strip().upper().startswith("SELECT WATCHID, COUNTERID"):
                return _FakeQueryResult(
                    [(100, 62)],
                    [("WatchID", "BIGINT"), ("CounterID", "INTEGER")],
                )
            return super().execute(sql, params)

    class _TypedMod:
        def __init__(self) -> None:
            self.log: list[tuple[str, Any]] = []

        def engine_version(self) -> str:
            return "v0.1.25"

        def open(self, path: str, **kwargs: Any) -> _FakeDB:
            self.log.append(("open", path, dict(kwargs)))
            return _TypedRowsDB(self.log)

    typed_adapter = TreeDBAdapter(treedb_module=_TypedMod())
    typed_adapter.load(parquet_path, tmp_path / "typed_db")
    s3b_typed = typed_adapter.run_stage_3b(["WatchID", "CounterID"])
    assert s3b_typed["status"] == "ok"
    assert s3b_typed["extract_format"] == "fetchall"
    assert s3b_typed["schema_cast_source"] == "database_type_name"
    typed_adapter.close()
