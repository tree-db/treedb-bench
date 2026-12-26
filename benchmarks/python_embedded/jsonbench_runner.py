"""Isolated subprocess CLI runner for the JSONBench Bluesky Python embedded benchmark pack.

Evaluates embedded Python engines on Bluesky Firehose NDJSON (``jb-synthetic``,
``jb-1m``, ``jb-10m``) across:
- Stage 1: NDJSON ingest & durable disk footprint (WAL-excluded vs total)
- Stage 2: Compaction / checkpoint & post-compaction disk footprint
- Stage 3A: Official JSONBench Q1-Q5 analytical queries (warm tries, DuckDB SHA-256 parity)
- Stage 3B: Projected Arrow / DataFrame extract (full on jb-synthetic/jb-1m, 1M rows on jb-10m)
- Stage 4B: Mixed JSON OLTP (1k point lookups + 1k durable single-row JSON inserts)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Mapping, Sequence

_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

from jsonbench_datasets import (  # noqa: E402
    DEFAULT_SYNTHETIC_JSONBENCH_ROWS,
    JSONBENCH_TIERS,
    resolve_jsonbench_dataset,
)
from jsonbench_queries import (  # noqa: E402
    JSONBENCH_OLTP_DDL_DUCKDB,
    JSONBENCH_OLTP_DDL_SQLITE,
    JSONBENCH_OLTP_DDL_TREEDB,
    JSONBENCH_OLTP_TABLE_NAME,
    JSONBENCH_QUERIES,
    JSONBENCH_QUERY_MAP,
    JSONBENCH_STAGE_3B_COLUMNS,
    JSONBENCH_TABLE_NAME,
    build_jsonbench_oltp_workload,
    canonical_jsonbench_sha256,
    jsonbench_stage_3b_row_limit_for_tier,
    treedb_bluesky_collection_meta_json,
)
from metrics import (  # noqa: E402
    detect_memory_limit_bytes,
    dir_size_bytes,
    peak_rss_bytes,
    read_vmstat_swap,
    swap_delta,
    try_drop_caches,
)
from runner import (  # noqa: E402
    _atomic_write_text,
    collect_git_info,
    collect_hardware,
    is_isolated_python,
)

try:
    import treedb as _treedb  # type: ignore
except ImportError:  # pragma: no cover
    _treedb = None

JSONBENCH_STAGE_ALIASES: dict[str, str] = {
    "1": "stage_1_load",
    "stage_1": "stage_1_load",
    "stage_1_load": "stage_1_load",
    "2": "stage_2_compact",
    "stage_2": "stage_2_compact",
    "stage_2_compact": "stage_2_compact",
    "3a": "stage_3a_queries",
    "stage_3a": "stage_3a_queries",
    "stage_3a_queries": "stage_3a_queries",
    "3b": "stage_3b_extract",
    "stage_3b": "stage_3b_extract",
    "stage_3b_extract": "stage_3b_extract",
    "4b": "stage_4b_oltp",
    "stage_4b": "stage_4b_oltp",
    "stage_4b_oltp": "stage_4b_oltp",
}

SUPPORTED_JSONBENCH_ENGINES: tuple[str, ...] = (
    "treedb",
    "treedb:agg_meta",
    "duckdb",
    "duckdb:json_view",
    "polars",
    "sqlite",
)


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _parse_engine_spec(engine: str) -> tuple[str, str | None]:
    if ":" in engine:
        base, variant = engine.split(":", 1)
        return base.strip().lower(), variant.strip().lower()
    return engine.strip().lower(), None


def _engine_slug(engine: str) -> str:
    return engine.replace(":", "__")


def _engine_disk_bytes(engine: str, work_dir: Path) -> tuple[int | None, int | None]:
    base, variant = _parse_engine_spec(engine)
    if base == "polars" or variant == "json_view":
        return None, None
    if not work_dir.exists():
        return 0, 0
    ds = dir_size_bytes(work_dir, base)
    return ds.wal_excluded_bytes, ds.total_bytes


def _treedb_open(
    work_dir: Path,
    *,
    read_only: bool = False,
    allow_copy_from_file: bool = False,
    copy_from_roots: Sequence[Path] = (),
) -> Any:
    if _treedb is None:
        raise ImportError("treedb-embedded Python wheel is not installed")
    kwargs: dict[str, Any] = {
        "profile": "command_wal_durable",
        "sizing": "columnar",
        "read_only": read_only,
    }
    if allow_copy_from_file:
        kwargs["allow_copy_from_file"] = True
        kwargs["copy_from_roots"] = [str(p.resolve()) for p in copy_from_roots]
    return _treedb.open(str(work_dir), **kwargs)


def _duckdb_connect(db_path: Path | None, *, read_only: bool = False) -> Any:
    import duckdb  # type: ignore

    if db_path is None:
        con = duckdb.connect(":memory:")
    else:
        con = duckdb.connect(str(db_path), read_only=read_only)
    con.execute("SET TimeZone = 'UTC'")
    return con


def _duckdb_json_scan_sql(jsonl_path: Path) -> str:
    return (
        f"SELECT json AS j FROM read_json_objects({_sql_quote(str(jsonl_path.resolve()))}, "
        "format='newline_delimited', maximum_object_size=33554432)"
    )


def _polars_scan(jsonl_path: Path) -> Any:
    import polars as pl  # type: ignore

    schema = {
        "did": pl.Utf8,
        "time_us": pl.Int64,
        "kind": pl.Utf8,
        "commit": pl.Struct(
            {
                "collection": pl.Utf8,
                "operation": pl.Utf8,
            }
        ),
    }
    return pl.scan_ndjson(str(jsonl_path), schema=schema)


def _polars_run_query(jsonl_path: Path, query_id: str) -> list[tuple[Any, ...]]:
    import polars as pl  # type: ignore

    lf = _polars_scan(jsonl_path)
    coll = pl.col("commit").struct.field("collection")
    op = pl.col("commit").struct.field("operation")

    if query_id == "Q1":
        df = (
            lf.select(coll.fill_null("").alias("event"))
            .group_by("event")
            .agg(pl.len().alias("count"))
            .sort("count", descending=True)
            .collect()
        )
    elif query_id == "Q2":
        df = (
            lf.filter((pl.col("kind") == "commit") & (op == "create"))
            .select(
                coll.fill_null("").alias("event"),
                pl.col("did").fill_null("").alias("did"),
            )
            .group_by("event")
            .agg(
                pl.len().alias("count"),
                pl.col("did").n_unique().alias("users"),
            )
            .sort("count", descending=True)
            .collect()
        )
    elif query_id == "Q3":
        df = (
            lf.filter(
                (pl.col("kind") == "commit")
                & (op == "create")
                & coll.is_in(
                    ["app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.feed.like"]
                )
            )
            .select(
                coll.alias("event"),
                ((pl.col("time_us") // 3_600_000_000) % 24).alias("hour_of_day"),
            )
            .group_by(["event", "hour_of_day"])
            .agg(pl.len().alias("count"))
            .sort(["hour_of_day", "event"])
            .collect()
        )
    elif query_id == "Q4":
        df = (
            lf.filter(
                (pl.col("kind") == "commit")
                & (op == "create")
                & (coll == "app.bsky.feed.post")
            )
            .select(
                pl.col("did").fill_null("").alias("user_id"),
                pl.col("time_us"),
            )
            .group_by("user_id")
            .agg(pl.col("time_us").min().alias("first_post_us"))
            .sort("first_post_us", descending=False)
            .head(3)
            .collect()
        )
    elif query_id == "Q5":
        df = (
            lf.filter(
                (pl.col("kind") == "commit")
                & (op == "create")
                & (coll == "app.bsky.feed.post")
                & (pl.col("did").fill_null("") != "")
            )
            .select(
                pl.col("did").alias("user_id"),
                pl.col("time_us"),
            )
            .group_by("user_id")
            .agg(
                ((pl.col("time_us").max() - pl.col("time_us").min()) // 1000).alias(
                    "activity_span"
                )
            )
            .sort("activity_span", descending=True)
            .head(3)
            .collect()
        )
    else:
        raise ValueError(f"Unsupported JSONBench query id {query_id!r}")

    return [tuple(row) for row in df.iter_rows()]


def _engine_version(engine: str) -> str:
    base, _ = _parse_engine_spec(engine)
    if base == "treedb":
        if _treedb is None:
            return "unavailable"
        eng_ver = getattr(_treedb, "engine_version", None)
        if callable(eng_ver):
            try:
                v = eng_ver()
                if v:
                    return str(v)
            except Exception:
                pass
        return str(getattr(_treedb, "__version__", "unknown"))
    if base == "duckdb":
        import duckdb  # type: ignore

        return str(duckdb.__version__)
    if base == "polars":
        import polars as pl  # type: ignore

        return str(pl.__version__)
    if base == "sqlite":
        return str(sqlite3.sqlite_version)
    return "unknown"


def _run_stage_1_load(engine: str, jsonl_path: Path, work_dir: Path) -> dict[str, Any]:
    base, variant = _parse_engine_spec(engine)
    if work_dir.exists():
        shutil.rmtree(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)

    if base == "polars" or variant == "json_view":
        return {
            "status": "skipped_unsupported",
            "timings": {},
            "caveats": [f"{engine} scans NDJSON directly with no persistent Stage 1 ingest."],
        }

    t0 = time.perf_counter()
    if base == "treedb":
        with_agg = variant == "agg_meta"
        db = _treedb_open(
            work_dir,
            read_only=False,
            allow_copy_from_file=True,
            copy_from_roots=[jsonl_path.parent],
        )
        try:
            col = db.create_collection(
                treedb_bluesky_collection_meta_json(with_aggregate_metadata=with_agg)
            )
            col.close()
            workers = max(1, min(os.cpu_count() or 1, 16))
            db.execute(
                f"COPY {JSONBENCH_TABLE_NAME} FROM {_sql_quote(str(jsonl_path.resolve()))} "
                f"WITH (FORMAT jsonl, WORKERS {workers})"
            )
        finally:
            db.close()
    elif base == "duckdb":
        db_path = work_dir / "bluesky.duckdb"
        con = _duckdb_connect(db_path, read_only=False)
        try:
            con.execute(f"CREATE TABLE {JSONBENCH_TABLE_NAME} (j JSON)")
            con.execute(
                f"INSERT INTO {JSONBENCH_TABLE_NAME} {_duckdb_json_scan_sql(jsonl_path)}"
            )
            con.execute("CHECKPOINT")
        finally:
            con.close()
    elif base == "sqlite":
        db_path = work_dir / "bluesky.sqlite"
        con = sqlite3.connect(str(db_path))
        try:
            con.execute("PRAGMA journal_mode = WAL;")
            con.execute("PRAGMA synchronous = FULL;")
            con.execute(f"CREATE TABLE {JSONBENCH_TABLE_NAME} (j TEXT NOT NULL);")
            batch: list[tuple[str]] = []
            with jsonl_path.open("r", encoding="utf-8") as fh:
                with con:
                    for line in fh:
                        s = line.strip()
                        if not s:
                            continue
                        batch.append((s,))
                        if len(batch) >= 10_000:
                            con.executemany(
                                f"INSERT INTO {JSONBENCH_TABLE_NAME} (j) VALUES (?)", batch
                            )
                            batch.clear()
                    if batch:
                        con.executemany(
                            f"INSERT INTO {JSONBENCH_TABLE_NAME} (j) VALUES (?)", batch
                        )
            con.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        finally:
            con.close()
    else:
        raise ValueError(f"Unsupported engine {engine!r}")

    elapsed = time.perf_counter() - t0
    return {
        "status": "ok",
        "timings": {"load_seconds": round(elapsed, 6)},
    }


def _run_stage_2_compact(engine: str, work_dir: Path) -> dict[str, Any]:
    base, variant = _parse_engine_spec(engine)
    if base == "polars" or variant == "json_view":
        return {
            "status": "skipped_unsupported",
            "timings": {},
            "caveats": [f"{engine} has no persistent storage to compact."],
        }

    t0 = time.perf_counter()
    extra_meta: dict[str, Any] = {}
    if base == "treedb":
        db = _treedb_open(work_dir, read_only=False)
        try:
            col = db.collection(JSONBENCH_TABLE_NAME)
            try:
                stats = col.compact_column_store(
                    merge_insert_only_parts=True,
                    global_sort_merge=True,
                    typed_column_compression="auto",
                    auto_codec_profile="balanced",
                    run_asset_gc=True,
                )
            finally:
                col.close()
            if isinstance(stats, Mapping):
                gc_err = stats.get("asset_gc_error")
                if gc_err:
                    raise RuntimeError(f"ColumnAssetGC failed: {gc_err}")
                extra_meta["compact_stats"] = dict(stats)
            db.compact_storage()
        finally:
            db.close()
    elif base == "duckdb":
        db_path = work_dir / "bluesky.duckdb"
        con = _duckdb_connect(db_path, read_only=False)
        try:
            con.execute("FORCE CHECKPOINT")
        finally:
            con.close()
    elif base == "sqlite":
        db_path = work_dir / "bluesky.sqlite"
        con = sqlite3.connect(str(db_path))
        try:
            con.execute("PRAGMA journal_mode = WAL;")
            con.execute("PRAGMA synchronous = FULL;")
            con.execute("VACUUM;")
            con.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        finally:
            con.close()
    else:
        raise ValueError(f"Unsupported engine {engine!r}")

    elapsed = time.perf_counter() - t0
    return {
        "status": "ok",
        "timings": {"compact_seconds": round(elapsed, 6)},
        "metadata": extra_meta,
    }


def _run_stage_3a_queries(
    engine: str,
    jsonl_path: Path,
    work_dir: Path,
    *,
    query_ids: Sequence[str],
    tries: int,
) -> dict[str, Any]:
    base, variant = _parse_engine_spec(engine)
    t_reopen0 = time.perf_counter()
    con: Any = None
    db: Any = None
    reopen_mode = "ephemeral_file_scan"

    if base == "treedb":
        db = _treedb_open(work_dir, read_only=True)
        reopen_mode = "read_only_v1"
    elif base == "duckdb" and variant == "json_view":
        con = _duckdb_connect(None)
        con.execute(f"CREATE VIEW {JSONBENCH_TABLE_NAME} AS {_duckdb_json_scan_sql(jsonl_path)}")
        reopen_mode = "ephemeral_json_view"
    elif base == "duckdb":
        con = _duckdb_connect(work_dir / "bluesky.duckdb", read_only=True)
        reopen_mode = "read_only_duckdb"
    elif base == "sqlite":
        con = sqlite3.connect(f"file:{work_dir / 'bluesky.sqlite'}?mode=ro", uri=True)
        reopen_mode = "read_only_sqlite"
    elif base == "polars":
        reopen_mode = "ephemeral_ndjson_scan"
    else:
        raise ValueError(f"Unsupported engine {engine!r}")
    reopen_sec = time.perf_counter() - t_reopen0

    outcomes: list[dict[str, Any]] = []
    per_query_medians: dict[str, float] = {}
    try:
        for qid in query_ids:
            spec = JSONBENCH_QUERY_MAP[qid]
            attempts: list[float] = []
            last_rows: list[tuple[Any, ...]] = []
            for _ in range(max(1, tries)):
                t0 = time.perf_counter()
                if base == "treedb":
                    res = db.execute(spec.treedb_sql)
                    last_rows = [tuple(r) for r in res.fetchall()]
                elif base == "duckdb":
                    last_rows = [tuple(r) for r in con.execute(spec.duckdb_sql).fetchall()]
                elif base == "sqlite":
                    last_rows = [tuple(r) for r in con.execute(spec.sqlite_sql).fetchall()]
                elif base == "polars":
                    last_rows = _polars_run_query(jsonl_path, qid)
                attempts.append(time.perf_counter() - t0)
            med = statistics.median(attempts)
            per_query_medians[qid] = round(med, 6)
            outcomes.append(
                {
                    "id": qid,
                    "status": "ok",
                    "elapsed_seconds": round(med, 6),
                    "attempts_seconds": [round(x, 6) for x in attempts],
                    "row_count": len(last_rows),
                    "result_sha256": canonical_jsonbench_sha256(qid, last_rows),
                    "preview": [list(r) for r in last_rows[:3]],
                }
            )
    finally:
        if db is not None:
            db.close()
        if con is not None:
            con.close()

    total_med = sum(per_query_medians.values())
    return {
        "status": "ok",
        "reopen_mode": reopen_mode,
        "timings": {
            "reopen_seconds": round(reopen_sec, 6),
            "query_sum_median_seconds": round(total_med, 6),
            "per_query_median_seconds": per_query_medians,
        },
        "queries": outcomes,
    }


def _run_stage_3b_extract(
    engine: str,
    jsonl_path: Path,
    work_dir: Path,
    *,
    tier: str,
    tries: int,
) -> dict[str, Any]:
    import pyarrow as pa  # type: ignore

    base, variant = _parse_engine_spec(engine)
    row_limit = jsonbench_stage_3b_row_limit_for_tier(tier)
    limit_sql = f" LIMIT {row_limit}" if row_limit is not None else ""

    attempts: list[float] = []
    rows_extracted = 0
    nbytes = 0
    extract_format = ""
    reopen_mode = "ephemeral_file_scan"

    if base == "treedb":
        reopen_mode = "read_only_v1"
        db = _treedb_open(work_dir, read_only=True)
        try:
            sql = f"SELECT {', '.join(JSONBENCH_STAGE_3B_COLUMNS)} FROM {JSONBENCH_TABLE_NAME}{limit_sql}"
            for _ in range(max(1, tries)):
                t0 = time.perf_counter()
                tbl = pa.table(db.execute_arrow(sql))
                attempts.append(time.perf_counter() - t0)
                rows_extracted = int(tbl.num_rows)
                nbytes = int(tbl.nbytes)
            extract_format = "arrow_c_stream"
        finally:
            db.close()
    elif base == "duckdb":
        if variant == "json_view":
            reopen_mode = "ephemeral_json_view"
            con = _duckdb_connect(None)
            con.execute(f"CREATE VIEW {JSONBENCH_TABLE_NAME} AS {_duckdb_json_scan_sql(jsonl_path)}")
        else:
            reopen_mode = "read_only_duckdb"
            con = _duckdb_connect(work_dir / "bluesky.duckdb", read_only=True)
        try:
            sql = (
                "SELECT j->>'$.did' AS did, CAST(j->>'$.time_us' AS BIGINT) AS time_us, "
                "j->>'$.kind' AS kind, j->>'$.commit.collection' AS event, "
                f"j->>'$.commit.operation' AS operation FROM {JSONBENCH_TABLE_NAME}{limit_sql}"
            )
            for _ in range(max(1, tries)):
                t0 = time.perf_counter()
                rel = con.sql(sql)
                tbl = rel.to_arrow_table() if hasattr(rel, "to_arrow_table") else rel.fetch_arrow_table()
                attempts.append(time.perf_counter() - t0)
                rows_extracted = int(tbl.num_rows)
                nbytes = int(tbl.nbytes)
            extract_format = "duckdb_arrow_table"
        finally:
            con.close()
    elif base == "polars":
        import polars as pl  # type: ignore

        reopen_mode = "ephemeral_ndjson_scan"
        for _ in range(max(1, tries)):
            t0 = time.perf_counter()
            lf = _polars_scan(jsonl_path).select(
                pl.col("did"),
                pl.col("time_us"),
                pl.col("kind"),
                pl.col("commit").struct.field("collection").alias("event"),
                pl.col("commit").struct.field("operation").alias("operation"),
            )
            if row_limit is not None:
                lf = lf.head(row_limit)
            tbl = lf.collect().to_arrow()
            attempts.append(time.perf_counter() - t0)
            rows_extracted = int(tbl.num_rows)
            nbytes = int(tbl.nbytes)
        extract_format = "polars_to_arrow"
    elif base == "sqlite":
        reopen_mode = "read_only_sqlite"
        con = sqlite3.connect(f"file:{work_dir / 'bluesky.sqlite'}?mode=ro", uri=True)
        try:
            sql = (
                "SELECT json_extract(j, '$.did'), CAST(json_extract(j, '$.time_us') AS INTEGER), "
                "json_extract(j, '$.kind'), json_extract(j, '$.commit.collection'), "
                f"json_extract(j, '$.commit.operation') FROM {JSONBENCH_TABLE_NAME}{limit_sql}"
            )
            for _ in range(max(1, tries)):
                t0 = time.perf_counter()
                rows = con.execute(sql).fetchall()
                cols = list(zip(*rows)) if rows else [[] for _ in range(5)]
                tbl = pa.table(
                    {
                        "did": pa.array(cols[0], type=pa.string()),
                        "time_us": pa.array(cols[1], type=pa.int64()),
                        "kind": pa.array(cols[2], type=pa.string()),
                        "event": pa.array(cols[3], type=pa.string()),
                        "operation": pa.array(cols[4], type=pa.string()),
                    }
                )
                attempts.append(time.perf_counter() - t0)
                rows_extracted = int(tbl.num_rows)
                nbytes = int(tbl.nbytes)
            extract_format = "sqlite_fetchall_to_arrow"
        finally:
            con.close()
    else:
        raise ValueError(f"Unsupported engine {engine!r}")

    med = statistics.median(attempts)
    return {
        "status": "ok",
        "reopen_mode": reopen_mode,
        "timings": {
            "extract_median_seconds": round(med, 6),
            "extract_attempts_seconds": [round(x, 6) for x in attempts],
            "rows_extracted": rows_extracted,
            "arrow_nbytes": nbytes,
            "extract_format": extract_format,
        },
    }


def _run_stage_4b_oltp(
    engine: str,
    work_dir: Path,
    *,
    num_lookups: int,
    num_inserts: int,
) -> dict[str, Any]:
    base, variant = _parse_engine_spec(engine)
    if base == "polars" or variant == "json_view":
        return {
            "status": "skipped_unsupported",
            "timings": {},
            "caveats": [f"{engine} is a read-only file scanner with no durable OLTP mutations."],
        }

    wl = build_jsonbench_oltp_workload(num_lookups=num_lookups, num_inserts=num_inserts)
    oltp_dir = work_dir / "_oltp"
    if oltp_dir.exists():
        shutil.rmtree(oltp_dir)
    oltp_dir.mkdir(parents=True, exist_ok=True)

    lookup_latencies: list[float] = []
    insert_latencies: list[float] = []

    if base == "treedb":
        db = _treedb_open(oltp_dir, read_only=False)
        try:
            db.execute(JSONBENCH_OLTP_DDL_TREEDB)
            for row in wl["seed_rows"]:
                db.execute(
                    f"INSERT INTO {JSONBENCH_OLTP_TABLE_NAME} (_id, did, time_us, collection, doc_json) "
                    "VALUES ($1, $2, $3, $4, $5)",
                    list(row),
                )
            t_l0 = time.perf_counter()
            for rid in wl["lookup_ids"]:
                t0 = time.perf_counter()
                rows = db.execute(
                    f"SELECT _id, did, time_us, collection, doc_json FROM {JSONBENCH_OLTP_TABLE_NAME} WHERE _id = $1",
                    [rid],
                ).fetchall()
                if len(rows) != 1:
                    raise RuntimeError(f"OLTP lookup miss for {rid}")
                lookup_latencies.append((time.perf_counter() - t0) * 1000.0)
            lookup_total = time.perf_counter() - t_l0

            t_i0 = time.perf_counter()
            for row in wl["insert_rows"]:
                t0 = time.perf_counter()
                db.execute(
                    f"INSERT INTO {JSONBENCH_OLTP_TABLE_NAME} (_id, did, time_us, collection, doc_json) "
                    "VALUES ($1, $2, $3, $4, $5)",
                    list(row),
                )
                insert_latencies.append((time.perf_counter() - t0) * 1000.0)
            insert_total = time.perf_counter() - t_i0
        finally:
            db.close()
    elif base == "duckdb":
        con = _duckdb_connect(oltp_dir / "oltp.duckdb", read_only=False)
        try:
            con.execute(JSONBENCH_OLTP_DDL_DUCKDB)
            con.executemany(
                f"INSERT INTO {JSONBENCH_OLTP_TABLE_NAME} VALUES (?, ?, ?, ?, ?)",
                wl["seed_rows"],
            )
            con.execute("CHECKPOINT")
            t_l0 = time.perf_counter()
            for rid in wl["lookup_ids"]:
                t0 = time.perf_counter()
                rows = con.execute(
                    f"SELECT _id, did, time_us, collection, doc_json FROM {JSONBENCH_OLTP_TABLE_NAME} WHERE _id = ?",
                    [rid],
                ).fetchall()
                if len(rows) != 1:
                    raise RuntimeError(f"OLTP lookup miss for {rid}")
                lookup_latencies.append((time.perf_counter() - t0) * 1000.0)
            lookup_total = time.perf_counter() - t_l0

            t_i0 = time.perf_counter()
            for row in wl["insert_rows"]:
                t0 = time.perf_counter()
                con.execute(
                    f"INSERT INTO {JSONBENCH_OLTP_TABLE_NAME} VALUES (?, ?, ?, ?, ?)",
                    list(row),
                )
                insert_latencies.append((time.perf_counter() - t0) * 1000.0)
            insert_total = time.perf_counter() - t_i0
        finally:
            con.close()
    elif base == "sqlite":
        con = sqlite3.connect(str(oltp_dir / "oltp.sqlite"), isolation_level=None)
        try:
            con.execute("PRAGMA journal_mode = WAL;")
            con.execute("PRAGMA synchronous = FULL;")
            con.execute(JSONBENCH_OLTP_DDL_SQLITE)
            con.execute("BEGIN")
            con.executemany(
                f"INSERT INTO {JSONBENCH_OLTP_TABLE_NAME} VALUES (?, ?, ?, ?, ?)",
                wl["seed_rows"],
            )
            con.execute("COMMIT")
            t_l0 = time.perf_counter()
            for rid in wl["lookup_ids"]:
                t0 = time.perf_counter()
                rows = con.execute(
                    f"SELECT _id, did, time_us, collection, doc_json FROM {JSONBENCH_OLTP_TABLE_NAME} WHERE _id = ?",
                    (rid,),
                ).fetchall()
                if len(rows) != 1:
                    raise RuntimeError(f"OLTP lookup miss for {rid}")
                lookup_latencies.append((time.perf_counter() - t0) * 1000.0)
            lookup_total = time.perf_counter() - t_l0

            t_i0 = time.perf_counter()
            for row in wl["insert_rows"]:
                t0 = time.perf_counter()
                con.execute(
                    f"INSERT INTO {JSONBENCH_OLTP_TABLE_NAME} VALUES (?, ?, ?, ?, ?)",
                    row,
                )
                insert_latencies.append((time.perf_counter() - t0) * 1000.0)
            insert_total = time.perf_counter() - t_i0
        finally:
            con.close()
    else:
        raise ValueError(f"Unsupported engine {engine!r}")

    lookup_sorted = sorted(lookup_latencies)
    insert_sorted = sorted(insert_latencies)
    return {
        "status": "ok",
        "timings": {
            "lookup_count": len(lookup_latencies),
            "lookup_total_seconds": round(lookup_total, 6),
            "lookup_ops_per_sec": round(len(lookup_latencies) / max(lookup_total, 1e-9), 2),
            "lookup_p50_ms": round(lookup_sorted[len(lookup_sorted) // 2], 4) if lookup_sorted else 0.0,
            "lookup_p99_ms": round(lookup_sorted[int(len(lookup_sorted) * 0.99)], 4) if lookup_sorted else 0.0,
            "insert_count": len(insert_latencies),
            "insert_total_seconds": round(insert_total, 6),
            "insert_ops_per_sec": round(len(insert_latencies) / max(insert_total, 1e-9), 2),
            "insert_p50_ms": round(insert_sorted[len(insert_sorted) // 2], 4) if insert_sorted else 0.0,
            "insert_p99_ms": round(insert_sorted[int(len(insert_sorted) * 0.99)], 4) if insert_sorted else 0.0,
        },
    }


def _run_worker(args: argparse.Namespace) -> int:
    jsonl_path = Path(args.jsonl).resolve()
    work_dir = Path(args.work_dir).resolve()
    result_path = Path(args.result_path).resolve()
    engine = args.engine
    stage = args.stage
    query_ids = [q.strip().upper() for q in args.queries.split(",") if q.strip()]
    if query_ids == ["ALL"]:
        query_ids = [q.id for q in JSONBENCH_QUERIES]

    swap_before = read_vmstat_swap()
    cache_state = "warm"
    cache_drop_err: str | None = None
    if args.drop_caches != "off":
        cache_state = try_drop_caches()
        if args.drop_caches == "require" and cache_state != "cold":
            cache_drop_err = (
                f"RuntimeError: --drop-caches require could not drop OS page cache (got {cache_state!r})"
            )

    if cache_drop_err is not None:
        body: dict[str, Any] = {"status": "error", "timings": {}}
        err_str: str | None = cache_drop_err
    else:
        try:
            if stage == "stage_1_load":
                body = _run_stage_1_load(engine, jsonl_path, work_dir)
            elif stage == "stage_2_compact":
                body = _run_stage_2_compact(engine, work_dir)
            elif stage == "stage_3a_queries":
                body = _run_stage_3a_queries(
                    engine, jsonl_path, work_dir, query_ids=query_ids, tries=int(args.tries)
                )
            elif stage == "stage_3b_extract":
                body = _run_stage_3b_extract(
                    engine, jsonl_path, work_dir, tier=args.tier, tries=int(args.tries)
                )
            elif stage == "stage_4b_oltp":
                body = _run_stage_4b_oltp(
                    engine,
                    work_dir,
                    num_lookups=int(args.oltp_lookups),
                    num_inserts=int(args.oltp_inserts),
                )
            else:
                raise ValueError(f"Unknown stage {stage!r}")
            err_str = None
        except Exception as exc:  # pragma: no cover - captured in result JSON
            body = {"status": "error", "timings": {}}
            err_str = f"{type(exc).__name__}: {exc}"

    swap_after = read_vmstat_swap()
    s_in, s_out = swap_delta(swap_before, swap_after)
    wal_excl, disk_total = _engine_disk_bytes(engine, work_dir)

    payload: dict[str, Any] = {
        "schema_version": "treedb_python_embedded_jsonbench/v1",
        "workload": "jsonbench_bluesky",
        "tier": args.tier,
        "stage": stage,
        "engine": engine,
        "engine_version": _engine_version(engine),
        "cache_state": cache_state,
        "input_jsonl_bytes": jsonl_path.stat().st_size,
        "disk_wal_excluded_bytes": wal_excl,
        "disk_total_bytes": disk_total,
        "peak_rss_bytes": peak_rss_bytes(),
        "swap_in_delta": s_in,
        "swap_out_delta": s_out,
        "memory_limit_bytes": detect_memory_limit_bytes(),
        "reopen_mode": body.get("reopen_mode", "writable_v1"),
        "status": body.get("status", "ok"),
        "error": err_str,
        "timings": body.get("timings", {}),
    }
    if "queries" in body:
        payload["queries"] = body["queries"]
    if "caveats" in body:
        payload["caveats"] = body["caveats"]
    if "metadata" in body:
        payload["metadata"] = body["metadata"]

    _atomic_write_text(result_path, json.dumps(payload, indent=2) + "\n")
    return 0 if payload["status"] != "error" else 1


def _render_markdown_report(summary: Mapping[str, Any], results: Mapping[str, Mapping[str, Any]]) -> str:
    hw = summary.get("hardware", {})
    total_mem = hw.get("total_memory_bytes")
    ram_str = f"{total_mem / (1024 ** 3):.1f} GiB RAM" if isinstance(total_mem, (int, float)) else "unknown RAM"
    lines: list[str] = [
        f"# JSONBench Bluesky Python Embedded Results (`{summary['tier']}`)",
        "",
        f"- **Input NDJSON:** `{summary['input_jsonl_bytes'] / (1024 * 1024):.1f} MiB` (`{summary['jsonl_path']}`)",
        f"- **Parity Status (vs. DuckDB):** `{summary['parity_status']}` ({len(summary['compared_queries'])} queries checked)",
        f"- **Host:** `{hw.get('cpu_model', platform.processor())}` ({hw.get('cpu_count')} cores, {ram_str})",
        "",
        "## Summary Scorecard",
        "",
        "| Engine | Stage 1 Load (s) | Stage 2 Compact (s) | Disk WAL-excl (MiB) | Disk Total (MiB) | Q1-Q5 Sum (s) | Stage 3B Extract (s) | Stage 4B Lookups (ops/s) | Stage 4B Inserts (ops/s) | Peak RSS Max (MiB) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for eng in summary["engines"]:
        slug = _engine_slug(eng)
        r1 = results.get(f"{slug}__stage_1_load", {})
        r2 = results.get(f"{slug}__stage_2_compact", {})
        r3a = results.get(f"{slug}__stage_3a_queries", {})
        r3b = results.get(f"{slug}__stage_3b_extract", {})
        r4b = results.get(f"{slug}__stage_4b_oltp", {})

        def _fmt(v: Any, digits: int = 3) -> str:
            if isinstance(v, (int, float)):
                return f"{v:.{digits}f}"
            return "—"

        load_s = _fmt(r1.get("timings", {}).get("load_seconds"))
        comp_s = _fmt(r2.get("timings", {}).get("compact_seconds"))
        disk_src = r2 if r2.get("status") == "ok" else r1
        wal_excl = disk_src.get("disk_wal_excluded_bytes")
        disk_tot = disk_src.get("disk_total_bytes")
        wal_mib = _fmt(wal_excl / (1024 * 1024), 1) if isinstance(wal_excl, int) else "—"
        tot_mib = _fmt(disk_tot / (1024 * 1024), 1) if isinstance(disk_tot, int) else "—"
        qsum_s = _fmt(r3a.get("timings", {}).get("query_sum_median_seconds"), 4)
        ext_s = _fmt(r3b.get("timings", {}).get("extract_median_seconds"), 4)
        lk_ops = _fmt(r4b.get("timings", {}).get("lookup_ops_per_sec"), 0)
        ins_ops = _fmt(r4b.get("timings", {}).get("insert_ops_per_sec"), 0)
        rss_vals = [
            r.get("peak_rss_bytes")
            for r in (r1, r2, r3a, r3b, r4b)
            if isinstance(r.get("peak_rss_bytes"), int)
        ]
        rss_mib = _fmt(max(rss_vals) / (1024 * 1024), 1) if rss_vals else "—"
        lines.append(
            f"| `{eng}` | {load_s} | {comp_s} | {wal_mib} | {tot_mib} | {qsum_s} | {ext_s} | {lk_ops} | {ins_ops} | {rss_mib} |"
        )

    lines.extend(["", "## Per-Query Median Latency (seconds, Stage 3A)", ""])
    qids = [q.id for q in JSONBENCH_QUERIES]
    lines.append("| Engine | " + " | ".join(qids) + " | Sum |")
    lines.append("|---|" + "|".join("---:" for _ in qids) + "|---:|")
    for eng in summary["engines"]:
        slug = _engine_slug(eng)
        r3a = results.get(f"{slug}__stage_3a_queries", {})
        pq = r3a.get("timings", {}).get("per_query_median_seconds", {})
        row_cells = [f"{pq[q]:.4f}" if q in pq else "—" for q in qids]
        qsum = r3a.get("timings", {}).get("query_sum_median_seconds")
        qsum_str = f"{qsum:.4f}" if isinstance(qsum, (int, float)) else "—"
        lines.append(f"| `{eng}` | " + " | ".join(row_cells) + f" | **{qsum_str}** |")
    lines.append("")
    return "\n".join(lines)


def _run_orchestrator(args: argparse.Namespace) -> int:
    if not args.allow_non_isolated and not is_isolated_python():
        print(
            "ERROR: Run jsonbench_runner.py with `python3 -E -s` (or pass --allow-non-isolated for tests).",
            file=sys.stderr,
        )
        return 2

    out_dir = Path(args.out).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    data_dir = Path(args.data_dir).resolve() if args.data_dir else (out_dir / "_data")
    explicit_jsonl = Path(args.jsonl).resolve() if args.jsonl else None
    source_gz_dir = Path(args.source_gz_dir).resolve() if args.source_gz_dir else None

    jsonl_path = resolve_jsonbench_dataset(
        args.tier,
        data_dir,
        explicit_jsonl=explicit_jsonl,
        source_gz_dir=source_gz_dir,
        synthetic_rows=int(args.synthetic_rows),
    )

    engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    for e in engines:
        if e not in SUPPORTED_JSONBENCH_ENGINES:
            raise ValueError(
                f"Unsupported JSONBench engine {e!r}; expected one of {SUPPORTED_JSONBENCH_ENGINES}"
            )
    stages = [JSONBENCH_STAGE_ALIASES[s.strip().lower()] for s in args.stages.split(",") if s.strip()]

    work_root = Path(args.work_root).resolve() if args.work_root else (out_dir / "_work")
    work_root.mkdir(parents=True, exist_ok=True)

    results: dict[str, dict[str, Any]] = {}
    any_error = False
    for eng in engines:
        slug = _engine_slug(eng)
        eng_work_dir = work_root / slug
        for stage in stages:
            res_path = out_dir / f"{slug}__{stage}.json"
            cmd = [
                sys.executable,
                *([] if args.allow_non_isolated else ["-E", "-s"]),
                str(Path(__file__).resolve()),
                "--worker",
                "--tier",
                args.tier,
                "--engine",
                eng,
                "--stage",
                stage,
                "--jsonl",
                str(jsonl_path),
                "--work-dir",
                str(eng_work_dir),
                "--result-path",
                str(res_path),
                "--queries",
                args.queries,
                "--tries",
                str(args.tries),
                "--drop-caches",
                args.drop_caches,
                "--oltp-lookups",
                str(args.oltp_lookups),
                "--oltp-inserts",
                str(args.oltp_inserts),
            ]
            if args.allow_non_isolated:
                cmd.append("--allow-non-isolated")
            # Remove any stale artifact from a prior run in the same --out dir
            # so a crashed or OOM-killed worker can never be mistaken for fresh output.
            res_path.unlink(missing_ok=True)
            proc = subprocess.run(cmd, check=False)
            if not res_path.is_file():
                any_error = True
                results[f"{slug}__{stage}"] = {
                    "status": "error",
                    "error": f"Worker exited with code {proc.returncode} without writing result",
                }
                continue
            data = json.loads(res_path.read_text(encoding="utf-8"))
            results[f"{slug}__{stage}"] = data
            if data.get("status") == "error" or proc.returncode != 0:
                any_error = True

    # Verify Q1-Q5 SHA-256 parity against DuckDB reference (duckdb or duckdb:json_view).
    ref_key = None
    for cand in ("duckdb__stage_3a_queries", "duckdb__json_view__stage_3a_queries"):
        if cand in results and results[cand].get("status") == "ok":
            ref_key = cand
            break

    requested_qids = [q.strip().upper() for q in args.queries.split(",") if q.strip()]
    if requested_qids == ["ALL"]:
        requested_qids = [q.id for q in JSONBENCH_QUERIES]

    parity_status = "skipped_no_reference"
    parity_error: str | None = None
    compared_queries: list[str] = []
    if ref_key is not None and "stage_3a_queries" in stages:
        ref_digests = {
            q["id"]: q["result_sha256"] for q in results[ref_key].get("queries", [])
        }
        mismatches: list[str] = []
        missing: list[str] = []
        actually_compared: set[str] = set()
        for eng in engines:
            k = f"{_engine_slug(eng)}__stage_3a_queries"
            if k == ref_key:
                for qid in requested_qids:
                    if qid not in ref_digests:
                        missing.append(f"{eng}:{qid} missing reference digest")
                continue
            res = results.get(k)
            if not res or res.get("status") != "ok":
                missing.append(f"{eng}:stage_3a_queries status={res.get('status') if res else 'missing'}")
                continue
            eng_digests = {q["id"]: q["result_sha256"] for q in res.get("queries", [])}
            for qid in requested_qids:
                if qid not in ref_digests:
                    missing.append(f"{eng}:{qid} missing reference digest")
                    continue
                if qid not in eng_digests:
                    missing.append(f"{eng}:{qid} missing digest")
                    continue
                actually_compared.add(qid)
                if eng_digests[qid] != ref_digests[qid]:
                    mismatches.append(
                        f"{eng}:{qid} sha={eng_digests[qid][:12]} != ref={ref_digests[qid][:12]}"
                    )
        compared_queries = sorted(actually_compared)
        if mismatches:
            parity_status = "failed"
            parity_error = "; ".join(mismatches + missing)
            any_error = True
        elif missing:
            parity_status = "incomplete"
            parity_error = "; ".join(missing)
            any_error = True
        elif not actually_compared and len(engines) <= 1:
            parity_status = "skipped_single_engine"
        else:
            parity_status = "ok"

    git_shas, is_dirty = collect_git_info()
    hardware = collect_hardware()
    summary = {
        "schema_version": "treedb_python_embedded_jsonbench_summary/v1",
        "workload": "jsonbench_bluesky",
        "tier": args.tier,
        "jsonl_path": str(jsonl_path),
        "input_jsonl_bytes": jsonl_path.stat().st_size,
        "engines": engines,
        "stages": stages,
        "queries": args.queries,
        "tries": int(args.tries),
        "git_shas": git_shas,
        "git_dirty": is_dirty,
        "hardware": hardware,
        "parity_status": parity_status,
        "parity_error": parity_error,
        "compared_queries": compared_queries,
        "result_files": sorted(f"{k}.json" for k in results),
    }
    _atomic_write_text(out_dir / "summary.json", json.dumps(summary, indent=2) + "\n")
    _atomic_write_text(out_dir / "jsonbench_report.md", _render_markdown_report(summary, results))
    return 1 if any_error else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Isolated CLI runner for JSONBench Bluesky Python embedded benchmarks."
    )
    parser.add_argument("--tier", choices=JSONBENCH_TIERS, default="jb-synthetic")
    parser.add_argument(
        "--engines",
        default="duckdb,duckdb:json_view,polars,sqlite",
        help="Comma-separated engine specs",
    )
    parser.add_argument("--stages", default="1,2,3a,3b,4b", help="Comma-separated stages")
    parser.add_argument("--queries", default="all", help="'all' or comma-separated Q1..Q5")
    parser.add_argument("--tries", type=int, default=3)
    parser.add_argument("--drop-caches", choices=("auto", "require", "off"), default="off")
    parser.add_argument("--allow-non-isolated", action="store_true")
    parser.add_argument("--out", required=False)
    parser.add_argument("--data-dir", default=None)
    parser.add_argument("--work-root", default=None)
    parser.add_argument("--jsonl", default=None)
    parser.add_argument("--source-gz-dir", default=None)
    parser.add_argument("--synthetic-rows", type=int, default=DEFAULT_SYNTHETIC_JSONBENCH_ROWS)
    parser.add_argument("--oltp-lookups", type=int, default=1_000)
    parser.add_argument("--oltp-inserts", type=int, default=1_000)

    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--engine", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--stage", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--work-dir", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--result-path", default=None, help=argparse.SUPPRESS)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.worker:
        return _run_worker(args)
    if not args.out:
        parser.error("--out is required")
    return _run_orchestrator(args)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
