"""SQLite embedded adapter for TreeDB Python benchmarks."""

from __future__ import annotations

import datetime as dt
import re
import sqlite3
import time
from pathlib import Path
from typing import Any, Mapping, Sequence

try:
    import pyarrow as pa  # type: ignore
    import pyarrow.parquet as pq  # type: ignore
except ImportError:  # pragma: no cover - optional dependency guard
    pa = None  # type: ignore
    pq = None  # type: ignore

from .base import EmbeddedAdapter

try:
    from ..metrics import DirSize, dir_size_bytes
    from ..queries import (
        STAGE_4B_DDL_SQLITE,
        STAGE_4B_DEFAULT_INSERTS,
        STAGE_4B_DEFAULT_LOOKUPS,
        STAGE_4B_DEFAULT_SEED,
        STAGE_4B_TABLE_NAME,
        build_stage_4b_workload,
    )
except ImportError:
    from metrics import DirSize, dir_size_bytes
    from queries import (
        STAGE_4B_DDL_SQLITE,
        STAGE_4B_DEFAULT_INSERTS,
        STAGE_4B_DEFAULT_LOOKUPS,
        STAGE_4B_DEFAULT_SEED,
        STAGE_4B_TABLE_NAME,
        build_stage_4b_workload,
    )

SQLITE_MODES: tuple[str, ...] = ("wal_full", "wal_off")
_UNSUPPORTED_SQL_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bDATE_TRUNC\s*\(", re.IGNORECASE), "SQLite does not support DATE_TRUNC()"),
    (re.compile(r"\bREGEXP_REPLACE\s*\(", re.IGNORECASE), "SQLite does not support REGEXP_REPLACE()"),
    (re.compile(r"\bEXTRACT\s*\(", re.IGNORECASE), "SQLite does not support EXTRACT(... FROM ...)"),
)


class SQLiteUnsupportedQueryError(NotImplementedError):
    """Raised when a ClickBench query uses SQL syntax/functions SQLite lacks."""


def _arrow_type_to_sqlite(arrow_type: Any) -> str:
    if pa is not None:
        if pa.types.is_integer(arrow_type) or pa.types.is_boolean(arrow_type):
            return "INTEGER"
        if pa.types.is_floating(arrow_type):
            return "REAL"
        if pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type):
            return "BLOB"
    return "TEXT"


def _cell_to_sqlite(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, dt.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(dt.timezone.utc).replace(tzinfo=None)
        return value.strftime("%Y-%m-%dT%H:%M:%S")
    if isinstance(value, dt.date):
        return value.isoformat()
    return value


def _synchronous_pragma_for_mode(mode: str, durability_mode: str | None = None) -> str:
    if mode == "wal_off":
        return "OFF"
    if durability_mode in ("disable_wal", "relaxed_sync", "ephemeral"):
        return "OFF"
    return "FULL"


class SQLiteAdapter(EmbeddedAdapter):
    """Embedded SQLite benchmark adapter (WAL mode, Arrow-batched executemany ingest)."""

    engine_id: str = "sqlite"

    def __init__(
        self,
        *,
        mode: str = "wal_full",
        batch_size: int = 10_000,
        engine_id: str | None = None,
    ) -> None:
        if mode not in SQLITE_MODES:
            raise ValueError(f"Invalid SQLite mode {mode!r}; expected one of {SQLITE_MODES}")
        self.mode = mode
        self.batch_size = int(batch_size)
        if engine_id is not None:
            self.engine_id = engine_id
        self._conn: sqlite3.Connection | None = None
        self._db_path: Path | None = None
        self._work_dir: Path | None = None
        self._synchronous: str = _synchronous_pragma_for_mode(mode)

    def engine_version(self) -> str:
        return sqlite3.sqlite_version

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("SQLiteAdapter is not loaded; call load() first")
        return self._conn

    def _configure_pragmas(self, conn: sqlite3.Connection, synchronous: str) -> None:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute(f"PRAGMA synchronous={synchronous};")
        conn.execute("PRAGMA case_sensitive_like=ON;")

    def load(
        self,
        parquet_path: Path,
        work_dir: Path,
        *,
        durability_mode: str = "strict_durable",
    ) -> float:
        if pq is None or pa is None:
            raise NotImplementedError(
                "skipped_unsupported: pyarrow is required for SQLite Parquet batch ingest"
            )
        self.close()

        self._work_dir = Path(work_dir).resolve()
        self._work_dir.mkdir(parents=True, exist_ok=True)
        db_path = self._work_dir / "hits.sqlite"
        for suffix in ("", "-wal", "-shm"):
            p = Path(f"{db_path}{suffix}")
            if p.exists():
                p.unlink()

        self._db_path = db_path
        self._synchronous = _synchronous_pragma_for_mode(self.mode, durability_mode)

        t0 = time.perf_counter()
        conn = sqlite3.connect(str(db_path))
        self._configure_pragmas(conn, self._synchronous)

        pf = pq.ParquetFile(str(parquet_path))
        schema = pf.schema_arrow
        col_defs = [
            f'"{field.name}" {_arrow_type_to_sqlite(field.type)}'
            for field in schema
        ]
        conn.execute(f"CREATE TABLE hits ({', '.join(col_defs)})")

        placeholders = ", ".join("?" for _ in schema)
        col_names_sql = ", ".join(f'"{field.name}"' for field in schema)
        insert_sql = f"INSERT INTO hits ({col_names_sql}) VALUES ({placeholders})"

        for batch in pf.iter_batches(batch_size=self.batch_size):
            # Convert column-wise via to_pylist() for fast row tuple assembly.
            col_lists = [
                [_cell_to_sqlite(v) for v in batch.column(i).to_pylist()]
                for i in range(batch.num_columns)
            ]
            rows = list(zip(*col_lists))
            if rows:
                conn.executemany(insert_sql, rows)

        conn.commit()
        self._conn = conn
        return time.perf_counter() - t0

    def compact(self) -> float | None:
        conn = self._require_conn()
        t0 = time.perf_counter()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        conn.execute("VACUUM;")
        return time.perf_counter() - t0

    def reopen(self, work_dir: Path) -> float:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

        target_dir = Path(work_dir).resolve()
        self._work_dir = target_dir
        db_path = target_dir / "hits.sqlite"
        self._db_path = db_path

        t0 = time.perf_counter()
        conn = sqlite3.connect(str(db_path))
        self._configure_pragmas(conn, self._synchronous)
        self._conn = conn
        return time.perf_counter() - t0

    def disk_sizes(self, work_dir: Path | None = None) -> DirSize:
        target = Path(work_dir) if work_dir is not None else self._work_dir
        if target is None:
            raise RuntimeError("No work_dir available for disk_sizes()")
        return dir_size_bytes(target, engine="sqlite")

    def run_query(
        self,
        query_id: str,
        sql: str,
    ) -> tuple[list[tuple[Any, ...]], list[str] | None]:
        conn = self._require_conn()
        for pattern, reason in _UNSUPPORTED_SQL_PATTERNS:
            if pattern.search(sql):
                raise SQLiteUnsupportedQueryError(
                    f"skipped_unsupported: {query_id}: {reason}"
                )
        try:
            cur = conn.execute(sql)
            rows = cur.fetchall()
            cols = [desc[0] for desc in cur.description] if cur.description else None
            return rows, cols
        except sqlite3.OperationalError as exc:
            msg = str(exc).lower()
            if "no such function" in msg or "syntax error" in msg:
                raise SQLiteUnsupportedQueryError(
                    f"skipped_unsupported: {query_id}: {exc}"
                ) from exc
            raise

    def run_stage_3b(
        self,
        columns: Sequence[str],
        *,
        row_limit: int | None = None,
    ) -> Mapping[str, Any]:
        conn = self._require_conn()
        col_list = ", ".join(f'"{c}"' for c in columns)
        sql = f"SELECT {col_list} FROM hits"
        if row_limit is not None:
            sql += f" LIMIT {int(row_limit)}"
        t0 = time.perf_counter()
        cur = conn.execute(sql)
        rows = cur.fetchall()
        elapsed = time.perf_counter() - t0
        cols = [desc[0] for desc in cur.description] if cur.description else list(columns)
        return {
            "status": "ok",
            "row_count": len(rows),
            "elapsed_seconds": elapsed,
            "column_names": cols,
            "extract_format": "fetchall",
        }

    def run_stage_4b(
        self,
        *,
        num_lookups: int = STAGE_4B_DEFAULT_LOOKUPS,
        num_inserts: int = STAGE_4B_DEFAULT_INSERTS,
        seed: int = STAGE_4B_DEFAULT_SEED,
    ) -> Mapping[str, Any]:
        conn = self._require_conn()
        conn.executescript(STAGE_4B_DDL_SQLITE)

        seeded_count = conn.execute(
            f"SELECT COUNT(*) FROM {STAGE_4B_TABLE_NAME} WHERE _id NOT GLOB 'oltp-insert-*'"
        ).fetchone()[0]
        if seeded_count == 0:
            seed_limit = max(num_lookups, 100)
            seed_rows = conn.execute(
                "SELECT CAST(WatchID AS TEXT), UserID, CounterID, "
                "CAST(EventDate AS TEXT), URL, SearchPhrase "
                f"FROM hits LIMIT {int(seed_limit)}"
            ).fetchall()
            if seed_rows:
                conn.executemany(
                    f"INSERT OR IGNORE INTO {STAGE_4B_TABLE_NAME} "
                    "(_id, user_id, counter_id, event_date, url, search_phrase) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    seed_rows,
                )
                conn.commit()

        existing_ids = [
            row[0]
            for row in conn.execute(
                f"SELECT _id FROM {STAGE_4B_TABLE_NAME} WHERE _id NOT GLOB 'oltp-insert-*'"
            ).fetchall()
        ]
        workload = build_stage_4b_workload(
            existing_ids,
            num_lookups=num_lookups,
            num_inserts=num_inserts,
            seed=seed,
        )

        # Ensure clean idempotent run across the entire generated-ID namespace.
        conn.execute(f"DELETE FROM {STAGE_4B_TABLE_NAME} WHERE _id GLOB 'oltp-insert-*'")
        conn.commit()

        prev_sync = self._synchronous
        if workload.durable_inserts:
            conn.execute("PRAGMA synchronous=FULL;")

        t0 = time.perf_counter()
        lookups_found = 0
        for row_id in workload.lookup_ids:
            row = conn.execute(
                f"SELECT _id, user_id, counter_id, event_date, url, search_phrase "
                f"FROM {STAGE_4B_TABLE_NAME} WHERE _id = ?",
                (row_id,),
            ).fetchone()
            if row is not None:
                lookups_found += 1
        lookup_seconds = time.perf_counter() - t0

        t1 = time.perf_counter()
        inserts_committed = 0
        for rec in workload.insert_rows:
            conn.execute(
                f"INSERT INTO {STAGE_4B_TABLE_NAME} "
                "(_id, user_id, counter_id, event_date, url, search_phrase) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    rec["_id"],
                    rec["user_id"],
                    rec["counter_id"],
                    rec["event_date"],
                    rec["url"],
                    rec["search_phrase"],
                ),
            )
            conn.commit()
            inserts_committed += 1
        insert_seconds = time.perf_counter() - t1

        if workload.durable_inserts and prev_sync != "FULL":
            conn.execute(f"PRAGMA synchronous={prev_sync};")

        return {
            "status": "ok",
            "table_name": workload.table_name,
            "lookups": len(workload.lookup_ids),
            "lookups_found": lookups_found,
            "inserts": len(workload.insert_rows),
            "inserts_committed": inserts_committed,
            "oltp_lookup_seconds": lookup_seconds,
            "oltp_insert_seconds": insert_seconds,
            "durable_inserts": workload.durable_inserts,
        }

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            finally:
                self._conn = None
