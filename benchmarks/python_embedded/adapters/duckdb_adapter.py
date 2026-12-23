"""DuckDB embedded adapter for TreeDB Python benchmarks."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Mapping, Sequence

try:
    import duckdb  # type: ignore
except ImportError:  # pragma: no cover - optional dependency guard
    duckdb = None  # type: ignore

from .base import EmbeddedAdapter

try:
    from ..metrics import DirSize, dir_size_bytes
    from ..queries import (
        STAGE_4B_DDL_DUCKDB,
        STAGE_4B_DEFAULT_INSERTS,
        STAGE_4B_DEFAULT_LOOKUPS,
        STAGE_4B_DEFAULT_SEED,
        STAGE_4B_TABLE_NAME,
        build_stage_4b_workload,
    )
except ImportError:
    from metrics import DirSize, dir_size_bytes
    from queries import (
        STAGE_4B_DDL_DUCKDB,
        STAGE_4B_DEFAULT_INSERTS,
        STAGE_4B_DEFAULT_LOOKUPS,
        STAGE_4B_DEFAULT_SEED,
        STAGE_4B_TABLE_NAME,
        build_stage_4b_workload,
    )

DUCKDB_MODES: tuple[str, ...] = (
    "parquet_view",
    "persistent",
    "compacted",
    "compacted_zstd_sorted",
)


def is_available() -> bool:
    """Return True if the duckdb package is installed."""
    return duckdb is not None


def _sql_quote_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


class DuckDBAdapter(EmbeddedAdapter):
    """Embedded DuckDB benchmark adapter supporting zero-ETL and persistent modes."""

    engine_id: str = "duckdb"

    def __init__(
        self,
        *,
        mode: str = "persistent",
        threads: int | None = None,
        memory_limit: str | None = None,
        temp_directory: Path | str | None = None,
        engine_id: str | None = None,
    ) -> None:
        if mode not in DUCKDB_MODES:
            raise ValueError(f"Invalid DuckDB mode {mode!r}; expected one of {DUCKDB_MODES}")
        self.mode = mode
        self.threads = threads
        self.memory_limit = memory_limit
        self.temp_directory = Path(temp_directory) if temp_directory is not None else None
        if engine_id is not None:
            self.engine_id = engine_id
        self._conn: Any = None
        self._parquet_path: Path | None = None
        self._db_path: Path | None = None
        self._work_dir: Path | None = None

    def engine_version(self) -> str:
        if duckdb is None:
            return "not-installed"
        return str(getattr(duckdb, "__version__", "unknown"))

    def _require_duckdb(self) -> Any:
        if duckdb is None:
            raise NotImplementedError("skipped_unsupported: duckdb is not installed")
        return duckdb

    def _require_conn(self) -> Any:
        if self._conn is None:
            raise RuntimeError("DuckDBAdapter is not loaded; call load() first")
        return self._conn

    def _apply_session_settings(self, conn: Any) -> None:
        conn.execute("SET TimeZone = 'UTC'")
        if self.threads is not None:
            conn.execute(f"SET threads = {int(self.threads)}")
        if self.memory_limit is not None:
            conn.execute(f"SET memory_limit = {_sql_quote_str(self.memory_limit)}")
        if self.temp_directory is not None:
            self.temp_directory.mkdir(parents=True, exist_ok=True)
            conn.execute(f"SET temp_directory = {_sql_quote_str(str(self.temp_directory))}")

    def _parquet_select_expr(self, conn: Any, parquet_path: Path) -> str:
        quoted = _sql_quote_str(str(parquet_path))
        desc_rows = conn.execute(f"DESCRIBE SELECT * FROM read_parquet({quoted})").fetchall()
        event_time_type = None
        event_date_type = None
        for row in desc_rows:
            if not row:
                continue
            col_name = str(row[0]).lower()
            if col_name == "eventtime":
                event_time_type = str(row[1]).upper()
            elif col_name == "eventdate":
                event_date_type = str(row[1]).upper()
        replacements: list[str] = []
        if event_time_type:
            if "INT" in event_time_type or "HUGEINT" in event_time_type:
                replacements.append("to_timestamp(EventTime)::TIMESTAMP AS EventTime")
            elif "CHAR" in event_time_type or "TEXT" in event_time_type or "STRING" in event_time_type:
                replacements.append("CAST(EventTime AS TIMESTAMP) AS EventTime")
        if event_date_type:
            if "INT" in event_date_type or "HUGEINT" in event_date_type:
                replacements.append("(DATE '1970-01-01' + CAST(EventDate AS INTEGER)) AS EventDate")
            elif "CHAR" in event_date_type or "TEXT" in event_date_type or "STRING" in event_date_type:
                replacements.append("CAST(EventDate AS DATE) AS EventDate")
        if replacements:
            return f"SELECT * REPLACE ({', '.join(replacements)}) FROM read_parquet({quoted})"
        return f"SELECT * FROM read_parquet({quoted})"

    def load(
        self,
        parquet_path: Path,
        work_dir: Path,
        *,
        durability_mode: str = "strict_durable",
    ) -> float:
        ddb = self._require_duckdb()
        self.close()

        self._parquet_path = Path(parquet_path).resolve()
        self._work_dir = Path(work_dir).resolve()
        self._work_dir.mkdir(parents=True, exist_ok=True)

        t0 = time.perf_counter()
        if self.mode == "parquet_view":
            self._db_path = None
            conn = ddb.connect(":memory:")
            self._apply_session_settings(conn)
            select_expr = self._parquet_select_expr(conn, self._parquet_path)
            conn.execute(f"CREATE OR REPLACE VIEW hits AS {select_expr}")
            self._conn = conn
        else:
            db_path = self._work_dir / "hits.duckdb"
            if db_path.exists():
                db_path.unlink()
            wal_path = self._work_dir / "hits.duckdb.wal"
            if wal_path.exists():
                wal_path.unlink()
            self._db_path = db_path
            conn = ddb.connect(str(db_path))
            self._apply_session_settings(conn)
            select_expr = self._parquet_select_expr(conn, self._parquet_path)
            conn.execute(f"CREATE TABLE hits AS {select_expr}")
            conn.execute("CHECKPOINT")
            self._conn = conn
        return time.perf_counter() - t0

    def compact(self) -> float | None:
        conn = self._require_conn()
        if self.mode == "parquet_view":
            return None
        t0 = time.perf_counter()
        if self.mode == "compacted_zstd_sorted":
            # force_compression is a session setting, not a VACUUM argument,
            # and does not rewrite existing pages — rewrite the table explicitly.
            conn.execute("SET force_compression = 'zstd'")
            conn.execute("DROP TABLE IF EXISTS hits__zstd_sorted")
            conn.execute(
                "CREATE TABLE hits__zstd_sorted AS "
                "SELECT * FROM hits ORDER BY (CounterID, EventDate, UserID)"
            )
            conn.execute("DROP TABLE hits")
            conn.execute("ALTER TABLE hits__zstd_sorted RENAME TO hits")
            conn.execute("CHECKPOINT")
            conn.execute("VACUUM")
        elif self.mode == "compacted":
            conn.execute("CHECKPOINT")
            conn.execute("VACUUM")
        else:
            return None
        return time.perf_counter() - t0

    def reopen(self, work_dir: Path) -> float:
        ddb = self._require_duckdb()
        if self._conn is not None:
            self._conn.close()
            self._conn = None

        target_dir = Path(work_dir).resolve()
        self._work_dir = target_dir

        t0 = time.perf_counter()
        if self.mode == "parquet_view":
            if self._parquet_path is None:
                raise RuntimeError("parquet_view reopen requires prior load()")
            conn = ddb.connect(":memory:")
            self._apply_session_settings(conn)
            select_expr = self._parquet_select_expr(conn, self._parquet_path)
            conn.execute(f"CREATE OR REPLACE VIEW hits AS {select_expr}")
            self._conn = conn
        else:
            db_path = target_dir / "hits.duckdb"
            self._db_path = db_path
            conn = ddb.connect(str(db_path))
            self._apply_session_settings(conn)
            self._conn = conn
        return time.perf_counter() - t0

    def disk_sizes(self, work_dir: Path | None = None) -> DirSize:
        target = Path(work_dir) if work_dir is not None else self._work_dir
        if target is None:
            raise RuntimeError("No work_dir available for disk_sizes()")
        return dir_size_bytes(target, engine="duckdb")

    def run_query(
        self,
        query_id: str,
        sql: str,
    ) -> tuple[list[tuple[Any, ...]], list[str] | None]:
        conn = self._require_conn()
        cur = conn.execute(sql)
        rows = cur.fetchall()
        cols = [desc[0] for desc in cur.description] if cur.description else None
        return rows, cols

    def run_stage_3b(
        self,
        columns: Sequence[str],
        *,
        row_limit: int | None = None,
    ) -> Mapping[str, Any]:
        if duckdb is None:
            return {"status": "skipped_unsupported", "error": "duckdb is not installed"}
        try:
            import pyarrow  # type: ignore  # noqa: F401
        except ImportError:
            return {
                "status": "skipped_unsupported",
                "error": "pyarrow is required for DuckDB Arrow extract; install the arrow extra",
            }
        conn = self._require_conn()
        col_list = ", ".join(columns)
        sql = f"SELECT {col_list} FROM hits"
        if row_limit is not None:
            sql += f" LIMIT {int(row_limit)}"
        t0 = time.perf_counter()
        rel = conn.sql(sql)
        if hasattr(rel, "to_arrow_table"):
            arrow_table = rel.to_arrow_table()
        else:
            arrow_table = rel.fetch_arrow_table()
        elapsed = time.perf_counter() - t0
        return {
            "status": "ok",
            "row_count": int(arrow_table.num_rows),
            "elapsed_seconds": elapsed,
            "column_names": list(arrow_table.column_names),
            "extract_format": "arrow",
        }

    def run_stage_4b(
        self,
        *,
        num_lookups: int = STAGE_4B_DEFAULT_LOOKUPS,
        num_inserts: int = STAGE_4B_DEFAULT_INSERTS,
        seed: int = STAGE_4B_DEFAULT_SEED,
    ) -> Mapping[str, Any]:
        if duckdb is None:
            return {"status": "skipped_unsupported", "error": "duckdb is not installed"}
        if self.mode == "parquet_view":
            return {
                "status": "skipped_unsupported",
                "error": "DuckDB parquet_view mode is in-memory and does not support durable OLTP writes",
            }
        conn = self._require_conn()
        conn.execute(STAGE_4B_DDL_DUCKDB)

        seeded_count = conn.execute(
            f"SELECT COUNT(*) FROM {STAGE_4B_TABLE_NAME} WHERE _id NOT LIKE 'oltp-insert-%'"
        ).fetchone()[0]
        if seeded_count == 0:
            seed_limit = max(num_lookups, 100)
            seed_rows = conn.execute(
                "SELECT CAST(WatchID AS VARCHAR), UserID, CounterID, "
                "CAST(EventDate AS VARCHAR), URL, SearchPhrase "
                f"FROM hits LIMIT {int(seed_limit)}"
            ).fetchall()
            if seed_rows:
                conn.executemany(
                    f"INSERT INTO {STAGE_4B_TABLE_NAME} "
                    "(_id, user_id, counter_id, event_date, url, search_phrase) "
                    "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (_id) DO NOTHING",
                    seed_rows,
                )

        existing_ids = [
            row[0]
            for row in conn.execute(
                f"SELECT _id FROM {STAGE_4B_TABLE_NAME} WHERE _id NOT LIKE 'oltp-insert-%'"
            ).fetchall()
        ]
        workload = build_stage_4b_workload(
            existing_ids,
            num_lookups=num_lookups,
            num_inserts=num_inserts,
            seed=seed,
        )

        # Ensure a clean idempotent run across the entire generated-ID namespace.
        conn.execute(f"DELETE FROM {STAGE_4B_TABLE_NAME} WHERE _id LIKE 'oltp-insert-%'")

        t0 = time.perf_counter()
        lookups_found = 0
        for row_id in workload.lookup_ids:
            row = conn.execute(
                f"SELECT _id, user_id, counter_id, event_date, url, search_phrase "
                f"FROM {STAGE_4B_TABLE_NAME} WHERE _id = ?",
                [row_id],
            ).fetchone()
            if row is not None:
                lookups_found += 1
        lookup_seconds = time.perf_counter() - t0

        t1 = time.perf_counter()
        inserts_committed = 0
        for rec in workload.insert_rows:
            conn.execute("BEGIN TRANSACTION")
            try:
                conn.execute(
                    f"INSERT INTO {STAGE_4B_TABLE_NAME} "
                    "(_id, user_id, counter_id, event_date, url, search_phrase) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    [
                        rec["_id"],
                        rec["user_id"],
                        rec["counter_id"],
                        rec["event_date"],
                        rec["url"],
                        rec["search_phrase"],
                    ],
                )
                conn.execute("COMMIT")
                inserts_committed += 1
            except Exception:
                conn.execute("ROLLBACK")
                raise
        insert_seconds = time.perf_counter() - t1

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
