"""Optional chDB (embedded ClickHouse) adapter for TreeDB Python benchmarks."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, Mapping, Sequence

try:
    import chdb  # type: ignore
    from chdb import session as chdb_session  # type: ignore
except ImportError:  # pragma: no cover - optional dependency guard
    chdb = None  # type: ignore
    chdb_session = None  # type: ignore

from .base import EmbeddedAdapter

try:
    from ..queries import (
        STAGE_4B_DEFAULT_INSERTS,
        STAGE_4B_DEFAULT_LOOKUPS,
        STAGE_4B_DEFAULT_SEED,
    )
except ImportError:
    from queries import (
        STAGE_4B_DEFAULT_INSERTS,
        STAGE_4B_DEFAULT_LOOKUPS,
        STAGE_4B_DEFAULT_SEED,
    )


def is_available() -> bool:
    """Return True if the chdb package is installed."""
    return chdb is not None


class ChDBUnsupportedError(NotImplementedError):
    """Raised when chDB is unavailable or an operation is unsupported."""


class ChDBAdapter(EmbeddedAdapter):
    """Optional embedded ClickHouse (chDB) adapter with clean skipped_unsupported guards."""

    engine_id: str = "chdb"

    def __init__(self, *, engine_id: str | None = None) -> None:
        if engine_id is not None:
            self.engine_id = engine_id
        self._session: Any = None
        self._parquet_path: Path | None = None
        self._work_dir: Path | None = None

    def engine_version(self) -> str:
        if chdb is None:
            return "not-installed"
        return str(getattr(chdb, "__version__", "unknown"))

    def unavailable_result(self) -> Mapping[str, Any]:
        """Return an explicit skipped_unsupported payload when chDB is absent."""
        return {
            "status": "skipped_unsupported",
            "error": "chdb is not installed",
        }

    def _require_chdb(self) -> Any:
        if chdb is None or chdb_session is None:
            raise ChDBUnsupportedError("skipped_unsupported: chdb is not installed")
        return chdb

    def load(
        self,
        parquet_path: Path,
        work_dir: Path,
        *,
        durability_mode: str = "strict_durable",
    ) -> float:
        self._require_chdb()
        self.close()

        self._parquet_path = Path(parquet_path).resolve()
        self._work_dir = Path(work_dir).resolve()
        self._work_dir.mkdir(parents=True, exist_ok=True)
        escaped = str(self._parquet_path).replace("'", "''")

        t0 = time.perf_counter()
        sess = chdb_session.Session(str(self._work_dir / "chdb_data"))
        sess.query(
            f"CREATE OR REPLACE VIEW hits AS SELECT * FROM file('{escaped}', 'Parquet')"
        )
        self._session = sess
        return time.perf_counter() - t0

    def reopen(self, work_dir: Path) -> float:
        self._require_chdb()
        if self._parquet_path is None:
            raise RuntimeError("ChDBAdapter reopen requires prior load()")
        return self.load(self._parquet_path, work_dir)

    def run_query(
        self,
        query_id: str,
        sql: str,
    ) -> tuple[list[tuple[Any, ...]], list[str] | None]:
        self._require_chdb()
        if self._session is None:
            raise RuntimeError("ChDBAdapter is not loaded; call load() first")
        raw = self._session.query(sql, "JSONCompact")
        text = raw.bytes().decode("utf-8") if hasattr(raw, "bytes") else str(raw)
        payload = json.loads(text)
        cols = [m["name"] for m in payload.get("meta", [])] or None
        rows = [tuple(r) for r in payload.get("data", [])]
        return rows, cols

    def run_stage_3b(
        self,
        columns: Sequence[str],
        *,
        row_limit: int | None = None,
    ) -> Mapping[str, Any]:
        if chdb is None:
            return self.unavailable_result()
        col_list = ", ".join(columns)
        sql = f"SELECT {col_list} FROM hits"
        if row_limit is not None:
            sql += f" LIMIT {int(row_limit)}"
        t0 = time.perf_counter()
        rows, cols = self.run_query("STAGE_3B", sql)
        elapsed = time.perf_counter() - t0
        return {
            "status": "ok",
            "row_count": len(rows),
            "elapsed_seconds": elapsed,
            "column_names": cols or list(columns),
            "extract_format": "json_compact",
        }

    def run_stage_4b(
        self,
        *,
        num_lookups: int = STAGE_4B_DEFAULT_LOOKUPS,
        num_inserts: int = STAGE_4B_DEFAULT_INSERTS,
        seed: int = STAGE_4B_DEFAULT_SEED,
    ) -> Mapping[str, Any]:
        return {
            "status": "skipped_unsupported",
            "error": (
                "chdb is not installed"
                if chdb is None
                else "chDB is optimized for OLAP and not used for durable single-row OLTP writes"
            ),
        }

    def close(self) -> None:
        if self._session is not None:
            try:
                cleanup = getattr(self._session, "cleanup", None)
                if callable(cleanup):
                    cleanup()
            finally:
                self._session = None
