"""Optional PyArrow dataset scan-floor adapter for TreeDB Python benchmarks."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Mapping, Sequence

try:
    import pyarrow as pa  # type: ignore
    import pyarrow.dataset as ds  # type: ignore
except ImportError:  # pragma: no cover - optional dependency guard
    pa = None  # type: ignore
    ds = None  # type: ignore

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
    """Return True if pyarrow and pyarrow.dataset are installed."""
    return pa is not None and ds is not None


class ArrowUnsupportedError(NotImplementedError):
    """Raised when pyarrow is unavailable or a query exceeds scan-floor capabilities."""


class ArrowAdapter(EmbeddedAdapter):
    """Optional pyarrow.dataset scan-floor adapter for zero-ETL Parquet reads."""

    engine_id: str = "pyarrow"

    def __init__(self, *, engine_id: str | None = None) -> None:
        if engine_id is not None:
            self.engine_id = engine_id
        self._dataset: Any = None
        self._parquet_path: Path | None = None

    def engine_version(self) -> str:
        if pa is None:
            return "not-installed"
        return str(getattr(pa, "__version__", "unknown"))

    def unavailable_result(self) -> Mapping[str, Any]:
        """Return an explicit skipped_unsupported payload when pyarrow is absent."""
        return {
            "status": "skipped_unsupported",
            "error": "pyarrow is not installed",
        }

    def _require_dataset_mod(self) -> Any:
        if pa is None or ds is None:
            raise ArrowUnsupportedError("skipped_unsupported: pyarrow is not installed")
        return ds

    def load(
        self,
        parquet_path: Path,
        work_dir: Path,
        *,
        durability_mode: str = "strict_durable",
    ) -> float:
        dataset_mod = self._require_dataset_mod()
        self._parquet_path = Path(parquet_path).resolve()
        t0 = time.perf_counter()
        self._dataset = dataset_mod.dataset(str(self._parquet_path), format="parquet")
        return time.perf_counter() - t0

    def reopen(self, work_dir: Path) -> float:
        dataset_mod = self._require_dataset_mod()
        if self._parquet_path is None:
            raise RuntimeError("ArrowAdapter reopen requires prior load()")
        self._dataset = None
        t0 = time.perf_counter()
        self._dataset = dataset_mod.dataset(str(self._parquet_path), format="parquet")
        return time.perf_counter() - t0

    def run_query(
        self,
        query_id: str,
        sql: str,
    ) -> tuple[list[tuple[Any, ...]], list[str] | None]:
        self._require_dataset_mod()
        if self._dataset is None:
            raise RuntimeError("ArrowAdapter is not loaded; call load() first")
        if query_id == "Q00":
            return [(int(self._dataset.count_rows()),)], ["count"]
        raise ArrowUnsupportedError(
            f"skipped_unsupported: Arrow scan-floor adapter does not execute SQL query {query_id}"
        )

    def run_stage_3b(
        self,
        columns: Sequence[str],
        *,
        row_limit: int | None = None,
    ) -> Mapping[str, Any]:
        if not is_available():
            return self.unavailable_result()
        if self._dataset is None:
            raise RuntimeError("ArrowAdapter is not loaded; call load() first")
        t0 = time.perf_counter()
        if row_limit is not None:
            scanner = self._dataset.scanner(columns=list(columns))
            table = scanner.head(int(row_limit))
        else:
            table = self._dataset.to_table(columns=list(columns))
        elapsed = time.perf_counter() - t0
        return {
            "status": "ok",
            "row_count": int(table.num_rows),
            "elapsed_seconds": elapsed,
            "column_names": list(table.column_names),
            "extract_format": "pyarrow_table",
        }

    def run_stage_4b(
        self,
        *,
        num_lookups: int = STAGE_4B_DEFAULT_LOOKUPS,
        num_inserts: int = STAGE_4B_DEFAULT_INSERTS,
        seed: int = STAGE_4B_DEFAULT_SEED,
    ) -> Mapping[str, Any]:
        if not is_available():
            return self.unavailable_result()
        return {
            "status": "skipped_unsupported",
            "error": "pyarrow.dataset is read-only and does not support OLTP writes",
        }

    def close(self) -> None:
        self._dataset = None
