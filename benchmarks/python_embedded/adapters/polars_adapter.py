"""Polars embedded adapter for TreeDB Python benchmarks."""

from __future__ import annotations

import datetime as dt
import time
from pathlib import Path
from typing import Any, Mapping, Sequence

try:
    import polars as pl  # type: ignore
except ImportError:  # pragma: no cover - optional dependency guard
    pl = None  # type: ignore

from .base import EmbeddedAdapter

try:
    from ..metrics import DirSize, dir_size_bytes
    from ..queries import (
        STAGE_4B_DEFAULT_INSERTS,
        STAGE_4B_DEFAULT_LOOKUPS,
        STAGE_4B_DEFAULT_SEED,
    )
except ImportError:
    from metrics import DirSize, dir_size_bytes
    from queries import (
        STAGE_4B_DEFAULT_INSERTS,
        STAGE_4B_DEFAULT_LOOKUPS,
        STAGE_4B_DEFAULT_SEED,
    )

POLARS_MODES: tuple[str, ...] = ("parquet_scan", "sorted_zstd")
DEFAULT_ROW_GROUP_SIZE = 122880


class PolarsUnsupportedQueryError(NotImplementedError):
    """Raised when a query is not supported natively by the Polars adapter."""


def is_available() -> bool:
    """Return True if the polars package is installed."""
    return pl is not None


class PolarsAdapter(EmbeddedAdapter):
    """Embedded Polars benchmark adapter with lazy Parquet scan and streaming toggle."""

    engine_id: str = "polars"

    def __init__(
        self,
        *,
        mode: str = "parquet_scan",
        streaming: bool = False,
        row_group_size: int = DEFAULT_ROW_GROUP_SIZE,
        engine_id: str | None = None,
    ) -> None:
        if mode not in POLARS_MODES:
            raise ValueError(f"Invalid Polars mode {mode!r}; expected one of {POLARS_MODES}")
        self.mode = mode
        self.streaming = streaming
        self.row_group_size = int(row_group_size)
        if engine_id is not None:
            self.engine_id = engine_id
        self._lf: Any = None
        self._parquet_path: Path | None = None
        self._active_parquet_path: Path | None = None
        self._work_dir: Path | None = None

    def engine_version(self) -> str:
        if pl is None:
            return "not-installed"
        return str(getattr(pl, "__version__", "unknown"))

    def _require_polars(self) -> Any:
        if pl is None:
            raise NotImplementedError("skipped_unsupported: polars is not installed")
        return pl

    def _require_lf(self) -> Any:
        if self._lf is None:
            raise RuntimeError("PolarsAdapter is not loaded; call load() first")
        return self._lf

    def _collect(self, lf: Any) -> Any:
        if self.streaming:
            try:
                return lf.collect(engine="streaming")
            except TypeError as exc:
                if "engine" not in str(exc):
                    raise
                return lf.collect(streaming=True)
        return lf.collect()

    def _event_time_expr(self, schema: Mapping[str, Any]) -> Any:
        p = self._require_polars()
        dtype = schema.get("EventTime")
        if dtype is not None and dtype.is_integer():
            return p.from_epoch(p.col("EventTime"), time_unit="s")
        if dtype is not None and dtype == p.String:
            return p.col("EventTime").str.to_datetime(strict=False)
        return p.col("EventTime")

    def _event_date_expr(self, schema: Mapping[str, Any]) -> Any:
        p = self._require_polars()
        dtype = schema.get("EventDate")
        if dtype is not None and dtype.is_integer():
            return p.col("EventDate").cast(p.Int32).cast(p.Date)
        if dtype is not None and dtype == p.String:
            return p.col("EventDate").str.to_date(strict=False)
        return p.col("EventDate")

    def _scan(self, parquet_path: Path) -> Any:
        p = self._require_polars()
        return p.scan_parquet(str(parquet_path))

    def load(
        self,
        parquet_path: Path,
        work_dir: Path,
        *,
        durability_mode: str = "strict_durable",
    ) -> float:
        self._require_polars()
        self.close()

        self._parquet_path = Path(parquet_path).resolve()
        self._work_dir = Path(work_dir).resolve()
        self._work_dir.mkdir(parents=True, exist_ok=True)
        # Invalidate any stale derived sorted artifact from a previous input.
        (self._work_dir / "hits_sorted_zstd.parquet").unlink(missing_ok=True)
        self._active_parquet_path = self._parquet_path

        t0 = time.perf_counter()
        self._lf = self._scan(self._parquet_path)
        return time.perf_counter() - t0

    def compact(self) -> float | None:
        if self.mode != "sorted_zstd":
            return None
        if self._parquet_path is None or self._work_dir is None:
            raise RuntimeError("PolarsAdapter is not loaded; call load() first")
        t0 = time.perf_counter()
        out_path = self._work_dir / "hits_sorted_zstd.parquet"
        lf = self._scan(self._parquet_path).sort(["CounterID", "EventDate", "UserID"])
        df = self._collect(lf)
        df.write_parquet(
            str(out_path),
            compression="zstd",
            row_group_size=self.row_group_size,
        )
        self._active_parquet_path = out_path
        self._lf = self._scan(out_path)
        return time.perf_counter() - t0

    def reopen(self, work_dir: Path) -> float:
        self._require_polars()
        self._lf = None
        target_dir = Path(work_dir).resolve()
        self._work_dir = target_dir

        t0 = time.perf_counter()
        sorted_path = target_dir / "hits_sorted_zstd.parquet"
        if self.mode == "sorted_zstd" and sorted_path.exists():
            self._active_parquet_path = sorted_path
        elif self._active_parquet_path is None:
            raise RuntimeError("PolarsAdapter reopen requires prior load()")
        self._lf = self._scan(self._active_parquet_path)
        return time.perf_counter() - t0

    def disk_sizes(self, work_dir: Path | None = None) -> DirSize:
        target = Path(work_dir) if work_dir is not None else self._work_dir
        if target is None:
            raise RuntimeError("No work_dir available for disk_sizes()")
        return dir_size_bytes(target, engine="generic")

    def _run_spotlight_query(self, query_id: str) -> Any:
        p = self._require_polars()
        lf = self._require_lf()
        schema = lf.collect_schema()
        ev_time = self._event_time_expr(schema)
        ev_date = self._event_date_expr(schema)

        if query_id == "Q00":
            return lf.select(p.len().alias("count"))
        if query_id == "Q04":
            return lf.select(p.col("UserID").n_unique().alias("distinct_users"))
        if query_id == "Q09":
            return (
                lf.group_by("RegionID")
                .agg(
                    [
                        p.col("RegionID").first().alias("_rid"),
                        p.col("AdvEngineID").sum().alias("sum_adv"),
                        p.len().alias("c"),
                        p.col("ResolutionWidth").mean().alias("avg_rw"),
                        p.col("UserID").n_unique().alias("distinct_users"),
                    ]
                )
                .drop("_rid")
                .sort("c", descending=True)
                .head(10)
            )
        if query_id == "Q12":
            return (
                lf.filter(p.col("SearchPhrase") != "")
                .group_by("SearchPhrase")
                .agg(p.len().alias("c"))
                .sort("c", descending=True)
                .head(10)
            )
        if query_id == "Q18":
            return (
                lf.with_columns(ev_time.dt.minute().alias("m"))
                .group_by(["UserID", "m", "SearchPhrase"])
                .agg(p.len().alias("c"))
                .sort("c", descending=True)
                .head(10)
            )
        if query_id == "Q23":
            return (
                lf.filter(p.col("URL").str.contains("google", literal=True))
                .with_columns(ev_time.alias("EventTime"))
                .sort("EventTime")
                .head(10)
            )
        if query_id == "Q28":
            referer_key = p.col("Referer").str.replace(
                r"^https?://(?:www\.)?([^/]+)/.*$", "$1"
            )
            return (
                lf.filter(p.col("Referer") != "")
                .with_columns(referer_key.alias("k"))
                .group_by("k")
                .agg(
                    [
                        p.col("Referer").str.len_chars().mean().alias("l"),
                        p.len().alias("c"),
                        p.col("Referer").min().alias("min_referer"),
                    ]
                )
                .filter(p.col("c") > 100000)
                .sort("l", descending=True)
                .head(25)
            )
        if query_id == "Q32":
            return (
                lf.group_by(["WatchID", "ClientIP"])
                .agg(
                    [
                        p.len().alias("c"),
                        p.col("IsRefresh").sum().alias("sum_refresh"),
                        p.col("ResolutionWidth").mean().alias("avg_rw"),
                    ]
                )
                .sort("c", descending=True)
                .head(10)
            )
        if query_id == "Q36":
            return (
                lf.filter(
                    (p.col("CounterID") == 62)
                    & (ev_date >= dt.date(2013, 7, 1))
                    & (ev_date <= dt.date(2013, 7, 31))
                    & (p.col("DontCountHits") == 0)
                    & (p.col("IsRefresh") == 0)
                    & (p.col("URL") != "")
                )
                .group_by("URL")
                .agg(p.len().alias("PageViews"))
                .sort("PageViews", descending=True)
                .head(10)
            )
        if query_id == "Q42":
            return (
                lf.filter(
                    (p.col("CounterID") == 62)
                    & (ev_date >= dt.date(2013, 7, 14))
                    & (ev_date <= dt.date(2013, 7, 15))
                    & (p.col("IsRefresh") == 0)
                    & (p.col("DontCountHits") == 0)
                )
                .with_columns(ev_time.dt.truncate("1m").alias("M"))
                .group_by("M")
                .agg(p.len().alias("PageViews"))
                .sort("M")
                .slice(1000, 10)
            )
        raise PolarsUnsupportedQueryError(
            f"skipped_unsupported: query {query_id} has no native Polars LazyFrame translation"
        )

    def run_query(
        self,
        query_id: str,
        sql: str,
    ) -> tuple[list[tuple[Any, ...]], list[str] | None]:
        lf_res = self._run_spotlight_query(query_id)
        df = self._collect(lf_res)
        return df.rows(), list(df.columns)

    def run_stage_3b(
        self,
        columns: Sequence[str],
        *,
        row_limit: int | None = None,
    ) -> Mapping[str, Any]:
        if pl is None:
            return {"status": "skipped_unsupported", "error": "polars is not installed"}
        lf = self._require_lf().select(list(columns))
        if row_limit is not None:
            lf = lf.head(int(row_limit))
        t0 = time.perf_counter()
        df = self._collect(lf)
        elapsed = time.perf_counter() - t0
        return {
            "status": "ok",
            "row_count": int(df.height),
            "elapsed_seconds": elapsed,
            "column_names": list(df.columns),
            "extract_format": "polars_dataframe",
            "streaming": self.streaming,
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
            "error": "Polars does not support durable single-row OLTP writes",
        }

    def close(self) -> None:
        self._lf = None
