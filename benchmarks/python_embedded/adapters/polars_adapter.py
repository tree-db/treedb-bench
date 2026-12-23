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

    def _sql_sum(self, expr: Any, alias: str | None = None) -> Any:
        p = self._require_polars()
        out = p.when(expr.count() > 0).then(expr.sum()).otherwise(None)
        return out.alias(alias) if alias is not None else out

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
        if query_id == "Q01":
            return lf.filter(p.col("AdvEngineID") != 0).select(p.len().alias("count"))
        if query_id == "Q02":
            return lf.select(
                [
                    self._sql_sum(p.col("AdvEngineID"), "sum_adv"),
                    p.len().alias("count"),
                    p.col("ResolutionWidth").mean().alias("avg_rw"),
                ]
            )
        if query_id == "Q03":
            return lf.select(p.col("UserID").mean().alias("avg_user_id"))
        if query_id == "Q05":
            return lf.select(p.col("SearchPhrase").drop_nulls().n_unique().alias("distinct_phrases"))
        if query_id == "Q06":
            return lf.select(
                [
                    ev_date.min().alias("min_date"),
                    ev_date.max().alias("max_date"),
                ]
            )
        if query_id == "Q07":
            return (
                lf.filter(p.col("AdvEngineID") != 0)
                .group_by("AdvEngineID")
                .agg(p.len().alias("c"))
                .sort("c", descending=True)
            )
        if query_id == "Q08":
            return (
                lf.group_by("RegionID")
                .agg(p.col("UserID").drop_nulls().n_unique().alias("u"))
                .sort("u", descending=True)
                .head(10)
            )
        if query_id == "Q10":
            return (
                lf.filter(p.col("MobilePhoneModel") != "")
                .group_by("MobilePhoneModel")
                .agg(p.col("UserID").drop_nulls().n_unique().alias("u"))
                .sort("u", descending=True)
                .head(10)
            )
        if query_id == "Q11":
            return (
                lf.filter(p.col("MobilePhoneModel") != "")
                .group_by(["MobilePhone", "MobilePhoneModel"])
                .agg(p.col("UserID").drop_nulls().n_unique().alias("u"))
                .sort("u", descending=True)
                .head(10)
            )
        if query_id == "Q13":
            return (
                lf.filter(p.col("SearchPhrase") != "")
                .group_by("SearchPhrase")
                .agg(p.col("UserID").drop_nulls().n_unique().alias("u"))
                .sort("u", descending=True)
                .head(10)
            )
        if query_id == "Q14":
            return (
                lf.filter(p.col("SearchPhrase") != "")
                .group_by(["SearchEngineID", "SearchPhrase"])
                .agg(p.len().alias("c"))
                .sort("c", descending=True)
                .head(10)
            )
        if query_id == "Q15":
            return (
                lf.group_by("UserID")
                .agg(p.len().alias("c"))
                .sort("c", descending=True)
                .head(10)
            )
        if query_id == "Q16":
            return (
                lf.group_by(["UserID", "SearchPhrase"])
                .agg(p.len().alias("c"))
                .sort("c", descending=True)
                .head(10)
            )
        if query_id == "Q17":
            return (
                lf.group_by(["UserID", "SearchPhrase"])
                .agg(p.len().alias("c"))
                .head(10)
            )
        if query_id == "Q19":
            return lf.filter(p.col("UserID") == 435090932899640449).select("UserID")
        if query_id == "Q20":
            return lf.filter(p.col("URL").str.contains("google", literal=True)).select(
                p.len().alias("count")
            )
        if query_id == "Q21":
            return (
                lf.filter(
                    p.col("URL").str.contains("google", literal=True)
                    & (p.col("SearchPhrase") != "")
                )
                .group_by("SearchPhrase")
                .agg([p.col("URL").min().alias("min_url"), p.len().alias("c")])
                .sort("c", descending=True)
                .head(10)
            )
        if query_id == "Q22":
            return (
                lf.filter(
                    p.col("Title").str.contains("Google", literal=True)
                    & (~p.col("URL").str.contains(".google.", literal=True))
                    & (p.col("SearchPhrase") != "")
                )
                .group_by("SearchPhrase")
                .agg(
                    [
                        p.col("URL").min().alias("min_url"),
                        p.col("Title").min().alias("min_title"),
                        p.len().alias("c"),
                        p.col("UserID").drop_nulls().n_unique().alias("distinct_users"),
                    ]
                )
                .sort("c", descending=True)
                .head(10)
            )
        if query_id == "Q24":
            return (
                lf.filter(p.col("SearchPhrase") != "")
                .with_columns(ev_time.alias("_et"))
                .sort("_et", nulls_last=True)
                .select("SearchPhrase")
                .head(10)
            )
        if query_id == "Q25":
            return (
                lf.filter(p.col("SearchPhrase") != "")
                .sort("SearchPhrase")
                .select("SearchPhrase")
                .head(10)
            )
        if query_id == "Q26":
            return (
                lf.filter(p.col("SearchPhrase") != "")
                .with_columns(ev_time.alias("_et"))
                .sort(["_et", "SearchPhrase"], nulls_last=True)
                .select("SearchPhrase")
                .head(10)
            )
        if query_id == "Q27":
            return (
                lf.filter(p.col("URL") != "")
                .group_by("CounterID")
                .agg(
                    [
                        p.col("URL").str.len_chars().mean().alias("l"),
                        p.len().alias("c"),
                    ]
                )
                .filter(p.col("c") > 100000)
                .sort("l", descending=True)
                .head(25)
            )
        if query_id == "Q29":
            rw = p.col("ResolutionWidth").cast(p.Int64)
            return lf.select([self._sql_sum(rw + i, f"s{i}") for i in range(90)])
        if query_id == "Q30":
            return (
                lf.filter(p.col("SearchPhrase") != "")
                .group_by(["SearchEngineID", "ClientIP"])
                .agg(
                    [
                        p.len().alias("c"),
                        self._sql_sum(p.col("IsRefresh"), "sum_refresh"),
                        p.col("ResolutionWidth").mean().alias("avg_rw"),
                    ]
                )
                .sort("c", descending=True)
                .head(10)
            )
        if query_id == "Q31":
            return (
                lf.filter(p.col("SearchPhrase") != "")
                .group_by(["WatchID", "ClientIP"])
                .agg(
                    [
                        p.len().alias("c"),
                        self._sql_sum(p.col("IsRefresh"), "sum_refresh"),
                        p.col("ResolutionWidth").mean().alias("avg_rw"),
                    ]
                )
                .sort("c", descending=True)
                .head(10)
            )
        if query_id == "Q33":
            return (
                lf.group_by("URL")
                .agg(p.len().alias("c"))
                .sort("c", descending=True)
                .head(10)
            )
        if query_id == "Q34":
            return (
                lf.with_columns(p.lit(1).alias("_one"))
                .group_by(["_one", "URL"])
                .agg(p.len().alias("c"))
                .sort("c", descending=True)
                .head(10)
            )
        if query_id == "Q35":
            cip = p.col("ClientIP").cast(p.Int64)
            return (
                lf.with_columns(
                    [
                        (cip - 1).alias("cip1"),
                        (cip - 2).alias("cip2"),
                        (cip - 3).alias("cip3"),
                    ]
                )
                .group_by(["ClientIP", "cip1", "cip2", "cip3"])
                .agg(p.len().alias("c"))
                .sort("c", descending=True)
                .head(10)
            )
        if query_id == "Q37":
            return (
                lf.filter(
                    (p.col("CounterID") == 62)
                    & (ev_date >= dt.date(2013, 7, 1))
                    & (ev_date <= dt.date(2013, 7, 31))
                    & (p.col("DontCountHits") == 0)
                    & (p.col("IsRefresh") == 0)
                    & (p.col("Title") != "")
                )
                .group_by("Title")
                .agg(p.len().alias("PageViews"))
                .sort("PageViews", descending=True)
                .head(10)
            )
        if query_id == "Q38":
            return (
                lf.filter(
                    (p.col("CounterID") == 62)
                    & (ev_date >= dt.date(2013, 7, 1))
                    & (ev_date <= dt.date(2013, 7, 31))
                    & (p.col("IsRefresh") == 0)
                    & (p.col("IsLink") != 0)
                    & (p.col("IsDownload") == 0)
                )
                .group_by("URL")
                .agg(p.len().alias("PageViews"))
                .sort("PageViews", descending=True)
                .slice(1000, 10)
            )
        if query_id == "Q39":
            src_expr = (
                p.when((p.col("SearchEngineID") == 0) & (p.col("AdvEngineID") == 0))
                .then(p.col("Referer"))
                .otherwise(p.lit(""))
                .alias("Src")
            )
            return (
                lf.filter(
                    (p.col("CounterID") == 62)
                    & (ev_date >= dt.date(2013, 7, 1))
                    & (ev_date <= dt.date(2013, 7, 31))
                    & (p.col("IsRefresh") == 0)
                )
                .with_columns([src_expr, p.col("URL").alias("Dst")])
                .group_by(["TraficSourceID", "SearchEngineID", "AdvEngineID", "Src", "Dst"])
                .agg(p.len().alias("PageViews"))
                .sort("PageViews", descending=True)
                .slice(1000, 10)
            )
        if query_id == "Q40":
            return (
                lf.filter(
                    (p.col("CounterID") == 62)
                    & (ev_date >= dt.date(2013, 7, 1))
                    & (ev_date <= dt.date(2013, 7, 31))
                    & (p.col("IsRefresh") == 0)
                    & p.col("TraficSourceID").is_in([-1, 6])
                    & (p.col("RefererHash") == 3594120000172545465)
                )
                .with_columns(ev_date.alias("EventDate"))
                .group_by(["URLHash", "EventDate"])
                .agg(p.len().alias("PageViews"))
                .sort("PageViews", descending=True)
                .slice(100, 10)
            )
        if query_id == "Q41":
            return (
                lf.filter(
                    (p.col("CounterID") == 62)
                    & (ev_date >= dt.date(2013, 7, 1))
                    & (ev_date <= dt.date(2013, 7, 31))
                    & (p.col("IsRefresh") == 0)
                    & (p.col("DontCountHits") == 0)
                    & (p.col("URLHash") == 2868770270353813622)
                )
                .group_by(["WindowClientWidth", "WindowClientHeight"])
                .agg(p.len().alias("PageViews"))
                .sort("PageViews", descending=True)
                .slice(10000, 10)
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
