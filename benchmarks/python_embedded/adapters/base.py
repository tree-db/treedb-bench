"""Base protocol and result dataclasses for embedded Python benchmark adapters."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Mapping, Sequence

ALLOWED_STATUSES: tuple[str, ...] = (
    "ok",
    "skipped_unsupported",
    "warm_only_no_root",
    "oom",
    "error",
)


@dataclass
class QueryOutcome:
    """Normalized outcome for a single benchmark query."""

    id: str
    status: str
    elapsed_seconds: float | None = None
    row_count: int | None = None
    result_sha256: str | None = None
    offset_tie_sensitive: bool = False
    cache_state: str = "warm"
    error: str | None = None

    def __post_init__(self) -> None:
        if self.status not in ALLOWED_STATUSES:
            raise ValueError(
                f"Invalid query status {self.status!r}; expected one of {ALLOWED_STATUSES}"
            )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class StageResult:
    """Schema-aligned result record for a single engine/tier/stage run."""

    tier: str
    engine: str
    engine_version: str
    durability_mode: str
    cache_state: str
    git_shas: dict[str, str]
    hardware: dict[str, Any]
    timings: dict[str, Any]
    disk_wal_excluded_bytes: int | None
    disk_total_bytes: int | None
    input_parquet_bytes: int
    peak_rss_bytes: int | None
    swap_in_delta: int | None
    swap_out_delta: int | None
    memory_limit_bytes: int | None
    reopen_mode: str
    status: str
    error: str | None = None
    parity_sha256: str | None = None
    stage: str | None = None
    queries: list[QueryOutcome] = field(default_factory=list)
    caveats: list[str] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)
    schema_version: str = "treedb_python_embedded_result/v1"

    def __post_init__(self) -> None:
        if self.status not in ALLOWED_STATUSES:
            raise ValueError(
                f"Invalid status {self.status!r}; expected one of {ALLOWED_STATUSES}"
            )

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "schema_version": self.schema_version,
            "tier": self.tier,
            "engine": self.engine,
            "engine_version": self.engine_version,
            "durability_mode": self.durability_mode,
            "cache_state": self.cache_state,
            "git_shas": dict(self.git_shas),
            "hardware": dict(self.hardware),
            "timings": dict(self.timings),
            "disk_wal_excluded_bytes": self.disk_wal_excluded_bytes,
            "disk_total_bytes": self.disk_total_bytes,
            "input_parquet_bytes": self.input_parquet_bytes,
            "peak_rss_bytes": self.peak_rss_bytes,
            "swap_in_delta": self.swap_in_delta,
            "swap_out_delta": self.swap_out_delta,
            "memory_limit_bytes": self.memory_limit_bytes,
            "reopen_mode": self.reopen_mode,
            "status": self.status,
            "error": self.error,
            "parity_sha256": self.parity_sha256,
        }
        if self.stage is not None:
            payload["stage"] = self.stage
        if self.queries:
            payload["queries"] = [q.to_dict() for q in self.queries]
        if self.caveats:
            payload["caveats"] = list(self.caveats)
        if self.metadata:
            payload["metadata"] = dict(self.metadata)
        return payload


class EmbeddedAdapter(ABC):
    """Lifecycle contract implemented by each embedded engine adapter."""

    engine_id: str

    @abstractmethod
    def engine_version(self) -> str:
        """Return the installed engine version string."""

    @abstractmethod
    def load(
        self,
        parquet_path: Path,
        work_dir: Path,
        *,
        durability_mode: str = "strict_durable",
    ) -> float:
        """Load hits.parquet into work_dir and return elapsed seconds."""

    def compact(self) -> float | None:
        """Optionally compact/checkpoint storage and return elapsed seconds or None."""
        return None

    @abstractmethod
    def reopen(self, work_dir: Path) -> float:
        """Close and reopen the database from work_dir; return elapsed seconds."""

    @abstractmethod
    def run_query(self, query_id: str, sql: str) -> tuple[list[tuple[Any, ...]], list[str] | None]:
        """Execute one ClickBench query and return (rows, optional column names)."""

    def run_stage_3b(
        self,
        columns: Sequence[str],
        *,
        row_limit: int | None = None,
    ) -> Mapping[str, Any]:
        """Run Stage 3B projected extract; adapters may return skipped_unsupported."""
        return {"status": "skipped_unsupported", "error": "not implemented"}

    def run_stage_4b(
        self,
        *,
        num_lookups: int = 1000,
        num_inserts: int = 1000,
        seed: int = 20261222,
    ) -> Mapping[str, Any]:
        """Run Stage 4B hits_oltp mixed workload; adapters may return skipped_unsupported."""
        return {"status": "skipped_unsupported", "error": "not implemented"}

    @abstractmethod
    def close(self) -> None:
        """Release all open handles and resources."""
