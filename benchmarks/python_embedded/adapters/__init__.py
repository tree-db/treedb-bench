"""Adapter contract package for embedded Python benchmarks."""

from __future__ import annotations

from .base import (
    ALLOWED_STATUSES,
    EmbeddedAdapter,
    QueryOutcome,
    StageResult,
)

__all__ = [
    "ALLOWED_STATUSES",
    "EmbeddedAdapter",
    "QueryOutcome",
    "StageResult",
]
