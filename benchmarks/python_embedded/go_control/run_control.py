"""Stage 4C wrapper invoking ``cmd/clickbench_treedb`` on a compacted Stage 2 DB dir.

Critical constraints (audited against ``cmd/clickbench_treedb/main.go``):
- ``cmd/clickbench_treedb`` ONLY accepts ``-profile durable`` or ``-profile fast``
  (passing ``command_wal_durable`` silently falls through to ``ProfileFast``).
  This wrapper maps strictly:
    ``command_wal_durable`` / ``strict_durable`` / ``durable`` -> ``durable``
    ``no_wal_fast`` / ``disable_wal`` / ``fast`` -> ``fast``
  and rejects ``command_wal_relaxed`` / ``relaxed_sync``.
- ``cmd/clickbench_treedb`` is TSV-only, so Stage 4C always runs with
  ``-skip-load`` against the compacted Stage 2 DB directory and marks Stage 1
  Parquet load as ``skipped_unsupported``.
- Explicit ``TREEDB_COLUMN_BLOCK_CACHE_MB``, ``GOMEMLIMIT``, and
  ``-max-memory-gb`` are always passed so ``Python / Go`` isolates bridge cost.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Mapping, Sequence

try:
    from ..adapters.base import QueryOutcome, StageResult
    from ..queries import is_offset_tie_sensitive
except ImportError:  # pragma: no cover - direct script/sys.path import fallback
    PKG_DIR = Path(__file__).resolve().parent.parent
    if str(PKG_DIR) not in sys.path:
        sys.path.insert(0, str(PKG_DIR))
    from adapters.base import QueryOutcome, StageResult  # type: ignore
    from queries import is_offset_tie_sensitive  # type: ignore

GO_PROFILE_MAP: dict[str, str] = {
    "command_wal_durable": "durable",
    "strict_durable": "durable",
    "durable": "durable",
    "no_wal_fast": "fast",
    "disable_wal": "fast",
    "fast": "fast",
}

_SCHEMA_DURABILITY_MAP: dict[str, str] = {
    "durable": "strict_durable",
    "fast": "disable_wal",
}

_REJECTED_PROFILES: frozenset[str] = frozenset({"command_wal_relaxed", "relaxed_sync"})

_DURABLE_ONLY_GO_ENGINES: frozenset[str] = frozenset(
    {"column", "column_shredded", "hybrid"}
)


def normalize_go_engine(engine: str) -> str:
    """Normalize a ``cmd/clickbench_treedb`` engine name the same way the Go runner does."""
    return str(engine).strip().lower()


def _validate_cache_state(cache_state: str) -> str:
    """Reject ``cold`` per-query labels until per-query cache-reset isolation exists."""
    normalized = str(cache_state).strip().lower()
    if normalized == "cold":
        raise ValueError(
            "cache_state='cold' is rejected for go_control: cmd/clickbench_treedb "
            "executes all queries and retries on a single shared open backend without "
            "resetting caches between queries, so per-query timings cannot be labeled 'cold'"
        )
    return normalized


def validate_query_selection(queries: str) -> str:
    """Validate an explicit ``-queries`` selection and reject empty or duplicate IDs."""
    raw = str(queries).strip()
    if not raw:
        raise ValueError(
            "queries selection must be non-empty (use 'all' or comma-separated query indices)"
        )
    if raw.lower() == "all":
        return "all"
    parts = [p.strip() for p in raw.split(",") if p.strip()]
    if not parts:
        raise ValueError(f"queries selection {queries!r} resolves to no query IDs")
    seen: set[str] = set()
    indices: list[str] = []
    for part in parts:
        token = part.upper()
        if token.startswith("Q"):
            token = token[1:]
        try:
            idx = int(token)
        except ValueError as exc:
            raise ValueError(
                f"invalid query ID {part!r} in queries selection {queries!r}"
            ) from exc
        if idx < 0:
            raise ValueError(
                f"query ID must be non-negative, got {idx} in {queries!r}"
            )
        qid = f"Q{idx:02d}"
        if qid in seen:
            raise ValueError(
                f"queries selection {queries!r} contains duplicate query ID {qid}"
            )
        seen.add(qid)
        indices.append(str(idx))
    return ",".join(indices)


def map_go_profile(profile: str) -> str:
    """Strictly map a durability/profile name to ``'durable'`` or ``'fast'``."""
    key = profile.strip().lower()
    if key in _REJECTED_PROFILES:
        raise ValueError(
            f"Profile {profile!r} is unsupported by cmd/clickbench_treedb "
            "(only 'durable' and 'fast' are accepted; rejecting to avoid silent fallthrough to ProfileFast)"
        )
    if key not in GO_PROFILE_MAP:
        raise ValueError(
            f"Unsupported go_control profile {profile!r}; expected one of {sorted(GO_PROFILE_MAP)}"
        )
    return GO_PROFILE_MAP[key]


def build_control_env(
    *,
    block_cache_mb: int,
    gomemlimit: str,
    base_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build subprocess environment with explicit cache and Go memory budgets."""
    if block_cache_mb <= 0:
        raise ValueError(f"block_cache_mb must be positive, got {block_cache_mb}")
    if not str(gomemlimit).strip():
        raise ValueError("gomemlimit must be non-empty")
    env = dict(os.environ if base_env is None else base_env)
    env["TREEDB_COLUMN_BLOCK_CACHE_MB"] = str(int(block_cache_mb))
    env["GOMEMLIMIT"] = str(gomemlimit).strip()
    return env


def build_clickbench_command(
    binary: Path | str,
    db_dir: Path | str,
    out_path: Path | str,
    *,
    profile: str = "command_wal_durable",
    max_memory_gb: int = 8,
    queries: str = "all",
    tries: int = 1,
    engine: str = "column",
    query_timeout: str | None = None,
) -> list[str]:
    """Build the ``cmd/clickbench_treedb`` CLI invocation with ``-skip-load``."""
    if max_memory_gb <= 0:
        raise ValueError(f"max_memory_gb must be positive, got {max_memory_gb}")
    if tries <= 0:
        raise ValueError(f"tries must be positive, got {tries}")

    go_profile = map_go_profile(profile)
    norm_engine = normalize_go_engine(engine)
    if go_profile == "fast" and norm_engine in _DURABLE_ONLY_GO_ENGINES:
        raise ValueError(
            f"Profile {profile!r} maps to 'fast', which is rejected for engine "
            f"{norm_engine!r}: cmd/clickbench_treedb forces durable mode for "
            f"{sorted(_DURABLE_ONLY_GO_ENGINES)}"
        )
    norm_queries = validate_query_selection(queries)
    cmd = [
        str(binary),
        "-db-dir",
        str(db_dir),
        "-engine",
        norm_engine,
        "-profile",
        go_profile,
        "-skip-load",
        "-max-memory-gb",
        str(int(max_memory_gb)),
        "-queries",
        norm_queries,
        "-tries",
        str(int(tries)),
        "-out",
        str(out_path),
    ]
    if query_timeout:
        cmd.extend(["-query-timeout", str(query_timeout)])
    return cmd


def _default_hardware() -> dict[str, Any]:
    total_mem = 1
    try:
        pages = os.sysconf("SC_PHYS_PAGES")
        page_size = os.sysconf("SC_PAGE_SIZE")
        if pages > 0 and page_size > 0:
            total_mem = int(pages) * int(page_size)
    except (AttributeError, OSError, ValueError):
        total_mem = 1
    return {
        "os": sys.platform,
        "arch": platform.machine() or "unknown",
        "cpu_count": max(1, os.cpu_count() or 1),
        "total_memory_bytes": total_mem,
        "python_version": platform.python_version(),
    }


def _normalize_query_id(entry: Mapping[str, Any]) -> str:
    idx = entry.get("index")
    if isinstance(idx, int):
        return f"Q{idx:02d}"
    raw = str(entry.get("name", "Q0")).strip().upper()
    if raw.startswith("Q"):
        raw = raw[1:]
    return f"Q{int(raw):02d}"


def normalize_control_report(
    report: Mapping[str, Any],
    *,
    tier: str,
    input_parquet_bytes: int,
    engine_version: str = "unknown",
    cache_state: str = "warm",
    git_shas: Mapping[str, str] | None = None,
    hardware: Mapping[str, Any] | None = None,
    block_cache_mb: int | None = None,
    gomemlimit: str | None = None,
    max_memory_gb: int | None = None,
) -> dict[str, Any]:
    """Normalize a raw ``cmd/clickbench_treedb`` JSON report into ``StageResult`` dict."""
    go_profile = map_go_profile(str(report.get("profile", "durable")))
    schema_durability = _SCHEMA_DURABILITY_MAP[go_profile]
    cache_state = _validate_cache_state(cache_state)

    query_outcomes: list[QueryOutcome] = []
    query_seconds_by_id: dict[str, float] = {}
    seen_qids: set[str] = set()
    total_query_sec = 0.0
    any_error = False

    for entry in report.get("queries", []):
        qid = _normalize_query_id(entry)
        if qid in seen_qids:
            raise ValueError(
                f"Duplicate query ID {qid!r} in go_control report"
            )
        seen_qids.add(qid)
        raw_status = str(entry.get("status", "error"))
        status = "ok" if raw_status == "ok" else "error"
        if status != "ok":
            any_error = True
        elapsed = entry.get("median_sec")
        if elapsed is None:
            elapsed = entry.get("best_sec")
        if elapsed is not None:
            elapsed = float(elapsed)
            query_seconds_by_id[qid] = elapsed
            total_query_sec += elapsed
        query_outcomes.append(
            QueryOutcome(
                id=qid,
                status=status,
                elapsed_seconds=elapsed,
                row_count=int(entry["result_rows"]) if entry.get("result_rows") is not None else None,
                result_sha256=None,
                offset_tie_sensitive=is_offset_tie_sensitive(qid),
                cache_state=cache_state,
                error=entry.get("error") or None,
            )
        )

    if not query_outcomes:
        raise ValueError("go_control report contains no queries")

    stage_status = "error" if any_error else "ok"
    shas = dict(git_shas) if git_shas else {"treedb_bench": "0000000"}
    hw = dict(hardware) if hardware else _default_hardware()

    budget_parts: list[str] = []
    if block_cache_mb is not None:
        budget_parts.append(f"TREEDB_COLUMN_BLOCK_CACHE_MB={block_cache_mb}")
    if gomemlimit:
        budget_parts.append(f"GOMEMLIMIT={gomemlimit}")
    if max_memory_gb is not None:
        budget_parts.append(f"-max-memory-gb={max_memory_gb}")
    budget_desc = ", ".join(budget_parts) if budget_parts else "unspecified memory budgets"

    caveats = [
        "Stage 1 Parquet load is skipped_unsupported on go_control (cmd/clickbench_treedb is TSV-only; runs -skip-load on Stage 2 compacted DB dir).",
        f"Go-native reference (cmd/clickbench_treedb) uses OptionsFor + OpenBackendWithCachedLeafLog with warm_reopen ({budget_desc}); differs from Python Stage 3A reopen mode (read_only_v1) and omits canonical result SHA-256 digests, so timing deltas are reference comparisons rather than isolated Python/C-ABI bridge overhead.",
        "cmd/clickbench_treedb reports row counts and timings without canonical result SHA-256 digests.",
    ]

    result = StageResult(
        tier=tier,
        engine="treedb_go_control",
        engine_version=engine_version,
        durability_mode=schema_durability,
        cache_state=cache_state,
        git_shas=shas,
        hardware=hw,
        timings={
            "load_seconds": None,
            "compact_seconds": None,
            "reopen_seconds": None,
            "extract_seconds": None,
            "query_total_seconds": total_query_sec,
            "query_seconds_by_id": query_seconds_by_id,
        },
        disk_wal_excluded_bytes=int(report["disk_wal_excl_bytes"])
        if report.get("disk_wal_excl_bytes") is not None
        else None,
        disk_total_bytes=int(report["disk_total_bytes"])
        if report.get("disk_total_bytes") is not None
        else None,
        input_parquet_bytes=int(input_parquet_bytes),
        peak_rss_bytes=None,
        swap_in_delta=None,
        swap_out_delta=None,
        memory_limit_bytes=(int(max_memory_gb) << 30) if max_memory_gb is not None else None,
        reopen_mode="warm_reopen",
        status=stage_status,
        error=None if stage_status == "ok" else "one or more go_control queries failed",
        parity_sha256=None,
        stage="stage_4c_go_control",
        queries=query_outcomes,
        caveats=caveats,
        metadata={
            "stage_1_parquet_load_status": "skipped_unsupported",
            "go_profile": go_profile,
            "db_dir": report.get("db_dir"),
            "engine": report.get("engine"),
            "block_cache_mb": block_cache_mb,
            "gomemlimit": gomemlimit,
            "max_memory_gb": max_memory_gb,
            "option_delta": "OptionsFor+OpenBackendWithCachedLeafLog vs cabi/db.go sizing='columnar'",
            "skip_load": True,
        },
    )
    return result.to_dict()


def run_go_control(
    binary: Path | str,
    db_dir: Path | str,
    *,
    tier: str,
    input_parquet_bytes: int,
    profile: str = "command_wal_durable",
    block_cache_mb: int = 512,
    gomemlimit: str = "8GiB",
    max_memory_gb: int = 8,
    queries: str = "all",
    tries: int = 1,
    engine: str = "column",
    engine_version: str = "unknown",
    cache_state: str = "warm",
    query_timeout: str | None = None,
    git_shas: Mapping[str, str] | None = None,
    hardware: Mapping[str, Any] | None = None,
    timeout_seconds: int | None = None,
) -> dict[str, Any]:
    """Execute ``cmd/clickbench_treedb`` with ``-skip-load`` and return normalized JSON."""
    cache_state = _validate_cache_state(cache_state)
    env = build_control_env(block_cache_mb=block_cache_mb, gomemlimit=gomemlimit)
    with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as tmp:
        out_path = Path(tmp.name)
    try:
        cmd = build_clickbench_command(
            binary=binary,
            db_dir=db_dir,
            out_path=out_path,
            profile=profile,
            max_memory_gb=max_memory_gb,
            queries=queries,
            tries=tries,
            engine=engine,
            query_timeout=query_timeout,
        )
        proc = subprocess.run(
            cmd,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"clickbench_treedb exited with {proc.returncode}: {proc.stderr.strip() or proc.stdout.strip()}"
            )
        report = json.loads(out_path.read_text(encoding="utf-8"))
        return normalize_control_report(
            report,
            tier=tier,
            input_parquet_bytes=input_parquet_bytes,
            engine_version=engine_version,
            cache_state=cache_state,
            git_shas=git_shas,
            hardware=hardware,
            block_cache_mb=block_cache_mb,
            gomemlimit=gomemlimit,
            max_memory_gb=max_memory_gb,
        )
    finally:
        out_path.unlink(missing_ok=True)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run Stage 4C Go-native ClickBench control against a compacted Stage 2 DB dir."
    )
    parser.add_argument("--binary", required=True, help="Path to clickbench_treedb binary")
    parser.add_argument("--db-dir", required=True, help="Compacted Stage 2 TreeDB directory")
    parser.add_argument("--tier", required=True, help="Dataset tier (synthetic, cb-100k, cb-1m, cb-10m, cb-100m)")
    parser.add_argument("--input-parquet-bytes", type=int, default=0, help="Size of input Parquet file in bytes")
    parser.add_argument("--profile", default="command_wal_durable", help="command_wal_durable or no_wal_fast")
    parser.add_argument("--block-cache-mb", type=int, default=512, help="TREEDB_COLUMN_BLOCK_CACHE_MB value")
    parser.add_argument("--gomemlimit", default="8GiB", help="GOMEMLIMIT value")
    parser.add_argument("--max-memory-gb", type=int, default=8, help="-max-memory-gb value")
    parser.add_argument("--queries", default="all", help="Comma-separated query indices or 'all'")
    parser.add_argument("--tries", type=int, default=1, help="Timed tries per query")
    parser.add_argument("--engine", default="column", help="Table engine label passed to clickbench_treedb")
    parser.add_argument("--engine-version", default="unknown", help="Engine version string")
    parser.add_argument("--cache-state", default="warm", choices=["warm", "warm_only_no_root"])
    parser.add_argument("--query-timeout", default=None, help="Optional Go duration per query (e.g. 30s)")
    parser.add_argument("--out", default=None, help="Optional output path for normalized StageResult JSON")
    args = parser.parse_args(list(argv) if argv is not None else None)

    result = run_go_control(
        args.binary,
        args.db_dir,
        tier=args.tier,
        input_parquet_bytes=args.input_parquet_bytes,
        profile=args.profile,
        block_cache_mb=args.block_cache_mb,
        gomemlimit=args.gomemlimit,
        max_memory_gb=args.max_memory_gb,
        queries=args.queries,
        tries=args.tries,
        engine=args.engine,
        engine_version=args.engine_version,
        cache_state=args.cache_state,
        query_timeout=args.query_timeout,
    )
    payload = json.dumps(result, indent=2)
    if args.out:
        Path(args.out).write_text(payload + "\n", encoding="utf-8")
    else:
        print(payload)
    return 1 if result.get("status") == "error" else 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
