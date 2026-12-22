"""Isolated subprocess CLI runner for TreeDB embedded Python benchmarks.

Runs each ``(engine, stage)`` pair in a clean ``python3 -E -s`` child process,
validates every result strictly against ``result.schema.json``, verifies
canonical SHA-256 query parity against the DuckDB reference engine, and records
git SHAs plus host hardware specs.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Mapping, Sequence

# Support both package import (`python -m benchmarks.python_embedded.runner`)
# and direct script execution (`python3 -E -s benchmarks/python_embedded/runner.py`).
_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

from adapters.base import EmbeddedAdapter, QueryOutcome, StageResult  # noqa: E402
from datasets import (  # noqa: E402
    DEFAULT_SYNTHETIC_ROWS,
    generate_synthetic_dataset,
    load_manifest,
    resolve_data_dir,
)
from metrics import (  # noqa: E402
    detect_memory_limit_bytes,
    dir_size_bytes,
    peak_rss_bytes,
    read_vmstat_swap,
    swap_delta,
    try_drop_caches,
)
from queries import (  # noqa: E402
    CLICKBENCH_QUERIES,
    SPOTLIGHT_QUERY_IDS,
    STAGE_3B_COLUMNS,
    STAGE_4B_DEFAULT_INSERTS,
    STAGE_4B_DEFAULT_LOOKUPS,
    STAGE_4B_DEFAULT_SEED,
    canonical_result_sha256,
    is_offset_tie_sensitive,
    stage_3b_row_limit_for_tier,
)

SCHEMA_PATH = _THIS_DIR / "result.schema.json"
VALID_TIERS: tuple[str, ...] = ("synthetic", "cb-100k", "cb-1m", "cb-10m", "cb-100m")
STAGE_ALIASES: dict[str, str] = {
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
    "4a": "stage_4a_secondary",
    "stage_4a": "stage_4a_secondary",
    "stage_4a_secondary": "stage_4a_secondary",
    "4b": "stage_4b_oltp",
    "stage_4b": "stage_4b_oltp",
    "stage_4b_oltp": "stage_4b_oltp",
    "4c": "stage_4c_go_control",
    "stage_4c": "stage_4c_go_control",
    "stage_4c_go_control": "stage_4c_go_control",
}


class ParityError(RuntimeError):
    """Raised when an engine's canonical query digest differs from DuckDB."""


def is_isolated_python() -> bool:
    """Return True when interpreter was launched with ``-E -s`` (or ``-I``)."""
    return bool(sys.flags.isolated or (sys.flags.ignore_environment and sys.flags.no_user_site))


def load_result_schema(schema_path: Path | None = None) -> dict[str, Any]:
    """Load ``result.schema.json``."""
    target = schema_path or SCHEMA_PATH
    with target.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def validate_result_dict(payload: Mapping[str, Any], schema_path: Path | None = None) -> None:
    """Validate a single ``StageResult`` dict strictly against ``result.schema.json``."""
    import jsonschema  # type: ignore

    schema = load_result_schema(schema_path)
    validator = jsonschema.Draft202012Validator(schema)
    validator.validate(dict(payload))


def validate_site_payload(payload: Mapping[str, Any], schema_path: Path | None = None) -> None:
    """Validate a ``site_payload.json`` dict against ``result.schema.json#/$defs/sitePayload``."""
    import jsonschema  # type: ignore

    schema = load_result_schema(schema_path)
    sub_schema = {
        "$schema": schema.get("$schema", "https://json-schema.org/draft/2020-12/schema"),
        "$defs": schema.get("$defs", {}),
        "$ref": "#/$defs/sitePayload",
    }
    validator = jsonschema.Draft202012Validator(sub_schema)
    validator.validate(dict(payload))


def _run_git_cmd(args: Sequence[str], cwd: Path) -> str | None:
    try:
        proc = subprocess.run(
            ["git", *args],
            cwd=str(cwd),
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        if proc.returncode == 0:
            return proc.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None
    return None


def collect_git_info(repo_root: Path | None = None) -> tuple[dict[str, str], bool]:
    """Return ``(git_shas, is_dirty)`` for the benchmark repository."""
    root = repo_root or _THIS_DIR
    sha = _run_git_cmd(["rev-parse", "HEAD"], root) or "0000000"
    status = _run_git_cmd(["status", "--porcelain"], root)
    is_dirty = bool(status and status.strip())
    return {"treedb_bench": sha}, is_dirty


def _detect_cpu_model() -> str:
    if sys.platform == "linux":
        cpuinfo = Path("/proc/cpuinfo")
        if cpuinfo.exists():
            try:
                for line in cpuinfo.read_text(encoding="utf-8", errors="replace").splitlines():
                    if line.lower().startswith("model name") and ":" in line:
                        return line.split(":", 1)[1].strip()
            except OSError:
                pass
    if sys.platform == "darwin":
        try:
            proc = subprocess.run(
                ["sysctl", "-n", "machdep.cpu.brand_string"],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                return proc.stdout.strip()
        except (OSError, subprocess.SubprocessError):
            pass
    return platform.processor() or "unknown"


def _detect_total_memory_bytes() -> int:
    try:
        pages = os.sysconf("SC_PHYS_PAGES")
        page_size = os.sysconf("SC_PAGE_SIZE")
        if pages > 0 and page_size > 0:
            return int(pages) * int(page_size)
    except (AttributeError, OSError, ValueError):
        pass
    if sys.platform == "darwin":
        try:
            proc = subprocess.run(
                ["sysctl", "-n", "hw.memsize"],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                return int(proc.stdout.strip())
        except (OSError, subprocess.SubprocessError, ValueError):
            pass
    return 1


def _detect_swap_total_bytes() -> int | None:
    if sys.platform == "linux":
        meminfo = Path("/proc/meminfo")
        if meminfo.exists():
            try:
                for line in meminfo.read_text(encoding="utf-8", errors="replace").splitlines():
                    if line.startswith("SwapTotal:"):
                        parts = line.split()
                        if len(parts) >= 2:
                            return int(parts[1]) * 1024
            except (OSError, ValueError):
                return None
    if sys.platform == "darwin":
        try:
            proc = subprocess.run(
                ["sysctl", "-n", "vm.swapusage"],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            if proc.returncode == 0 and "total =" in proc.stdout:
                token = proc.stdout.split("total =", 1)[1].strip().split()[0]
                if token.endswith("M"):
                    return int(float(token[:-1]) * 1024 * 1024)
                if token.endswith("G"):
                    return int(float(token[:-1]) * 1024 * 1024 * 1024)
        except (OSError, subprocess.SubprocessError, ValueError):
            return None
    return None


def _detect_storage_kind() -> str:
    if sys.platform == "linux":
        sys_block = Path("/sys/block")
        if sys_block.exists():
            try:
                names = sorted(p.name for p in sys_block.iterdir())
                if any(n.startswith("nvme") for n in names):
                    return "nvme"
                for n in names:
                    rot = sys_block / n / "queue" / "rotational"
                    if rot.exists():
                        val = rot.read_text(encoding="utf-8").strip()
                        if val == "0":
                            return "ssd"
                        if val == "1":
                            return "hdd"
            except OSError:
                pass
    return "unknown"


def collect_hardware() -> dict[str, Any]:
    """Collect host CPU, RAM, OS, kernel, NVMe/storage, and swap specs."""
    hw: dict[str, Any] = {
        "hostname": platform.node() or "unknown",
        "os": sys.platform,
        "kernel": platform.release() or "unknown",
        "arch": platform.machine() or "unknown",
        "cpu_model": _detect_cpu_model(),
        "cpu_count": max(1, os.cpu_count() or 1),
        "total_memory_bytes": _detect_total_memory_bytes(),
        "python_version": platform.python_version(),
        "storage_kind": _detect_storage_kind(),
    }
    swap_total = _detect_swap_total_bytes()
    if swap_total is not None:
        hw["swap_total_bytes"] = swap_total
    return hw


def normalize_stage(raw: str) -> str:
    key = raw.strip().lower()
    if key not in STAGE_ALIASES:
        raise ValueError(f"Unknown stage {raw!r}; expected one of {sorted(STAGE_ALIASES)}")
    return STAGE_ALIASES[key]


def parse_stages(raw: str) -> list[str]:
    out: list[str] = []
    for part in raw.split(","):
        if not part.strip():
            continue
        stage = normalize_stage(part)
        if stage not in out:
            out.append(stage)
    if not out:
        raise ValueError("At least one stage must be specified")
    return out


def parse_engines(raw: str) -> list[str]:
    out: list[str] = []
    for part in raw.split(","):
        item = part.strip()
        if item and item not in out:
            out.append(item)
    if not out:
        raise ValueError("At least one engine must be specified")
    return out


def _adapter_info_for_spec(spec: str) -> tuple[str, str]:
    """Return ``(durability_mode, default_reopen_mode)`` for an engine spec."""
    base = spec.split(":", 1)[0].lower()
    mode = spec.split(":", 1)[1].lower() if ":" in spec else ""
    if base == "duckdb":
        if mode == "parquet_view":
            return "ephemeral", "in_memory"
        return "strict_durable", "warm_reopen"
    if base == "polars":
        if mode == "sorted_zstd":
            return "strict_durable", "warm_reopen"
        return "ephemeral", "in_memory"
    if base == "sqlite":
        if mode == "wal_off":
            return "disable_wal", "warm_reopen"
        return "strict_durable", "warm_reopen"
    if base == "treedb":
        if mode in ("no_wal_fast", "disable_wal"):
            return "disable_wal", "warm_reopen"
        if mode in ("command_wal_relaxed", "relaxed_sync"):
            return "relaxed_sync", "warm_reopen"
        return "strict_durable", "warm_reopen"
    if base in ("pyarrow", "arrow", "chdb"):
        return "ephemeral", "in_memory"
    return "unknown", "none"


def build_adapter(spec: str) -> EmbeddedAdapter:
    """Instantiate an ``EmbeddedAdapter`` from an engine specification string."""
    parts = spec.split(":", 1)
    base = parts[0].strip().lower()
    mode = parts[1].strip().lower() if len(parts) > 1 else ""

    if base == "duckdb":
        from adapters.duckdb_adapter import DuckDBAdapter

        eff_mode = mode or "persistent"
        return DuckDBAdapter(mode=eff_mode, engine_id=spec)
    if base == "polars":
        from adapters.polars_adapter import PolarsAdapter

        streaming = False
        eff_mode = "parquet_scan"
        if mode == "streaming":
            streaming = True
        elif mode == "sorted_zstd_streaming":
            eff_mode = "sorted_zstd"
            streaming = True
        elif mode:
            eff_mode = mode
        return PolarsAdapter(mode=eff_mode, streaming=streaming, engine_id=spec)
    if base == "sqlite":
        from adapters.sqlite_adapter import SQLiteAdapter

        eff_mode = mode or "wal_full"
        return SQLiteAdapter(mode=eff_mode, engine_id=spec)
    if base == "treedb":
        from adapters.treedb_adapter import TreeDBAdapter

        profile = mode or "command_wal_durable"
        adapter = TreeDBAdapter(profile=profile)
        adapter.engine_id = spec
        return adapter
    if base in ("pyarrow", "arrow"):
        from adapters.arrow_adapter import ArrowAdapter

        return ArrowAdapter(engine_id=spec)
    if base == "chdb":
        from adapters.chdb_adapter import ChDBAdapter

        return ChDBAdapter(engine_id=spec)
    raise ValueError(f"Unsupported engine spec: {spec!r}")


def _resolve_disk_sizes(adapter: EmbeddedAdapter, work_dir: Path, engine_spec: str) -> tuple[int | None, int | None]:
    if not work_dir.exists():
        return None, None
    base = engine_spec.split(":", 1)[0].lower()
    engine_rule = base if base in ("treedb", "duckdb", "sqlite") else "generic"
    try:
        ds = dir_size_bytes(work_dir, engine=engine_rule)
        return ds.wal_excluded_bytes, ds.total_bytes
    except OSError:
        return None, None


def _resolve_cache_state(drop_caches_mode: str) -> tuple[str, str | None]:
    if drop_caches_mode == "off":
        return "warm", None
    state = try_drop_caches()
    if drop_caches_mode == "require" and state != "cold":
        return state, "drop_caches=require failed: root access to /proc/sys/vm/drop_caches unavailable"
    return state, None


def check_systemd_memory_limit_support(memory_limit_gb: int) -> tuple[bool, str | None]:
    """Return ``(supported, reason)`` for ``systemd-run --scope -p MemoryMax=...``."""
    if sys.platform != "linux":
        return False, f"--memory-limit-gb={memory_limit_gb} requires Linux systemd/cgroup v2 delegation (host OS is {sys.platform})"
    systemd_run = shutil.which("systemd-run")
    if not systemd_run:
        return False, "systemd-run is not available on PATH"
    try:
        proc = subprocess.run(
            [
                systemd_run,
                "--scope",
                "-p",
                f"MemoryMax={memory_limit_gb}G",
                "-p",
                "MemorySwapMax=0",
                "--",
                sys.executable,
                "-E",
                "-s",
                "-c",
                "pass",
            ],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "").strip()
            return False, f"systemd-run cgroup v2 delegation unavailable: {err}"
    except (OSError, subprocess.SubprocessError) as exc:
        return False, f"systemd-run probe failed: {exc}"
    return True, None


def _make_skipped_result(
    *,
    tier: str,
    engine_spec: str,
    stage: str,
    reason: str,
    input_parquet_bytes: int,
    git_shas: dict[str, str],
    hardware: dict[str, Any],
    cache_state: str,
    memory_limit_bytes: int | None,
    caveats: list[str] | None = None,
    metadata: dict[str, Any] | None = None,
    status: str = "skipped_unsupported",
) -> StageResult:
    durability, reopen_mode = _adapter_info_for_spec(engine_spec)
    return StageResult(
        tier=tier,
        engine=engine_spec,
        engine_version="unknown",
        durability_mode=durability,
        cache_state=cache_state,
        git_shas=git_shas,
        hardware=hardware,
        timings={},
        disk_wal_excluded_bytes=None,
        disk_total_bytes=None,
        input_parquet_bytes=input_parquet_bytes,
        peak_rss_bytes=peak_rss_bytes(),
        swap_in_delta=None,
        swap_out_delta=None,
        memory_limit_bytes=memory_limit_bytes,
        reopen_mode=reopen_mode,
        status=status,
        error=reason,
        parity_sha256=None,
        stage=stage,
        caveats=list(caveats or []),
        metadata=dict(metadata or {}),
    )


def _ensure_dataset_parquet(
    tier: str,
    *,
    data_dir: Path | None,
    explicit_parquet: Path | None,
    out_dir: Path,
    synthetic_rows: int,
) -> Path:
    if explicit_parquet is not None:
        if not explicit_parquet.exists():
            raise FileNotFoundError(f"Explicit Parquet file not found: {explicit_parquet}")
        return explicit_parquet.resolve()

    manifest = load_manifest()
    tier_info = manifest["dataset"]["tiers"][tier]
    filename = tier_info["filename"]

    if tier == "synthetic":
        target_dir = data_dir or (out_dir / "_data")
        target_dir.mkdir(parents=True, exist_ok=True)
        pq_path = target_dir / filename
        if not pq_path.exists():
            generate_synthetic_dataset(pq_path, num_rows=synthetic_rows)
        return pq_path.resolve()

    resolved_dir = resolve_data_dir(data_dir)
    pq_path = resolved_dir / filename
    if not pq_path.exists():
        raise FileNotFoundError(
            f"Dataset file {pq_path} for tier {tier!r} does not exist. "
            f"Download/slice it into {resolved_dir} (see benchmarks/python_embedded/README.md)."
        )
    return pq_path.resolve()


def _select_query_ids(queries_mode: str) -> list[str]:
    mode = queries_mode.strip().lower()
    if mode == "all":
        return sorted(CLICKBENCH_QUERIES.keys())
    if mode == "spotlight":
        return list(SPOTLIGHT_QUERY_IDS)
    out = []
    for part in queries_mode.split(","):
        p = part.strip().upper()
        if not p:
            continue
        if not p.startswith("Q"):
            p = f"Q{int(p):02d}"
        if p not in CLICKBENCH_QUERIES:
            raise ValueError(f"Unknown query ID: {part!r}")
        if p not in out:
            out.append(p)
    if not out:
        raise ValueError("No queries selected")
    return out


def _aggregate_parity_sha256(outcomes: Sequence[QueryOutcome]) -> str | None:
    import hashlib

    ok_digests = [(q.id, q.result_sha256) for q in outcomes if q.status == "ok" and q.result_sha256]
    if not ok_digests:
        return None
    payload = json.dumps(ok_digests, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _run_worker(args: argparse.Namespace) -> int:
    """Execute one ``(engine, stage)`` inside an isolated worker subprocess."""
    engine_spec: str = args.engine
    stage: str = normalize_stage(args.stage)
    tier: str = args.tier
    parquet_path = Path(args.parquet).resolve()
    input_parquet_bytes = parquet_path.stat().st_size
    work_dir = Path(args.work_dir).resolve()
    result_path = Path(args.result_path).resolve()
    result_path.parent.mkdir(parents=True, exist_ok=True)

    git_shas, is_dirty = collect_git_info(_THIS_DIR)
    hardware = collect_hardware()
    mem_limit_bytes = (
        (int(args.memory_limit_gb) << 30) if args.memory_limit_gb else detect_memory_limit_bytes()
    )
    cache_state, cache_err = _resolve_cache_state(args.drop_caches)
    durability_default, reopen_mode_default = _adapter_info_for_spec(engine_spec)
    durability_mode = args.durability_mode or durability_default

    caveats: list[str] = []
    metadata: dict[str, Any] = {
        "worker_pid": os.getpid(),
        "parent_pid": os.getppid(),
        "isolated": is_isolated_python(),
        "git_dirty": is_dirty,
        "retained_evidence_eligible": not is_dirty,
    }
    if is_dirty:
        caveats.append("Repository working tree was dirty (--allow-dirty); ineligible for retained evidence.")
    if cache_state == "warm_only_no_root":
        caveats.append("Linux page-cache drop unavailable; cache_state recorded as warm_only_no_root.")

    if cache_err is not None:
        sr = _make_skipped_result(
            tier=tier,
            engine_spec=engine_spec,
            stage=stage,
            reason=cache_err,
            input_parquet_bytes=input_parquet_bytes,
            git_shas=git_shas,
            hardware=hardware,
            cache_state=cache_state,
            memory_limit_bytes=mem_limit_bytes,
            caveats=caveats,
            metadata=metadata,
            status="error",
        )
        payload = sr.to_dict()
        validate_result_dict(payload)
        result_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        return 1

    # Stage 4C delegates to go_control wrapper.
    if stage == "stage_4c_go_control":
        if not args.go_control_binary:
            sr = _make_skipped_result(
                tier=tier,
                engine_spec="treedb_go_control",
                stage=stage,
                reason="go_control binary not provided (--go-control-binary); skipping Stage 4C",
                input_parquet_bytes=input_parquet_bytes,
                git_shas=git_shas,
                hardware=hardware,
                cache_state=cache_state,
                memory_limit_bytes=mem_limit_bytes,
                caveats=caveats,
                metadata=metadata,
            )
        else:
            from go_control.run_control import run_go_control

            go_res = run_go_control(
                args.go_control_binary,
                work_dir,
                tier=tier,
                input_parquet_bytes=input_parquet_bytes,
                profile=args.durability_mode or "command_wal_durable",
                queries=args.queries,
                tries=args.tries,
                cache_state=cache_state,
                git_shas=git_shas,
                hardware=hardware,
            )
            go_meta = dict(go_res.get("metadata") or {})
            go_meta.update(metadata)
            go_res["metadata"] = go_meta
            go_res["caveats"] = list(go_res.get("caveats") or []) + caveats
            validate_result_dict(go_res)
            result_path.write_text(json.dumps(go_res, indent=2) + "\n", encoding="utf-8")
            return 0 if go_res.get("status") == "ok" else 1
        payload = sr.to_dict()
        validate_result_dict(payload)
        result_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        return 0

    adapter = build_adapter(engine_spec)
    adapter_caveats = list(getattr(adapter, "caveats", []) or [])
    caveats.extend(adapter_caveats)
    swap_before = read_vmstat_swap()

    timings: dict[str, Any] = {}
    queries_out: list[QueryOutcome] = []
    status = "ok"
    error_msg: str | None = None
    reopen_mode = reopen_mode_default
    version = adapter.engine_version()

    try:
        if stage == "stage_1_load":
            load_sec = adapter.load(parquet_path, work_dir, durability_mode=durability_mode)
            timings["load_seconds"] = load_sec
        elif stage == "stage_2_compact":
            if work_dir.exists() and any(work_dir.iterdir()):
                try:
                    reopen_sec = adapter.reopen(work_dir)
                except RuntimeError:
                    # Stateless zero-ETL adapters (parquet_view/polars/pyarrow) require load().
                    timings["load_seconds"] = adapter.load(
                        parquet_path, work_dir, durability_mode=durability_mode
                    )
                else:
                    timings["reopen_seconds"] = reopen_sec
            else:
                timings["load_seconds"] = adapter.load(
                    parquet_path, work_dir, durability_mode=durability_mode
                )
            compact_sec = adapter.compact()
            timings["compact_seconds"] = compact_sec
            if compact_sec is None:
                metadata["compact_note"] = "no-op for engine mode"
        elif stage == "stage_3a_queries":
            if work_dir.exists() and any(work_dir.iterdir()):
                try:
                    reopen_sec = adapter.reopen(work_dir)
                except RuntimeError:
                    timings["load_seconds"] = adapter.load(
                        parquet_path, work_dir, durability_mode=durability_mode
                    )
                else:
                    timings["reopen_seconds"] = reopen_sec
            else:
                timings["load_seconds"] = adapter.load(
                    parquet_path, work_dir, durability_mode=durability_mode
                )

            if hasattr(adapter, "reopen_mode"):
                metadata["adapter_reopen_mode"] = str(getattr(adapter, "reopen_mode"))

            qids = _select_query_ids(args.queries)
            query_secs_by_id: dict[str, float] = {}
            total_sec = 0.0
            for qid in qids:
                sql = CLICKBENCH_QUERIES[qid]
                try:
                    samples: list[float] = []
                    last_rows: list[tuple[Any, ...]] = []
                    last_cols: list[str] | None = None
                    for _ in range(max(1, int(args.tries))):
                        t0 = time.perf_counter()
                        last_rows, last_cols = adapter.run_query(qid, sql)
                        samples.append(time.perf_counter() - t0)
                    median_sec = float(statistics.median(samples))
                    digest = canonical_result_sha256(
                        last_rows,
                        columns=last_cols,
                        sort_rows=True,
                        coerce_numeric_strings=True,
                    )
                    queries_out.append(
                        QueryOutcome(
                            id=qid,
                            status="ok",
                            elapsed_seconds=median_sec,
                            row_count=len(last_rows),
                            result_sha256=digest,
                            offset_tie_sensitive=is_offset_tie_sensitive(qid),
                            cache_state=cache_state,
                            error=None,
                        )
                    )
                    query_secs_by_id[qid] = median_sec
                    total_sec += median_sec
                except NotImplementedError as exc:
                    queries_out.append(
                        QueryOutcome(
                            id=qid,
                            status="skipped_unsupported",
                            elapsed_seconds=None,
                            row_count=None,
                            result_sha256=None,
                            offset_tie_sensitive=is_offset_tie_sensitive(qid),
                            cache_state=cache_state,
                            error=str(exc),
                        )
                    )
                except Exception as exc:
                    queries_out.append(
                        QueryOutcome(
                            id=qid,
                            status="error",
                            elapsed_seconds=None,
                            row_count=None,
                            result_sha256=None,
                            offset_tie_sensitive=is_offset_tie_sensitive(qid),
                            cache_state=cache_state,
                            error=f"{type(exc).__name__}: {exc}",
                        )
                    )
                    status = "error"
                    error_msg = error_msg or f"Query {qid} failed: {exc}"
            timings["query_total_seconds"] = total_sec
            timings["query_seconds_by_id"] = query_secs_by_id
            if queries_out and all(q.status == "skipped_unsupported" for q in queries_out):
                status = "skipped_unsupported"
                error_msg = "All selected queries returned skipped_unsupported"
        elif stage == "stage_3b_extract":
            if work_dir.exists() and any(work_dir.iterdir()):
                try:
                    timings["reopen_seconds"] = adapter.reopen(work_dir)
                except RuntimeError:
                    timings["load_seconds"] = adapter.load(
                        parquet_path, work_dir, durability_mode=durability_mode
                    )
            else:
                timings["load_seconds"] = adapter.load(
                    parquet_path, work_dir, durability_mode=durability_mode
                )
            row_limit = stage_3b_row_limit_for_tier(tier)
            res_3b = dict(adapter.run_stage_3b(STAGE_3B_COLUMNS, row_limit=row_limit))
            status = str(res_3b.get("status", "ok"))
            error_msg = res_3b.get("error")
            if res_3b.get("elapsed_seconds") is not None:
                timings["extract_seconds"] = float(res_3b["elapsed_seconds"])
            elif res_3b.get("extract_seconds") is not None:
                timings["extract_seconds"] = float(res_3b["extract_seconds"])
            metadata["stage_3b"] = res_3b
        elif stage == "stage_4a_secondary":
            status = "skipped_unsupported"
            error_msg = "Stage 4A secondary configuration runs are configured via explicit engine specs (e.g. duckdb:compacted_zstd_sorted, polars:sorted_zstd)"
        elif stage == "stage_4b_oltp":
            if work_dir.exists() and any(work_dir.iterdir()):
                try:
                    timings["reopen_seconds"] = adapter.reopen(work_dir)
                except RuntimeError:
                    timings["load_seconds"] = adapter.load(
                        parquet_path, work_dir, durability_mode=durability_mode
                    )
            else:
                timings["load_seconds"] = adapter.load(
                    parquet_path, work_dir, durability_mode=durability_mode
                )
            res_4b = dict(
                adapter.run_stage_4b(
                    num_lookups=int(args.oltp_lookups),
                    num_inserts=int(args.oltp_inserts),
                    seed=STAGE_4B_DEFAULT_SEED,
                )
            )
            status = str(res_4b.get("status", "ok"))
            error_msg = res_4b.get("error")
            if res_4b.get("oltp_lookup_seconds") is not None:
                timings["oltp_lookup_seconds"] = float(res_4b["oltp_lookup_seconds"])
            if res_4b.get("oltp_insert_seconds") is not None:
                timings["oltp_insert_seconds"] = float(res_4b["oltp_insert_seconds"])
            metadata["stage_4b"] = res_4b
        else:
            raise ValueError(f"Unhandled stage: {stage!r}")
    except NotImplementedError as exc:
        status = "skipped_unsupported"
        error_msg = str(exc)
    except MemoryError as exc:
        status = "oom"
        error_msg = f"MemoryError: {exc}"
    except Exception as exc:
        status = "error"
        error_msg = f"{type(exc).__name__}: {exc}"
    finally:
        adapter.close()

    swap_after = read_vmstat_swap()
    swap_in, swap_out = swap_delta(swap_before, swap_after)
    wal_excl, total_bytes = _resolve_disk_sizes(adapter, work_dir, engine_spec)
    parity_sha = _aggregate_parity_sha256(queries_out) if queries_out else None

    sr = StageResult(
        tier=tier,
        engine=engine_spec,
        engine_version=version,
        durability_mode=durability_mode,
        cache_state=cache_state,
        git_shas=git_shas,
        hardware=hardware,
        timings=timings,
        disk_wal_excluded_bytes=wal_excl,
        disk_total_bytes=total_bytes,
        input_parquet_bytes=input_parquet_bytes,
        peak_rss_bytes=peak_rss_bytes(),
        swap_in_delta=swap_in,
        swap_out_delta=swap_out,
        memory_limit_bytes=mem_limit_bytes,
        reopen_mode=reopen_mode,
        status=status,
        error=error_msg,
        parity_sha256=parity_sha,
        stage=stage,
        queries=queries_out,
        caveats=caveats,
        metadata=metadata,
    )
    payload = sr.to_dict()
    validate_result_dict(payload)
    result_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return 0 if status in ("ok", "skipped_unsupported", "warm_only_no_root") else 1


# Queries with ORDER BY <agg> DESC LIMIT N and no secondary tie-breaker that
# return equal-count ties across engines (in addition to OFFSET_TIE_SENSITIVE_QUERY_IDS).
LIMIT_TIE_SENSITIVE_QUERY_IDS: frozenset[str] = frozenset({"Q18", "Q32"})


def verify_parity(
    stage_3a_results: Sequence[Mapping[str, Any]],
    *,
    reference_engine: str = "duckdb",
    fail_on_tie_sensitive: bool = False,
) -> list[str]:
    """Verify canonical query SHA-256 parity across engines vs. DuckDB reference.

    Returns a list of tie-sensitive mismatch warnings. Raises ``ParityError``
    loudly on any row-count mismatch, any non-tie-sensitive digest mismatch, or
    any mismatch when ``fail_on_tie_sensitive=True``.
    """
    ref_result: Mapping[str, Any] | None = None
    for res in stage_3a_results:
        eng = str(res.get("engine", ""))
        if eng == reference_engine or eng.startswith(reference_engine + ":"):
            ref_result = res
            break
    if ref_result is None:
        return []

    ref_queries: dict[str, Mapping[str, Any]] = {
        str(q["id"]): q for q in ref_result.get("queries", []) if q.get("status") == "ok"
    }
    if not ref_queries:
        return []

    mismatches: list[str] = []
    warnings: list[str] = []
    for res in stage_3a_results:
        if res is ref_result:
            continue
        eng = str(res.get("engine", ""))
        for q in res.get("queries", []):
            if q.get("status") != "ok":
                continue
            qid = str(q["id"])
            ref_q = ref_queries.get(qid)
            if ref_q is None:
                continue
            ref_sha = ref_q.get("result_sha256")
            eng_sha = q.get("result_sha256")
            ref_rows = ref_q.get("row_count")
            eng_rows = q.get("row_count")
            if ref_rows != eng_rows:
                mismatches.append(
                    f"Row count mismatch for {eng} query {qid}: "
                    f"expected {ref_result['engine']}={ref_rows}, got {eng}={eng_rows}"
                )
                continue
            if ref_sha != eng_sha:
                msg = (
                    f"Parity mismatch for {eng} query {qid}: "
                    f"expected {ref_result['engine']}={ref_sha} (rows={ref_rows}), "
                    f"got {eng}={eng_sha} (rows={eng_rows})"
                )
                tie_sens = bool(
                    q.get("offset_tie_sensitive")
                    or is_offset_tie_sensitive(qid)
                    or qid in LIMIT_TIE_SENSITIVE_QUERY_IDS
                )
                if tie_sens and not fail_on_tie_sensitive:
                    warnings.append(f"[tie-sensitive] {msg}")
                else:
                    mismatches.append(msg)
    if mismatches:
        raise ParityError("\n".join(mismatches))
    return warnings


def _sanitize_name(raw: str) -> str:
    return "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in raw)


def _build_worker_cmd(
    *,
    engine_spec: str,
    stage: str,
    parquet_path: Path,
    work_dir: Path,
    result_path: Path,
    args: argparse.Namespace,
    use_systemd: bool,
) -> list[str]:
    base_cmd = [
        sys.executable,
        "-E",
        "-s",
        str(Path(__file__).resolve()),
        "--worker",
        "--tier",
        args.tier,
        "--engine",
        engine_spec,
        "--stage",
        stage,
        "--parquet",
        str(parquet_path),
        "--work-dir",
        str(work_dir),
        "--result-path",
        str(result_path),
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
    if args.durability_mode:
        base_cmd.extend(["--durability-mode", args.durability_mode])
    if args.memory_limit_gb is not None:
        base_cmd.extend(["--memory-limit-gb", str(args.memory_limit_gb)])
    if args.go_control_binary:
        base_cmd.extend(["--go-control-binary", args.go_control_binary])
    if args.allow_dirty:
        base_cmd.append("--allow-dirty")

    if use_systemd and args.memory_limit_gb is not None:
        return [
            "systemd-run",
            "--scope",
            "-p",
            f"MemoryMax={int(args.memory_limit_gb)}G",
            "-p",
            "MemorySwapMax=0",
            "--",
            *base_cmd,
        ]
    return base_cmd


def _run_orchestrator(args: argparse.Namespace) -> int:
    if not is_isolated_python() and not args.allow_non_isolated:
        print(
            "ERROR: runner.py must be invoked with `python3 -E -s` for isolated execution "
            "(pass --allow-non-isolated only in unit tests).",
            file=sys.stderr,
        )
        return 2

    git_shas, is_dirty = collect_git_info(_THIS_DIR)
    if is_dirty and not args.allow_dirty:
        print(
            "ERROR: Git working tree is dirty. Commit changes or pass --allow-dirty "
            "(artifacts from dirty runs are marked ineligible for retained evidence).",
            file=sys.stderr,
        )
        return 2

    hardware = collect_hardware()
    out_dir = Path(args.out).resolve()
    results_dir = out_dir / "results"
    work_root = out_dir / "work"
    results_dir.mkdir(parents=True, exist_ok=True)
    work_root.mkdir(parents=True, exist_ok=True)

    parquet_path = _ensure_dataset_parquet(
        args.tier,
        data_dir=Path(args.data_dir) if args.data_dir else None,
        explicit_parquet=Path(args.parquet) if args.parquet else None,
        out_dir=out_dir,
        synthetic_rows=args.synthetic_rows,
    )
    input_parquet_bytes = parquet_path.stat().st_size

    engines = parse_engines(args.engines)
    stages = parse_stages(args.stages)

    use_systemd = False
    mem_unsupported_reason: str | None = None
    if args.memory_limit_gb is not None:
        ok, reason = check_systemd_memory_limit_support(int(args.memory_limit_gb))
        if ok:
            use_systemd = True
        else:
            mem_unsupported_reason = reason

    all_results: list[dict[str, Any]] = []
    stage_3a_results: list[dict[str, Any]] = []
    any_error = False

    for engine_spec in engines:
        safe_eng = _sanitize_name(engine_spec)
        eng_work_dir = work_root / safe_eng
        for stage in stages:
            result_path = results_dir / f"{safe_eng}__{stage}.json"
            if mem_unsupported_reason is not None:
                sr = _make_skipped_result(
                    tier=args.tier,
                    engine_spec=engine_spec,
                    stage=stage,
                    reason=mem_unsupported_reason,
                    input_parquet_bytes=input_parquet_bytes,
                    git_shas=git_shas,
                    hardware=hardware,
                    cache_state="warm" if args.drop_caches == "off" else "warm_only_no_root",
                    memory_limit_bytes=int(args.memory_limit_gb) << 30,
                    caveats=(
                        ["Repository working tree was dirty (--allow-dirty); ineligible for retained evidence."]
                        if is_dirty
                        else []
                    ),
                    metadata={
                        "worker_pid": None,
                        "parent_pid": os.getpid(),
                        "git_dirty": is_dirty,
                        "retained_evidence_eligible": not is_dirty,
                        "memory_limit_skipped_reason": mem_unsupported_reason,
                    },
                )
                payload = sr.to_dict()
                validate_result_dict(payload)
                result_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
                all_results.append(payload)
                continue

            cmd = _build_worker_cmd(
                engine_spec=engine_spec,
                stage=stage,
                parquet_path=parquet_path,
                work_dir=eng_work_dir,
                result_path=result_path,
                args=args,
                use_systemd=use_systemd,
            )
            proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
            if not result_path.exists():
                err_text = (proc.stderr or proc.stdout or f"worker exited {proc.returncode}").strip()
                sr = _make_skipped_result(
                    tier=args.tier,
                    engine_spec=engine_spec,
                    stage=stage,
                    reason=f"Worker crashed before writing result JSON (rc={proc.returncode}): {err_text}",
                    input_parquet_bytes=input_parquet_bytes,
                    git_shas=git_shas,
                    hardware=hardware,
                    cache_state="warm",
                    memory_limit_bytes=(int(args.memory_limit_gb) << 30)
                    if args.memory_limit_gb is not None
                    else None,
                    metadata={"git_dirty": is_dirty, "retained_evidence_eligible": not is_dirty},
                    status="oom" if proc.returncode in (137, -9) else "error",
                )
                payload = sr.to_dict()
                validate_result_dict(payload)
                result_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
                any_error = True
            else:
                payload = json.loads(result_path.read_text(encoding="utf-8"))
                validate_result_dict(payload)
                if payload.get("status") in ("error", "oom"):
                    any_error = True

            all_results.append(payload)
            if stage == "stage_3a_queries":
                stage_3a_results.append(payload)

    parity_warnings: list[str] = []
    parity_ok = True
    parity_error: str | None = None
    if stage_3a_results:
        try:
            parity_warnings = verify_parity(stage_3a_results, reference_engine="duckdb")
        except ParityError as exc:
            parity_ok = False
            parity_error = str(exc)
            any_error = True
            print(f"ERROR: Parity verification failed:\n{parity_error}", file=sys.stderr)

    summary: dict[str, Any] = {
        "schema_version": "treedb_python_embedded_summary/v1",
        "tier": args.tier,
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "parquet_path": str(parquet_path),
        "input_parquet_bytes": input_parquet_bytes,
        "engines": engines,
        "stages": stages,
        "queries": args.queries,
        "tries": int(args.tries),
        "drop_caches": args.drop_caches,
        "memory_limit_gb": args.memory_limit_gb,
        "git_shas": git_shas,
        "git_dirty": is_dirty,
        "retained_evidence_eligible": (not is_dirty) and parity_ok and (not any_error),
        "hardware": hardware,
        "parity_ok": parity_ok,
        "parity_error": parity_error,
        "parity_warnings": parity_warnings,
        "result_files": sorted(p.name for p in results_dir.glob("*.json")),
        "command": sys.argv,
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

    return 1 if any_error else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Isolated CLI runner for TreeDB embedded Python benchmarks."
    )
    parser.add_argument("--tier", choices=VALID_TIERS, default="synthetic")
    parser.add_argument("--engines", default="duckdb,polars,sqlite", help="Comma-separated engine specs")
    parser.add_argument("--stages", default="1,2,3a,3b,4b", help="Comma-separated stages")
    parser.add_argument("--queries", default="spotlight", help="'all', 'spotlight', or comma-separated IDs")
    parser.add_argument("--tries", type=int, default=3, help="Timed tries per query in Stage 3A")
    parser.add_argument("--drop-caches", choices=("auto", "require", "off"), default="auto")
    parser.add_argument("--memory-limit-gb", type=int, default=None, help="Linux systemd-run MemoryMax=<N>G")
    parser.add_argument("--allow-dirty", action="store_true", help="Allow dirty git tree (ineligible for retained evidence)")
    parser.add_argument("--allow-non-isolated", action="store_true", help="Bypass -E -s check (unit tests only)")
    parser.add_argument("--out", required=False, help="Output directory for results and summary")
    parser.add_argument("--data-dir", default=None, help="Optional dataset directory override")
    parser.add_argument("--parquet", default=None, help="Optional explicit hits.parquet path")
    parser.add_argument("--synthetic-rows", type=int, default=DEFAULT_SYNTHETIC_ROWS)
    parser.add_argument("--oltp-lookups", type=int, default=STAGE_4B_DEFAULT_LOOKUPS)
    parser.add_argument("--oltp-inserts", type=int, default=STAGE_4B_DEFAULT_INSERTS)
    parser.add_argument("--durability-mode", default=None)
    parser.add_argument("--go-control-binary", default=None)

    # Internal worker arguments.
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
