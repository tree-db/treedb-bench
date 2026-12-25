#!/usr/bin/env python3
"""Multi-trial median + IQR runner and scorecard generator for 1M BSON durable multi-index scaling.

Wraps scripts/mongo_gateway_compare.sh / cmd/mongo_gateway_bench with the locked
Table-5 durable BSON experimental contract, incremental per-(trial, idx, engine)
CSV checkpointing (--resume), rootless fstrim / 30s NVMe cooldown hygiene,
TreeDB command_wal fdatasync telemetry, and isolated PROFILE_TREEDB=true pprof
captures outside the timed trials.
"""

from __future__ import annotations

import argparse
import csv
import dataclasses
import datetime as dt
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

DEFAULT_TRIALS = (1, 2, 3)
DEFAULT_INDEXES = (0, 1, 2, 4, 8, 16, 32)
DEFAULT_PROFILE_INDEXES = (16, 32)
DEFAULT_COOLDOWN_SEC = 30

CSV_COLUMNS = [
    "trial",
    "idx",
    "engine",
    "docs",
    "batch_size",
    "insert_producers",
    "reply_ops_per_sec",
    "settled_ops_per_sec",
    "reply_duration_ms",
    "settle_checkpoint_ms",
    "settled_duration_ms",
    "batch_p50_us",
    "batch_p95_us",
    "batch_p99_us",
    "physical_bytes",
    "trim_mode",
    "command_wal_file_sync_calls",
    "command_wal_file_sync_ns",
    "command_wal_file_sync_errors",
    "mongod_version",
    "mongo_fdatasync_latency",
    "git_sha",
    "treedb_version",
    "timestamp_utc",
]

PINNED_ENV_DEFAULTS: Dict[str, str] = {
    "DOCS_LIST": "1000000",
    "BATCH_SIZE": "2500",
    "INSERT_PRODUCERS": "8",
    "TREEDB_OPEN_MODE": "standalone",
    "TREEDB_DOCUMENT_FORMAT": "bson",
    "TREEDB_DOCUMENT_FORMATS": "bson",
    "TREEDB_CLIENT_MODE": "driver-command-raw",
    "TREEDB_CLIENT_MODES": "driver-command-raw",
    "TREEDB_SPECS": "bson:driver-command-raw",
    "MONGO_CLIENT_MODE": "driver-command-raw",
    "MONGO_CLIENT_MODES": "driver-command-raw",
    "MONGO_WRITE_CONCERN": "w1_j",
    "MONGO_MAX_POOL_SIZE": "128",
    "MONGO_MAX_CONNECTING": "32",
    "DOC_EXTRA_INDEX_FIELDS": "32",
    "RANGE_INDEX": "true",
    "PREBUILD_DOCUMENTS": "true",
    "READS": "0",
    "RANGE_READS": "0",
    "UPDATES": "0",
    "DELETES": "0",
    "TREEDB_PROFILE": "command_wal_durable",
    "MONGO_IMAGE": "mongo:9.0.8",
    "MONGO_MODE": "docker",
    "MONGO_SETTLE_AFTER_LOAD": "true",
    "MONGO_COMPACT": "false",
    "TREEDB_MAINTENANCE": "none",
    "TREEDB_READ_STATE": "settled",
    "CLEAN_CELL_DATA_AFTER_MEASURE": "true",
    "TIMEOUT": "30m",
}


@dataclasses.dataclass(frozen=True)
class IQRStats:
    count: int
    minimum: float
    q1: float
    median: float
    q3: float
    maximum: float
    iqr: float


def percentile_linear(sorted_values: Sequence[float], q: float) -> float:
    """Compute linear-interpolated quantile (NumPy/R type-7) on sorted values."""
    if not sorted_values:
        raise ValueError("cannot compute percentile of empty sequence")
    if not 0.0 <= q <= 1.0:
        raise ValueError(f"quantile must be in [0, 1], got {q}")
    n = len(sorted_values)
    if n == 1:
        return float(sorted_values[0])
    pos = q * (n - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return float(sorted_values[lo])
    frac = pos - lo
    return float(sorted_values[lo] + frac * (sorted_values[hi] - sorted_values[lo]))


def compute_iqr_stats(values: Sequence[float]) -> IQRStats:
    """Compute min, Q1, median, Q3, max, and IQR for a non-empty numeric sample."""
    nums = sorted(float(v) for v in values)
    if not nums:
        raise ValueError("cannot compute IQR stats of empty sequence")
    q1 = percentile_linear(nums, 0.25)
    med = percentile_linear(nums, 0.50)
    q3 = percentile_linear(nums, 0.75)
    return IQRStats(
        count=len(nums),
        minimum=nums[0],
        q1=q1,
        median=med,
        q3=q3,
        maximum=nums[-1],
        iqr=q3 - q1,
    )


def check_monotonic_non_increasing(
    points: Sequence[Tuple[int, float]],
    *,
    tolerance_pct: float = 0.0,
) -> Tuple[bool, List[str]]:
    """Verify throughput is monotonically non-increasing as index count rises."""
    ordered = sorted((int(idx), float(val)) for idx, val in points)
    violations: List[str] = []
    for i in range(1, len(ordered)):
        prev_idx, prev_val = ordered[i - 1]
        curr_idx, curr_val = ordered[i]
        limit = prev_val * (1.0 + tolerance_pct / 100.0)
        if curr_val > limit:
            pct = ((curr_val - prev_val) / prev_val * 100.0) if prev_val > 0 else float("inf")
            violations.append(
                f"idx={curr_idx} ({curr_val:,.1f}) > idx={prev_idx} ({prev_val:,.1f}, +{pct:.2f}%)"
            )
    return (len(violations) == 0, violations)


def build_compare_env(
    indexes: int,
    out_dir: str | Path,
    *,
    profile_treedb: bool = False,
    extra_env: Optional[Dict[str, str]] = None,
) -> Dict[str, str]:
    """Build exact pinned env vars for scripts/mongo_gateway_compare.sh."""
    env = dict(PINNED_ENV_DEFAULTS)
    env["INDEXES_LIST"] = str(int(indexes))
    env["OUT_DIR"] = str(out_dir)
    env["PROFILE_TREEDB"] = "true" if profile_treedb else "false"
    if extra_env:
        env.update(extra_env)
    return env


def _try_fstrim(mount_path: str) -> bool:
    for cmd in (["sudo", "-n", "fstrim", "-v", mount_path], ["fstrim", "-v", mount_path]):
        if shutil.which(cmd[0]) is None:
            continue
        try:
            proc = subprocess.run(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=120,
                check=False,
            )
            if proc.returncode == 0:
                return True
        except (OSError, subprocess.SubprocessError):
            continue
    return False


def _run_sync() -> None:
    if shutil.which("sync") is not None:
        subprocess.run(["sync"], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    else:
        sync_fn = getattr(os, "sync", None)
        if callable(sync_fn):
            sync_fn()


def prepare_nvme_cell(mount_path: str = "/", *, cooldown_sec: int = DEFAULT_COOLDOWN_SEC) -> str:
    """Attempt fstrim; if rootless (EPERM), sync + sleep cooldown_sec and return mode."""
    _run_sync()
    if _try_fstrim(mount_path):
        return "fstrim"
    if cooldown_sec > 0:
        time.sleep(cooldown_sec)
    return f"cooldown_{cooldown_sec}s"


def load_completed_rows(csv_path: Path) -> Tuple[List[Dict[str, str]], Set[Tuple[int, int, str]]]:
    """Load existing CSV rows and completed (trial, idx, engine) keys."""
    if not csv_path.exists() or csv_path.stat().st_size == 0:
        return [], set()
    rows: List[Dict[str, str]] = []
    completed: Set[Tuple[int, int, str]] = set()
    with csv_path.open("r", newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            if not row or not row.get("trial") or not row.get("idx") or not row.get("engine"):
                continue
            rows.append(row)
            completed.add((int(row["trial"]), int(row["idx"]), row["engine"].strip()))
    return rows, completed


def append_csv_row(csv_path: Path, row: Dict[str, Any]) -> None:
    """Append one row to CSV incrementally, creating header when empty, and fsync."""
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    need_header = (not csv_path.exists()) or csv_path.stat().st_size == 0
    with csv_path.open("a", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_COLUMNS, extrasaction="ignore", lineterminator="\n")
        if need_header:
            writer.writeheader()
        writer.writerow({col: row.get(col, "") for col in CSV_COLUMNS})
        fh.flush()
        os.fsync(fh.fileno())


def _parse_int_stat(stats: Optional[Dict[str, Any]], key: str) -> Optional[int]:
    if not isinstance(stats, dict):
        return None
    raw = stats.get(key)
    if raw is None or raw == "":
        return None
    try:
        return int(str(raw).strip())
    except ValueError:
        return None


def _extract_treedb_sync_stats(payload: Dict[str, Any], load_phase: Dict[str, Any]) -> Tuple[Any, Any, Any]:
    sources = [
        payload.get("treedb_stats_after_load"),
        load_phase.get("treedb_stats_delta"),
        payload.get("treedb_stats_final"),
    ]
    calls = None
    ns = None
    errs = None
    for src in sources:
        if calls is None:
            calls = _parse_int_stat(src, "treedb.command_wal.file_sync.calls_total")
        if ns is None:
            ns = _parse_int_stat(src, "treedb.command_wal.file_sync.ns_total")
        if errs is None:
            errs = _parse_int_stat(src, "treedb.command_wal.file_sync.errors_total")
    return (
        calls if calls is not None else "N/A",
        ns if ns is not None else "N/A",
        errs if errs is not None else "N/A",
    )


def extract_engine_metrics(
    *,
    raw_json_path: Path,
    trial: int,
    idx: int,
    engine: str,
    physical_bytes: int,
    trim_mode: str,
    mongod_version: str,
    git_sha: str,
    treedb_version: str,
) -> Dict[str, Any]:
    """Parse one mongo_gateway_bench JSON result file into a CSV row dict."""
    payload = json.loads(raw_json_path.read_text(encoding="utf-8"))
    phases = payload.get("phases") or []
    load_phase = next((p for p in phases if p.get("name") == "load_insert_many"), None)
    if load_phase is None:
        raise ValueError(f"load_insert_many phase missing in {raw_json_path}")

    latency = load_phase.get("latency_micros") or {}
    reply_ops = float(load_phase.get("ops_per_sec") or 0.0)
    settled_ops = float(load_phase.get("settled_ops_per_sec") or 0.0)
    reply_ms = float(load_phase.get("duration_ms") or 0.0)
    settle_ms = float(load_phase.get("settled_checkpoint_duration_ms") or 0.0)
    settled_ms = float(load_phase.get("settled_duration_ms") or (reply_ms + settle_ms))

    if engine == "treedb":
        sync_calls, sync_ns, sync_errs = _extract_treedb_sync_stats(payload, load_phase)
        row_mongod_version = "N/A"
        mongo_fdatasync = "N/A"
    else:
        sync_calls, sync_ns, sync_errs = "N/A", "N/A", "N/A"
        row_mongod_version = mongod_version
        mongo_fdatasync = "N/A"

    return {
        "trial": int(trial),
        "idx": int(idx),
        "engine": engine,
        "docs": int(payload.get("documents") or 1_000_000),
        "batch_size": int(payload.get("batch_size") or 2500),
        "insert_producers": int(payload.get("insert_producers") or 8),
        "reply_ops_per_sec": round(reply_ops, 2),
        "settled_ops_per_sec": round(settled_ops, 2),
        "reply_duration_ms": round(reply_ms, 3),
        "settle_checkpoint_ms": round(settle_ms, 3),
        "settled_duration_ms": round(settled_ms, 3),
        "batch_p50_us": round(float(latency.get("p50") or 0.0), 1),
        "batch_p95_us": round(float(latency.get("p95") or 0.0), 1),
        "batch_p99_us": round(float(latency.get("p99") or 0.0), 1),
        "physical_bytes": int(physical_bytes),
        "trim_mode": trim_mode,
        "command_wal_file_sync_calls": sync_calls,
        "command_wal_file_sync_ns": sync_ns,
        "command_wal_file_sync_errors": sync_errs,
        "mongod_version": row_mongod_version,
        "mongo_fdatasync_latency": mongo_fdatasync,
        "git_sha": git_sha,
        "treedb_version": treedb_version,
        "timestamp_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def detect_git_sha(repo_root: Path) -> str:
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--short=12", "HEAD"],
            cwd=str(repo_root),
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        return out or "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def detect_treedb_version(repo_root: Path) -> str:
    gomod = repo_root / "go.mod"
    if not gomod.exists():
        return "unknown"
    for line in gomod.read_text(encoding="utf-8").splitlines():
        m = re.match(r"^\s*treedb\.dev\s+(\S+)", line)
        if m:
            return m.group(1)
    return "unknown"


def detect_mongod_version(mongo_image: str = "mongo:9.0.8") -> str:
    if shutil.which("docker") is None:
        return "unknown (docker unavailable)"
    try:
        out = subprocess.check_output(
            ["docker", "run", "--rm", mongo_image, "mongod", "--version"],
            text=True,
            stderr=subprocess.STDOUT,
            timeout=120,
        )
        first_line = next((ln.strip() for ln in out.splitlines() if ln.strip()), "")
        return first_line or "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def make_compare_cell_runner(
    *,
    repo_root: Path,
    scratch_root: Path,
    mongod_version: str,
    git_sha: str,
    treedb_version: str,
) -> Callable[[int, int, Dict[str, str], str], Dict[str, Dict[str, Any]]]:
    compare_script = repo_root / "scripts" / "mongo_gateway_compare.sh"

    def _run_cell(trial: int, idx: int, env_overrides: Dict[str, str], trim_mode: str) -> Dict[str, Dict[str, Any]]:
        scratch_root.mkdir(parents=True, exist_ok=True)
        cell_dir = Path(tempfile.mkdtemp(prefix=f"mongo_iqr_t{trial}_idx{idx}_", dir=str(scratch_root)))
        try:
            full_env = os.environ.copy()
            full_env.update(env_overrides)
            full_env["OUT_DIR"] = str(cell_dir)
            print(
                f"[wp4] trial={trial} idx={idx} trim_mode={trim_mode} out_dir={cell_dir}",
                flush=True,
            )
            subprocess.run(
                ["bash", str(compare_script)],
                cwd=str(repo_root),
                env=full_env,
                check=True,
            )
            matrix_path = cell_dir / "matrix.tsv"
            if not matrix_path.exists():
                raise RuntimeError(f"missing matrix.tsv after cell trial={trial} idx={idx}")
            results: Dict[str, Dict[str, Any]] = {}
            with matrix_path.open("r", encoding="utf-8") as fh:
                reader = csv.DictReader(fh, delimiter="\t")
                for mrow in reader:
                    target = (mrow.get("target") or "").strip()
                    if target not in ("treedb", "mongo"):
                        continue
                    raw_path = cell_dir / mrow["raw_json"]
                    phys = int(mrow.get("physical_bytes") or 0)
                    results[target] = extract_engine_metrics(
                        raw_json_path=raw_path,
                        trial=trial,
                        idx=idx,
                        engine=target,
                        physical_bytes=phys,
                        trim_mode=trim_mode,
                        mongod_version=mongod_version,
                        git_sha=git_sha,
                        treedb_version=treedb_version,
                    )
            if "treedb" not in results or "mongo" not in results:
                raise RuntimeError(
                    f"incomplete comparison cell trial={trial} idx={idx}: got {sorted(results)}"
                )
            return results
        finally:
            shutil.rmtree(cell_dir, ignore_errors=True)
            _run_sync()

    return _run_cell


def run_sweep(
    *,
    csv_path: Path,
    trials: Sequence[int] = DEFAULT_TRIALS,
    indexes: Sequence[int] = DEFAULT_INDEXES,
    resume: bool = True,
    max_cells: Optional[int] = None,
    cell_runner: Callable[[int, int, Dict[str, str], str], Dict[str, Dict[str, Any]]],
    nvme_hygiene_fn: Callable[[], str],
    out_dir_prefix: str = "/tmp/mongo_iqr",
) -> int:
    """Execute (trial, idx) sweep with incremental CSV checkpointing and --resume."""
    if resume:
        _, completed = load_completed_rows(csv_path)
    else:
        if csv_path.exists():
            csv_path.unlink()
        completed = set()

    cells_executed = 0
    for trial in trials:
        for idx in indexes:
            missing_engines = [eng for eng in ("treedb", "mongo") if (int(trial), int(idx), eng) not in completed]
            if not missing_engines:
                continue
            if max_cells is not None and cells_executed >= max_cells:
                return cells_executed
            trim_mode = nvme_hygiene_fn()
            env = build_compare_env(
                indexes=idx,
                out_dir=f"{out_dir_prefix}_t{trial}_idx{idx}",
                profile_treedb=False,
            )
            cell_results = cell_runner(int(trial), int(idx), env, trim_mode)
            for eng in missing_engines:
                if eng not in cell_results:
                    raise RuntimeError(f"cell runner omitted engine={eng} for trial={trial} idx={idx}")
                append_csv_row(csv_path, cell_results[eng])
                completed.add((int(trial), int(idx), eng))
            cells_executed += 1
    return cells_executed


def _run_pprof_top(binary: Path, profile_path: Path, nodecount: int = 12) -> str:
    if not profile_path.exists():
        return "N/A (profile not generated)"
    try:
        out = subprocess.check_output(
            ["go", "tool", "pprof", "-top", "-cum", f"-nodecount={nodecount}", str(binary), str(profile_path)],
            text=True,
            stderr=subprocess.STDOUT,
            timeout=120,
        )
        return out.strip()
    except (OSError, subprocess.SubprocessError) as exc:
        return f"pprof error: {exc}"


def run_isolated_treedb_pprof(
    *,
    repo_root: Path,
    scratch_root: Path,
    profile_indexes: Sequence[int] = DEFAULT_PROFILE_INDEXES,
    mount_path: str = "/",
    cooldown_sec: int = DEFAULT_COOLDOWN_SEC,
) -> Dict[int, Dict[str, Any]]:
    """Run dedicated PROFILE_TREEDB=true CPU + mutex pprof captures outside timed trials."""
    scratch_root.mkdir(parents=True, exist_ok=True)
    prof_root = Path(tempfile.mkdtemp(prefix="mongo_iqr_pprof_", dir=str(scratch_root)))
    summary: Dict[int, Dict[str, Any]] = {}
    try:
        bench_bin = prof_root / "mongo_gateway_bench"
        build_env = os.environ.copy()
        build_env["GOWORK"] = "off"
        subprocess.run(
            ["go", "build", "-o", str(bench_bin), "./cmd/mongo_gateway_bench"],
            cwd=str(repo_root),
            env=build_env,
            check=True,
        )
        for idx in profile_indexes:
            trim_mode = prepare_nvme_cell(mount_path, cooldown_sec=cooldown_sec)
            pdir = prof_root / f"profiles_idx_{idx}"
            tdir = prof_root / f"treedb_idx_{idx}"
            raw_json = prof_root / f"treedb_idx_{idx}.json"
            pdir.mkdir(parents=True, exist_ok=True)
            cmd = [
                str(bench_bin),
                "-target", "treedb",
                "-database", f"mongo_iqr_pprof_idx_{idx}",
                "-collection", "docs",
                "-documents", "1000000",
                "-batch-size", "2500",
                "-insert-producers", "8",
                "-mongo-max-pool-size", "128",
                "-mongo-max-connecting", "32",
                "-reads", "0",
                "-range-reads", "0",
                "-updates", "0",
                "-deletes", "0",
                "-secondary-indexes", str(idx),
                "-doc-extra-index-fields", "32",
                "-prebuild-documents",
                "-range-index",
                "-treedb-dir", str(tdir),
                "-treedb-profile", "command_wal_durable",
                "-treedb-open-mode", "standalone",
                "-treedb-document-format", "bson",
                "-client-mode", "driver-command-raw",
                "-treedb-maintenance", "none",
                "-treedb-read-state", "settled",
                "-profile-dir", str(pdir),
                "-profile-mutex-fraction", "5",
                "-timeout", "30m",
                "-format", "json",
            ]
            print(f"[wp4-pprof] isolated PROFILE_TREEDB=true idx={idx} trim_mode={trim_mode}", flush=True)
            with raw_json.open("w", encoding="utf-8") as out_fh:
                subprocess.run(cmd, cwd=str(repo_root), stdout=out_fh, check=True)
            payload = json.loads(raw_json.read_text(encoding="utf-8"))
            load_phase = next((p for p in (payload.get("phases") or []) if p.get("name") == "load_insert_many"), {})
            cpu_pprof = pdir / "load_insert_many.cpu.pprof"
            mutex_pprof = pdir / "load_insert_many.mutex.pprof"
            summary[int(idx)] = {
                "trim_mode": trim_mode,
                "reply_ops_per_sec": round(float(load_phase.get("ops_per_sec") or 0.0), 2),
                "settled_ops_per_sec": round(float(load_phase.get("settled_ops_per_sec") or 0.0), 2),
                "cpu_top": _run_pprof_top(bench_bin, cpu_pprof),
                "mutex_top": _run_pprof_top(bench_bin, mutex_pprof),
            }
            shutil.rmtree(tdir, ignore_errors=True)
            _run_sync()
        return summary
    finally:
        shutil.rmtree(prof_root, ignore_errors=True)
        _run_sync()


def _fmt_int(val: float) -> str:
    return f"{round(val):,}"


def _fmt_iqr(stats: IQRStats) -> str:
    return f"{_fmt_int(stats.median)} ({_fmt_int(stats.q1)}–{_fmt_int(stats.q3)}; IQR {_fmt_int(stats.iqr)})"


def render_markdown_scorecard(
    rows: Sequence[Dict[str, Any]],
    *,
    metadata: Optional[Dict[str, Any]] = None,
    pprof_summary: Optional[Dict[int, Dict[str, Any]]] = None,
) -> str:
    """Render the publication-grade Markdown scorecard from raw CSV trial rows."""
    meta = metadata or {}
    grouped: Dict[Tuple[int, str], List[Dict[str, Any]]] = {}
    indexes_set: Set[int] = set()
    trials_set: Set[int] = set()
    trim_modes: Set[str] = set()
    mongod_versions: Set[str] = set()

    for row in rows:
        idx = int(row["idx"])
        eng = str(row["engine"]).strip()
        trials_set.add(int(row["trial"]))
        indexes_set.add(idx)
        grouped.setdefault((idx, eng), []).append(row)
        tm = str(row.get("trim_mode") or "").strip()
        if tm:
            trim_modes.add(tm)
        mv = str(row.get("mongod_version") or "").strip()
        if mv and mv != "N/A":
            mongod_versions.add(mv)

    sorted_indexes = sorted(indexes_set)
    n_trials = len(trials_set)
    host_str = meta.get("host", "host111 (AMD Ryzen 7 9700X, Samsung SSD 990 EVO 2TB NVMe)")
    git_sha = meta.get("git_sha") or (rows[0].get("git_sha") if rows else "unknown")
    treedb_ver = meta.get("treedb_version") or (rows[0].get("treedb_version") if rows else "unknown")
    mongod_ver = meta.get("mongod_version") or (", ".join(sorted(mongod_versions)) if mongod_versions else "unknown")
    trim_summary = ", ".join(sorted(trim_modes)) if trim_modes else "unknown"
    csv_name = meta.get("csv_filename", "bson_multi_index_median_iqr_2026-12-25.csv")
    disk_info = meta.get("disk_info", "")

    lines: List[str] = [
        "# 1M BSON Durable Multi-Index Scaling Sweep — 3-Trial Median + IQR Scorecard (2026-12-25)",
        "",
        "Multi-trial durable 1,000,000-document BSON multi-index scaling comparison of **TreeDB** (`standalone` COW, `command_wal_durable`) vs. **MongoDB** (`mongo:9.0.8`, `w:1, j:true`) across `Idx ∈ {0, 1, 2, 4, 8, 16, 32}` extra secondary indexes (`_id` + `age_1` range index + `Idx` extra indexes), superseding the single-run December 12 sweep with 3 independent trials per index count and IQR (Q1–Q3) dispersion bounds.",
        "",
        "## Experimental Contract & Provenance",
        "",
        f"- **Host (System A):** {host_str}",
    ]
    if disk_info:
        lines.append(f"- **Filesystem / NVMe Headroom:** {disk_info}")
    lines.extend(
        [
            f"- **Benchmark Repo Revision (`tree-db/treedb-bench`):** `{git_sha}`",
            f"- **TreeDB Engine (`treedb.dev`):** `{treedb_ver}`",
            f"- **MongoDB Server (`mongo:9.0.8`):** `{mongod_ver}`",
            f"- **Trials per Index Count:** `{n_trials}` independent runs per engine (`{len(rows)}` total measured runs)",
            f"- **NVMe Cell Hygiene (`trim_mode`):** `{trim_summary}`",
            f"- **Raw Per-Trial CSV:** [`{csv_name}`]({csv_name})",
            "- **Pinned Environment:** `DOCS_LIST=1000000`, `BATCH_SIZE=2500`, `INSERT_PRODUCERS=8`, `TREEDB_OPEN_MODE=standalone`, `TREEDB_DOCUMENT_FORMAT=bson`, `TREEDB_CLIENT_MODES=driver-command-raw`, `MONGO_CLIENT_MODES=driver-command-raw`, `MONGO_WRITE_CONCERN=w1_j`, `DOC_EXTRA_INDEX_FIELDS=32`, `RANGE_INDEX=true`, `PREBUILD_DOCUMENTS=true`, `READS=0`, `RANGE_READS=0`, `UPDATES=0`, `DELETES=0`, `TREEDB_PROFILE=command_wal_durable`, `MONGO_IMAGE=mongo:9.0.8`, `MONGO_SETTLE_AFTER_LOAD=true`, `TREEDB_MAINTENANCE=none`, `TREEDB_READ_STATE=settled`, `CLEAN_CELL_DATA_AFTER_MEASURE=true`, `PROFILE_TREEDB=false` (timed trials).",
            "- **Timing Windows:** **Client Reply** stops at the final client acknowledgement; **Settled** includes post-load `FlushAll()+Checkpoint()` (TreeDB) or admin `fsync:1` (MongoDB).",
            "",
            "## Summary Table — Median & IQR (Q1–Q3) Throughput (docs/s)",
            "",
            "| Extra Idx | TreeDB Reply Median (Q1–Q3; IQR) | MongoDB Reply Median (Q1–Q3; IQR) | Reply Ratio | TreeDB Settled Median (Q1–Q3; IQR) | MongoDB Settled Median (Q1–Q3; IQR) | Settled Ratio |",
            "| ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
    )

    treedb_reply_series: List[Tuple[int, float]] = []
    treedb_settled_series: List[Tuple[int, float]] = []
    mongo_reply_series: List[Tuple[int, float]] = []
    mongo_settled_series: List[Tuple[int, float]] = []

    for idx in sorted_indexes:
        t_rows = grouped.get((idx, "treedb"), [])
        m_rows = grouped.get((idx, "mongo"), [])
        t_rep = compute_iqr_stats([float(r["reply_ops_per_sec"]) for r in t_rows])
        t_set = compute_iqr_stats([float(r["settled_ops_per_sec"]) for r in t_rows])
        m_rep = compute_iqr_stats([float(r["reply_ops_per_sec"]) for r in m_rows])
        m_set = compute_iqr_stats([float(r["settled_ops_per_sec"]) for r in m_rows])

        treedb_reply_series.append((idx, t_rep.median))
        treedb_settled_series.append((idx, t_set.median))
        mongo_reply_series.append((idx, m_rep.median))
        mongo_settled_series.append((idx, m_set.median))

        rep_ratio = t_rep.median / m_rep.median if m_rep.median > 0 else 0.0
        set_ratio = t_set.median / m_set.median if m_set.median > 0 else 0.0
        lines.append(
            f"| {idx} | {_fmt_iqr(t_rep)} | {_fmt_iqr(m_rep)} | **{rep_ratio:.2f}×** | {_fmt_iqr(t_set)} | {_fmt_iqr(m_set)} | **{set_ratio:.2f}×** |"
        )

    lines.extend(["", "## Monotonicity Verification (Median Throughput vs. Index Count)", ""])
    lines.extend(
        [
            "| Series | Status | Notes |",
            "| :--- | :---: | :--- |",
        ]
    )
    for label, series in (
        ("TreeDB Client Reply (median)", treedb_reply_series),
        ("TreeDB Settled (median)", treedb_settled_series),
        ("MongoDB Client Reply (median)", mongo_reply_series),
        ("MongoDB Settled (median)", mongo_settled_series),
    ):
        ok, violations = check_monotonic_non_increasing(series)
        status = "PASS" if ok else "NON-MONOTONIC"
        note = "Strictly non-increasing across all tested index counts" if ok else "; ".join(violations)
        lines.append(f"| {label} | **{status}** | {note} |")

    lines.extend(
        [
            "",
            "## Durability & `fdatasync` Telemetry",
            "",
            "- TreeDB `command_wal` `fdatasync` counters are extracted directly from `mongo_gateway_bench` JSON (`treedb.command_wal.file_sync.calls_total`, `ns_total`, `errors_total`).",
            "- MongoDB `w:1, j:true` journal `fdatasync` latency is marked `N/A` because `mongod` does not expose per-run journal `fdatasync` latency cleanly in `collStats`/`dbStats` without separate WiredTiger `serverStatus` deltas.",
            "",
            "| Extra Idx | TreeDB `fdatasync` Calls (Median) | TreeDB `fdatasync` Total ms (Median; Q1–Q3) | Mean ms / Sync | TreeDB Sync Errors | MongoDB `fdatasync` Latency |",
            "| ---: | ---: | ---: | ---: | ---: | :---: |",
        ]
    )

    for idx in sorted_indexes:
        t_rows = grouped.get((idx, "treedb"), [])
        calls_vals = [float(r["command_wal_file_sync_calls"]) for r in t_rows if str(r.get("command_wal_file_sync_calls")) != "N/A"]
        ns_vals = [float(r["command_wal_file_sync_ns"]) for r in t_rows if str(r.get("command_wal_file_sync_ns")) != "N/A"]
        err_vals = [int(r["command_wal_file_sync_errors"]) for r in t_rows if str(r.get("command_wal_file_sync_errors")) != "N/A"]
        if calls_vals and ns_vals:
            c_stats = compute_iqr_stats(calls_vals)
            ms_stats = compute_iqr_stats([v / 1e6 for v in ns_vals])
            mean_ms = (ms_stats.median / c_stats.median) if c_stats.median > 0 else 0.0
            err_total = sum(err_vals)
            lines.append(
                f"| {idx} | {_fmt_int(c_stats.median)} | {ms_stats.median:.2f} ms ({ms_stats.q1:.2f}–{ms_stats.q3:.2f}) | {mean_ms:.3f} ms | {err_total} | N/A |"
            )
        else:
            lines.append(f"| {idx} | N/A | N/A | N/A | N/A | N/A |")

    lines.extend(
        [
            "",
            "## Dedicated `PROFILE_TREEDB=true` CPU + Mutex `pprof` Isolation (`Idx=16`, `Idx=32`)",
            "",
            "Captured in separate standalone runs **outside** the 3 timed median+IQR trials so CPU and mutex sampling overhead never biases published medians.",
            "",
        ]
    )
    if pprof_summary:
        for idx in sorted(int(k) for k in pprof_summary):
            entry = pprof_summary[idx] if idx in pprof_summary else pprof_summary[str(idx)]  # type: ignore[index]
            lines.append(f"### `Idx={idx}` (`PROFILE_TREEDB=true`, `-profile-mutex-fraction 5`)")
            lines.append("")
            if "reply_ops_per_sec" in entry or "settled_ops_per_sec" in entry:
                rep = float(entry.get("reply_ops_per_sec", 0.0))
                sett = float(entry.get("settled_ops_per_sec", 0.0))
                lines.append(
                    f"- Profiled-run reference throughput (excluded from medians): Reply `{_fmt_int(rep)}` docs/s, Settled `{_fmt_int(sett)}` docs/s (`trim_mode={entry.get('trim_mode', 'unknown')}`)."
                )
                lines.append("")
            lines.append("**Top CPU (`go tool pprof -top -cum`):**")
            lines.append("```text")
            lines.append(str(entry.get("cpu_top", "N/A")).strip())
            lines.append("```")
            lines.append("")
            lines.append("**Top Mutex (`go tool pprof -top -cum`):**")
            lines.append("```text")
            lines.append(str(entry.get("mutex_top", "N/A")).strip())
            lines.append("```")
            lines.append("")
    else:
        lines.append("_No dedicated `PROFILE_TREEDB=true` pprof summary attached yet._")
        lines.append("")

    return "\n".join(lines).rstrip() + "\n"


def _parse_int_list(raw: str) -> List[int]:
    return [int(tok.strip()) for tok in raw.replace(" ", ",").split(",") if tok.strip()]


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="1M BSON durable multi-index 3-trial median+IQR benchmark runner")
    parser.add_argument("--csv", type=Path, required=True, help="Output CSV path (incrementally checkpointed)")
    parser.add_argument("--md", type=Path, help="Output Markdown scorecard path")
    parser.add_argument("--trials", default="1,2,3", help="Comma-separated trial IDs (default: 1,2,3)")
    parser.add_argument("--indexes", default="0,1,2,4,8,16,32", help="Comma-separated index counts")
    parser.add_argument("--resume", action="store_true", help="Skip already-completed (trial, idx, engine) CSV rows")
    parser.add_argument("--max-cells", type=int, default=None, help="Max (trial, idx) cells to execute in this stage")
    parser.add_argument("--mount-path", default="/", help="Mount path for fstrim attempt (default: /)")
    parser.add_argument("--cooldown-sec", type=int, default=DEFAULT_COOLDOWN_SEC, help="Fallback NVMe cooldown seconds")
    parser.add_argument("--scratch-root", type=Path, default=Path("/tmp"), help="Scratch directory root")
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parent.parent, help="Repo root")
    parser.add_argument("--profile-only", action="store_true", help="Run isolated PROFILE_TREEDB=true pprof captures only")
    parser.add_argument("--profile-indexes", default="16,32", help="Indexes for isolated pprof (default: 16,32)")
    parser.add_argument("--pprof-json", type=Path, help="JSON path to write/read isolated pprof summary")
    parser.add_argument("--render-only", action="store_true", help="Only render Markdown from existing CSV")
    parser.add_argument("--host-label", default="", help="Optional hardware host description for scorecard")
    parser.add_argument("--disk-info", default="", help="Optional filesystem/NVMe headroom note for scorecard")
    args = parser.parse_args(argv)

    repo_root = args.repo_root.resolve()
    git_sha = detect_git_sha(repo_root)
    treedb_ver = detect_treedb_version(repo_root)

    pprof_summary: Optional[Dict[int, Dict[str, Any]]] = None
    if args.profile_only:
        p_indexes = _parse_int_list(args.profile_indexes)
        pprof_summary = run_isolated_treedb_pprof(
            repo_root=repo_root,
            scratch_root=args.scratch_root,
            profile_indexes=p_indexes,
            mount_path=args.mount_path,
            cooldown_sec=args.cooldown_sec,
        )
        if args.pprof_json:
            args.pprof_json.parent.mkdir(parents=True, exist_ok=True)
            args.pprof_json.write_text(json.dumps(pprof_summary, indent=2), encoding="utf-8")
        print(f"[wp4-pprof] completed isolated pprof for indexes={p_indexes}", flush=True)
        return 0

    if args.pprof_json and args.pprof_json.exists():
        raw_pprof = json.loads(args.pprof_json.read_text(encoding="utf-8"))
        pprof_summary = {int(k): v for k, v in raw_pprof.items()}

    if not args.render_only:
        mongod_ver = detect_mongod_version(PINNED_ENV_DEFAULTS["MONGO_IMAGE"])
        cell_runner = make_compare_cell_runner(
            repo_root=repo_root,
            scratch_root=args.scratch_root,
            mongod_version=mongod_ver,
            git_sha=git_sha,
            treedb_version=treedb_ver,
        )
        executed = run_sweep(
            csv_path=args.csv,
            trials=_parse_int_list(args.trials),
            indexes=_parse_int_list(args.indexes),
            resume=args.resume,
            max_cells=args.max_cells,
            cell_runner=cell_runner,
            nvme_hygiene_fn=lambda: prepare_nvme_cell(args.mount_path, cooldown_sec=args.cooldown_sec),
            out_dir_prefix=str(args.scratch_root / "mongo_iqr"),
        )
        print(f"[wp4] stage executed {executed} cell(s) into {args.csv}", flush=True)

    if args.md:
        rows, _ = load_completed_rows(args.csv)
        csv_git_sha = rows[0].get("git_sha") if rows else None
        csv_treedb_ver = rows[0].get("treedb_version") if rows else None
        md_text = render_markdown_scorecard(
            rows,
            metadata={
                "host": args.host_label or "host111 (AMD Ryzen 7 9700X, Samsung SSD 990 EVO 2TB NVMe)",
                "disk_info": args.disk_info,
                "git_sha": csv_git_sha or git_sha,
                "treedb_version": csv_treedb_ver or treedb_ver,
                "csv_filename": args.csv.name,
            },
            pprof_summary=pprof_summary,
        )
        args.md.parent.mkdir(parents=True, exist_ok=True)
        args.md.write_text(md_text, encoding="utf-8")
        print(f"[wp4] rendered scorecard to {args.md}", flush=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
