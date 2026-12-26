"""Isolated subprocess CLI runner for TreeDB embedded Python benchmarks.

Runs each ``(engine, stage)`` pair in a clean ``python3 -E -s`` child process,
validates every result strictly against ``result.schema.json``, verifies
canonical SHA-256 query parity against the DuckDB reference engine, and records
git SHAs plus host hardware specs.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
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
    results_match,
    stage_3b_row_limit_for_tier,
)

SCHEMA_PATH = _THIS_DIR / "result.schema.json"
INPUT_MANIFEST_NAME = ".pybench_input.json"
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


def _is_ignored_generated_path(rel_path: str, exclude_rel_prefixes: Sequence[str]) -> bool:
    norm = rel_path.replace("\\", "/").lstrip("./")
    if norm.startswith('"') and norm.endswith('"'):
        norm = norm[1:-1]
    parts = [p for p in norm.split("/") if p]
    if "__pycache__" in parts or norm.endswith((".pyc", ".pyo", ".pyd")):
        return True
    if norm == "out_pybench" or norm.startswith("out_pybench/"):
        return True
    for prefix in exclude_rel_prefixes:
        pnorm = prefix.replace("\\", "/").strip("/")
        if not pnorm:
            continue
        if norm == pnorm or norm.startswith(pnorm + "/"):
            return True
    return False


def collect_git_info(
    repo_root: Path | None = None,
    *,
    exclude_paths: Sequence[Path] | None = None,
) -> tuple[dict[str, str], bool]:
    """Return ``(git_shas, is_dirty)`` for the benchmark repository.

    Excludes Python bytecode (``__pycache__``, ``*.py[cod]``), the documented
    ``out_pybench`` directory, and any explicit ``exclude_paths`` under the repo
    so generated harness artifacts never mark a clean checkout dirty.
    """
    root = repo_root or _THIS_DIR
    sha = _run_git_cmd(["rev-parse", "HEAD"], root) or "0000000"
    toplevel_str = _run_git_cmd(["rev-parse", "--show-toplevel"], root)
    toplevel = Path(toplevel_str).resolve() if toplevel_str else root.resolve()

    exclude_rel_prefixes: list[str] = []
    for p in exclude_paths or ():
        try:
            rel = Path(p).resolve().relative_to(toplevel)
            exclude_rel_prefixes.append(str(rel))
        except ValueError:
            continue

    status = _run_git_cmd(["status", "--porcelain", "-uall"], root)
    is_dirty = False
    if status:
        for line in status.splitlines():
            if not line.strip():
                continue
            path_part = line[3:].strip() if len(line) > 3 else line.strip()
            if " -> " in path_part:
                path_part = path_part.split(" -> ", 1)[1].strip()
            if not _is_ignored_generated_path(path_part, exclude_rel_prefixes):
                is_dirty = True
                break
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


def _normalize_polars_mode(mode: str) -> tuple[str, bool]:
    """Map a Polars engine spec mode to ``(canonical_mode, streaming)``."""
    mode_l = mode.strip().lower()
    if mode_l == "streaming":
        return "parquet_scan", True
    if mode_l == "sorted_zstd_streaming":
        return "sorted_zstd", True
    if mode_l:
        return mode_l, False
    return "parquet_scan", False


def _adapter_info_for_spec(spec: str) -> tuple[str, str]:
    """Return ``(durability_mode, default_reopen_mode)`` for an engine spec."""
    base = spec.split(":", 1)[0].lower()
    mode = spec.split(":", 1)[1].lower() if ":" in spec else ""
    if base == "duckdb":
        if mode == "parquet_view":
            return "ephemeral", "in_memory"
        return "strict_durable", "warm_reopen"
    if base == "polars":
        canon_mode, _streaming = _normalize_polars_mode(mode)
        if canon_mode == "sorted_zstd":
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


def _atomic_write_text(path: Path, text: str) -> None:
    """Write ``text`` atomically to ``path`` using a sibling temp file + ``os.replace``."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    finally:
        if os.path.exists(tmp_name):
            try:
                os.unlink(tmp_name)
            except OSError:
                pass


def _file_sha256(path: Path) -> str:
    """Compute SHA-256 hex digest of ``path`` using bounded chunk reads."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _input_signature(parquet_path: Path, tier: str, synthetic_rows: int) -> dict[str, Any]:
    resolved = parquet_path.resolve()
    return {
        "parquet_path": str(resolved),
        "input_parquet_bytes": resolved.stat().st_size,
        "input_parquet_sha256": _file_sha256(resolved),
        "tier": tier,
        "synthetic_rows": int(synthetic_rows) if tier == "synthetic" else None,
    }


def _has_work_dir_contents(work_dir: Path) -> bool:
    if not work_dir.exists():
        return False
    return any(p.name != INPUT_MANIFEST_NAME for p in work_dir.iterdir())


def _write_input_manifest(
    work_dir: Path,
    signature: Mapping[str, Any],
    *,
    stage_2_compacted: bool = False,
    treedb_profile: str | None = None,
) -> None:
    work_dir.mkdir(parents=True, exist_ok=True)
    payload = dict(signature)
    payload["stage_2_compacted"] = bool(stage_2_compacted)
    if treedb_profile is not None:
        payload["treedb_profile"] = str(treedb_profile)
    _atomic_write_text(work_dir / INPUT_MANIFEST_NAME, json.dumps(payload, indent=2) + "\n")


def _read_input_manifest(work_dir: Path) -> dict[str, Any] | None:
    manifest_path = work_dir / INPUT_MANIFEST_NAME
    if not manifest_path.exists():
        return None
    try:
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) else None


def _verify_input_manifest(work_dir: Path, expected: Mapping[str, Any]) -> None:
    """Verify ``work_dir`` was built from the exact same benchmark input before reopening."""
    if not _has_work_dir_contents(work_dir):
        return
    manifest = _read_input_manifest(work_dir)
    if manifest is None:
        raise RuntimeError(
            f"Work directory {work_dir} has existing database files without {INPUT_MANIFEST_NAME}; "
            "refusing to reopen a database from an unverified input. Use a fresh --out directory or re-run Stage 1."
        )
    for key in ("parquet_path", "input_parquet_bytes", "input_parquet_sha256", "tier", "synthetic_rows"):
        if manifest.get(key) != expected.get(key):
            raise RuntimeError(
                f"Work directory {work_dir} was built for a different input "
                f"({key}: stored={manifest.get(key)!r} != expected={expected.get(key)!r}). "
                "Use a fresh --out directory or re-run Stage 1."
            )


def build_adapter(spec: str, *, durability_mode: str | None = None) -> EmbeddedAdapter:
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

        eff_mode, streaming = _normalize_polars_mode(mode)
        return PolarsAdapter(mode=eff_mode, streaming=streaming, engine_id=spec)
    if base == "sqlite":
        from adapters.sqlite_adapter import SQLiteAdapter, _synchronous_pragma_for_mode

        eff_mode = mode or "wal_full"
        adapter = SQLiteAdapter(mode=eff_mode, engine_id=spec)
        if durability_mode:
            adapter._synchronous = _synchronous_pragma_for_mode(eff_mode, durability_mode)
        return adapter
    if base == "treedb":
        from adapters.treedb_adapter import DURABILITY_MODE_MAP, TreeDBAdapter

        profile = mode or "command_wal_durable"
        if durability_mode and durability_mode.strip().lower() in DURABILITY_MODE_MAP:
            profile = durability_mode.strip().lower()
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


def _effective_adapter_durability(adapter: EmbeddedAdapter, fallback: str) -> str:
    """Return the effective durability mode actually used by an opened adapter."""
    active_treedb = getattr(adapter, "_active_schema_durability_mode", None)
    if active_treedb:
        return str(active_treedb)
    schema_treedb = getattr(adapter, "schema_durability_mode", None)
    if schema_treedb:
        return str(schema_treedb)
    if hasattr(adapter, "_synchronous"):
        sync_val = str(getattr(adapter, "_synchronous") or "").upper()
        if getattr(adapter, "mode", None) == "wal_off" or sync_val == "OFF":
            return "disable_wal"
        return "strict_durable"
    return fallback


def _reopen_adapter(adapter: Any, work_dir: Path, *, read_only: bool = False) -> float:
    """Reopen ``adapter``, opting into ``read_only=True`` only when supported."""
    if read_only:
        try:
            return float(adapter.reopen(work_dir, read_only=True))
        except TypeError as exc:
            if "read_only" not in str(exc):
                raise
    return float(adapter.reopen(work_dir))


def _is_secondary_stage_4a_spec(engine_spec: str, memory_limit_gb: int | None) -> bool:
    """Return True if ``(engine_spec, memory_limit_gb)`` qualifies for Stage 4A."""
    if memory_limit_gb is not None:
        return True
    if ":" not in engine_spec:
        return False
    base, mode = engine_spec.split(":", 1)
    base_l = base.strip().lower()
    mode_l = mode.strip().lower()
    secondary_modes: dict[str, frozenset[str]] = {
        "duckdb": frozenset({"compacted", "compacted_zstd_sorted", "parquet_view"}),
        "polars": frozenset({"sorted_zstd", "streaming", "sorted_zstd_streaming"}),
        "sqlite": frozenset({"wal_off"}),
        "treedb": frozenset({"no_wal_fast", "disable_wal", "command_wal_relaxed", "relaxed_sync"}),
    }
    return mode_l in secondary_modes.get(base_l, frozenset())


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


_SYSTEMD_RUN_USER_MODE: bool = False


def _systemd_run_prefix(systemd_run: str, memory_limit_gb: int, *, user: bool) -> list[str]:
    cmd = [systemd_run]
    if user:
        cmd.append("--user")
    cmd.extend([
        "--scope",
        "-p",
        f"MemoryMax={memory_limit_gb}G",
        "-p",
        "MemorySwapMax=0",
        "--",
    ])
    return cmd


def check_systemd_memory_limit_support(memory_limit_gb: int) -> tuple[bool, str | None]:
    """Return ``(supported, reason)`` for ``systemd-run [--user] --scope -p MemoryMax=...``."""
    global _SYSTEMD_RUN_USER_MODE
    _SYSTEMD_RUN_USER_MODE = False
    if sys.platform != "linux":
        return False, f"--memory-limit-gb={memory_limit_gb} requires Linux systemd/cgroup v2 delegation (host OS is {sys.platform})"
    systemd_run = shutil.which("systemd-run")
    if not systemd_run:
        return False, "systemd-run is not available on PATH"
    expected_bytes = memory_limit_gb * (1024 ** 3)
    probe_code = (
        "import sys; from pathlib import Path; "
        f"exp = {expected_bytes}; "
        "lines = [l.split(':', 2)[2] for l in Path('/proc/self/cgroup').read_text().splitlines() if l.startswith('0::')]; "
        "mem = lines[0] if lines else ''; "
        "cg = None; mnt_root = None\n"
        "for ml in Path('/proc/self/mountinfo').read_text().splitlines():\n"
        "  lhs, _, rhs = ml.partition(' - ')\n"
        "  rparts = rhs.split()\n"
        "  if not rparts or rparts[0] != 'cgroup2': continue\n"
        "  lparts = lhs.split()\n"
        "  root, mp = lparts[3], lparts[4]\n"
        "  if root == '/': rel = mem.lstrip('/')\n"
        "  elif mem == root: rel = ''\n"
        "  elif mem.startswith(root.rstrip('/') + '/'): rel = mem[len(root.rstrip('/')) + 1:]\n"
        "  else: continue\n"
        "  cg = Path(mp) / rel if rel else Path(mp); mnt_root = Path(mp); break\n"
        "if cg is None:\n"
        "  print(f'no cgroup2 mount for {mem}', file=sys.stderr); sys.exit(2)\n"
        "m = (cg / 'memory.max').read_text().strip() if (cg / 'memory.max').exists() else ''\n"
        "s = (cg / 'memory.swap.max').read_text().strip() if (cg / 'memory.swap.max').exists() else ''\n"
        "if m != str(exp) or s != '0':\n"
        "  print(f'{cg}: memory.max={m} memory.swap.max={s}', file=sys.stderr); sys.exit(2)\n"
        "cur = cg.parent\n"
        "while cur != cur.parent and (cur == mnt_root or mnt_root in cur.parents):\n"
        "  af = cur / 'memory.max'\n"
        "  if af.exists():\n"
        "    av = af.read_text().strip()\n"
        "    if av.isdigit() and int(av) < exp:\n"
        "      print(f'ancestor {cur} memory.max={av} < {exp}', file=sys.stderr); sys.exit(2)\n"
        "  if cur == mnt_root: break\n"
        "  cur = cur.parent\n"
    )
    # Try system scope first when running as root; otherwise prefer rootless --user
    # scope delegation and fall back to system scope.
    is_root = hasattr(os, "geteuid") and os.geteuid() == 0
    candidate_modes = (False, True) if is_root else (True, False)
    last_err = ""
    for use_user in candidate_modes:
        try:
            proc = subprocess.run(
                [
                    *_systemd_run_prefix(systemd_run, memory_limit_gb, user=use_user),
                    sys.executable,
                    "-E",
                    "-s",
                    "-c",
                    probe_code,
                ],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            if proc.returncode == 0:
                _SYSTEMD_RUN_USER_MODE = use_user
                return True, None
            last_err = (proc.stderr or proc.stdout or "").strip()
        except (OSError, subprocess.SubprocessError) as exc:
            last_err = str(exc)
    return False, f"systemd-run cgroup v2 delegation unavailable: {last_err}"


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
        src_p = Path(filename)
        suffix = src_p.suffix or ".parquet"
        pq_path = target_dir / f"{src_p.stem}_rows_{int(synthetic_rows)}{suffix}"
        needs_generate = not pq_path.exists()
        if not needs_generate:
            try:
                import pyarrow.parquet as pq  # type: ignore

                actual_rows = pq.ParquetFile(pq_path).metadata.num_rows
                if int(actual_rows) != int(synthetic_rows):
                    needs_generate = True
            except Exception:
                needs_generate = True
        if needs_generate:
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


def _json_safe_cell(value: Any) -> Any:
    """Serialize a query result cell to JSON while preserving int/float/str/bool/None types."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).decode("utf-8", errors="replace")
    return str(value)


def _execute_query_loop(
    adapter: EmbeddedAdapter,
    *,
    qids: Sequence[str],
    tries: int,
    initial_cache_state: str,
    cold_drop_performed: bool,
    parity_rows_out: dict[str, dict[str, Any]] | None = None,
    max_parity_rows: int = 1000,
) -> tuple[list[QueryOutcome], dict[str, float], float, str, str | None, str, list[str]]:
    """Run ``qids`` on a single open adapter with honest cache-state labeling."""
    queries_out: list[QueryOutcome] = []
    query_secs_by_id: dict[str, float] = {}
    total_sec = 0.0
    status = "ok"
    error_msg: str | None = None
    extra_caveats: list[str] = []
    eff_tries = max(1, int(tries))

    repeated_on_shared = cold_drop_performed and (len(qids) > 1 or eff_tries > 1)
    effective_stage_cache_state = "warm" if repeated_on_shared else initial_cache_state
    if repeated_on_shared:
        extra_caveats.append(
            "Pre-stage page-cache drop was performed (cold_drop_performed=true), "
            "but queries/retries shared one open adapter without per-query cache resets; "
            "repeated query timings are labeled 'warm'."
        )

    for q_idx, qid in enumerate(qids):
        sql = CLICKBENCH_QUERIES[qid]
        q_cache_state = (
            "cold"
            if (cold_drop_performed and q_idx == 0 and eff_tries == 1)
            else ("warm" if cold_drop_performed else initial_cache_state)
        )
        try:
            samples: list[float] = []
            last_rows: list[tuple[Any, ...]] = []
            last_cols: list[str] | None = None
            for _ in range(eff_tries):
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
                    cache_state=q_cache_state,
                    error=None,
                )
            )
            query_secs_by_id[qid] = median_sec
            total_sec += median_sec
            if parity_rows_out is not None and len(last_rows) <= max_parity_rows:
                parity_rows_out[qid] = {
                    "columns": list(last_cols) if last_cols is not None else None,
                    "rows": [
                        [_json_safe_cell(cell) for cell in row] for row in last_rows
                    ],
                }
        except NotImplementedError as exc:
            queries_out.append(
                QueryOutcome(
                    id=qid,
                    status="skipped_unsupported",
                    elapsed_seconds=None,
                    row_count=None,
                    result_sha256=None,
                    offset_tie_sensitive=is_offset_tie_sensitive(qid),
                    cache_state=q_cache_state,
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
                    cache_state=q_cache_state,
                    error=f"{type(exc).__name__}: {exc}",
                )
            )
            status = "error"
            error_msg = error_msg or f"Query {qid} failed: {exc}"

    if queries_out and all(q.status == "skipped_unsupported" for q in queries_out):
        status = "skipped_unsupported"
        error_msg = "All selected queries returned skipped_unsupported"
    return queries_out, query_secs_by_id, total_sec, status, error_msg, effective_stage_cache_state, extra_caveats


def _to_go_control_queries(queries_mode: str) -> str:
    """Translate runner ``--queries`` aliases (e.g. ``spotlight``) for ``go_control``."""
    mode = queries_mode.strip().lower()
    if mode == "all":
        return "all"
    qids = _select_query_ids(queries_mode)
    return ",".join(str(int(qid[1:])) for qid in qids)


def _check_stage_4c_prerequisite(
    engine_spec: str,
    work_dir: Path,
    expected_sig: Mapping[str, Any],
) -> tuple[bool, str | None]:
    """Return ``(ok, skip_reason)`` enforcing TreeDB + verified Stage 2 DB dir."""
    base = engine_spec.split(":", 1)[0].strip().lower()
    if base != "treedb":
        return (
            False,
            f"Stage 4C go_control runs only for TreeDB engines with a verified Stage 2 artifact (got {engine_spec!r})",
        )
    if not _has_work_dir_contents(work_dir):
        return (
            False,
            f"Stage 4C requires a verified compacted Stage 2 TreeDB directory at {work_dir}",
        )
    manifest = _read_input_manifest(work_dir)
    if manifest is None:
        return (
            False,
            f"Stage 4C refused: {work_dir} is missing {INPUT_MANIFEST_NAME}",
        )
    for key in ("parquet_path", "input_parquet_bytes", "input_parquet_sha256", "tier", "synthetic_rows"):
        if manifest.get(key) != expected_sig.get(key):
            return (
                False,
                f"Stage 4C refused: {work_dir} input mismatch on {key} "
                f"(stored={manifest.get(key)!r} != expected={expected_sig.get(key)!r})",
            )
    if not manifest.get("stage_2_compacted"):
        return (
            False,
            f"Stage 4C refused: {work_dir} does not have a verified successful Stage 2 compaction",
        )
    return True, None


def _run_worker(args: argparse.Namespace) -> int:
    """Execute one ``(engine, stage)`` inside an isolated worker subprocess."""
    engine_spec: str = args.engine
    stage: str = normalize_stage(args.stage)
    tier: str = args.tier
    parquet_path = Path(args.parquet).resolve()
    input_parquet_bytes = parquet_path.stat().st_size
    expected_sig = _input_signature(parquet_path, tier, int(args.synthetic_rows))
    work_dir = Path(args.work_dir).resolve()
    result_path = Path(args.result_path).resolve()
    result_path.parent.mkdir(parents=True, exist_ok=True)

    exclude_paths: list[Path] = []
    if result_path.parent.name == "results":
        exclude_paths.append(result_path.parent.parent)
    git_shas, is_dirty = collect_git_info(_THIS_DIR, exclude_paths=exclude_paths)
    hardware = collect_hardware()
    mem_limit_bytes = (
        (int(args.memory_limit_gb) << 30) if args.memory_limit_gb else detect_memory_limit_bytes()
    )
    cache_state, cache_err = _resolve_cache_state(args.drop_caches)
    cold_drop_performed = cache_state == "cold"
    durability_default, reopen_mode_default = _adapter_info_for_spec(engine_spec)
    durability_mode = args.durability_mode or durability_default

    caveats: list[str] = []
    metadata: dict[str, Any] = {
        "worker_pid": os.getpid(),
        "parent_pid": os.getppid(),
        "isolated": is_isolated_python(),
        "git_dirty": is_dirty,
        "retained_evidence_eligible": not is_dirty,
        "cold_drop_performed": cold_drop_performed,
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
        _atomic_write_text(result_path, json.dumps(payload, indent=2) + "\n")
        return 1

    # Stage 4C delegates to go_control wrapper.
    if stage == "stage_4c_go_control":
        prereq_ok, prereq_reason = _check_stage_4c_prerequisite(engine_spec, work_dir, expected_sig)
        if not prereq_ok:
            sr = _make_skipped_result(
                tier=tier,
                engine_spec=engine_spec,
                stage=stage,
                reason=prereq_reason or "Stage 4C prerequisite not satisfied",
                input_parquet_bytes=input_parquet_bytes,
                git_shas=git_shas,
                hardware=hardware,
                cache_state=cache_state,
                memory_limit_bytes=mem_limit_bytes,
                caveats=caveats,
                metadata=metadata,
            )
        elif not args.go_control_binary:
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
            from go_control.run_control import map_go_profile, run_go_control

            manifest = _read_input_manifest(work_dir) or {}
            control_profile = (
                str(manifest["treedb_profile"])
                if manifest.get("treedb_profile")
                else (args.durability_mode or "command_wal_durable")
            )
            try:
                mapped_profile = map_go_profile(control_profile)
            except ValueError as exc:
                sr = _make_skipped_result(
                    tier=tier,
                    engine_spec="treedb_go_control",
                    stage=stage,
                    reason=f"Stage 4C skipped: {exc}",
                    input_parquet_bytes=input_parquet_bytes,
                    git_shas=git_shas,
                    hardware=hardware,
                    cache_state=cache_state,
                    memory_limit_bytes=mem_limit_bytes,
                    caveats=caveats,
                    metadata={**metadata, "source_engine": engine_spec, "treedb_profile": control_profile},
                )
                payload = sr.to_dict()
                validate_result_dict(payload)
                _atomic_write_text(result_path, json.dumps(payload, indent=2) + "\n")
                return 0
            if mapped_profile == "fast":
                sr = _make_skipped_result(
                    tier=tier,
                    engine_spec="treedb_go_control",
                    stage=stage,
                    reason=(
                        f"Stage 4C skipped: Stage 2 TreeDB profile {control_profile!r} maps to 'fast', "
                        "which cmd/clickbench_treedb rejects for its column engine"
                    ),
                    input_parquet_bytes=input_parquet_bytes,
                    git_shas=git_shas,
                    hardware=hardware,
                    cache_state=cache_state,
                    memory_limit_bytes=mem_limit_bytes,
                    caveats=caveats,
                    metadata={**metadata, "source_engine": engine_spec, "treedb_profile": control_profile},
                )
                payload = sr.to_dict()
                validate_result_dict(payload)
                _atomic_write_text(result_path, json.dumps(payload, indent=2) + "\n")
                return 0

            go_queries = _to_go_control_queries(args.queries)
            go_cache_state = "warm" if cache_state == "cold" else cache_state
            if cold_drop_performed:
                caveats.append(
                    "Pre-stage page-cache drop was performed (cold_drop_performed=true), "
                    "but go_control runs queries on a single shared open backend; timings are labeled 'warm'."
                )
            go_res = run_go_control(
                args.go_control_binary,
                work_dir,
                tier=tier,
                input_parquet_bytes=input_parquet_bytes,
                profile=control_profile,
                queries=go_queries,
                tries=args.tries,
                cache_state=go_cache_state,
                git_shas=git_shas,
                hardware=hardware,
            )
            go_meta = dict(go_res.get("metadata") or {})
            go_meta["go_sql_max_memory_bytes"] = go_res.get("memory_limit_bytes")
            go_meta["source_engine"] = engine_spec
            go_meta["treedb_profile"] = control_profile
            go_meta.update(metadata)
            go_res["metadata"] = go_meta
            go_res["memory_limit_bytes"] = mem_limit_bytes
            go_res["caveats"] = list(go_res.get("caveats") or []) + caveats
            validate_result_dict(go_res)
            _atomic_write_text(result_path, json.dumps(go_res, indent=2) + "\n")
            return 0 if go_res.get("status") == "ok" else 1
        payload = sr.to_dict()
        validate_result_dict(payload)
        _atomic_write_text(result_path, json.dumps(payload, indent=2) + "\n")
        return 0

    adapter = build_adapter(engine_spec, durability_mode=args.durability_mode)
    adapter_caveats = list(getattr(adapter, "caveats", []) or [])
    caveats.extend(adapter_caveats)
    swap_before = read_vmstat_swap()

    timings: dict[str, Any] = {}
    queries_out: list[QueryOutcome] = []
    status = "ok"
    error_msg: str | None = None
    reopen_mode = reopen_mode_default
    effective_stage_cache_state = cache_state
    try:
        version = adapter.engine_version()
    except (ImportError, NotImplementedError) as exc:
        adapter.close()
        sr = _make_skipped_result(
            tier=tier,
            engine_spec=engine_spec,
            stage=stage,
            reason=str(exc),
            input_parquet_bytes=input_parquet_bytes,
            git_shas=git_shas,
            hardware=hardware,
            cache_state=cache_state,
            memory_limit_bytes=mem_limit_bytes,
            caveats=caveats,
            metadata=metadata,
        )
        payload = sr.to_dict()
        validate_result_dict(payload)
        _atomic_write_text(result_path, json.dumps(payload, indent=2) + "\n")
        return 0

    def _adapter_treedb_profile() -> str | None:
        if engine_spec.split(":", 1)[0].strip().lower() != "treedb":
            return None
        prof = getattr(adapter, "_active_profile", None) or getattr(adapter, "profile", None)
        return str(prof) if prof else None

    def _needs_polars_source_init() -> bool:
        return (
            engine_spec.split(":", 1)[0].strip().lower() == "polars"
            and getattr(adapter, "mode", None) == "sorted_zstd"
            and getattr(adapter, "_parquet_path", None) is None
        )

    try:
        if stage == "stage_1_load":
            # Reset existing TreeDB storage (or stale manifest/derived artifacts)
            # before rerunning Stage 1 so CREATE TABLE hits starts from a clean dir.
            if engine_spec.split(":", 1)[0].strip().lower() == "treedb" and work_dir.exists():
                shutil.rmtree(work_dir)
                work_dir.mkdir(parents=True, exist_ok=True)
            # Invalidate any stale derived Polars artifact from a previous input.
            (work_dir / "hits_sorted_zstd.parquet").unlink(missing_ok=True)
            load_sec = adapter.load(parquet_path, work_dir, durability_mode=durability_mode)
            timings["load_seconds"] = load_sec
            _write_input_manifest(
                work_dir,
                expected_sig,
                stage_2_compacted=False,
                treedb_profile=_adapter_treedb_profile(),
            )
        elif stage == "stage_2_compact":
            if _has_work_dir_contents(work_dir):
                _verify_input_manifest(work_dir, expected_sig)
                try:
                    reopen_sec = adapter.reopen(work_dir)
                except RuntimeError:
                    # Stateless zero-ETL adapters (parquet_view/polars/pyarrow) require load().
                    timings["load_seconds"] = adapter.load(
                        parquet_path, work_dir, durability_mode=durability_mode
                    )
                    _write_input_manifest(
                        work_dir,
                        expected_sig,
                        stage_2_compacted=False,
                        treedb_profile=_adapter_treedb_profile(),
                    )
                else:
                    timings["reopen_seconds"] = reopen_sec
                    if _needs_polars_source_init():
                        timings["load_seconds"] = adapter.load(
                            parquet_path, work_dir, durability_mode=durability_mode
                        )
            else:
                timings["load_seconds"] = adapter.load(
                    parquet_path, work_dir, durability_mode=durability_mode
                )
            # Clear any prior stage_2_compacted marker before mutating storage.
            _write_input_manifest(
                work_dir,
                expected_sig,
                stage_2_compacted=False,
                treedb_profile=_adapter_treedb_profile(),
            )
            compact_sec = adapter.compact()
            timings["compact_seconds"] = compact_sec
            if compact_sec is None:
                metadata["compact_note"] = "no-op for engine mode"
            _write_input_manifest(
                work_dir,
                expected_sig,
                stage_2_compacted=True,
                treedb_profile=_adapter_treedb_profile(),
            )
        elif stage == "stage_3a_queries":
            did_load = False
            if _has_work_dir_contents(work_dir):
                _verify_input_manifest(work_dir, expected_sig)
                try:
                    reopen_sec = _reopen_adapter(adapter, work_dir, read_only=True)
                except RuntimeError:
                    timings["load_seconds"] = adapter.load(
                        parquet_path, work_dir, durability_mode=durability_mode
                    )
                    did_load = True
                    _write_input_manifest(
                        work_dir,
                        expected_sig,
                        stage_2_compacted=False,
                        treedb_profile=_adapter_treedb_profile(),
                    )
                else:
                    timings["reopen_seconds"] = reopen_sec
            else:
                timings["load_seconds"] = adapter.load(
                    parquet_path, work_dir, durability_mode=durability_mode
                )
                did_load = True
                _write_input_manifest(
                    work_dir,
                    expected_sig,
                    stage_2_compacted=False,
                    treedb_profile=_adapter_treedb_profile(),
                )

            if hasattr(adapter, "reopen_mode"):
                metadata["adapter_reopen_mode"] = str(getattr(adapter, "reopen_mode"))

            q_initial_cache = cache_state
            q_cold_drop = cold_drop_performed
            if did_load and cold_drop_performed:
                q_initial_cache = "warm"
                q_cold_drop = False
                caveats.append(
                    "Pre-stage page-cache drop was performed (cold_drop_performed=true) before load(), "
                    "which warmed the database pages; query timings are labeled 'warm'."
                )

            qids = _select_query_ids(args.queries)
            parity_rows_3a: dict[str, dict[str, Any]] = {}
            (
                queries_out,
                query_secs_by_id,
                total_sec,
                status,
                error_msg,
                effective_stage_cache_state,
                q_caveats,
            ) = _execute_query_loop(
                adapter,
                qids=qids,
                tries=int(args.tries),
                initial_cache_state=q_initial_cache,
                cold_drop_performed=q_cold_drop,
                parity_rows_out=parity_rows_3a,
            )
            if parity_rows_3a:
                metadata["parity_rows_by_id"] = parity_rows_3a
            caveats.extend(q_caveats)
            timings["query_total_seconds"] = total_sec
            timings["query_seconds_by_id"] = query_secs_by_id
        elif stage == "stage_3b_extract":
            did_load_3b = False
            if _has_work_dir_contents(work_dir):
                _verify_input_manifest(work_dir, expected_sig)
                try:
                    timings["reopen_seconds"] = _reopen_adapter(adapter, work_dir, read_only=True)
                except RuntimeError:
                    timings["load_seconds"] = adapter.load(
                        parquet_path, work_dir, durability_mode=durability_mode
                    )
                    did_load_3b = True
                    _write_input_manifest(work_dir, expected_sig, stage_2_compacted=False)
            else:
                timings["load_seconds"] = adapter.load(
                    parquet_path, work_dir, durability_mode=durability_mode
                )
                did_load_3b = True
                _write_input_manifest(work_dir, expected_sig, stage_2_compacted=False)
            if hasattr(adapter, "reopen_mode"):
                metadata["adapter_reopen_mode"] = str(getattr(adapter, "reopen_mode"))
            if did_load_3b and cold_drop_performed:
                effective_stage_cache_state = "warm"
                caveats.append(
                    "Pre-stage page-cache drop was performed (cold_drop_performed=true) before load(), "
                    "which warmed the database pages; extract timing is labeled 'warm'."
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
            if not _is_secondary_stage_4a_spec(engine_spec, args.memory_limit_gb):
                status = "skipped_unsupported"
                error_msg = (
                    "Stage 4A executes secondary configurations (e.g. duckdb:compacted_zstd_sorted, "
                    "polars:sorted_zstd, sqlite:wal_off, treedb:no_wal_fast) or any engine with --memory-limit-gb"
                )
            else:
                metadata["stage_4a_mode"] = engine_spec
                did_load_or_compact = False
                if _has_work_dir_contents(work_dir):
                    _verify_input_manifest(work_dir, expected_sig)
                    try:
                        timings["reopen_seconds"] = adapter.reopen(work_dir)
                    except RuntimeError:
                        timings["load_seconds"] = adapter.load(
                            parquet_path, work_dir, durability_mode=durability_mode
                        )
                        did_load_or_compact = True
                        _write_input_manifest(
                            work_dir,
                            expected_sig,
                            stage_2_compacted=False,
                            treedb_profile=_adapter_treedb_profile(),
                        )
                    else:
                        if _needs_polars_source_init():
                            timings["load_seconds"] = adapter.load(
                                parquet_path, work_dir, durability_mode=durability_mode
                            )
                            did_load_or_compact = True
                else:
                    timings["load_seconds"] = adapter.load(
                        parquet_path, work_dir, durability_mode=durability_mode
                    )
                    did_load_or_compact = True
                    _write_input_manifest(
                        work_dir,
                        expected_sig,
                        stage_2_compacted=False,
                        treedb_profile=_adapter_treedb_profile(),
                    )
                compact_sec = adapter.compact()
                if compact_sec is not None:
                    timings["compact_seconds"] = compact_sec
                    did_load_or_compact = True

                q_initial_cache = cache_state
                q_cold_drop = cold_drop_performed
                if did_load_or_compact and cold_drop_performed:
                    q_initial_cache = "warm"
                    q_cold_drop = False
                    caveats.append(
                        "Pre-stage page-cache drop was performed (cold_drop_performed=true) before load/compaction, "
                        "which warmed the data; post-compaction query timings are labeled 'warm'."
                    )

                qids = _select_query_ids(args.queries)
                parity_rows_4a: dict[str, dict[str, Any]] = {}
                (
                    queries_out,
                    query_secs_by_id,
                    total_sec,
                    status,
                    error_msg,
                    effective_stage_cache_state,
                    q_caveats,
                ) = _execute_query_loop(
                    adapter,
                    qids=qids,
                    tries=int(args.tries),
                    initial_cache_state=q_initial_cache,
                    cold_drop_performed=q_cold_drop,
                    parity_rows_out=parity_rows_4a,
                )
                if parity_rows_4a:
                    metadata["parity_rows_by_id"] = parity_rows_4a
                caveats.extend(q_caveats)
                timings["query_total_seconds"] = total_sec
                timings["query_seconds_by_id"] = query_secs_by_id
        elif stage == "stage_4b_oltp":
            if _has_work_dir_contents(work_dir):
                _verify_input_manifest(work_dir, expected_sig)
                try:
                    timings["reopen_seconds"] = adapter.reopen(work_dir)
                except RuntimeError:
                    timings["load_seconds"] = adapter.load(
                        parquet_path, work_dir, durability_mode=durability_mode
                    )
                    _write_input_manifest(work_dir, expected_sig, stage_2_compacted=False)
            else:
                timings["load_seconds"] = adapter.load(
                    parquet_path, work_dir, durability_mode=durability_mode
                )
                _write_input_manifest(work_dir, expected_sig, stage_2_compacted=False)
            res_4b = dict(
                adapter.run_stage_4b(
                    num_lookups=int(args.oltp_lookups),
                    num_inserts=int(args.oltp_inserts),
                    seed=STAGE_4B_DEFAULT_SEED,
                )
            )
            if cold_drop_performed:
                effective_stage_cache_state = "warm"
                caveats.append(
                    "Pre-stage page-cache drop was performed (cold_drop_performed=true), "
                    "but Stage 4B seeds/scans hits_oltp (and may load the database) before timing; "
                    "OLTP timings are labeled 'warm'."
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

    effective_durability = _effective_adapter_durability(adapter, durability_mode)
    swap_after = read_vmstat_swap()
    swap_in, swap_out = swap_delta(swap_before, swap_after)
    wal_excl, total_bytes = _resolve_disk_sizes(adapter, work_dir, engine_spec)
    parity_sha = _aggregate_parity_sha256(queries_out) if queries_out else None

    sr = StageResult(
        tier=tier,
        engine=engine_spec,
        engine_version=version,
        durability_mode=effective_durability,
        cache_state=effective_stage_cache_state,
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
    _atomic_write_text(result_path, json.dumps(payload, indent=2) + "\n")
    return 0 if status in ("ok", "skipped_unsupported", "warm_only_no_root") else 1


# Queries with ORDER BY <agg> DESC LIMIT N and no secondary tie-breaker that
# return equal-count ties across engines (in addition to OFFSET_TIE_SENSITIVE_QUERY_IDS).
LIMIT_TIE_SENSITIVE_QUERY_IDS: frozenset[str] = frozenset({"Q18", "Q32"})


def evaluate_parity(
    stage_3a_results: Sequence[Mapping[str, Any]],
    *,
    reference_engine: str = "duckdb",
    fail_on_tie_sensitive: bool = False,
) -> dict[str, Any]:
    """Evaluate canonical query SHA-256 parity across engines vs. reference.

    Returns a structured dict with ``parity_status`` (``"passed"`` | ``"failed"``
    | ``"not_checked"``), ``parity_ok`` (``True`` | ``False`` | ``None``),
    ``compared_queries``, ``missing_coverage``, ``warnings``, and ``error``.
    """
    ref_candidates = [
        res
        for res in stage_3a_results
        if (
            str(res.get("engine", "")) == reference_engine
            or str(res.get("engine", "")).startswith(reference_engine + ":")
        )
    ]
    ref_result: Mapping[str, Any] | None = None
    for res in ref_candidates:
        if any(q.get("status") == "ok" for q in res.get("queries", [])):
            ref_result = res
            break
    if ref_result is None and ref_candidates:
        ref_result = ref_candidates[0]
    if ref_result is None:
        return {
            "parity_status": "not_checked",
            "parity_ok": None,
            "compared_queries": 0,
            "missing_coverage": [f"reference engine {reference_engine!r} absent"],
            "warnings": [],
            "error": None,
        }

    ref_queries: dict[str, Mapping[str, Any]] = {
        str(q["id"]): q for q in ref_result.get("queries", []) if q.get("status") == "ok"
    }
    if not ref_queries:
        return {
            "parity_status": "not_checked",
            "parity_ok": None,
            "compared_queries": 0,
            "missing_coverage": [f"reference engine {ref_result['engine']!r} has 0 ok queries"],
            "warnings": [],
            "error": None,
        }

    other_results = [res for res in stage_3a_results if res is not ref_result]
    if not other_results:
        return {
            "parity_status": "not_checked",
            "parity_ok": None,
            "compared_queries": 0,
            "missing_coverage": ["no non-reference engines to compare against"],
            "warnings": [],
            "error": None,
        }

    mismatches: list[str] = []
    warnings: list[str] = []
    missing_coverage: list[str] = []
    compared_queries = 0

    ref_parity_rows = (
        ref_result.get("metadata", {}).get("parity_rows_by_id", {})
        if isinstance(ref_result.get("metadata"), Mapping)
        else {}
    )
    for res in other_results:
        eng = str(res.get("engine", ""))
        eng_queries = res.get("queries", [])
        eng_parity_rows = (
            res.get("metadata", {}).get("parity_rows_by_id", {})
            if isinstance(res.get("metadata"), Mapping)
            else {}
        )
        seen_qids: set[str] = set()
        eng_compared = 0
        for q in eng_queries:
            qid = str(q["id"])
            seen_qids.add(qid)
            if q.get("status") != "ok":
                missing_coverage.append(f"{eng}:{qid} status={q.get('status')}")
                continue
            ref_q = ref_queries.get(qid)
            if ref_q is None:
                missing_coverage.append(f"{eng}:{qid} missing in reference")
                continue
            compared_queries += 1
            eng_compared += 1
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
            ref_payload = ref_parity_rows.get(qid) if isinstance(ref_parity_rows, Mapping) else None
            eng_payload = eng_parity_rows.get(qid) if isinstance(eng_parity_rows, Mapping) else None
            have_both_payloads = isinstance(ref_payload, Mapping) and isinstance(eng_payload, Mapping)
            if have_both_payloads:
                matched = results_match(
                    ref_payload.get("rows", []),
                    eng_payload.get("rows", []),
                    columns=ref_payload.get("columns"),
                    sort_rows=True,
                    coerce_numeric_strings=True,
                )
                if matched:
                    continue
                msg = (
                    f"Parity mismatch for {eng} query {qid}: "
                    f"raw rows differ beyond tolerance "
                    f"(expected {ref_result['engine']}={ref_sha} rows={ref_rows}, "
                    f"got {eng}={eng_sha} rows={eng_rows})"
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
        for qid in sorted(ref_queries.keys()):
            if qid not in seen_qids:
                missing_coverage.append(f"{eng}:{qid} missing in comparator")
        if eng_compared == 0:
            missing_coverage.append(f"{eng}: 0 queries compared")

    if mismatches:
        return {
            "parity_status": "failed",
            "parity_ok": False,
            "compared_queries": compared_queries,
            "missing_coverage": missing_coverage,
            "warnings": warnings,
            "error": "\n".join(mismatches),
        }
    if compared_queries == 0:
        return {
            "parity_status": "not_checked",
            "parity_ok": None,
            "compared_queries": 0,
            "missing_coverage": missing_coverage or ["0 queries compared across engines"],
            "warnings": warnings,
            "error": None,
        }
    if missing_coverage:
        return {
            "parity_status": "partial",
            "parity_ok": None,
            "compared_queries": compared_queries,
            "missing_coverage": missing_coverage,
            "warnings": warnings,
            "error": None,
        }
    return {
        "parity_status": "passed",
        "parity_ok": True,
        "compared_queries": compared_queries,
        "missing_coverage": missing_coverage,
        "warnings": warnings,
        "error": None,
    }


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
    evaluation = evaluate_parity(
        stage_3a_results,
        reference_engine=reference_engine,
        fail_on_tie_sensitive=fail_on_tie_sensitive,
    )
    if evaluation["parity_status"] == "failed":
        raise ParityError(str(evaluation["error"]))
    return list(evaluation["warnings"])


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
        "--synthetic-rows",
        str(args.synthetic_rows),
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
            *_systemd_run_prefix("systemd-run", int(args.memory_limit_gb), user=_SYSTEMD_RUN_USER_MODE),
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

    out_dir = Path(args.out).resolve()
    git_shas, is_dirty = collect_git_info(_THIS_DIR, exclude_paths=[out_dir])
    if is_dirty and not args.allow_dirty:
        print(
            "ERROR: Git working tree is dirty. Commit changes or pass --allow-dirty "
            "(artifacts from dirty runs are marked ineligible for retained evidence).",
            file=sys.stderr,
        )
        return 2

    hardware = collect_hardware()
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
    expected_sig = _input_signature(parquet_path, args.tier, int(args.synthetic_rows))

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
    current_run_result_files: list[str] = []
    any_error = False

    for engine_spec in engines:
        safe_eng = _sanitize_name(engine_spec)
        eng_work_dir = work_root / safe_eng
        for stage in stages:
            result_path = results_dir / f"{safe_eng}__{stage}.json"
            # Always unlink any stale result JSON before running this stage so
            # a crashed worker can never cause a previous run's JSON to be accepted.
            result_path.unlink(missing_ok=True)
            if mem_unsupported_reason is not None:
                if args.require_memory_limit:
                    any_error = True
                    print(
                        f"ERROR: --require-memory-limit set but memory limit unavailable: {mem_unsupported_reason}",
                        file=sys.stderr,
                    )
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
                        status="error",
                        caveats=(
                            ["Repository working tree was dirty (--allow-dirty); ineligible for retained evidence."]
                            if is_dirty
                            else []
                        ),
                        metadata={
                            "worker_pid": None,
                            "parent_pid": os.getpid(),
                            "git_dirty": is_dirty,
                            "retained_evidence_eligible": False,
                            "memory_limit_required": True,
                            "memory_limit_skipped_reason": mem_unsupported_reason,
                        },
                    )
                else:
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
                _atomic_write_text(result_path, json.dumps(payload, indent=2) + "\n")
                current_run_result_files.append(result_path.name)
                all_results.append(payload)
                continue

            if stage == "stage_4c_go_control":
                prereq_ok, prereq_reason = _check_stage_4c_prerequisite(
                    engine_spec, eng_work_dir, expected_sig
                )
                if not prereq_ok:
                    sr = _make_skipped_result(
                        tier=args.tier,
                        engine_spec=engine_spec,
                        stage=stage,
                        reason=prereq_reason or "Stage 4C prerequisite not satisfied",
                        input_parquet_bytes=input_parquet_bytes,
                        git_shas=git_shas,
                        hardware=hardware,
                        cache_state="warm" if args.drop_caches == "off" else "warm_only_no_root",
                        memory_limit_bytes=(int(args.memory_limit_gb) << 30)
                        if args.memory_limit_gb is not None
                        else None,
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
                        },
                    )
                    payload = sr.to_dict()
                    validate_result_dict(payload)
                    _atomic_write_text(result_path, json.dumps(payload, indent=2) + "\n")
                    current_run_result_files.append(result_path.name)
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
            payload: dict[str, Any] | None = None
            if result_path.exists():
                payload = json.loads(result_path.read_text(encoding="utf-8"))
                validate_result_dict(payload)
                if proc.returncode != 0:
                    any_error = True
                    if payload.get("status") not in ("error", "oom"):
                        err_text = (proc.stderr or proc.stdout or f"worker exited {proc.returncode}").strip()
                        sr = _make_skipped_result(
                            tier=args.tier,
                            engine_spec=engine_spec,
                            stage=stage,
                            reason=f"Worker exited nonzero (rc={proc.returncode}): {err_text}",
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
                        _atomic_write_text(result_path, json.dumps(payload, indent=2) + "\n")
                elif payload.get("status") in ("error", "oom"):
                    any_error = True
            else:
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
                _atomic_write_text(result_path, json.dumps(payload, indent=2) + "\n")
                any_error = True

            current_run_result_files.append(result_path.name)
            all_results.append(payload)
            if stage in ("stage_3a_queries", "stage_4a_secondary"):
                stage_3a_results.append(payload)

    parity_eval = evaluate_parity(stage_3a_results, reference_engine="duckdb")
    parity_status: str = str(parity_eval["parity_status"])
    parity_ok: bool | None = parity_eval["parity_ok"]
    parity_error: str | None = parity_eval["error"]
    parity_warnings: list[str] = list(parity_eval["warnings"])
    compared_queries: int = int(parity_eval["compared_queries"])
    missing_coverage: list[str] = list(parity_eval["missing_coverage"])
    if parity_status == "failed":
        any_error = True
        print(f"ERROR: Parity verification failed:\n{parity_error}", file=sys.stderr)

    invocation = [sys.executable, "-E", "-s", *sys.argv]
    summary: dict[str, Any] = {
        "schema_version": "treedb_python_embedded_summary/v1",
        "tier": args.tier,
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "parquet_path": str(parquet_path),
        "input_parquet_bytes": input_parquet_bytes,
        "synthetic_rows": int(args.synthetic_rows) if args.tier == "synthetic" else None,
        "engines": engines,
        "stages": stages,
        "queries": args.queries,
        "tries": int(args.tries),
        "drop_caches": args.drop_caches,
        "memory_limit_gb": args.memory_limit_gb,
        "durability_mode": args.durability_mode,
        "git_shas": git_shas,
        "git_dirty": is_dirty,
        "retained_evidence_eligible": (not is_dirty) and (parity_status != "failed") and (not any_error),
        "hardware": hardware,
        "parity_status": parity_status,
        "parity_ok": parity_ok,
        "compared_queries": compared_queries,
        "missing_coverage": missing_coverage,
        "parity_error": parity_error,
        "parity_warnings": parity_warnings,
        "result_files": sorted(current_run_result_files),
        "command": invocation,
    }
    _atomic_write_text(out_dir / "summary.json", json.dumps(summary, indent=2) + "\n")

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
    parser.add_argument(
        "--require-memory-limit",
        action="store_true",
        help="Fail closed (exit 1) when --memory-limit-gb is requested and systemd cgroup v2 delegation is unavailable",
    )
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
