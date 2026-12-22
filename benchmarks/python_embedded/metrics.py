"""Resource and storage metrics for embedded Python benchmarks."""

from __future__ import annotations

import os
import resource
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

StorageEngine = Literal["treedb", "duckdb", "sqlite", "generic"]


@dataclass(frozen=True)
class DirSize:
    """Total and WAL-excluded directory sizes in bytes."""

    total_bytes: int
    wal_excluded_bytes: int


@dataclass(frozen=True)
class VmstatSwap:
    """Cumulative page swap counters parsed from /proc/vmstat."""

    pswpin: int
    pswpout: int


def _is_wal_excluded_relpath(rel_posix: str, filename: str, engine: str) -> bool:
    eng = engine.strip().lower()
    if eng == "treedb":
        # Matches cmd/clickbench_treedb dirSizeBytes:
        #   rel != "wal" && !strings.HasPrefix(rel, "wal/")
        return rel_posix == "wal" or rel_posix.startswith("wal/")
    if eng == "duckdb":
        return filename.endswith(".wal")
    if eng == "sqlite":
        return filename.endswith("-wal") or filename.endswith("-shm")
    return False


def dir_size_bytes(root: Path | str, engine: str = "generic") -> DirSize:
    """Compute total and WAL-excluded bytes under root for the specified engine.

    Engine rules:
    - treedb: exclude relative path == "wal" or starting with "wal/"
      (matching cmd/clickbench_treedb/main.go dirSizeBytes).
    - duckdb: exclude files ending with ".wal".
    - sqlite: exclude files ending with "-wal" or "-shm".
    """
    root_path = Path(root)
    if not root_path.exists():
        raise FileNotFoundError(f"Path does not exist: {root_path}")
    if root_path.is_file():
        sz = root_path.stat().st_size
        excluded = _is_wal_excluded_relpath(root_path.name, root_path.name, engine)
        return DirSize(total_bytes=sz, wal_excluded_bytes=0 if excluded else sz)

    total = 0
    wal_excl = 0
    for dirpath, _dirnames, filenames in os.walk(root_path):
        dir_p = Path(dirpath)
        for name in filenames:
            full_path = dir_p / name
            try:
                sz = full_path.stat().st_size
            except FileNotFoundError:
                continue
            total += sz
            rel = full_path.relative_to(root_path).as_posix()
            if not _is_wal_excluded_relpath(rel, name, engine):
                wal_excl += sz
    return DirSize(total_bytes=total, wal_excluded_bytes=wal_excl)


def peak_rss_bytes() -> int:
    """Return process lifetime peak resident set size in bytes."""
    ru_maxrss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes; Linux reports KiB.
    if sys.platform == "darwin":
        return int(ru_maxrss)
    return int(ru_maxrss) * 1024


def read_vmstat_swap(vmstat_path: Path | str = "/proc/vmstat") -> VmstatSwap | None:
    """Read pswpin/pswpout from /proc/vmstat, or return None if unavailable."""
    path = Path(vmstat_path)
    if not path.exists():
        return None
    pswpin: int | None = None
    pswpout: int | None = None
    try:
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                parts = line.split()
                if len(parts) != 2:
                    continue
                if parts[0] == "pswpin":
                    pswpin = int(parts[1])
                elif parts[0] == "pswpout":
                    pswpout = int(parts[1])
    except OSError:
        return None
    if pswpin is None or pswpout is None:
        return None
    return VmstatSwap(pswpin=pswpin, pswpout=pswpout)


def swap_delta(
    before: VmstatSwap | None,
    after: VmstatSwap | None,
) -> tuple[int | None, int | None]:
    """Compute (swap_in_delta, swap_out_delta) between two VmstatSwap snapshots."""
    if before is None or after is None:
        return (None, None)
    return (after.pswpin - before.pswpin, after.pswpout - before.pswpout)


def try_drop_caches(drop_caches_path: Path | str = "/proc/sys/vm/drop_caches") -> str:
    """Best-effort Linux page-cache drop (echo 3 > /proc/sys/vm/drop_caches).

    Returns:
        "cold" if the kernel cache drop succeeded,
        "warm_only_no_root" when unavailable or permission denied.
    """
    if sys.platform != "linux":
        return "warm_only_no_root"
    path = Path(drop_caches_path)
    if not path.exists():
        return "warm_only_no_root"
    try:
        os.sync()
        with path.open("w", encoding="utf-8") as fh:
            fh.write("3\n")
            fh.flush()
        return "cold"
    except OSError:
        return "warm_only_no_root"


def detect_memory_limit_bytes() -> int | None:
    """Best-effort detection of process/cgroup memory limit in bytes."""
    for cgroup_file in (
        Path("/sys/fs/cgroup/memory.max"),
        Path("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
    ):
        if cgroup_file.exists():
            try:
                raw = cgroup_file.read_text(encoding="utf-8").strip()
                if raw and raw != "max":
                    val = int(raw)
                    # Ignore sentinel "unlimited" values near 2^63.
                    if 0 < val < (1 << 60):
                        return val
            except (OSError, ValueError):
                pass
    try:
        soft, _hard = resource.getrlimit(resource.RLIMIT_AS)
        if soft > 0 and soft != resource.RLIM_INFINITY:
            return int(soft)
    except (OSError, ValueError):
        pass
    return None
