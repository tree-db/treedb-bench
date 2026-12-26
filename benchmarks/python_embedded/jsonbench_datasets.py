"""Dataset preparation for the JSONBench Bluesky embedded Python benchmark pack.

Supports:
- ``jb-synthetic``: deterministic local 2,000-event Bluesky-shaped NDJSON fixture
  (no network required, suitable for CI and unit parity verification).
- ``jb-1m`` / ``jb-10m``: deterministic prefix slices of official JSONBench
  Bluesky ``file_*.json.gz`` firehose archives, with SHA-256 sidecar manifests.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import random
from pathlib import Path
from typing import Iterable, Sequence

JSONBENCH_TIERS: tuple[str, ...] = ("jb-synthetic", "jb-1m", "jb-10m")

JSONBENCH_TIER_ROW_COUNTS: dict[str, int] = {
    "jb-synthetic": 2_000,
    "jb-1m": 1_000_000,
    "jb-10m": 10_000_000,
}

DEFAULT_SYNTHETIC_JSONBENCH_ROWS = 2_000
DEFAULT_SYNTHETIC_JSONBENCH_SEED = 20261226

_COLLECTIONS: tuple[str, ...] = (
    "app.bsky.feed.like",
    "app.bsky.feed.like",
    "app.bsky.feed.like",
    "app.bsky.feed.like",
    "app.bsky.feed.post",
    "app.bsky.feed.post",
    "app.bsky.feed.post",
    "app.bsky.feed.repost",
    "app.bsky.feed.repost",
    "app.bsky.graph.follow",
    "app.bsky.graph.block",
    "app.bsky.actor.profile",
)

_OPERATIONS: tuple[str, ...] = (
    "create",
    "create",
    "create",
    "create",
    "create",
    "create",
    "create",
    "create",
    "delete",
    "update",
)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(1 << 20)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def generate_synthetic_bluesky_jsonl(
    out_path: Path,
    *,
    num_rows: int = DEFAULT_SYNTHETIC_JSONBENCH_ROWS,
    seed: int = DEFAULT_SYNTHETIC_JSONBENCH_SEED,
) -> tuple[int, int, str]:
    """Generate a deterministic Bluesky-shaped NDJSON dataset at ``out_path``.

    Includes commit events (create/delete/update across posts, likes, reposts,
    follows, blocks, profiles) and non-commit ``identity`` / ``account`` events
    lacking ``commit.collection`` and ``commit.operation`` so NULL/missing
    handling and all five JSONBench queries (Q1-Q5) are exercised cleanly.

    Returns ``(row_count, byte_size, sha256_hex)``.
    """
    if num_rows < 20:
        raise ValueError(f"num_rows must be >= 20, got {num_rows}")

    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_suffix(out_path.suffix + ".tmp")

    rng = random.Random(seed)
    # 2024-09-05T00:00:00Z in microseconds.
    base_us = 1_725_494_400_000_000
    hour_us = 3_600_000_000
    num_users = max(25, min(250, num_rows // 8))
    dids = [f"did:plc:synthuser{u:05d}" for u in range(num_users)]

    hasher = hashlib.sha256()
    total_bytes = 0
    with tmp_path.open("wb") as fh:
        for i in range(num_rows):
            did = dids[rng.randrange(num_users)]
            # Spread across 24 UTC hours with deterministic microsecond offsets.
            hour_slot = (i * 7 + rng.randrange(24)) % 24
            day_offset = rng.randrange(5)
            # Ensure deterministic unique extremes for top-3 Q4/Q5 ordering
            # (no ties in top-3 earliest post or top-3 longest activity span).
            if i == 0:
                did = "did:plc:veteran00001"
                time_us = base_us + 10_000_000
                doc = {
                    "did": did,
                    "time_us": time_us,
                    "kind": "commit",
                    "commit": {
                        "rev": f"3k{i:010d}",
                        "operation": "create",
                        "collection": "app.bsky.feed.post",
                        "rkey": f"rkey{i:08d}",
                        "record": {
                            "$type": "app.bsky.feed.post",
                            "text": "earliest veteran post 1",
                            "createdAt": "2024-09-05T00:00:10.000Z",
                            "langs": ["en"],
                        },
                        "cid": f"bafyreisynth{i:012d}",
                    },
                }
            elif i == 1:
                did = "did:plc:veteran00001"
                time_us = base_us + 10 * 24 * hour_us + 950_000_000
                doc = {
                    "did": did,
                    "time_us": time_us,
                    "kind": "commit",
                    "commit": {
                        "rev": f"3k{i:010d}",
                        "operation": "create",
                        "collection": "app.bsky.feed.post",
                        "rkey": f"rkey{i:08d}",
                        "record": {
                            "$type": "app.bsky.feed.post",
                            "text": "latest veteran post 1 (longest span)",
                            "createdAt": "2024-09-15T00:15:50.000Z",
                            "langs": ["en"],
                        },
                        "cid": f"bafyreisynth{i:012d}",
                    },
                }
            elif i == 2:
                did = "did:plc:veteran00002"
                time_us = base_us + 20_000_000
                doc = {
                    "did": did,
                    "time_us": time_us,
                    "kind": "commit",
                    "commit": {
                        "rev": f"3k{i:010d}",
                        "operation": "create",
                        "collection": "app.bsky.feed.post",
                        "rkey": f"rkey{i:08d}",
                        "record": {
                            "$type": "app.bsky.feed.post",
                            "text": "earliest veteran post 2",
                            "createdAt": "2024-09-05T00:00:20.000Z",
                            "langs": ["en"],
                        },
                        "cid": f"bafyreisynth{i:012d}",
                    },
                }
            elif i == 3:
                did = "did:plc:veteran00002"
                time_us = base_us + 9 * 24 * hour_us + 500_000_000
                doc = {
                    "did": did,
                    "time_us": time_us,
                    "kind": "commit",
                    "commit": {
                        "rev": f"3k{i:010d}",
                        "operation": "create",
                        "collection": "app.bsky.feed.post",
                        "rkey": f"rkey{i:08d}",
                        "record": {
                            "$type": "app.bsky.feed.post",
                            "text": "latest veteran post 2 (2nd longest span)",
                            "createdAt": "2024-09-14T00:08:20.000Z",
                            "langs": ["en"],
                        },
                        "cid": f"bafyreisynth{i:012d}",
                    },
                }
            elif i == 4:
                did = "did:plc:veteran00003"
                time_us = base_us + 30_000_000
                doc = {
                    "did": did,
                    "time_us": time_us,
                    "kind": "commit",
                    "commit": {
                        "rev": f"3k{i:010d}",
                        "operation": "create",
                        "collection": "app.bsky.feed.post",
                        "rkey": f"rkey{i:08d}",
                        "record": {
                            "$type": "app.bsky.feed.post",
                            "text": "earliest veteran post 3",
                            "createdAt": "2024-09-05T00:00:30.000Z",
                            "langs": ["en"],
                        },
                        "cid": f"bafyreisynth{i:012d}",
                    },
                }
            elif i == 5:
                did = "did:plc:veteran00003"
                time_us = base_us + 8 * 24 * hour_us + 250_000_000
                doc = {
                    "did": did,
                    "time_us": time_us,
                    "kind": "commit",
                    "commit": {
                        "rev": f"3k{i:010d}",
                        "operation": "create",
                        "collection": "app.bsky.feed.post",
                        "rkey": f"rkey{i:08d}",
                        "record": {
                            "$type": "app.bsky.feed.post",
                            "text": "latest veteran post 3 (3rd longest span)",
                            "createdAt": "2024-09-13T00:04:10.000Z",
                            "langs": ["en"],
                        },
                        "cid": f"bafyreisynth{i:012d}",
                    },
                }
            else:
                time_us = (
                    base_us
                    + (1 + day_offset) * 24 * hour_us
                    + hour_slot * hour_us
                    + rng.randrange(3_600_000) * 1_000
                )
                if i % 25 == 0:
                    doc = {
                        "did": did,
                        "time_us": time_us,
                        "kind": "identity",
                        "identity": {
                            "did": did,
                            "handle": f"user{i % num_users}.bsky.social",
                            "seq": i + 1000,
                            "time": "2024-09-06T12:00:00.000Z",
                        },
                    }
                elif i % 37 == 0:
                    doc = {
                        "did": did,
                        "time_us": time_us,
                        "kind": "account",
                        "account": {
                            "active": True,
                            "did": did,
                            "seq": i + 2000,
                            "time": "2024-09-06T12:00:00.000Z",
                        },
                    }
                else:
                    coll = _COLLECTIONS[rng.randrange(len(_COLLECTIONS))]
                    op = _OPERATIONS[rng.randrange(len(_OPERATIONS))]
                    commit_obj: dict[str, object] = {
                        "rev": f"3k{i:010d}",
                        "operation": op,
                        "collection": coll,
                        "rkey": f"rkey{i:08d}",
                    }
                    if op != "delete":
                        commit_obj["cid"] = f"bafyreisynth{i:012d}"
                        if coll == "app.bsky.feed.post":
                            commit_obj["record"] = {
                                "$type": coll,
                                "text": f"Synthetic Bluesky post #{i} discussing TreeDB columnar JSON storage.",
                                "createdAt": "2024-09-06T12:00:00.000Z",
                                "langs": ["en"],
                            }
                        else:
                            commit_obj["record"] = {
                                "$type": coll,
                                "createdAt": "2024-09-06T12:00:00.000Z",
                                "subject": {
                                    "cid": f"bafyreisubj{i % 500:010d}",
                                    "uri": f"at://{dids[(i + 3) % num_users]}/app.bsky.feed.post/r{i % 500}",
                                },
                            }
                    doc = {
                        "did": did,
                        "time_us": time_us,
                        "kind": "commit",
                        "commit": commit_obj,
                    }

            raw = (json.dumps(doc, separators=(",", ":")) + "\n").encode("utf-8")
            fh.write(raw)
            hasher.update(raw)
            total_bytes += len(raw)

    os.replace(tmp_path, out_path)
    return num_rows, total_bytes, hasher.hexdigest()


def _reject_nonstandard_json_constant(token: str) -> None:
    raise ValueError(f"non-standard JSON constant: {token}")


def slice_bluesky_gz_to_jsonl(
    gz_paths: Sequence[Path],
    out_path: Path,
    *,
    num_rows: int,
    skip_invalid: bool = True,
) -> tuple[int, int, str]:
    """Stream sorted ``file_*.json.gz`` Bluesky archives into an exact ``num_rows`` valid NDJSON slice."""
    if num_rows <= 0:
        raise ValueError(f"num_rows must be > 0, got {num_rows}")
    if not gz_paths:
        raise ValueError("gz_paths must be non-empty")

    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_suffix(out_path.suffix + ".tmp")

    hasher = hashlib.sha256()
    written = 0
    skipped = 0
    total_bytes = 0
    with tmp_path.open("wb") as out_fh:
        for gz_path in sorted(gz_paths):
            with gzip.open(gz_path, "rb") as in_fh:
                for line in in_fh:
                    stripped = line.strip()
                    if not stripped:
                        continue
                    if skip_invalid:
                        if not (stripped.startswith(b"{") and stripped.endswith(b"}")):
                            skipped += 1
                            continue
                        try:
                            obj = json.loads(
                                stripped,
                                parse_constant=_reject_nonstandard_json_constant,
                            )
                        except Exception:
                            skipped += 1
                            continue
                        if not isinstance(obj, dict):
                            skipped += 1
                            continue
                    out_line = stripped + b"\n"
                    out_fh.write(out_line)
                    hasher.update(out_line)
                    total_bytes += len(out_line)
                    written += 1
                    if written >= num_rows:
                        break
            if written >= num_rows:
                break

    if written < num_rows:
        tmp_path.unlink(missing_ok=True)
        raise RuntimeError(
            f"Insufficient valid rows across {len(gz_paths)} archive(s): wrote {written}, skipped {skipped}, wanted {num_rows}"
        )

    digest = hasher.hexdigest()
    meta_path = out_path.with_suffix(out_path.suffix + ".meta.json")
    meta_tmp = meta_path.with_suffix(meta_path.suffix + ".tmp")
    meta_tmp.write_text(
        json.dumps(
            {
                "row_count": written,
                "skipped_invalid_lines": skipped,
                "byte_size": total_bytes,
                "sha256": digest,
                "source_files": [p.name for p in sorted(gz_paths)],
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    os.replace(meta_tmp, meta_path)
    os.replace(tmp_path, out_path)
    return written, total_bytes, digest


def resolve_jsonbench_dataset(
    tier: str,
    data_dir: Path,
    *,
    explicit_jsonl: Path | None = None,
    source_gz_dir: Path | None = None,
    synthetic_rows: int = DEFAULT_SYNTHETIC_JSONBENCH_ROWS,
) -> Path:
    """Resolve or materialize the NDJSON dataset for ``tier``."""
    if tier not in JSONBENCH_TIERS:
        raise ValueError(f"Unknown JSONBench tier {tier!r}; expected one of {JSONBENCH_TIERS}")
    if explicit_jsonl is not None:
        if not explicit_jsonl.is_file():
            raise FileNotFoundError(f"Explicit JSONL file not found: {explicit_jsonl}")
        return explicit_jsonl

    data_dir.mkdir(parents=True, exist_ok=True)
    if tier == "jb-synthetic":
        target = data_dir / f"bluesky_synthetic_{synthetic_rows}.jsonl"
        if not target.is_file():
            generate_synthetic_bluesky_jsonl(target, num_rows=synthetic_rows)
        return target

    target = data_dir / f"bluesky_{tier}.jsonl"
    meta_path = target.with_suffix(target.suffix + ".meta.json")
    expected_rows = JSONBENCH_TIER_ROW_COUNTS[tier]
    if target.is_file() and meta_path.is_file():
        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            if (
                meta.get("row_count") == expected_rows
                and meta.get("byte_size") == target.stat().st_size
                and isinstance(meta.get("sha256"), str)
                and len(meta["sha256"]) == 64
                and sha256_file(target) == meta["sha256"]
            ):
                return target
        except Exception:
            pass

    if source_gz_dir is not None and source_gz_dir.is_dir():
        gz_files: Iterable[Path] = sorted(source_gz_dir.glob("file_*.json.gz"))
        gz_list = list(gz_files)
        if gz_list:
            slice_bluesky_gz_to_jsonl(
                gz_list,
                target,
                num_rows=expected_rows,
            )
            return target

    raise FileNotFoundError(
        f"JSONBench dataset for {tier!r} not found (or missing valid .meta.json) at {target}. "
        f"Pass --jsonl <path> or --source-gz-dir <dir containing file_*.json.gz>."
    )
