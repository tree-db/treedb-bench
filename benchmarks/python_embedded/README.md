# TreeDB Embedded Python Benchmark Harness

This directory contains the isolated, schema-validated harness for comparing
embedded Python engines (`treedb`, `duckdb`, `polars`, `sqlite`, and optional
`chdb` / `pyarrow`) across ClickBench analytical queries, projected extracts,
mixed OLTP (`hits_oltp`), and the Stage 4C Go-native control wrapper.

> **Pre-publish notice:** This document describes harness usage and methodology
> only. It intentionally contains no published benchmark numbers.

## Prerequisites & Installation

Create a dedicated virtual environment so `python3 -E -s` resolves installed
packages cleanly without reading user site-packages or `PYTHONPATH`:

```sh
python3 -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install './benchmarks/python_embedded[duckdb,polars,arrow,dev]'
```

Optional extras:

- `treedb` — installs the `treedb-embedded` wheel (when available from your index/wheelhouse)
- `chdb` — installs embedded ClickHouse (`chdb`)

If an optional engine is not installed, its adapter returns explicit
`status: "skipped_unsupported"`.

## Dataset Tiers

Dataset location is configured via `TREEDB_BENCH_DATA_DIR` (or `--data-dir`).
Datasets are never committed to Git.

| Tier | Source | Filename | Notes |
| --- | --- | --- | --- |
| `synthetic` | Local generator (`datasets.py`) | `hits_synthetic_1k.parquet` | Deterministic 1,000-row ClickBench-shaped smoke fixture (no network). |
| `cb-100k` | Prefix slice of `hits.parquet` | `hits_100k.parquet` | First 100,000 rows. |
| `cb-1m` | Prefix slice of `hits.parquet` | `hits_1m.parquet` | First 1,000,000 rows. |
| `cb-10m` | Prefix slice of `hits.parquet` | `hits_10m.parquet` | First 10,000,000 rows. |
| `cb-100m` | Official ClickBench download | `hits.parquet` | Full file from `https://datasets.clickhouse.com/hits_compatible/hits.parquet`. |

Example download and prefix-slice preparation:

```sh
export TREEDB_BENCH_DATA_DIR=/path/to/clickbench-data
.venv/bin/python -E -s -c "
from pathlib import Path
from benchmarks.python_embedded.datasets import atomic_download, build_prefix_slice, load_manifest
m = load_manifest()
src = Path('$TREEDB_BENCH_DATA_DIR') / m['dataset']['source_filename']
atomic_download(m['dataset']['source_url'], src)
build_prefix_slice(src, src.parent / 'hits_100k.parquet', 100_000)
build_prefix_slice(src, src.parent / 'hits_1m.parquet', 1_000_000)
build_prefix_slice(src, src.parent / 'hits_10m.parquet', 10_000_000)
"
```

## Stages

- **Stage 1 (`1` / `stage_1_load`)**: Load `hits.parquet` and measure wall time, WAL-excluded disk bytes, total disk bytes, peak RSS, and swap deltas.
- **Stage 2 (`2` / `stage_2_compact`)**: Run engine compaction/checkpointing and re-measure storage footprint.
- **Stage 3A (`3a` / `stage_3a_queries`)**: Reopen storage and run `spotlight` or `all` ClickBench queries (`Q00`–`Q42`), recording median latency across `--tries` and canonical SHA-256 digests verified against DuckDB.
- **Stage 3B (`3b` / `stage_3b_extract`)**: Projected extract of the 8-column Stage 3B slice (full table for `synthetic`/`cb-100k`/`cb-1m`; capped at 1,000,000 rows for `cb-10m`/`cb-100m`).
- **Stage 4A (`4a` / `stage_4a_secondary`)**: Secondary configuration comparisons specified via explicit engine modes (e.g., `duckdb:compacted_zstd_sorted`, `polars:sorted_zstd`).
- **Stage 4B (`4b` / `stage_4b_oltp`)**: Mixed `hits_oltp` point-lookup and single-row durable insert workload. Read-only scan engines report `skipped_unsupported`.
- **Stage 4C (`4c` / `stage_4c_go_control`)**: Invokes `cmd/clickbench_treedb` with `-skip-load` against a compacted Stage 2 TreeDB directory to isolate Python/C-ABI bridge overhead.

## Durability Labels

Every result record declares one of the schema-defined `durability_mode` values:

- `strict_durable` — WAL enabled with synchronous fsync (`command_wal_durable`, SQLite `PRAGMA synchronous=FULL`, DuckDB persistent checkpointed DB).
- `relaxed_sync` — WAL enabled with relaxed sync semantics (`command_wal_relaxed`).
- `disable_wal` — WAL disabled or `synchronous=OFF` (`no_wal_fast`, SQLite `wal_off`).
- `ephemeral` — Read-only/zero-ETL Parquet scan with no persistent engine storage (`duckdb:parquet_view`, `polars`, `pyarrow`, `chdb`).

## Normalization & Caveats

- **Cross-engine parity:** Canonical result digests apply a `1e-6` relative float tolerance, normalize `EventDate`/`EventTime` to ISO UTC strings, sort unordered rows deterministically, and fail loudly on mismatches versus the DuckDB reference.
- **OFFSET tie-sensitivity:** Queries using `LIMIT ... OFFSET ...` without full tie-breaking (`Q08`, `Q09`, `Q17`, `Q23`, `Q38`–`Q41`) are flagged explicitly when equal-count ties differ across engines.
- **TSV vs Parquet (Stage 4C):** `cmd/clickbench_treedb` accepts TSV input only, so Stage 4C runs with `-skip-load` on an existing compacted Stage 2 DB directory (`Stage 1` Parquet load is `skipped_unsupported` on `go_control`).
- **Reopen mode (TreeDB C ABI):** `read_only=true` is KV-only in `TDB_CABI_V1`, so TreeDB columnar reopen uses `writable_v1` (recorded in `metadata.adapter_reopen_mode`).
- **Stage 3B schema casting:** `treedb.dev v0.1.24` omits `RowsColumnTypeDatabaseTypeName`, so TreeDB Stage 3B casts `fetchall()` columns explicitly using the frozen ClickBench schema.
- **Cache state:** `--drop-caches auto` records `warm_only_no_root` when Linux `/proc/sys/vm/drop_caches` is unavailable without root; `--drop-caches require` fails instead of silently continuing warm.
- **Memory limits:** `--memory-limit-gb <N>` wraps each worker with `systemd-run --scope -p MemoryMax=<N>G -p MemorySwapMax=0` on Linux; when systemd/cgroup v2 delegation is unavailable, results explicitly record `skipped_unsupported`.
- **Dirty working trees:** `runner.py` rejects dirty repos by default. Passing `--allow-dirty` permits execution but marks the summary and results ineligible for retained evidence.

## Running & Reporting

Always invoke with `-E -s` for isolated execution. Each `(engine, stage)` pair runs in a clean child `python3 -E -s` subprocess.

```sh
# Synthetic smoke run
.venv/bin/python -E -s benchmarks/python_embedded/runner.py \
  --tier synthetic \
  --engines duckdb,polars,sqlite \
  --stages 1,2,3a,3b,4b \
  --queries spotlight \
  --tries 3 \
  --drop-caches auto \
  --out ./out_pybench

# Generate Markdown report + schema-validated site_payload.json
.venv/bin/python -E -s benchmarks/python_embedded/report.py \
  --input ./out_pybench \
  --out ./out_pybench
```

## Running Tests

```sh
.venv/bin/python -E -s -m pytest benchmarks/python_embedded/tests/ -v
```

## JSONBench Bluesky Pack (`jsonbench_runner.py`)

`jsonbench_runner.py` extends the embedded Python harness to semi-structured
Bluesky Firehose NDJSON (`jb-synthetic`, `jb-1m`, `jb-10m`) matching the
official `tree-db/JSONBench` Q1–Q5 suite:

- **Engines:** `treedb` (lossless `document_format="json"` + declared columnar paths, forced column scan), `treedb:agg_meta` (same lossless JSON with `aggregate_metadata`), `duckdb` (persistent `CREATE TABLE bluesky (j JSON)`), `duckdb:json_view` (ephemeral NDJSON scan), `polars` (lazy `scan_ndjson`), and `sqlite` (`WAL/FULL` + `json_extract`, recommended up to `jb-1m`).
- **Stages:** Stage 1 NDJSON ingest (`COPY ... FORMAT jsonl` on TreeDB), Stage 2 compaction & disk (`WAL-excl` vs `total`), Stage 3A `Q1`–`Q5` warm median latency with canonical SHA-256 parity against DuckDB (UTC), Stage 3B projected Arrow extract (`did, time_us, kind, event, operation`, full on `jb-synthetic`/`jb-1m` and 1M rows on `jb-10m`), and Stage 4B mixed JSON OLTP (`1k` lookups + `1k` durable single-row JSON inserts).

```sh
# Synthetic smoke run without the optional treedb-embedded wheel
.venv/bin/python -E -s benchmarks/python_embedded/jsonbench_runner.py \
  --tier jb-synthetic \
  --engines duckdb,duckdb:json_view,polars,sqlite \
  --stages 1,2,3a,3b,4b \
  --tries 3 \
  --out ./out_jsonbench_synth

# Full run including treedb / treedb:agg_meta (requires installing the treedb-embedded wheel first)
.venv/bin/python -E -s benchmarks/python_embedded/jsonbench_runner.py \
  --tier jb-1m \
  --source-gz-dir /path/to/bluesky_gz \
  --data-dir /path/to/data \
  --engines treedb,treedb:agg_meta,duckdb,duckdb:json_view,polars,sqlite \
  --stages 1,2,3a,3b,4b \
  --tries 3 \
  --out ./out_jsonbench_1m
```
