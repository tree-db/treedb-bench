# TreeDB Embedded Python Benchmark Report (`cb-1m`)

- **Generated:** `2026-12-26T06:51:54.134991+00:00`
- **Tier:** `cb-1m`
- **Retained evidence eligible:** `True`
- **Parity status:** `not_checked` (compared queries: `0`)
- **Parity OK:** `None`
- **Repos / SHAs:** `treedb_bench=e8e5d92d4d0f087542c1e1fa84dcae149fb9eb2f`
- **Hardware:** `linux/x86_64`, `10` CPUs (`Intel(R) Core(TM) Ultra 5 225F`), RAM `30.4 GiB`, storage `nvme`, swap `8.0 GiB`, Python `3.14.4`

- **Parity missing coverage:** `reference engine 'duckdb' absent`

## Stage 1 — Parquet Load & On-Disk Size

| Engine | Version | Durability | Cache | Status | Load (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| `sqlite` | `3.46.1` | `strict_durable` | `warm_only_no_root` | `ok` | 12.8627s | 615.6 MiB | 615.6 MiB | 538.0 MiB |

## Stage 2 — Compaction / Checkpoint

| Engine | Durability | Status | Compact (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| `sqlite` | `strict_durable` | `ok` | 1.4801s | 615.6 MiB | 615.6 MiB | 84.3 MiB |

## Stage 3A — Analytical Queries (ClickBench)

_No results recorded for this stage in this run._

## Stage 3B — Projected Extract

| Engine | Reopen | Status | Extract (s) | Rows | Mode | Peak RSS | Notes |
| --- | --- | --- | ---: | ---: | --- | ---: | --- |
| `sqlite` | `warm_reopen` | `ok` | 1.1051s | 1000000 | `fetchall` | 501.4 MiB |  |

## Stage 4A — Secondary Configurations

_No results recorded for this stage in this run._

## Stage 4B — Mixed OLTP (hits_oltp)

| Engine | Durability | Status | Lookup (s) | Insert (s) | Peak RSS | Notes |
| --- | --- | --- | ---: | ---: | ---: | --- |
| `sqlite` | `strict_durable` | `ok` | 0.0027s | 0.1955s | 80.6 MiB |  |

## Stage 4C — Go-Native Control (cmd/clickbench_treedb)

_No results recorded for this stage in this run._

## Caveats & Methodology Notes

- Durability labels: strict_durable (WAL+fsync), relaxed_sync, disable_wal, and ephemeral (read-only Parquet scan) are reported explicitly per row.
- TSV vs Parquet (Stage 4C): cmd/clickbench_treedb is TSV-only, so Stage 4C always runs with -skip-load against the compacted Stage 2 DB directory (Stage 1 Parquet load is skipped_unsupported on go_control).
- Reopen mode (TreeDB C ABI): prefers read_only_v1 (read_only=True) when supported by the installed wheel, falling back to writable_v1 on older TDB_CABI_V1 wheels where read_only=true is KV-only (recorded in metadata.adapter_reopen_mode).
- Stage 3B extract mode: prefers zero-copy arrow_c_stream via execute_arrow(), falling back to execute_columns() and fetchall() on older wheels; uses native DatabaseTypeName() when populated or explicit ClickBench schema casting otherwise.
- OFFSET tie-sensitivity: queries using LIMIT ... OFFSET ... without full tie-breaking (Q08, Q09, Q17, Q23, Q38-Q41) may differ across engines when equal-count ties occur.
- Cache state: warm_only_no_root indicates Linux /proc/sys/vm/drop_caches was unavailable or denied without root.
- Linux page-cache drop unavailable; cache_state recorded as warm_only_no_root.

## Reproduction Commands

```sh
/home/mikers/b9-v0125/venv/bin/python -E -s /home/mikers/b9-v0125/treedb-bench/benchmarks/python_embedded/runner.py --tier cb-1m --engines sqlite --stages 1,2,3b,4b --drop-caches auto --parquet /home/mikers/pybench-b6/data/hits_cb-1m.parquet --out /home/mikers/b9-v0125/out/host171_2026-12-26_cb-1m_sqlite

/home/mikers/b9-v0125/venv/bin/python -E -s benchmarks/python_embedded/report.py --input /home/mikers/b9-v0125/out/host171_2026-12-26_cb-1m_sqlite --out /home/mikers/b9-v0125/out/host171_2026-12-26_cb-1m_sqlite
```
