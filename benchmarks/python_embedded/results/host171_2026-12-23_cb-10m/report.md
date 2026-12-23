# TreeDB Embedded Python Benchmark Report (`cb-10m`)

- **Generated:** `2026-12-23T05:22:51.334247+00:00`
- **Tier:** `cb-10m`
- **Retained evidence eligible:** `True`
- **Parity status:** `passed` (compared queries: `43`)
- **Parity OK:** `True`
- **Repos / SHAs:** `treedb_bench=0720d987a6615ad368f5dca6dd4e8013c8333c7a`
- **Hardware:** `linux/x86_64`, `10` CPUs (`Intel(R) Core(TM) Ultra 5 225F`), RAM `30.4 GiB`, storage `nvme`, swap `8.0 GiB`, Python `3.14.4`

## Stage 1 — Parquet Load & On-Disk Size

| Engine | Version | Durability | Cache | Status | Load (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| `duckdb` | `2.0.1` | `strict_durable` | `warm_only_no_root` | `ok` | 12.8240s | 1.7 GiB | 1.7 GiB | 8.2 GiB |
| `polars` | `2.2.0` | `ephemeral` | `warm_only_no_root` | `ok` | 0.0020s | 284 B | 284 B | 58.4 MiB |

## Stage 2 — Compaction / Checkpoint

| Engine | Durability | Status | Compact (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| `duckdb` | `strict_durable` | `ok` | n/a | 1.7 GiB | 1.7 GiB | 76.4 MiB |
| `polars` | `ephemeral` | `ok` | n/a | 283 B | 283 B | 58.8 MiB |

## Stage 3A — Analytical Queries (ClickBench)

| Engine | Durability | Reopen | Cache | Status | Query Total (s) | Queries OK | Peak RSS | Memory Limit / Swap |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `ok` | 1.6799s | 43/43 | 2.6 GiB | none |
| `polars` | `ephemeral` | `in_memory` | `warm_only_no_root` | `ok` | 4.9315s | 43/43 | 2.5 GiB | none |

### Query Totals (`all43`) & Delta vs DuckDB

| Engine | Scope | Sum (s) | OK | Memory Limit / Swap | Q22 (s / Δ vs DuckDB) | Worst-5 Δ vs DuckDB |
| --- | --- | ---: | ---: | --- | --- | --- |
| `duckdb` | `all43` | 1.6799s | 43/43 | none | 0.0615s | n/a |
| `polars` | `all43` | 4.9315s | 43/43 | none | 0.1130s (+0.0515s) | Q18 (+0.3878s), Q39 (+0.3045s), Q37 (+0.2642s), Q42 (+0.2574s), Q41 (+0.2571s) |

## Stage 3B — Projected Extract

| Engine | Reopen | Status | Extract (s) | Rows | Mode | Peak RSS | Notes |
| --- | --- | --- | ---: | ---: | --- | ---: | --- |
| `duckdb` | `warm_reopen` | `ok` | 0.0731s | 1000000 | `arrow` | 553.6 MiB |  |
| `polars` | `in_memory` | `ok` | 0.0290s | 1000000 | `polars_dataframe` | 266.4 MiB |  |

## Stage 4A — Secondary Configurations

_No results recorded for this stage in this run._

## Stage 4B — Mixed OLTP (hits_oltp)

| Engine | Durability | Status | Lookup (s) | Insert (s) | Peak RSS | Notes |
| --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `ok` | 0.2576s | 0.8848s | 124.4 MiB |  |
| `polars` | `ephemeral` | `skipped_unsupported` | n/a | n/a | 59.3 MiB | Polars does not support durable single-row OLTP writes |

## Stage 4C — Go-Native Control (cmd/clickbench_treedb)

_No results recorded for this stage in this run._

## Caveats & Methodology Notes

- Durability labels: strict_durable (WAL+fsync), relaxed_sync, disable_wal, and ephemeral (read-only Parquet scan) are reported explicitly per row.
- TSV vs Parquet (Stage 4C): cmd/clickbench_treedb is TSV-only, so Stage 4C always runs with -skip-load against the compacted Stage 2 DB directory (Stage 1 Parquet load is skipped_unsupported on go_control).
- Reopen mode (TreeDB C ABI): prefers read_only_v1 (read_only=True) when supported by the installed wheel, falling back to writable_v1 on older TDB_CABI_V1 wheels where read_only=true is KV-only (recorded in metadata.adapter_reopen_mode).
- Stage 3B extract mode: prefers zero-copy arrow_c_stream via execute_arrow(), falling back to execute_columns() and fetchall() on older wheels; uses native DatabaseTypeName() when populated or explicit ClickBench schema casting otherwise.
- OFFSET tie-sensitivity: queries using LIMIT ... OFFSET ... without full tie-breaking (Q08, Q09, Q17, Q23, Q38-Q41) may differ across engines when equal-count ties occur.
- Cache state: warm_only_no_root indicates Linux /proc/sys/vm/drop_caches was unavailable or denied without root.
- [tie-sensitive] Parity mismatch for polars query Q17: raw rows differ beyond tolerance (expected duckdb=cb9bf78cd8cc1bdf13780f9a8bee12f822749b16263cb392d9b98162c39cb87c rows=10, got polars=33879aa790d3dc7d2715ce5c099e4801cefd61b0a0590ab442bfbdb29e5e950e rows=10)
- [tie-sensitive] Parity mismatch for polars query Q21: raw rows differ beyond tolerance (expected duckdb=2d5cb6895b02b30b370041f258d477a16d70c910db427c8f3033d3354a8d0da4 rows=10, got polars=144f6941d7f84b8df546d37ccb4bb27dbd0238965cee54339c9f3fda5811c880 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q31: raw rows differ beyond tolerance (expected duckdb=7bd580345a389f289c845982f524f22692674acc207b2e2d3de41ccba35718d5 rows=10, got polars=63239bfaca4ea2aaf03e5aa109c4e299342858e36232f6b9a3085f5f1f6e0660 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q32: raw rows differ beyond tolerance (expected duckdb=a069d985de0a918990448f35c58a2089afd99391e93f0aabdcd5a667ffd32245 rows=10, got polars=76116d87380561a58be11e20acc199fecdb074c8bcd7323865cd0778239e1344 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q38: raw rows differ beyond tolerance (expected duckdb=879786a30849b39a66ec77c4d8150f335b7f3924758186268a3108e0b9076ce8 rows=10, got polars=110ae3eb90ff3d7ce8eaec1b5e37b7a390b754804a8c23ca203ec82f92956ef8 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q39: raw rows differ beyond tolerance (expected duckdb=a4d792ffa2c94c0fb87889026ba75d297cec81fcba45dbbd29cce5b742f6837a rows=10, got polars=b31590319c1f0a418c8df56803344183f029c6d8a4846272b9b3c0d430f7dcec rows=10)
- [tie-sensitive] Parity mismatch for polars query Q40: raw rows differ beyond tolerance (expected duckdb=3dc17fc5c6fd6cb0966495276c9e05721fef5256244bba8be082f19ad8d06069 rows=10, got polars=f22c38eacb8335b7870e8ca9ba0734343d22de50cd4f77ad790c86d0fdcf9ccc rows=10)
- Linux page-cache drop unavailable; cache_state recorded as warm_only_no_root.

## Reproduction Commands

```sh
/home/mikers/a14-95/venv/bin/python3 -E -s benchmarks/python_embedded/runner.py --tier cb-10m --engines duckdb,polars --stages 1,2,3a,3b,4b --queries all --tries 3 --drop-caches auto --parquet /home/mikers/pybench-b6/data/hits_cb-10m_iso.parquet --out /home/mikers/a14-95/out/cb-10m-iso-comparators

/home/mikers/a14-95/venv/bin/python3 -E -s benchmarks/python_embedded/report.py --input /home/mikers/a14-95/out/cb-10m-iso-comparators --out /home/mikers/a14-95/out/cb-10m-iso-comparators
```
