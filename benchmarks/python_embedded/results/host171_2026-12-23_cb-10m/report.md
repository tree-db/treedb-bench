# TreeDB Embedded Python Benchmark Report (`cb-10m`)

- **Generated:** `2026-12-23T06:08:21.756770+00:00`
- **Tier:** `cb-10m`
- **Retained evidence eligible:** `True`
- **Parity status:** `passed` (compared queries: `86`)
- **Parity OK:** `True`
- **Repos / SHAs:** `treedb_bench=0720d987a6615ad368f5dca6dd4e8013c8333c7a`
- **Hardware:** `linux/x86_64`, `10` CPUs (`Intel(R) Core(TM) Ultra 5 225F`), RAM `30.4 GiB`, storage `nvme`, swap `8.0 GiB`, Python `3.14.4`

## Stage 1 — Parquet Load & On-Disk Size

| Engine | Version | Durability | Cache | Status | Load (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| `duckdb` | `2.0.1` | `strict_durable` | `warm_only_no_root` | `ok` | 9.5381s | 1.7 GiB | 1.7 GiB | 8.3 GiB |
| `polars` | `2.2.0` | `ephemeral` | `warm_only_no_root` | `ok` | 0.0001s | 280 B | 280 B | 62.2 MiB |
| `treedb` | `v0.1.24` | `strict_durable` | `warm_only_no_root` | `ok` | 15.1518s | 977.4 MiB | 981.4 MiB | 4.3 GiB |

## Stage 2 — Compaction / Checkpoint

| Engine | Durability | Status | Compact (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| `duckdb` | `strict_durable` | `ok` | n/a | 1.7 GiB | 1.7 GiB | 80.4 MiB |
| `polars` | `ephemeral` | `ok` | n/a | 279 B | 279 B | 62.3 MiB |
| `treedb` | `strict_durable` | `ok` | 9.8478s | 1.0 GiB | 1.0 GiB | 5.1 GiB |

## Stage 3A — Analytical Queries (ClickBench)

| Engine | Durability | Reopen | Cache | Status | Query Total (s) | Queries OK | Peak RSS | Memory Limit / Swap |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `ok` | 1.6611s | 43/43 | 2.5 GiB | none |
| `polars` | `ephemeral` | `in_memory` | `warm_only_no_root` | `ok` | 2.4229s | 43/43 | 2.2 GiB | none |
| `treedb` | `strict_durable` | `read_only_v1` | `warm_only_no_root` | `ok` | 0.6913s | 43/43 | 5.1 GiB | none |

### Query Totals (`all43`) & Delta vs DuckDB

| Engine | Scope | Sum (s) | OK | Memory Limit / Swap | Q22 (s / Δ vs DuckDB) | Worst-5 Δ vs DuckDB |
| --- | --- | ---: | ---: | --- | --- | --- |
| `duckdb` | `all43` | 1.6611s | 43/43 | none | 0.0595s | n/a |
| `polars` | `all43` | 2.4229s | 43/43 | none | 0.1168s (+0.0573s) | Q33 (+0.1389s), Q34 (+0.1193s), Q18 (+0.0939s), Q16 (+0.0604s), Q17 (+0.0578s) |
| `treedb` | `all43` | 0.6913s | 43/43 | none | 0.1380s (+0.0785s) | Q22 (+0.0785s), Q41 (+0.0071s), Q37 (+0.0031s), Q40 (+0.0027s), Q42 (+0.0023s) |

## Stage 3B — Projected Extract

| Engine | Reopen | Status | Extract (s) | Rows | Mode | Peak RSS | Notes |
| --- | --- | --- | ---: | ---: | --- | ---: | --- |
| `duckdb` | `warm_reopen` | `ok` | 0.0680s | 1000000 | `arrow` | 554.1 MiB |  |
| `polars` | `in_memory` | `ok` | 0.0261s | 1000000 | `polars_dataframe` | 239.9 MiB |  |
| `treedb` | `read_only_v1` | `ok` | 0.1923s | 1000000 | `arrow_c_stream` | 469.0 MiB | arrow_c_stream |

## Stage 4A — Secondary Configurations

_No results recorded for this stage in this run._

## Stage 4B — Mixed OLTP (hits_oltp)

| Engine | Durability | Status | Lookup (s) | Insert (s) | Peak RSS | Notes |
| --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `ok` | 0.2567s | 0.8915s | 127.0 MiB |  |
| `polars` | `ephemeral` | `skipped_unsupported` | n/a | n/a | 62.5 MiB | Polars does not support durable single-row OLTP writes |
| `treedb` | `strict_durable` | `ok` | 0.0203s | 0.1820s | 198.1 MiB |  |

## Stage 4C — Go-Native Control (cmd/clickbench_treedb)

_No results recorded for this stage in this run._

## Caveats & Methodology Notes

- Durability labels: strict_durable (WAL+fsync), relaxed_sync, disable_wal, and ephemeral (read-only Parquet scan) are reported explicitly per row.
- TSV vs Parquet (Stage 4C): cmd/clickbench_treedb is TSV-only, so Stage 4C always runs with -skip-load against the compacted Stage 2 DB directory (Stage 1 Parquet load is skipped_unsupported on go_control).
- Reopen mode (TreeDB C ABI): prefers read_only_v1 (read_only=True) when supported by the installed wheel, falling back to writable_v1 on older TDB_CABI_V1 wheels where read_only=true is KV-only (recorded in metadata.adapter_reopen_mode).
- Stage 3B extract mode: prefers zero-copy arrow_c_stream via execute_arrow(), falling back to execute_columns() and fetchall() on older wheels; uses native DatabaseTypeName() when populated or explicit ClickBench schema casting otherwise.
- OFFSET tie-sensitivity: queries using LIMIT ... OFFSET ... without full tie-breaking (Q08, Q09, Q17, Q23, Q38-Q41) may differ across engines when equal-count ties occur.
- Cache state: warm_only_no_root indicates Linux /proc/sys/vm/drop_caches was unavailable or denied without root.
- [tie-sensitive] Parity mismatch for treedb query Q17: raw rows differ beyond tolerance (expected duckdb=afb471bfe73bfbdf71684a4ee955f196e027db7e7f04a9a40b2b3c298cdece84 rows=10, got treedb=d630ba5e56d0ef57ba01f26aac7ee22d37361e36d838348ff0c2dd8045298468 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q21: raw rows differ beyond tolerance (expected duckdb=d8ae2602192c5002b7bbbc1c4b762ef5347630839fd1205caa2fa2f24550cd10 rows=10, got treedb=a736a5236e6bd4c5e06e91ea2cd500ede7d30ae8330512142e46ca70248cf73e rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q23: raw rows differ beyond tolerance (expected duckdb=824e51d70cb61423f4511897661a5b87d99cac499fd16d95d23f1ae5d3af6869 rows=10, got treedb=988258258e4d2cd66aba647293b13ac08d5ec8b550a244dc6e4f4e2d7eada0ba rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q31: raw rows differ beyond tolerance (expected duckdb=fe2c58b973692a169d6ccef3af9b2f1e99c32270391da32f71abd2c0457a2d3b rows=10, got treedb=cb97bea0682abf04759e55768c7de1761b936e07fe9a827eea99cf8db8cbe198 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q32: raw rows differ beyond tolerance (expected duckdb=f5698b79601318c335c184c7e88d591b99fa1d03f71193ad77fae6f6bbfcae98 rows=10, got treedb=cb9ae3db9f9ac68a780798c198f13c4610ec291d4c44f88f8373a5055f4fa9b6 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q38: raw rows differ beyond tolerance (expected duckdb=d2b8576402694de09aeb367c6667d3a76f0a79962d0e2102781a53826a233853 rows=10, got treedb=1b89a359427af7e763af16ae854d7cacb278822ce08099aa284f56c08e4d1d3c rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q39: raw rows differ beyond tolerance (expected duckdb=fa10703dbe65b99a759423b7392911b7bfbec03054d9986fe1602d2de212850d rows=10, got treedb=21b59b1c9935dd1fc19976b23d9c55d250894d105bd23a0fa781811e09088063 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q40: raw rows differ beyond tolerance (expected duckdb=c5d7df01e3fbeac2ba7e788f246c5a69531071d84d523c715a1295871aac1dd5 rows=10, got treedb=a478309a2770f0efb4fcb2808ee96cd738c9960e8c831a02433a1dd65404f555 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q17: raw rows differ beyond tolerance (expected duckdb=afb471bfe73bfbdf71684a4ee955f196e027db7e7f04a9a40b2b3c298cdece84 rows=10, got polars=0064aa58a3ba4da44dab99d2ed9c7118edc85ed24f135f0f93746291012e12d9 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q21: raw rows differ beyond tolerance (expected duckdb=d8ae2602192c5002b7bbbc1c4b762ef5347630839fd1205caa2fa2f24550cd10 rows=10, got polars=1fef6943a6885365c5b7f246a9a4fb279ec328432a71c227371e05104049cd32 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q31: raw rows differ beyond tolerance (expected duckdb=fe2c58b973692a169d6ccef3af9b2f1e99c32270391da32f71abd2c0457a2d3b rows=10, got polars=de27384b9427c80dae7b1cbb6415cab63089af7e5eafa65a811ee3a7a0b3cf5c rows=10)
- [tie-sensitive] Parity mismatch for polars query Q32: raw rows differ beyond tolerance (expected duckdb=f5698b79601318c335c184c7e88d591b99fa1d03f71193ad77fae6f6bbfcae98 rows=10, got polars=16cb0bc2eb33c5d45efcde19f62c1f3157b6f6a4216428666458da042d4d0467 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q38: raw rows differ beyond tolerance (expected duckdb=d2b8576402694de09aeb367c6667d3a76f0a79962d0e2102781a53826a233853 rows=10, got polars=fe35191f5bbbdce1058608dea1231de9b39fa4ca600f59852caaa4fff58c91c6 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q39: raw rows differ beyond tolerance (expected duckdb=fa10703dbe65b99a759423b7392911b7bfbec03054d9986fe1602d2de212850d rows=10, got polars=8f89890c2d3bd414b13abfb3ada36c2bcd9e5a26bf04d54bf37cb1f8a41d2826 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q40: raw rows differ beyond tolerance (expected duckdb=c5d7df01e3fbeac2ba7e788f246c5a69531071d84d523c715a1295871aac1dd5 rows=10, got polars=3a4bf5d9e10bd998a30e19a3e696b2697535047af56f43f3d17654446aacf2f4 rows=10)
- Linux page-cache drop unavailable; cache_state recorded as warm_only_no_root.

## Reproduction Commands

```sh
/home/mikers/a14-95b/venv/bin/python3 -E -s benchmarks/python_embedded/runner.py --tier cb-10m --engines treedb,duckdb,polars --stages 1,2,3a,3b,4b --queries all --tries 3 --drop-caches auto --parquet /home/mikers/pybench-b6/data/hits_cb-10m.parquet --out /home/mikers/a14-95b/out/cb-10m

/home/mikers/a14-95b/venv/bin/python3 -E -s benchmarks/python_embedded/report.py --input /home/mikers/a14-95b/out/cb-10m --out /home/mikers/a14-95b/out/cb-10m
```
