# TreeDB Embedded Python Benchmark Report (`cb-1m`)

- **Generated:** `2026-12-23T05:20:52.301906+00:00`
- **Tier:** `cb-1m`
- **Retained evidence eligible:** `True`
- **Parity status:** `passed` (compared queries: `86`)
- **Parity OK:** `True`
- **Repos / SHAs:** `treedb_bench=0720d987a6615ad368f5dca6dd4e8013c8333c7a`
- **Hardware:** `linux/x86_64`, `10` CPUs (`Intel(R) Core(TM) Ultra 5 225F`), RAM `30.4 GiB`, storage `nvme`, swap `8.0 GiB`, Python `3.14.4`

## Stage 1 — Parquet Load & On-Disk Size

| Engine | Version | Durability | Cache | Status | Load (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| `duckdb` | `2.0.1` | `strict_durable` | `warm_only_no_root` | `ok` | 3.0976s | 144.8 MiB | 144.8 MiB | 1.7 GiB |
| `polars` | `2.2.0` | `ephemeral` | `warm_only_no_root` | `ok` | 0.0001s | 281 B | 281 B | 62.2 MiB |
| `treedb` | `v0.1.24` | `strict_durable` | `warm_only_no_root` | `ok` | 1.7587s | 81.3 MiB | 85.3 MiB | 2.5 GiB |

## Stage 2 — Compaction / Checkpoint

| Engine | Durability | Status | Compact (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| `duckdb` | `strict_durable` | `ok` | n/a | 144.8 MiB | 144.8 MiB | 80.0 MiB |
| `polars` | `ephemeral` | `ok` | n/a | 280 B | 280 B | 62.1 MiB |
| `treedb` | `strict_durable` | `ok` | 1.2317s | 78.6 MiB | 82.6 MiB | 2.9 GiB |

## Stage 3A — Analytical Queries (ClickBench)

| Engine | Durability | Reopen | Cache | Status | Query Total (s) | Queries OK | Peak RSS | Memory Limit / Swap |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `ok` | 0.2499s | 43/43 | 444.0 MiB | none |
| `polars` | `ephemeral` | `in_memory` | `warm_only_no_root` | `ok` | 1.1687s | 43/43 | 524.1 MiB | none |
| `treedb` | `strict_durable` | `read_only_v1` | `warm_only_no_root` | `ok` | 0.1709s | 43/43 | 1.1 GiB | none |

### Query Totals (`all43`) & Delta vs DuckDB

| Engine | Scope | Sum (s) | OK | Memory Limit / Swap | Q22 (s / Δ vs DuckDB) | Worst-5 Δ vs DuckDB |
| --- | --- | ---: | ---: | --- | --- | --- |
| `duckdb` | `all43` | 0.2499s | 43/43 | none | 0.0078s | n/a |
| `polars` | `all43` | 1.1687s | 43/43 | none | 0.0157s (+0.0079s) | Q42 (+0.1397s), Q18 (+0.1353s), Q39 (+0.0867s), Q37 (+0.0855s), Q40 (+0.0820s) |
| `treedb` | `all43` | 0.1709s | 43/43 | none | 0.0047s (-0.0031s) | Q18 (+0.0156s), Q41 (+0.0071s), Q42 (+0.0056s), Q40 (+0.0041s), Q37 (+0.0028s) |

## Stage 3B — Projected Extract

| Engine | Reopen | Status | Extract (s) | Rows | Mode | Peak RSS | Notes |
| --- | --- | --- | ---: | ---: | --- | ---: | --- |
| `duckdb` | `warm_reopen` | `ok` | 0.0180s | 1000000 | `arrow` | 304.1 MiB |  |
| `polars` | `in_memory` | `ok` | 0.0214s | 1000000 | `polars_dataframe` | 265.7 MiB |  |
| `treedb` | `read_only_v1` | `ok` | 0.0894s | 1000000 | `arrow_c_stream` | 502.2 MiB | arrow_c_stream |

## Stage 4A — Secondary Configurations

_No results recorded for this stage in this run._

## Stage 4B — Mixed OLTP (hits_oltp)

| Engine | Durability | Status | Lookup (s) | Insert (s) | Peak RSS | Notes |
| --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `ok` | 0.2546s | 0.8880s | 128.0 MiB |  |
| `polars` | `ephemeral` | `skipped_unsupported` | n/a | n/a | 62.3 MiB | Polars does not support durable single-row OLTP writes |
| `treedb` | `strict_durable` | `ok` | 0.0206s | 0.1745s | 190.2 MiB |  |

## Stage 4C — Go-Native Control (cmd/clickbench_treedb)

| Engine | Durability | Reopen | Cache | Status | Query Total (s) | Queries OK | Peak RSS | Memory Limit / Swap |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `skipped_unsupported` | n/a | 0/0 | 34.0 MiB | none |
| `polars` | `ephemeral` | `in_memory` | `warm_only_no_root` | `skipped_unsupported` | n/a | 0/0 | 34.3 MiB | none |
| `treedb_go_control` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `ok` | 0.1466s | 43/43 | n/a | none |

## Caveats & Methodology Notes

- Durability labels: strict_durable (WAL+fsync), relaxed_sync, disable_wal, and ephemeral (read-only Parquet scan) are reported explicitly per row.
- TSV vs Parquet (Stage 4C): cmd/clickbench_treedb is TSV-only, so Stage 4C always runs with -skip-load against the compacted Stage 2 DB directory (Stage 1 Parquet load is skipped_unsupported on go_control).
- Reopen mode (TreeDB C ABI): prefers read_only_v1 (read_only=True) when supported by the installed wheel, falling back to writable_v1 on older TDB_CABI_V1 wheels where read_only=true is KV-only (recorded in metadata.adapter_reopen_mode).
- Stage 3B extract mode: prefers zero-copy arrow_c_stream via execute_arrow(), falling back to execute_columns() and fetchall() on older wheels; uses native DatabaseTypeName() when populated or explicit ClickBench schema casting otherwise.
- OFFSET tie-sensitivity: queries using LIMIT ... OFFSET ... without full tie-breaking (Q08, Q09, Q17, Q23, Q38-Q41) may differ across engines when equal-count ties occur.
- Cache state: warm_only_no_root indicates Linux /proc/sys/vm/drop_caches was unavailable or denied without root.
- [tie-sensitive] Parity mismatch for treedb query Q17: raw rows differ beyond tolerance (expected duckdb=45207b425f85517c89f91e6ef5d38c3bf1d2f750d26c781cda4f4795cb7cff86 rows=10, got treedb=78391b3cdb68dd3599b513085ca66b2315a78fe1946c8011af3f5980aed9d612 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q22: raw rows differ beyond tolerance (expected duckdb=37c82c802d9d88351050999fb01dbdfd0e14c7234f6563d8bb716b906a329bd8 rows=10, got treedb=8bbda28c6bb6d9ba16d9050311fe7e29cb9d65386360274cc6bbc64440febdcd rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q30: raw rows differ beyond tolerance (expected duckdb=a6057461650334d128a9bd1e30a07207c9117609a809b421535449647bf28394 rows=10, got treedb=b30d1b6f6aae23dba8ce61e4b3c8533ff12575cee99ec6d192375dcbd9f4e1ea rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q31: raw rows differ beyond tolerance (expected duckdb=ea9b51492529d694981cf4038a409a089a125481bb5398a73397d10d65b24cba rows=10, got treedb=592c1acc3e694b634ba1e35b407e6f879a8fcd149526348ba16496e844bb91a4 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q32: raw rows differ beyond tolerance (expected duckdb=024e8f03b2049da3ac325c010ca63a19754932306b76d28c4bd09e102dedd131 rows=10, got treedb=07870653b491fca02a00c58885e48df05d70b7d51b66035b3df9f5ea7ed23b84 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q38: raw rows differ beyond tolerance (expected duckdb=c4dac2d4fb23492b8c80b094f054e3eb61f22599d27532492a4ef767acf3d4bd rows=10, got treedb=f68bf0afa28008c416a7cf01800bcafe3c1252bd472ba8db28c14bc61952b399 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q39: raw rows differ beyond tolerance (expected duckdb=9332ed3f01c128e1d11dd7659ea0530ddf23365dabf58805ea09f4b70e39e10d rows=10, got treedb=66b00a39445d0326ab95e662c1c8b4e64ee1c60c4a53e307f965fb6efad1e742 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q40: raw rows differ beyond tolerance (expected duckdb=4a146b70a35972d344f249733a5345e576ecee4c3f3b7193a85160e8c0dae28c rows=10, got treedb=50950b7d40acdc494091689dfcb53de5baf963c22f72f9a74eca5830c2e78139 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q11: raw rows differ beyond tolerance (expected duckdb=ebbafc7602d2415fdd8eba28d0673c8cb2707d6b95d40d4eeedc53b5301d44f6 rows=10, got polars=3ec1d295eef64d828a81db2a04d47f59ce3691464aa70df6729e49cc0323dad2 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q17: raw rows differ beyond tolerance (expected duckdb=45207b425f85517c89f91e6ef5d38c3bf1d2f750d26c781cda4f4795cb7cff86 rows=10, got polars=048a7740a984beaa5c46ceda57b83dad6c308a60502a04002fcff784915730aa rows=10)
- [tie-sensitive] Parity mismatch for polars query Q18: raw rows differ beyond tolerance (expected duckdb=ce2fe0a6809c6ff668a4a2a027763cb13721376c5fc7e24d04f075a4cc15a9e5 rows=10, got polars=0059f9d473818d9023214e78740a44a729af8b46d082500fea75de99306dd65b rows=10)
- [tie-sensitive] Parity mismatch for polars query Q22: raw rows differ beyond tolerance (expected duckdb=37c82c802d9d88351050999fb01dbdfd0e14c7234f6563d8bb716b906a329bd8 rows=10, got polars=a16409d2b9de43c0910618bc359f3a40707b4279a380fc886e2622fcdd12432f rows=10)
- [tie-sensitive] Parity mismatch for polars query Q24: raw rows differ beyond tolerance (expected duckdb=e2b95d9c681137fa6f72cc406c10a49125cc0ac7fede92c259846acfc09d6c77 rows=10, got polars=9c955720a2a7209e8c9311c62dd929a7a27612107dd20df1ef4af7df71b87ff0 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q30: raw rows differ beyond tolerance (expected duckdb=a6057461650334d128a9bd1e30a07207c9117609a809b421535449647bf28394 rows=10, got polars=33d351a6720586599495f8da236d7baaf08aa2259fd033dfd48522e87f1a1386 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q31: raw rows differ beyond tolerance (expected duckdb=ea9b51492529d694981cf4038a409a089a125481bb5398a73397d10d65b24cba rows=10, got polars=d30d6a468b1a5925cf6fcc2fd787c1c63d0a2e3eef2c05f645b59c1e0236b8eb rows=10)
- [tie-sensitive] Parity mismatch for polars query Q32: raw rows differ beyond tolerance (expected duckdb=024e8f03b2049da3ac325c010ca63a19754932306b76d28c4bd09e102dedd131 rows=10, got polars=d06aa61d17d4e57275f247a2cc55389c0b7e4c22296b81058d672a3eae76853f rows=10)
- [tie-sensitive] Parity mismatch for polars query Q38: raw rows differ beyond tolerance (expected duckdb=c4dac2d4fb23492b8c80b094f054e3eb61f22599d27532492a4ef767acf3d4bd rows=10, got polars=d565d0a9803f125ad73529149bbb5400ad8ff64f2d051c2fd3d201d520bf2040 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q39: raw rows differ beyond tolerance (expected duckdb=9332ed3f01c128e1d11dd7659ea0530ddf23365dabf58805ea09f4b70e39e10d rows=10, got polars=90bf7e38b73d51ab06806b4d24d0a4146025bede791f665019c53ffad24d635a rows=10)
- [tie-sensitive] Parity mismatch for polars query Q40: raw rows differ beyond tolerance (expected duckdb=4a146b70a35972d344f249733a5345e576ecee4c3f3b7193a85160e8c0dae28c rows=10, got polars=93b8a16f11bf1b82c3b1283ccb4440b1df48802dd15a161bd5f3e850330e220e rows=10)
- Linux page-cache drop unavailable; cache_state recorded as warm_only_no_root.
- Stage 1 Parquet load is skipped_unsupported on go_control (cmd/clickbench_treedb is TSV-only; runs -skip-load on Stage 2 compacted DB dir).
- cmd/clickbench_treedb uses OptionsFor + OpenBackendWithCachedLeafLog; explicit TREEDB_COLUMN_BLOCK_CACHE_MB, GOMEMLIMIT, and -max-memory-gb align budgets with sizing='columnar' to isolate Python/C-ABI bridge overhead.
- cmd/clickbench_treedb reports row counts and timings without canonical result SHA-256 digests.

## Reproduction Commands

```sh
/home/mikers/a14-95/venv/bin/python3 -E -s benchmarks/python_embedded/runner.py --tier cb-1m --engines treedb,duckdb,polars --stages 1,2,3a,3b,4b,4c --queries all --tries 3 --drop-caches auto --parquet /home/mikers/pybench-b6/data/hits_cb-1m_iso.parquet --go-control-binary /home/mikers/pybench-b6/clickbench_treedb --out /home/mikers/a14-95/out/cb-1m-iso

/home/mikers/a14-95/venv/bin/python3 -E -s benchmarks/python_embedded/report.py --input /home/mikers/a14-95/out/cb-1m-iso --out /home/mikers/a14-95/out/cb-1m-iso
```
