# TreeDB Embedded Python Benchmark Report (`cb-1m`)

- **Generated:** `2026-12-23T06:06:54.734987+00:00`
- **Tier:** `cb-1m`
- **Retained evidence eligible:** `False`
- **Parity status:** `passed` (compared queries: `86`)
- **Parity OK:** `True`
- **Repos / SHAs:** `treedb_bench=0720d987a6615ad368f5dca6dd4e8013c8333c7a`
- **Hardware:** `linux/x86_64`, `10` CPUs (`Intel(R) Core(TM) Ultra 5 225F`), RAM `30.4 GiB`, storage `nvme`, swap `8.0 GiB`, Python `3.14.4`

## Stage 1 — Parquet Load & On-Disk Size

| Engine | Version | Durability | Cache | Status | Load (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| `duckdb` | `2.0.1` | `strict_durable` | `warm_only_no_root` | `ok` | 2.8520s | 138.3 MiB | 138.3 MiB | 1.5 GiB |
| `polars` | `2.2.0` | `ephemeral` | `warm_only_no_root` | `ok` | 0.0001s | 277 B | 277 B | 62.2 MiB |
| `treedb` | `v0.1.24` | `strict_durable` | `warm_only_no_root` | `ok` | 1.8399s | 81.3 MiB | 85.3 MiB | 2.7 GiB |

## Stage 2 — Compaction / Checkpoint

| Engine | Durability | Status | Compact (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| `duckdb` | `strict_durable` | `ok` | n/a | 138.3 MiB | 138.3 MiB | 80.0 MiB |
| `polars` | `ephemeral` | `ok` | n/a | 276 B | 276 B | 62.2 MiB |
| `treedb` | `strict_durable` | `ok` | 1.3028s | 78.9 MiB | 82.9 MiB | 3.0 GiB |

## Stage 3A — Analytical Queries (ClickBench)

| Engine | Durability | Reopen | Cache | Status | Query Total (s) | Queries OK | Peak RSS | Memory Limit / Swap |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `ok` | 0.2460s | 43/43 | 442.5 MiB | none |
| `polars` | `ephemeral` | `in_memory` | `warm_only_no_root` | `ok` | 0.3201s | 43/43 | 491.7 MiB | none |
| `treedb` | `strict_durable` | `read_only_v1` | `warm_only_no_root` | `ok` | 0.1684s | 43/43 | 1.0 GiB | none |

### Query Totals (`all43`) & Delta vs DuckDB

| Engine | Scope | Sum (s) | OK | Memory Limit / Swap | Q22 (s / Δ vs DuckDB) | Worst-5 Δ vs DuckDB |
| --- | --- | ---: | ---: | --- | --- | --- |
| `duckdb` | `all43` | 0.2460s | 43/43 | none | 0.0080s | n/a |
| `polars` | `all43` | 0.3201s | 43/43 | none | 0.0149s (+0.0069s) | Q33 (+0.0132s), Q34 (+0.0122s), Q18 (+0.0070s), Q22 (+0.0069s), Q39 (+0.0069s) |
| `treedb` | `all43` | 0.1684s | 43/43 | none | 0.0047s (-0.0033s) | Q18 (+0.0137s), Q40 (+0.0059s), Q41 (+0.0056s), Q37 (+0.0037s), Q42 (+0.0032s) |

## Stage 3B — Projected Extract

| Engine | Reopen | Status | Extract (s) | Rows | Mode | Peak RSS | Notes |
| --- | --- | --- | ---: | ---: | --- | ---: | --- |
| `duckdb` | `warm_reopen` | `ok` | 0.0189s | 1000000 | `arrow` | 306.1 MiB |  |
| `polars` | `in_memory` | `ok` | 0.0252s | 1000000 | `polars_dataframe` | 234.7 MiB |  |
| `treedb` | `read_only_v1` | `ok` | 0.0789s | 1000000 | `arrow_c_stream` | 500.0 MiB | arrow_c_stream |

## Stage 4A — Secondary Configurations

_No results recorded for this stage in this run._

## Stage 4B — Mixed OLTP (hits_oltp)

| Engine | Durability | Status | Lookup (s) | Insert (s) | Peak RSS | Notes |
| --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `ok` | 0.2531s | 0.8957s | 128.2 MiB |  |
| `polars` | `ephemeral` | `skipped_unsupported` | n/a | n/a | 62.2 MiB | Polars does not support durable single-row OLTP writes |
| `treedb` | `strict_durable` | `ok` | 0.0195s | 0.1756s | 192.6 MiB |  |

## Stage 4C — Go-Native Control (cmd/clickbench_treedb)

| Engine | Durability | Reopen | Cache | Status | Query Total (s) | Queries OK | Peak RSS | Memory Limit / Swap |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `skipped_unsupported` | n/a | 0/0 | 34.2 MiB | none |
| `polars` | `ephemeral` | `in_memory` | `warm_only_no_root` | `skipped_unsupported` | n/a | 0/0 | 34.4 MiB | none |
| `treedb_go_control` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `error` | 0.0005s | 1/43 | n/a | none |

## Caveats & Methodology Notes

- Durability labels: strict_durable (WAL+fsync), relaxed_sync, disable_wal, and ephemeral (read-only Parquet scan) are reported explicitly per row.
- TSV vs Parquet (Stage 4C): cmd/clickbench_treedb is TSV-only, so Stage 4C always runs with -skip-load against the compacted Stage 2 DB directory (Stage 1 Parquet load is skipped_unsupported on go_control).
- Reopen mode (TreeDB C ABI): prefers read_only_v1 (read_only=True) when supported by the installed wheel, falling back to writable_v1 on older TDB_CABI_V1 wheels where read_only=true is KV-only (recorded in metadata.adapter_reopen_mode).
- Stage 3B extract mode: prefers zero-copy arrow_c_stream via execute_arrow(), falling back to execute_columns() and fetchall() on older wheels; uses native DatabaseTypeName() when populated or explicit ClickBench schema casting otherwise.
- OFFSET tie-sensitivity: queries using LIMIT ... OFFSET ... without full tie-breaking (Q08, Q09, Q17, Q23, Q38-Q41) may differ across engines when equal-count ties occur.
- Cache state: warm_only_no_root indicates Linux /proc/sys/vm/drop_caches was unavailable or denied without root.
- [tie-sensitive] Parity mismatch for treedb query Q17: raw rows differ beyond tolerance (expected duckdb=6e75f4487561aea90c7b3bdbaa8262822f763d216f60fbd6f9c8f393184c47bc rows=10, got treedb=bcd77536789ae41b96f193f27b0883072ba0895c7df141ab82062346fc736fa4 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q18: raw rows differ beyond tolerance (expected duckdb=706fd46f32b68a702dbe63edaea8603966e4b5c92b29fc08d42a09269d9ca38b rows=10, got treedb=ce2fe0a6809c6ff668a4a2a027763cb13721376c5fc7e24d04f075a4cc15a9e5 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q22: raw rows differ beyond tolerance (expected duckdb=a16409d2b9de43c0910618bc359f3a40707b4279a380fc886e2622fcdd12432f rows=10, got treedb=8bbda28c6bb6d9ba16d9050311fe7e29cb9d65386360274cc6bbc64440febdcd rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q23: raw rows differ beyond tolerance (expected duckdb=5149192f1910d5e38b16510d80eabad062de6823f362b8f2b0d558715fbbc84f rows=10, got treedb=af6ddd15943e6882982caf49825e2da18d5180a1a6e4123731dbc72e7d128d7d rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q30: raw rows differ beyond tolerance (expected duckdb=488771527ba50566207b0055ddf8ffcdf8c56794700eec29005fd023ddb673eb rows=10, got treedb=b30d1b6f6aae23dba8ce61e4b3c8533ff12575cee99ec6d192375dcbd9f4e1ea rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q31: raw rows differ beyond tolerance (expected duckdb=a59a831bf211b97d3d15920f5fd5a30c461688977be97b907fd4ee6f95fea174 rows=10, got treedb=2860068db18f4895f255a06aa1b430ab9ff79351b84e1c729b7f9e451b2c712c rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q32: raw rows differ beyond tolerance (expected duckdb=7f4add3bb0ad7ef31d9252cc7053928b088dc68cd463d2bec05ee44fc6621e15 rows=10, got treedb=07870653b491fca02a00c58885e48df05d70b7d51b66035b3df9f5ea7ed23b84 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q38: raw rows differ beyond tolerance (expected duckdb=d977e330700f9cc394b67b1f14fcc80f4a47db075fbda9ed2ba32172f5e99256 rows=10, got treedb=104c8b80827368bba158df1ecadfaed8aa8f730d5b81d2ea91c7386fb8c56f66 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q39: raw rows differ beyond tolerance (expected duckdb=018bd446cfbe80810adb0f83f95843ccfbfc51f57f23a6fb52e1a28670b51bc1 rows=10, got treedb=ffb03d95ff196e77b141837b1865c48293627f3762d3b67ecab6a1612a5d3889 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q40: raw rows differ beyond tolerance (expected duckdb=187c4c6c774389208c153b8af33051daeca4f197e24b64855d26cf2aed9af2c2 rows=10, got treedb=50950b7d40acdc494091689dfcb53de5baf963c22f72f9a74eca5830c2e78139 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q17: raw rows differ beyond tolerance (expected duckdb=6e75f4487561aea90c7b3bdbaa8262822f763d216f60fbd6f9c8f393184c47bc rows=10, got polars=0581d8f300603464d173912b5125ce90285fff9ee94ae89a8224df74f6c09ebf rows=10)
- [tie-sensitive] Parity mismatch for polars query Q18: raw rows differ beyond tolerance (expected duckdb=706fd46f32b68a702dbe63edaea8603966e4b5c92b29fc08d42a09269d9ca38b rows=10, got polars=5eea648b0011ea7e5de0b1daf6142de154eff1982c42702e34e4ba6bb6b36687 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q22: raw rows differ beyond tolerance (expected duckdb=a16409d2b9de43c0910618bc359f3a40707b4279a380fc886e2622fcdd12432f rows=10, got polars=37c82c802d9d88351050999fb01dbdfd0e14c7234f6563d8bb716b906a329bd8 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q24: raw rows differ beyond tolerance (expected duckdb=e2b95d9c681137fa6f72cc406c10a49125cc0ac7fede92c259846acfc09d6c77 rows=10, got polars=9c955720a2a7209e8c9311c62dd929a7a27612107dd20df1ef4af7df71b87ff0 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q30: raw rows differ beyond tolerance (expected duckdb=488771527ba50566207b0055ddf8ffcdf8c56794700eec29005fd023ddb673eb rows=10, got polars=3ce742fc9e6c8f256f72ec6e91ab35e7b359e0e403bf9fd7f9921e8b0a31d767 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q31: raw rows differ beyond tolerance (expected duckdb=a59a831bf211b97d3d15920f5fd5a30c461688977be97b907fd4ee6f95fea174 rows=10, got polars=3a6de0e6b484c0b4630fe96e1dc6ed9cd648887b184eb40ee298f06f22811b39 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q32: raw rows differ beyond tolerance (expected duckdb=7f4add3bb0ad7ef31d9252cc7053928b088dc68cd463d2bec05ee44fc6621e15 rows=10, got polars=ec2b12663eb92e5e38f9cdb047373e8ad13f7a93cb7d05551cf4b3909d3db394 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q38: raw rows differ beyond tolerance (expected duckdb=d977e330700f9cc394b67b1f14fcc80f4a47db075fbda9ed2ba32172f5e99256 rows=10, got polars=486084153d1180a5f9764602335061dfc99b41690ec31a0a7eabf247fa208ae5 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q39: raw rows differ beyond tolerance (expected duckdb=018bd446cfbe80810adb0f83f95843ccfbfc51f57f23a6fb52e1a28670b51bc1 rows=10, got polars=27faac8142b57ef9ff45d0346b42870b07f78af896173a2cabefde1183c170c5 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q40: raw rows differ beyond tolerance (expected duckdb=187c4c6c774389208c153b8af33051daeca4f197e24b64855d26cf2aed9af2c2 rows=10, got polars=e1d9d9ff0c9c54dcbc91766c4d92317833dbf3411aa756fb702e298800c45b18 rows=10)
- Linux page-cache drop unavailable; cache_state recorded as warm_only_no_root.
- Stage 1 Parquet load is skipped_unsupported on go_control (cmd/clickbench_treedb is TSV-only; runs -skip-load on Stage 2 compacted DB dir).
- cmd/clickbench_treedb uses OptionsFor + OpenBackendWithCachedLeafLog; explicit TREEDB_COLUMN_BLOCK_CACHE_MB, GOMEMLIMIT, and -max-memory-gb align budgets with sizing='columnar' to isolate Python/C-ABI bridge overhead.
- cmd/clickbench_treedb reports row counts and timings without canonical result SHA-256 digests.

## Reproduction Commands

```sh
/home/mikers/a14-95b/venv/bin/python3 -E -s benchmarks/python_embedded/runner.py --tier cb-1m --engines treedb,duckdb,polars --stages 1,2,3a,3b,4b,4c --queries all --tries 3 --drop-caches auto --parquet /home/mikers/pybench-b6/data/hits_cb-1m.parquet --go-control-binary /home/mikers/pybench-b6/clickbench_treedb --out /home/mikers/a14-95b/out/cb-1m

/home/mikers/a14-95b/venv/bin/python3 -E -s benchmarks/python_embedded/report.py --input /home/mikers/a14-95b/out/cb-1m --out /home/mikers/a14-95b/out/cb-1m
```
