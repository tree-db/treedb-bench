# TreeDB Embedded Python Benchmark Report (`cb-1m`)

- **Generated:** `2026-12-26T06:52:46.735312+00:00`
- **Tier:** `cb-1m`
- **Retained evidence eligible:** `True`
- **Parity status:** `passed` (compared queries: `129`)
- **Parity OK:** `True`
- **Repos / SHAs:** `treedb_bench=e8e5d92d4d0f087542c1e1fa84dcae149fb9eb2f`
- **Hardware:** `linux/x86_64`, `10` CPUs (`Intel(R) Core(TM) Ultra 5 225F`), RAM `30.4 GiB`, storage `nvme`, swap `8.0 GiB`, Python `3.14.4`

## Stage 1 — Parquet Load & On-Disk Size

| Engine | Version | Durability | Cache | Status | Load (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| `duckdb` | `2.0.1` | `strict_durable` | `warm_only_no_root` | `ok` | 2.9712s | 138.3 MiB | 138.3 MiB | 1.5 GiB |
| `duckdb:parquet_view` | `2.0.1` | `ephemeral` | `warm_only_no_root` | `ok` | 0.0169s | 277 B | 277 B | 87.7 MiB |
| `polars` | `2.2.0` | `ephemeral` | `warm_only_no_root` | `ok` | 0.0001s | 277 B | 277 B | 64.3 MiB |
| `treedb` | `v0.1.25` | `strict_durable` | `warm_only_no_root` | `ok` | 1.5661s | 84.5 MiB | 88.5 MiB | 2.2 GiB |

## Stage 2 — Compaction / Checkpoint

| Engine | Durability | Status | Compact (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| `duckdb` | `strict_durable` | `ok` | n/a | 138.3 MiB | 138.3 MiB | 83.5 MiB |
| `duckdb:parquet_view` | `ephemeral` | `ok` | n/a | 276 B | 276 B | 88.1 MiB |
| `polars` | `ephemeral` | `ok` | n/a | 276 B | 276 B | 64.5 MiB |
| `treedb` | `strict_durable` | `ok` | 1.3252s | 74.5 MiB | 78.5 MiB | 2.9 GiB |

## Stage 3A — Analytical Queries (ClickBench)

| Engine | Durability | Reopen | Cache | Status | Query Total (s) | Queries OK | Peak RSS | Memory Limit / Swap |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `ok` | 0.2489s | 43/43 | 445.8 MiB | none |
| `duckdb:parquet_view` | `ephemeral` | `in_memory` | `warm_only_no_root` | `ok` | 0.4319s | 43/43 | 410.8 MiB | none |
| `polars` | `ephemeral` | `in_memory` | `warm_only_no_root` | `ok` | 0.3203s | 43/43 | 487.5 MiB | none |
| `treedb` | `strict_durable` | `read_only_v1` | `warm_only_no_root` | `ok` | 0.1579s | 43/43 | 1.0 GiB | none |

### Query Totals (`all43`) & Delta vs DuckDB

| Engine | Scope | Sum (s) | OK | Memory Limit / Swap | Q22 (s / Δ vs DuckDB) | Worst-5 Δ vs DuckDB |
| --- | --- | ---: | ---: | --- | --- | --- |
| `duckdb` | `all43` | 0.2489s | 43/43 | none | 0.0081s | n/a |
| `duckdb:parquet_view` | `all43` | 0.4319s | 43/43 | none | 0.0216s (+0.0135s) | Q23 (+0.0179s), Q22 (+0.0135s), Q18 (+0.0103s), Q42 (+0.0068s), Q33 (+0.0060s) |
| `polars` | `all43` | 0.3203s | 43/43 | none | 0.0143s (+0.0062s) | Q33 (+0.0149s), Q34 (+0.0127s), Q39 (+0.0081s), Q22 (+0.0062s), Q29 (+0.0058s) |
| `treedb` | `all43` | 0.1579s | 43/43 | none | 0.0047s (-0.0033s) | Q41 (+0.0069s), Q42 (+0.0054s), Q40 (+0.0046s), Q30 (+0.0024s), Q38 (+0.0023s) |

## Stage 3B — Projected Extract

| Engine | Reopen | Status | Extract (s) | Rows | Mode | Peak RSS | Notes |
| --- | --- | --- | ---: | ---: | --- | ---: | --- |
| `duckdb` | `warm_reopen` | `ok` | 0.0188s | 1000000 | `arrow` | 311.8 MiB |  |
| `duckdb:parquet_view` | `in_memory` | `ok` | 0.0418s | 1000000 | `arrow` | 357.9 MiB |  |
| `polars` | `in_memory` | `ok` | 0.0184s | 1000000 | `polars_dataframe` | 232.2 MiB |  |
| `treedb` | `read_only_v1` | `ok` | 0.0836s | 1000000 | `arrow_c_stream` | 535.8 MiB | arrow_c_stream |

## Stage 4A — Secondary Configurations

_No results recorded for this stage in this run._

## Stage 4B — Mixed OLTP (hits_oltp)

| Engine | Durability | Status | Lookup (s) | Insert (s) | Peak RSS | Notes |
| --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `ok` | 0.2584s | 0.8929s | 131.2 MiB |  |
| `duckdb:parquet_view` | `ephemeral` | `skipped_unsupported` | n/a | n/a | 87.9 MiB | DuckDB parquet_view mode is in-memory and does not support durable OLTP writes |
| `polars` | `ephemeral` | `skipped_unsupported` | n/a | n/a | 64.4 MiB | Polars does not support durable single-row OLTP writes |
| `treedb` | `strict_durable` | `ok` | 0.0210s | 0.1999s | 187.0 MiB |  |

## Stage 4C — Go-Native Control (cmd/clickbench_treedb)

| Engine | Durability | Reopen | Cache | Status | Query Total (s) | Queries OK | Peak RSS | Memory Limit / Swap |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `skipped_unsupported` | n/a | 0/0 | 33.9 MiB | none |
| `duckdb:parquet_view` | `ephemeral` | `in_memory` | `warm_only_no_root` | `skipped_unsupported` | n/a | 0/0 | 34.0 MiB | none |
| `polars` | `ephemeral` | `in_memory` | `warm_only_no_root` | `skipped_unsupported` | n/a | 0/0 | 34.1 MiB | none |
| `treedb_go_control` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `ok` | 0.1543s | 43/43 | n/a | none |

## Caveats & Methodology Notes

- Durability labels: strict_durable (WAL+fsync), relaxed_sync, disable_wal, and ephemeral (read-only Parquet scan) are reported explicitly per row.
- TSV vs Parquet (Stage 4C): cmd/clickbench_treedb is TSV-only, so Stage 4C always runs with -skip-load against the compacted Stage 2 DB directory (Stage 1 Parquet load is skipped_unsupported on go_control).
- Reopen mode (TreeDB C ABI): prefers read_only_v1 (read_only=True) when supported by the installed wheel, falling back to writable_v1 on older TDB_CABI_V1 wheels where read_only=true is KV-only (recorded in metadata.adapter_reopen_mode).
- Stage 3B extract mode: prefers zero-copy arrow_c_stream via execute_arrow(), falling back to execute_columns() and fetchall() on older wheels; uses native DatabaseTypeName() when populated or explicit ClickBench schema casting otherwise.
- OFFSET tie-sensitivity: queries using LIMIT ... OFFSET ... without full tie-breaking (Q08, Q09, Q17, Q23, Q38-Q41) may differ across engines when equal-count ties occur.
- Cache state: warm_only_no_root indicates Linux /proc/sys/vm/drop_caches was unavailable or denied without root.
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q11: raw rows differ beyond tolerance (expected duckdb=66704e3c488158503ececa8d1c8471dcc13ab45642356ca624b022a0e82b836d rows=10, got duckdb:parquet_view=ebbafc7602d2415fdd8eba28d0673c8cb2707d6b95d40d4eeedc53b5301d44f6 rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q17: raw rows differ beyond tolerance (expected duckdb=a1aa8aebc93f6155737eeb0056507001a3cffcf105e8fdcc5be2f2ebb1b85b29 rows=10, got duckdb:parquet_view=476cf86e707fb0d795a9261fcf6ed0a9ec4356999715ee7f2f9c51066fd145cf rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q18: raw rows differ beyond tolerance (expected duckdb=ffc736685b3d1b01ee3470ad97fe2966d8a44aac87c46c4b66b62cc27620daad rows=10, got duckdb:parquet_view=f57d673b4050f1eef05eaddbc092a71ed41fb685b859a49327e6f049637cc3ac rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q22: raw rows differ beyond tolerance (expected duckdb=a16409d2b9de43c0910618bc359f3a40707b4279a380fc886e2622fcdd12432f rows=10, got duckdb:parquet_view=f624aa405212c61b7bd75e32bf7e2d5eddf3deb97ade90ab04ca517a5823fdd1 rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q24: raw rows differ beyond tolerance (expected duckdb=e2b95d9c681137fa6f72cc406c10a49125cc0ac7fede92c259846acfc09d6c77 rows=10, got duckdb:parquet_view=9c955720a2a7209e8c9311c62dd929a7a27612107dd20df1ef4af7df71b87ff0 rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q30: raw rows differ beyond tolerance (expected duckdb=488771527ba50566207b0055ddf8ffcdf8c56794700eec29005fd023ddb673eb rows=10, got duckdb:parquet_view=dd8662873edc607f819daff26ef3bd62fbf1cdf8bc2bb2f8bba037ace46de2bc rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q31: raw rows differ beyond tolerance (expected duckdb=a99fd4789a43ff45d5468e7c0f3edb6058d89953d31c64e7c661980a9974501f rows=10, got duckdb:parquet_view=ab16cfd42a4eeef52bdb15b89dcf3d8e81b3fcd1ae99bda44c6eb225c711e91d rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q32: raw rows differ beyond tolerance (expected duckdb=52f699fa8b79c82fba269dc322f6f0d0eb0612bf4c0585a497f2b77db701e527 rows=10, got duckdb:parquet_view=480118f883c87b4592960afbc9f3684cefc85593078d032a2cde38649299c658 rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q38: raw rows differ beyond tolerance (expected duckdb=53e30d08d0d0daf254957836b4bd59a7eeedc218425e84cf9ac83cb255eeb0d8 rows=10, got duckdb:parquet_view=807ed3ccbc39b69d0b21758e8f1fa30f3d4e108ac67c4cc74b442dcbcf6ec5e3 rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q39: raw rows differ beyond tolerance (expected duckdb=7d6214e66de4f12726b53fd2a152f524c85fbebf2a0e2d7d77cb32987b6410d8 rows=10, got duckdb:parquet_view=9c1e37c935b714f9901cd3e1298e3e1e854f087654dec62847c29832f5ad29d7 rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q40: raw rows differ beyond tolerance (expected duckdb=0c09a3b83955d33c53a906a9b8665f2ca496475c1738a1de36d4184ffcfe505b rows=10, got duckdb:parquet_view=525496aaf8f13fa9163e2a2de1adfa2eefd93a19b07ca282666ca133e155ba99 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q11: raw rows differ beyond tolerance (expected duckdb=66704e3c488158503ececa8d1c8471dcc13ab45642356ca624b022a0e82b836d rows=10, got polars=ebbafc7602d2415fdd8eba28d0673c8cb2707d6b95d40d4eeedc53b5301d44f6 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q17: raw rows differ beyond tolerance (expected duckdb=a1aa8aebc93f6155737eeb0056507001a3cffcf105e8fdcc5be2f2ebb1b85b29 rows=10, got polars=343fa00da60f5a27b3c1372bf7387f1845c44f002afe9cc00ce7a90fffbee7de rows=10)
- [tie-sensitive] Parity mismatch for polars query Q18: raw rows differ beyond tolerance (expected duckdb=ffc736685b3d1b01ee3470ad97fe2966d8a44aac87c46c4b66b62cc27620daad rows=10, got polars=aeb95087085eae68e4f0244bbc7c9cfae3eb549b6542c23855b183f8ee83fb41 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q24: raw rows differ beyond tolerance (expected duckdb=e2b95d9c681137fa6f72cc406c10a49125cc0ac7fede92c259846acfc09d6c77 rows=10, got polars=9c955720a2a7209e8c9311c62dd929a7a27612107dd20df1ef4af7df71b87ff0 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q30: raw rows differ beyond tolerance (expected duckdb=488771527ba50566207b0055ddf8ffcdf8c56794700eec29005fd023ddb673eb rows=10, got polars=b30d1b6f6aae23dba8ce61e4b3c8533ff12575cee99ec6d192375dcbd9f4e1ea rows=10)
- [tie-sensitive] Parity mismatch for polars query Q31: raw rows differ beyond tolerance (expected duckdb=a99fd4789a43ff45d5468e7c0f3edb6058d89953d31c64e7c661980a9974501f rows=10, got polars=bb4e3d5b5532dc097958f7123d1e73ae471038caf2f61b62e37a76ea43a0cd1b rows=10)
- [tie-sensitive] Parity mismatch for polars query Q32: raw rows differ beyond tolerance (expected duckdb=52f699fa8b79c82fba269dc322f6f0d0eb0612bf4c0585a497f2b77db701e527 rows=10, got polars=42b19621e86ae2f51a2adce12d5246fbc0c0443959b2566d69adc759658070ed rows=10)
- [tie-sensitive] Parity mismatch for polars query Q38: raw rows differ beyond tolerance (expected duckdb=53e30d08d0d0daf254957836b4bd59a7eeedc218425e84cf9ac83cb255eeb0d8 rows=10, got polars=97e9d79c7e8c91fda71decb9029eaee4c5584913aafcba6a728b7efe2073271a rows=10)
- [tie-sensitive] Parity mismatch for polars query Q39: raw rows differ beyond tolerance (expected duckdb=7d6214e66de4f12726b53fd2a152f524c85fbebf2a0e2d7d77cb32987b6410d8 rows=10, got polars=e5e42b9c359ec467956190b0ca188d89e2c56f928a3dc4efccf0b1b926b90574 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q40: raw rows differ beyond tolerance (expected duckdb=0c09a3b83955d33c53a906a9b8665f2ca496475c1738a1de36d4184ffcfe505b rows=10, got polars=85aee8085424d6315230a48e9081d0e2e62059537f33f35ca3c7f99741503369 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q11: raw rows differ beyond tolerance (expected duckdb=66704e3c488158503ececa8d1c8471dcc13ab45642356ca624b022a0e82b836d rows=10, got treedb=ebbafc7602d2415fdd8eba28d0673c8cb2707d6b95d40d4eeedc53b5301d44f6 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q17: raw rows differ beyond tolerance (expected duckdb=a1aa8aebc93f6155737eeb0056507001a3cffcf105e8fdcc5be2f2ebb1b85b29 rows=10, got treedb=d247c71b276a85f58a0468d113ab34ee6bd8d04562c40183df85f90663fe4c67 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q18: raw rows differ beyond tolerance (expected duckdb=ffc736685b3d1b01ee3470ad97fe2966d8a44aac87c46c4b66b62cc27620daad rows=10, got treedb=ce2fe0a6809c6ff668a4a2a027763cb13721376c5fc7e24d04f075a4cc15a9e5 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q22: raw rows differ beyond tolerance (expected duckdb=a16409d2b9de43c0910618bc359f3a40707b4279a380fc886e2622fcdd12432f rows=10, got treedb=37c82c802d9d88351050999fb01dbdfd0e14c7234f6563d8bb716b906a329bd8 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q23: raw rows differ beyond tolerance (expected duckdb=5149192f1910d5e38b16510d80eabad062de6823f362b8f2b0d558715fbbc84f rows=10, got treedb=af6ddd15943e6882982caf49825e2da18d5180a1a6e4123731dbc72e7d128d7d rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q24: raw rows differ beyond tolerance (expected duckdb=e2b95d9c681137fa6f72cc406c10a49125cc0ac7fede92c259846acfc09d6c77 rows=10, got treedb=46cf49760fff45b58a74c716f5c3557f27176e1d9adb3bcc2fa2331766fd6b48 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q30: raw rows differ beyond tolerance (expected duckdb=488771527ba50566207b0055ddf8ffcdf8c56794700eec29005fd023ddb673eb rows=10, got treedb=b30d1b6f6aae23dba8ce61e4b3c8533ff12575cee99ec6d192375dcbd9f4e1ea rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q31: raw rows differ beyond tolerance (expected duckdb=a99fd4789a43ff45d5468e7c0f3edb6058d89953d31c64e7c661980a9974501f rows=10, got treedb=cc5f2017a23b9492f742601292e5832b4de38ea1d5acc444f64d412826829d8e rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q32: raw rows differ beyond tolerance (expected duckdb=52f699fa8b79c82fba269dc322f6f0d0eb0612bf4c0585a497f2b77db701e527 rows=10, got treedb=9271190a9c72538c4604503668e3cf3208812171d8dc79454518fdcb2e1d3a76 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q38: raw rows differ beyond tolerance (expected duckdb=53e30d08d0d0daf254957836b4bd59a7eeedc218425e84cf9ac83cb255eeb0d8 rows=10, got treedb=f68bf0afa28008c416a7cf01800bcafe3c1252bd472ba8db28c14bc61952b399 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q39: raw rows differ beyond tolerance (expected duckdb=7d6214e66de4f12726b53fd2a152f524c85fbebf2a0e2d7d77cb32987b6410d8 rows=10, got treedb=03cdb5b2059f2963b892ec07c1e279638f6e1b3a227c9d88235c567a08fa0f4e rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q40: raw rows differ beyond tolerance (expected duckdb=0c09a3b83955d33c53a906a9b8665f2ca496475c1738a1de36d4184ffcfe505b rows=10, got treedb=50950b7d40acdc494091689dfcb53de5baf963c22f72f9a74eca5830c2e78139 rows=10)
- Linux page-cache drop unavailable; cache_state recorded as warm_only_no_root.
- Stage 1 Parquet load is skipped_unsupported on go_control (cmd/clickbench_treedb is TSV-only; runs -skip-load on Stage 2 compacted DB dir).
- Go-native reference (cmd/clickbench_treedb) uses OptionsFor + OpenBackendWithCachedLeafLog with warm_reopen and wrapper-default TREEDB_COLUMN_BLOCK_CACHE_MB/GOMEMLIMIT/-max-memory-gb settings; differs from Python Stage 3A reopen mode (read_only_v1) and omits canonical result SHA-256 digests, so timing deltas are reference comparisons rather than isolated Python/C-ABI bridge overhead.
- cmd/clickbench_treedb reports row counts and timings without canonical result SHA-256 digests.

## Reproduction Commands

```sh
/home/mikers/b9-v0125/venv/bin/python -E -s /home/mikers/b9-v0125/treedb-bench/benchmarks/python_embedded/runner.py --tier cb-1m --engines duckdb,duckdb:parquet_view,polars,treedb --stages 1,2,3a,3b,4b,4c --queries all --tries 3 --drop-caches auto --parquet /home/mikers/pybench-b6/data/hits_cb-1m.parquet --go-control-binary /home/mikers/b9-v0125/clickbench_treedb --out /home/mikers/b9-v0125/out/host171_2026-12-26_cb-1m

/home/mikers/b9-v0125/venv/bin/python -E -s benchmarks/python_embedded/report.py --input /home/mikers/b9-v0125/out/host171_2026-12-26_cb-1m --out /home/mikers/b9-v0125/out/host171_2026-12-26_cb-1m
```
