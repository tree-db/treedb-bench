# TreeDB Embedded Python Benchmark Report (`cb-10m`)

- **Generated:** `2026-12-26T06:54:12.581580+00:00`
- **Tier:** `cb-10m`
- **Retained evidence eligible:** `True`
- **Parity status:** `passed` (compared queries: `129`)
- **Parity OK:** `True`
- **Repos / SHAs:** `treedb_bench=e8e5d92d4d0f087542c1e1fa84dcae149fb9eb2f`
- **Hardware:** `linux/x86_64`, `10` CPUs (`Intel(R) Core(TM) Ultra 5 225F`), RAM `30.4 GiB`, storage `nvme`, swap `8.0 GiB`, Python `3.14.4`

## Stage 1 — Parquet Load & On-Disk Size

| Engine | Version | Durability | Cache | Status | Load (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| `duckdb` | `2.0.1` | `strict_durable` | `warm_only_no_root` | `ok` | 9.9059s | 1.7 GiB | 1.7 GiB | 8.5 GiB |
| `duckdb:parquet_view` | `2.0.1` | `ephemeral` | `warm_only_no_root` | `ok` | 0.0425s | 280 B | 280 B | 103.4 MiB |
| `polars` | `2.2.0` | `ephemeral` | `warm_only_no_root` | `ok` | 0.0001s | 280 B | 280 B | 64.5 MiB |
| `treedb` | `v0.1.25` | `strict_durable` | `warm_only_no_root` | `ok` | 13.8311s | 1023.5 MiB | 1.0 GiB | 3.4 GiB |

## Stage 2 — Compaction / Checkpoint

| Engine | Durability | Status | Compact (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| `duckdb` | `strict_durable` | `ok` | n/a | 1.7 GiB | 1.7 GiB | 84.5 MiB |
| `duckdb:parquet_view` | `ephemeral` | `ok` | n/a | 279 B | 279 B | 103.4 MiB |
| `polars` | `ephemeral` | `ok` | n/a | 279 B | 279 B | 64.3 MiB |
| `treedb` | `strict_durable` | `ok` | 10.4755s | 918.4 MiB | 922.4 MiB | 8.5 GiB |

## Stage 3A — Analytical Queries (ClickBench)

| Engine | Durability | Reopen | Cache | Status | Query Total (s) | Queries OK | Peak RSS | Memory Limit / Swap |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `ok` | 1.6491s | 43/43 | 2.7 GiB | none |
| `duckdb:parquet_view` | `ephemeral` | `in_memory` | `warm_only_no_root` | `ok` | 3.2101s | 43/43 | 1.3 GiB | none |
| `polars` | `ephemeral` | `in_memory` | `warm_only_no_root` | `ok` | 2.5464s | 43/43 | 2.1 GiB | none |
| `treedb` | `strict_durable` | `read_only_v1` | `warm_only_no_root` | `ok` | 0.5630s | 43/43 | 4.9 GiB | none |

### Query Totals (`all43`) & Delta vs DuckDB

| Engine | Scope | Sum (s) | OK | Memory Limit / Swap | Q22 (s / Δ vs DuckDB) | Worst-5 Δ vs DuckDB |
| --- | --- | ---: | ---: | --- | --- | --- |
| `duckdb` | `all43` | 1.6491s | 43/43 | none | 0.0603s | n/a |
| `duckdb:parquet_view` | `all43` | 3.2101s | 43/43 | none | 0.1835s (+0.1233s) | Q22 (+0.1233s), Q18 (+0.1109s), Q23 (+0.0953s), Q28 (+0.0743s), Q27 (+0.0547s) |
| `polars` | `all43` | 2.5464s | 43/43 | none | 0.1188s (+0.0585s) | Q33 (+0.1629s), Q34 (+0.1333s), Q18 (+0.1026s), Q23 (+0.0640s), Q29 (+0.0631s) |
| `treedb` | `all43` | 0.5630s | 43/43 | none | 0.0262s (-0.0341s) | Q41 (+0.0089s), Q12 (+0.0070s), Q42 (+0.0053s), Q40 (+0.0044s), Q07 (+0.0019s) |

## Stage 3B — Projected Extract

| Engine | Reopen | Status | Extract (s) | Rows | Mode | Peak RSS | Notes |
| --- | --- | --- | ---: | ---: | --- | ---: | --- |
| `duckdb` | `warm_reopen` | `ok` | 0.0732s | 1000000 | `arrow` | 561.4 MiB |  |
| `duckdb:parquet_view` | `in_memory` | `ok` | 0.1356s | 1000000 | `arrow` | 621.1 MiB |  |
| `polars` | `in_memory` | `ok` | 0.0257s | 1000000 | `polars_dataframe` | 234.3 MiB |  |
| `treedb` | `read_only_v1` | `ok` | 0.2234s | 1000000 | `arrow_c_stream` | 453.6 MiB | arrow_c_stream |

## Stage 4A — Secondary Configurations

_No results recorded for this stage in this run._

## Stage 4B — Mixed OLTP (hits_oltp)

| Engine | Durability | Status | Lookup (s) | Insert (s) | Peak RSS | Notes |
| --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `ok` | 0.2602s | 0.9002s | 129.6 MiB |  |
| `duckdb:parquet_view` | `ephemeral` | `skipped_unsupported` | n/a | n/a | 103.3 MiB | DuckDB parquet_view mode is in-memory and does not support durable OLTP writes |
| `polars` | `ephemeral` | `skipped_unsupported` | n/a | n/a | 59.2 MiB | Polars does not support durable single-row OLTP writes |
| `treedb` | `strict_durable` | `ok` | 0.0214s | 0.1879s | 175.2 MiB |  |

## Stage 4C — Go-Native Control (cmd/clickbench_treedb)

| Engine | Durability | Reopen | Cache | Status | Query Total (s) | Queries OK | Peak RSS | Memory Limit / Swap |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `skipped_unsupported` | n/a | 0/0 | 34.0 MiB | none |
| `duckdb:parquet_view` | `ephemeral` | `in_memory` | `warm_only_no_root` | `skipped_unsupported` | n/a | 0/0 | 34.1 MiB | none |
| `polars` | `ephemeral` | `in_memory` | `warm_only_no_root` | `skipped_unsupported` | n/a | 0/0 | 34.2 MiB | none |
| `treedb_go_control` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `ok` | 0.7997s | 43/43 | n/a | none |

## Caveats & Methodology Notes

- Durability labels: strict_durable (WAL+fsync), relaxed_sync, disable_wal, and ephemeral (read-only Parquet scan) are reported explicitly per row.
- TSV vs Parquet (Stage 4C): cmd/clickbench_treedb is TSV-only, so Stage 4C always runs with -skip-load against the compacted Stage 2 DB directory (Stage 1 Parquet load is skipped_unsupported on go_control).
- Reopen mode (TreeDB C ABI): prefers read_only_v1 (read_only=True) when supported by the installed wheel, falling back to writable_v1 on older TDB_CABI_V1 wheels where read_only=true is KV-only (recorded in metadata.adapter_reopen_mode).
- Stage 3B extract mode: prefers zero-copy arrow_c_stream via execute_arrow(), falling back to execute_columns() and fetchall() on older wheels; uses native DatabaseTypeName() when populated or explicit ClickBench schema casting otherwise.
- OFFSET tie-sensitivity: queries using LIMIT ... OFFSET ... without full tie-breaking (Q08, Q09, Q17, Q23, Q38-Q41) may differ across engines when equal-count ties occur.
- Cache state: warm_only_no_root indicates Linux /proc/sys/vm/drop_caches was unavailable or denied without root.
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q17: raw rows differ beyond tolerance (expected duckdb=2edee486816ba4a2ab7632fd08396fa9d5a69144a1ba23e28a97ef0305cf0a8f rows=10, got duckdb:parquet_view=243c6b560279b9c224f80b830875a88ef4bf93d31a4a3b384c2b1968af586d2b rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q21: raw rows differ beyond tolerance (expected duckdb=efe86f2cd7170f335810e129c63f17360ae5446e210d887573201f4cf6293b55 rows=10, got duckdb:parquet_view=b70614931000147154196c1d767e7d9c969b047e387678965c8dd3d6ea65a9ee rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q31: raw rows differ beyond tolerance (expected duckdb=5a5925793f588ea910ac5e9c12e92b5741d1acfa3d4ed96e9024f4b8dc6aebb2 rows=10, got duckdb:parquet_view=8a98f7fb0cfd3fd8087892ee583fb8110223ed6c6ecaa811d551d1437d57cce6 rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q32: raw rows differ beyond tolerance (expected duckdb=2a52eade424b1b1a4dd01956e0179b32a711c89a628c2e99d2bd0e972b777f38 rows=10, got duckdb:parquet_view=17724573921b5dfebad6fb88f07b38bc5d4a54ecf179a7e75293dfd1b15cfa89 rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q38: raw rows differ beyond tolerance (expected duckdb=0ecba94636aa76924080055d740b84fa44a5b6e1a79eb36a6285c9ad77cc4556 rows=10, got duckdb:parquet_view=399b7d884f1abfa9261a188dd74fa79a4c55019419b7f69f5f2a418f14dde0ed rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q39: raw rows differ beyond tolerance (expected duckdb=bf9e57415bf63ab1fb68bd4003453f767bff3ce6a1e783dc55962b475a13cfd0 rows=10, got duckdb:parquet_view=bc25d5f34bc2fd936931641107424d0d2aeeb319411b386e7875b95b6f9b7eaf rows=10)
- [tie-sensitive] Parity mismatch for duckdb:parquet_view query Q40: raw rows differ beyond tolerance (expected duckdb=267c1e3097f38dc3e3588604d65701d0352e372285070e970308017cb935ad94 rows=10, got duckdb:parquet_view=07468c60c997c4ee3ed9b7ba233c5dbe542ab8651bc26b8a06e4a2222ef4c964 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q17: raw rows differ beyond tolerance (expected duckdb=2edee486816ba4a2ab7632fd08396fa9d5a69144a1ba23e28a97ef0305cf0a8f rows=10, got polars=4f3df9366e2385ac449b7f81d3e40f948a5dd0fb4fb064cf62acf23b826b8a6d rows=10)
- [tie-sensitive] Parity mismatch for polars query Q21: raw rows differ beyond tolerance (expected duckdb=efe86f2cd7170f335810e129c63f17360ae5446e210d887573201f4cf6293b55 rows=10, got polars=aa44f467ecd3b0dc966fd39c45c79f52d9bd6009346f72e54e85c6161e851fdd rows=10)
- [tie-sensitive] Parity mismatch for polars query Q31: raw rows differ beyond tolerance (expected duckdb=5a5925793f588ea910ac5e9c12e92b5741d1acfa3d4ed96e9024f4b8dc6aebb2 rows=10, got polars=bd5d34ee37e478b4d6d940feafe12629a462788611a990428060ada71de3b691 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q32: raw rows differ beyond tolerance (expected duckdb=2a52eade424b1b1a4dd01956e0179b32a711c89a628c2e99d2bd0e972b777f38 rows=10, got polars=01879aa74bbb58783353e10c5d78fc3004b8c72c4472c17d718ae955735cfc2d rows=10)
- [tie-sensitive] Parity mismatch for polars query Q38: raw rows differ beyond tolerance (expected duckdb=0ecba94636aa76924080055d740b84fa44a5b6e1a79eb36a6285c9ad77cc4556 rows=10, got polars=e9dc4d145e25611fe2589f0de465117e175892e32902c23ef66a3899c4f1530b rows=10)
- [tie-sensitive] Parity mismatch for polars query Q39: raw rows differ beyond tolerance (expected duckdb=bf9e57415bf63ab1fb68bd4003453f767bff3ce6a1e783dc55962b475a13cfd0 rows=10, got polars=125de039bc26e2cc6efc3c272052cb68df033348a138622bb8d1d4488ca9c15c rows=10)
- [tie-sensitive] Parity mismatch for polars query Q40: raw rows differ beyond tolerance (expected duckdb=267c1e3097f38dc3e3588604d65701d0352e372285070e970308017cb935ad94 rows=10, got polars=f22c38eacb8335b7870e8ca9ba0734343d22de50cd4f77ad790c86d0fdcf9ccc rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q17: raw rows differ beyond tolerance (expected duckdb=2edee486816ba4a2ab7632fd08396fa9d5a69144a1ba23e28a97ef0305cf0a8f rows=10, got treedb=b77fce5f8ca3b1364b5e6c1cda31ac5cdbe56b856edd9c2bb904d39b36ff2c71 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q21: raw rows differ beyond tolerance (expected duckdb=efe86f2cd7170f335810e129c63f17360ae5446e210d887573201f4cf6293b55 rows=10, got treedb=005991d55db056c3122692461bb4daed75d26e79898b66c5cf5a08f72423d82c rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q23: raw rows differ beyond tolerance (expected duckdb=824e51d70cb61423f4511897661a5b87d99cac499fd16d95d23f1ae5d3af6869 rows=10, got treedb=988258258e4d2cd66aba647293b13ac08d5ec8b550a244dc6e4f4e2d7eada0ba rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q31: raw rows differ beyond tolerance (expected duckdb=5a5925793f588ea910ac5e9c12e92b5741d1acfa3d4ed96e9024f4b8dc6aebb2 rows=10, got treedb=ef77b8eacc54b60812a0b6b280a0ccac1aa73400105439b76cfc9c7ec3ff7e11 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q32: raw rows differ beyond tolerance (expected duckdb=2a52eade424b1b1a4dd01956e0179b32a711c89a628c2e99d2bd0e972b777f38 rows=10, got treedb=305eb0e8e9b0e906ce10be966de1c9c991aec6fe94aa9763e607018a83ed687b rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q38: raw rows differ beyond tolerance (expected duckdb=0ecba94636aa76924080055d740b84fa44a5b6e1a79eb36a6285c9ad77cc4556 rows=10, got treedb=1b89a359427af7e763af16ae854d7cacb278822ce08099aa284f56c08e4d1d3c rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q39: raw rows differ beyond tolerance (expected duckdb=bf9e57415bf63ab1fb68bd4003453f767bff3ce6a1e783dc55962b475a13cfd0 rows=10, got treedb=888a41838f27440ac43ec643a37e3a8ced985ccf9cab96f5486a6dce84aa9a2c rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q40: raw rows differ beyond tolerance (expected duckdb=267c1e3097f38dc3e3588604d65701d0352e372285070e970308017cb935ad94 rows=10, got treedb=a478309a2770f0efb4fcb2808ee96cd738c9960e8c831a02433a1dd65404f555 rows=10)
- Linux page-cache drop unavailable; cache_state recorded as warm_only_no_root.
- Stage 1 Parquet load is skipped_unsupported on go_control (cmd/clickbench_treedb is TSV-only; runs -skip-load on Stage 2 compacted DB dir).
- Go-native reference (cmd/clickbench_treedb) uses OptionsFor + OpenBackendWithCachedLeafLog with warm_reopen and wrapper-default TREEDB_COLUMN_BLOCK_CACHE_MB/GOMEMLIMIT/-max-memory-gb settings; differs from Python Stage 3A reopen mode (read_only_v1) and omits canonical result SHA-256 digests, so timing deltas are reference comparisons rather than isolated Python/C-ABI bridge overhead.
- cmd/clickbench_treedb reports row counts and timings without canonical result SHA-256 digests.

## Reproduction Commands

```sh
/home/mikers/b9-v0125/venv/bin/python -E -s /home/mikers/b9-v0125/treedb-bench/benchmarks/python_embedded/runner.py --tier cb-10m --engines duckdb,duckdb:parquet_view,polars,treedb --stages 1,2,3a,3b,4b,4c --queries all --tries 3 --drop-caches auto --parquet /home/mikers/pybench-b6/data/hits_cb-10m.parquet --go-control-binary /home/mikers/b9-v0125/clickbench_treedb --out /home/mikers/b9-v0125/out/host171_2026-12-26_cb-10m

/home/mikers/b9-v0125/venv/bin/python -E -s benchmarks/python_embedded/report.py --input /home/mikers/b9-v0125/out/host171_2026-12-26_cb-10m --out /home/mikers/b9-v0125/out/host171_2026-12-26_cb-10m
```
