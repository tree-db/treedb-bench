# TreeDB Embedded Python Benchmark Report (`cb-1m`)

- **Generated:** `2026-12-26T06:52:50.061692+00:00`
- **Tier:** `cb-1m`
- **Retained evidence eligible:** `True`
- **Parity status:** `passed` (compared queries: `86`)
- **Parity OK:** `True`
- **Repos / SHAs:** `treedb_bench=e8e5d92d4d0f087542c1e1fa84dcae149fb9eb2f`
- **Hardware:** `linux/x86_64`, `10` CPUs (`Intel(R) Core(TM) Ultra 5 225F`), RAM `30.4 GiB`, storage `nvme`, swap `8.0 GiB`, Python `3.14.4`

## Stage 1 — Parquet Load & On-Disk Size

_No results recorded for this stage in this run._

## Stage 2 — Compaction / Checkpoint

_No results recorded for this stage in this run._

## Stage 3A — Analytical Queries (ClickBench)

| Engine | Durability | Reopen | Cache | Status | Query Total (s) | Queries OK | Peak RSS | Memory Limit / Swap |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | --- |
| `duckdb` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `ok` | 0.2556s | 43/43 | 433.2 MiB | 4G:pass (swap=0/0) |
| `polars` | `ephemeral` | `in_memory` | `warm_only_no_root` | `ok` | 0.3507s | 43/43 | 495.9 MiB | 4G:pass (swap=2/0) |
| `treedb` | `strict_durable` | `read_only_v1` | `warm_only_no_root` | `ok` | 0.1440s | 43/43 | 1.0 GiB | 4G:pass (swap=0/0) |

### Query Totals (`all43`) & Delta vs DuckDB

| Engine | Scope | Sum (s) | OK | Memory Limit / Swap | Q22 (s / Δ vs DuckDB) | Worst-5 Δ vs DuckDB |
| --- | --- | ---: | ---: | --- | --- | --- |
| `duckdb` | `all43` | 0.2556s | 43/43 | 4G:pass (swap=0/0) | 0.0082s | n/a |
| `polars` | `all43` | 0.3507s | 43/43 | 4G:pass (swap=2/0) | 0.0170s (+0.0088s) | Q33 (+0.0158s), Q34 (+0.0128s), Q22 (+0.0088s), Q39 (+0.0073s), Q29 (+0.0072s) |
| `treedb` | `all43` | 0.1440s | 43/43 | 4G:pass (swap=0/0) | 0.0047s (-0.0035s) | Q41 (+0.0070s), Q40 (+0.0046s), Q42 (+0.0045s), Q38 (+0.0022s), Q37 (+0.0020s) |

## Stage 3B — Projected Extract

_No results recorded for this stage in this run._

## Stage 4A — Secondary Configurations

_No results recorded for this stage in this run._

## Stage 4B — Mixed OLTP (hits_oltp)

_No results recorded for this stage in this run._

## Stage 4C — Go-Native Control (cmd/clickbench_treedb)

_No results recorded for this stage in this run._

## Caveats & Methodology Notes

- Durability labels: strict_durable (WAL+fsync), relaxed_sync, disable_wal, and ephemeral (read-only Parquet scan) are reported explicitly per row.
- TSV vs Parquet (Stage 4C): cmd/clickbench_treedb is TSV-only, so Stage 4C always runs with -skip-load against the compacted Stage 2 DB directory (Stage 1 Parquet load is skipped_unsupported on go_control).
- Reopen mode (TreeDB C ABI): prefers read_only_v1 (read_only=True) when supported by the installed wheel, falling back to writable_v1 on older TDB_CABI_V1 wheels where read_only=true is KV-only (recorded in metadata.adapter_reopen_mode).
- Stage 3B extract mode: prefers zero-copy arrow_c_stream via execute_arrow(), falling back to execute_columns() and fetchall() on older wheels; uses native DatabaseTypeName() when populated or explicit ClickBench schema casting otherwise.
- OFFSET tie-sensitivity: queries using LIMIT ... OFFSET ... without full tie-breaking (Q08, Q09, Q17, Q23, Q38-Q41) may differ across engines when equal-count ties occur.
- Cache state: warm_only_no_root indicates Linux /proc/sys/vm/drop_caches was unavailable or denied without root.
- [tie-sensitive] Parity mismatch for polars query Q11: raw rows differ beyond tolerance (expected duckdb=66704e3c488158503ececa8d1c8471dcc13ab45642356ca624b022a0e82b836d rows=10, got polars=3ec1d295eef64d828a81db2a04d47f59ce3691464aa70df6729e49cc0323dad2 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q17: raw rows differ beyond tolerance (expected duckdb=95b501f9822b8d3cabff24cd390ae3a514483b0e724ec8de5652e5957dfcc67d rows=10, got polars=e9509eedbcf9bd70ac6845f759041824cacb6a113adba886c98898d9dfaceda2 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q18: raw rows differ beyond tolerance (expected duckdb=b3439e69d16f93113132009c3add42bea253324e5bb73ccefd5c98502b40db4b rows=10, got polars=ffc736685b3d1b01ee3470ad97fe2966d8a44aac87c46c4b66b62cc27620daad rows=10)
- [tie-sensitive] Parity mismatch for polars query Q22: raw rows differ beyond tolerance (expected duckdb=f624aa405212c61b7bd75e32bf7e2d5eddf3deb97ade90ab04ca517a5823fdd1 rows=10, got polars=a16409d2b9de43c0910618bc359f3a40707b4279a380fc886e2622fcdd12432f rows=10)
- [tie-sensitive] Parity mismatch for polars query Q30: raw rows differ beyond tolerance (expected duckdb=dd8662873edc607f819daff26ef3bd62fbf1cdf8bc2bb2f8bba037ace46de2bc rows=10, got polars=ed98e32239f227cdaae7211a8729f319c39b07a5b564d72f85d8439768419b84 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q31: raw rows differ beyond tolerance (expected duckdb=ef637f2c83a261039e452743927aa1df4022e47cf7037bc676a6be75710b03cf rows=10, got polars=41fcd92416430c025a8173c2f14bcc2b837fa9095b271765d6aafd147290d40c rows=10)
- [tie-sensitive] Parity mismatch for polars query Q32: raw rows differ beyond tolerance (expected duckdb=8ab2b0761d4548ef4f8237046cf5cbadcd9e2bbbfdf67010e86c7e645317ec0e rows=10, got polars=b97e9be9a5f436e8c98ee97250d5b5c01392a2fcfd18f5650d1c9f3930690ea0 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q38: raw rows differ beyond tolerance (expected duckdb=6ab66eb010df307f8cc63e3bc5fc8e235a825d45f9a12876d68afa6db24a6d0b rows=10, got polars=49ec36a439e1a3c6e1ede3bcb5c49f53f186ff1a6c7ba27adf7f82112ac71166 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q39: raw rows differ beyond tolerance (expected duckdb=feac41f2914669e9654894dd8fd267c66581ce15eadc6b9505c0d8d80898ae86 rows=10, got polars=e9408b4c1d571a5d3a4de903b3daa2bd14254f1ae3ff8552069bd798fa8e2cf3 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q40: raw rows differ beyond tolerance (expected duckdb=a370cb1a68a0bb6b7957dee81436d9b90cc264e7b0293517a80a3ca30550207f rows=10, got polars=80453cbc98a33f796c28c3b049eb0a9be81d2169fa0c490fca2a0cf5f136949f rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q11: raw rows differ beyond tolerance (expected duckdb=66704e3c488158503ececa8d1c8471dcc13ab45642356ca624b022a0e82b836d rows=10, got treedb=ebbafc7602d2415fdd8eba28d0673c8cb2707d6b95d40d4eeedc53b5301d44f6 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q17: raw rows differ beyond tolerance (expected duckdb=95b501f9822b8d3cabff24cd390ae3a514483b0e724ec8de5652e5957dfcc67d rows=10, got treedb=b9e669416b052aa6ad54cc173f1e549176664189b5de6ffa2f33ae19bdefade5 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q18: raw rows differ beyond tolerance (expected duckdb=b3439e69d16f93113132009c3add42bea253324e5bb73ccefd5c98502b40db4b rows=10, got treedb=ce2fe0a6809c6ff668a4a2a027763cb13721376c5fc7e24d04f075a4cc15a9e5 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q22: raw rows differ beyond tolerance (expected duckdb=f624aa405212c61b7bd75e32bf7e2d5eddf3deb97ade90ab04ca517a5823fdd1 rows=10, got treedb=8bbda28c6bb6d9ba16d9050311fe7e29cb9d65386360274cc6bbc64440febdcd rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q23: raw rows differ beyond tolerance (expected duckdb=5149192f1910d5e38b16510d80eabad062de6823f362b8f2b0d558715fbbc84f rows=10, got treedb=af6ddd15943e6882982caf49825e2da18d5180a1a6e4123731dbc72e7d128d7d rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q24: raw rows differ beyond tolerance (expected duckdb=9c955720a2a7209e8c9311c62dd929a7a27612107dd20df1ef4af7df71b87ff0 rows=10, got treedb=e2b95d9c681137fa6f72cc406c10a49125cc0ac7fede92c259846acfc09d6c77 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q30: raw rows differ beyond tolerance (expected duckdb=dd8662873edc607f819daff26ef3bd62fbf1cdf8bc2bb2f8bba037ace46de2bc rows=10, got treedb=b30d1b6f6aae23dba8ce61e4b3c8533ff12575cee99ec6d192375dcbd9f4e1ea rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q31: raw rows differ beyond tolerance (expected duckdb=ef637f2c83a261039e452743927aa1df4022e47cf7037bc676a6be75710b03cf rows=10, got treedb=1549526c329f8ba32f85766ea7fc27db72cf8ed54ab2bcac462931feadccf4ee rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q32: raw rows differ beyond tolerance (expected duckdb=8ab2b0761d4548ef4f8237046cf5cbadcd9e2bbbfdf67010e86c7e645317ec0e rows=10, got treedb=968213b0aaf586c373a6b1be17a81dc345736cfe83161a032cf6ab14645d77ad rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q38: raw rows differ beyond tolerance (expected duckdb=6ab66eb010df307f8cc63e3bc5fc8e235a825d45f9a12876d68afa6db24a6d0b rows=10, got treedb=f68bf0afa28008c416a7cf01800bcafe3c1252bd472ba8db28c14bc61952b399 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q39: raw rows differ beyond tolerance (expected duckdb=feac41f2914669e9654894dd8fd267c66581ce15eadc6b9505c0d8d80898ae86 rows=10, got treedb=b09bb30f2f9899d7c4c2b06f732fcad08b676aa76ea108e24049f20f901a1deb rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q40: raw rows differ beyond tolerance (expected duckdb=a370cb1a68a0bb6b7957dee81436d9b90cc264e7b0293517a80a3ca30550207f rows=10, got treedb=50950b7d40acdc494091689dfcb53de5baf963c22f72f9a74eca5830c2e78139 rows=10)
- Linux page-cache drop unavailable; cache_state recorded as warm_only_no_root.

## Reproduction Commands

```sh
# 1. Prepare compacted Stage 1+2 DBs under $OUT_PREP/work:
/home/mikers/b9-v0125/venv/bin/python -E -s /home/mikers/b9-v0125/treedb-bench/benchmarks/python_embedded/runner.py --tier cb-1m --engines duckdb,polars,treedb --stages 1,2 --drop-caches auto --parquet /home/mikers/pybench-b6/data/hits_cb-1m.parquet --out /home/mikers/b9-v0125/out/host171_2026-12-26_cb-1m_mem4g_prep && \
mkdir -p /home/mikers/b9-v0125/out/host171_2026-12-26_cb-1m_mem4g && \
ln -sfn /home/mikers/b9-v0125/out/host171_2026-12-26_cb-1m_mem4g_prep/work /home/mikers/b9-v0125/out/host171_2026-12-26_cb-1m_mem4g/work && \
# 2. Run 4 GiB cgroup v2 capped Stage 3A (reopening prepared read_only_v1 store):
/home/mikers/b9-v0125/venv/bin/python -E -s /home/mikers/b9-v0125/treedb-bench/benchmarks/python_embedded/runner.py --tier cb-1m --engines duckdb,polars,treedb --stages 3a --queries all --tries 3 --drop-caches auto --memory-limit-gb 4 --require-memory-limit --parquet /home/mikers/pybench-b6/data/hits_cb-1m.parquet --out /home/mikers/b9-v0125/out/host171_2026-12-26_cb-1m_mem4g

/home/mikers/b9-v0125/venv/bin/python -E -s benchmarks/python_embedded/report.py --input /home/mikers/b9-v0125/out/host171_2026-12-26_cb-1m_mem4g --out /home/mikers/b9-v0125/out/host171_2026-12-26_cb-1m_mem4g
```
