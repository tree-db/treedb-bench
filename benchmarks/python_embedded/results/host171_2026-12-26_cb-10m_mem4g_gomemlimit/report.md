# TreeDB Embedded Python Benchmark Report (`cb-10m`)

- **Generated:** `2026-12-26T06:57:08.843740+00:00`
- **Tier:** `cb-10m`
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
| `duckdb` | `strict_durable` | `warm_reopen` | `warm_only_no_root` | `ok` | 1.7185s | 43/43 | 2.1 GiB | 4G:pass (swap=0/0) |
| `polars` | `ephemeral` | `in_memory` | `warm_only_no_root` | `ok` | 2.4454s | 43/43 | 2.1 GiB | 4G:pass (swap=0/0) |
| `treedb` | `strict_durable` | `read_only_v1` | `warm_only_no_root` | `ok` | 0.5300s | 43/43 | 3.5 GiB | 4G:pass (swap=0/0) |

### Query Totals (`all43`) & Delta vs DuckDB

| Engine | Scope | Sum (s) | OK | Memory Limit / Swap | Q22 (s / Δ vs DuckDB) | Worst-5 Δ vs DuckDB |
| --- | --- | ---: | ---: | --- | --- | --- |
| `duckdb` | `all43` | 1.7185s | 43/43 | 4G:pass (swap=0/0) | 0.0636s | n/a |
| `polars` | `all43` | 2.4454s | 43/43 | 4G:pass (swap=0/0) | 0.1164s (+0.0528s) | Q18 (+0.1073s), Q33 (+0.1070s), Q34 (+0.1043s), Q17 (+0.0625s), Q23 (+0.0621s) |
| `treedb` | `all43` | 0.5300s | 43/43 | 4G:pass (swap=0/0) | 0.0260s (-0.0375s) | Q41 (+0.0078s), Q42 (+0.0038s), Q40 (+0.0028s), Q38 (+0.0026s), Q37 (+0.0021s) |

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
- [tie-sensitive] Parity mismatch for polars query Q17: raw rows differ beyond tolerance (expected duckdb=c878f319ebe10e83a034beb5109ea2bede86f389e7ab2647b588e0f950a708a0 rows=10, got polars=c0a6c2a52b0783ff4dae09d36ce9b1deaf11d3e8d00ff109b7974a0bcd2abca4 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q21: raw rows differ beyond tolerance (expected duckdb=f6e7565072c348377b0418f30d985023c54f720fbf2165b4370f88470708c328 rows=10, got polars=0ac3f659bad5cd93bc37e549e7cca71a70d3db7b7e3d834adbe1ee86a65140a5 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q31: raw rows differ beyond tolerance (expected duckdb=91fd97698fe00eb8520a5ecae7688484fb8da5671839fae47b7b0157e6f03f8d rows=10, got polars=015d78b03b7956f6e19bb4c94a01b52ae28f082d795c24a2d52424c61e83a479 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q32: raw rows differ beyond tolerance (expected duckdb=f1c4c0aa27a9307fcd1fbe61d391a2d0685e7387a72d64dd9ac846735cc7fedf rows=10, got polars=0e1addc26d9491b7c1b50454cfa37637c85dbf58117ca51904cf86e8507e1b1f rows=10)
- [tie-sensitive] Parity mismatch for polars query Q38: raw rows differ beyond tolerance (expected duckdb=391f4f6fd8343d4e258bd89e8c7d26dd5be5cbe9145bfd4c08b38a765368dfa9 rows=10, got polars=75834c70116522f5eefa7dd9c4f631a7b9c5c255760bc68934302167b5dd9abc rows=10)
- [tie-sensitive] Parity mismatch for polars query Q39: raw rows differ beyond tolerance (expected duckdb=5e9ab8306c1b369b0f4c297dac63eef3f6aeef036614d0633c11f314b5b620d6 rows=10, got polars=18602a5a91f7c3916698595a3bc2949a1b9195467059657850ba6a7fd7f2a420 rows=10)
- [tie-sensitive] Parity mismatch for polars query Q40: raw rows differ beyond tolerance (expected duckdb=c8f44584ef94c0876aa1c8d624f68f7015bf8f1708f286efe0910dec7b374beb rows=10, got polars=8d6c7c8f303441c957dae75d8b3974c64a0fed54fcf54c1a910b15579b2f8ecd rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q17: raw rows differ beyond tolerance (expected duckdb=c878f319ebe10e83a034beb5109ea2bede86f389e7ab2647b588e0f950a708a0 rows=10, got treedb=a431ad1de277ee2c19fcd960868d8cbedd4c7a163e192af5a737634910b0bf61 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q21: raw rows differ beyond tolerance (expected duckdb=f6e7565072c348377b0418f30d985023c54f720fbf2165b4370f88470708c328 rows=10, got treedb=c6a6f0ce708dde1992dddbf61890d9c87b3d86ad5bdd270e24c79152eec20d22 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q23: raw rows differ beyond tolerance (expected duckdb=824e51d70cb61423f4511897661a5b87d99cac499fd16d95d23f1ae5d3af6869 rows=10, got treedb=988258258e4d2cd66aba647293b13ac08d5ec8b550a244dc6e4f4e2d7eada0ba rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q31: raw rows differ beyond tolerance (expected duckdb=91fd97698fe00eb8520a5ecae7688484fb8da5671839fae47b7b0157e6f03f8d rows=10, got treedb=26cb8ac341de227ddf1568fc813a57b7127b00bfb4349d81b39036eac1a5f626 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q32: raw rows differ beyond tolerance (expected duckdb=f1c4c0aa27a9307fcd1fbe61d391a2d0685e7387a72d64dd9ac846735cc7fedf rows=10, got treedb=305eb0e8e9b0e906ce10be966de1c9c991aec6fe94aa9763e607018a83ed687b rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q38: raw rows differ beyond tolerance (expected duckdb=391f4f6fd8343d4e258bd89e8c7d26dd5be5cbe9145bfd4c08b38a765368dfa9 rows=10, got treedb=e30d1491216852c47287c5860fbb43ea603b8104bbd4c0a9b5e101a62a90adfa rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q39: raw rows differ beyond tolerance (expected duckdb=5e9ab8306c1b369b0f4c297dac63eef3f6aeef036614d0633c11f314b5b620d6 rows=10, got treedb=90525c20bf189c747ffe99501fc4ad5de1bc9d23dba349009fa37518d2b9d9e4 rows=10)
- [tie-sensitive] Parity mismatch for treedb query Q40: raw rows differ beyond tolerance (expected duckdb=c8f44584ef94c0876aa1c8d624f68f7015bf8f1708f286efe0910dec7b374beb rows=10, got treedb=a478309a2770f0efb4fcb2808ee96cd738c9960e8c831a02433a1dd65404f555 rows=10)
- Linux page-cache drop unavailable; cache_state recorded as warm_only_no_root.
- Tuned Go runtime soft limit: run with GOMEMLIMIT=2800MiB (70% of 4 GiB) against pre-built compacted Stage 2 DB; without GOMEMLIMIT, Go's default GC lets cb-10m Stage 3A reach ~4.9 GiB RSS and OOM under MemoryMax=4G, MemorySwapMax=0.

## Reproduction Commands

```sh
# 1. Prepare compacted Stage 1+2 DBs under $OUT_PREP/work:
/home/mikers/b9-v0125/venv/bin/python -E -s /home/mikers/b9-v0125/treedb-bench/benchmarks/python_embedded/runner.py --tier cb-10m --engines duckdb,polars,treedb --stages 1,2 --drop-caches auto --parquet /home/mikers/pybench-b6/data/hits_cb-10m.parquet --out /home/mikers/b9-v0125/out/host171_2026-12-26_cb-10m_mem4g_prep && \
mkdir -p /home/mikers/b9-v0125/out/host171_2026-12-26_cb-10m_mem4g_gomemlimit && \
ln -sfn /home/mikers/b9-v0125/out/host171_2026-12-26_cb-10m_mem4g_prep/work /home/mikers/b9-v0125/out/host171_2026-12-26_cb-10m_mem4g_gomemlimit/work && \
# 2. Run 4 GiB cgroup v2 capped Stage 3A with GOMEMLIMIT=2800MiB (reopening prepared read_only_v1 store):
GOMEMLIMIT=2800MiB /home/mikers/b9-v0125/venv/bin/python -E -s /home/mikers/b9-v0125/treedb-bench/benchmarks/python_embedded/runner.py --tier cb-10m --engines duckdb,polars,treedb --stages 3a --queries all --tries 3 --drop-caches auto --memory-limit-gb 4 --require-memory-limit --parquet /home/mikers/pybench-b6/data/hits_cb-10m.parquet --out /home/mikers/b9-v0125/out/host171_2026-12-26_cb-10m_mem4g_gomemlimit

/home/mikers/b9-v0125/venv/bin/python -E -s benchmarks/python_embedded/report.py --input /home/mikers/b9-v0125/out/host171_2026-12-26_cb-10m_mem4g_gomemlimit --out /home/mikers/b9-v0125/out/host171_2026-12-26_cb-10m_mem4g_gomemlimit
```
