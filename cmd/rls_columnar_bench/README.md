# `cmd/rls_columnar_bench`

Standalone Go module benchmarking multi-tenant Row-Level Security (RLS), columnar pushdown, pure/disjoint-part metadata aggregates, covering-index counts, mixed residual `WHERE` + `IS NULL`/`IS NOT NULL` + late-materialized Top-N filtering, foreign `JOIN` semi-join pushdown, and GC-isolated Monday-morning concurrent bursts (60 concurrent tenants).

Lives as its own submodule so it can pin the latest merged `treedb.dev` SHA without changing the root `treedb-bench` module's release pin.

## Published `host171` Scorecards

Hardware: exclusive bare-metal `host171` (Intel Core Ultra 5 225F 10c, 30 GiB RAM, NVMe, Go 1.26.0, Linux amd64), flags `-rows 300000 -rows-1m 1000200 -burst-conc 60 -warmup 2 -iters 8`, `0` query/burst errors, ground-truth parity validated across every single query and concurrent burst tenant.

- **Pre-sprint baseline (`treedb@079673ad`)**: recorded inside `baseline_ref` of both JSON scorecards (`mt_interleaved.RLS_DefaultEq_QueryExecute`: `21.528 ms`, `parallel_projected_scan`, `1,000` primary docs read; `mt_clustered`: `21.072 ms`).
- **Wave 1 (`treedb@6de680df`, tracker [`tree-db/treedb#1157`](https://github.com/tree-db/treedb/issues/1157), PR [`#99`](https://github.com/tree-db/treedb-bench/pull/99))**: [`scorecard_host171_6de680df.json`](./scorecard_host171_6de680df.json)
- **Wave 2 (`treedb@371aa9a7`, tracker [`tree-db/treedb#1236`](https://github.com/tree-db/treedb/issues/1236), PR [`#101`](https://github.com/tree-db/treedb-bench/pull/101))**: [`scorecard_host171_371aa9a7.json`](./scorecard_host171_371aa9a7.json)

### Single-Query Comparison: Wave 1 (`6de680df`) → Wave 2 (`371aa9a7`)

| Dataset | Mode | Wave 1 (`6de680df`) | Wave 2 (`371aa9a7`) | Primary Docs (W2) | Delta |
| --- | --- | --- | --- | ---: | ---: |
| `mt_interleaved` (300k) | `NoRLS_ExplicitTenant` | `columnar_scan` `0.346 ms` | `columnar_scan` `0.306 ms` | `0` | `1.13×` |
| `mt_interleaved` (300k) | `MixedResidual_IsNull_NoRLS` | `columnar_scan` `0.345 ms` | `columnar_scan` `0.343 ms` | `0` | `1.01×` |
| `mt_interleaved` (300k) | `MixedResidual_IsNotNull_NoRLS` | `columnar_scan` `0.356 ms` | `columnar_scan` `0.353 ms` | `0` | `1.01×` |
| `mt_interleaved` (300k) | `MixedResidual_LateMatTopN_NoRLS` | *(added Wave 2)* | `late_materialized_topn` `1.321 ms` | `10` / 300k | New |
| `mt_interleaved` (300k) | `RLS_DefaultEq_QueryExecute` | `columnar_scan` `1.135 ms` | `columnar_scan` `1.049 ms` | `0` | `1.08×` (`20.5×` vs pre-sprint) |
| `mt_interleaved` (300k) | `RLS_MultiOrg_TenantIDs` | `columnar_scan` `1.373 ms` | `columnar_scan` `1.410 ms` | `0` | `0.97×` |
| `mt_interleaved` (300k) | `RLS_Declarative_ReadFilter` | `columnar_scan` `0.969 ms` | `columnar_scan` `0.920 ms` | `0` | `1.05×` |
| `mt_interleaved` (300k) | `RLS_CustomABAC_Closure` | `parallel_projected_scan` `60.533 ms` | `parallel_projected_scan` `59.431 ms` | `45` | `1.02×` |
| `mt_interleaved` (300k) | `RLS_Sidecar_GroupCount` | `query_ready_base_delta` `4.005 ms` | `query_ready_base_delta` `1.782 ms` | `0` | **`2.25×`** |
| `mt_clustered` (300k) | `RLS_DefaultEq_QueryExecute` | `columnar_scan` `0.353 ms` | `columnar_scan` `0.327 ms` | `0` | `1.08×` (`64.4×` vs pre-sprint) |
| `mt_clustered` (300k) | `RLS_Sidecar_GroupCount` | `query_ready_base_delta` `0.134 ms` | `query_ready_base_delta` `0.127 ms` | `0` | `1.05×` |
| `mt_interleaved_idx` (300k, indexed) | `NoRLS_ExplicitTenant` | `indexed_row_scan` `10.943 ms` | `columnar_scan` `0.373 ms` | `0` | **`29.36×`** |
| `mt_interleaved_idx` (300k, indexed) | `MixedResidual_IsNull_NoRLS` | `indexed_row_scan` `10.865 ms` | `columnar_scan` `0.408 ms` | `0` | **`26.64×`** |
| `mt_interleaved_idx` (300k, indexed) | `MixedResidual_IsNotNull_NoRLS` | `indexed_row_scan` `10.501 ms` | `columnar_scan` `0.347 ms` | `0` | **`30.25×`** |
| `mt_interleaved_idx` (300k, indexed) | `RLS_DefaultEq_QueryExecute` | `indexed_row_scan` `10.433 ms` | `columnar_scan` `1.208 ms` | `0` | **`8.63×`** |
| `mt_interleaved_idx` (300k, indexed) | `RLS_MultiOrg_TenantIDs` | `indexed_row_scan` `30.203 ms` | `columnar_scan` `1.512 ms` | `0` | **`19.97×`** |
| `mt_interleaved_idx` (300k, indexed) | `RLS_Declarative_ReadFilter` | `indexed_row_scan` `10.227 ms` | `columnar_scan` `0.912 ms` | `0` | **`11.21×`** |
| `mt_1m_clustered` (1M) | `NoRLS_ExplicitTenant` | `columnar_scan` `0.640 ms` | `columnar_scan` `0.482 ms` | `0` | `1.33×` |
| `mt_1m_clustered` (1M) | `RLS_DefaultEq_QueryExecute` | `columnar_scan` `0.548 ms` | `columnar_scan` `0.522 ms` | `0` | `1.05×` |
| `mt_1m_clustered` (1M) | `RLS_Sidecar_GroupCount` | `query_ready_base_delta` `0.312 ms` | `query_ready_base_delta` `0.302 ms` | `0` | `1.03×` |
| `pure_tenant_parts_colonly` | `RLS_PurePart_AggMetadata` | `column_metadata_direct` `0.172 ms` | `column_metadata_direct` `0.190 ms` | `0` | Parity (`parts_scanned=1`) |
| `pure_tenant_parts_colonly` | `RLS_PurePart_QueryExecute_Meta` | *(added Wave 2)* | `columnar_scan` (meta) `0.194 ms` | `0` | **Parity (`parts_pruned=1/1`)** |
| `covering_count_rowschema` | `RLS_CoveringIndex_Count` | `covering=true` `0.007 ms` | `covering=true` `0.007 ms` | `0` | Parity (`6 µs` min) |
| `join_semijoin_rls` | `LookupSemiJoin_ColumnarRLS` | `parallel_projected_scan` `0.249 ms` | `parallel_projected_scan` `0.174 ms` | `40` | **`1.43×`** (**`62.9×`** vs opaque `10.944 ms`) |

### Monday-Morning Burst Comparison (60 Concurrent Tenants × 2 Queries = 120 Queries)

| Dataset | Mode | Route | Wave 1 QPS (`p50`) | Wave 2 QPS (`p50` / `p95`) | Docs Read | Delta |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| `mt_interleaved` | `RLS_DefaultEq_CountSum` | `columnar_scan` | `1,193.2` (`19.86 ms`) | **`1,402.8`** (`13.26` / `40.89 ms`) | `0` | **`+18%`** |
| `mt_interleaved` | `RLS_CountOnly_QueryExecute` | `column_sidecar` | `3,451.9` (`1.92 ms`) | `3,121.7` (`1.99` / `6.34 ms`) | `0` | `-10%` |
| `mt_interleaved` | `RLS_Sidecar_GroupCount` | `query_ready_base_delta` | `4,320.8` (`1.82 ms`) | `3,671.3` (`1.87` / `5.60 ms`) | `0` | `-15%` |
| `mt_clustered` | `RLS_DefaultEq_CountSum` | `columnar_scan` | `10,975.6` (`3.73 ms`) | **`13,404.9`** (`2.85` / `6.31 ms`) | `0` | **`+22%`** |
| `mt_clustered` | `RLS_CountOnly_QueryExecute` | `column_sidecar` | `42,329.8` (`0.50 ms`) | **`42,981.6`** (`0.53` / `1.88 ms`) | `0` | `+2%` |
| `mt_clustered` | `RLS_Sidecar_GroupCount` | `query_ready_base_delta` | `49,378.2` (`0.35 ms`) | **`47,695.5`** (`0.37` / `1.37 ms`) | `0` | Parity |
| `mt_interleaved_idx` | `RLS_DefaultEq_CountSum` | `columnar_scan` | `1,097.8` (`36.85 ms`) | **`1,430.2`** (`20.11` / `62.66 ms`) | `0` | **`+30%`** |
| `mt_interleaved_idx` | `RLS_CountOnly_QueryExecute` | `column_sidecar` | `3,742.0` (`1.90 ms`) | `3,625.9` (`1.95` / `5.06 ms`) | `0` | Parity |
| `mt_interleaved_idx` | `RLS_Sidecar_GroupCount` | `query_ready_base_delta` | `4,673.3` (`1.90 ms`) | `3,728.7` (`1.89` / `4.25 ms`) | `0` | `-20%` |
| `mt_1m_clustered` (1M) | `RLS_DefaultEq_CountSum` | `columnar_scan` | `3,963.8` (`12.68 ms`) | **`4,400.6`** (`11.18` / `17.66 ms`) | `0` | **`+11%`** |
| `mt_1m_clustered` (1M) | `RLS_CountOnly_QueryExecute` | `column_sidecar` | `15,849.5` (`0.82 ms`) | `15,601.4` (`1.01` / `2.97 ms`) | `0` | Parity |
| `mt_1m_clustered` (1M) | `RLS_Sidecar_GroupCount` | `query_ready_base_delta` | `17,120.3` (`1.21 ms`) | `15,000.4` (`1.50` / `5.14 ms`) | `0` | `-12%` |

### Honest Caveats
- **Arbitrary Go `ReadPredicate` closures (`RLS_CustomABAC_Closure`)** cannot be pushed down into typedcolumn parts and still fall back fail-closed to document-level `parallel_projected_scan` (`59.4 ms` at 300k rows, `186.9 ms` at 1M rows). Expressing ABAC policies declaratively via `RLSPolicy.ReadFilter` (`RLS_Declarative_ReadFilter`) achieves full columnar pushdown (`0.371–0.920 ms`, `0` primary docs read).
- **Bound RLS integer `AVG`** intentionally declines the metadata-direct shortcut in `query` and runs via `execColumnarGroupBy` so pure-tenant and mixed/indexed layouts share identical float64 accumulation rounding (e.g., cancelling `> 2^53` integers).
- **Sidecar burst variance:** short 2–33 ms burst runs (`120` queries) show run-to-run scheduling jitter; median single-query `RLS_Sidecar_GroupCount` improved `2.25×` on `mt_interleaved` (`4.005 → 1.782 ms`) and `1.03–1.05×` on clustered datasets.

## Usage

Full `host171` scorecard run:

```sh
cd cmd/rls_columnar_bench
go run . -rows 300000 -rows-1m 1000200 -burst-conc 60 -warmup 2 -iters 8 -out /tmp/rls_bench.json
```

Quick smoke check:

```sh
cd cmd/rls_columnar_bench
go run . -rows 15000 -rows-1m 0 -warmup 1 -iters 3 -burst-conc 10
```

Temp database directories are automatically created under `os.TempDir()` and cleaned up on exit unless `-work-dir` is specified.
