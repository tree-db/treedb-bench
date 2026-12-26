# JSONBench Bluesky Python Embedded Results (`jb-1m`)

- **Input NDJSON:** `458.5 MiB` (`/home/mikers/pybench-b6/data/bluesky_jb-1m.jsonl`)
- **Parity Status (vs. DuckDB):** `ok` (5 queries checked)
- **Host:** `Intel(R) Core(TM) Ultra 5 225F` (10 cores, 30.4 GiB RAM)

## Summary Scorecard

| Engine | Stage 1 Load (s) | Stage 2 Compact (s) | Disk WAL-excl (MiB) | Disk Total (MiB) | Q1-Q5 Sum (s) | Stage 3B Extract (s) | Stage 4B Lookups (ops/s) | Stage 4B Inserts (ops/s) | Peak RSS Max (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `treedb` | 1.228 | 0.300 | 103.4 | 107.4 | 0.0062 | 0.0128 | 46962 | 5797 | 3984.7 |
| `treedb:agg_meta` | 1.133 | 0.615 | 104.2 | 108.2 | 0.0077 | 0.0127 | 32525 | 5448 | 3498.0 |
| `duckdb` | 2.852 | 0.041 | 241.0 | 241.0 | 0.9190 | 0.2758 | 3664 | 1383 | 1498.5 |
| `duckdb:json_view` | — | — | — | — | 1.3216 | 0.3581 | — | — | 1184.9 |
| `polars` | — | — | — | — | 0.7969 | 0.2077 | — | — | 1151.2 |
| `sqlite` | 1.746 | 1.297 | 501.7 | 501.7 | 5.6536 | 1.8116 | 381695 | 3988 | 1123.7 |

## Per-Query Median Latency (seconds, Stage 3A)

| Engine | Q1 | Q2 | Q3 | Q4 | Q5 | Sum |
|---|---:|---:|---:|---:|---:|---:|
| `treedb` | 0.0003 | 0.0012 | 0.0010 | 0.0002 | 0.0035 | **0.0062** |
| `treedb:agg_meta` | 0.0001 | 0.0034 | 0.0002 | 0.0002 | 0.0038 | **0.0077** |
| `duckdb` | 0.0528 | 0.2684 | 0.2696 | 0.1617 | 0.1665 | **0.9190** |
| `duckdb:json_view` | 0.1124 | 0.3639 | 0.3550 | 0.2434 | 0.2469 | **1.3216** |
| `polars` | 0.1381 | 0.1830 | 0.1551 | 0.1606 | 0.1600 | **0.7969** |
| `sqlite` | 1.0194 | 1.8976 | 1.1577 | 0.7819 | 0.7970 | **5.6536** |
