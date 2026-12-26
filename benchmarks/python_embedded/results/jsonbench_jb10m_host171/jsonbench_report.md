# JSONBench Bluesky Python Embedded Results (`jb-10m`)

- **Input NDJSON:** `4633.4 MiB` (`/home/mikers/pybench-b6/data/bluesky_jb-10m.jsonl`)
- **Parity Status (vs. DuckDB):** `ok` (5 queries checked)
- **Host:** `Intel(R) Core(TM) Ultra 5 225F` (10 cores, 30.4 GiB RAM)

## Summary Scorecard

| Engine | Stage 1 Load (s) | Stage 2 Compact (s) | Disk WAL-excl (MiB) | Disk Total (MiB) | Q1-Q5 Sum (s) | Stage 3B Extract (s) | Stage 4B Lookups (ops/s) | Stage 4B Inserts (ops/s) | Peak RSS Max (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `treedb` | 7.344 | 1.755 | 1048.5 | 1052.5 | 0.0360 | 0.0122 | — | — | 11257.0 |
| `treedb:agg_meta` | 7.044 | 3.169 | 1049.7 | 1053.7 | 0.0248 | 0.0116 | — | — | 7527.5 |
| `duckdb` | 22.052 | 0.040 | 2698.5 | 2698.5 | 8.8734 | 0.3334 | — | — | 6681.3 |
| `duckdb:json_view` | — | — | — | — | 12.0948 | 1.5052 | — | — | 1500.2 |
| `polars` | — | — | — | — | 7.8695 | 0.2052 | — | — | 5342.5 |

## Per-Query Median Latency (seconds, Stage 3A)

| Engine | Q1 | Q2 | Q3 | Q4 | Q5 | Sum |
|---|---:|---:|---:|---:|---:|---:|
| `treedb` | 0.0011 | 0.0110 | 0.0100 | 0.0004 | 0.0134 | **0.0360** |
| `treedb:agg_meta` | 0.0004 | 0.0105 | 0.0005 | 0.0002 | 0.0131 | **0.0248** |
| `duckdb` | 0.4564 | 2.6173 | 2.6131 | 1.5585 | 1.6281 | **8.8734** |
| `duckdb:json_view` | 1.0319 | 3.2652 | 3.2791 | 2.2294 | 2.2892 | **12.0948** |
| `polars` | 1.3775 | 1.7945 | 1.5483 | 1.5788 | 1.5703 | **7.8695** |
