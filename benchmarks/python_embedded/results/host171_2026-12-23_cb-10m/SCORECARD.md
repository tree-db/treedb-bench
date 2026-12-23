# A14 Qualification Scorecard — `host171` (2026-12-23)

> **Status: HOLD (`B9` hold remains ACTIVE — do NOT start `B10`–`B13`).**

## Frozen SHAs & Build Metadata

- **`tree-db/treedb`**: `bc9008b830b8d3757e12d5c410304330d79caefc` (`A1`–`A11` merged)
- **`tree-db/treedb-integrations`**: `b47f854aef6acdc9548692dd27cfe4adaf4f6ab0` (Draft PR `#30`; temp remote-only `replace treedb.dev` for build only — never committed)
- **`tree-db/treedb-bench`**: `0720d987a6615ad368f5dca6dd4e8013c8333c7a` (`A13` merged)
- **Wheel SHA-256**: `07a8602b67b311c5450f1982663502b279cb034cb474fab5f06a5545d4d988a3` (`treedb_embedded-0.1.0-cp39-abi3-manylinux_2_34_x86_64.whl`)
- **Host**: `mikers-CyberPowerPC` (`host171`, Intel Core Ultra 5 225F, 10c, 30.4 GiB RAM, NVMe, Linux 7.0.0-48, Python 3.14.4)
- **Execution**: Sequential & isolated (`tries=3`, `cache_state=warm_only_no_root`, `TREEDB_COLUMN_BLOCK_CACHE_MB=512`, `GOMEMLIMIT=8GiB`)
- **Comparators**: `duckdb 2.0.1`, `polars 2.2.0` (`pyarrow 27.0.0`)

## Raw Official `hits.parquet` Blocker (`FAIL`)

`treedb` Stage 1 load on **raw unmodified `hits_cb-1m.parquet`** failed immediately:

```
SQLError: collections: /home/mikers/pybench-b6/data/hits_cb-1m.parquet (row group 8, row 1): column "EventTime" expects string, got parquet INT64
```

**Root cause:** `collections/ingest_parquet.go:820` in `tree-db/treedb@bc9008b8`:
```go
temporalTargets := buildParquetTemporalTargets(schema)
```
For `ENGINE = column` tables, `schema == nil` and `declared != nil`, so `buildParquetTemporalTargets(schema)` always returns `nil`. Consequently `n.temporalTarget` is always `pqTemporalNone` in `decodeParquetLeafToDeclaredValue` (line 5497) for column tables.

Full ISO-typed (`hits_cb-1m_iso.parquet` / `hits_cb-10m_iso.parquet`) runs were executed right after to measure `A1`–`A13` performance across all stages.

## `cb-1m` Results (ISO-typed `hits_cb-1m_iso.parquet`, 43/43 parity passed)

| Stage / Metric | B9 Baseline | A14 (`bc9008b8` + `b47f854a`) | DuckDB `2.0.1` | Polars `2.2.0` | Delta vs B9 |
| --- | ---: | ---: | ---: | ---: | ---: |
| **1. Load** (wall / RSS) | `7.97s` / `5xx MiB` *(B7: `4.388s`)* | **`1.759s`** / `2.49 GiB` (`2,676.7 MB`) | `3.098s` / `1.66 GiB` | `0.0001s` *(lazy)* | **4.53× faster** (vs B9), **1.76× faster than DuckDB** |
| **2. Compact** (wall / WAL-excl) | `1.22s` / `82.6 MiB` | `1.232s` / **`78.6 MiB`** (`82.40 MB`) | n/a / `144.8 MiB` | n/a *(ephemeral)* | **1.84× smaller than DuckDB** |
| **3A. 10 Spotlight** *(warm)* | `0.0671s` | **`0.0668s`** | `0.1202s` | `0.4570s` | **1.80× faster than DuckDB** |
| **3A. All 43Q** *(warm)* | n/a | **`0.1709s`** *(Go 4C: `0.1466s`)* | `0.2499s` | `1.1687s` | **1.46× faster than DuckDB** |
| **3A. `Q00` / `Q22`** | n/a | **`0.000250s`** / **`0.00468s`** | `0.000315s` / `0.00781s` | `0.000482s` / `0.01571s` | Fastest on both |
| **3B. 1M × 8-col Extract** | `0.6867s` | **`0.0894s`** (`arrow_c_stream`, `526.6 MB` RSS) | `0.0180s` | `0.0214s` | **7.68× faster** (4.97× DuckDB) |
| **4B. OLTP `CREATE INDEX`** | n/a | **`true`** (`command_wal_v2`, no caveat) | n/a | unsupported | Passed cleanly |
| **4B. OLTP Lookup / Insert (1k)** | `0.0176s` / `0.1771s` | **`0.0206s`** / **`0.1745s`** | `0.2546s` / `0.8880s` | unsupported | **12.3× / 5.1× faster than DuckDB** |
| **`--memory-limit-gb 4`** | n/a | `skipped_unsupported` *(cgroup v2 auth)* | n/a | n/a | Host limitation |

## `cb-10m` Results (ISO-typed `hits_cb-10m_iso.parquet`, 43/43 parity exact)

| Stage / Metric | B9 Baseline | A14 (`bc9008b8` + `b47f854a`) | DuckDB `2.0.1` | Polars `2.2.0` | Delta vs B9 |
| --- | ---: | ---: | ---: | ---: | ---: |
| **1. Load** (wall / RSS) | `208.38s` / `5.61 GiB` | **`15.087s`** / **`4.44 GiB`** (`4,544.8 MiB`) | `12.824s` / `8.16 GiB` | `0.0020s` *(lazy)* | **13.8× faster!**, **1.84× less RAM than DuckDB** |
| **2. Compact** (wall / WAL-excl) | `11.10s` / `1.06 GiB` | `9.801s` / **`1.01 GiB`** (`1,031.49 MiB`) | n/a / `1.74 GiB` | n/a *(ephemeral)* | **1.13× faster**, **1.73× smaller than DuckDB** |
| **3A. 10 Spotlight** *(warm)* | `0.2153s` | **`0.2241s`** | `0.9006s` | `1.8042s` | **4.02× faster than DuckDB** |
| **3A. All 43Q** *(warm)* | n/a | **`0.7046s`** | `1.6799s` | `4.9315s` | **2.38× faster than DuckDB** |
| **3A. `Q00` / `Q22`** | `0.0011s` / n/a | **`0.000233s`** / `0.13661s` | `0.000353s` / `0.06153s` | `0.000526s` / `0.11301s` | `Q00` **4.7× faster** than B9 (fastest overall) |
| **3B. 1M × 8-col Extract** | `0.8582s` | **`0.1906s`** (`arrow_c_stream`, `435.9 MiB` RSS) | `0.0731s` | `0.0290s` | **4.50× faster** (2.61× DuckDB) |
| **4B. OLTP `CREATE INDEX`** | n/a | **`true`** (`command_wal_v2`, no caveat) | n/a | unsupported | Passed cleanly |
| **4B. OLTP Lookup / Insert (1k)** | n/a | **`0.0195s`** / **`0.1836s`** | `0.2576s` / `0.8848s` | unsupported | **13.2× / 4.82× faster than DuckDB** |

### Top Slowest `cb-10m` Queries (warm median of 3)

`Q22`: `0.13661s` (DuckDB `0.06153s`, 0.45×) | `Q18`: `0.04873s` (1.54×) | `Q28`: `0.04385s` (13.09×) | `Q32`: `0.04047s` (3.26×) | `Q34`: `0.03895s` (3.33×) | `Q33`: `0.03718s` (3.23×) | `Q09`: `0.03112s` (0.96×) | `Q23`: `0.02444s` (1.51×) | `Q20`: `0.02115s` (1.83×) | `Q16`: `0.01986s` (2.10×)

## Issue #95 Exit Criteria Checklist

| Exit Criterion | Status | Observed |
| --- | :---: | --- |
| `cb-10m` Load isolated `<= 45s` | **PASS** | `15.087s` (CPU/TotalAlloc not emitted by `runner.py`) |
| `cb-1m` Load Peak RSS `<= 2.0 GiB` | **FAIL** | `2.49 GiB` (`2,676.7 MB`) |
| `cb-1m` `--memory-limit-gb 4` survival (zero OOM) | **SKIPPED** | `skipped_unsupported` (systemd cgroup v2 requires interactive auth on `host171`) |
| Raw official `hits.parquet` 10/10 & 43/43 parity | **FAIL** | `EventTime expects string, got parquet INT64` (`ingest_parquet.go:820` `schema == nil` for column tables); ISO copy passes 43/43 on both `cb-1m` & `cb-10m` |
| `cb-10m` Compact `<= 6.0s` | **FAIL** | `9.801s` |
| `cb-10m` Compact disk WAL-excl `<= 1.06 GiB` | **PASS** | `1.01 GiB` (`1,031.49 MiB`) |
| `cb-10m` `Q00 <= 0.00020s` (Go) | **PARTIAL** | Python+CABI measured `0.000233s` (beats DuckDB `0.000353s`); Go-native `cb-10m` not built/run |
| `cb-10m` `Q22 <= 0.055s` | **FAIL** | `0.13661s` |
| `cb-10m` All-43 warm sum `<= 0.45s` | **FAIL** | `0.7046s` (still **2.38× faster** than DuckDB `1.6799s`) |
| `cb-1m` Stage 3B 1M × 8-col `<= 0.08s` (`<= 4×` DuckDB) | **FAIL** | `0.0894s` (`4.97×` DuckDB `0.0180s`) |
| `stage3b` live heap / RSS `<= 768 MB` under `BLOCK_CACHE_MB=512` | **PASS** | `cb-1m` RSS `526.6 MB`; `cb-10m` RSS `435.9 MiB` |
| `cb-1m` Stage 4B `CREATE INDEX` under `command_wal_v2` | **PASS** | `secondary_index_created: true` (`secondary_index_caveat: null`) on both `cb-1m` and `cb-10m` |
| Commit compact artifacts via PR, clean `host171`, release lease | **PASS** | This PR |
| HOLD before `B10`–`B13` until owner approves lifting `#88` | **HOLD** | Active |
