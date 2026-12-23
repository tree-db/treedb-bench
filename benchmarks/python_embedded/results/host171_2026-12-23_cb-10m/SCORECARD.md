# A14 Qualification Scorecard — `host171` (2026-12-23, post-`A4b` raw official `hits.parquet`)

> **Status: HOLD (`B9` hold remains ACTIVE — do NOT start `B10`–`B13` until owner approves lifting `#88`).**

## Frozen SHAs & Build Metadata

- **`tree-db/treedb`**: `cb763b8c49d0f46be8be25634f1ee492f8b8d02f` (`A1`–`A11` + `A4b` `#1096` merged)
- **`tree-db/treedb-integrations`**: `b47f854aef6acdc9548692dd27cfe4adaf4f6ab0` (Draft PR `#30`; temp remote-only `replace treedb.dev` for build only — never committed)
- **`tree-db/treedb-bench`**: `0720d987a6615ad368f5dca6dd4e8013c8333c7a` (`A13` merged)
- **Wheel SHA-256**: `5dcb4589a7c18c0e7b1146eda85d5d8c58068fc3ecd11fca5a4b698dd0b78f8d` (`treedb_embedded-0.1.0-cp39-abi3-manylinux_2_34_x86_64.whl`)
- **Host**: `mikers-CyberPowerPC` (`host171`, Intel Core Ultra 5 225F, 10c, 30.4 GiB RAM, NVMe, Linux 7.0.0-48, Python 3.14.4)
- **Datasets**: **Raw unmodified official ClickBench `hits.parquet`** slices (`hits_cb-1m.parquet`, `hits_cb-10m.parquet`) — **zero ISO rewrite**
- **Execution**: Single unified `runner.py --engines treedb,duckdb,polars` invocation per tier (sequential & isolated child processes, `tries=3`, `cache_state=warm_only_no_root`, `TREEDB_COLUMN_BLOCK_CACHE_MB=512`, `GOMEMLIMIT=8GiB`)
- **Evidence**: Unified `summary.json`, `site_payload.json`, and `report.md` in both `host171_2026-12-23_cb-1m/` and `host171_2026-12-23_cb-10m/` retain all 3 engines (`treedb`, `duckdb`, `polars`) with `parity_status: "passed"` with `[tie-sensitive]` warnings (`86` comparisons across 43 query IDs per tier, `missing_coverage: []`).
  - **`cb-1m`**: **diagnostic evidence** (`retained_evidence_eligible: False` due to Stage 4C stale-binary error); `20` warnings (`10` TreeDB, `10` Polars).
  - **`cb-10m`**: **retained evidence** (`retained_evidence_eligible: True`); `15` warnings (`8` TreeDB, `7` Polars).

## `cb-1m` Results (raw `hits_cb-1m.parquet`, diagnostic evidence: `retained_evidence_eligible: False`; parity passed with 20 `[tie-sensitive]` warnings: 10 TreeDB, 10 Polars)

| Stage / Metric | B9 Baseline | A14 (`cb763b8c` + `b47f854a`) | DuckDB `2.0.1` | Polars `2.2.0` | Delta vs B9 |
| --- | ---: | ---: | ---: | ---: | ---: |
| **1. Load** (wall / RSS) | `7.97s` *(B7: `4.388s`)* | **`1.840s`** / `2.73 GiB` (`2,794.9 MiB`) | `2.852s` / `1.50 GiB` | `0.0001s` *(lazy)* | **4.33× faster**, **1.55× faster than DuckDB** |
| **2. Compact** (wall / WAL-excl) | `1.22s` / `82.6 MiB` | `1.303s` / **`78.94 MiB`** | n/a / `138.26 MiB` | n/a *(ephemeral)* | **1.75× smaller than DuckDB** |
| **3A. 10 Spotlight** *(warm)* | `0.0671s` | **`0.0624s`** | `0.1196s` | `0.1148s` | **1.92× faster than DuckDB** |
| **3A. All 43Q** *(warm)* | n/a | **`0.1684s`** | `0.2460s` | `0.3201s` | **1.46× faster than DuckDB**, **1.90× faster than Polars** |
| **3A. `Q00` / `Q22`** | n/a | **`0.000260s`** / **`0.00470s`** | `0.000264s` / `0.00802s` | `0.000481s` / `0.01490s` | Fastest overall on both |
| **3B. 1M × 8-col Extract** | `0.6867s` | **`0.0789s`** (`arrow_c_stream`, `500.0 MiB` RSS) | `0.0189s` | `0.0252s` | **8.70× faster** (`4.17×` DuckDB) |
| **4B. OLTP `CREATE INDEX`** | n/a | **`true`** (`command_wal_durable`, no caveat) | n/a | unsupported | Passed cleanly |
| **4B. OLTP Lookup / Insert (1k)** | `0.0176s` / `0.1771s` | **`0.0195s`** / **`0.1756s`** | `0.2531s` / `0.8957s` | unsupported | **13.0× / 5.1× faster than DuckDB** |
| **4C. `go_control`** | `0.0617s` *(10Q)* | `error` *(stale `v0.1.24` binary)* | skipped | skipped | Not rebuilt for `cb763b8c` |

## `cb-10m` Results (raw `hits_cb-10m.parquet`, retained evidence: `retained_evidence_eligible: True`; parity passed with 15 `[tie-sensitive]` warnings: 8 TreeDB, 7 Polars)

| Stage / Metric | B9 Baseline | A14 (`cb763b8c` + `b47f854a`) | DuckDB `2.0.1` | Polars `2.2.0` | Delta vs B9 |
| --- | ---: | ---: | ---: | ---: | ---: |
| **1. Load** (wall / RSS) | `208.38s` / `5.61 GiB` | **`15.152s`** / **`4.34 GiB`** (`4,448.2 MiB`) | `9.538s` / `8.35 GiB` | `0.0001s` *(lazy)* | **13.8× faster!**, **1.92× less RAM than DuckDB** |
| **2. Compact** (wall / WAL-excl) | `11.10s` / `1.06 GiB` | `9.848s` / **`1.01 GiB`** (`1,031.60 MiB`) | n/a / `1.67 GiB` (`1,715.01 MiB`) | n/a *(ephemeral)* | **1.13× faster**, **1.66× smaller than DuckDB** |
| **3A. 10 Spotlight** *(warm)* | `0.2153s` | **`0.2229s`** | `0.8856s` | `0.9099s` | **3.97× faster than DuckDB**, **4.08× faster than Polars** |
| **3A. All 43Q** *(warm)* | n/a | **`0.6913s`** | `1.6611s` | `2.4229s` | **2.40× faster than DuckDB**, **3.50× faster than Polars** |
| **3A. `Q00` / `Q22`** | `0.0011s` / n/a | **`0.000214s`** / `0.13799s` | `0.000309s` / `0.05952s` | `0.000544s` / `0.11681s` | `Q00` **5.1× faster** than B9 (fastest overall) |
| **3B. 1M × 8-col Extract** | `0.8582s` | **`0.1923s`** (`arrow_c_stream`, `469.0 MiB` RSS) | `0.0680s` | `0.0261s` | **4.46× faster** (`2.83×` DuckDB) |
| **4B. OLTP `CREATE INDEX`** | n/a | **`true`** (`command_wal_durable`, no caveat) | n/a | unsupported | Passed cleanly |
| **4B. OLTP Lookup / Insert (1k)** | n/a | **`0.0203s`** / **`0.1820s`** | `0.2567s` / `0.8915s` | unsupported | **12.7× / 4.90× faster than DuckDB** |

### Top Slowest `cb-10m` Queries (warm median of 3)

`Q22`: `0.13799s` (DuckDB `0.05952s`, 0.43×) | `Q18`: `0.05209s` (1.46×) | `Q28`: `0.04808s` (11.73×) | `Q32`: `0.04279s` (3.05×) | `Q33`: `0.03979s` (2.92×) | `Q34`: `0.03661s` (3.54×) | `Q09`: `0.02667s` (1.08×) | `Q13`: `0.02132s` (2.05×) | `Q16`: `0.02013s` (2.10×) | `Q23`: `0.01954s` (1.79×)

## Issue #95 Exit Criteria Checklist

| Exit Criterion | Status | Observed |
| --- | :---: | --- |
| `cb-10m` Load isolated `<= 45s` (CPU `>= 6/10` cores, `TotalAlloc <= 40 GiB`) | **PARTIAL** | Wall **`15.152s <= 45s` (PASS)**; CPU & `TotalAlloc` NOT MEASURED (`runner.py` does not emit them) |
| `cb-1m` Load Peak RSS `<= 2.0 GiB` | **FAIL** | `2.73 GiB` (`2,794.9 MiB`) |
| `cb-1m` `--memory-limit-gb 4` survival (zero OOM) | **SKIPPED** | `skipped_unsupported` on `host171` (systemd cgroup v2 delegation requires interactive auth) |
| Raw official `hits.parquet` 10/10 & 43/43 parity | **PASS (with warnings)** | **Fixed by `A4b` (`cb763b8c`)!** `cb-1m`: `passed` with `20` `[tie-sensitive]` warnings (`10` TreeDB, `10` Polars; `86` comparisons, `0` missing; `retained_evidence_eligible: False`); `cb-10m`: `passed` with `15` `[tie-sensitive]` warnings (`8` TreeDB, `7` Polars; `86` comparisons, `0` missing; `retained_evidence_eligible: True`) |
| `cb-10m` Compact `<= 6.0s` | **FAIL** | `9.848s` |
| `cb-10m` Compact disk WAL-excl `<= 1.06 GiB` | **PASS** | `1.01 GiB` (`1,031.60 MiB`) |
| `cb-10m` `Q00 <= 0.00020s` (Go) | **PARTIAL** | Python+CABI measured `0.000214s` (fastest overall, beats DuckDB `0.000309s`); Go-native `cb-10m` not run |
| `cb-10m` `Q22 <= 0.055s` | **FAIL** | `0.13799s` |
| `cb-10m` All-43 warm sum `<= 0.45s` | **FAIL** | `0.6913s` (still **2.40× faster** than DuckDB `1.6611s`) |
| `cb-1m` Stage 3B 1M × 8-col `<= 0.08s` (`<= 4×` DuckDB) | **PARTIAL** | **`0.0789s` (`<= 0.08s` PASS!)**, `4.17×` DuckDB `0.0189s` |
| `stage3b` live heap `<= 768 MB` under `BLOCK_CACHE_MB=512` | **UNVERIFIED** | No `pprof` live-heap profile retained (peak RSS context: `cb-1m` `500.0 MiB`, `cb-10m` `469.0 MiB`) |
| `cb-1m` Stage 4B `CREATE INDEX` under `command_wal_durable` | **PASS** | `secondary_index_created: true` (`secondary_index_caveat: null`) on both `cb-1m` and `cb-10m` |
| Commit compact artifacts via PR, clean `host171`, release lease | **PASS** | This PR (all 3 engines retained in `summary.json`, `site_payload.json`, `report.md`) |
| HOLD before `B10`–`B13` until owner approves lifting `#88` | **HOLD** | Active |
