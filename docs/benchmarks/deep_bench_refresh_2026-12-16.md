# TreeDB Deep Benchmark Refresh — December 16, 2026 (Wave 10 + Wave 11 / `v0.1.10`)

This note records the December 16, 2026 three-tier deep benchmark run of
[`tree-db/treedb-bench`](https://github.com/tree-db/treedb-bench) at clean `main`
revision [`bb26ca748fbec6a2fe5d2b26dc447d482382dac2`](https://github.com/tree-db/treedb-bench/commit/bb26ca748fbec6a2fe5d2b26dc447d482382dac2)
(`bb26ca748`), pinned to [`tree-db/treedb`](https://github.com/tree-db/treedb)
engine release [`v0.1.10`](https://github.com/tree-db/treedb/commit/3df8e13ccb07e31dae46fe98f28ec8e7eaaa90c4)
(`3df8e13cc`, incorporating Wave 10 tiered MinLZ outer leaves, zero-alloc
bulk insert preimage pooling, cursor-cached scans, and async writeback; Wave 11
semantic auto-compression `internal/compresspolicy` across Gen 0, Gen ≥ 1/Cold
compact, and columnar/RowStore; plus `#421` leaf-pack frame coalescing and
`#426`/`#429`/`#437`), comparing TreeDB against MongoDB 9.0.8 (Docker) and
SQLite WAL across **Durable**, **Relaxed**, and **Fast** write policies on the
same bare-metal Ryzen 7 9700X / NVMe host (`46–47%` disk fill after `fstrim`,
quiesced between tiers).

All three standalone HTML reports are refreshed in place:

- [Durable (`command_wal_durable` vs. MongoDB `w:1, j:true`, SQLite WAL / `FULL`)](deep_report_durable.html) — SHA-256 `5125e7b6d48546d2a83bdabd9b9595aeaf8e4071219a09d403c185aa6605ee7f`
- [Relaxed (`command_wal_relaxed` vs. MongoDB `w:1`, SQLite WAL / `NORMAL`)](deep_report_relaxed.html) — SHA-256 `79a1e3736bc31a703031456dca26a0d458d792c15868ea71649294a35323c9f4`
- [Fast (`no_wal_fast` vs. MongoDB `w:1`, SQLite WAL / `OFF`)](deep_report_fast.html) — SHA-256 `0d1cb1ae266dd2087a158957b11d4bb9a7eb5dd84671d3f9acadcc1263be67f9`

Structured CSVs for all 105 million-document insert loads and the 6-run Durable
repeat check:

- [All 105 insert loads (CSV)](deep_bench_inserts_2026-12-16.csv)
- [Six Durable two-index repeat pairs (CSV)](deep_bench_durable_repeats_2026-12-16.csv)

## Summary of 1M BSON inserts (`driver-command-raw`)

Both engines received 1,000,000 BSON documents in 400 batches of 2,500 from 8
concurrent producers via the MongoDB driver (`driver-command-raw`). Every cell
retains `_id` and the `age_1` range index in addition to the listed extra
secondary indexes. **Foreground** stops at the last client acknowledgement;
**Settled** includes post-load `FlushAll()` + `Checkpoint()` (TreeDB) or
`fsync:1` (MongoDB). TreeDB wins **21/21 Foreground** and **21/21 Settled**
cells across all three write policies with strictly monotonic settled scaling
from `idx=0` to `idx=32`.

### Durable (`command_wal_durable` vs. MongoDB `w:1, j:true`)

| Extra indexes | TreeDB foreground | MongoDB foreground | FG ratio | TreeDB settled | MongoDB settled | Settled ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1,619,138 | 777,612 | 2.08× | 1,219,309 | 565,601 | 2.16× |
| 1 | 1,408,789 | 466,833 | 3.02× | 1,086,616 | 378,635 | 2.87× |
| 2 | 1,350,347 | 387,544 | 3.48× | 1,033,671 | 325,822 | 3.17× |
| 4 | 1,186,434 | 272,130 | 4.36× | 918,891 | 240,618 | 3.82× |
| 8 | 939,621 | 186,246 | 5.05× | 810,129 | 159,275 | 5.09× |
| 16 | 558,204 | 96,577 | 5.78× | 461,453 | 87,556 | 5.27× |
| 32 | 337,576 | 35,445 | 9.52× | 303,674 | 32,280 | 9.41× |

### Relaxed (`command_wal_relaxed` vs. MongoDB `w:1`)

| Extra indexes | TreeDB foreground | MongoDB foreground | FG ratio | TreeDB settled | MongoDB settled | Settled ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1,944,189 | 958,012 | 2.03× | 1,395,154 | 608,877 | 2.29× |
| 1 | 1,753,605 | 493,315 | 3.55× | 1,248,897 | 388,564 | 3.21× |
| 2 | 1,784,222 | 420,405 | 4.24× | 1,240,877 | 329,574 | 3.77× |
| 4 | 1,478,925 | 295,617 | 5.00× | 1,073,901 | 255,375 | 4.21× |
| 8 | 1,060,987 | 180,008 | 5.89× | 893,977 | 156,152 | 5.73× |
| 16 | 550,685 | 102,222 | 5.39× | 482,606 | 91,291 | 5.29× |
| 32 | 359,583 | 43,464 | 8.27× | 319,645 | 38,244 | 8.36× |

### Fast (`no_wal_fast` vs. MongoDB `w:1`)

Fast disables TreeDB's write-ahead log while MongoDB remains on `w:1` with
journaling enabled, so durability guarantees differ.

| Extra indexes | TreeDB foreground | MongoDB foreground | FG ratio | TreeDB settled | MongoDB settled | Settled ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 2,332,081 | 946,115 | 2.46× | 1,909,521 | 610,704 | 3.13× |
| 1 | 1,898,846 | 518,595 | 3.66× | 1,600,235 | 416,469 | 3.84× |
| 2 | 1,804,214 | 428,460 | 4.21× | 1,537,776 | 325,671 | 4.72× |
| 4 | 1,453,030 | 298,582 | 4.87× | 1,252,675 | 261,518 | 4.79× |
| 8 | 1,050,966 | 185,919 | 5.65× | 901,761 | 159,560 | 5.65× |
| 16 | 638,449 | 100,360 | 6.36× | 564,305 | 89,979 | 6.27× |
| 32 | 414,150 | 52,620 | 7.87× | 362,798 | 47,341 | 7.66× |

## Change since December 15 (`treedb@c5ffc939`)

Compared with the December 15 (`9d139df16` / `treedb@c5ffc939`) three-tier
refresh, `treedb v0.1.10` (`3df8e13cc`) adds Wave 10 (`#303`–`#306`,
`#346`), Wave 11 semantic auto-compression (`#362`, `#368`, `#407`, `#402`,
`#411`, `#421`), and `#426`/`#429`/`#437`:

- **Durable 1M BSON settled inserts:** strictly monotonic from `idx=0` to
  `idx=32` (`+0.0%` to `+22.9%` over Dec 15; flat at `idx=16` and `+3.3%` to
  `+22.9%` across the other six index counts):
  - `idx=0`: `1,064,739` → **1,219,309 docs/s (+14.5%, 2.16× MongoDB)**
  - `idx=1`: `985,952` → **1,086,616 docs/s (+10.2%, 2.87× MongoDB)**
  - `idx=2`: `1,001,038` → **1,033,671 docs/s (+3.3%, 3.17× MongoDB)**
  - `idx=4`: `864,354` → **918,891 docs/s (+6.3%, 3.82× MongoDB)**
  - `idx=8`: `659,292` → **810,129 docs/s (+22.9%, 5.09× MongoDB)**
  - `idx=16`: `461,426` → **461,453 docs/s (+0.0%, 5.27× MongoDB)**
  - `idx=32`: `271,822` → **303,674 docs/s (+11.7%, 9.41× MongoDB)**
- **Relaxed 1M BSON settled inserts:** `idx=0` rose **+5.5%** (**1,395,154**),
  `idx=1` rose **+7.0%** (**1,248,897**), `idx=2` rose **+13.4%**
  (**1,240,877**, **3.77×** MongoDB), `idx=4` rose **+6.4%** (**1,073,901**,
  **4.21×** MongoDB), and `idx=32` rose **+2.3%** (**319,645**, **8.36×**
  MongoDB), while `idx=8` was `-1.1%` (`893,977`, **5.73×** MongoDB) and
  `idx=16` was `-10.2%` (`482,606`, **5.29×** MongoDB).
- **Fast 1M BSON settled inserts:** improved across all 7 index counts
  (`+5.0%` to `+21.7%`), led by `idx=0` (**1,909,521**, **+11.8%**, **3.13×**
  MongoDB), `idx=2` (**1,537,776**, **+5.9%**, **4.72×** MongoDB), and `idx=32`
  (**362,798**, **+21.7%**, **7.66×** MongoDB).
- **Durable two-index repeat median:** rose from `984,564` (Dec 15) to
  **1,013,636 docs/s** (range **995,881–1,057,814**,
  **3.12×** MongoDB's `324,774` median), with 51 verified
  `fdatasync` calls (`63.3–82.5 ms`, `0` errors) per run.
- **Collections vs. SQLite (`Durable`, 2 indexes):** TreeDB BSON rose **+4.7%**
  to **1,945,147 docs/s** (**3.78×** SQLite Native
  `514,403`), and TreeDB JSON rose **+7.5%** to **1,546,790 docs/s**
  (**3.24×** SQLite JSON `477,327`).
- **Raw TreeDB engine (`unified-bench`, 800k keys):** on `wal_on_fast`,
  `Batch Write` jumped **+35.8%** with checkpoint between tests
  (**10,762,205** vs. Dec 15 `7,924,791`) and **+39.4%** without checkpoint
  (**10,463,799** vs. Dec 15 `7,506,376`); `Batch Random` rose **+29.5%**
  checkpoint (**6,538,548** vs. `5,047,380`) and **+27.7%** no-checkpoint
  (**6,450,845** vs. `5,053,336`); and `Prefix Scan` reached **5,286,767**
  checkpoint (`+4.9%` vs. `5,041,952`) and **5,244,437** no-checkpoint
  (`+7.3%` vs. `4,886,810`).

## Repeating durable inserts

Six paired clean runs of the Durable two-extra-index load (`driver-command-raw`,
1,000,000 BSON docs, `command_wal_durable` vs. MongoDB `w:1, j:true`) at exact
revision `bb26ca748fbec6a2fe5d2b26dc447d482382dac2` (`treedb v0.1.10`) are recorded in
[deep_bench_durable_repeats_2026-12-16.csv](deep_bench_durable_repeats_2026-12-16.csv):

| Run | TreeDB settled (docs/s) | TreeDB total (ms) | TreeDB WAL syncs / ms | MongoDB settled (docs/s) | MongoDB total (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,057,814 | 945.346 | 51 / 63.3 ms | 318,753 | 3,137.228 |
| 2 | 1,018,876 | 981.473 | 51 / 66.7 ms | 324,561 | 3,081.086 |
| 3 | 1,008,397 | 991.673 | 51 / 64.8 ms | 326,090 | 3,066.637 |
| 4 | 995,881 | 1,004.135 | 51 / 82.5 ms | 315,836 | 3,166.202 |
| 5 | 1,023,033 | 977.485 | 51 / 63.5 ms | 324,986 | 3,077.053 |
| 6 | 1,005,178 | 994.849 | 51 / 64.5 ms | 327,881 | 3,049.884 |

- **TreeDB settled:** median **1,013,636 docs/s** (range **995,881–1,057,814**).
- **MongoDB settled:** median **324,774 docs/s** (range **315,836–327,881**).
