# TreeDB Deep Benchmark Refresh — December 15, 2026

This note records the December 15, 2026 three-tier deep benchmark run of
[`tree-db/treedb-bench`](https://github.com/tree-db/treedb-bench) at clean `main`
revision [`9d139df16524987aa5e63ccba4e7164379fd98c1`](https://github.com/tree-db/treedb-bench/commit/9d139df16524987aa5e63ccba4e7164379fd98c1)
(`9d139df16`), pinned to [`tree-db/treedb`](https://github.com/tree-db/treedb)
engine revision [`c5ffc9394fe8f3fa2a3411c4759dbddfe610cf34`](https://github.com/tree-db/treedb/commit/c5ffc9394fe8f3fa2a3411c4759dbddfe610cf34)
(`treedb.dev v0.1.3-0.20261215104700-c5ffc9394fe8`, incorporating the `cbtree`
read/cache/WAL optimization wave and `#279` cache-line-isolated scan-window
admission), comparing TreeDB against MongoDB 9.0.8 (Docker) and SQLite WAL
across **Durable**, **Relaxed**, and **Fast** write policies on the same
bare-metal Ryzen 7 9700X / NVMe host (`36–37%` disk fill after `fstrim`,
quiesced between cells).

All three standalone HTML reports are refreshed in place:

- [Durable (`command_wal_durable` vs. MongoDB `w:1, j:true`, SQLite WAL / `FULL`)](deep_report_durable.html) — SHA-256 `d2a6df2227ae41f0649cceb62d8dbcf8c502e64de94547889ab74e309b7aa3d6`
- [Relaxed (`command_wal_relaxed` vs. MongoDB `w:1`, SQLite WAL / `NORMAL`)](deep_report_relaxed.html) — SHA-256 `fca4f1d2ba33827939900a99b66822da0909e7472b463e0f76652b02797a03e0`
- [Fast (`no_wal_fast` vs. MongoDB `w:1`, SQLite WAL / `OFF`)](deep_report_fast.html) — SHA-256 `423eeeb61913f6afbbc47b1a22ab1f10f3d1e522a8016c1bdbe7ea89ddd847f0`

Structured CSVs for all 105 million-document insert loads and the 6-run Durable
repeat check:

- [All 105 insert loads (CSV)](deep_bench_inserts_2026-12-15.csv)
- [Six Durable two-index repeat pairs (CSV)](deep_bench_durable_repeats_2026-12-15.csv)

## Summary of 1M BSON inserts (`driver-command-raw`)

Both engines received 1,000,000 BSON documents in 400 batches of 2,500 from 8
concurrent producers via the MongoDB driver (`driver-command-raw`). Every cell
retains `_id` and the `age_1` range index in addition to the listed extra
secondary indexes. **Foreground** stops at the last client acknowledgement;
**Settled** includes post-load `FlushAll()` + `Checkpoint()` (TreeDB) or
`fsync:1` (MongoDB). TreeDB wins **21/21 Foreground** and **21/21 Settled**
cells across all three write policies, scaling from `idx=0` to `idx=32`
(Relaxed and Fast decrease at every step; Durable has a small +1.5%
single-run bounce from `idx=1` to `idx=2`).

### Durable (`command_wal_durable` vs. MongoDB `w:1, j:true`)

| Extra indexes | TreeDB foreground | MongoDB foreground | FG ratio | TreeDB settled | MongoDB settled | Settled ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1,517,287 | 760,794 | 1.99× | 1,064,739 | 552,327 | 1.93× |
| 1 | 1,397,811 | 487,454 | 2.87× | 985,952 | 370,091 | 2.66× |
| 2 | 1,424,177 | 408,998 | 3.48× | 1,001,038 | 326,367 | 3.07× |
| 4 | 1,234,577 | 283,820 | 4.35× | 864,354 | 249,952 | 3.46× |
| 8 | 802,635 | 189,254 | 4.24× | 659,292 | 162,807 | 4.05× |
| 16 | 551,516 | 101,849 | 5.42× | 461,426 | 92,260 | 5.00× |
| 32 | 295,421 | 31,776 | 9.30× | 271,822 | 28,673 | 9.48× |

### Relaxed (`command_wal_relaxed` vs. MongoDB `w:1`)

| Extra indexes | TreeDB foreground | MongoDB foreground | FG ratio | TreeDB settled | MongoDB settled | Settled ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1,970,948 | 1,000,906 | 1.97× | 1,322,498 | 551,086 | 2.40× |
| 1 | 1,774,327 | 503,978 | 3.52× | 1,167,326 | 403,342 | 2.89× |
| 2 | 1,694,493 | 407,822 | 4.15× | 1,093,986 | 321,430 | 3.40× |
| 4 | 1,501,057 | 284,951 | 5.27× | 1,009,591 | 257,867 | 3.92× |
| 8 | 1,101,882 | 185,198 | 5.95× | 903,866 | 160,699 | 5.62× |
| 16 | 594,971 | 106,721 | 5.58× | 537,442 | 92,766 | 5.79× |
| 32 | 362,306 | 34,609 | 10.47× | 312,490 | 30,783 | 10.15× |

### Fast (`no_wal_fast` vs. MongoDB `w:1`)

Fast disables TreeDB's write-ahead log while MongoDB remains on `w:1` with
journaling enabled, so durability guarantees differ.

| Extra indexes | TreeDB foreground | MongoDB foreground | FG ratio | TreeDB settled | MongoDB settled | Settled ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 2,239,171 | 964,149 | 2.32× | 1,708,451 | 582,565 | 2.93× |
| 1 | 1,886,688 | 511,386 | 3.69× | 1,499,204 | 390,357 | 3.84× |
| 2 | 1,819,691 | 421,738 | 4.31× | 1,452,190 | 326,881 | 4.44× |
| 4 | 1,513,954 | 309,319 | 4.89× | 1,192,745 | 257,228 | 4.64× |
| 8 | 1,039,991 | 190,450 | 5.46× | 856,293 | 163,553 | 5.24× |
| 16 | 617,539 | 102,861 | 6.00× | 527,125 | 91,523 | 5.76× |
| 32 | 348,795 | 34,932 | 9.98× | 298,054 | 31,407 | 9.49× |

## Change since December 14

Compared with the December 14 (`d9a3aa0a7` / `treedb@96c3930a`) refresh,
`tree-db/treedb@c5ffc939` ships the `cbtree` read/cache/WAL optimization wave
(batched native-wire reads, interleaved AMAC lookup, packed route prefixes,
GF(2) zero-gap CRC, EWMA adaptive group commit, TinyLFU/scan-window admission)
plus `#279` cache-line-isolated scan-window counters:

- **Raw TreeDB engine (`unified-bench`, 800k keys):**
  - `Random Read Parallel` rose **+7.9%** (`3,173,088` → **3,422,207 ops/s**,
    `wal_on_fast` checkpoint) and **+15.9%** (`2,874,360` → **3,332,650 ops/s**,
    `wal_on_fast` no-checkpoint), while `fast` checkpoint held **5,404,264 ops/s**.
  - `Random Read Parallel Acquire Snapshot` jumped **+23.3%** (`631,720` →
    **778,815 ops/s**, `wal_on_fast` checkpoint) and **+119.2%** (`1,332,142` →
    **2,919,398 ops/s**, `wal_on_fast` no-checkpoint).
  - `Random Read Batch` rose **+12.5%** (`446,249` → **502,190 ops/s**,
    `wal_on_fast` checkpoint) and **+13.8%** (`410,393` → **467,183 ops/s**,
    `fast` checkpoint).
  - `Batch Write` rose **+4.6%** (`7,577,888` → **7,924,791 ops/s**,
    `wal_on_fast` checkpoint) and **+7.6%** (`6,973,938` → **7,506,376 ops/s**,
    `wal_on_fast` no-checkpoint), while `Batch Random` rose **+6.8%–+7.0%**
    (`5,047,380` / `5,053,336 ops/s`) and `Prefix Scan` rose **+7.2%–+7.9%**
    (`5,041,952` / `4,993,294 ops/s`).
- **Durable two-index repeat median:** rose from `971,898` (Dec 14) to
  **984,564 docs/s** (tight **±0.9%** range **975,827–993,067**, **3.18×**
  MongoDB's `310,027` median) after trimming the host NVMe (`36–37%` fill).
- **1M BSON inserts:** Durable `idx=0` settled reached **1,064,739 docs/s**
  (`+1.4%`), `idx=2` settled reached **1,001,038 docs/s** (**3.07×** MongoDB),
  `idx=16` settled rose **+7.3%** (`461,426`, **5.00×** MongoDB); Relaxed
  `idx=32` reached **362,306 FG (10.47× MongoDB)** and **312,490 settled
  (10.15× MongoDB)**; Fast `idx=0` reached **2,239,171 FG (+5.7%)** and
  **1,708,451 settled (+1.9%)**.
- **Durable two-index operations:** `Update by ID · 16 writers` held **18,450
  ops/s** (`910 µs` p95 vs. MongoDB `5,277 ops/s`, `4,584 µs` p95, **3.50×**);
  `Age range · 32 readers` hit **499,026 ops/s** (`111 µs` p95, **12.16×**
  MongoDB) on Native BSON; `Filtered count` hit **27,429 ops/s** (`52 µs` p95,
  **94.3×** MongoDB).
- **Collections vs. SQLite (`Durable`, 2 indexes):** TreeDB BSON rose **+5.6%**
  (`1,858,045 docs/s`), and TreeDB JSON reached **1,439,056 docs/s** vs. SQLite
  `474,383 docs/s` (**3.03×**).

## Repeating durable inserts

Six paired clean runs of the Durable two-extra-index load (`driver-command-raw`,
1,000,000 BSON docs, `command_wal_durable` vs. MongoDB `w:1, j:true`) are
recorded in [deep_bench_durable_repeats_2026-12-15.csv](deep_bench_durable_repeats_2026-12-15.csv):

| Run | TreeDB settled (docs/s) | TreeDB total (ms) | TreeDB WAL syncs / ms | MongoDB settled (docs/s) | MongoDB total (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 975,827 | 1,024.771 | 51 / 83.0 ms | 324,651 | 3,080.227 |
| 2 | 982,761 | 1,017.541 | 51 / 64.8 ms | 301,694 | 3,314.621 |
| 3 | 988,430 | 1,011.705 | 51 / 66.2 ms | 315,324 | 3,171.342 |
| 4 | 993,067 | 1,006.981 | 51 / 66.8 ms | 304,730 | 3,281.597 |
| 5 | 975,936 | 1,024.657 | 51 / 64.2 ms | 323,349 | 3,092.631 |
| 6 | 986,367 | 1,013.821 | 51 / 64.7 ms | 304,086 | 3,288.538 |

- **TreeDB settled:** median **984,564 docs/s** (range **975,827–993,067**).
- **MongoDB settled:** median **310,027 docs/s** (range **301,694–324,651**).

## Pipelined native-wire GetMany TCP benchmark

Measured on the same bare-metal `host111` Ryzen 7 9700X (`linux/amd64`, 16
logical CPUs) using `cmd/nativewire_pipeline_bench` (`-datasets
warm_16k,large_64k -depths 1,8,16,32 -conns 1,16 -duration 3s -warmup 500ms`,
1 KiB documents, batch size 1 doc/request, 0 errors across all cells):

| Dataset | Docs | Doc B | Conns | Depth | req/s (docs/s) | Wave p50 (µs) | Wave p95 (µs) | Wave p99 (µs) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `warm_16k` | 16,384 | 1,024 | 1 | 1 | 194,067 | 4.9 | 5.4 | 9.8 |
| `warm_16k` | 16,384 | 1,024 | 1 | 8 | 836,944 | 9.3 | 9.9 | 18.5 |
| `warm_16k` | 16,384 | 1,024 | 1 | 16 | 1,100,721 | 14.1 | 15.1 | 28.1 |
| `warm_16k` | 16,384 | 1,024 | 1 | 32 | 1,314,243 | 23.5 | 25.2 | 47.5 |
| `warm_16k` | 16,384 | 1,024 | 16 | 1 | 1,254,067 | 11.2 | 19.8 | 35.9 |
| `warm_16k` | 16,384 | 1,024 | 16 | 8 | 5,441,392 | 21.2 | 33.0 | 47.7 |
| `warm_16k` | 16,384 | 1,024 | 16 | 16 | 7,011,102 | 32.2 | 51.9 | 79.5 |
| `warm_16k` | 16,384 | 1,024 | 16 | 32 | 8,284,254 | 53.7 | 91.0 | 150.4 |
| `large_64k` | 65,536 | 1,024 | 1 | 1 | 186,310 | 5.1 | 5.7 | 10.1 |
| `large_64k` | 65,536 | 1,024 | 1 | 8 | 729,121 | 10.7 | 11.4 | 19.6 |
| `large_64k` | 65,536 | 1,024 | 1 | 16 | 917,340 | 16.9 | 18.4 | 31.0 |
| `large_64k` | 65,536 | 1,024 | 1 | 32 | 1,043,564 | 30.0 | 31.6 | 53.0 |
| `large_64k` | 65,536 | 1,024 | 16 | 1 | 1,230,574 | 11.5 | 19.8 | 34.6 |
| `large_64k` | 65,536 | 1,024 | 16 | 8 | 5,248,747 | 22.1 | 34.0 | 48.6 |
| `large_64k` | 65,536 | 1,024 | 16 | 16 | 6,638,641 | 34.5 | 54.6 | 82.9 |
| `large_64k` | 65,536 | 1,024 | 16 | 32 | 7,837,890 | 57.9 | 94.5 | 154.0 |

Pipelining scales single-connection TCP `GetMany` **6.77×** on `warm_16k`
(`194,067` → **1,314,243 docs/s**, `25.2 µs` wave p95) and **5.60×** on
`large_64k` (`186,310` → **1,043,564 docs/s**, `31.6 µs` wave p95), and reaches
**8,284,254 docs/s** (`warm_16k`) / **7,837,890 docs/s** (`large_64k`) at 16
connections × depth 32 (`91.0–94.5 µs` wave p95).
