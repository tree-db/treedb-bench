# TreeDB Deep Benchmark Refresh — December 14, 2026

This note records the December 14, 2026 three-tier deep benchmark run of
[`tree-db/treedb-bench`](https://github.com/tree-db/treedb-bench) at clean `main`
revision [`d9a3aa0a7b4345bf068b7711ccab5efc7a7df4cb`](https://github.com/tree-db/treedb-bench/commit/d9a3aa0a7b4345bf068b7711ccab5efc7a7df4cb)
(`d9a3aa0a7`), pinned to [`tree-db/treedb`](https://github.com/tree-db/treedb)
engine revision [`96c3930a010959507a06975bec32bc5775592d22`](https://github.com/tree-db/treedb/commit/96c3930a010959507a06975bec32bc5775592d22)
(`treedb.dev v0.1.3-0.20261214125929-96c3930a0109`, incorporating Wave 6 PRs
`#41`, `#44`, `#49`, `#55`, `#62`, `#65`, `#66` and Wave 6B PR `#74`), comparing
TreeDB against MongoDB 9.0.8 (Docker) and SQLite WAL across **Durable**,
**Relaxed**, and **Fast** write policies on the same bare-metal Ryzen 7 9700X /
NVMe host (`83–84%` disk fill, quiesced between cells).

> **Provenance note:** Raw-engine (`unified-bench`) and MongoDB gateway sections
> ran at `tree-db/treedb-bench@be588a535c4c1d0825e0e4af0204acf9d6a76ffa`;
> `collections_sqlite_canonical_1m` (adding the SQLite comparator) and the 6
> Durable `idx=2` repeat pairs ran at `d9a3aa0a7b4345bf068b7711ccab5efc7a7df4cb`.
> The sole diff between `be588a535` and `d9a3aa0a7` is
> `collections_comparators/sqlite_bench_helpers_test.go` + CI coverage, with
> identical `go.mod` / `treedb.dev@96c3930a` and identical raw/Mongo binaries.

All three standalone HTML reports are refreshed in place:

- [Durable (`command_wal_durable` vs. MongoDB `w:1, j:true`, SQLite WAL / `FULL`)](deep_report_durable.html) — SHA-256 `c87eb9802136780509ba9882197c8ab005de425af6a9c643852425bddb9d5f74`
- [Relaxed (`command_wal_relaxed` vs. MongoDB `w:1`, SQLite WAL / `NORMAL`)](deep_report_relaxed.html) — SHA-256 `cea6db894d93cf49866b17aa9daa0001aadb0e4a0b884b85288e32f78a4d705d`
- [Fast (`no_wal_fast` vs. MongoDB `w:1`, SQLite WAL / `OFF`)](deep_report_fast.html) — SHA-256 `eaa9929fb673d5fe693df57c8853c8720a2de40891574bf7f09579ad7be2e1b3`

Structured CSVs for all 105 million-document insert loads and the 6-run Durable
repeat check:

- [All 105 insert loads (CSV)](deep_bench_inserts_2026-12-14.csv)
- [Six Durable two-index repeat pairs (CSV)](deep_bench_durable_repeats_2026-12-14.csv)

## Summary of 1M BSON inserts (`driver-command-raw`)

Both engines received 1,000,000 BSON documents in 400 batches of 2,500 from 8
concurrent producers via the MongoDB driver (`driver-command-raw`). Every cell
retains `_id` and the `age_1` range index in addition to the listed extra
secondary indexes. **Foreground** stops at the last client acknowledgement;
**Settled** includes post-load `FlushAll()` + `Checkpoint()` (TreeDB) or
`fsync:1` (MongoDB). TreeDB wins **21/21 Foreground** and **21/21 Settled**
cells across all three write policies, with strict `Fast > Relaxed > Durable`
ordering on all 7/7 Settled index counts.

### Durable (`command_wal_durable` vs. MongoDB `w:1, j:true`)

| Extra indexes | TreeDB foreground | MongoDB foreground | FG ratio | TreeDB settled | MongoDB settled | Settled ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1,479,081 | 787,902 | 1.88× | 1,049,795 | 536,892 | 1.96× |
| 1 | 1,471,275 | 478,638 | 3.07× | 1,045,592 | 346,841 | 3.01× |
| 2 | 1,425,028 | 401,650 | 3.55× | 993,802 | 325,491 | 3.05× |
| 4 | 1,261,459 | 282,656 | 4.46× | 894,361 | 246,037 | 3.64× |
| 8 | 817,772 | 183,736 | 4.45× | 694,211 | 158,578 | 4.38× |
| 16 | 478,627 | 103,005 | 4.65× | 429,954 | 93,008 | 4.62× |
| 32 | 325,033 | 39,413 | 8.25× | 293,846 | 34,989 | 8.40× |

### Relaxed (`command_wal_relaxed` vs. MongoDB `w:1`)

| Extra indexes | TreeDB foreground | MongoDB foreground | FG ratio | TreeDB settled | MongoDB settled | Settled ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 2,065,695 | 985,412 | 2.10× | 1,274,129 | 623,817 | 2.04× |
| 1 | 1,707,048 | 508,404 | 3.36× | 1,138,772 | 403,483 | 2.82× |
| 2 | 1,807,995 | 429,210 | 4.21× | 1,201,479 | 302,834 | 3.97× |
| 4 | 1,557,444 | 301,420 | 5.17× | 1,036,407 | 256,521 | 4.04× |
| 8 | 1,164,697 | 189,568 | 6.14× | 822,219 | 164,838 | 4.99× |
| 16 | 574,252 | 103,588 | 5.54× | 495,693 | 92,663 | 5.35× |
| 32 | 335,691 | 37,996 | 8.83× | 295,075 | 33,745 | 8.74× |

### Fast (`no_wal_fast` vs. MongoDB `w:1`)

Fast disables TreeDB's write-ahead log while MongoDB remains on `w:1` with
journaling enabled, so durability guarantees differ.

| Extra indexes | TreeDB foreground | MongoDB foreground | FG ratio | TreeDB settled | MongoDB settled | Settled ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 2,118,487 | 1,000,157 | 2.12× | 1,676,054 | 563,002 | 2.98× |
| 1 | 1,799,711 | 514,625 | 3.50× | 1,461,099 | 399,854 | 3.65× |
| 2 | 1,771,662 | 419,906 | 4.22× | 1,416,241 | 315,388 | 4.49× |
| 4 | 1,431,506 | 302,061 | 4.74× | 1,118,397 | 240,008 | 4.66× |
| 8 | 1,042,461 | 186,917 | 5.58× | 858,087 | 159,533 | 5.38× |
| 16 | 593,558 | 100,243 | 5.92× | 511,521 | 89,990 | 5.68× |
| 32 | 366,223 | 36,631 | 10.00× | 316,238 | 32,683 | 9.68× |

## Change since December 12

Compared with the December 12 (`ed5ec52c2`) and December 13 (`a42566b37`)
refreshes, `tree-db/treedb@96c3930a` eliminates the non-monotonic durable/flush
sawtooth via Wave 6 (`#41`, `#44`, `#49`, `#55`, `#62`, `#65`, `#66`) and Wave 6B
(`#74`: off-lock native-root value-log block prep + coalesced `value_vlog`
directory sync + `BeginWriteback` stride):

- **Durable `idx=0` settled:** jumped **5.09×** vs. December 13 (`206,077` →
  **1,049,795 docs/s**, flipping `0.92×` to **1.96×** MongoDB), with Durable
  now strictly monotonic from `idx=0` (`1,049,795`) to `idx=32` (`293,846`,
  **8.40×** MongoDB, **4.79×** faster than Dec 13's `61,305`).
- **Durable two-index repeat median:** rose from `505,259` (Dec 12) and
  `761,890` (Dec 13) to **971,898 docs/s** (range **932,674–1,009,598**,
  **2.99×** MongoDB's `324,819` median).
- **Fast `idx=0` settled:** jumped **2.83×** vs. December 13 (`593,057` →
  **1,676,054 docs/s**, **2.98×** MongoDB), with `idx=32` reaching **366,223
  docs/s FG (10.00× MongoDB)** and **316,238 docs/s Settled (9.68× MongoDB)**.
- **Durable two-index updates (`Update by ID · 16 writers`):** jumped **4.15×**
  vs. December 13 (`4,434` → **18,396 ops/s**, `p95 = 908 us` vs. MongoDB
  `5,378 ops/s`, `p95 = 4,585 us`).
- **Collections vs. SQLite (`Durable`, 2 indexes, JSON):** jumped **2.19×** vs.
  December 13 (`653,168` → **1,428,980 docs/s** vs. SQLite `454,339`, **3.15×**).
- **Raw TreeDB engine (`unified-bench`, 800k keys):** `Batch Write` reached
  **7,577,888 ops/s** (`wal_on_fast` checkpoint, up from `6,570,287`) and
  **18,479,818 ops/s** (`fast` no-checkpoint, up from `16,683,989`).

## Repeating durable inserts

Six paired clean runs of the Durable two-extra-index load (`driver-command-raw`,
1,000,000 BSON docs, `command_wal_durable` vs. MongoDB `w:1, j:true`) are
recorded in [deep_bench_durable_repeats_2026-12-14.csv](deep_bench_durable_repeats_2026-12-14.csv):

| Run | TreeDB settled (docs/s) | TreeDB total (ms) | TreeDB WAL syncs / ms | MongoDB settled (docs/s) | MongoDB total (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,009,598 | 990.493 | 51 / 69.9 ms | 329,744 | 3,032.651 |
| 2 | 969,742 | 1,031.201 | 51 / 65.3 ms | 323,422 | 3,091.931 |
| 3 | 932,674 | 1,072.185 | 51 / 80.4 ms | 323,633 | 3,089.922 |
| 4 | 974,054 | 1,026.637 | 51 / 63.6 ms | 336,025 | 2,975.968 |
| 5 | 966,584 | 1,034.571 | 51 / 65.5 ms | 326,005 | 3,067.435 |
| 6 | 980,845 | 1,019.529 | 51 / 68.1 ms | 322,884 | 3,097.090 |

- **TreeDB settled:** median **971,898 docs/s** (range **932,674–1,009,598**).
- **MongoDB settled:** median **324,819 docs/s** (range **322,884–336,025**).
