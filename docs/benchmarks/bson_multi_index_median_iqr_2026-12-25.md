# 1M BSON Durable Multi-Index Scaling Sweep — 3-Trial Median + IQR Scorecard (2026-12-25)

Multi-trial durable 1,000,000-document BSON multi-index scaling comparison of **TreeDB** (`standalone` COW, `command_wal_durable`) vs. **MongoDB** (`mongo:9.0.8`, `w:1, j:true`) across `Idx ∈ {0, 1, 2, 4, 8, 16, 32}` extra secondary indexes (`_id` + `age_1` range index + `Idx` extra indexes), superseding the single-run December 12 sweep with 3 independent trials per index count and IQR (Q1–Q3) dispersion bounds.

## Experimental Contract & Provenance

- **Host (System A):** host111 (AMD Ryzen 7 9700X 8c/16t, 29 GiB RAM, Samsung SSD 990 EVO 2TB NVMe, Go 1.26.0 linux/amd64)
- **Filesystem / NVMe Headroom:** /dev/nvme0n1p2 1.8T, 19% used (1.4T free), passwordless sudo fstrim verified before every cell
- **Benchmark Repo Revision (`tree-db/treedb-bench`):** `048d04875b46`
- **TreeDB Engine (`treedb.dev`):** `v0.1.25-0.20261225184355-c6dffb4ad060`
- **MongoDB Server (`mongo:9.0.8`):** `db version v9.0.8`
- **Trials per Index Count:** `3` independent runs per engine (`42` total measured runs)
- **NVMe Cell Hygiene (`trim_mode`):** `fstrim`
- **Raw Per-Trial CSV:** [`bson_multi_index_median_iqr_2026-12-25.csv`](bson_multi_index_median_iqr_2026-12-25.csv)
- **Pinned Environment:** `DOCS_LIST=1000000`, `BATCH_SIZE=2500`, `INSERT_PRODUCERS=8`, `TREEDB_OPEN_MODE=standalone`, `TREEDB_DOCUMENT_FORMAT=bson`, `TREEDB_CLIENT_MODES=driver-command-raw`, `MONGO_CLIENT_MODES=driver-command-raw`, `MONGO_WRITE_CONCERN=w1_j`, `DOC_EXTRA_INDEX_FIELDS=32`, `RANGE_INDEX=true`, `PREBUILD_DOCUMENTS=true`, `READS=0`, `RANGE_READS=0`, `UPDATES=0`, `DELETES=0`, `TREEDB_PROFILE=command_wal_durable`, `MONGO_IMAGE=mongo:9.0.8`, `MONGO_SETTLE_AFTER_LOAD=true`, `TREEDB_MAINTENANCE=none`, `TREEDB_READ_STATE=settled`, `CLEAN_CELL_DATA_AFTER_MEASURE=true`, `PROFILE_TREEDB=false` (timed trials).
- **Timing Windows:** **Client Reply** stops at the final client acknowledgement; **Settled** includes post-load `FlushAll()+Checkpoint()` (TreeDB) or admin `fsync:1` (MongoDB).

## Summary Table — Median & IQR (Q1–Q3) Throughput (docs/s)

| Extra Idx | TreeDB Reply Median (Q1–Q3; IQR) | MongoDB Reply Median (Q1–Q3; IQR) | Reply Ratio | TreeDB Settled Median (Q1–Q3; IQR) | MongoDB Settled Median (Q1–Q3; IQR) | Settled Ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1,322,310 (1,217,851–1,329,513; IQR 111,662) | 749,893 (673,118–760,824; IQR 87,706) | **1.76×** | 909,244 (822,012–914,540; IQR 92,528) | 556,372 (498,256–557,903; IQR 59,647) | **1.63×** |
| 1 | 1,247,445 (1,182,003–1,252,356; IQR 70,354) | 465,313 (449,629–479,167; IQR 29,538) | **2.68×** | 888,500 (839,182–896,063; IQR 56,880) | 369,329 (336,399–376,207; IQR 39,808) | **2.41×** |
| 2 | 1,139,957 (1,086,024–1,171,675; IQR 85,651) | 404,400 (403,974–406,522; IQR 2,548) | **2.82×** | 831,781 (786,785–846,567; IQR 59,782) | 320,439 (314,184–323,324; IQR 9,140) | **2.60×** |
| 4 | 1,101,308 (1,095,764–1,104,133; IQR 8,369) | 280,863 (280,784–287,403; IQR 6,620) | **3.92×** | 790,387 (790,292–794,561; IQR 4,269) | 254,128 (252,060–254,521; IQR 2,461) | **3.11×** |
| 8 | 877,711 (858,397–877,768; IQR 19,371) | 184,570 (183,864–185,422; IQR 1,558) | **4.76×** | 680,506 (670,959–682,773; IQR 11,814) | 159,713 (159,272–162,318; IQR 3,046) | **4.26×** |
| 16 | 467,876 (458,199–473,345; IQR 15,146) | 100,123 (99,039–100,337; IQR 1,298) | **4.67×** | 401,084 (392,142–409,690; IQR 17,548) | 89,915 (89,400–90,217; IQR 817) | **4.46×** |
| 32 | 240,716 (240,643–242,230; IQR 1,587) | 47,531 (47,020–50,132; IQR 3,112) | **5.06×** | 217,660 (216,594–218,998; IQR 2,403) | 41,475 (41,204–43,268; IQR 2,064) | **5.25×** |

## Monotonicity Verification (Median Throughput vs. Index Count)

| Series | Status | Notes |
| :--- | :---: | :--- |
| TreeDB Client Reply (median) | **PASS** | Strictly non-increasing across all tested index counts |
| TreeDB Settled (median) | **PASS** | Strictly non-increasing across all tested index counts |
| MongoDB Client Reply (median) | **PASS** | Strictly non-increasing across all tested index counts |
| MongoDB Settled (median) | **PASS** | Strictly non-increasing across all tested index counts |

## Durability & `fdatasync` Telemetry

- TreeDB `command_wal` `fdatasync` counters are extracted directly from `mongo_gateway_bench` JSON (`treedb.command_wal.file_sync.calls_total`, `ns_total`, `errors_total`).
- MongoDB `w:1, j:true` journal `fdatasync` latency is marked `N/A` because `mongod` does not expose per-run journal `fdatasync` latency cleanly in `collStats`/`dbStats` without separate WiredTiger `serverStatus` deltas.

| Extra Idx | TreeDB `fdatasync` Calls (Median) | TreeDB `fdatasync` Total ms (Median; Q1–Q3) | Mean ms / Sync | TreeDB Sync Errors | MongoDB `fdatasync` Latency |
| ---: | ---: | ---: | ---: | ---: | :---: |
| 0 | 51 | 68.07 ms (62.06–136.25) | 1.335 ms | 0 | N/A |
| 1 | 51 | 60.85 ms (60.05–108.89) | 1.193 ms | 0 | N/A |
| 2 | 51 | 73.27 ms (65.74–115.27) | 1.437 ms | 0 | N/A |
| 4 | 51 | 61.49 ms (61.18–69.06) | 1.206 ms | 0 | N/A |
| 8 | 52 | 64.89 ms (63.60–71.74) | 1.248 ms | 0 | N/A |
| 16 | 54 | 93.22 ms (89.26–105.59) | 1.726 ms | 0 | N/A |
| 32 | 70 | 134.69 ms (129.76–151.11) | 1.924 ms | 0 | N/A |

## Dedicated `PROFILE_TREEDB=true` CPU + Mutex `pprof` Isolation (`Idx=16`, `Idx=32`)

Captured in separate standalone runs **outside** the 3 timed median+IQR trials so CPU and mutex sampling overhead never biases published medians.

### `Idx=16` (`PROFILE_TREEDB=true`, `-profile-mutex-fraction 5`)

- Profiled-run reference throughput (excluded from medians): Reply `455,112` docs/s, Settled `409,789` docs/s (`trim_mode=fstrim`).

**Top CPU (`go tool pprof -top -cum`):**
```text
File: mongo_gateway_bench
Build ID: 570678e395ef2930e161fe7b688f3ff428d2966b
Type: cpu
Time: 2026-12-25 10:07:26 HST
Duration: 2.20s, Total samples = 25.55s (1162.61%)
Showing nodes accounting for 0, 0% of 25.55s total
Dropped 672 nodes (cum <= 0.13s)
Showing top 12 nodes out of 260
      flat  flat%   sum%        cum   cum%
         0     0%     0%      9.50s 37.18%  main.serveLoop.func1
         0     0%     0%      9.50s 37.18%  treedb.dev/protocol/mongo_gateway.(*Server).ServeConn
         0     0%     0%      9.44s 36.95%  treedb.dev/protocol/mongo_gateway.(*Server).appendOneWithOwner
         0     0%     0%      8.69s 34.01%  treedb.dev/protocol/mongo_gateway.(*Server).commandResponseOwned
         0     0%     0%      8.69s 34.01%  treedb.dev/protocol/mongo_gateway.(*Server).handleMessageIntoWithID
         0     0%     0%      8.69s 34.01%  treedb.dev/protocol/mongo_gateway.(*Server).handleMsgIntoWithID
         0     0%     0%      8.69s 34.01%  treedb.dev/protocol/mongo_gateway.(*Server).insertResponseWithJournalOwned
         0     0%     0%      8.69s 34.01%  treedb.dev/protocol/mongo_gateway.(*Server).standaloneWriteCommandResponseWithLogicalOwned
         0     0%     0%      8.61s 33.70%  treedb.dev/collections.(*Collection).InsertBatchValidatedBSONOwnedNoResultIDs
         0     0%     0%      8.61s 33.70%  treedb.dev/collections.(*Collection).nativeInsertBatchWithJournalTrustedOwned
         0     0%     0%      8.61s 33.70%  treedb.dev/collections.(*Collection).nativeInsertPreparedOnceWithJournalTrustedOwned
         0     0%     0%      8.61s 33.70%  treedb.dev/protocol/mongo_gateway.(*Server).runMongoInsertCommandWithJournalOwned
```

**Top Mutex (`go tool pprof -top -cum`):**
```text
File: mongo_gateway_bench
Build ID: 570678e395ef2930e161fe7b688f3ff428d2966b
Type: delay
Time: 2026-12-25 10:07:28 HST
Showing nodes accounting for 4.88s, 87.11% of 5.60s total
Dropped 421 nodes (cum <= 0.03s)
Showing top 12 nodes out of 163
      flat  flat%   sum%        cum   cum%
     4.88s 87.11% 87.11%      4.88s 87.11%  sync.(*Mutex).Unlock
         0     0% 87.11%      2.45s 43.67%  runtime.deferreturn
         0     0% 87.11%      1.99s 35.53%  main.serveLoop.func1
         0     0% 87.11%      1.99s 35.53%  treedb.dev/protocol/mongo_gateway.(*Server).ServeConn
         0     0% 87.11%      1.99s 35.53%  treedb.dev/protocol/mongo_gateway.(*Server).appendOneWithOwner
         0     0% 87.11%      1.96s 34.96%  treedb.dev/protocol/mongo_gateway.(*Server).commandResponseOwned
         0     0% 87.11%      1.96s 34.96%  treedb.dev/protocol/mongo_gateway.(*Server).handleMessageIntoWithID
         0     0% 87.11%      1.96s 34.95%  treedb.dev/collections.(*Collection).InsertBatchValidatedBSONOwnedNoResultIDs
         0     0% 87.11%      1.96s 34.95%  treedb.dev/collections.(*Collection).nativeInsertBatchWithJournalTrustedOwned
         0     0% 87.11%      1.96s 34.95%  treedb.dev/collections.(*Collection).nativeInsertPreparedOnceWithJournalTrustedOwned
         0     0% 87.11%      1.96s 34.95%  treedb.dev/protocol/mongo_gateway.(*Server).handleMsgIntoWithID
         0     0% 87.11%      1.96s 34.95%  treedb.dev/protocol/mongo_gateway.(*Server).insertResponseWithJournalOwned
```

### `Idx=32` (`PROFILE_TREEDB=true`, `-profile-mutex-fraction 5`)

- Profiled-run reference throughput (excluded from medians): Reply `235,705` docs/s, Settled `212,869` docs/s (`trim_mode=fstrim`).

**Top CPU (`go tool pprof -top -cum`):**
```text
File: mongo_gateway_bench
Build ID: 570678e395ef2930e161fe7b688f3ff428d2966b
Type: cpu
Time: 2026-12-25 10:07:38 HST
Duration: 4.24s, Total samples = 50910ms (1199.92%)
Showing nodes accounting for 570ms, 1.12% of 50910ms total
Dropped 948 nodes (cum <= 254.55ms)
Showing top 12 nodes out of 259
      flat  flat%   sum%        cum   cum%
         0     0%     0%    14470ms 28.42%  treedb.dev/collections.(*nativeDomainBuild).materializeWithCatalogAndDelta
         0     0%     0%    14470ms 28.42%  treedb.dev/collections.(*nativeDomainBuild).materializeWithDelta
         0     0%     0%    14470ms 28.42%  treedb.dev/collections.(*nativeEngineBuild).materializeDomains.func2
         0     0%     0%    13580ms 26.67%  main.serveLoop.func1
         0     0%     0%    13580ms 26.67%  treedb.dev/protocol/mongo_gateway.(*Server).ServeConn
         0     0%     0%    13550ms 26.62%  treedb.dev/protocol/mongo_gateway.(*Server).appendOneWithOwner
         0     0%     0%    13480ms 26.48%  treedb.dev/internal/memtable.(*COWRoot).ScanOwned
         0     0%     0%    13480ms 26.48%  treedb.dev/internal/memtable.cowDeltaScanMergedWithBulk
     570ms  1.12%  1.12%    13370ms 26.26%  treedb.dev/internal/memtable.cowDeltaScanMergedWithBulk.func3
         0     0%  1.12%    13250ms 26.03%  treedb.dev/collections.(*nativeDomainBuild).buildSource
         0     0%  1.12%    13090ms 25.71%  treedb.dev/protocol/mongo_gateway.(*Server).handleMessageIntoWithID
         0     0%  1.12%    13090ms 25.71%  treedb.dev/protocol/mongo_gateway.(*Server).handleMsgIntoWithID
```

**Top Mutex (`go tool pprof -top -cum`):**
```text
File: mongo_gateway_bench
Build ID: 570678e395ef2930e161fe7b688f3ff428d2966b
Type: delay
Time: 2026-12-25 10:07:42 HST
Showing nodes accounting for 17287.27ms, 93.15% of 18559.02ms total
Dropped 549 nodes (cum <= 92.80ms)
Showing top 12 nodes out of 111
      flat  flat%   sum%        cum   cum%
16765.08ms 90.33% 90.33% 16765.23ms 90.33%  sync.(*Mutex).Unlock (partial-inline)
         0     0% 90.33% 11271.01ms 60.73%  runtime.deferreturn
         0     0% 90.33%  9142.55ms 49.26%  treedb.dev/collections.(*nativeDomainBuild).materializeWithCatalogAndDelta
         0     0% 90.33%  9142.55ms 49.26%  treedb.dev/collections.(*nativeDomainBuild).materializeWithDelta
         0     0% 90.33%  9142.55ms 49.26%  treedb.dev/collections.(*nativeEngineBuild).materializeDomains.func2
         0     0% 90.33%  9075.41ms 48.90%  treedb.dev/collections.(*nativeEngineBuild).materializeDomains.gowrap1
  522.18ms  2.81% 93.15%  8895.87ms 47.93%  sync.(*RWMutex).Unlock
         0     0% 93.15%  8410.62ms 45.32%  treedb.dev/collections.(*nativeDomainBuild).buildSource
         0     0% 93.15%  8410.62ms 45.32%  treedb.dev/collections.(*nativeDomainBuild).flushDelta
         0     0% 93.15%  8410.62ms 45.32%  treedb.dev/engine/db.(*RootPublicationBuildGroup).BuildNativeOrderedRoot
         0     0% 93.15%  8401.48ms 45.27%  treedb.dev/engine/db.(*DB).publishOrderedRootDeltaBatchWithAllocatorResult
         0     0% 93.15%  8401.48ms 45.27%  treedb.dev/internal/zipper.(*Zipper).ApplyWithOptions
```
