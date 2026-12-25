# Codec-Matched Offline Density, `G=32` Outer-Leaf Frames & Bounded Rebuild RSS Scorecard (Table 3B)

Date: 2026-12-25  
Tracking Issue: `tree-db/treedb-bench#121` (WP-3, parent umbrella `tree-db/treedb-strategy#13`)  
Harness: `cmd/density_codec_matrix` (`main.go`, `main_test.go`)

## Executive Summary

This benchmark answers the three whitepaper Table 3 reviewer questions on a real Cosmos/state-export LevelDB corpus (`31,202,849` keys, `3.063 GiB` raw key+value payload, `2,177,316` zero-length values) using **per-cell AND per-phase OS subprocess isolation** (`ru_maxrss` per fresh child process, zero monotonic `VmHWM` contamination) on bare-metal System A (`host111`):

1. **Structural vs. Codec Decomposition (Matched `64 KiB` blocks / ZSTD vs. Fast Codecs):**
   - **Matched ZSTD:** `pebble-zstd` (`0.968 GiB`, `0.3160x` raw) vs. `treedb-zstd-bounded` (`1.010 GiB`, `0.3299x` raw, `+4.4%` vs. Pebble ZSTD) and `treedb-zstd-unconstrained` (`1.021 GiB`, `0.3332x` raw, `+5.5%`). TreeDB ZSTD bounded completes rebuild+compact in **`31.63 s`** (`12.55 s` rebuild + `19.08 s` compact) — **`3.18x` faster end-to-end** (`7.92x` faster rebuild) than `pebble-zstd` (`100.49 s`: `99.43 s` rebuild + `1.06 s` compact).
   - **Matched Fast Codecs:** `pebble-snappy` (`1.180 GiB`, `17.17 s` total) vs. `treedb-minlz` (`1.271 GiB`, **`13.64 s` total** with **`0.59 s`** compact — fastest total time of all 6 cells) vs. `goleveldb-snappy` (`1.281 GiB`, `37.54 s` total).
   - **Takeaway for Table 3A vs. 3B:** On a single-pass sorted offline rebuild (zero live overwrite churn), the ZSTD-vs-Snappy codec upgrade accounts for **`~18–20%`** (`-217 MiB` on Pebble, `-257 to -267 MiB` on TreeDB). TreeDB's offline advantage is delivering near-ZSTD-SST density (`+4.4%` of Pebble ZSTD) with `3.18x` faster total rebuild+compact time, `0.77%` `index.db` share (`8.00 MiB`), and zero multi-level SST amplification under live churn.
2. **Authoritative `G=32` Outer-Leaf Frame Compression (Real Blockchain State):**
   - **Cold ZSTD `G=32` (`treedb-zstd-unconstrained`):** `17,064` frames (`17,057` at exact `K=32`, `avg K = 31.99`, `17,061` `zstd_dict` + `3` `zstd`), `545,939` outer-leaf pages. Exact `K=32` frames average **`129,598.7 B`** (`126.56 KiB`) stripped raw payload and compress to **`49,683.0 B`** (`48.52 KiB`) payload (`50,090.6 B` on disk including frame/record headers), achieving **$\rho_{\text{leaf}} = 0.3834$** vs. stripped raw (`0.3822` vs. logical 4 KiB pages; `1,552.6 B`/page compressed payload, `1,565.6 B`/page on disk).
   - **Hot MinLZ (`treedb-minlz`, `CompressionGoalReadLatency`):** `69,591` frames (`67,813` MinLZ, `927` Snappy, `847` LZ4, `4` raw; `0` ZSTD), `avg K = 7.85` (`max K = 8`), `546,229` pages. Frames average **`31,778.5 B`** stripped raw and compress to **`14,376.1 B`** (`14,506.3 B` on disk; `1,831.6 B`/page), achieving **$\rho_{\text{leaf}} = 0.4524$** vs. stripped raw (`0.4512` vs. 4 KiB). Cold ZSTD `G=32` shrinks `leaf_vlog` by **`15.4%`** (`963.28 MiB -> 815.29 MiB`).
3. **Bounded Rebuild RSS (`-64.4%` / `2.81x` Lower Peak RSS, Faster Rebuild, Smaller Final Size):**
   - Setting `GOMEMLIMIT=1GiB` + `FlushThreshold=16MiB` + batch `10k`/`8MiB` (`treedb-zstd-bounded`) cuts isolated peak rebuild RSS from **`2.885 GiB`** down to **`1.028 GiB`** (`-64.4%`), while rebuilding **faster** (`12.55 s` vs. `13.14 s`) and landing **smaller** (`1.010 GiB` vs. `1.021 GiB`).
   - Peak heap `pprof` confirms `81.8%` of unconstrained peak `inuse_space` (`1,108.41 MB` Go heap) came from append-only memtable arenas (`714.8 MB`) and `50k`/`32MiB` command-WAL batch buffers (`192.0 MB`), dropping to `449.44 MB` Go heap under bounded settings.
4. **Pebble `v1.1.5` ZSTD Root Cause & Pure-Go Resolution (Zero `go.mod` Bump):**
   - The June 2026 `pebble/table: decompressed into unexpected buffer` error is caused by **`CGO_ENABLED=1`** selecting `pebble@v1.1.5/sstable/compression_cgo.go` (`DataDog/zstd v1.5.2` streaming encoder omitting `Frame_Content_Size`, triggering a heap reallocation inside `DataDog/zstd.Decompress` that trips `sstable/compression.go:48`). Building with **`CGO_ENABLED=0`** selects `sstable/compression_nocgo.go` (`klauspost/compress/zstd`), resolving the bug cleanly with 100% parity across all `31.20M` keys and zero dependency bumps.

---

## Corpus Provenance & Locked Environment (System A — Table 3B)

> **Provenance Note:** This scorecard measures the **Oct 2026 `1.688 GiB` Cosmos/state-export LevelDB fixture on System A (`host111`)**. It is explicitly distinct from the June 2026 `2.573 GiB` / `46.80M`-key Celestia mainnet corpus on System B (`docs/benchmarks/application_db_engine_matrix_2026-06-02.md`, reported as Table 3A). WP-5 reports this matrix as **Table 3B** alongside Table 3A.

| Parameter | Value |
| --- | --- |
| Locked Execution Host | System A (`host111`, `mikers-MS-7E71`) |
| CPU | AMD Ryzen 7 9700X (8 cores / 16 threads) |
| Memory | 29 GiB RAM (`27.6 GiB` available, idle `load1=0.03`) |
| Storage | Samsung SSD 990 EVO 2 TB NVMe (`/dev/nvme0n1p2`, `1.4T` free; `sudo fstrim -v /` executed before runs) |
| OS / Toolchain | Linux `7.0.0-31-generic` (`linux/amd64`), `go1.26.0`, `CGO_ENABLED=0` |
| Engine Revisions | `treedb.dev v0.1.25-0.20261225184355-c6dffb4ad060`, `github.com/cockroachdb/pebble v1.1.5`, `github.com/syndtr/goleveldb v1.0.1-0.20210819022825-2ae1ddf74ef7` |
| Read-Only Source Fixture | `host185:/mnt/fast4tb/polystore-storage-recovery-20261028/state-export-fixture/data/application.db` (copied read-only to `/tmp/density_src_appdb` on `host111`, deleted after run) |
| Source Disk Size | `1.688 GiB` (`1,812,651,244` bytes) |
| Keys Copied & Verified | `31,202,849` |
| Raw Key Bytes | `767,564,264` B (`0.715 GiB`) |
| Raw Value Bytes | `2,521,121,114` B (`2.348 GiB`) |
| Total Raw Key+Value Payload | `3,288,685,378` B (`3.063 GiB`) |
| Zero-Length Values | `2,177,316` (`6.98%` of keys; preserved via non-nil empty slices) |
| Canonical SHA-256 Digest | `a96e834313420064c8a5f775767ba4527eb934a6bd9cdb6208bdc1a77432e023` |
| Process Isolation | Fresh child process per cell AND per phase (`rebuild`, `compact`, `verify`); peak RSS from `ru_maxrss` (`ProcessState.SysUsage().(*syscall.Rusage).Maxrss * 1024`) |

---

## Table 3B: 6-Cell Codec-Matched Offline Density & Isolated Per-Phase RSS Matrix

All 6 cells achieved **100% verified parity** (`31,202,849` keys, `2,177,316` zero-length values, exact raw key/value byte sums, and SHA-256 `a96e8343...`) on cold read-only reopen:

| Cell | Workflow & Settings | Rebuild (s) | Compact (s) | Total (s) | Rebuild RSS (GiB) | Compact RSS (GiB) | Verify RSS (GiB) | Rebuild Size (GiB) | Final Size (GiB) | Final Bytes | Ratio vs. Raw (`3.063 GiB`) | Delta vs. Source (`1.688 GiB`) | `index.db` Share | Parity |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `treedb-zstd-unconstrained` | `command_wal_relaxed`, batch `50k`/`32MiB` -> `StorageDense` `CompactStorageFull` (`G=32` ZSTD) + offline vacuum | `13.14` | `17.90` | `31.04` | `2.885` | `1.436` | `0.327` | `1.225` | **`1.021`** | `1,095,882,008` | `0.3332x` | `-0.667 GiB` | `0.77%` (`8.00 MiB`) | PASS |
| `treedb-zstd-bounded` | `GOMEMLIMIT=1GiB`, `FlushThreshold=16MiB`, batch `10k`/`8MiB` -> `StorageDense` `CompactStorageFull` (`G=32` ZSTD) + offline vacuum | **`12.55`** | `19.08` | `31.63` | **`1.028`** | `1.461` | `0.317` | `1.290` | **`1.010`** | `1,085,000,539` | `0.3299x` | `-0.678 GiB` | `0.77%` (`8.00 MiB`) | PASS |
| `treedb-minlz` | `command_wal_relaxed` + `CompressionGoalReadLatency`, batch `50k`/`32MiB` -> `CompactStorageFull` (MinLZ) + offline vacuum | `13.05` | **`0.59`** | **`13.64`** | `2.629` | `0.116` | `0.414` | `1.279` | `1.271` | `1,365,227,224` | `0.4151x` | `-0.417 GiB` | `0.61%` (`8.00 MiB`) | PASS |
| `pebble-zstd` | Pebble `v1.1.5`, `ZstdCompression` (`CGO_ENABLED=0` `klauspost/compress`), `64 KiB` blocks, `64 MiB` target files, full `Compact` | `99.43` | `1.06` | `100.49` | `0.378` | `0.063` | `0.063` | `1.030` | **`0.968`** | `1,039,139,925` | `0.3160x` | `-0.720 GiB` | — | PASS |
| `pebble-snappy` | Pebble `v1.1.5`, `SnappyCompression`, `64 KiB` blocks, `64 MiB` target files, full `Compact` | `16.11` | `1.06` | `17.17` | `0.436` | `0.063` | `0.063` | `1.242` | `1.180` | `1,266,550,263` | `0.3851x` | `-0.508 GiB` | — | PASS |
| `goleveldb-snappy` | `goleveldb`, `SnappyCompression`, `64 KiB` blocks, restart interval `256`, full `CompactRange` | `21.15` | `16.39` | `37.54` | `0.195` | `0.063` | `0.063` | `1.284` | `1.281` | `1,375,059,316` | `0.4181x` | `-0.407 GiB` | — | PASS |

### TreeDB Storage Domain Breakdown (Post-Compact)

| Cell | `index.db` | `leaf_vlog` | `value_vlog` | `wal` + Other | Total Compacted | `index.db` Share |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `treedb-zstd-unconstrained` | `8.00 MiB` (`8,388,608` B) | `815.29 MiB` (`854,892,639` B) | `221.82 MiB` (`232,596,984` B) | `3.7 KiB` (`3,777` B) | `1,045.11 MiB` (`1.021 GiB`) | **`0.77%`** |
| `treedb-zstd-bounded` | `8.00 MiB` (`8,388,608` B) | `819.10 MiB` (`858,885,637` B) | `207.64 MiB` (`217,722,374` B) | `3.8 KiB` (`3,920` B) | `1,034.74 MiB` (`1.010 GiB`) | **`0.77%`** |
| `treedb-minlz` | `8.00 MiB` (`8,388,608` B) | `963.28 MiB` (`1,010,072,013` B) | `330.70 MiB` (`346,763,180` B) | `3.3 KiB` (`3,423` B) | `1,301.98 MiB` (`1.271 GiB`) | **`0.61%`** |

### Structural vs. Codec Decomposition

- **Effect of ZSTD vs. Fast Codec (within the same engine):**
  - Pebble: `1.180 GiB` (Snappy) -> `0.968 GiB` (ZSTD) = **`-18.0%`** (`-216.9 MiB`), at a **`6.17x` rebuild slowdown** (`16.11 s -> 99.43 s`).
  - TreeDB: `1.271 GiB` (MinLZ) -> `1.010 GiB` (ZSTD bounded) / `1.021 GiB` (ZSTD unconstrained) = **`-20.5%` / `-19.7%`** (`-267.2 MiB` / `-256.9 MiB`), with **zero rebuild slowdown** (`13.05 s -> 12.55 s`) because hot writes stay on MinLZ and ZSTD packing runs asynchronously or during `CompactStorageFull` (`17.90–19.08 s`).
- **Codec-Matched Cross-Engine Comparison:**
  - Under **ZSTD**, `treedb-zstd-bounded` (`1.010 GiB`) is within **`+4.4%`** (`+43.7 MiB`) of `pebble-zstd` (`0.968 GiB`) while completing the entire rebuild+compact pipeline **`3.18x` faster** (`31.63 s` vs. `100.49 s`).
  - Under **Fast Codecs**, `treedb-minlz` (`1.271 GiB`) beats `goleveldb-snappy` (`1.281 GiB`) on both size and total speed (`2.75x` faster) and beats `pebble-snappy` on total wall time (`13.64 s` vs. `17.17 s`, with `0.59 s` compact vs. `1.06 s`), while trailing `pebble-snappy` by `+7.8%` (`+94.1 MiB`) in size because TreeDB keeps 4 KiB outer-leaf page headers plus separate `value_vlog` framing for large values.

---

## Authoritative `G=32` Outer-Leaf Frame Byte Stats

> **Telemetry Note (`treedb.dev@c6dffb4ad060`):** In split `leaf_vlog` mode, `db.Stats()["treedb.cache.vlog_outer_leaf_codec.*"]` currently reports `0` because `engine/caching/db.go` sums `db.lanes` and omits `db.leafLog`. To report exact, zero-internal-import measurements, `cmd/density_codec_matrix` records `db.Stats()` (`treedb.leaf_generation.*`, `treedb.cache.vlog_block.*`), `CompactStorageStats.LeafGenerationPacks`, **and** a pure-Go on-disk `leaf_vlog/*.log` grouped-frame header scan (`scanLeafVLogFrames`).

| Cell | Outer-Leaf Tier | Post-Compact `leaf_vlog` Codecs | Total Frames | Exact `K=32` Frames | Avg `K` | Live Leaf Pages | Logical 4 KiB Bytes | Free-Gap Stripped Raw Bytes | Free-Gap Strip Ratio | Avg Stripped Raw / Frame (B) | Avg Compressed Payload / Frame (B) | Avg On-Disk Frame Record (B) | $\rho_{\text{leaf}}$ (vs. Stripped) | $\rho_{\text{leaf}}$ (vs. 4 KiB) |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `treedb-minlz` | Hot MinLZ (`ReadLatency`) | `minlz: 67,813`, `snappy: 927`, `lz4: 847`, `raw: 4` | `69,591` | `0` (`max K=8`) | `7.85` | `546,229` | `2,237,353,984` | `2,211,497,235` | `0.9884` | `31,778.5` (`4,048.6`/pg) | `14,376.1` (`1,831.6`/pg) | `14,506.3` (`1,848.1`/pg) | **`0.4524`** | `0.4512` |
| `treedb-zstd-unconstrained` | Cold ZSTD `G=32` (`StorageDense`) | `zstd_dict: 17,061`, `zstd: 3` | `17,064` | **`17,057`** | **`31.99`** | `545,939` | `2,236,166,144` | `2,210,972,383` | `0.9887` | `129,569.4` (**`129,598.7`** @ `K=32`) | `49,670.7` (**`49,683.0`** @ `K=32`) | `50,090.6` (`1,565.6`/pg) | **`0.3834`** | `0.3822` |
| `treedb-zstd-bounded` | Cold ZSTD `G=32` (`StorageDense`) | `zstd_dict: 17,230`, `zstd: 6` | `17,236` | **`17,225`** | **`31.99`** | `551,321` | `2,258,210,816` | `2,211,175,128` | `0.9792` | `128,288.2` (**`128,346.8`** @ `K=32`) | `49,402.4` (**`49,426.5`** @ `K=32`) | `49,822.2` (`1,557.6`/pg) | **`0.3851`** | `0.3803` |

- **Cross-check with `CompactStorageStats.LeafGenerationPacks` (`treedb-zstd-unconstrained`):** `4` pack passes, `LeafFrameKChosen = 32`, `MaxLeafFrameK = 32`, `WinnerCodec = dict_zstd`, `LeafPagesCopied = 545,924`, `LeafFramesWritten = 17,062`, `LeafGCDeletedFiles = 9` (`1,028,996,124` B reclaimed), `FullyCompacted = true`, `RemainingLeafPackGenerations = 0`, `RemainingLeafGCGenerations = 0`, `RemainingVlogRewriteSegments = 0`.
- **Rebuild `db.Stats()` `vlog_block` summary (`value_vlog`):**
  - `treedb-zstd-unconstrained`: `lz4` (`13,565` frames, `avgK=26.00`, `ratio=0.3249`), `minlz` (`5,215` frames, `avgK=26.00`, `ratio=0.2978`), `snappy` (`5,215` frames, `avgK=26.00`, `ratio=0.3096`), `zstd` (`4,694` frames, `avgK=25.98`, `ratio=0.3901`).
  - `treedb-minlz`: `lz4` (`40,695` frames, `avgK=8.00`, `ratio=0.3740`), `minlz` (`25,420` frames, `avgK=8.00`, `ratio=0.4437`), `snappy` (`27,120` frames, `avgK=8.00`, `ratio=0.3554`).

---

## Memory-Bounded Rebuild RSS & Peak Heap `pprof` Profile

| Metric | `treedb-zstd-unconstrained` | `treedb-zstd-bounded` (`GOMEMLIMIT=1GiB`) | Delta |
| --- | ---: | ---: | ---: |
| `FlushThreshold` / Batch Limit | profile default / `50k` keys, `32 MiB` | `16 MiB` / `10k` keys, `8 MiB` | — |
| Isolated Rebuild Peak RSS (`ru_maxrss`) | `2.885 GiB` (`3,097,341,952` B) | **`1.028 GiB`** (`1,104,236,544` B) | **`-64.4%` (`2.81x` lower)** |
| Peak Captured Live Go Heap (`inuse_space`) | `1,108.41 MB` | **`449.44 MB`** | **`-59.5%` (`2.47x` lower)** |
| Cumulative Rebuild Allocations (`alloc_space`) | `26.83 GB` | `34.20 GB` | `+27.5%` (more frequent flush reachability scans) |
| Rebuild Wall Time | `13.14 s` | **`12.55 s`** | **`-4.5%` faster** |
| Compact Peak RSS (`ru_maxrss`) | `1.436 GiB` | `1.461 GiB` | `+1.7%` |
| Final Compacted Size | `1.021 GiB` | **`1.010 GiB`** | **`-10.4 MiB` smaller** |

### Top Peak Rebuild `inuse_space` Contributors (`treedb-zstd-unconstrained`, `1,108.41 MB` total)

| Rank | Function | Flat | Flat % | Role |
| ---: | --- | ---: | ---: | --- |
| 1 | `treedb.dev/internal/memtable.getAppendOnlyEntriesWithPolicy` | `450.12 MB` | `40.61%` | Active + queued immutable append-only memtable entry slabs |
| 2 | `treedb.dev/internal/commitlog.(*RawKVBatchPayloadBuilder).appendRawKVPayloadSpace` | `191.98 MB` | `17.32%` | `50k`/`32MiB` command-WAL batch serialization buffers |
| 3 | `treedb.dev/engine/caching.getAppendOnlyDirectValueArenaChunk` | `122.24 MB` | `11.03%` | Append-only memtable direct value arenas |
| 4 | `treedb.dev/internal/memtable.getAppendOnlyKeyArenaChunk` | `110.09 MB` | `9.93%` | Append-only memtable key arenas |
| 5 | `treedb.dev/internal/memtable.reserveByteSliceTable` | `32.38 MB` | `2.92%` | Memtable index slice tables |
| 6 | `treedb.dev/engine/caching.getBatchArena` | `32.02 MB` | `2.89%` | Batch arena pooling |
| 7 | `treedb.dev/engine/db.(*leafPageReadCache).allocBackingPageForBucket` | `28.15 MB` | `2.54%` | Outer-leaf read cache backing pages |

Top cumulative `alloc_space` (`26.83 GB` total): `caching.(*Batch).setViewValidatedWithMVCCInput` (`10.99 GB`, `40.96%`), `commitlog.(*RawKVBatchPayloadBuilder).appendRawKVPayloadSpace` (`3.97 GB`, `14.79%`), `caching.(*DB).getBatchShardEntries` (`2.51 GB`, `9.37%`), `main.rebuildTreeDB` (`2.34 GB`, `8.74%`), `memtable.getAppendOnlyEntriesWithPolicy` (`1.63 GB`, `6.06%`).

### Top Peak Rebuild `inuse_space` Contributors (`treedb-zstd-bounded`, `449.44 MB` total)

| Rank | Function | Flat | Flat % | Delta vs. Unconstrained |
| ---: | --- | ---: | ---: | --- |
| 1 | `treedb.dev/internal/commitlog.(*RawKVBatchPayloadBuilder).appendRawKVPayloadSpace` | `119.76 MB` | `26.65%` | `-37.6%` (`191.98 -> 119.76 MB`) |
| 2 | `treedb.dev/internal/memtable.getAppendOnlyEntriesWithPolicy` | `66.04 MB` | `14.69%` | **`-85.3%` (`6.8x` lower)** |
| 3 | `treedb.dev/engine/db.(*leafPageReadCache).allocBackingPageForBucket` | `54.39 MB` | `12.10%` | Fixed read-cache footprint |
| 4 | `treedb.dev/engine/db.(*DB).maintenanceReachabilityScan.func11.3.4` | `29.07 MB` | `6.47%` | Flush-triggered reachability scan |
| 5 | `treedb.dev/internal/valuelog.getDecodeScratch` | `25.59 MB` | `5.69%` | Value-log decode scratch |
| 6 | `treedb.dev/engine/caching.getAppendOnlyDirectValueArenaChunk` | `14.96 MB` | `3.33%` | **`-87.8%` (`8.2x` lower)** |

Top cumulative `alloc_space` (`34.20 GB` total): `db.(*DB).maintenanceReachabilityScan.func11.3.4` (`13.14 GB`, `38.43%`), `commitlog.(*RawKVBatchPayloadBuilder).appendRawKVPayloadSpace` (`7.88 GB`, `23.05%`), `main.rebuildTreeDB` (`3.45 GB`, `10.08%`), `caching.(*Batch).setViewValidatedWithMVCCInput` (`1.87 GB`, `5.46%`).

---

## Pebble `v1.1.5` ZSTD Upstream Bug Root-Cause Diagnosis

In June 2026 (`docs/benchmarks/application_db_engine_matrix_2026-06-02.md`), Pebble `v1.1.5` with `pebble.ZstdCompression` failed during compact/reopen with:

```text
pebble/table: decompressed into unexpected buffer: 0xc000... != 0x758f...
```

### Exact Root Cause

1. Under Go's default Linux build (`CGO_ENABLED=1`, also mandatory for `go test -race`), `github.com/cockroachdb/pebble@v1.1.5/sstable/compression_cgo.go` (`//go:build cgo`) encodes SSTable blocks via `github.com/DataDog/zstd@v1.5.2`:
   `zstd.NewWriterLevel(buf, 3)` uses the streaming C API, which does **not** emit `Frame_Content_Size` in the ZSTD frame header.
2. On block read, `DataDog/zstd.Decompress(decodedBuf, b)` (`zstd.go:136-141`) estimates output capacity with `bound := decompressSizeHint(src)`. Because `Frame_Content_Size` is absent, `bound > cap(decodedBuf)` on moderately compressible `64 KiB` blocks, causing `DataDog/zstd.Decompress` to discard `decodedBuf` and allocate a new Go heap slice (`make([]byte, bound)`).
3. `pebble@v1.1.5/sstable/compression.go:48-50` checks slice pointer identity (`&result[0] != &buf[0]`) against its manually-allocated `cache.Value` buffer and aborts with a corruption error.
4. `cmd/density_codec_matrix/main_test.go` (`TestPebbleZSTD_ReopenBehavior`) deterministically reproduces and classifies this failure under `go test -race` (`CGO_ENABLED=1`).

### Clean Workaround (Zero `go.mod` / Pebble Bump)

Compiling with **`CGO_ENABLED=0`** (already mandatory for pure-Go builds) selects `pebble@v1.1.5/sstable/compression_nocgo.go` (`//go:build !cgo`), which uses `github.com/klauspost/compress/zstd` (`EncodeAll` + `DecodeAll(b, decodedBuf[:0])`). `EncodeAll` writes exact `Frame_Content_Size` and `DecodeAll` decodes in-place into Pebble's `cache.Value` buffer. Both `CGO_ENABLED=0 go test` and the bare-metal `31.20M`-key `pebble-zstd` cell pass 100% SHA-256 parity with zero `go.mod` changes.

---

## Engine Observations Discovered During Execution

1. **`CompressionGoalAuto` + `CompactStorageFull` `LZ4 K=1` leaf-pack regression (`treedb.dev@c6dffb4ad060`):**
   - In an initial diagnostic pass running `CompactStorageFull` under default `ProfileCommandWALRelaxed` (`CompressionGoalAuto`, `AllowOuterLeafZSTD=false`) without reopening under `CompressionGoalStorageDense`, `LeafGenerationPack` selected `1` generation (`105,248` live pages, `203.4 MiB` `MinLZ K=8`) and repacked it into **`LZ4 K=1`** (`256.3 MiB`, **`+53.0 MiB` bloat**, increasing `leaf_vlog` from `1,008.3 MiB` to `1,068.1 MiB`, final DB `1.206 GiB`) while leaving the remaining 7 generations at `MinLZ K=8`.
   - Reopening with `opts.ValueLog.CompressionGoal = treedb.CompressionGoalStorageDense` before `CompactStorageFull` (per `treedb.dev` `#1103`) avoids this path and cleanly packs all `545,924` pages into `G=32` `zstd_dict` (`815.29 MiB` `leaf_vlog`, `1.021 GiB` final DB).
2. **`treedb.cache.vlog_outer_leaf_codec.*` split-`leaf_vlog` zero-reporting:** `engine/caching/db.go` sums `db.lanes` and omits `db.leafLog`, reporting `0` in split `leaf_vlog` mode.
3. **Bounded-flush `maintenanceReachabilityScan` allocation amplification:** Reducing `FlushThreshold` to `16 MiB` cut peak rebuild RSS `2.81x` (`2.885 -> 1.028 GiB`) and sped up rebuild (`13.14 -> 12.55 s`), but increased cumulative `maintenanceReachabilityScan` allocations (`0.33 GB -> 13.14 GB`).

---

## Verification & Reproduction

All verification gates passed on Linux (`host111`, AMD Ryzen 7 9700X, Go `1.26.0`):

```sh
go vet -trimpath ./cmd/density_codec_matrix/...
go test -p 2 -v -trimpath -race -count=1 ./cmd/density_codec_matrix/...
CGO_ENABLED=0 go test -p 2 -v -trimpath -count=1 ./cmd/density_codec_matrix/...
CGO_ENABLED=0 go build -trimpath -o /tmp/density_codec_bin ./cmd/density_codec_matrix
```

Full bare-metal matrix invocation on leased `host111` (after read-only copy into `/tmp/density_src_appdb` and `sudo -n fstrim -v /`):

```sh
/tmp/density_codec_bin \
  -src /tmp/density_src_appdb \
  -work-dir /tmp/density_codec_work \
  -pprof-dir /tmp/density_codec_out/pprof \
  -report-json /tmp/density_codec_out/report.json \
  -report-md /tmp/density_codec_out/report.md \
  -keep-dbs=false
```

Cleanup verification on `host111`: `/tmp/density_src_appdb` and all `/tmp/density_codec_*` directories were removed immediately after metric capture (`ls -ld /tmp/density*` -> `No such file or directory`), and compute lease `clease_ee86f8e0667a337c` was released.
