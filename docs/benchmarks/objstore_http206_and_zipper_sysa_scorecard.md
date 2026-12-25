# `objstore` HTTP-206 128 KiB Range-Read Latency & System A Cold Zipper Elevator-Prefetch Scorecard (`WP-2B`)

- **Issue:** `tree-db/treedb-bench#120` (Parent umbrella: `tree-db/treedb-strategy#13`)
- **Date (UTC):** `2026-12-25`
- **Pinned Engine Commit:** `tree-db/treedb@c6dffb4ad060ed8650caf50c4c00a85f4584a74f` (`v0.1.25-0.20261225184355-c6dffb4ad060`)
- **Host (System A, exclusive bare-metal lease on `host111`):**
  - CPU: `AMD Ryzen 7 9700X 8-Core Processor` (16 logical threads, 32 MiB L3)
  - Memory: `29 GiB` RAM
  - Storage: `Samsung SSD 990 EVO 2TB` NVMe (`nvme0n1`) + `ADATA LEGEND 860 931.5G` NVMe (`nvme1n1`)
  - OS / Kernel: Ubuntu Linux `7.0.0-31-generic` (`x86_64`)
  - Toolchain: `go1.26.0 linux/amd64` (`CGO_ENABLED=0` for `cmd/objstore_http206_bench`)

---

## Scope & Claim Boundaries (Mandatory Disclosure)

1. **Local HTTP-206 Loopback vs. Live Cloud Object Stores:** `cmd/objstore_http206_bench` uses an in-process HTTP/1.1 Range (`206 Partial Content`) server on `127.0.0.1` (`net/http/httptest`) paired with public `treedb.dev/objstore` APIs (`objstore.NewHTTPBackend`, `objstore.PublishSnapshot`, `objstore.OpenHybridSnapshot`, `objstore.NewSharedRangeBlockCache`, `objstore.NewDiskRangeBlockCache`, `objstore.RangeReaderOptions{BlockSize: 128 << 10}`).
   - The `cold_http206_loopback` arm measures **local engine + HTTP/1.1 `206` framing + ETag/Content-Range validation + `128 KiB` block-cache fill overhead** on loopback — it is **NOT** live public AWS S3 or Cloudflare R2 WAN latency.
   - The `cold_http206_emulated_wan_rtt` arm injects a **synthetic `25 ms` handler delay** inside the HTTP `206` server to demonstrate end-to-end point-read latency under cloud-like WAN RTT without conflating loopback timing with live internet object-store latency.
2. **`warm_disk_cache` OS Page Cache Note:** `warm_disk_cache` flushes `SharedRangeBlockCache` completely (opening a brand-new empty RAM cache on a fresh `OpenHybridSnapshot` handle) and verifies `0` HTTP requests and `512/512` probes hitting `DiskRangeBlockCache` (reading `TDB1`-framed `128 KiB` files + Castagnoli CRC32C verification + RAM promotion). Because the cache files were written by Tier 1 on the same NVMe host without root `drop_caches`, Linux VFS page cache holds the recently written `.bin` block files; raw cold-NVMe media misses add ~40–100 µs of device read latency on top of the measured `23.5 µs` VFS + CRC32C + decode path.
3. **Zero Internal Imports:** `cmd/objstore_http206_bench` imports strictly public `treedb.dev` and `treedb.dev/objstore` packages (enforced by AST test `TestNoInternalTreeDBImports`).

---

## Part 1 (§5.3): `objstore` HTTP-206 `128 KiB` Range-Read & 3-Tier Cache Latency

### Workload & Isolation Methodology

- **Snapshot:** `32,768` keys × `4,096 B` deterministic incompressible (SplitMix64) values, `ProfileCommandWALDurable`, `ValueLog.PointerThreshold=64`, `ValueLog.Compression=off`, `IndexOuterLeavesInValueLog=false`, published via `objstore.PublishSnapshot` (`snapshot_id=http206-bench-v1`, `remote_segments=3`, `remote_segment_bytes=134,905,856 B` [128.66 MiB], `meta_bytes=101,029–101,782 B`).
- **Strict Disjoint-Block Isolation:** `512` shuffled point-read probes spaced by stride `64` keys (`256 KiB = 2 × 128 KiB`) and offset by `+32` keys (`128 KiB`) from both ends so no two probe keys can share a `128 KiB` block (even across block boundaries) and no probe touches Block `0` or the EOF tail block.
- **Internal Engine Caches Disabled:** `GroupedFrameCacheEntries=-1`, `GroupedFrameCacheMaxBytes=-1`, `LeafPageReadCacheEntries=-1` so every timed `db.Get` traverses `objstore`'s `SharedRangeBlockCache -> DiskRangeBlockCache -> HTTP-206` hierarchy.
- **Per-Probe Verification:** Every `Get` checks byte-for-byte value parity (`512/512` and `64/64`) and records per-probe counter deltas (`probes_with_http_fetch`, `probes_with_disk_hit`, `probes_with_ram_only_hit`).
  - *Note on intra-`Get` `RAMHits`:* Each TreeDB point read issues a header `ReadAt` (which misses on cold/disk tiers and populates `SharedRangeBlockCache`) followed by a payload `ReadAt` inside the same `128 KiB` block (an intra-`Get` RAM hit preventing a second HTTP `206` round-trip). `probes_with_http_fetch=512/512` (cold) and `probes_with_disk_hit=512/512` (warm disk) with `probes_with_ram_only_hit=0` prove zero inter-key cache leakage.
  - Across `512` probes, `39` records straddle a `128 KiB` boundary, yielding `551` distinct `128 KiB` blocks (`551 × 131,072 = 72,220,672 B` transferred over HTTP `206`, `551` `.bin` files = `72,225,080 B` on NVMe including the 8-byte `TDB1`+CRC32C header per file).

### Reproduction Command (System A / `host111`)

```sh
CGO_ENABLED=0 go build -trimpath -o /tmp/wp2b-objstore-bin ./cmd/objstore_http206_bench
for seed in 42 43 44; do
  /tmp/wp2b-objstore-bin \
    -block-size=131072 -num-keys=32768 -value-size=4096 \
    -probes=512 -synthetic-probes=64 -synthetic-rtt=25ms \
    -ram-cache-bytes=134217728 -compression=off -seed="$seed"
done
```

### Summary (3-Run Median across Seeds `42`, `43`, `44`)

| Tier | Ops | Median p50 (µs) | Median p95 (µs) | Median p99 (µs) | Median Mean (µs) | Median Throughput (ops/s) | HTTP `206` Reqs | Aligned `128 KiB` | HTTP `206` Bytes | Disk Hits | RAM Hits | Tier Isolation (HTTP / Disk / RAM-only) | Parity |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| `cold_http206_loopback` | 512 | **104.1** | **206.7** | **330.8** | 122.8 | 8,052.3 | 551 | 551/551 (100%) | 72,220,672 | 0 | 551* | 512 / 0 / 0 | 512/512 |
| `warm_disk_cache` | 512 | **23.5** | **54.3** | **102.0** | 30.6 | 31,296.4 | **0** | 0/0 | 0 | 551 | 551* | 0 / 512 / 0 | 512/512 |
| `warm_ram_cache` | 512 | **3.3** | **4.3** | **10.3** | 3.8 | 211,530.6 | **0** | 0/0 | 0 | 0 | 1,063 | 0 / 0 / 512 | 512/512 |
| `cold_http206_emulated_wan_rtt` *(25 ms synthetic)* | 64 | **25,831.3** *(25.83 ms)* | **26,183.2** *(26.18 ms)* | **26,272.9** *(26.27 ms)* | 25,808.9 | 38.74 | 64 | 64/64 (100%) | 8,388,608 | 0 | 64* | 64 / 0 / 0 | 64/64 |

*\*Intra-`Get` payload read hitting the `128 KiB` block just fetched by that same `Get`'s header read (0 inter-key RAM hits).*

### Key Ratios (3-Run Medians)

- **Warm `DiskRangeBlockCache` vs. Cold HTTP-206 Loopback:** `4.43×` lower p50 latency (`23.5 µs` vs. `104.1 µs`), `0` HTTP requests.
- **Warm `SharedRangeBlockCache` vs. Warm `DiskRangeBlockCache`:** `7.12×` lower p50 latency (`3.3 µs` vs. `23.5 µs`), `0` HTTP requests, `0` disk reads.
- **Warm `SharedRangeBlockCache` vs. Cold HTTP-206 Loopback:** `31.5×` lower p50 latency (`3.3 µs` vs. `104.1 µs`).
- **Warm `DiskRangeBlockCache` / `SharedRangeBlockCache` vs. Emulated `25 ms` WAN RTT:** `1,099×` / `7,828×` lower p50 latency (`23.5 µs` / `3.3 µs` vs. `25.83 ms`).
- **Engine + HTTP-206 Framing Overhead under `25 ms` WAN RTT:** Loopback cold fetch adds ~`104 µs` (`0.4%` of a `25 ms` WAN RTT; the remaining ~`0.73 ms` in the `25.83 ms` median is Linux `time.NewTimer` wakeup slack).

### All 3 Individual Runs (Verbatim Receipts)

| Run (Seed) | Tier | p50 (µs) | p95 (µs) | p99 (µs) | Mean (µs) | Min (µs) | Max (µs) | Ops/s | HTTP 206 Reqs |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Run 1 (`42`) | `cold_http206_loopback` | 109.0 | 219.8 | 382.4 | 138.2 | 90.4 | 615.6 | 7,153.8 | 551 |
| Run 2 (`43`) | `cold_http206_loopback` | 104.1 | 206.7 | 330.8 | 122.8 | 88.4 | 693.0 | 8,052.3 | 551 |
| Run 3 (`44`) | `cold_http206_loopback` | 102.4 | 204.0 | 241.3 | 120.0 | 87.6 | 613.0 | 8,236.1 | 551 |
| Run 1 (`42`) | `warm_disk_cache` | 24.6 | 54.3 | 102.0 | 31.2 | 22.2 | 167.1 | 31,085.1 | 0 |
| Run 2 (`43`) | `warm_disk_cache` | 23.5 | 53.9 | 102.0 | 30.4 | 20.8 | 408.6 | 31,365.1 | 0 |
| Run 3 (`44`) | `warm_disk_cache` | 23.4 | 55.4 | 110.9 | 30.6 | 21.1 | 369.1 | 31,296.4 | 0 |
| Run 1 (`42`) | `warm_ram_cache` | 2.9 | 3.6 | 7.4 | 3.3 | 2.3 | 134.8 | 218,061.4 | 0 |
| Run 2 (`43`) | `warm_ram_cache` | 3.4 | 5.5 | 10.9 | 4.2 | 2.7 | 138.1 | 183,856.7 | 0 |
| Run 3 (`44`) | `warm_ram_cache` | 3.3 | 4.3 | 10.3 | 3.8 | 2.7 | 147.5 | 211,530.6 | 0 |
| Run 1 (`42`) | `cold_http206_emulated_wan_rtt` | 25,834.8 | 26,183.2 | 26,272.9 | 25,841.4 | 25,379.2 | 26,272.9 | 38.69 | 64 |
| Run 2 (`43`) | `cold_http206_emulated_wan_rtt` | 25,807.9 | 26,241.1 | 26,549.6 | 25,786.3 | 25,311.2 | 26,549.6 | 38.77 | 64 |
| Run 3 (`44`) | `cold_http206_emulated_wan_rtt` | 25,831.3 | 26,021.4 | 26,185.2 | 25,808.9 | 25,225.3 | 26,185.2 | 38.74 | 64 |

---

## Part 2 (§4.3): System A Cold Zipper Elevator-Prefetch Re-Verification

### Command & Exact Pinned Commit

- **Repository & Commit:** `tree-db/treedb@c6dffb4ad060ed8650caf50c4c00a85f4584a74f`
- **Host:** System A (`host111`, AMD Ryzen 7 9700X 8-Core / 16 threads, Linux `7.0.0-31-generic`, Go `1.26.0`)
- **Workload:** `Zipper.Apply` over `64` logical outer leaves stored at shuffled physical offsets across `2` ZSTD-compressed `K=32` grouped frames with `IntegrityVerify` enabled and cold `leafPageReadCache` + cold `GroupedFrameCache` reset before every timed iteration.
- **Exact Command:**

```sh
go test -run=^$ -bench=^BenchmarkZipperApplyColdOuterLeaves$ -benchmem -count=6 ./engine/db
```

### Summary (6-Trial Medians on System A)

| Mode | Median `ns/op` | Median `frame_reads/op` | Median `leaves/s` | Median `B/op` | `allocs/op` | Speedup vs. Serial | Frame-Read Reduction |
|---|---:|---:|---:|---:|---:|---:|---:|
| `mode=serial_single_leaf-16` | **2,825,199** *(2.825 ms)* | **64.00** | **22,653** | 1,173.5 | 2 | 1.00× | 1.0× |
| `mode=batch_prefetch-16` | **245,399** *(0.245 ms)* | **4.000** | **260,800** | 4,651 | 12 | **11.51×** | **16.0×** (`-93.75%`) |

### All 6 Raw Trials (Verbatim Output)

| Trial | Mode | Iterations | `ns/op` | `frame_reads/op` | `leaves/s` | `B/op` | `allocs/op` |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | `mode=serial_single_leaf-16` | 424 | 2,829,023 | 64.00 | 22,623 | 1,174 | 2 |
| 2 | `mode=serial_single_leaf-16` | 423 | 2,821,322 | 64.00 | 22,684 | 1,174 | 2 |
| 3 | `mode=serial_single_leaf-16` | 421 | 2,825,703 | 64.00 | 22,649 | 1,173 | 2 |
| 4 | `mode=serial_single_leaf-16` | 422 | 2,845,971 | 64.00 | 22,488 | 1,173 | 2 |
| 5 | `mode=serial_single_leaf-16` | 422 | 2,824,695 | 64.00 | 22,657 | 1,175 | 2 |
| 6 | `mode=serial_single_leaf-16` | 422 | 2,823,143 | 64.00 | 22,670 | 1,172 | 2 |
| 1 | `mode=batch_prefetch-16` | 4,950 | 244,311 | 4.000 | 261,961 | 4,608 | 12 |
| 2 | `mode=batch_prefetch-16` | 4,786 | 245,739 | 4.000 | 260,439 | 4,636 | 12 |
| 3 | `mode=batch_prefetch-16` | 4,923 | 245,135 | 4.000 | 261,080 | 4,666 | 12 |
| 4 | `mode=batch_prefetch-16` | 4,839 | 245,124 | 4.000 | 261,093 | 4,720 | 12 |
| 5 | `mode=batch_prefetch-16` | 4,932 | 246,534 | 4.000 | 259,599 | 4,666 | 12 |
| 6 | `mode=batch_prefetch-16` | 4,912 | 245,663 | 4.000 | 260,519 | 4,607 | 12 |

---

## Validation & Hygiene Receipts

- **RED Receipt (before `main.go` existed):** `go test -p 4 -count=1 ./cmd/objstore_http206_bench/...` failed to compile (`undefined: newHTTPRangeStore`, `defaultBenchConfig`, `runBenchmark`, etc.).
- **GREEN Receipts (on leased `host111`, `go1.26.0 linux/amd64`):**
  - `go vet -trimpath ./cmd/objstore_http206_bench/...` — PASS (`0` issues)
  - `go test -p 4 -trimpath -race -v -count=1 ./cmd/objstore_http206_bench/...` — PASS (`4/4` tests in `1.576s`, `-race` clean, AST import guard clean)
  - `CGO_ENABLED=0 go build -trimpath ./cmd/objstore_http206_bench` — PASS
- **Cleanup Receipt:** Removed `/tmp/wp2b-*` and `/tmp/objstore_http206_*` on `host111` (verified empty) and released exclusive lease `clease_cd143f8319ab9422`.
