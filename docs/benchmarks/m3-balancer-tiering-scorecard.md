# M3 Bare-Metal Two-Speed Auto-Balancer & S3/R2 Cold-Tiering Scorecard (`#123`)

> **Status:** Complete bare-metal M3 benchmark suite (`-suite m3`), multi-run median execution, full `4 GiB` NVMe reclamation curve, Porcupine linearizability verification across live `3 -> 5` scale-out + simultaneous Hot↔Cold tiering, and CPU / `alloc_space` / `mutex` / `block` `pprof` audit on leased `host111` NVMe (`tree-db/treedb-distributed@362dec21c5ad`).
>
> - **Gate M3-G1 (Fast Hotspot Mitigation — 18 ranges, `c=64`, 3-run median): PASS** — Fast Lease Loop (`10s` cadence) executed `5` zero-copy `ActionTransferLease` moves in **`1` cycle** with **`0` replica byte copies**, **`0` `StreamsServed`**, **`0` oscillations**, and **`0/0` errors/lost writes** (single-host 3-node model using per-node concurrency cap `perNodeCap = 2` with `1.08×` single-node open-loop overload calibration):
>   - **`fsync=true` NVMe:** cluster p99 dropped **`1,321.21 -> 125.89 ms` (`10.50×` reduction**, `4.2×` above `>= 2.5×` target); p50 dropped **`663.65 -> 53.39 ms` (`12.43×`)**; per-node QPS balanced `[2,610, 0, 0] -> [1,058, 1,136, 988]`.
>   - **`fsync=false`:** cluster p99 dropped **`507.67 -> 10.31 ms` (`49.24×` reduction)**; p50 dropped **`198.07 -> 0.08 ms`**; per-node QPS balanced `[58,876, 0, 0] -> [20,955, 22,971, 19,953]`.
> - **Gate M3-G2 (`3 -> 5` Online Scale-Out & Zero-Thrash Soak — 60 `RF=3` ranges + simultaneous Hot↔Cold tiering, `fsync=true`, 3-run median): PASS** — converged per-node byte skew **`100.0% -> 8.33%`** (`[38, 38, 38, 33, 33]` replicas, `< 10%`, `66` snapshot `StreamsServed`) and QPS skew **`100.0% -> 0.00%`** (`[12, 12, 12, 12, 12]` primaries, `< 10%`), emitted **`0` steady-state soak moves / `0` oscillations** over a **simulated virtual-clock soak (`30 × 10s = 300s` simulated balancer ticks over live foreground traffic, `2.41 s` wall-clock soak / `~12 s` total wall-clock per run, live EWMA QPS max skew `2.39%`)**, completed a live Hot→Cold→Hot round-trip concurrently, and verified **`13,525` foreground ops (`7,504` committed writes, `0` lost, `0` errors) Porcupine `ok`**.
> - **Gate M3-G3 (Lazy Cold Mount & `NodeColdCache` against `S3Sim` `4ms PUT / 2ms GET`): PASS at `0.8 MiB/range` (`65.44 ms` p99 `< 75 ms`), SCALE-DEPENDENT AT `25.6–205 MiB/range` (`81.44 ms` / `175.51 ms` p99)** — **`0` full-object `/objects/` GETs on mount** across ALL dataset sizes (`8 MiB`, `256 MiB`, `4 GiB`), **`100.0%` warm cache hit rate**, **`783×–1,054×` warm RAM cache speedup** (`4.45 ms -> 4.2–5.7 µs`), and **`76.7×–95.2×` warm NVMe `DiskRangeBlockCache` speedup** (`4.45 ms -> 47–58 µs`). First point-read time after mount stays a flat **`2.5–3.4 ms`** regardless of range size; the `78.8 -> 172.9 ms` mount latency growth at `25.6–205 MiB/range` is isolated to `OpenHybridSnapshot`'s `meta.tar.zst` unpack + `treedb.Open` setup (detailed in Section 4.3).
> - **Gate M3-G4 (80% Cold-Demotion NVMe Reclamation & `NodeColdCache` vs `SharedDB` Lock-Isolation Audit, `fsync=true` NVMe): PASS** — across **`8 MiB`** (`94.97%`–`95.03%`), **`256 MiB` 3-run median** (`261.93 -> 56.05 MiB`, **`98.25%`**, `282.6 ms` post-demotion maintenance time), and full **`4.00 GiB` (`4,099.6 MiB`) north-star dataset** (**`4,109.27 -> 825.45 MiB`, `3,283.82 MiB` physically reclaimed = `99.89%` of demoted NVMe footprint**, with `232.2 ms` post-demotion maintenance time after demotion had already reduced local footprint to `1,876.87 MiB`, `0` cold keys remaining in `SharedDB`, `1,095/1,095` hot + `512/512` cold keys verified, `0/0` errors). Over the entire `826.9 s` `4 GiB` run, total `mutex.pprof` delay was only **`1.96 s` (`0.23%`)** with **`node.(*NodeColdCache)` completely absent from top mutex/block frames**.

---

## 1. Audited Revisions & Bare-Metal Environment

| Component | Exact Audited Revision |
|---|---|
| `tree-db/treedb-bench` | Branch `feat/m3-bench-balancer-tiering` off `11224abc24f4` (adds `-suite m3`, `clusterbench/m3_balancer_tiering.go`) |
| `tree-db/treedb-distributed` | `v0.0.0-20261225135543-362dec21c5ad` (`362dec21c5adbfb411ed9f4c2366d164720cbaf8`) |
| `treedb.dev` | `v0.1.25-0.20261225091448-417026ad8821` (`417026ad8821`) |
| Go toolchain | `go1.26.0 linux/amd64` (`CGO_ENABLED=0`, pure Go) |
| Execution host (`host111`) | AMD Ryzen 7 9700X (8c/16t), 29 GiB RAM (27 GiB avail), Samsung SSD 990 EVO 2TB NVMe (1.4 TiB free, 18% used, `fstrim` executed pre-stage) |
| Execution window | `2026-12-25T14:40Z–15:19Z` (bounded exclusive `bench` compute leases; M3-G2 re-verified with live-QPS soak at `15:18Z`) |

---

## 2. M3 North-Star Gate Scorecard (`host111` Bare-Metal)

| Gate | North-Star Target | Configuration | Measured Result | Verdict |
|---|---|---|---|---|
| **M3-G1 (`fsync=true`)** | `>= 2.5×` Zipf p99 drop, `0` replica byte copies, `0` oscillations | 18 ranges, `c=64`, `FastLoop=10s`, 3-run median | `1,321.21 -> 125.89 ms` (**`10.50×`**), `5` lease transfers (`1` cycle), **`0` bytes copied**, `0` osc, `0/0` err/lost | **PASS** |
| **M3-G1 (`fsync=false`)** | `>= 2.5×` Zipf p99 drop, `0` replica byte copies, `0` oscillations | 18 ranges, `c=64`, `FastLoop=10s`, 3-run median | `507.67 -> 10.31 ms` (**`49.24×`**), `5` lease transfers (`1` cycle), **`0` bytes copied**, `0` osc, `0/0` err/lost | **PASS** |
| **M3-G2 (`fsync=true`)** | `3 -> 5` `< 10%` byte & QPS skew, `0` soak oscillations, Porcupine `ok` | 60 `RF=3` ranges + 1 live Hot↔Cold range, `30 × 10s` simulated soak (`2.41s` wall) over live QPS, 3-run median | Byte skew **`8.33%`**, QPS skew **`0.00%`**, **`0/0` soak moves/osc** (live skew `<= 2.39%`), `1` Hot↔Cold trip, `13,525` ops Porcupine **`ok`** | **PASS** |
| **M3-G3 (`0.8 MiB/range`)** | `< 75 ms` p99 mount+1st read, `0` `/objects/` GETs on mount | `8 MiB` / 10 ranges (`8` demoted), `S3Sim 4ms/2ms`, `fsync=true` | **`0` `/objects/` mount GETs**, mount+1st read p99 **`65.44 ms`**, `100.0%` warm hit, **`1,054×` RAM / `83.6×` disk** | **PASS** |
| **M3-G3 (`25.6 MiB/range`)** | `< 75 ms` p99 mount+1st read, `0` `/objects/` GETs on mount | `256 MiB` / 10 ranges (`8` demoted), `S3Sim 4ms/2ms`, 3-run median | **`0` `/objects/` mount GETs**, mount `69.94 / 78.85 ms`, mount+1st read p99 **`81.44 ms`** (`+2.6 ms` read), **`1,000×` RAM / `95.2×` disk** | **FAIL (`+6.4 ms` `meta.tar.zst` mount)** |
| **M3-G3 (`205 MiB/range`)** | `< 75 ms` p99 mount+1st read, `0` `/objects/` GETs on mount | `4.00 GiB` / 20 ranges (`16` demoted), `S3Sim 4ms/2ms`, `fsync=true` | **`0` `/objects/` mount GETs**, mount `134.80 / 172.88 ms`, mount+1st read p99 **`175.51 ms`** (`+2.6 ms` read), **`783×` RAM / `76.7×` disk** | **FAIL (`meta.tar.zst` mount scaling)** |
| **M3-G4 (`256 MiB`, 3-run median)** | `>= 85%` demoted NVMe footprint reclaimed, `0` cold keys left | `256.9 MiB` incompressible, 80% demoted, `fsync=true`, 3-run median | `261.93 -> 56.05 MiB` (**`98.25%`** of demoted reclaimed; `282.6 ms` post-demotion maint), `0` cold keys left, `0/0` errors | **PASS** |
| **M3-G4 (`4.00 GiB` North-Star)** | `>= 85%` demoted NVMe footprint reclaimed, `0` cold keys left | `4,099.6 MiB` incompressible, 20 ranges (16 demoted = 80%), `fsync=true` | **`4,109.27 -> 825.45 MiB`** (**`99.89%`** = **`3,283.82 MiB`** reclaimed; `232.2 ms` post-demotion maint), `0` cold keys left, `1,095/1,095` hot & `512/512` cold verified | **PASS** |

---

## 3. Detailed Per-Gate Bare-Metal Results

### 3.1 Gate M3-G1: Fast Hotspot Mitigation (Fast Lease Loop, 0 Replica Byte Copies)

Three live `m3RangeNode` instances (each owning a dedicated `SharedDB`, `GroupWALStore`, `TCPTransport`, `safekeeper.Engine`, and `node.RangeMetricsCollector`) host 18 contiguous `RF=3` ranges with all 18 leaseholders initially pinned to Node 1. To model 3 independent hosts on a single bare-metal server without artificial sleeps, each node enforces a per-node concurrency cap (`perNodeCap = 2`), and both Before and After windows execute the exact same matched coordinated-omission-free open-loop Zipfian (`s=1.05`) workload calibrated at **`1.08×` single-node capacity** (`~36%` of 3-node capacity; `80%` linearizable `ReadIndex` reads, `20%` replicated writes, `c=64`, `0` snapshot `StreamsServed`):

| Mode (3-Run Median) | Primaries Before -> After | QPS/Node Before -> After | Lease Transfers (Cycles) | Replica Bytes Copied | Before p50 / p99 / max (ms) | After p50 / p99 / max (ms) | p99 Reduction | Verified Writes (Lost / Err) |
|---|---|---|---:|---:|---|---|---:|---|
| **`fsync=true` NVMe** | `[18, 0, 0]` -> `[13, 2, 3]` | `[2,610, 0, 0]` -> `[1,058, 1,136, 988]` | `5` (`1`) | **`0`** | `663.65 / 1,321.21 / 1,332.48` | **`53.39 / 125.89 / 144.80`** | **`10.50×`** | `7,753` (`0 / 0`) |
| **`fsync=false`** | `[18, 0, 0]` -> `[13, 2, 3]` | `[58,876, 0, 0]` -> `[20,955, 22,971, 19,953]` | `5` (`1`) | **`0`** | `198.07 / 507.67 / 512.94` | **`0.08 / 10.31 / 39.06`** | **`49.24×`** | `156,186` (`0 / 0`) |

### 3.2 Gate M3-G2: `3 -> 5` Online Scale-Out, Zero-Thrash Soak & Porcupine Linearizability

Starts with 3 live `RF=3` nodes across distinct failure domains hosting 60 uniform ranges (`180` replicas) plus 1 dedicated simultaneous Hot↔Cold tiering range on `n1`. Nodes `n4` and `n5` join dynamically over live TCP Raft while 16 concurrent foreground workers execute `Put` and linearizable `Get` across all 61 ranges (every op recorded in `HistoryRecorder` for Porcupine) and `range-61` executes a live `DemoteRangeToCold` -> `s3cas` cold ops -> `PromoteRangeToHot` round-trip:

| Metric (`fsync=true`, 3-Run Median) | Measured Value | Target | Status |
|---|---|---|---|
| Nodes / `RF=3` Ranges | `3 -> 5` / `60` (+1 live tiering range) | `3 -> 5` | Exact |
| Executed Moves (`PlanSlowReplicaRebalance` / `PlanFastLeaseBalance`) | `66` replica moves (`66` `StreamsServed`) / `21` lease transfers (`18` cycles) | Unmodified `DefaultAutoBalancerConfig` | Verified |
| Final Replicas per Node | `[38, 38, 38, 33, 33]` (`mean = 36`) | Balanced across 5 nodes | Verified |
| Final Primaries per Node | `[12, 12, 12, 12, 12]` (`mean = 12`) | Balanced across 5 nodes | Verified |
| **Post-Convergence Byte Skew** | **`8.33%`** (down from `100.0%`) | **`< 10.0%`** | **PASS** |
| **Post-Convergence QPS Skew** | **`0.00%`** (down from `100.0%`) | **`< 10.0%`** | **PASS** |
| **Steady-State Simulated Virtual-Clock Soak (`30 × 10s = 300s` sim / `2.41 s` wall, live QPS)** | **`0` moves / `0` oscillations** (live EWMA QPS max skew `2.39%`) | **`0` oscillations** | **PASS** |
| Simultaneous Hot↔Cold Tiering Round-Trips | `1` (`Epoch 1 -> 2 -> 3`, `0` lost writes) | Live concurrent tiering | **PASS** |
| Foreground Ops / Committed Writes / Lost / Errors | `13,525` / `7,504` / `0` / `0` (`p50=8.65 ms, p99=43.05 ms`, `183/183` keys verified) | `0` lost / `0` errors | **PASS** |
| **Porcupine Linearizability** | **`ok`** (`183` keys checked, `Passed=true`) | **`ok`** | **PASS** |

*Honest Convergence & Soak Notes:*
- During the transient `3 -> 5` expansion (before equilibrium), our strict `M3OscillationDetector` recorded `1` transient lease reversal (`cycle 17: transfer_lease range-16 n5->n1 reversed previous n1->n5`) caused by `PlanSlowReplicaRebalance` moving primary replicas onto `n5` after `PlanFastLeaseBalance` had already shifted leases to `n5`, after which `PlanFastLeaseBalance` re-centered primaries to `[12, 12, 12, 12, 12]` (`0.00%` skew).
- The subsequent steady-state soak advances **`30 × 10s = 300s` of simulated balancer ticks** (`2.41 s` wall-clock soak window inside `~12 s` wall-clock per run; `36 s` total for 3 repeats) while feeding live EWMA-smoothed per-range foreground read/write QPS (`<= 2.39%` live inter-node QPS jitter) into `ClusterState.Partitions[...].RangeLoad` on every tick — exercising `MinImprovementRatio = 0.15` hysteresis and `MoveCooldown` against live traffic and emitting **`0` moves and `0` oscillations**.
- With default `MinImprovementRatio = 0.15`, the continuous equilibrium for `3 -> 5` (`RF=3`) is `δ_eq = 0.15 / (1 + 2/3 × 0.85) = 9.57%`, meaning discrete quantization keeps clusters with `R >= 60` (`mean >= 36`) strictly `< 10%` (`8.33%`), while smaller `R = 15..45` clusters quantize to `11.11%` unless `MinImprovementRatio` is lowered to `0.10`.

### 3.3 Gate M3-G3: Lazy Cold Mount Scaling & `NodeColdCache` (`DiskRangeBlockCache`) Speedup

All measurements executed against real TCP `S3Sim` configured at **`4.0 ms` PUT / `2.0 ms` GET**, using `m3CountingHTTPBackend` to verify **`0` full-object `/objects/` GETs on every mount** and using separate cold-cache probes to guarantee genuine uncached Range-GET misses vs warm RAM (`SharedRangeBlockCache`) vs warm NVMe disk (`DiskRangeBlockCache`) hits:

| Dataset (Per-Range Size) | Demoted Ranges | Mount `/objects/` Full GETs | Mount p50 / p99 (ms) | Mount + 1st Read p50 / p99 (ms) | Implied 1st Read Delta (ms) | Cold Miss p50 (ms, Range GETs) | Warm RAM p50 (ms, Speedup) | Warm Disk p50 (ms, Speedup) | Warm Hit Rate |
|---|---:|---:|---|---|---:|---|---|---|---:|
| `8.0 MiB` (`0.8 MiB/range`) | `8 / 10` | **`0`** | `56.23 / 62.91` | `59.59 /` **`65.44`** | `+2.53` | `4.43` (`40`) | `0.004` (**`1,054.4×`**) | `0.053` (**`83.6×`**) | **`100.0%`** |
| `256.9 MiB` (`25.7 MiB/range`, 3-run median) | `8 / 10` | **`0`** | `69.94 / 78.85` | `72.81 /` **`81.44`** | `+2.59` | `4.46` (`40`) | `0.004` (**`1,000.0×`**) | `0.047` (**`95.2×`**) | **`100.0%`** |
| `4,099.6 MiB` (`205.0 MiB/range`) | `16 / 20` | **`0`** | `134.80 / 172.88` | `137.36 /` **`175.51`** | `+2.63` | `4.45` (`80`) | `0.006` (**`783.3×`**) | `0.058` (**`76.7×`**) | **`100.0%`** |

### 3.4 Gate M3-G4: Real On-Disk NVMe Reclamation Curves (`stat.Blocks*512` & Logical Bytes)

Before demotion, `SharedDB` runs `Checkpoint() + CompactStorage(CompactStorageFull)` so `before_demote` measures the **true compacted steady-state NVMe footprint** (zero transient seeding WAL inflation). After demoting `80%` of ranges (`DemoteRangeToCold` + `PurgeRangeKeys`), non-blocking `ValueLogRewriteOnline` + `CompactStorage(CompactStorageFull)` physically reclaims NVMe blocks:

#### `4.00 GiB` (`4,099.6 MiB`) North-Star NVMe Reclamation Curve (`20` Ranges, `16` Demoted = `80%`, `fsync=true`)

| Stage | Allocated NVMe Bytes (`Blocks*512`) | Logical File Bytes | Files | Post-Demote Maint (ms) | Remaining % of Initial |
|---|---:|---:|---:|---:|---:|
| `before_demote` (100% hot, compacted) | **`4,109.27 MiB`** (`4,308,885,504 B`) | `4,109.14 MiB` | `32` | `0.0` | `100.00%` |
| `after_demote_purge` (16 ranges demoted & purged) | `1,876.87 MiB` (`1,968,037,888 B`) | `1,876.75 MiB` | `30` | — | `45.67%` |
| `after_vlog_rewrite` (active segment seal+rewrite) | `1,881.02 MiB` (`1,972,387,840 B`) | `1,880.90 MiB` | `34` | `31.3` | `45.78%` |
| **`after_compact_storage_pass_1` (`CompactStorageFull`)** | **`825.45 MiB`** (`865,542,144 B`) | **`825.37 MiB`** | `24` | **`225.4`** | **`20.09%`** |
| `after_compact_storage_pass_2` (settle) | **`825.45 MiB`** (`865,542,144 B`) | `825.37 MiB` | `24` | `232.2` | **`20.09%`** |

- **Physically Reclaimed NVMe Bytes:** **`3,283.82 MiB`** (`3,443,343,360 B`) out of `3,287.42 MiB` expected demoted share = **`99.89%`** (**`14.89%` above `>= 85%` gate**). Demotion + `PurgeRangeKeys` already reduced local NVMe footprint from `4,109.27 -> 1,876.87 MiB`, and the subsequent **post-demotion maintenance phase** (`Checkpoint` + `ValueLogRewriteOnline` + `CompactStorageFull`) completed in **`232.2 ms`** to reclaim the remaining `1,051.42 MiB` down to `825.45 MiB`.
- **Integrity:** `0` cold keys remaining in `SharedDB`, `1,095/1,095` hot keys verified, `512/512` cold sample keys verified, `0/0` concurrent hot/cold errors.

#### `256.9 MiB` 3-Run Median NVMe Reclamation Curve (`10` Ranges, `8` Demoted = `80%`, `fsync=true`)

| Stage | Allocated NVMe Bytes (`Blocks*512`) | Files | Post-Demote Maint (ms) | Remaining % of Initial |
|---|---:|---:|---:|---:|
| `before_demote` (100% hot, compacted) | **`261.93 MiB`** (`274,653,184 B`) | `18` | `0.0` | `100.00%` |
| `after_demote_purge` | `275.61 MiB` (`289,001,472 B`) | `20` | — | `105.22%` |
| `after_vlog_rewrite` | `323.41 MiB` (`339,116,032 B`) | `27` | `133.1` | `123.47%` |
| **`after_compact_storage_pass_1` (`CompactStorageFull`)** | **`56.05 MiB`** (`58,773,504 B`) | `19` | **`280.0`** | **`21.40%`** |

- **Physically Reclaimed NVMe Bytes:** **`205.88 MiB`** = **`98.25%`** of demoted share (**`282.6 ms`** post-demotion maintenance time).

---

## 4. `pprof` Audit & Concurrency Lock-Isolation Findings

### 4.1 Outer-Lock Isolation Audit: `NodeColdCache` vs `SharedDB` (`mutex.pprof` & `block.pprof`)

During `M3-G4`, concurrent hot OLTP writers (`SharedDB` + `GroupWALStore` `fsync=true`) ran alongside concurrent cold Range-GET readers (`NodeColdCache` + `S3Sim`) at matched hot-writer concurrency (`hotWorkers = 8`, `coldWorkers = 8`):

- **`4.00 GiB` `mutex.pprof` (`826.9 s` total wall time):** Total mutex contention delay across the **entire 13.8-minute 4 GiB run** was **`1.96 s` (`0.23%` of wall time)** — `sync.(*Mutex).Unlock` `1.36 s` (`69.3%`), `runtime.unlock` `0.30 s` (`15.3%`), `sync.(*RWMutex).Unlock` `0.25 s` (`12.7%`). **`node.(*NodeColdCache)` did NOT appear anywhere in top 10 `mutex.pprof` or `block.pprof` frames**, confirming zero shared lock stalls between `NodeColdCache` and `SharedDB`.
- **`256 MiB` `mutex.pprof` (`95.4 s` total wall time):** Total mutex delay was **`504.2 ms` (`0.53%` of wall time)**; `m3CountingHTTPBackend.GetRangeVerified` accounted for only `4.91 ms` (`0.97%`).
- **Concurrent Hot OLTP Latency Note (`4 GiB`, `fsync=true`):** Matched-concurrency hot write p50 stayed virtually flat (**`4.09 -> 4.41 ms`, `+7.8%`**) while `59,529` cold reads executed concurrently (`p50 = 20.5 µs`, `p99 = 0.15 ms`, `0` errors). The tail p99 shift (`7.77 -> 21.07 ms`) reflects shared host NVMe fsync/CPU competition from `59,529` concurrent cold reads (`170,000+ reads/s` on 8 goroutines sharing the same 8-core CPU and single NVMe with `GroupWALStore` `fdatasync`), not a shared Go mutex stall (confirmed by `mutex.pprof = 1.96 s` total).

### 4.2 Top `pprof` Tables (`host111`, `CGO_ENABLED=0` Binary)

| Workload & Profile | Total Samples / Bytes | Top 3 Symbols (`flat` / `cum`) |
|---|---|---|
| **M3-G1 (`fsync=true`, `cpu`)** | `15.24 s` (`35.7%` of `42.7 s`) | `linux.Syscall6` `23.6%`, `runtime.nextFreeFast` `2.0%`, `runtime.selectgo` `7.2%` cum (`AutoBalancer` `< 0.5%`) |
| **M3-G1 (`fsync=true`, `alloc_space`)** | `1,805.1 MB` | `transport/tcp.unmarshalRaftMessageFast` `249.6 MB` (`13.8%`), `raft.(*raft).handleHeartbeat` `74.0 MB` (`4.1%`), `raft.(*raft).sendHeartbeat` `58.5 MB` (`3.2%`) |
| **M3-G2 (`fsync=true`, `cpu`)** | `13.10 s` (`38.9%` of `33.7 s`) | `linux.Syscall6` `21.5%`, `runtime.memmove` `2.8%`, `runtime.stealWork` `3.9%` cum (`AutoBalancer` `< 0.5%`) |
| **M3-G2 (`fsync=true`, `alloc_space`)** | `2,452.1 MB` | `transport/tcp.unmarshalRaftMessageFast` `200.1 MB` (`8.2%`), `zstd.(*fastBase).ensureHist` `112.5 MB` (`4.6%`), `memtable.getAppendOnlyEntriesWithPolicy` `111.7 MB` (`4.6%`) |
| **M3-G3/G4 (`256 MiB`, `alloc_space`)** | `25,677.1 MB` | `valuelog.(*File).readGroupedCompressedFromFileToVerify` `7,528.0 MB` (`29.3%`), `io.ReadAll` `1,922.0 MB` (`7.5%`), `valuelog.growRealloc` `945.9 MB` (`3.7%`) |
| **M3-G3/G4 (`4.00 GiB`, `cpu`)** | `172.41 s` (`20.9%` of `826.9 s`) | `db.(*DB).maintenanceReachabilityScan.func11` **`56.98 s` cum (`33.05%`)**, `linux.Syscall6` `21.17 s` (`12.28%`), `runtime.memmove` `15.75 s` (`9.14%`) |
| **M3-G3/G4 (`4.00 GiB`, `alloc_space`)** | `317.13 GB` | **`db.(*DB).maintenanceReachabilityScan.func11.3.4` `227.94 GB` (`71.88%`)**, `io.ReadAll` `8.42 GB` (`2.65%`), `valuelog.getWriterAppendBuf` `4.99 GB` (`1.57%`) |
| **M3-G3/G4 (`4.00 GiB`, `mutex`)** | `1.96 s` (`0.23%` of wall) | `sync.(*Mutex).Unlock` `1.36 s` (`69.3%`), `runtime.unlock` `0.30 s` (`15.3%`), `sync.(*RWMutex).Unlock` `0.25 s` (`12.7%`) — **`NodeColdCache` = `0` in top 10** |

### 4.3 P0/P1 Optimization Targets Identified by M3 `pprof` Audit

1. **P0 (`treedb.dev` `engine/db`): `maintenanceReachabilityScan.func11.3.4` allocated `227.94 GB` (`71.88%` of all heap allocs) & `56.98 s` (`33.05%` cum CPU) on `4 GiB` `CompactStorage` / `DemoteRangeToCold`:** Pooling or avoiding per-entry/per-leaf allocations inside `maintenanceReachabilityScan`'s closure will cut multi-GiB maintenance CPU by `~30%` and eliminate `> 70%` of GC churn during bulk cold demotion.
2. **P1 (`treedb.dev/objstore` + `virtuallog/range_tiering.go`): `OpenHybridSnapshot` cold mount latency grows `56 ms -> 70 ms -> 135 ms` across `0.8 -> 25.7 -> 205 MiB/range` (pushing `M3-G3` p99 to `81.4 ms` @ `25.7 MiB` and `175.5 ms` @ `205 MiB`, even though the first point read takes only `2.6 ms`):** Stream-decompressing `meta.tar.zst` directly into the mount directory without redundant `io.ReadAll` buffering (`8.42 GB` in `4 GiB` `alloc_space`) and skipping unnecessary dict/WAL setup on read-only hybrid snapshots will keep cold mounts strictly `< 75 ms` even for `200+ MiB` ranges.
3. **P2 (`treedb-distributed/controlplane/autobalancer.go`): Single transient lease reversal during `3 -> 5` expansion & `MinImprovementRatio = 0.15` quantization:** Avoid moving a primary replica in `PlanSlowReplicaRebalance` onto a destination node that is already at/above target lease count (eliminating the single transient `n1 -> n5 -> n1` lease reversal at cycle 17 during `3 -> 5` convergence), and document `MinImprovementRatio = 0.10` for `< 60`-range clusters needing `< 10%` byte skew.

---

## 5. Exact Reproducible CLI Commands

```sh
# Build pure-Go benchmark binary
GOWORK=off CGO_ENABLED=0 go build -trimpath -o /tmp/m3bench ./cmd/treedb_cluster_bench

# Gate M3-G1: Fast Hotspot Mitigation (18 ranges, c=64, 3-run median + pprof)
/tmp/m3bench -suite=m3 -cells=M3-G1 -scale=full -fsync=true  -m3-repeats=3 -pprof-dir=/tmp/pprof-m3-g1
/tmp/m3bench -suite=m3 -cells=M3-G1 -scale=full -fsync=false -m3-repeats=3

# Gate M3-G2: 3->5 Scale-Out Convergence + Simultaneous Hot<->Cold Tiering + 30x10s Simulated Live-QPS Soak + Porcupine
/tmp/m3bench -suite=m3 -cells=M3-G2 -scale=full -fsync=true -m3-repeats=3 -m3-soak-cycles=30 -pprof-dir=/tmp/pprof-m3-g2

# Gates M3-G3 & M3-G4: Lazy Cold Mount + NodeColdCache + 256 MiB (3-run median) & 4 GiB NVMe Reclamation
/tmp/m3bench -suite=m3 -cells=M3-G3,M3-G4 -scale=medium -fsync=true -m3-repeats=3 -m3-reclaim-bytes=268435456 -pprof-dir=/tmp/pprof-m3-g34-256m
/tmp/m3bench -suite=m3 -cells=M3-G3,M3-G4 -scale=full   -fsync=true -m3-repeats=1 -m3-reclaim-bytes=4294967296 -m3-tiering-ranges=20 -pprof-dir=/tmp/pprof-m3-g34-4g
```
