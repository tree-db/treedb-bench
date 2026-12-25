# M2 Bare-Metal Sharding, `O(1)` Splits, 2,000-Range Density & S3/R2 Seeding Scorecard (`#119`)

> **Status:** Complete bare-metal benchmark suite (`-suite m2`), 3-host `host111` / `host171` / `host185` measurements, and `pprof` audit complete against `tree-db/treedb-distributed@17446e77` (`M2-1`..`M2-5` merged).
>
> - **PASS on bare metal:**
>   - **Gate M2-G1 (`O(1)` Online SplitBarrier, `128 MiB`, `c=64`, `fsync=false`):** **`p99 = 2.695 ms` (`< 5.0 ms`)**, `Apply p99 = 0.571 ms`, `AdminSplit p99 = 3.450 ms`, **`186,097 writes/s`**, `31` cascading splits (`1 -> 32`) + `4` live merges (`32 -> 28`), `94,917 / 94,917` keys verified (`0` lost, `0` failed), `36 / 36` contiguity checks ok, **`189,834` Porcupine ops `ok`**.
>   - **Gate M2-G2 (`2,000`-Range `SharedDB` Density, `fsync=true`):** **`2,000 / 2,000` ranges** on `1 SharedDB` + `1 safekeeper.Engine` + `1 GroupWALStore` mounted in `980.3 ms`, **`3.96 MiB` incremental RSS** (`131.27 MiB` total — **129× under `<= 512 MiB` ceiling**), **`7 -> 19` open FDs** (`/proc/self/fd`, `+12` FDs — **6.7× under `< 128` ceiling**), **`22` goroutines**, **`23.2 ns`** lock-free `RangeCache.Lookup`, `0` write errors.
>   - **Gate M2-G4 (3-Host `256 MiB` Off-Leader S3/R2 Seeding vs P2P TCP, `fsync=true`):** Follower-staged S3/R2 hydration delivered **`316.6 MB/s`** (`816 ms`, `16,384/16,384` keys verified 100%) with **`0` snapshot bytes served by the leader** and **`-11.99%` leader OLTP p99 delta** (`20.18 -> 17.76 ms`, `1,727.5 -> 1,724.0 w/s`, well under `< +2.0%`), whereas leader-served P2P TCP crashed leader OLTP **4.61×** (`374.3 w/s`), spiked leader p99 **`+428.38%`** (`106.62 ms`), and hydrated at only `6.0 MB/s` (`43.4 s`).
> - **FAIL / Actionable P0 Optimization Targets Identified (for follow-up PRs in `tree-db/treedb-distributed`):**
>   - **Gate M2-G1 (`fsync=true` NVMe):** `SplitBarrier` apply itself is `O(1)` (`p50 = 0.030 ms`, `p99 = 0.103 ms`), but end-to-end foreground `SplitPauseLatency p99` is `15.956 ms` (`+2.88 ms` above steady-state NVMe `write_latency p99 = 13.081 ms`) because `gateway/router.go:597` sleeps `retryBackoff(0) = 10 ms` when `RangeRouter.SubmitKey` sees `LocalHost(R_right) == nil` during `BootSplitRight` (`10.23 s` in `block.pprof`), compounded by `BootSplitRight` WAL fsync queueing (`AdminSplit p99 = 126.9 ms`).
>   - **Gate M2-G3 (3-Host `24`-Range Horizontal Scaling):** Achieved `0.85x` (`c=64, fsync=true`), `0.67x` (`c=256, fsync=true`), and `0.68x` (`c=192, fsync=false`) vs `>= 2.2x` target (`0` errors, `0` lost). `pprof` proves zero cross-range lock contention (`< 1%` mutex delay, `~98%` idle CPU!), isolating two structural root causes: (1) `host111 <-> host171` has a `51.4 ms` asymmetric link RTT (vs `1.31 ms` `host111 <-> host185`), so round-robin writes hitting `host171`'s 8 primaries stall every worker for `> 100 ms`; and (2) with `RF = 3` across `N = 3` hosts, every node still replicates and applies 100% of cluster writes into its single `SharedDB` + `GroupWALStore` while paying per-group heartbeat alloc churn across 25 Raft groups (`14.4%` `readFrameWithScratch`).
>   - **New Bug Discovered (`node/range_manager.go:687`):** `RangeManager.RemoveRange` calls linearizable quorum `mr.skLoglet.Watermark(ctx)` before closing a range; removing a 3-voter range after peer loss hangs indefinitely until `ctx` expires.

---

## 1. Audited Revisions & Bare-Metal Environment

| Component | Version / SHA |
|---|---|
| `tree-db/treedb-bench` base SHA | `1f3ccab` + `feat/m2-bench-sharding-splits` (`#119`) |
| `tree-db/treedb-distributed` | `v0.0.0-20261225111359-17446e77d80a` (`17446e77`, includes `M2-1`..`M2-5`) |
| `treedb.dev` | `v0.1.25-0.20261225091448-417026ad8821` (`417026ad`) |
| Go toolchain | `go1.26.0 linux/amd64` (`CGO_ENABLED=0`, pure Go) |
| Execution window | `2026-12-25T11:46Z–12:04Z` (bounded leased compute stages; all `/tmp` cleaned & leases released) |

### Cluster Hardware & Inter-Host Network Topology

| Host | IP | Role in 3-Host Cluster | CPU | RAM | Storage / Link RTT from `host111` |
|---|---|---|---|---|---|
| `host111` | `192.168.0.111` | Node 1 (`M2-G3` ranges 1,4,7,10,13,16,19,22 + unsharded 9001; `M2-G4` Leader + Driver) | AMD Ryzen 7 9700X (8c/16t) | 29 GiB | Fast NVMe; local (`0 ms`) |
| `host185` | `192.168.0.185` | Node 2 (`M2-G3` ranges 2,5,8,11,14,17,20,23; `M2-G4` Staging Follower + S3Sim + Joiner) | Intel Core i5-11400F (6c/12t) | 31 GiB | Fast NVMe; `~1.31 ms` LAN RTT |
| `host171` | `192.168.0.171` | Node 3 (`M2-G3` ranges 3,6,9,12,15,18,21,24; `M2-G4` 3rd Voter; `M2-G1`/`M2-G2` bare-metal host) | Intel Core Ultra 5 225F (10c) | 30 GiB | SanDisk Optimus GX 7100 NVMe; `~51.4 ms` RTT |

---

## 2. North-Star Gate Scorecard (`#119`)

| Gate | Target | Scenario | Measured Result | Verdict |
|---|---|---|---|---|
| **M2-G1** (`O(1)` Split Stall) | `< 5.0 ms` p99 pause, `0` lost/failed, Porcupine `ok` | `128 MiB`, `c=64`, `fsync=false`, 5-run median (`host171`) | **`SplitPause p99 = 2.695 ms`** (`p50 = 0.243 ms`), `Apply p99 = 0.571 ms`, `AdminSplit p99 = 3.450 ms`, `186,097 w/s`, `0/0` lost/fail, `189,834` Porcupine ops `ok` | **PASS** |
| **M2-G1** (`O(1)` Split Stall) | `< 5.0 ms` p99 pause, `0` lost/failed, Porcupine `ok` | `128 MiB`, `c=64`, `fsync=true`, 5-run median (`host171` NVMe) | `Apply p99 = 0.103 ms`, **`SplitPause p99 = 15.956 ms`** (baseline steady-state write `p99 = 13.081 ms`), `AdminSplit p99 = 126.9 ms`, `26,178 w/s`, `0/0` lost/fail, `42,196` Porcupine ops `ok` | **FAIL (P0 `retryBackoff` + WAL fsync)** |
| **M2-G2** (`2,000`-Range `SharedDB` Density) | `<= 512 MiB` inc. RSS & `< 128` open FDs | `2,000` ranges on `1 SharedDB` + `1 Engine`, `fsync=true`, 5-run median (`host171`) | **`3.96 MiB` incremental RSS** (`131.27 MiB` total), **`7 -> 19` open FDs**, `22` goroutines, `980.3 ms` mount, `23.2 ns` `RangeCache.Lookup`, `0` errors | **PASS** |
| **M2-G3** (3-Host Horizontal Scaling) | `>= 2.2x` (`24` ranges = `8`/host vs `1` unsharded) | 3-host (`host111`/`185`/`171`), `c=64` `fsync=true` (5-run median) | Unsharded `1,613.6 w/s` vs Sharded `1,372.3 w/s` (**`0.85x`**), `0` errors, `0` lost (`c=256`: `4,018.2` vs `2,709.2` = **`0.67x`**; `fsync=false c=192`: `3,229.8` vs `2,202.9` = **`0.68x`**) | **FAIL (Asymmetric `51ms` RTT + `RF=3` on `N=3`)** |
| **M2-G4** (Zero-Leader-Tax S3/R2 Seeding) | `< +2.0%` leader OLTP p99 delta, `0` leader snapshot bytes | 3-host (`host111` leader, `host185` follower/S3/joiner, `host171` voter), `256 MiB`, `fsync=true`, 3-run median | Baseline `p99 = 20.179 ms` -> **S3/R2 `p99 = 17.759 ms` (`-11.99%`)**, **`0` leader bytes**, **`316.6 MB/s`** hydrate, `16,384/16,384` verified vs **P2P `p99 = 106.620 ms` (`+428.38%`, `6.0 MB/s`)** | **PASS** |

---

## 3. Detailed Per-Gate Bare-Metal Results

### Gate M2-G1: `O(1)` Online `SplitBarrier`, Cascading `1 -> 32` Splits & Concurrent Merges (`host171`)

Pre-seeded with `104,857` × `1,280 B` user keys (`128.0 MiB`) across `SharedDB`, hammered by `c=64` concurrent `gateway.RangeRouter.SubmitKey` writers while executing `31` cascading online `AdminSplit` transitions (`1 -> 32` ranges) followed by `4` online `AdminMerge` transitions (`32 -> 28` ranges). Every acknowledged write was verified via 100% readback (zero stride sampling) and checked with Porcupine linearizability.

| Mode (`host171`, 5-run median) | Write ops/s | Writes Verified (Lost / Fail) | Steady Write p50 / p99 (ms) | Split Pause p50 / p99 / p999 (ms) | Merge Pause p50 / p99 (ms) | `SplitBarrier` Apply p50 / p99 (ms) | End-to-End `AdminSplit` p50 / p99 (ms) | Contiguity | Porcupine Ops |
|---|---:|---|---|---|---|---|---|---|---|
| `fsync=false` (`c=64`, `128 MiB`) | **`186,097.3`** | `94,917` (`0 / 0`) | `0.221 / 1.915` | **`0.243 / 2.695 / 10.833`** | `0.215 / 5.201` | `0.036 / 0.571` | `0.897 / 3.450` | `36 ok / 0 err` | `189,834` (`ok`) |
| `fsync=true` (`c=64`, `128 MiB`) | `26,177.6` | `21,098` (`0 / 0`) | `1.126 / 13.081` | `1.360 / 15.956 / 123.166` | `2.133 / 11.192` | **`0.030 / 0.103`** | `6.733 / 126.909` | `36 ok / 0 err` | `42,196` (`ok`) |

*Key insight:* `SplitBarrier` apply itself is genuinely `O(1)` (`30 µs` p50 / `103 µs` p99 on a `128 MiB` range, `0` user bytes copied). On `fsync=true`, the `15.96 ms` foreground pause p99 is only `+2.88 ms` above steady-state NVMe `write_latency p99` (`13.08 ms`), while the `p999` (`123.2 ms`) and `AdminSplit p99` (`126.9 ms`) are caused by `gateway/router.go`'s `10 ms` `retryBackoff(0)` during `BootSplitRight` plus `GroupWALStore` fsync queueing on newly booted `R_right` groups (see Section 4).

### Gate M2-G2: `2,000`-Range `SharedDB` Density (`host171`, `fsync=true`, 5-run median)

Mounted `2,000` contiguous `RangeDescriptor`s covering `["", +inf)` on `1 node.RangeManager` (`1 SharedDB` + `1 safekeeper.Engine` + `1 GroupWALStore` + `1 TCPTransport` + `1 P2PRangeStreamServer`), followed by `50,000` `RangeCache.Lookup` probes and `256` active replicated writes across mounted ranges with 100% readback verification.

| Metric | Measured (5-Run Median) | North-Star Target | Margin |
|---|---:|---:|---|
| Mounted Ranges (contiguous `["", +inf)`) | **`2,000 / 2,000`** | `2,000` | Exact |
| Total Mount Time (`8` workers) | `980.3 ms` | — | `0.49 ms / range` |
| Baseline -> Final VmRSS (`/proc/self/status`) | `127.31 -> 131.27 MiB` | — | — |
| **Incremental RSS** | **`3.96 MiB`** | `<= 512.0 MiB` | **129.3× headroom** |
| Live Go Heap (`HeapAlloc`) | `39.69 MiB` | — | `~20 KiB / range` |
| **Open FDs (`/proc/self/fd`)** | **`7 -> 19` (`+12` FDs)** | `< 128` (`ulimit -Hn=1024`) | **6.7× headroom** |
| Active Goroutines | **`22`** | Flat `O(1)` | `0.011 / range` |
| `RangeCache.Lookup` (`atomic.Pointer`, `R=2,000`) | **`23.2 ns/op`** | Lock-free `O(log R)` | `0 allocs/op` |
| Active Probe Writes (`256` ranges, 100% readback) | `12,616.0 w/s`, **`0` errors** | `0` errors | **PASS** |

### Gate M2-G3: Horizontal 3-Host Sharded Throughput (`host111` + `host185` + `host171`)

Each host ran `serve-m2-node -mode=sharded -ranges=24` (`1 SharedDB` + `1 safekeeper.Engine` + `1 GroupWALStore`), hosting `8` balanced Raft primaries per host (`[8, 8, 8]`) plus the `1`-range unsharded 3-voter control baseline (`RangeID=9001`, primary on `host111`). All acknowledged writes were verified 100% (`0` errors, `0` lost).

| Config | Repeats | Unsharded ops/s (p50 / p99 ms) | Sharded 24-Range ops/s (p50 / p99 ms) | Per-Host Sharded ops/s (`111 / 185 / 171`) | Scale Factor | Errors / Lost |
|---|---:|---:|---:|---|---:|---|
| `c=64`, `fsync=true` | 5 (median) | `1,613.6` (`32.29 / 113.22`) | `1,372.3` (`40.75 / 112.56`) | `462.4 / 464.1 / 467.1` | **`0.85x`** | `0+0 / 0` |
| `c=256`, `fsync=true` | 3 (median) | `4,018.2` (`57.25 / 142.91`) | `2,709.2` (`81.91 / 357.41`) | `928.4 / 939.7 / 926.4` | **`0.67x`** | `0+0 / 0` |
| `c=192`, `fsync=false` | 3 (median) | `3,229.8` (`50.38 / 135.19`) | `2,202.9` (`75.68 / 349.76`) | `754.6 / 760.6 / 751.6` | **`0.68x`** | `0+0 / 0` |

*Why M2-G3 measured `0.67x–0.85x` on this 3-host testbed (proved by `pprof` below):*
1. **Asymmetric `51.4 ms` `host111 <-> host171` RTT + round-robin worker lockstep:** On the unsharded baseline (`host111` primary), Raft forms its 2-of-3 quorum across `host111 <-> host185` in **`1.31 ms` RTT**. On the 24-range sharded run, every client worker rotated across all 24 ranges (`8` on `host171`), so 1/3 of every worker's requests paid `51.4 ms` client->`host171` RTT + `51.4 ms` `host171`->quorum RTT (`> 100 ms`), stalling all workers in lockstep and pinning all 3 hosts to identical `~465` / `~930 w/s` while **98% of cluster CPU sat idle** (`host111`: `20%` of 1 core; `host171`: `20%` of 1 core; `host185`: `25%` of 1 core)!
2. **Replication Factor `RF = 3` on `N = 3` hosts:** When `N == RF`, every host is a voter/replica for ALL 24 ranges (`8` primary + `16` follower), so all 3 hosts still ingest 100% of cluster Raft entries into their local `GroupWALStore` and `SharedDB`. Achieving `>= 2.2x` horizontal write scaling requires either (a) a symmetric low-RTT 3-host LAN where single-range Raft/apply serialization saturates 1 leader while 24 ranges parallelize across 3 leaders, or (b) `N > RF` (e.g., 6–9 nodes with `RF=3`).

### Gate M2-G4: Zero-Leader-Tax Off-Leader S3/R2 Seeding vs P2P TCP Baseline (`host111` / `host185` / `host171`)

Real 3-host cluster (`host111` Leader, `host185` Caught-up Follower + `S3Sim` + Joiner Node 4, `host171` 3rd Voter), **`256.0 MiB`** range (`16,384` × `16 KiB` Raft-replicated keys), `fsync=true`, `c=16` active OLTP writers hammering Leader `host111`, 3-run median:

| Phase (`256 MiB`, `fsync=true`, 3-run median) | Leader OLTP ops/s | Leader OLTP p50 / p95 / p99 / p999 (ms) | Leader p99 Delta vs Baseline | Leader Snapshot Bytes / Streams | Hydrate Duration (ms) | Hydrate Throughput (MB/s) | Verified Keys |
|---|---:|---|---:|---:|---:|---:|---|
| **1. Baseline Leader OLTP (no hydration)** | `1,727.5` | `8.37 / 14.51 / 20.18 / 39.10` | `0.00%` | `0 / 0` | — | — | — |
| **2. M2-5 Off-Leader S3/R2 Seeding** (`host185` follower staged `270.9 MB` / `865` CDC chunks in `453.4 ms` -> joiner hydrated via 8 workers) | **`1,724.0`** (`-0.2%`) | **`8.64 / 14.83 / 17.76 / 19.17`** | **`-11.99%` (`< +2.0%` PASS)** | **`0 / 0`** | **`816.0`** | **`316.6 MB/s`** | **`16,384 / 16,384`** (`100%`) |
| **3. M2-3 P2P TCP Leader-Served Baseline** (joiner streamed directly from Leader `host111`) | `374.3` (**`-78.3%`**) | `41.03 / 81.32 / 106.62 / 156.17` | **`+428.38%`** | `271,896,854 / 1` | `43,378.9` | `6.0 MB/s` | `16,384 / 16,384` (`100%`) |

*Reference single-host `host171` (`256 MiB`, `fsync=true`) profile run:* Follower staged `278.7 MB` (`900` chunks) in `385.8 ms`, joiner hydrated from S3/R2 in `746.4 ms` (`356.2 MB/s`, `0` leader snapshot bytes, `16,384/16,384` keys verified), vs P2P TCP `458.9 ms` (`582.8 MB/s`, `92.6 ms` max leader OLTP spike).

---

## 4. `pprof` CPU / Alloc / Mutex / Block Audit & Ranked Bottlenecks

### 4.1 3-Host M2-G3 Outer-Lock & Concurrency Audit (`24` Ranges = `8` Primaries/Host, `c=64`, `15 s` Live Server Profiles)

| Host | CPU Samples (15 s) | Total Mutex Delay | Total `alloc_space` | Top `alloc_space` Symbol | RSS / Open FDs / Goroutines |
|---|---:|---:|---:|---|---|
| `host111` (Node 1) | `3.00 s` (`20.0%` of 1c) | `835.7 ms` (`safekeeper.Append` `2.23%`) | `888.04 MB` | `transport/tcp.readFrameWithScratch` (`93.5 MB` / `10.5%`), `caching.(*Batch).writeRegularLocked` (`85.6 MB` / `9.6%`) | `226.4 MiB` / `125` / `159` |
| `host185` (Node 2) | `3.75 s` (`25.0%` of 1c) | `384.6 ms` (`GroupWALStore.saveGroup` `1.04%`) | `696.34 MB` | `replication.(*StateApplier).ApplyBatch` (`103.6 MB` / `14.9%`), `transport/tcp.readFrameWithScratch` (`98.0 MB` / `14.1%`) | `226.4 MiB` / `110` / `149` |
| `host171` (Node 3) | `3.02 s` (`20.1%` of 1c) | `290.5 ms` (`Loglet.startNodeLocked` `2.24%`) | `696.88 MB` | `transport/tcp.readFrameWithScratch` (`100.5 MB` / `14.4%`), `raft.hardState`/`sendHeartbeat`/`handleHeartbeat` (`77.5 MB` / `11.1%`) | `225.0 MiB` / `111` / `150` |

*Outer-Lock Audit Verdict:* `StateApplier` per-range locks, `RangeCache.Lookup` (`atomic.Pointer`, `23.2 ns`, `0` allocs, `0%` mutex), and `SharedDB` batch commits show **zero cross-range serialization bottleneck** (`< 1%` mutex contention across all 3 hosts).

### 4.2 M2-G1 (`128 MiB` Splits) & M2-G2 (`2,000` Ranges) & M2-G4 (`256 MiB` Seeding) `pprof` Highlights (`host171`)

- **M2-G1 `block.pprof` (`316.81 s` cumulative across 5 repeats, `c=64`):**
  - `gateway.(*RangeRouter).SubmitKey`: `201.79 s` (`63.69%`, waiting on Raft/WAL fsync commits)
  - **`gateway.(*Router).submitReplicated`: `10.23 s` (`3.23%`)** — smoking gun for the `10 ms` `retryBackoff(0)` stall during `BootSplitRight`!
- **M2-G1 `alloc_space` (`3,186.56 MB` across 5 repeats):**
  - `caching.(*Batch).writeRegularLocked`: `674.43 MB` (`21.16%`)
  - `rootpublication.maxFrontier` / `cloneDurableFrontier` / `newExactRIDFrontier`: `435.00 MB` (`13.65%`)
- **M2-G2 `cpu.pprof` (`2.25 s` across 5 repeats of 2,000-range mount):**
  - `node.(*RangeManager).MountRange`: `810 ms` (`36.00%` cum) — `O(R^2)` linear overlap scan over `rm.rangesByID`.
- **M2-G4 `alloc_space` (`12,244.14 MB` for `256 MiB` seed + stage + S3 hydrate + P2P hydrate):**
  - `replication.DecodeEnvelope` (`2,121.7 MB`, `17.33%`) & `EncodeEnvelope` (`884.1 MB`, `7.22%`)
  - **`io.ReadAll`: `1,170.1 MB` (`9.56%`)** — unpooled growing buffers during `256 KiB` S3 chunk downloads!

### 4.3 Ranked Optimization & Bug-Fix Recommendations (for `tree-db/treedb-distributed` / `tree-db/treedb`)

1. **[P0 — Fixes M2-G1 `fsync=true` Tail Stall] `gateway/range_routing.go` + `rangedir/split_coordinator.go`:**
   - In `RangeRouter.SubmitKey`, when `LocalHost(partID) == nil` immediately after healing a split hint (and no remote candidate exists), retry `LocalHost` with a `100–250 µs` sub-ms yield instead of entering `base.submitReplicated`'s `retryBackoff(0) = 10 ms` HTTP forwarding backoff (`10.23 s` in `block.pprof`).
   - Pre-initialize `R_right`'s `safekeeper.Loglet` (or decouple `BootSplitRight`'s initial `GroupWALStore` fsync from the `SplitBarrier` critical window) so `fsync=true` `AdminSplit` p99 drops from `126.9 ms` to `< 3 ms`.
2. **[P0 — Bug] `node/range_manager.go:687` (`RemoveRange`):**
   - Replace quorum `mr.skLoglet.Watermark(ctx)` (which hangs indefinitely in `WaitLeader` when removing a range from a down/minority node) with local `mr.host.Watermark()` or a short `500 ms` bounded timeout.
3. **[P1 — Reduces Multi-Range Wire Churn] `transport/tcp` + `loglet/safekeeper`:**
   - Pool `readFrameWithScratch` decode buffers (`10.5%–14.4%` of 3-host `alloc_space`) and coalesce per-group Raft heartbeats across co-located groups (`~11%` of `alloc_space` at 25 groups; scales linearly to 2,000 ranges).
4. **[P1 — Reduces S3/R2 Hydration Alloc Churn] `treedb.dev/objstore` / `virtuallog/range_objstore.go`:**
   - Size `HTTPBackend.Get` response buffers from `resp.ContentLength` (or pool `256 KiB` chunk buffers) to eliminate `1.17 GB` of `io.ReadAll` growth churn per `256 MiB` hydration.
5. **[P2 — Faster 2,000-Range Boot] `node/range_manager.go` (`MountRange`):**
   - Replace `O(R)` linear map scan for overlap validation (`36%` of `M2-G2` CPU) with an `O(log R)` sorted-span / B-tree check.

---

## 5. Exact Reproducible CLI Commands

```sh
# Build pure-Go benchmark binary
GOWORK=off CGO_ENABLED=0 go build -trimpath -o /tmp/m2bench ./cmd/treedb_cluster_bench

# Gate M2-G1 (128 MiB O(1) SplitBarrier + 1->32 cascading splits + 4 merges + Porcupine, 5-run median + pprof)
/tmp/m2bench -suite=m2 -cells=M2-G1 -scale=full -fsync=false -m2-repeats=5 -pprof-dir=/tmp/pprof-g1
/tmp/m2bench -suite=m2 -cells=M2-G1 -scale=full -fsync=true  -m2-repeats=5 -pprof-dir=/tmp/pprof-g1-fsync

# Gate M2-G2 (2,000 ranges on 1 SharedDB + 1 safekeeper.Engine, 5-run median + pprof)
/tmp/m2bench -suite=m2 -cells=M2-G2 -scale=full -fsync=true -m2-repeats=5 -pprof-dir=/tmp/pprof-g2

# Gate M2-G3 (3-host 24-range horizontal scaling = 8 primaries/host on host111, host185, host171)
# On each host (node-id=1 on host111, 2 on host185, 3 on host171):
/tmp/m2bench serve-m2-node -node-id=<1|2|3> -mode=sharded -ranges=24 -data-dir=/tmp/m2-g3 \
  -http-addr=0.0.0.0:24080 -raft-addr=0.0.0.0:24400 -stream-addr=0.0.0.0:24500 \
  -peers=1=192.168.0.111:24400,2=192.168.0.185:24400,3=192.168.0.171:24400 \
  -peer-streams=1=192.168.0.111:24500,2=192.168.0.185:24500,3=192.168.0.171:24500
# Driver on host111:
/tmp/m2bench -suite=m2 -cells=M2-G3 -scale=full -m2-concurrency=64 -duration=3s -m2-repeats=5 \
  -m2-remote-http="http://192.168.0.111:24080,http://192.168.0.185:24080,http://192.168.0.171:24080" \
  -m2-unsharded-http="http://192.168.0.111:24080" \
  -m2-remote-pprof="http://192.168.0.111:24080,http://192.168.0.185:24080,http://192.168.0.171:24080"

# Gate M2-G4 (3-host 256 MiB off-leader S3/R2 seeding vs P2P TCP baseline)
# host185: serve-m2-s3 -listen=0.0.0.0:24099 + serve-m2-node -mode=seed-follower + serve-m2-node -mode=seed-joiner (:24081)
# host111: serve-m2-node -node-id=1 -mode=seed-leader ; host171: serve-m2-node -node-id=3 -mode=seed-follower
/tmp/m2bench -suite=m2 -cells=M2-G4 -scale=full -m2-concurrency=16 -duration=3s -m2-repeats=3 \
  -m2-seed-leader="http://192.168.0.111:24080" -m2-seed-follower="http://192.168.0.185:24080" \
  -m2-seed-joiner="http://192.168.0.185:24081" -m2-s3-url="http://192.168.0.185:24099"
```
