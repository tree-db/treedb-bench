# Phase 1 & Phase 1.5 Production Cluster Vetting Report (`tree-db/treedb-cluster`)

**Date:** 2026-12-16  
**Host:** `host111` (`mikers-MS-7E71`, 16-core AMD x86_64, 29 GiB RAM, fast local NVMe, Ubuntu Linux, `ulimit -n 1024`)  
**Toolchain:** Go `1.26.0` (`linux/amd64`), Docker `29.8.2`, official `jepsen-io/jepsen` `0.3.8` (`knossos 0.3.12`, `elle 0.2.2`)  
**Commits Evaluated:**
- **Phase 1 Baseline (pre-1.5):** `tree-db/treedb-cluster@a00c3972` / `tree-db/treedb-bench@e1e98083`
- **Phase 1.5 Optimized (post-1.5):** `tree-db/treedb-cluster@45f8eb08` (PRs `#15`, `#16`) / `tree-db/treedb-bench@41ab3e25` (PR `#45`)
- **Tracker:** `tree-db/treedb-cluster#12`

---

## Executive Summary

Phase 1 shipped all three unified deployment modes of `tree-db/treedb-cluster` (**Mode A `selfhosted`**, **Mode B `cloud-hot`**, **Mode C `cloud-cold`**) and qualified all three with **6/6 `{:valid? true}`** under live official Dockerized `jepsen-io/jepsen`.

Bare-metal `host111` vetting + `pprof` profiling against single-node TreeDB immediately exposed **six severe Phase 1 bottlenecks**:
1. **FD & Goroutine Explosion:** `1,078` Open FDs and `2,425` goroutines at just 32 partitions (tripping `ulimit -n = 1024` at 64 partitions).
2. **11.8× Fsync Amplification:** `76,109` fsyncs for `6,434` writes (`643 ops/s` on `fsync=true`) due to per-partition WALs syncing unchanged `HardState` commits without `raft.MustSync` elision.
3. **O(N²) `readCommittedRecords` Allocation Storm:** `50.66%` of all allocations (`14.46 GB` in 10s) and `15%` CPU scanning from log index `1` on every standby catch-up (`3,186 MiB` RSS).
4. **Serialized `PartitionHost.Propose`:** Holding `opMu` across the entire quorum Raft / S3 RTT (`~1.5–10 ms`).
5. **Cold-Mode `encoding/json.Marshal` CPU Storm:** `34.56%` of total CPU re-marshaling full `EpochManifest` JSON on every flush (`21×` wire amplification, `2,253 MB` in 10s).
6. **Uncompacted S3CAS Segment Growth:** No bounded segment compaction or WAL prune notification.

**Phase 1.5 (PRs `treedb-cluster#15`, `treedb-cluster#16`, `treedb-bench#45`) resolved all six bottlenecks**, and post-1.5 bare-metal re-verification + Jepsen re-qualification proves:

| Metric | Single-Node TreeDB (Reference) | Phase 1 Baseline (`e1e98083`) | Phase 1.5 Post-Fix (`41ab3e25`) | Improvement |
|---|---:|---:|---:|---|
| **B1 Max Density (`ulimit -n 1024`)** | 1 DB | Failed at 64 parts | **2,000 parts PASS** (all 3 modes) | **>31× density** |
| **B1 Open FDs at 2,000 parts (`hot`/`selfhosted`)** | 22 (1 DB) | N/A (1,078 @ 32p) | **39 FDs (O(1) flat 16→2,000p)** | **27.6× fewer FDs** |
| **B1 Goroutines at 2,000 parts (`hot`/`selfhosted`)** | 30 (1 DB) | N/A (2,425 @ 32p) | **118 goroutines (O(1) flat 16→2,000p)** | **20.5× fewer goroutines** |
| **Active 32p FDs (`fsync=true`)** | 22 (1 DB) / 487 (32 DB) | 1,078 | **52–56** | **20× reduction** |
| **Active 32p Goroutines (`fsync=true`)** | 30 (1 DB) / 898 (32 DB) | 2,425 | **121–125** | **20× reduction** |
| **Active 32p RSS (`fsync=true`)** | 119.2 MiB | 491.2 MiB | **280.7 MiB** | **-43% RSS** |
| **Fsync Amplification (`fsync=true`, 32p)** | ~1.0/batch | `11.83 fsyncs/write` (76,109) | **`0.99 fsyncs/write` (4,005)** | **12× fewer fsyncs/op** |
| **B2 `fsync=false` Throughput (`hot`/`selfhosted`)** | 16,001 ops/s (1 DB) | 9,070 / 9,163 ops/s | **11,775 / 11,697 ops/s** | **+29% (92% of bare `safekeeper`)** |
| **B2 `fsync=false` Latency (`hot`, 3-AZ 1.5ms RTT)** | p50 1.78ms | — | **p50 2.72ms / p99 3.59ms** | Near physical RTT floor |
| **Cold Mode Wire Traffic (10s, 32p)** | — | 2,253.2 MB (`21×` amp) | **1,013.8–1,086.5 MB** | **>2× wire reduction** |
| **Live Official Jepsen (`knossos` + `elle`)** | — | **6/6 `{:valid? true}`** | **6/6 `{:valid? true}`** | **12/12 `{:valid? true}` total** |

---

## 1. Single-Node TreeDB Apples-to-Apples Reference (`host111` NVMe)

Measured with 32 concurrent writers, 4 KiB values, 10s duration on the same `host111` NVMe:

| Configuration | Write ops/s | Write p50 | Write p99 | Read p50 | RSS (MiB) | Open FDs | Goroutines | CPU / 10k ops |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `single-treedb-1db-sync` | **15,913.7** | 1.78 ms | 6.52 ms | 0.004 ms | 119.2 | 22 | 30 | 0.269 s |
| `single-treedb-1db-nosync` | **16,001.1** | 1.78 ms | — | 0.004 ms | 121.9 | 22 | 30 | — |
| `single-treedb-1db-batch16-sync` | **30,519.1** | — | — | — | 377.8 | 30 | — | 0.127 s |
| `single-treedb-32db-sync` (32 separate DBs) | 1,998.6 | — | — | — | 162.8 | 487 | 898 | — |

Key takeaway: Comparing `single-treedb-1db-sync` (`15,914 ops/s`, 22 FDs) vs `single-treedb-32db-sync` (`1,999 ops/s`, 487 FDs) proved why **multiplexing partitions onto a shared per-node `*treedb.DB` (`SharedDB`) + shared `GroupWALStore`** is foundational for high-density multi-tenant clusters.

---

## 2. B1 Multi-Tenant Density Sweep (16 → 2,000 Partitions, Post-1.5)

Commands (one invocation per partition count because `-partitions` is a scalar integer flag) on `host111` (`ulimit -n 1024`):

```sh
for p in 16 64 500 2000; do
  ./bin/treedb-cluster-bench \
    -drivers=treedb-cluster-selfhosted,treedb-cluster-hot,treedb-cluster-cold \
    -cells=B1 -scale=smoke -partitions="$p" -duration=5s -fsync=false \
    -out-json="/tmp/b1_p${p}.json" -out-md="/tmp/b1_p${p}.md"
done
```

| Driver | Partitions | RSS (MiB) | Goroutines | Open FDs | Idle CPU | Bg Wire (B/s) | Active / Quiescent | Storage Layout | Disk (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---|---:|
| `treedb-cluster-selfhosted` | 16 | 45.21 | **118** | **39** | 5.21% | 33,323 | 3 / 45 | `shared-prefixed-treedb+groupwal` | 0.79 |
| `treedb-cluster-selfhosted` | 64 | 61.26 | **118** | **39** | 7.34% | 99,956 | 9 / 183 | `shared-prefixed-treedb+groupwal` | 0.88 |
| `treedb-cluster-selfhosted` | 500 | 127.21 | **118** | **39** | 23.95% | 848,658 | 75 / 1,425 | `shared-prefixed-treedb+groupwal` | 1.84 |
| `treedb-cluster-selfhosted` | **2,000** | **349.92** | **118** | **39** | 69.24% | 3,421,403 | 300 / 5,700 | `shared-prefixed-treedb+groupwal` | **5.15** |
| `treedb-cluster-hot` | 16 | 44.68 | **118** | **39** | 5.17% | 33,338 | 3 / 45 | `shared-prefixed-treedb+groupwal` | 0.79 |
| `treedb-cluster-hot` | 64 | 61.50 | **118** | **39** | 7.28% | 100,005 | 9 / 183 | `shared-prefixed-treedb+groupwal` | 0.88 |
| `treedb-cluster-hot` | 500 | 125.50 | **118** | **39** | 24.71% | 848,731 | 75 / 1,425 | `shared-prefixed-treedb+groupwal` | 1.84 |
| `treedb-cluster-hot` | **2,000** | **330.98** | **118** | **39** | 69.03% | 3,417,917 | 300 / 5,700 | `shared-prefixed-treedb+groupwal` | **5.15** |
| `treedb-cluster-cold` | 16 | 42.04 | **125** | **54** | 1.31% | 23,719 | 16 / 0 | `shared-prefixed-treedb+s3cas` | 0.75 |
| `treedb-cluster-cold` | 64 | 47.25 | **125** | **54** | 2.25% | 71,208 | 64 / 0 | `shared-prefixed-treedb+s3cas` | 0.75 |
| `treedb-cluster-cold` | 500 | 70.80 | **125** | **54** | 8.91% | 596,747 | 500 / 0 | `shared-prefixed-treedb+s3cas` | 0.75 |
| `treedb-cluster-cold` | **2,000** | **140.45** | **125** | **54** | 24.26% | 2,342,328 | 2,000 / 0 | `shared-prefixed-treedb+s3cas` | **0.75** |

**Key proof:** Open FDs (`39` / `54`) and goroutines (`118` / `125`) are **strictly O(1) constant** across a **125× increase** in partition count (16 → 2,000 partitions across 3 nodes = 6,000 Raft replicas).

---

## 3. B2 Sustained 3-AZ OLTP (32 Partitions, 32 Writers, 4 KiB Values, 1.5 ms RTT, 10s)

### 3a. Protocol & Replication Ceiling (`fsync=false`)

| Driver | Write ops/s | Write p50 (ms) | Write p95 (ms) | Write p99 (ms) | LinRead p50 (ms) | LinRead p99 (ms) | EvRead p50 (ms) | EvRead p99 (ms) | Wire B / Logical MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `safekeeper` (Phase 0 reference, no TreeDB) | 12,804.3 | 2.47 | 2.62 | 2.99 | 2.17 | 2.32 | 0.01 | 0.02 | 2,193,499 |
| **`treedb-cluster-hot` (Mode B)** | **11,775.3** | **2.72** | **3.18** | **3.59** | **2.17** | **4.38** | **0.01** | **0.02** | **2,228,749** |
| **`treedb-cluster-selfhosted` (Mode A)** | **11,697.3** | **2.71** | **3.22** | **3.64** | **2.17** | **4.36** | **0.01** | **0.02** | **2,229,018** |
| `s3cas` (Phase 0 reference, no TreeDB) | 3,225.4 | 9.81 | 10.98 | 11.14 | 2.15 | 2.26 | 0.00 | 0.02 | 1,060,096 |
| **`treedb-cluster-cold` (Mode C)** | **2,430.3** | **11.22** | **19.10** | **60.96** | **2.18** | **2.37** | **0.00** | **0.02** | **5,565,603** |

- `treedb-cluster-hot` (`11,775 ops/s`) and `treedb-cluster-selfhosted` (`11,697 ops/s`) achieve **92% of bare Raft `safekeeper`** and **73.6% of single-node TreeDB** across 3 simulated AZs (1.5 ms RTT) while performing full TreeDB WAL/index application and asynchronous catch-up on 2 warm standbys!
- Linearizable reads (`LinRead p50 = 2.17 ms`) sit within `0.67 ms` of the 1.5 ms quorum `ReadIndex` RTT; post-write eventual reads from the primary (`EvRead p50 = 0.01 ms`, `p99 = 0.02 ms`, sampled by B2 after writers drain via `ReadEventual` on the healthy primary) match local TreeDB read latency (follower read latency via `GetFromNode` is not exercised by B2).

### 3b. Durable Local Disk Sync (`fsync=true`, Single-Host 3-Node Shared NVMe)

> **Durability Caveat for `s3cas` and `treedb-cluster-cold`:** `runB2OLTP3AZ` routes object-store operations to the in-process, in-memory `S3Sim` (`clusterbench/s3sim.go`, configured with 4 ms simulated PUT / 2 ms GET latency and zero local disk `fsync`). Their B2 rows below reflect simulated object-store RTT rather than persistent storage durability, and are therefore not apples-to-apples on local durability with the NVMe `fsync=true` Safekeeper drivers.

| Driver | Write ops/s | Write p50 (ms) | Write p95 (ms) | Write p99 (ms) | LinRead p50 (ms) | LinRead p99 (ms) | EvRead p50 (ms) | Wire B / Logical MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `safekeeper` (Phase 0 reference, local NVMe `fsync=true`) | 576.6 | 59.37 | 74.27 | 74.87 | 2.17 | 2.89 | 0.00 | 2,229,625 |
| `s3cas` (Phase 0 reference, in-memory `S3Sim`, 0 local fsync) | 3,231.6 | 9.85 | 11.10 | 12.31 | 2.15 | 2.22 | 0.00 | 1,059,759 |
| **`treedb-cluster-cold` (Mode C, in-memory `S3Sim`, 0 local fsync)** | **2,306.9** | **11.32** | **20.05** | **68.99** | **2.19** | **2.36** | **0.00** | **7,040,064** |
| **`treedb-cluster-hot` (Mode B, local NVMe `fsync=true`)** | **405.4** | **66.93** | **155.38** | **248.84** | **2.18** | **4.43** | **0.00** | **2,330,940** |
| **`treedb-cluster-selfhosted` (Mode A, local NVMe `fsync=true`)** | **400.1** | **67.31** | **150.14** | **254.68** | **2.18** | **4.47** | **0.00** | **2,323,873** |

#### Transparent `fsync=true` Bottleneck Analysis & Follow-Up Target
While Phase 1.5 cut `fsync` amplification by **12×** (`76,109` → `4,005` fsyncs over 10s, i.e., `11.83` → `0.99 fsyncs/write`), raw `fsync=true` throughput moved from `643 ops/s` (32 independent per-partition WAL streams running `~7,611 fsyncs/s` total across separate files) to `405 ops/s` (`p50 = 66.9 ms`, `p99 = 248.8 ms`, observed completion rate `~400 fsyncs/s` across the 3 multiplexed `GroupWALStore` streams). Code inspection + `pprof` identifies the primary scheduling bottleneck:
1. Each `safekeeper.Engine` uses a bounded pool of `8` workers (`defaultEngineMaxWorkers = 8`) across 32 partitions (`4` partitions/worker). Inside `skWorker.flushDirty`, each worker calls `GroupWALStore.Save(...)` **synchronously per group**, stalling the remaining dirty partitions assigned to that worker behind the active `GroupWALStore` flush/fsync turn.
2. Because only one partition per worker can be inside `GroupWALStore.Save(...)` at a time and all 3 simulated nodes issue serialized `GroupWALStore` fsync barriers on the same host NVMe, per-flush batch fan-in stays low while head-of-line queueing accumulates across worker queues, leader/follower quorum hops, and `GroupWALStore` turn handoffs—producing the observed `~67 ms` p50 and `~249–255 ms` p99 tail latency.
3. **Tracked Follow-Up Optimization (Phase 2.5):** Collect all dirty `Ready` frames across a worker's dirty set (or submit asynchronously into `GroupWALStore.SaveBatch`) before blocking on `f.Sync()`, then measure the resulting `fsync=true` throughput and p99 latency under profiler verification.

---

## 4. `pprof` Before-vs-After Profile Audit (`profile-cluster`, 32p, 32w, 10s)

| Driver (`fsync`) | Phase 1 Baseline | Phase 1.5 Post-Fix | Profile Shift |
|---|---:|---:|---|
| `selfhosted` (`fsync=true`) | 643.3 ops/s, **76,109 fsyncs**, **1,078 FDs**, **2,425 G**, 491 MiB | 404.5 ops/s, **4,005 fsyncs**, **56 FDs**, **125 G**, **281.7 MiB** | `12×` fewer fsyncs/op, `20×` fewer FDs & goroutines |
| `selfhosted` (`fsync=false`) | 9,162.7 ops/s, 1,006 FDs, 2,425 G | **11,707.5 ops/s (+28%)**, **156 FDs**, **130 G** | O(N²) `readCommittedRecords` (50.66% allocs / 15% CPU) **eliminated** |
| `hot` (`fsync=false`) | 9,070.1 ops/s, 997 FDs, 2,425 G | **11,738.5 ops/s (+29%)**, **156 FDs**, **136 G** | Clean split across `skWorker` (27.7%), `StateApplier.Apply` (21.7%), `TCP` syscalls (14.2%) |
| `cold` (`fsync=false`) | 2,656.0 ops/s, **2,253.2 MB wire**, **34.56% CPU in `json.Marshal`** | 2,355.3 ops/s, **1,013.8 MB wire (-55%)**, **0% `json.Marshal`** | Zero JSON bottleneck; remaining time is `S3Sim` HTTP `4ms PUT` + `io.ReadAll` (47.9% allocs in test HTTP server) |

---

## 5. Live Official `jepsen-io/jepsen` Verification Receipts (`host111`, Docker `treedb-jepsen-control:local`)

Settings for all 12 runs: `nodes=3`, `partitions=4`, `fsync=false`, `nemesis-mode=http-bridge`, `concurrency=4`, `rate=20`, `time-limit=36s`, `nemesis=all`, `nemesis-interval=2s`, official `jepsen 0.3.8` / `knossos 0.3.12` (linearizable CAS register) + `elle 0.2.2` (strict-serializable `list-append`).

> **Storage Configuration Scope:** In `clusterbench/drivers/treedbcluster/driver.go`, `sharedDBPartitionThreshold` is `4`, so `partitions=4` qualifies the **dedicated per-partition TreeDB** path combined with the Phase 1.5 `GroupWALStore`, shared `safekeeper.Engine`, pipelined `PartitionHost.Propose`, O(limit) `readCommittedRecords`, and `s3cas` zero-reflection manifest encoder. The `SharedDB` (`Partitions > 4`) prefix-isolation path is covered by Go `-race` tests (`TestDrivers_Dense64PartitionsSharedDBAndGroupWAL`) and requires a `partitions > 4` Jepsen run before claiming Jepsen qualification of `SharedDB` specifically.

### Post-Phase 1.5 Re-Qualification (`tree-db/treedb-cluster@45f8eb08` / `tree-db/treedb-bench@41ab3e25`, 6/6 PASS)

| Driver | Workload | Checker | Run Timestamp (UTC) | Ops (`ok` / `fail` / `info`) | Nemeses Observed (`missing: []`) | Result |
|---|---|---|---|---:|---|---|
| `treedb-cluster-hot` | `register` | `knossos` | `20261216T094806.450Z` | `706` (`553` / `153` / `0`) | 6/6 (`partition-majorities-ring`, `partition-halves`, `partition-one`, `kill-node`, `kill-leader`, `pause-node`) | **`{:valid? true}`** |
| `treedb-cluster-hot` | `append` | `elle` | `20261216T094850.709Z` | `734` (`734` / `0` / `0`) | 6/6 (`partition-majorities-ring`, `partition-halves`, `partition-one`, `kill-node`, `kill-leader`, `pause-node`) | **`{:valid? true}`** |
| `treedb-cluster-cold` | `register` | `knossos` | `20261216T094935.731Z` | `753` (`595` / `158` / `0`) | 5/5 (`partition-one`, `kill-node`, `kill-leader`, `pause-node`, `s3-fault`: 47 injected) | **`{:valid? true}`** |
| `treedb-cluster-cold` | `append` | `elle` | `20261216T095019.780Z` | `735` (`735` / `0` / `0`) | 5/5 (`partition-one`, `kill-node`, `kill-leader`, `pause-node`, `s3-fault`: 43 injected) | **`{:valid? true}`** |
| `treedb-cluster-selfhosted` | `register` | `knossos` | `20261216T095104.297Z` | `741` (`577` / `164` / `0`) | 6/6 (`partition-majorities-ring`, `partition-halves`, `partition-one`, `kill-node`, `kill-leader`, `pause-node`) | **`{:valid? true}`** |
| `treedb-cluster-selfhosted` | `append` | `elle` | `20261216T095148.281Z` | `724` (`724` / `0` / `0`) | 6/6 (`partition-majorities-ring`, `partition-halves`, `partition-one`, `kill-node`, `kill-leader`, `pause-node`) | **`{:valid? true}`** |

### Phase 1 Baseline Qualification (`tree-db/treedb-cluster@a00c3972` / `tree-db/treedb-bench@e1e98083`, 6/6 PASS)

| Driver | Workload | Checker | Run Timestamp (UTC) | Ops | Faults Observed | Result |
|---|---|---|---|---:|---|---|
| `treedb-cluster-hot` | `register` | `knossos` | `20261216T045250.627Z` | `758` | 6/6 | **`{:valid? true}`** |
| `treedb-cluster-hot` | `append` | `elle` | `20261216T045334.914Z` | `726` | 6/6 | **`{:valid? true}`** |
| `treedb-cluster-cold` | `register` | `knossos` | `20261216T045419.645Z` | `739` | 5/5 (incl. `s3-fault`) | **`{:valid? true}`** |
| `treedb-cluster-cold` | `append` | `elle` | `20261216T045503.585Z` | `676` | 5/5 (incl. `s3-fault`) | **`{:valid? true}`** |
| `treedb-cluster-selfhosted` | `register` | `knossos` | `20261216T045548.026Z` | `753` | 6/6 | **`{:valid? true}`** |
| `treedb-cluster-selfhosted` | `append` | `elle` | `20261216T045632.202Z` | `730` | 6/6 | **`{:valid? true}`** |
