# Phase 0 Bare-Metal Consensus & Durability Shootout (`B1`–`B6`)

- **Tracker / Issue:** `tree-db/treedb-bench#16` (Wave 2 Track `0A-2`, Part of `tree-db/treedb#258`)
- **Run Date (UTC):** `2026-12-15` (staged exclusive `host111` holds: `12:08:54Z`–`12:57:44Z`)
- **Harness Commit:** `997e880b51f2e9b4d6061728d360fc3ce58b1e76` (`github.com/tree-db/treedb-bench`)
- **Engine Version:** `treedb.dev v0.1.3-0.20261215061825-5b4520eec6dc`
- **Overall Verdict:** **PASS (`42/42` cell invocations passed, `18/18` Porcupine linearizability histories `ok`, `0` committed-write loss, `0` final linearizable read failures)**

## Executive Summary (Headline Medians)

| Driver | B1 2k-Part RSS / FDs / Mixed Wire* | B2 Write ops/s (p50 / p99) | B2 LinRead p99 / EvRead p99 | B3 S3 Express / Std ops/s | B4 500-Leader RTO99 | B5 Catch-Up / Fg p99 | B4+B6 Porcupine & Loss |
|---|---|---:|---:|---:|---:|---:|---|
| `etcd-multiraft` | 344.1 MiB / 40 / 519,762 B/s | 364.1 (87.61 / 127.72 ms) | 2.36 ms / 0.01 ms | N/A (Raft) | 3,258.3 ms | 1,615.9 ms / 188.13 ms | `6/6 ok`, `0` lost |
| `safekeeper` | 136.9 MiB / 26 / 530,870 B/s | 337.1 (101.17 / 132.05 ms) | 2.30 ms / 0.01 ms | N/A (Raft) | 3,229.2 ms | 2,043.4 ms / 201.45 ms | `6/6 ok`, `0` lost |
| `s3cas` | 80.7 MiB / 60 / 49,999 B/s | 3,242.4 (9.81 / 10.83 ms) | 2.25 ms / 0.02 ms | 3,177.6 / 681.6 | 766.4 ms† | 1,475.0 ms / 1,478.46 ms | `6/6 ok`, `0` lost |
| `dragonboat` | *unavailable* | *unavailable* | *unavailable* | *unavailable* | *unavailable* | *unavailable* | *unavailable* |

*\*`B1` wire numbers are mixed-workload (active writes + background traffic) driver-specific counters with non-identical accounting across `FaultyNetwork` vs `S3Client`; see Section 4. †`B4` uses `S3Sim` `3ms PUT / 1ms GET`; see Section 2.*

## 1. Hardware, Software & Fairness Receipts

### Host & Binary Receipts (`host111`)

| Field | Observed Value |
|---|---|
| Host / Target | `host111` (`mikers-MS-7E71`, `mikers@192.168.0.111`) |
| CPU | `AMD Ryzen 7 9700X 8-Core Processor` (8 cores / 16 threads, boost 5.58 GHz, 32 MiB L3, 1 NUMA node) |
| Memory | `29 GiB` RAM (`26 GiB` available at preflight), `8.0 GiB` swap |
| NVMe Storage | `Samsung SSD 990 EVO 2TB` (`/dev/nvme0n1p2`, `1.8T`, `491G` free on `/` and `/tmp`) |
| Kernel / OS | `Linux mikers-MS-7E71 7.0.0-31-generic #31-Ubuntu SMP PREEMPT_DYNAMIC Sat Aug 1 04:26:38 UTC 2026 x86_64 GNU/Linux` |
| Go Toolchain | `go version go1.26.0 linux/amd64` (`/home/mikers/go-sdk/bin/go`) |
| File Descriptor Limit | `ulimit -Sn = 1024`, `ulimit -Hn = 1024` (max observed across all 2,000-partition `B1` runs: **60 FDs**) |
| `tree-db/treedb-bench` HEAD | `997e880b51f2e9b4d6061728d360fc3ce58b1e76` |
| `treedb.dev` Module Pin | `treedb.dev v0.1.3-0.20261215061825-5b4520eec6dc` |
| `go.etcd.io/raft/v3` Pin | `v3.7.0` |
| `github.com/anishathalye/porcupine` Pin | `v1.3.1` |
| Built Binary (`-trimpath`) | `bin/treedb-cluster-bench` (`sha256: ab2fb6db90a660c32a6a1560eff00280e859720be398d08e3dbf18f35e668a0d`) |

### Staged Exclusive Lease Execution & Isolation Hygiene

- Executed across **4 bounded exclusive `host111` compute-lease holds** (`Stage 1: B1`, `Stage 2: B2+B3`, `Stage 3: B4+B5`, `Stage 4: B6`), releasing the exclusive lease and removing `/tmp/treedb-clusterbench-*` between every stage (and removing `/tmp/wt-shootout-0a2` after Stage 4).
- **Per-Driver Process Isolation:** Every `(cell, rep/seed, driver)` measurement executed in a **fresh OS process** (`./bin/treedb-cluster-bench -drivers=<single-driver> ...`) rather than sequentially inside one shared Go process. This guarantees strictly apples-to-apples Linux `VmRSS` (`/proc/self/status`) and `getrusage` `ProcessCPUTime` measurements with zero cross-driver Go heap high-water-mark, GC, or cumulative CPU-time contamination.
- **Disk Hygiene:** `-data-dir` was deleted before and after every individual invocation.

### Storage Layout Disclosure (`StorageLayout`)

Every driver's exact on-disk and in-memory multiplexing topology is held explicit and reported directly in telemetry:

| Driver | `StorageLayout` Telemetry Value | Storage & WAL Multiplexing Topology |
|---|---|---|
| `etcd-multiraft` | `shared-prefixed-treedb-per-node` | 1 key-prefixed `treedb.DB` per node (3 DBs on 3-node clusters, 5 DBs on 5-node `B6`) + 1 shared group-commit CRC32 `GroupWAL` per node (`fsync=true` syncs coalesced batches across all partitions hosted on that node). Fixed sharded worker pool (`<=16` workers/node), 0 goroutines per idle group, automatic Raft quiescence (`followerQuiesceTicks=25`, `leaderQuiesceTicks=40`). |
| `safekeeper` | `disaggregated-1-owner-treedb+wal-only-safekeepers` | **1** active key-prefixed `treedb.DB` owner node total + N WAL-only `go.etcd.io/raft/v3` Safekeeper log nodes (`shared.GroupWAL` per log node; **zero TreeDB indexing or compaction on log nodes**). Standby owner promotes on owner failure by hydrating from `treedb.dev/objstore` snapshots + replaying the exact Safekeeper WAL tail. |
| `s3cas` | `s3-cas-wal+local-treedb-nvme-cache` | Zero Raft and zero inter-node replication traffic. 1 local key-prefixed `treedb.DB` NVMe cache per node; durability via HTTP conditional PUTs (`If-None-Match: *` for immutable micro-batched WAL segments, `If-Match: <etag>` for manifest epoch bumps) to `S3Sim`. Zero local WAL `fsync()` calls (`fsync_count=0`). On-demand flushers (`batch_window=5ms`) exit when idle. |
| `dragonboat` | *unavailable* | Omitted from root `go.mod` due to verified Go 1.26 / `pebble v1.1.5` upstream compile incompatibility (see Section 3). |

## 2. Claim Limits (Verbatim)

> Measurements run on single-host local NVMe using simulated `FaultyNetwork` (`1.5ms` cross-AZ RTT in `B2` only; `0ms` injected Raft link delay in `B1`, `B4`, `B5`, and `B6` per `cmd/treedb_cluster_bench/main.go:33`) and loopback `S3Sim` (per-cell configured latencies: `2ms/1ms` in `B1`, `4ms/2ms` in `B2`, `4ms/2ms` & `40ms/20ms` in `B3`, and `3ms/1ms` in `B4`/`B5`/`B6`), NOT live multi-AZ EC2 TCP or production AWS S3 / R2 endpoints. Results rank relative architectural trade-offs and validate linearizability under fault injection; real multi-host WAN + live S3/R2 validation is a Phase 1 gate.

### Per-Cell Simulated Network (`FaultyNetwork`) & `S3Sim` Latency Disclosure (`clusterbench/cells.go` @ `997e880b`)

| Cell | `FaultyNetwork` Raft RTT | `S3Sim` PUT / GET Latency | Harness Source | Impact Notes |
|---|---:|---:|---|---|
| `B1` (`idle-density`) | `0 ms` (default) | `2 ms` / `1 ms` | `main.go:33`, `cells.go:342` | Zero injected Raft link delay; `S3Sim` `2ms/1ms` governs `s3cas` active-slice pacing (`~1,000 writes/s` at 2,000 partitions). |
| `B2` (`oltp-3az`) | `1.5 ms` (`±200µs` jitter) | `4 ms` / `2 ms` | `cells.go:556-565` | Simulated 3-AZ Raft RTT + NVMe `fsync` vs simulated S3 Express One Zone (`4ms/2ms`). |
| `B3` (`serverless-cas`) | N/A (`s3cas` only) | `4/2 ms` & `40/20 ms` | `cells.go:818` | Explicit dual-tier sweep (`s3-express-4ms` and `s3-standard-40ms`). |
| `B4` (`mass-failover`) | `0 ms` (default) | `3 ms` / `1 ms` | `main.go:33`, `cells.go:1010` | Raft failover ran with `0ms` injected link delay; `s3cas` `766.4 ms` RTO99 used `3ms/1ms` `S3Sim`. |
| `B5` (`snapshot-catchup`) | `0 ms` (default) | `3 ms` / `1 ms` | `main.go:33`, `cells.go:1345` | Zero injected Raft link delay; common `3ms/1ms` `S3Sim` snapshot transfer shared by all 3 drivers. |
| `B6` (`jepsen-nemesis`) | `0 ms` (default) | `3 ms` / `1 ms` | `main.go:33`, `cells.go:1544` | Zero injected Raft link delay (nemesis injects partitions/pauses/kills); `S3Sim` `3ms/1ms` + `s3-fault`. |

Additional host-specific interpretation notes observed directly in the bare-metal data:

1. **Single-NVMe Fsync Contention in `B2` / `B5`:** All 3 simulated nodes in `etcd-multiraft` and `safekeeper` contend on the same physical Samsung 990 EVO NVMe drive for `fsync()`, capping aggregate cluster commit rate at ~`233–235 fsyncs/s` (~`337–364 writes/s` under `32` concurrent writers across `32` partitions). In contrast, `s3cas` commits via simulated loopback `S3Sim` HTTP `PUT` (`4ms` latency in `B2`, `0` local `fsync` calls), avoiding physical NVMe flush serialization.
2. **Step-Bounded `B6` Campaign Wall Duration:** At commit `997e880b`, `runB6JepsenNemesis` (`clusterbench/cells.go`) executes a deterministic step-bounded `ScaleFull` schedule (`16` steps × `(1000ms fault + 1000ms recovery)` + final linearizable read sweep + post-heal progress check) and does not consume `-duration=60s`. Actual measured campaign wall durations (`b6.duration_sec`) were **`32.6–35.1 s`** per run (`32.8–35.5 s` total cell wall including setup/teardown; recorded verbatim in Section 9).

## 3. Explicit Unsupported & `N/A` Matrix Cells

| Driver / Cell | Status | Reason & Citation |
|---|---|---|
| `etcd-multiraft` × `B3` (`serverless-cas`) | **N/A** | `B3` specifically measures serverless object-store conditional CAS tiers (`If-None-Match` / `If-Match` HTTP 412 contention and S3 cold-mount handoff) and applies to `s3cas` only. |
| `safekeeper` × `B3` (`serverless-cas`) | **N/A** | Same as above; `safekeeper` uses a quorum Raft WAL loglet for commits rather than direct S3 conditional PUTs. |
| `s3cas` × `B5` Raft-stream baseline | **N/A** | `s3cas` has no Raft log or Raft snapshot stream and uses `treedb.dev/objstore` manifests natively. Note: in `0A-1` (`997e880b`), all three drivers (`etcd-multiraft`, `safekeeper`, `s3cas`) transfer `B5` snapshots via `treedb.dev/objstore` immutable manifests over `S3Sim` rather than inline Raft streaming; Section 8 compares all three on that common manifest path. |
| `dragonboat` × `B1`–`B6` | **unavailable** | Registered as an honest `ErrDriverUnavailable` stub (`clusterbench/drivers/dragonboat/driver.go`, `docs/clusterbench.md`) because upstream Dragonboat fails to compile against `treedb-bench`'s required `github.com/cockroachdb/pebble v1.1.5` on `go1.26.0`: `github.com/lni/dragonboat/v4@v4.0.0-20250723143628-076c7f6497dc` fails with `*PebbleFS does not implement "github.com/cockroachdb/pebble/vfs".FS (missing method OpenReadWrite)` and `"github.com/lni/vfs".File does not implement "github.com/cockroachdb/pebble/vfs".File (missing method Fd)`; `github.com/lni/dragonboat/v3@v3.3.8` fails identically (`missing method GetDiskUsage` and `missing method Fd`). Verified directly via `./bin/treedb-cluster-bench -list-drivers` on `host111`. |

## 4. Cell `B1` — Idle Multi-Tenant Density (`idle-density`)

- **Protocol:** `-scale=full -cells=B1 -duration=30s -fsync=true`, sweeping `1`, `100`, `500`, and `2,000` logical partitions (95% idle, 5% active at ~10 ops/s per active partition using up to 16 workers; `1.2s` settle + `30s` steady-state measurement window; `S3Sim` at `2ms PUT / 1ms GET`). Isolated single-driver OS process per driver.
- **Mixed-Workload & Wire Accounting Disclosure (`clusterbench/cells.go:491-521`):** Although the raw JSON fields are named `idle_cpu_pct` and `background_wire_bytes_per_sec`, both counters are measured across the **mixed-workload** `30s` window (95% idle + 5% active writes), so they include active write traffic as well as idle-group overhead. Moreover, wire-byte accounting differs by transport: `FaultyNetwork` (`etcd-multiraft` and `safekeeper`, `clusterbench/faultnet.go:269,508`) counts every delivered Raft frame at **both** sender (`WireBytesSent`) and receiver (`WireBytesRecv`), whereas `s3cas` reports single-endpoint HTTP object payload bytes written + read (`S3BytesWritten + S3BytesRead`). Accordingly, `B1` wire numbers are reported as driver-specific mixed-workload telemetry and are NOT presented as a cross-driver background-overhead multiplier.
- **FD Ceiling Check (`ulimit -Hn = 1024`):** All three drivers succeeded cleanly at `2,000` partitions using **26–60 open FDs** (<6% of the `1,024` hard limit).

| Driver | Partitions | Active / Touched | Active Writes OK / Att (~ops/s) | RSS (MiB) | Heap (MiB) | Goroutines | Open FDs | Mixed-Workload CPU | Mixed Wire (B/s)* | Active / Quiescent Groups | Disk (MiB) | Storage Layout |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `etcd-multiraft` | 1 | 1 / 1 | 300 / 300 (10.0/s) | 46.48 | 15.42 | 97 | 36 | 3.68% | 14,505 | 3 / 0 | 0.85 | `shared-prefixed-treedb-per-node` |
| `etcd-multiraft` | 100 | 5 / 5 | 1,497 / 1,500 (49.9/s) | 92.36 | 69.83 | 146 | 40 | 5.06% | 68,742 | 15 / 285 | 1.27 | `shared-prefixed-treedb-per-node` |
| `etcd-multiraft` | 500 | 25 / 25 | 5,736 / 5,752 (191.2/s) | 248.20 | 236.29 | 146 | 40 | 9.93% | 274,727 | 75 / 1,425 | 2.80 | `shared-prefixed-treedb-per-node` |
| `etcd-multiraft` | 2,000 | 100 / 100 | 6,072 / 6,088 (202.4/s) | 344.09 | 178.82 | 146 | 40 | 14.49% | 519,762 | 295 / 5,705 | 3.72 | `shared-prefixed-treedb-per-node` |
| `safekeeper` | 1 | 1 / 1 | 300 / 300 (10.0/s) | 37.98 | 8.84 | 49 | 26 | 3.81% | 15,603 | 3 / 0 | 0.34 | `disaggregated-1-owner-treedb+wal-only-safekeepers` |
| `safekeeper` | 100 | 5 / 5 | 1,500 / 1,500 (50.0/s) | 66.48 | 29.05 | 94 | 26 | 4.67% | 74,032 | 15 / 285 | 0.77 | `disaggregated-1-owner-treedb+wal-only-safekeepers` |
| `safekeeper` | 500 | 25 / 25 | 6,287 / 6,303 (209.6/s) | 92.52 | 23.54 | 95 | 26 | 8.48% | 291,351 | 75 / 1,425 | 2.47 | `disaggregated-1-owner-treedb+wal-only-safekeepers` |
| `safekeeper` | 2,000 | 100 / 100 | 7,473 / 7,489 (249.1/s) | 136.93 | 72.96 | 94 | 26 | 12.12% | 530,870 | 300 / 5,700 | 3.64 | `disaggregated-1-owner-treedb+wal-only-safekeepers` |
| `s3cas` | 1 | 1 / 1 | 300 / 300 (10.0/s) | 35.67 | 6.25 | 80 | 24 | 1.07% | 500 | 1 / 0 | 0.75 | `s3-cas-wal+local-treedb-nvme-cache` |
| `s3cas` | 100 | 5 / 5 | 1,500 / 1,500 (50.0/s) | 49.35 | 7.70 | 92 | 38 | 2.12% | 2,500 | 5 / 95 | 0.75 | `s3-cas-wal+local-treedb-nvme-cache` |
| `s3cas` | 500 | 25 / 25 | 7,500 / 7,500 (250.0/s) | 59.20 | 15.08 | 125 | 60 | 4.59% | 12,500 | 25 / 475 | 1.01 | `s3-cas-wal+local-treedb-nvme-cache` |
| `s3cas` | 2,000 | 100 / 100 | 29,996 / 30,000 (999.9/s) | 80.74 | 38.49 | 133 | 60 | 11.59% | 49,999 | 100 / 1,900 | 1.05 | `s3-cas-wal+local-treedb-nvme-cache` |

**Key `B1` Takeaways (at `2,000` partitions):**

- **Memory Density (`RSS`):** `s3cas` (**80.74 MiB**, ~23 KiB marginal RSS per partition from 1→2,000) < `safekeeper` (**136.93 MiB**, **2.51× lower** than `etcd-multiraft` due to holding only 1 TreeDB instance instead of 3) < `etcd-multiraft` (**344.09 MiB**).
- **Zero Goroutine-per-Group Scaling:** Both `etcd-multiraft` (**146** goroutines flat from 100→2,000) and `safekeeper` (**94** goroutines flat from 100→2,000) confirm fixed sharded worker-pool scaling and `95.0%–95.1%` Raft group quiescence (`5,700–5,705 / 6,000`).
- **Mixed-Workload CPU, Wire & Active Throughput:** At `2,000` partitions (`100` active), `s3cas` completed **`29,996/30,000` active writes (`~1,000 writes/s`, `0` local fsyncs, `2ms/1ms` `S3Sim`)** at **`11.59%` mixed-workload CPU** and **`49,999 B/s`** single-endpoint S3 payload traffic (with zero idle-partition heartbeats), whereas `safekeeper` (**`7,473/7,489` = `~249 writes/s`**, `7,962` fsyncs, `12.12%` CPU, `530,870 B/s` two-endpoint Raft wire) and `etcd-multiraft` (**`6,072/6,088` = `~202 writes/s`**, `7,125` fsyncs, `14.49%` CPU, `519,762 B/s` two-endpoint Raft wire) were paced by single-NVMe fsync serialization.

## 5. Cell `B2` — Sustained 3-AZ OLTP Write Throughput & Latency (`oltp-3az`)

- **Protocol:** `3` independent repetitions × `30s`, `32` partitions, `32` concurrent writers, `4,096 B` values, simulated cross-AZ `-rtt=1.5ms` (`jitter=200µs`), `S3Sim` `4ms PUT / 2ms GET` (`clusterbench/cells.go:565`), real `-fsync=true`, `500` linearizable + `500` eventual read verification samples per run (`0` read errors, `0` payload mismatches across all 9 runs).
- **CPU Accounting Scope (`clusterbench/cells.go:659,768`):** At harness commit `997e880b`, `B2Result` does not emit a separate `t1 - t0` CPU delta; `telemetry.process_cpu_time` is cumulative OS process CPU (`getrusage`) sampled immediately after the `30s` write window finishes (including process startup and the 32-partition warmup, and *excluding* post-write read verification and teardown). To avoid mixing intervals with total cell wall `duration_ms`, **`CPU-s / 10k Writes`** below is computed directly as `process_cpu_time_sec / (total_writes / 10,000)` so every derived value reconciles identically with the raw columns.

### `B2` Aggregated Summary (Median and Min–Max across 3 Repetitions)

| Driver | Write ops/s | Write p50 (ms) | Write p95 (ms) | Write p99 (ms) | LinRead p50 / p95 / p99 (ms) | EvRead p50 / p95 / p99 (ms) | Wire B / Logical MB | FSyncs/s | Cumulative CPU (s)* | CPU-s / 10k Writes* |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `etcd-multiraft` | **364.1 (335.5–364.5)** | 87.61 (87.19–93.28) | 115.03 (109.60–124.40) | 127.72 (122.20–154.07) | 2.17 / 2.27 / 2.36 | 0.00 / 0.00 / 0.01 | 2,242,235 (2,241,435–2,242,882) | 235.0 (218.9–236.8) | 3.99 (3.78–3.99) | **3.65 (3.65–3.75)** |
| `safekeeper` | **337.1 (335.6–341.6)** | 101.17 (99.01–101.36) | 126.69 (125.55–127.95) | 132.05 (130.81–135.35) | 2.17 / 2.25 / 2.30 | 0.00 / 0.01 / 0.01 | 2,243,644 (2,243,386–2,245,662) | 232.6 (231.5–233.3) | 3.08 (3.05–3.08) | **3.04 (2.98–3.06)** |
| `s3cas` | **3,242.4 (3,234.3–3,243.8)** | 9.81 (9.80–9.89) | 10.15 (10.13–10.16) | 10.83 (10.59–10.86) | 2.16 / 2.20 / 2.25 | 0.01 / 0.02 / 0.02 | 1,059,792 (1,059,501–1,059,909) | 0.0 (0.0–0.0) | 9.43 (8.91–9.54) | **0.97 (0.92–0.98)** |

### `B2` Raw Per-Repetition Measurements

| Driver | Rep | Total Writes | Write ops/s | Write p50 (ms) | Write p95 (ms) | Write p99 (ms) | LinRead p50 / p99 (ms) | EvRead p50 / p99 (ms) | Wire B / Logical MB | FSync Count (fsyncs/s) | Cumulative CPU (s)* | CPU-s / 10k Writes* |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `etcd-multiraft` | 1 | 10,922 | 364.1 | 87.61 | 115.03 | 127.72 | 2.17 / 2.38 | 0.00 / 0.01 | 2,241,435 | 7,050 (235.0/s) | 3.99 | 3.65 |
| `etcd-multiraft` | 2 | 10,935 | 364.5 | 87.19 | 109.60 | 122.20 | 2.17 / 2.36 | 0.00 / 0.02 | 2,242,235 | 7,105 (236.8/s) | 3.99 | 3.65 |
| `etcd-multiraft` | 3 | 10,064 | 335.5 | 93.28 | 124.40 | 154.07 | 2.17 / 2.35 | 0.00 / 0.01 | 2,242,882 | 6,568 (218.9/s) | 3.78 | 3.75 |
| `safekeeper` | 1 | 10,068 | 335.6 | 99.01 | 125.55 | 135.35 | 2.17 / 2.30 | 0.00 / 0.01 | 2,243,644 | 7,000 (233.3/s) | 3.08 | 3.06 |
| `safekeeper` | 2 | 10,249 | 341.6 | 101.36 | 126.69 | 130.81 | 2.17 / 2.30 | 0.00 / 0.01 | 2,243,386 | 6,978 (232.6/s) | 3.05 | 2.98 |
| `safekeeper` | 3 | 10,113 | 337.1 | 101.17 | 127.95 | 132.05 | 2.17 / 2.32 | 0.00 / 0.01 | 2,245,662 | 6,945 (231.5/s) | 3.08 | 3.04 |
| `s3cas` | 1 | 97,276 | 3,242.4 | 9.80 | 10.13 | 10.83 | 2.16 / 2.26 | 0.01 / 0.02 | 1,059,501 | 0 (0.0/s) | 9.43 | 0.97 |
| `s3cas` | 2 | 97,032 | 3,234.3 | 9.89 | 10.15 | 10.59 | 2.16 / 2.25 | 0.01 / 0.03 | 1,059,792 | 0 (0.0/s) | 8.91 | 0.92 |
| `s3cas` | 3 | 97,318 | 3,243.8 | 9.81 | 10.16 | 10.86 | 2.15 / 2.22 | 0.01 / 0.02 | 1,059,909 | 0 (0.0/s) | 9.54 | 0.98 |

*\*Cumulative process CPU sampled at end of the `30s` write window (`cells.go:659`, including startup/32-partition warmup; excluding post-write reads/teardown). `CPU-s / 10k Writes = process_cpu_sec / (total_writes / 10,000)`.*

**Key `B2` Takeaways:**

- **Raft Pair (`etcd-multiraft` vs `safekeeper`):** Both saturate the single physical NVMe drive at `232.6–235.0 fsyncs/s` (`364.1` vs `337.1` writes/s median; `2.14×` wire amplification replicating 4 KiB values to 2 followers). `safekeeper` uses **16.7% less cumulative process CPU per 10k writes** (`3.04` vs `3.65` CPU-s / 10k writes; exact medians `3.041` vs `3.651`) because only 1 active owner executes TreeDB indexing while log nodes append raw WAL frames only. Both deliver **`2.17 ms` median / `2.30–2.36 ms` p99 linearizable reads** (`1.5ms` simulated 3-AZ `ReadIndex` quorum RTT) and **`<=0.01 ms` p99 eventual reads**.
- **Serverless CAS (`s3cas`):** Sustains **3,242.4 writes/s** (`9.81 ms` p50, `10.83 ms` p99, `1.01×` wire amplification, `0.97` CPU-s / 10k writes) because `5ms` micro-batching amortizes `4ms` simulated `S3Sim` PUTs across concurrent writers with `0` local NVMe fsyncs. Linearizable reads (`2.16 ms` p50 / `2.25 ms` p99) pay a single `2ms` `S3Sim` `HEAD` fence check.

## 6. Cell `B3` — Serverless Object-Store CAS Tiers (`serverless-cas`)

- **Protocol:** `s3cas` only (`N/A` for `etcd-multiraft` and `safekeeper`). `3` independent repetitions × `20s` per simulated S3 latency profile (`s3-express-4ms`: `4ms` PUT / `2ms` GET; `s3-standard-40ms`: `40ms` PUT / `20ms` GET), `32` concurrent writers, `1 KiB` values, `batch_window=5ms`, followed by an `8`-racer `S3Client.PutIfNoneMatch` (`If-None-Match: *`) simulator CAS primitive contention check on `b3-cas-race/<tier>/epoch-lock.json` (`clusterbench/cells.go:902-925`) and a `KillNode(1)` cold-mount partition handoff.

### `B3` Aggregated Summary (Median and Min–Max across 3 Repetitions)

| Driver | S3 Tier | Put / Get Lat (ms) | Write ops/s | Write p50 (ms) | Write p95 (ms) | Write p99 (ms) | S3Sim CAS Primitive Race (Win / 412 / Rate) | Cold-Mount Handoff (ms) | Total S3 PUTs |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `s3cas` | `s3-express-4ms` | 4.0 / 2.0 | **3,177.6 (3,156.7–3,183.9)** | 10.10 (10.04–10.13) | 10.79 (10.78–10.84) | 11.01 (11.00–11.03) | 1 / 7 (87.5%) | **4,527.4 (4,463.9–4,534.8)** | 1,994 (1,981–1,998) |
| `s3cas` | `s3-standard-40ms` | 40.0 / 20.0 | **681.6 (681.6–681.6)** | 46.63 (46.62–46.63) | 47.22 (47.21–47.26) | 47.44 (47.41–47.44) | 1 / 7 (87.5%) | **9,261.6 (9,242.7–9,294.6)** | 434 (434–434) |
| `etcd-multiraft` | *N/A* | — | — | — | — | — | — | — | — |
| `safekeeper` | *N/A* | — | — | — | — | — | — | — | — |

### `B3` Raw Per-Repetition Measurements

| Tier | Rep | Write Ops | Write ops/s | Write p50 (ms) | Write p95 (ms) | Write p99 (ms) | CAS Wins / 412s | Cold-Mount Handoff (ms) | Total S3 PUTs / GETs / 412s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `s3-express-4ms` | 1 | 63,552 | 3,177.6 | 10.10 | 10.78 | 11.00 | 1 / 7 | 4,527.4 | 1,994 / 1,989 / 7 |
| `s3-express-4ms` | 2 | 63,136 | 3,156.7 | 10.13 | 10.84 | 11.03 | 1 / 7 | 4,463.9 | 1,981 / 1,976 / 7 |
| `s3-express-4ms` | 3 | 63,680 | 3,183.9 | 10.04 | 10.79 | 11.01 | 1 / 7 | 4,534.8 | 1,998 / 1,993 / 7 |
| `s3-standard-40ms` | 1 | 13,632 | 681.6 | 46.63 | 47.26 | 47.41 | 1 / 7 | 9,242.7 | 434 / 429 / 7 |
| `s3-standard-40ms` | 2 | 13,632 | 681.6 | 46.63 | 47.21 | 47.44 | 1 / 7 | 9,261.6 | 434 / 429 / 7 |
| `s3-standard-40ms` | 3 | 13,632 | 681.6 | 46.62 | 47.22 | 47.44 | 1 / 7 | 9,294.6 | 434 / 429 / 7 |

**Key `B3` Takeaways:**

- **Predictable Micro-Batch Latency:** `s3-express-4ms` holds **`3,177.6 ops/s`** (`10.10 ms` p50, `11.01 ms` p99); `s3-standard-40ms` holds **`681.6 ops/s`** (`46.63 ms` p50, `47.44 ms` p99, near-zero variance across 3 reps: `681.6–681.6 ops/s`).
- **S3Sim Conditional-Create Primitive Check:** Every 8-racer `S3Client.PutIfNoneMatch` race against `b3-cas-race/<tier>/epoch-lock.json` (`clusterbench/cells.go:902-925`) produced **exactly `1` winner and `7` HTTP 412 conflicts (`87.5%` rejection rate)**, validating `S3Sim`'s conditional-create CAS primitive. This sub-check races standalone `S3Client` calls rather than competing `s3cas` driver owners: in this checkout, single-writer external-bump fencing is tested in `clusterbench/drivers/s3cas/driver_test.go:72-101` and failover linearizability is checked in `B4`/`B6`, while full competing-owner stale-writer fencing is not yet covered in this revision and remains a follow-up verification item for `tree-db/treedb-cluster` (`tree-db/treedb#261`).
- **Cold-Mount WAL Replay Scaling:** Because `B3` kills node 1 immediately after `20s` of uncompacted writes (`~1,994` WAL segments on Express, `434` on Standard), cold-mount handoff scales linearly with uncompacted WAL length × S3 GET latency (**`4,527.4 ms`** on `4ms/2ms` Express; **`9,261.6 ms`** on `40ms/20ms` Standard). Production `s3cas` therefore requires bounded WAL compaction checkpoints (and/or parallel range/segment prefetch) to keep cold-mount RTO sub-second.

## 7. Cell `B4` — Mass Leader Failover & Linearizability (`mass-failover`)

- **Protocol:** `3` independent repetitions (seeds `101`, `202`, `303`), `500` partitions with **all `500` leaders verified placed on node 1** (`initial_leader=1`), `32` concurrent writers for `5s` (`S3Sim` configured at `3ms PUT / 1ms GET`, `clusterbench/cells.go:1010`), followed by simultaneous `KillNode(1)`, concurrent probe of all `500` partitions until writable, final linearizable read sweep of every touched `(partition, key)`, Porcupine verification, and Jepsen EDN export.

### `B4` Aggregated Summary (Median and Min–Max across 3 Repetitions)

| Driver | Partitions Recovered | RTO p50 (ms) | RTO p99 (ms) | RTO max (ms) | Committed Writes (med) | Lost Writes | Final Read Failures | Porcupine |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `etcd-multiraft` | 500 / 500 (3/3) | 1,918.9 (1,787.8–1,960.9) | **3,258.3 (3,093.5–3,323.9)** | 3,641.2 (3,474.0–3,895.6) | 3,666 (3,600–3,839) | **0** | **0** | **`3/3 ok`** |
| `safekeeper` | 500 / 500 (3/3) | 1,936.0 (1,897.3–2,059.1) | **3,229.2 (3,153.1–3,454.4)** | 3,501.7 (3,353.0–4,185.5) | 3,451 (3,438–3,462) | **0** | **0** | **`3/3 ok`** |
| `s3cas` | 500 / 500 (3/3) | 501.0 (494.4–503.5) | **766.4 (760.7–767.9)** | 783.4 (777.9–783.9) | 20,323 (20,322–20,416) | **0** | **0** | **`3/3 ok`** |

### `B4` Raw Per-Repetition Measurements

| Driver | Rep | Seed | Recovered | RTO p50 (ms) | RTO p99 (ms) | RTO max (ms) | Committed Writes | Total Ops | Client `:info` (EDN) | Keys Checked | Lost Writes | Porcupine |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `etcd-multiraft` | 1 | 101 | 500/500 | 1,960.9 | 3,323.9 | 3,895.6 | 3,666 | 6,173 | 32 | 2,475 | 0 | `ok` |
| `etcd-multiraft` | 2 | 202 | 500/500 | 1,918.9 | 3,258.3 | 3,474.0 | 3,600 | 6,105 | 32 | 2,473 | 0 | `ok` |
| `etcd-multiraft` | 3 | 303 | 500/500 | 1,787.8 | 3,093.5 | 3,641.2 | 3,839 | 6,397 | 32 | 2,526 | 0 | `ok` |
| `safekeeper` | 1 | 101 | 500/500 | 2,059.1 | 3,454.4 | 4,185.5 | 3,462 | 5,912 | 32 | 2,418 | 0 | `ok` |
| `safekeeper` | 2 | 202 | 500/500 | 1,897.3 | 3,153.1 | 3,353.0 | 3,451 | 5,908 | 32 | 2,425 | 0 | `ok` |
| `safekeeper` | 3 | 303 | 500/500 | 1,936.0 | 3,229.2 | 3,501.7 | 3,438 | 5,878 | 32 | 2,408 | 0 | `ok` |
| `s3cas` | 1 | 101 | 500/500 | 501.0 | 766.4 | 783.4 | 20,416 | 23,416 | 0 | 3,000 | 0 | `ok` |
| `s3cas` | 2 | 202 | 500/500 | 503.5 | 767.9 | 777.9 | 20,322 | 23,335 | 14 | 2,999 | 0 | `ok` |
| `s3cas` | 3 | 303 | 500/500 | 494.4 | 760.7 | 783.9 | 20,323 | 23,343 | 20 | 3,000 | 0 | `ok` |

**Key `B4` Takeaways:**

- **100% Safety Under 500-Leader Simultaneous Kill:** All **9/9 runs** recovered `500/500` partitions with **`porcupine=ok`**, **`0` committed-write loss**, and **`0` final linearizable read failures**.
- **4.2× Faster Mass Failover on `s3cas` (under `3ms/1ms` `S3Sim`):** `s3cas` achieved **`766.4 ms` median RTO99** (`760.7–767.9 ms`, max `783.4 ms`) at `B4`'s configured `3ms PUT / 1ms GET` `S3Sim` profile (`cells.go:1010`) because surviving nodes lazily fence and mount partitions via S3 CAS without a 500-group Raft election + NVMe fsync storm (on slower `40ms/20ms` S3 Standard, lazy cold-mount failover latency scales upward with S3 RTT as quantified in `B3`). Both `safekeeper` (**`3,229.2 ms`** RTO99) and `etcd-multiraft` (**`3,258.3 ms`** RTO99) converged cleanly in ~3.2s across all 500 Raft groups.

## 8. Cell `B5` — Snapshot & Lagging Replica Catch-Up (`snapshot-catchup`)

- **Protocol:** `3` independent repetitions, `3` nodes, `1` partition, `fsync=true`, `S3Sim` `3ms PUT / 1ms GET` (`clusterbench/cells.go:1345`). Partition lagging follower (node 3), commit `4,096 × 4 KiB` (`16 MiB`) burst, start `4` concurrent foreground writers while executing `TriggerSnapshotAndRejoin` (immutable `treedb.dev/objstore` snapshot publish + heal + lagging replica rejoin), then verify all `4,096/4,096` burst keys (`clusterbench/cells.go:1463-1481`):
  - **`etcd-multiraft` and `s3cas`** implement `ReplicaVerifyDriver` (`GetFromNode`), so all `4,096/4,096` keys are verified via **both** linearizable reads AND direct `GetFromNode` reads on the recovered lagging replica.
  - **`safekeeper`** does **not** implement `ReplicaVerifyDriver` (`GetFromNode`); `cells.go:1473` skips the optional direct-replica check, so its `4,096/4,096` cell count reflects linearizable reads from the active owner (while `safekeeper`'s internal standby hydration path at `clusterbench/drivers/safekeeper/driver.go:1010-1017` verifies only a single tracked sample key when available, not a full 4,096-key direct standby scan).
- **Baseline Disclosure:** Raft-stream snapshot baseline is **`N/A` for `s3cas`** (native `objstore` manifests). In `0A-1` (`997e880b`), both `etcd-multiraft` and `safekeeper` also implement `TriggerSnapshotAndRejoin` via `treedb.dev/objstore` immutable manifests over `S3Sim` (so all three drivers share the same `176.8 KiB` compressed snapshot payload).

### `B5` Aggregated Summary (Median and Min–Max across 3 Repetitions)

| Driver | Catch-Up Wall (ms) | Snapshot (KiB) | Cross-Node / S3 Wire (KiB) | Replay Entries | Fg Write ops/s | Fg p50 (ms) | Fg p95 (ms) | Fg p99 (ms) | Verified Keys (Scope) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `etcd-multiraft` | **1,615.9 (1,591.1–1,627.9)** | 176.8 | 1,421.6 (1,398.4–1,597.1) | 0 (0–0) | **76.0 (75.2–89.8)** | 48.50 (39.10–50.42) | 69.18 (67.08–86.83) | **188.13 (186.16–211.03)** | 4,096/4,096 (lin + direct replica) |
| `safekeeper` | **2,043.4 (1,945.8–2,348.7)** | 176.8 | 2,825.5 (2,817.0–3,065.3) | 94 (93–103) | **51.3 (42.7–53.4)** | 71.20 (67.75–80.50) | 85.68 (85.14–231.09) | **201.45 (200.44–334.48)** | 4,096/4,096 (lin owner + 1-key standby sample)* |
| `s3cas` | **1,475.0 (1,445.3–1,480.4)** | 176.8 | 1,106.6 (1,106.6–1,122.7) | 0 (0–0) | **2.7 (2.7–2.8)** | 1,478.45 (1,448.56–1,483.78) | 1,478.46 (1,448.57–1,483.79) | **1,478.46 (1,448.57–1,483.79)** | 4,096/4,096 (lin + direct replica) |

*\*`safekeeper` does not implement `ReplicaVerifyDriver` (`GetFromNode`); see Protocol note above.*

### `B5` Raw Per-Repetition Measurements

| Driver | Rep | Catch-Up Wall (ms) | Snapshot (KiB) | Wire (KiB) | Replay Entries | Fg Ops | Fg Write ops/s | Fg p50 (ms) | Fg p95 (ms) | Fg p99 (ms) | Verified Keys |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `etcd-multiraft` | 1 | 1,627.9 | 176.8 | 1,421.6 | 0 | 127 | 75.2 | 48.50 | 86.83 | 211.03 | 4096/4096 |
| `etcd-multiraft` | 2 | 1,615.9 | 176.8 | 1,597.1 | 0 | 147 | 89.8 | 39.10 | 69.18 | 188.13 | 4096/4096 |
| `etcd-multiraft` | 3 | 1,591.1 | 176.8 | 1,398.4 | 0 | 123 | 76.0 | 50.42 | 67.08 | 186.16 | 4096/4096 |
| `safekeeper` | 1 | 2,043.4 | 176.8 | 3,065.3 | 103 | 112 | 53.4 | 67.75 | 85.68 | 200.44 | 4096/4096 |
| `safekeeper` | 2 | 2,348.7 | 176.8 | 2,817.0 | 93 | 102 | 42.7 | 80.50 | 231.09 | 334.48 | 4096/4096 |
| `safekeeper` | 3 | 1,945.8 | 176.8 | 2,825.5 | 94 | 102 | 51.3 | 71.20 | 85.14 | 201.45 | 4096/4096 |
| `s3cas` | 1 | 1,475.0 | 176.8 | 1,106.6 | 0 | 4 | 2.7 | 1478.45 | 1478.46 | 1478.46 | 4096/4096 |
| `s3cas` | 2 | 1,480.4 | 176.8 | 1,122.7 | 0 | 4 | 2.7 | 1483.78 | 1483.79 | 1483.79 | 4096/4096 |
| `s3cas` | 3 | 1,445.3 | 176.8 | 1,106.6 | 0 | 4 | 2.8 | 1448.56 | 1448.57 | 1448.57 | 4096/4096 |

**Key `B5` Takeaways:**

- **Foreground Isolation During Catch-Up:** `etcd-multiraft` (**`76.0` fg ops/s**, p99 **`188.13 ms`**) and `safekeeper` (**`51.3` fg ops/s**, p99 **`201.45 ms`**) continued committing foreground writes throughout the entire `1.62–2.04 s` snapshot publish + lagging-replica hydration (`safekeeper` also replayed `94` concurrent tail WAL entries after snapshot cut).
- **Critical `s3cas` Contention Finding:** While `s3cas` had the fastest catch-up wall time (**`1,475.0 ms`**), its prototype `TriggerSnapshotAndRejoin` holds per-partition `ps.ioMu` during snapshot publish and reacquires it during mount (`clusterbench/drivers/s3cas/driver.go:905-917`), stalling foreground writes to **`2.7 ops/s` (`1,478.46 ms` p99)**. This directly informs Track `0B` / `0C`: production `s3cas` compaction MUST export from a non-blocking TreeDB read snapshot asynchronously without holding the foreground write mutex. *(Note: as in `B1`, `B5` `Cross-Node / S3 Wire` counters are driver-specific — `etcd-multiraft` and `safekeeper` sum two-endpoint `FaultyNetwork` sent+received Raft frames plus S3 bytes including concurrent foreground replication, whereas `s3cas` reports single-endpoint S3 payload bytes covering snapshot transfer plus any foreground batch committed in the brief `ps.ioMu` release window between publish and mount — so the `1,106.6` vs `1,421.6–2,825.5 KiB` totals are not ranked as an apples-to-apples physical-wire comparison.)*

## 9. Cell `B6` — Jepsen Nemesis Linearizability Campaign (`jepsen-nemesis`)

- **Protocol:** `3` deterministic seeds (`101`, `202`, `303`) × `3` drivers (`9` total runs), `5` nodes, `16` partitions, `16` concurrent `Put`/`Delete`/`CAS`/`Get(ReadLinearizable)` clients, `fsync=true`, `ScaleFull` `16`-step nemesis catalog (`FaultDuration=1000ms`, `RecoveryWindow=1000ms`), followed by final linearizable verification sweep across every touched key, post-heal write+read liveness probe, Porcupine check, and Jepsen EDN export.
- **Duration Receipt:** `-duration=60s` was passed on the CLI; `runB6JepsenNemesis` (`997e880b`) is step-bounded (`16` fault+recovery cycles + verification) and ran **`32.6–35.1 s`** campaign wall time (`32.8–35.5 s` total cell wall) per run.

### `B6` Per-Seed Results & Nemesis Coverage (`9/9 PASS`)

| Driver | Seed | Wall (s) | Fault Steps (OK/Att) | Nemesis Events | Recorded Ops | Committed Writes | Client `:info` (EDN) | Keys Checked | Lost Writes | Post-Heal Progress | Porcupine |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| `etcd-multiraft` | 101 | 33.2 | 16/16 | 34 | 6,907 | 3,504 | 97 | 65 | **0** | `true` | **`ok`** |
| `etcd-multiraft` | 202 | 33.2 | 16/16 | 34 | 6,638 | 3,406 | 87 | 65 | **0** | `true` | **`ok`** |
| `etcd-multiraft` | 303 | 33.2 | 16/16 | 34 | 7,208 | 3,747 | 116 | 65 | **0** | `true` | **`ok`** |
| `safekeeper` | 101 | 32.6 | 16/16 | 34 | 6,029 | 3,058 | 122 | 65 | **0** | `true` | **`ok`** |
| `safekeeper` | 202 | 32.8 | 16/16 | 34 | 5,009 | 2,555 | 116 | 65 | **0** | `true` | **`ok`** |
| `safekeeper` | 303 | 32.8 | 16/16 | 34 | 5,319 | 2,716 | 145 | 65 | **0** | `true` | **`ok`** |
| `s3cas` | 101 | 33.7 | 16/16 | 34 | 28,147 | 14,414 | 581 | 65 | **0** | `true` | **`ok`** |
| `s3cas` | 202 | 34.4 | 16/16 | 34 | 32,110 | 16,644 | 379 | 65 | **0** | `true` | **`ok`** |
| `s3cas` | 303 | 35.1 | 16/16 | 34 | 32,379 | 16,617 | 609 | 65 | **0** | `true` | **`ok`** |

### Nemesis Action Coverage Verified in `succeeded_actions`

| Driver | Verified Succeeded Fault Actions Across Seeds `101, 202, 303` |
|---|---|
| `etcd-multiraft` | `kill-leader`, `kill-majority`, `kill-node`, `partition-halves`, `partition-majorities-ring`, `partition-one`, `pause-node`, `s3-fault` *(plus `heal` between every fault and at final cleanup)* |
| `safekeeper` | `kill-leader`, `kill-majority`, `kill-node`, `partition-halves`, `partition-majorities-ring`, `partition-one`, `pause-node`, `s3-fault` *(plus `heal` between every fault and at final cleanup)* |
| `s3cas` | `kill-leader`, `kill-majority`, `kill-node`, `partition-halves`, `partition-node-fallback`, `partition-one`, `pause-node`, `s3-fault` *(note: `partition-majorities-ring` cleanly falls back to `partition-node-fallback` because `s3cas` has no inter-node Raft link matrix; `heal` runs between every fault and at final cleanup)* |

## 10. Retrievable Evidence Archive & Jepsen EDN Inventory

- **Committed Machine-Readable Summary (in this repository):** All 42 bare-metal `B1`–`B6` per-repetition telemetry records, reconciled `B2` `cpu_sec_per_10k_writes` aggregates, and EDN digest metadata are committed alongside this report at **[`docs/benchmarks/phase0-consensus-shootout-summary.json`](./phase0-consensus-shootout-summary.json)**.
- **Permanent Original Archive (GitHub Release Asset — All 18 EDN Histories + 42 Raw JSON Scorecards):** To preserve byte-exact independent verification without bloating git history with ~50 MiB of raw event logs, the original **18 Jepsen EDN histories** (`9` from `B4`, `9` from `B6`; **472,741 total events**, **49.42 MiB** uncompressed), all **42 raw stage JSON scorecards**, and `preflight_receipts.txt` are published permanently at GitHub Release **[`phase0-consensus-shootout-2026-12-15`](https://github.com/tree-db/treedb-bench/releases/tag/phase0-consensus-shootout-2026-12-15)**:
  - **Direct Download (`6.4 MiB` `.tar.gz`):** [`phase0-consensus-shootout-edn-and-scorecards.tar.gz`](https://github.com/tree-db/treedb-bench/releases/download/phase0-consensus-shootout-2026-12-15/phase0-consensus-shootout-edn-and-scorecards.tar.gz)
  - **Archive SHA-256:** `54c1f226a3be46ad07f632f9850bf17142c83a5a0a5739055a407abf6ea4b0de`
  - **Verification vs. Rerun Distinction:** Download the release archive above and run `shasum -a 256` to verify every published EDN SHA-256 digest below. Independent offline Knossos verification against the extracted `.edn` files is delivered by companion Track `0A-3` (`tree-db/treedb-bench#17` / PR `#22`, pending merge to `main`, which adds the `jepsen-verify-edn` Makefile target and Clojure Knossos verifier; until Track `0A-3` merges, the recorded histories can be inspected directly as standard Jepsen EDN or checked via Porcupine by rerunning the benchmark harness). By contrast, the commands in Section 11 rerun the same seeded workload to produce **new, independently verifiable histories** — because `runB4MassFailover` (`clusterbench/cells.go:1048`) and `runB6JepsenNemesis` (`clusterbench/cells.go:1609`) run concurrent wall-clock workloads and serialize `time.Now().UnixNano()` (`clusterbench/jepsen_edn.go:35`), fresh reruns naturally have different timestamps, interleavings, operation counts, and SHA-256 digests than the archived run.

| Archived EDN File (in Release Tarball) | Size (MiB) | Total EDN Events | `:invoke` | `:ok` | `:fail` | Client `:info` | `:nemesis` Events | SHA-256 (prefix) |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `edn/b4_rep1/etcd-multiraft.b4.edn` | 1.30 | 12,347 | 6,173 | 6,141 | 0 | 32 | 1 | `a685333f261fe689` |
| `edn/b4_rep1/s3cas.b4.edn` | 4.89 | 46,833 | 23,416 | 23,416 | 0 | 0 | 1 | `84b122baca63ccec` |
| `edn/b4_rep1/safekeeper.b4.edn` | 1.25 | 11,825 | 5,912 | 5,880 | 0 | 32 | 1 | `fdd262006a4daa7b` |
| `edn/b4_rep2/etcd-multiraft.b4.edn` | 1.29 | 12,211 | 6,105 | 6,073 | 0 | 32 | 1 | `fb5f88c78c6d83eb` |
| `edn/b4_rep2/s3cas.b4.edn` | 4.87 | 46,671 | 23,335 | 23,321 | 0 | 14 | 1 | `1d25e790af8c8c33` |
| `edn/b4_rep2/safekeeper.b4.edn` | 1.25 | 11,817 | 5,908 | 5,876 | 0 | 32 | 1 | `dfa77c8ab60bda93` |
| `edn/b4_rep3/etcd-multiraft.b4.edn` | 1.35 | 12,795 | 6,397 | 6,365 | 0 | 32 | 1 | `4a9326a6f72c2210` |
| `edn/b4_rep3/s3cas.b4.edn` | 4.88 | 46,687 | 23,343 | 23,323 | 0 | 20 | 1 | `219c92e076dce183` |
| `edn/b4_rep3/safekeeper.b4.edn` | 1.24 | 11,757 | 5,878 | 5,846 | 0 | 32 | 1 | `d30e0e907389dfaa` |
| `edn/b6_seed101/etcd-multiraft.b6.edn` | 1.43 | 13,848 | 6,907 | 5,790 | 1,020 | 97 | 34 | `d129d032c4692b0d` |
| `edn/b6_seed101/s3cas.b6.edn` | 5.88 | 56,328 | 28,147 | 23,334 | 4,232 | 581 | 34 | `f8943a5d8bf40d86` |
| `edn/b6_seed101/safekeeper.b6.edn` | 1.25 | 12,092 | 6,029 | 5,049 | 858 | 122 | 34 | `ad0c4655937c507d` |
| `edn/b6_seed202/etcd-multiraft.b6.edn` | 1.38 | 13,310 | 6,638 | 5,557 | 994 | 87 | 34 | `4d8b0bdbb0b6a858` |
| `edn/b6_seed202/s3cas.b6.edn` | 6.73 | 64,254 | 32,110 | 26,941 | 4,790 | 379 | 34 | `a6a7343bac3b5fab` |
| `edn/b6_seed202/safekeeper.b6.edn` | 1.04 | 10,052 | 5,009 | 4,163 | 730 | 116 | 34 | `baf848617f04d324` |
| `edn/b6_seed303/etcd-multiraft.b6.edn` | 1.50 | 14,450 | 7,208 | 6,063 | 1,029 | 116 | 34 | `edaedbb2ba1db420` |
| `edn/b6_seed303/s3cas.b6.edn` | 6.79 | 64,792 | 32,379 | 26,780 | 4,990 | 609 | 34 | `e3903b2ca9107045` |
| `edn/b6_seed303/safekeeper.b6.edn` | 1.11 | 10,672 | 5,319 | 4,397 | 777 | 145 | 34 | `b9126325b610a230` |

## 11. Exact Reproduction Commands (`host111`)

Run each stage inside a separate leased `host111` exclusive compute hold (`ulimit -n 1024`, Go `1.26.0`, commit `997e880b51f2e9b4d6061728d360fc3ce58b1e76`):

### Build (`-trimpath`) & Preflight Receipts
```bash
export PATH=/home/mikers/go-sdk/bin:$PATH
go build -trimpath -o bin/treedb-cluster-bench ./cmd/treedb_cluster_bench
./bin/treedb-cluster-bench -list-drivers
```

### Stage 1 — `B1` Idle Multi-Tenant Density (`1, 100, 500, 2000` partitions × `30s`)
```bash
failed=0
for drv in etcd-multiraft safekeeper s3cas; do
  rm -rf /tmp/treedb-clusterbench-b1
  ./bin/treedb-cluster-bench -scale=full -cells=B1 -drivers="$drv" -duration=30s -fsync=true \
    -data-dir=/tmp/treedb-clusterbench-b1 \
    -out-json="/tmp/treedb-clusterbench-out/stage1_b1_${drv}.json" \
    -out-md="/tmp/treedb-clusterbench-out/stage1_b1_${drv}.md" || failed=1
  rm -rf /tmp/treedb-clusterbench-b1
done
test "$failed" -eq 0
```

### Stage 2 — `B2` (`3 × 30s`, `rtt=1.5ms`, `fsync=true`) & `B3` (`3 × 20s`, `s3cas` `4ms` & `40ms`)
```bash
failed=0
for r in 1 2 3; do
  for drv in etcd-multiraft safekeeper s3cas; do
    rm -rf /tmp/treedb-clusterbench-b2
    ./bin/treedb-cluster-bench -scale=full -cells=B2 -drivers="$drv" -duration=30s -rtt=1.5ms -fsync=true \
      -data-dir=/tmp/treedb-clusterbench-b2 \
      -out-json="/tmp/treedb-clusterbench-out/stage2_b2_rep${r}_${drv}.json" \
      -out-md="/tmp/treedb-clusterbench-out/stage2_b2_rep${r}_${drv}.md" || failed=1
    rm -rf /tmp/treedb-clusterbench-b2
  done
done

for r in 1 2 3; do
  rm -rf /tmp/treedb-clusterbench-b3
  ./bin/treedb-cluster-bench -scale=full -cells=B3 -drivers=s3cas -duration=20s -fsync=true \
    -data-dir=/tmp/treedb-clusterbench-b3 \
    -out-json="/tmp/treedb-clusterbench-out/stage2_b3_rep${r}.json" \
    -out-md="/tmp/treedb-clusterbench-out/stage2_b3_rep${r}.md" || failed=1
  rm -rf /tmp/treedb-clusterbench-b3
done
test "$failed" -eq 0
```

### Stage 3 — `B4` (`3 reps`, `500` leaders, seeds `101/202/303` + EDN) & `B5` (`3 reps`, `4,096` burst keys)
```bash
failed=0
seeds=(101 202 303)
for idx in 0 1 2; do
  r=$((idx + 1)); seed=${seeds[$idx]}
  mkdir -p "/tmp/treedb-clusterbench-edn/b4_rep${r}"
  for drv in etcd-multiraft safekeeper s3cas; do
    rm -rf /tmp/treedb-clusterbench-b4
    ./bin/treedb-cluster-bench -scale=full -cells=B4 -drivers="$drv" -fsync=true \
      -data-dir=/tmp/treedb-clusterbench-b4 -jepsen-seed="$seed" \
      -jepsen-edn="/tmp/treedb-clusterbench-edn/b4_rep${r}/" \
      -out-json="/tmp/treedb-clusterbench-out/stage3_b4_rep${r}_${drv}.json" \
      -out-md="/tmp/treedb-clusterbench-out/stage3_b4_rep${r}_${drv}.md" || failed=1
    rm -rf /tmp/treedb-clusterbench-b4
  done
done

for r in 1 2 3; do
  for drv in etcd-multiraft safekeeper s3cas; do
    rm -rf /tmp/treedb-clusterbench-b5
    ./bin/treedb-cluster-bench -scale=full -cells=B5 -drivers="$drv" -fsync=true \
      -data-dir=/tmp/treedb-clusterbench-b5 \
      -out-json="/tmp/treedb-clusterbench-out/stage3_b5_rep${r}_${drv}.json" \
      -out-md="/tmp/treedb-clusterbench-out/stage3_b5_rep${r}_${drv}.md" || failed=1
    rm -rf /tmp/treedb-clusterbench-b5
  done
done
test "$failed" -eq 0
```

### Stage 4 — `B6` Jepsen Nemesis Campaign (`3` seeds `101/202/303` × `3` drivers + EDN)
```bash
failed=0
for seed in 101 202 303; do
  mkdir -p "/tmp/treedb-clusterbench-edn/b6_seed${seed}"
  for drv in etcd-multiraft safekeeper s3cas; do
    rm -rf /tmp/treedb-clusterbench-b6
    ./bin/treedb-cluster-bench -scale=full -cells=B6 -drivers="$drv" -duration=60s -fsync=true \
      -data-dir=/tmp/treedb-clusterbench-b6 -jepsen-seed="$seed" \
      -jepsen-edn="/tmp/treedb-clusterbench-edn/b6_seed${seed}/" \
      -out-json="/tmp/treedb-clusterbench-out/stage4_b6_seed${seed}_${drv}.json" \
      -out-md="/tmp/treedb-clusterbench-out/stage4_b6_seed${seed}_${drv}.md" || failed=1
    rm -rf /tmp/treedb-clusterbench-b6
  done
done
test "$failed" -eq 0
```
