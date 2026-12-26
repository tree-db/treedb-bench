# M5 Bare-Metal 3-Region WAN Multi-Region Active-Active, `GLOBAL` `< 1 ms` Reads, `2+2+1` Zero-TreeDB Witness, WAN Priority Stream Isolation, S3/R2 DR Cutover, Jepsen `Elle` & `pprof` Scorecard (`#135`)

> **Status:** Complete bare-metal M5 multi-region WAN & DR benchmark suite (`-suite m5`), 5-run median execution on leased `host111` NVMe (`tree-db/treedb-distributed@362dec21c5ad`), 3-region Jepsen `Elle` strict-serializability nemesis soak (`rw-register` + `list-append`, full-region kill + asymmetric WAN partition), and full CPU / `alloc_space` / `mutex` / `block` `pprof` audit. **All 5 M5 North-Star Gates PASS (`5/5`).**
>
> - **Gate M5-G1 (`REGIONAL BY ROW` Active-Active Multi-Master Local Writes — 3-region WAN `80 ms` / `150 ms` / `170 ms` RTT, `fsync=true`, 5-run median): PASS** — `EnsureRegionPrefixSplits` (`6` splits) + `PlanGeoPinnedPlacement` + `PlanFollowTheWorkload` delivered **`4.65 ms` p50 / `5.44–5.76 ms` p99** local-RTT active-active writes in **ALL 3 regions simultaneously** (`us-east`, `eu-central`, `ap-northeast`) with **`0` cross-region Raft quorum hops** (vs `83.48 ms` `eu-central -> us-east` and `156.72 ms` `ap-northeast -> us-east` cross-region comparators — **`18.0×–33.7×` faster!**). Under `fsync=false, c=12`, aggregate active-active throughput reached **`2,459.8 ops/s`** (`4.86–4.87 ms` p50 / `5.56–5.88 ms` p99).
> - **Gate M5-G2 (`GLOBAL` Table `< 1.0 ms` Local Learner Reads — `us-east` primary + `eu-central` & `ap-northeast` non-voting Raft Learners + `SafeTime`, 5-run median): PASS** — Local `ReadBoundedStaleness` achieved **`0.001–0.002 ms` p50 / `0.008–0.039 ms` p99** across **ALL 3 regions** (`1.13M–2.02M ops/s`, **`25.6×` faster than `< 1.0 ms` target** and **`2,080×` faster than the `81.18 ms` WAN linearizable read comparator**) with **`0` WAN read RPCs**, verified even under hard transport-layer WAN isolation (`IsolatedRead=true`).
> - **Gate M5-G3 (`SURVIVE REGION` `2+2+1` Zero-TreeDB Witness + Full-Region Kill + Jepsen `Elle`, `fsync=true`, 5-run median): PASS** — The 3rd-region tie-breaker witness in `ap-northeast` opened **`0` TreeDB directories (`WitnessTreeDBDirs=0`, `WitnessOpenDBs=0`)** vs `4` full TreeDB compute nodes (`524,288 B` WAL-only vs `4,750,164 B` avg compute disk = **`89.0%` disk savings**). Under an active asymmetric WAN partition followed by **100% `us-east` primary region kill**, surviving `eu-central` (2) + `ap-northeast` WAL-only Witness (1) failed over cleanly via `Epoch 1 -> Epoch 2` `PromoteToPrimary` in **`4,680.3 ms`** with **`0` lost committed transactions**, **`0` Jepsen `Elle` anomalies** (`G0`, `G1a`, `G1b`, `G1c`, `G-single`, `G2`, `strict-1SR`), and a validated **`510`-line Jepsen `Elle` EDN history**.
> - **Gate M5-G4 (WAN Priority Stream Isolation Under `256 MiB` Snapshot Flood — `80 ms` RTT, `128 MiB/s` shared WAN pipe, `64` Raft groups, 5-run median): PASS** — Streaming **`256.00 MiB`** of `ClassBulk` `MsgSnap` frames at **`78.9 MiB/s`** through `transport/tcp` dual-lane WAN mux (`EnableWANLanes=true` + `BulkPacer` cap `80 MiB/s`) produced **`0` spurious elections**, **`0` control drops**, **`0` decode errors**, **`1.17 ms` p50 / `2.00 ms` p99** `ClassControl` jitter (vs **`60.47 ms` p99** on single-lane FIFO comparator = **`30.2×` lower tail jitter**), and **`+1.16%` OLTP write p99 delta** (`81.44 ms -> 82.38 ms`, strictly `< 10%`), with **`0.00 ms`** mutex contention in `MultiLanePeerPool` / `BulkPacer` (`1.69 ms` total Go runtime mutex delay).
> - **Gate M5-G5 (`< 10 s` `RPO=0 at T_safe` S3/R2 DR Cutover Across `64` Ranges — local TCP `S3Sim` `4 ms PUT / 2 ms GET`, 5-run median): PASS** — After total `us-east` quorum + S3 endpoint blackout (`FailAll503=true`), `dr.ExecuteDRRecover` over `objstore.FailoverBackend` recovered **`64/64` ranges** at `T_safe = min(ShippedClosedTimestamp)` in **`3,080.38 ms` (`3.080 s`, `3.25×` faster than `< 10.0 s` target)** with **`16` committed intents rolled forward**, **`2` pending intents stripped**, **`0` missing shipped-closed keys (`<= T_safe`)**, **`0` torn cross-shard transfers** (unshipped post-frontier asymmetric writes `> T_safe` cleanly stripped to preserve cross-range ACID consistency), **`0` leaked intents**, `100%` bank balance conservation, and HTTP `412` fencing on both the zombie `AsyncWALShipper` and zombie `ObjStoreMetadataStore`.

---

## 1. Audited Revisions, Binary Identity & Bare-Metal Environment

| Component | Exact Audited Revision / Binary Identity |
|---|---|
| `tree-db/treedb-bench` | Branch `feat/m5-bench-multiregion-wan-dr` off `023a29ab8708bccd3e9f6504798fb44d3bef84ea` (adds `-suite m5`, `clusterbench/m5_multiregion_wan.go`) |
| `tree-db/treedb-distributed` | `v0.0.0-20261225135543-362dec21c5ad` (`362dec21c5adbfb411ed9f4c2366d164720cbaf8`) |
| `treedb.dev` | `v0.1.25-0.20261225091448-417026ad8821` (`417026ad8821`) |
| Go toolchain | `go1.26.0 linux/amd64` (`compile version go1.26.0`, `CGO_ENABLED=0` pure Go) |
| Benchmark binary SHA-256 | `64f195cf542d845262ac0233eff351eaeb5848d20db04eb71085c05b9fdb64ee` (`/tmp/treedb-m5-bin`, built with `CGO_ENABLED=0 go build -trimpath`) |
| Execution host (`host111`) | AMD Ryzen 7 9700X (8c/16t), 29 GiB RAM (27.6 GiB avail), Samsung SSD 990 EVO 2TB NVMe (`1.4 TiB` free, `19%` used, `2.1 GiB` trimmed via `sudo -n fstrim -v /` pre-run) |
| Execution window | `2026-12-25T17:16Z–17:23Z` (bounded exclusive `bench` compute lease `clease_4cdf817b49e1742d`, held 7m16s, released cleanly) |

### Honest Methodology Disclosures

1. **WAN Latency Injection:** All 3-region WAN RTTs (`us-east <-> eu-central = 80 ms`, `us-east <-> ap-northeast = 150 ms`, `eu-central <-> ap-northeast = 170 ms`, intra-region loopback `0 ms`) are emulated on a single bare-metal Linux host (`host111`) via per-directed-link FIFO propagation delay (`m5WANTransport` in `M5-G1`/`M5-G2`/`M5-G3`) and a real shared-bandwidth loopback TCP bottleneck proxy (`m5WANLinkProxy` at `128 MiB/s` / `~1 Gbps` + `80 ms` RTT in `M5-G4`).
2. **Local `S3Sim` Object Store:** `M5-G5` runs against two real local TCP HTTP/1.1 conditional-CAS `S3Sim` servers (`primaryS3` + `drS3`, configured at `4.0 ms` PUT / `2.0 ms` GET latency) via `treedb.dev/objstore.NewHTTPBackend` — explicitly **NOT** live AWS S3 or Cloudflare R2 over public WAN.
3. **Single-NVMe Multi-Region Contention Disclosure (`M5-G1`):** Because all 3 simulated regions share one physical DRAM-less TLC NVMe (`host111`) when `fsync=true`, default `M5-G1` (`cfg.Concurrency == 0 && cfg.FSync`) runs `1` active writer per region (`3` concurrent regional Raft quorums simultaneously) to measure true local-RTT `fsync=true` latency (`4.65 ms` p50) without artificial 12-deep single-SSD queue buildup; we also report both `fsync=false, c=12` (`2,459.8 ops/s`, `4.86 ms` p50) and the `fsync=true, c=12` single-NVMe saturation diagnostic (`21.34 ms` p50) below.

---

## 2. M5 North-Star Gate Scorecard (`host111` Bare-Metal, 5-Run Median)

| Gate | North-Star Target | Configuration (5-Run Median, `full`, `fsync=true`) | Measured Result | Verdict |
|---|---|---|---|---|
| **M5-G1 (`REGIONAL BY ROW`)** | `< 5.0 ms` p50 (`< 12 ms` p99) active-active local writes in ALL 3 regions, `0` cross-region Raft hops | 3 regions × 3-node Raft quorums, `1,000` writes/region, `80/150/170 ms` WAN matrix | `us-east` **`4.65 / 5.51 ms`**, `eu-central` **`4.65 / 5.76 ms`**, `ap-northeast` **`4.65 / 5.44 ms`**, **`0`** cross-region hops (vs `83.48 / 156.72 ms` cross-region); `6` splits + follow-workload `true` | **PASS** |
| **M5-G2 (`GLOBAL` Reads)** | `< 1.0 ms` p99 local reads in ALL 3 regions via Learners + `SafeTime`, `0` WAN read RPCs | 3 `us-east` voters + `eu-central` & `ap-northeast` non-voting Learners, `5,000` reads/region | `us-east` **`0.008 ms`**, `eu-central` **`0.029 ms`**, `ap-northeast` **`0.039 ms`** p99 (`1.13M–2.02M ops/s`), **`0` WAN read RPCs**, isolated read `true` (vs `81.18 ms` WAN linearizable) | **PASS** |
| **M5-G3 (`2+2+1` Witness + `Elle`)** | `0` TreeDB dirs on 3rd-region witness, survive 100% Region A kill, `0` lost txns, `0` `Elle` anomalies | `2 us-east + 2 eu-central + 1 ap-northeast` WAL-only witness, `248` committed `Elle` txns + asym partition + full `us-east` kill | **`WitnessTreeDBDirs=0`**, **`89.0%` disk savings** (`512 KiB` vs `4.53 MiB`), failover **`4,680.3 ms`**, **`0` lost txns**, **`0` `Elle` anomalies** (`510`-line EDN) | **PASS** |
| **M5-G4 (WAN Mux Isolation)** | `256 MiB` bulk flood: `0` spurious elections, `0` control drops, `< 10%` OLTP write p99 delta | `80 ms` RTT, `128 MiB/s` shared WAN proxy, `80 MiB/s` `BulkPacer`, `64` Raft groups, `256 MiB` `MsgSnap` | `256.00 MiB` @ `78.9 MiB/s`, **`0` spurious elections**, **`0` ctrl drops**, ctrl jitter **`2.00 ms` p99** (vs `60.47 ms` FIFO), OLTP p99 **`+1.16%`** (`81.44 -> 82.38 ms`) | **PASS** |
| **M5-G5 (`< 10 s` `RPO=0 at T_safe` DR)** | `< 10 s` RTO across `64` ranges on total quorum + primary S3 kill, `RPO=0 at T_safe`, zombie fenced | `64` ranges (`256` bank accts) on local `S3Sim` (`4/2 ms`), `FailAll503` primary blackout + `ExecuteDRRecover` | **`3,080.38 ms` (`3.080 s`) RTO**, `64/64` ranges, **`16` intents rolled forward / `2` stripped**, **`0` missing / `0` torn / `0` leaked**, zombie HTTP `412` fenced (`true/true`) | **PASS** |

---

## 3. Detailed Per-Gate Results

### 3.1 Gate M5-G1: `REGIONAL BY ROW` Active-Active Multi-Master Local Writes

`gateway.ApplyLocalityDDL("ALTER TABLE orders SET LOCALITY REGIONAL BY ROW AS region_code")` + `rangedir.EnsureRegionPrefixSplits` (`6` splits creating `orders/ap-northeast/`, `orders/eu-central/`, `orders/us-east/`) + `controlplane.PlanGeoPinnedPlacement` + `controlplane.PlanFollowTheWorkload` (`true`):

| Mode / Concurrency | `us-east` p50 / p99 (ms) | `eu-central` p50 / p99 (ms) | `ap-northeast` p50 / p99 (ms) | Aggregate Ops/s | Cross-Region Raft Hops | Cross-Region Comparator (`eu->us` / `ap->us` p50) |
|---|---:|---:|---:|---:|---:|---:|
| **`fsync=true`, 5-run median (`c=3`, 1 writer/region)** | **`4.65 / 5.51`** | **`4.65 / 5.76`** | **`4.65 / 5.44`** | `640.6` | **`0`** | `83.48 ms` / `156.72 ms` |
| **`fsync=false`, 1-run (`c=12`, 4 writers/region)** | **`4.86 / 5.56`** | **`4.87 / 5.60`** | **`4.86 / 5.88`** | **`2,459.8`** | **`0`** | `82.48 ms` / `155.49 ms` |
| *Diagnostic:* `fsync=true`, `c=12` (12 writers on 1 shared NVMe) | `21.40 / 30.45` | `21.34 / 30.74` | `21.30 / 30.58` | `556.7` | `0` | `83.30 ms` / `156.57 ms` |

### 3.2 Gate M5-G2: `GLOBAL` Table `< 1.0 ms` Local Learner Reads (`5,000` Verified Reads/Region, 5-Run Median)

| Region | Member Role | WAN RTT from Primary | Verified Reads | Throughput (ops/s) | p50 (ms) | p99 (ms) | WAN Read RPCs | Transport-Isolated Read |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `us-east` | Primary Voter | `0 ms` | `5,000` | `2,021,701.8` | `0.001` | **`0.008`** | **`0`** | `true` |
| `eu-central` | Non-Voting Learner | `80 ms` | `5,000` | `1,153,223.5` | `0.002` | **`0.029`** | **`0`** | `true` |
| `ap-northeast` | Non-Voting Learner | `150 ms` | `5,000` | `1,125,742.3` | `0.002` | **`0.039`** | **`0`** | `true` |
| *Comparator:* `eu-central` `ReadLinearizable` | WAN Round-Trip | `80 ms` | `4` | — | `81.18` | — | `4` | — |

### 3.3 Gate M5-G3: `SURVIVE REGION` `2+2+1` Zero-TreeDB Witness + Full-Region Kill + Jepsen `Elle`

| Metric (5-Run Median, `full`, `fsync=true`) | Measured Value |
|---|---|
| Voter distribution (`SolvePlacementPolicy` + `ValidatePlacementPlan`) | `2 (us-east) + 2 (eu-central) + 1 WAL-only Witness (ap-northeast)` |
| Witness TreeDB directories / open `*treedb.DB` handles | **`0` dirs / `0` open DBs** (vs `4` Compute DBs) |
| Witness disk footprint vs average compute node disk footprint | **`524,288 B` (`512 KiB`)** vs **`4,750,164 B` (`4.53 MiB`)** = **`89.0%` disk savings** |
| Full-region kill (`us-east` nodes 1 & 2 killed) failover (`us-east -> eu-central`) | **`4,680.3 ms`** (`Epoch 1 -> Epoch 2` `PromoteToPrimary`, `Survived=true`) |
| Committed transactions (Pre-Kill / Post-Kill / Lost) | `80` / `168` / **`0` lost** |
| Jepsen `Elle` Strict-1SR Audit (`rw-register` + `list-append` + `FinalAudit`) | `248` committed, `4` ambiguous (`:info`, process retired), `4` nemesis events during workload, **`0` anomalies**, `510`-line validated EDN |

### 3.4 Gate M5-G4: WAN Priority Stream Isolation Under `256 MiB` Snapshot Flood (5-Run Median)

| Metric (`80 ms` RTT, `128 MiB/s` Shared Pipe, `80 MiB/s` `BulkPacer`, `64` Raft Groups) | Dual-Lane WAN Mux (`EnableWANLanes=true`) | Single-Lane FIFO Comparator (`EnableWANLanes=false`) |
|---|---:|---:|
| `ClassBulk` snapshot volume & throughput | **`256.00 MiB` @ `78.9 MiB/s`** (`BulkPacedBytes=268,619,649`) | `8.00 MiB` diagnostic burst |
| `ClassControl` heartbeats received / dropped / spurious elections | `20,544` / **`0`** / **`0`** | — |
| `ClassControl` queueing jitter (`p50 / p99`) | **`1.17 ms / 2.00 ms`** | **`60.47 ms` p99** (`30.2×` worse HoL blocking) |
| `ClassOLTP` write latency (`Baseline -> Concurrent Flood`) | `81.28 / 81.44 ms` -> **`81.26 / 82.38 ms`** (**`+1.16%` p99 delta**) | — |
| `DecodeErrors` / `BulkCongestionEvents` | `0` / `0` | — |

### 3.5 Gate M5-G5: `< 10 s` `RPO=0 at T_safe` S3/R2 DR Cutover Across `64` Ranges (5-Run Median, Local `S3Sim`)

*Scope note:* Asynchronous S3/R2 WAL shipping guarantees **`RPO=0 at T_safe = min(ShippedClosedTimestamp)`** — 100% of acknowledged shipped-closed commits `<= T_safe` are recovered with zero cross-shard loss, while unshipped post-frontier asymmetric writes `> T_safe` (injected on `r000` after `T_safe`) are cleanly stripped to preserve global ACID consistency.

| Metric (`64` Ranges, `256` Accounts, Local TCP `S3Sim` `4.0 ms PUT / 2.0 ms GET`) | Measured Value |
|---|---|
| DR Cutover Wall-Clock RTO (`dr.ExecuteDRRecover`) | **`3,080.38 ms` (`3.080 s`, target `< 10.0 s`)** |
| Ranges Recovered / WAL Segments Replayed | **`64 / 64`** / `64` segments |
| Cross-Shard Intent Resolution at `T_safe = min(ShippedClosedTimestamp)` | **`16` committed intents rolled forward**, **`2` pending intents stripped** |
| Data Integrity (`MissingKeys` / `TornTxns` / `LeakedIntents` / `BankBalanceConserved`) | **`0` / `0` / `0` / `true`** (`RPOZeroVerified=true`) |
| `objstore.FailoverBackend` Circuit Trips / Fallback Reads | `1` / `256` |
| Zombie Primary Fencing (HTTP `412` on `AsyncWALShipper` & `ObjStoreMetadataStore`) | **`true` / `true`** (`FencedGen=1 -> PromotedGen=2`) |

---

## 4. `pprof` Audit & Outer-Lock Concurrency Findings

Diagnostic profiles (`cpu.pprof`, `alloc_space.pprof`, `mutex.pprof`, `block.pprof`) were captured in a **separate pass** (keeping uninstrumented 5-run median acceptance metrics uncontaminated) across all 5 full-scale cells on `host111` (`CGO_ENABLED=0` binary SHA-256 `64f195cf542d8452...`):

| Cell & Wall Time | `cpu.pprof` Top Cum Symbols | `alloc_space.pprof` Total & Top Cum | `mutex.pprof` Total Delay & Top Holder |
|---|---|---|---|
| **M5-G1 (`9.36 s`)** | `750 ms` (`8.0%`): `safekeeper.(*skWorker).run` `340 ms` (`45.3%`), `flushDirty` `180 ms` (`24.0%`), `PartitionHost.Propose` `170 ms` (`22.7%`) | `147.75 MB`: `safekeeper.(*skWorker).run` `48.53 MB` (`32.9%`) | **`19.18 ms`** total (`16.14 ms` teardown checkpoint) — near-zero active lock contention |
| **M5-G2 (`2.41 s`)** | `160 ms` (`6.6%`): `caching.(*DB).Get` `70 ms` (`43.8%`), `PartitionHost.readBoundedStaleness` `60 ms` (`37.5%`) — zero WAN/Raft CPU on read path | `44.77 MB` across `15,000` verified local reads | **`13.76 ms`** total (`11.48 ms` teardown `CloseLocalOnly`, **`< 2.3 ms`** during reads) |
| **M5-G3 (`8.86 s`)** | `310 ms` (`3.5%`): `safekeeper.(*skWorker).run` `90 ms` (`29.0%`), `flushDirty` `70 ms` (`22.6%`) | `63.46 MB` (`17.90 MB` in `CloseLocalOnly` teardown) | `3.91 s` total (`3.90 s` in `PartitionHost.Propose` `RUnlock` draining during `us-east` kill) |
| **M5-G4 (`5.63 s`)** | `520 ms` (`9.2%`): kernel `syscall.Syscall` / `net.(*conn).Write` `180 ms` (`34.6%`) shipping `256 MiB` | `889.04 MB`: **`TCPTransport.sendScoped` `321.05 MB` (`36.1%`)** marshaling `256 MiB` `MsgSnap` frames | **`1.69 ms`** total (`1.63 ms` Go runtime GC, **`0.00 ms` in `MultiLanePeerPool` / `BulkPacer`**) |
| **M5-G5 (`10.51 s`)** | `2.89 s` (`27.5%`): `linux.Syscall6` `790 ms` (`27.3%`), `treedb.Open` `780 ms` (`27.0%`) across `64` ranges | `3.07 GB`: `StageIncrementalSnapshot` `1.43 GB` (`46.5%`), `leafPageReadCache.ensureTable` `1.15 GB` (`37.5%`) | **`15.13 s`** total: **`dr.(*AsyncWALShipper).MirrorRangeSnapshot` `12.64 s` (`83.5%`)** holding `flushMu` across network copy |

### Ranked Optimization Targets Identified for Follow-Up in `tree-db/treedb-distributed`

1. **P1 (`dr/async_wal_shipper.go` — `12.64 s` / `83.5%` mutex delay in M5-G5 setup):** `AsyncWALShipper.MirrorRangeSnapshot` holds `s.flushMu.Lock()` across the entire `objstore.MirrorSnapshot` cross-bucket network copy, serializing concurrent callers mirroring disjoint ranges (`r000..r063`). Snapshotting per-range metadata under `flushMu`, executing `objstore.MirrorSnapshot` unlocked, and re-acquiring `flushMu` only to CAS-update the per-range manifest ETag will unlock linear multi-range snapshot mirroring concurrency.
2. **P1 (`transport/tcp/wan_mux.go` — `321.05 MB` / `36.1%` allocs in M5-G4 `256 MiB` flood):** Pool per-frame protobuf marshal buffers in `TCPTransport.sendScoped` / `sendScopedWAN` to cut GC churn during sustained `ClassBulk` snapshot streaming.
3. **Zero outer-lock serialization verified in `MultiLanePeerPool` & `BulkPacer`:** `M5-G4` recorded **`0.00 ms`** mutex contention inside `transport/tcp` during `256 MiB` concurrent bulk streaming + `64` Raft groups, confirming M5-3's dual-lane WAN mux is lock-free on the hot path.

---

## 5. Exact Reproducible CLI Commands

```sh
# Build pure-Go benchmark binary
GOWORK=off CGO_ENABLED=0 go build -trimpath -o /tmp/m5bench ./cmd/treedb_cluster_bench

# Full 5-run median M5 scorecard (all 5 gates, fsync=true, with Jepsen Elle EDN export)
/tmp/m5bench -suite=m5 -scale=full -fsync=true -m5-repeats=5 \
  -m5-elle-edn=/tmp/m5-g3-elle.edn \
  -out-json=/tmp/m5-scorecard.json \
  -out-md=/tmp/m5-scorecard.md

# Separate diagnostic pprof capture per cell (never mixed with acceptance medians)
for cell in M5-G1 M5-G2 M5-G3 M5-G4 M5-G5; do
  /tmp/m5bench -suite=m5 -cells=$cell -scale=full -fsync=true -m5-repeats=1 \
    -pprof-dir=/tmp/pprof-$cell
done

# Gate M5-G1 high-concurrency WAL-buffered throughput companion run
/tmp/m5bench -suite=m5 -cells=M5-G1 -scale=full -fsync=false -m5-concurrency=12 -m5-regional-writes=1000
```

---

## 6. Post-M5 `pprof` Optimization Sprint Re-Validation (`treedb-distributed@9940d458`, `treedb.dev v0.1.25`)

- **Audited revision:** `tree-db/treedb-distributed@9940d45824f7c1d18b23c1b086e2c302cb0c6a83` (`PR #208` unlocked `AsyncWALShipper.MirrorRangeSnapshot` immutable blob transfers under per-range `mirrorMu`, committing final pointer CAS + range DR manifest atomically under `flushMu`), `go1.26.0 linux/amd64`, `CGO_ENABLED=0`.
- **Binary SHA-256:** `f8335c5c43229587dc1c5aab59e6344c9efe0b681887b4395b92161c3677136a` (executed on exclusive leased `host111` `clease_bbb68dead2b3ccff` on `2026-12-26T08:58Z–08:59Z`, `14 GiB` trimmed pre-run).

| Cell / Metric (`host111` NVMe, `fsync=true`, `64` ranges) | Baseline (`362dec21`) | Post-Sprint (`9940d458`) | Delta / Outcome |
|---|---|---|---|
| **M5-G5** `MirrorRangeSnapshot` `flushMu` wait (`mutex.pprof`) | `12.64 s` (`83.5%` of `15.13 s` total) | **`3.18 s` (`57.9%` of `5.50 s` total)** | **`-74.8%` (`3.97×` lower) `MirrorRangeSnapshot` mutex wait; `-63.6%` (`2.75×` lower) total `M5-G5` mutex wait** |
| **M5-G5** 64-range DR cutover RTO (`5`-run median, local `S3Sim`) | `3,080.38 ms` (`3.080 s`) | **`3,071.71 ms` (`3.072 s`, `PASS`)** | `64/64` ranges recovered, `64` WAL segments replayed, `16` intents rolled forward, `2` stripped, `RPO = 0` at `T_safe`, HTTP `412` zombie fencing verified |
