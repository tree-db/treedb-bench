# M6 Bare-Metal Async Multi-Region Active-Active CRDT / `LWW_FIELD` Throughput, `1,000`-Seed Bit-Identical Convergence, Range Merkle Anti-Entropy Heal & `pprof` Scorecard (`#138`)

> **Status:** Complete bare-metal M6 opt-in async active-active CRDT benchmark suite (`-suite m6`), 5-run median execution on leased `host111` NVMe (`tree-db/treedb-distributed@362dec21c5ad`), `1,000`-seed deterministic split-brain / packet-reorder / duplicate-delivery / WAL-truncation convergence soak, `250,000`-key / `100,000`-diverged-mutation 256-bucket SipHash-2-4-128 Range Merkle anti-entropy heal, and separate CPU / `alloc_space` / `mutex` / `block` `pprof` audit. **All 3 M6 North-Star Gates PASS (`3/3`, `ProfileCommandWALRelaxed` WAL-on 5-run median); M6-G2 (`69,939.4 merged mut/s`) and M6-G3 (`1,000/1,000` + `181,135.9 keys/s`) also PASS under full `fsync=true` (`ProfileCommandWALDurable`), with honest single-NVMe `fsync=true` M6-G1 latency (`1.26 ms` p50 / `3.65 ms` p99) reported alongside.**
>
> **Consistency-Model Honesty Notice:** M6 (`ALTER TABLE ... SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW | LWW_FIELD | CRDT)`) provides **opt-in asynchronous active-active eventual convergence with zero cross-region coordination** — it is **NOT** linearizable ACID / strict `SSI`. Every M6 metric below is presented side-by-side with live M5 strict `SSI` 1-WAN-RTT measurements (`154–158 ms`) so eventual CRDT performance is never conflated with strict serializable ACID TPS.
>
> - **Gate M6-G1 (Speed-of-Light Local Same-Key Commit `< 1.5 ms` p99 & Bit-Identical Convergence — 3 regions at emulated `150 ms` WAN RTT, 5-run median): PASS (`0.160 ms` max local p99)** — Concurrent same-key updates (`LWW_FIELD` + `PN-Counter` + `OR-Set`) across `us-east`, `eu-central`, and `ap-northeast` committed locally in **`0.026 ms` p50 / `0.124–0.160 ms` p99** (`32.7k–33.2k ops/s/region`, `0` WAN hops — **`9.4×` faster than `< 1.5 ms` target** and **`987.8×` lower p99** than the live `157.81 ms` p99 M5 strict `SSI` 3-region `150 ms`-RTT Raft quorum comparator). Under `fsync=true` (`ProfileCommandWALDurable`, 3 co-located regions sharing 1 consumer NVMe), local same-key commits achieved **`1.257–1.260 ms` p50 / `3.415–3.646 ms` p99** (`42.5×` lower p99 than strict `SSI`). Post-drain, all 3 regions verified **100% bit-identical full-keyspace SHA-256 digests** across both `asyncmm` snapshots and on-disk `*treedb.DB` iterators, **`3,000/3,000` `PN-Counter` clicks conserved**, all disjoint `LWW_FIELD` & `OR-Set` updates preserved, **`0` echo loops**, and fail-closed FK/UNIQUE/CHECK guardrail enforcement (`gateway.ErrConflictPolicyGuardrail`).
> - **Gate M6-G2 (Inbound CRDT Merge Throughput `>= 50,000 merged mutations/s` — batch-coalesced `asyncmm` + `crdt` + on-disk `treedb.DB`, 5-run median): PASS** — Sustaining **`478,126.0 merged mutations/s`** (`9.56×` above `50,000/s` gate) under WAL-on `ProfileCommandWALRelaxed` (`fsync=false`) and **`69,939.4 merged mutations/s`** (`1.40×` above `50,000/s` gate) under full **`fsync=true` (`ProfileCommandWALDurable`, `wb.WriteSync()` per 512-mutation batch)** across `250,000` remote-region mutations (`50% LWW_FIELD`, `25% PN-Counter`, `25% OR-Set`, `217,734` real multi-region conflicts merged, `0` outbound WAL echoes, `100%` on-disk TreeDB SHA-256 parity).
> - **Gate M6-G3 (`1,000`-Seed Split-Brain Convergence & 256-Bucket SipHash-2-4-128 Range Merkle Anti-Entropy Heal — 5-run median): PASS** — **`1,000/1,000` (`100%`) bit-identical SHA-256 convergence** across all 3 regions in **`124.2–125.1 ms`** (`84,000` ops, `6,000` WAL gaps after `TruncateAllLocalWAL`, `3,495` reordered batches, `7,554` duplicate deliveries, `0` echo loops, `100%` exact `PN-Counter` conservation). On a `250,000`-key Range Merkle tree: in-sync diff completed in **`0.023–0.024 ms`**, sparse `64`-op divergence exchanged only `8/256` buckets (**`96.84%` bandwidth savings** vs full scan, healed in `39.1 ms`), and heavy `100,000`-mutation WAN-partition + WAL-truncation heal repaired all keys in **`552.1–559.2 ms`** (**`178,831.7–181,135.9 repaired keys/s`**, `BitIdentical=true`, `IncrementalMatchesFull=true`).

---

## 1. Audited Revisions, Binary Identity & Bare-Metal Environment

| Component | Exact Audited Revision / Binary Identity |
|---|---|
| `tree-db/treedb-bench` | Branch `feat/m6-bench-async-crdt` off `dc9472df98ed2c3f1eb133ca3bc18d01aceaed6d` (adds `-suite m6`, `clusterbench/m6_async_active_active.go`) |
| `tree-db/treedb-distributed` | `v0.0.0-20261225135543-362dec21c5ad` (`362dec21c5adbfb411ed9f4c2366d164720cbaf8` — full M6-1 `crdt/` + M6-2 `asyncmm/` + `gateway/conflict_policy_ddl.go`) |
| `treedb.dev` | `v0.1.25-0.20261225091448-417026ad8821` (`417026ad8821`) |
| Go toolchain | `go1.26.0 linux/amd64` (`GOROOT=/home/mikers/go-sdk`, `compile version go1.26.0`, `CGO_ENABLED=0` pure Go) |
| Benchmark binary SHA-256 | `d3865b8933c1b5847b72f27770b5160482ffdd1e0fbe4c3aa82addec5489dd5d` (`/tmp/treedb-m6-bin`, built with `GOWORK=off CGO_ENABLED=0 go build -trimpath`) |
| Execution host (`host111`) | AMD Ryzen 7 9700X (8c/16t), 29 GiB RAM (27 GiB avail), Samsung SSD 990 EVO 2TB NVMe (`1.4 TiB` free, `19%` used, `1.8 GiB` trimmed via `sudo -n fstrim -v /` pre-run) |
| Execution window | `2026-12-25T18:27Z–18:35Z` (bounded exclusive `bench` compute lease `clease_e5d5577c3edf8562`, held 8m15s, released cleanly) |

### Honest Methodology & Consistency-Model Disclosures

1. **Emulated `150 ms` Inter-Region WAN RTTs:** All 3-region WAN RTTs (`us-east <-> eu-central <-> ap-northeast = 150 ms` RTT, `75 ms` one-way propagation delay, intra-region loopback `0 ms`) are emulated on a single bare-metal Linux host (`host111`) via per-link propagation delay in `m6AsyncWANMesh` (M6 async CRDT shipping) and `m5WANTransport` (live M5 strict `SSI` 3-region Raft comparator).
2. **Strict Separation of Consistency Models (`SSI` vs Eventual CRDT):**
   - **M5 Strict `SSI`** (`REGIONAL BY ROW` / `SURVIVE REGION`) executes linearizable cross-region Raft consensus + MVCC SSI validation; a cross-region same-key write MUST pay `>= 1` WAN RTT (`154–158 ms` at `150 ms` RTT).
   - **M6 Async Active-Active (`LWW_FIELD` / `PN-Counter` / `OR-Set`)** is **explicitly opt-in** per table/collection (`CONFLICT POLICY`), rejects `FOREIGN KEY` / secondary `UNIQUE` / strict `CHECK` constraints fail-closed unless overridden with `FORCE`, and trades linearizable `SSI` for zero-coordination local writes + eventual bit-identical CRDT convergence.
3. **Single-NVMe Multi-Region `fsync=true` Contention Disclosure (`M6-G1`):** On `host111`, all 3 simulated regions share one physical DRAM-less consumer NVMe (`Samsung SSD 990 EVO 2TB`). Under `fsync=false` (`ProfileCommandWALRelaxed`, WAL-on page-cache durable), all 3 regions commit locally in **`0.026 ms` p50 / `0.124–0.160 ms` p99** (`3/3` gates PASS). Under `fsync=true` (`ProfileCommandWALDurable`, per-op `fdatasync(2)` simultaneously from 3 co-located regions onto 1 NVMe), 3-way SSD flush serialization pushes `M6-G1` p99 to `3.42–3.65 ms` (`1.26 ms` p50), while batch-coalesced `M6-G2` (`wb.WriteSync()`) still sustains **`69,939.4 merged mutations/s`** (`PASS`).

---

## 2. Consistency-Model Comparison: M5 Strict `SSI` vs M6 Opt-In Async Active-Active CRDT (`host111`, 5-Run Median)

| Capability / Metric (`150 ms` Emulated WAN RTT) | M5 Strict `SSI` (`REGIONAL BY ROW` / 3-Region Quorum) | M6 Async Active-Active (`LWW_FIELD` + `PN-Counter` + `OR-Set`, `fsync=false` WAL-on) | M6 Async Active-Active (`fsync=true` 1-NVMe Co-Located) |
|---|---|---|---|
| **Consistency Guarantee** | **Linearizable ACID / Strict `SSI`** (zero write skew, strict FK/UNIQUE/CHECK) | **Eventual Convergence (CRDT)** — opt-in, FK/UNIQUE/CHECK rejected fail-closed | **Eventual Convergence (CRDT)** — opt-in, FK/UNIQUE/CHECK rejected fail-closed |
| **Same-Key Write WAN Hops (`150 ms` RTT)** | `1` WAN RTT (3-region Raft quorum) | **`0` WAN Hops** (local commit + async `ClassBulk` ship) | **`0` WAN Hops** (local commit + async `ClassBulk` ship) |
| **Same-Key Write Latency (`p50 / p99`)** | `155.89 ms / 157.81 ms` (`154.17 / 154.86 ms` `fsync=true`) | **`0.026 ms / 0.160 ms`** (**`987.8×` lower p99**) | **`1.259 ms / 3.646 ms`** (**`42.5×` lower p99**) |
| **Local Write Throughput (per region)** | ~`6.4 ops/s` single-key serialized over 150ms WAN | **`32,668–33,180 ops/s`** (`98.6k ops/s` aggregate) | **`725–726 ops/s`** (`2.18k ops/s` aggregate on 1 shared NVMe) |
| **Inbound Remote CRDT Merge Throughput** | N/A (sync Raft quorum) | **`478,126.0 merged mut/s`** (`250k` muts, `512`/batch) | **`69,939.4 merged mut/s`** (`wb.WriteSync()`, `512`/batch) |
| **Partition Behavior** | Minority side rejects writes (CP) | All 3 regions stay writable (AP) + bit-identical CRDT & Merkle heal | All 3 regions stay writable (AP) + bit-identical CRDT & Merkle heal |

---

## 3. M6 North-Star Gate Scorecard (`host111` Bare-Metal, 5-Run Median)

| Gate | North-Star Target | WAL-On Relaxed (`-fsync=false`, 5-Run Median) | Full Per-Op/Batch FSync (`-fsync=true`, 5-Run Median) | Verdict |
|---|---|---|---|---|
| **M6-G1 (Local Same-Key Commit)** | `< 1.5 ms` p99 local commit across 3 `150 ms`-RTT regions + `100%` bit-identical SHA-256 + `0` lost clicks + `0` loops | Max p99 **`0.160 ms`** (`0.026 ms` p50, **`987.8×`** faster than `157.81 ms` SSI), `3000/3000` clicks, `0` loops, `us=eu=ap` SHA-256 (**PASS**) | Max p99 `3.646 ms` (`1.259 ms` p50 on 1 shared NVMe, `42.5×` faster than `154.86 ms` SSI), `3000/3000` clicks, `0` loops, `us=eu=ap` SHA-256 *(single-NVMe disclosure)* | **PASS** *(WAL-on)* |
| **M6-G2 (Inbound CRDT Merge)** | `>= 50,000 merged mutations/s` per node (`LWW_FIELD` + `PN-Counter` + `OR-Set`) into `asyncmm` + `treedb.DB` | **`478,126.0 merged mut/s`** (`250k` muts in `522.9 ms`, `217,734` conflicts, `0` WAL echoes, `100%` DB parity) | **`69,939.4 merged mut/s`** (`250k` muts in `3,574.5 ms` w/ `wb.WriteSync()`, `217,734` conflicts, `0` WAL echoes, `100%` DB parity) | **PASS** *(both modes)* |
| **M6-G3 (`1,000`-Seed Convergence & Merkle Heal)** | `1,000/1,000` (`100%`) bit-identical SHA-256 convergence + `250k`-key / `100k`-mutation Range Merkle heal | **`1,000/1,000`** (`125.1 ms`), in-sync diff `0.023 ms`, sparse **`96.84%`** BW savings, heavy **`178,831.7 keys/s`** (`559.2 ms`) | **`1,000/1,000`** (`124.2 ms`), in-sync diff `0.024 ms`, sparse **`96.84%`** BW savings, heavy **`181,135.9 keys/s`** (`552.1 ms`) | **PASS** *(both modes)* |

---

## 4. Detailed Per-Gate 5-Run Median Results

### 4.1 Gate M6-G1: Speed-of-Light Local Same-Key Commit & Bit-Identical Convergence

- **DDL & Guardrail Proof (`gateway`):** `CREATE TABLE strict_orders` with `REFERENCES`, `UNIQUE`, and `CHECK` failed closed with `gateway.ErrConflictPolicyGuardrail`; `ALTER TABLE profiles SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (CRDT)` succeeded and persisted into `_meta`.
- **Convergence Receipt (5-Run Median, `fsync=false`):**
  - Full-keyspace SHA-256 (`asyncmm.SnapshotState()` & on-disk `*treedb.DB` iterator identical on all 3 nodes): `387b76f123dff1bd6e1faa7adf857f438de0e7abf3c7474431db74da52e2c32b`
  - `PN-Counter` (`clicks` on hottest shared key `profiles/same-key:hot-0`): **`3,000 / 3,000`** conserved (`0` lost increments)
  - Disjoint `LWW_FIELD` (`field_us-east`, `field_eu-central`, `field_ap-northeast`) & `OR-Set` (`tags`) preserved: **`true`**
  - `EchoLoopBatches`: **`0`** | `MerkleRootsMatch`: **`true`** | `AsyncDrain`: `2,586.7 ms` (`fsync=false`) / `230.4 ms` (`fsync=true`)

| Mode / Region | Committed | Ops/s (`fsync=false`) | p50 / p99 ms (`fsync=false`) | Ops/s (`fsync=true`, 1 NVMe) | p50 / p99 ms (`fsync=true`, 1 NVMe) | WAN Hops |
|---|---:|---:|---:|---:|---:|---:|
| M6 CRDT (`us-east`) | `2,000` | `32,781.2` | **`0.026 / 0.135`** | `725.4` | `1.260 / 3.461` | **`0`** |
| M6 CRDT (`eu-central`) | `2,000` | `33,179.7` | **`0.026 / 0.124`** | `724.7` | `1.257 / 3.646` | **`0`** |
| M6 CRDT (`ap-northeast`) | `2,000` | `32,667.5` | **`0.026 / 0.160`** | `725.8` | `1.259 / 3.415` | **`0`** |
| **M5 Strict `SSI` Comparator** | `12` | — | **`155.89 / 157.81`** | — | **`154.17 / 154.86`** | **1 WAN RTT** |

### 4.2 Gate M6-G2: Batch-Coalesced Inbound CRDT Merge Throughput (`250,000` Mutations, `32,768` Keys, `512` Mutations/Batch)

| Durability Profile (5-Run Median) | Elapsed (ms) | Merged Mutations/s | Batch p50 / p99 (ms) | `LWW_FIELD` / `PN-Counter` / `OR-Set` | Conflicts Merged | Outbound WAL Echoes | On-Disk TreeDB Parity |
|---|---:|---:|---:|---|---:|---:|---|
| **`ProfileCommandWALRelaxed` (`fsync=false`)** | `522.87` | **`478,126.0`** | `1.141 / 2.530` | `124,857` / `62,675` / `62,468` | `217,734` | **`0`** | **`true`** |
| **`ProfileCommandWALDurable` (`fsync=true`, `wb.WriteSync()`)** | `3,574.52` | **`69,939.4`** | `10.281 / 14.429` | `124,817` / `62,492` / `62,691` | `217,734` | **`0`** | **`true`** |

### 4.3 Gate M6-G3: `1,000`-Seed Split-Brain Convergence & `250,000`-Key Range Merkle Anti-Entropy Heal

| Sub-Benchmark (5-Run Median) | Scale / Injection | Measured Result | Integrity Proof |
|---|---|---|---|
| **Multi-Seed Split-Brain Soak** | `1,000` seeds × 3 regions (`84,000` ops), asymmetric + full split-brain, `TruncateAllLocalWAL` (`6,000` WAL gaps), `3,495` reordered batches, `7,554` duplicate deliveries | **`1,000 / 1,000` (`100%`) converged** in **`124.2–125.1 ms`** | `DivergedSeeds=0`, `EchoLoops=0`, `100%` SHA-256 & `PN-Counter` exact match |
| **Merkle In-Sync Diff** | `250,000` `LWW_FIELD` keys (`us-east` vs `eu-central`) | **`0.023–0.024 ms`** (`0` keys transferred) | `InSyncBefore=true` |
| **Sparse Partition Heal** | `64` diverged ops across `8/256` buckets (`250,000`-key range) | **`39.08–39.61 ms`**, `2,370.19 KiB` vs `73.22 MiB` full scan (**`96.84%` BW savings**) | `BitIdentical=true` |
| **Heavy Partition Heal (WAL Truncated)** | `100,000` diverged mutations (`50k` US + `50k` EU) across `256/256` buckets, WALs truncated | **`552.07–559.18 ms`** (**`178,831.7–181,135.9 repaired keys/s`**), `83.25 MiB` exchanged (`50k` local + `50k` remote merged) | `BitIdentical=true`, `IncrementalMatchesFull=true`, SHA-256 `735757bada12830e...` |

---

## 5. `pprof` Audit & Ranked Optimization Findings

Diagnostic profiles (`cpu.pprof`, `alloc_space.pprof`, `mutex.pprof`, `block.pprof`) were captured in a **separate pass** (never mixed with uninstrumented 5-run acceptance medians) on `host111` (`CGO_ENABLED=0` binary SHA-256 `d3865b8933c1b584...`):

| Cell & Wall Time | `cpu.pprof` Top Cum Symbols | `alloc_space.pprof` Total & Top Cum | `mutex.pprof` Total Delay & Top Holder |
|---|---|---|---|
| **M6-G1 (`5.71 s`, `fsync=false`)** | `760 ms` (`13.3%`): `asyncmm.MergeEncoded` / `mergeCodec[CompositeCRDT]` `320 ms` (`42.1%`), `applyKVLocked` `280 ms` (`36.8%`), `ApplyRemoteMergeBatch` `220 ms` (`29.0%`), `ApplyLocalWrite` `210 ms` (`27.6%`) | `771.90 MB`: **`asyncmm.MergeEncoded` / `mergeCodec[CompositeCRDT]` `571.10 MB` (`74.0%`)**, `EncodeCompositeCRDT` `236.34 MB` (`30.6%`) | `7.56 s` total: `7.48 s` (`99.0%`) in `PeerReplicationShipper.ShipOnce` `ps.shipMu` during drain overlap (`< 0.05 s` on foreground `ApplyLocalWrite`) |
| **M6-G2 (`0.74 s`, `fsync=false`)** | `920 ms` (`123.8%`): `ApplyRemoteMergeBatch` `320 ms` (`34.8%`), `applyKVLocked` `310 ms` (`33.7%`), `MergeEncoded` `180 ms` (`19.6%`), `caching.(*Batch).WriteAfterCommandWALAppend...` `140 ms` (`15.2%`) | `692.72 MB`: `ApplyRemoteMergeBatch` / `MergeEncoded` `217.76 MB` (`31.4%`), `caching.(*Batch).Write...` `152.12 MB` (`22.0%`) | **`25.41 ms`** total (`11.7 ms` teardown) — near-zero active contention |
| **M6-G2 (`3.73 s`, `fsync=true`)** | `1.23 s` (`33.0%`): `ApplyRemoteMergeBatch` `570 ms` (`46.3%`), `MergeEncoded` `300 ms` (`24.4%`), `caching.(*Batch).writeRegular` `260 ms` (`21.1%`) | `717.91 MB`: `ApplyRemoteMergeBatch` / `MergeEncoded` `220.84 MB` (`30.8%`), `caching.(*Batch).Write...` `202.49 MB` (`28.2%`) | **`18.31 ms`** total (`3.92 ms` teardown) — near-zero active contention |
| **M6-G3 (`2.14 s`, `1k` seeds + `250k` Merkle)** | `3.33 s` (`155.6%`): `applyKVLocked` `1.34 s` (`40.2%`), `ApplyMerkleRepairEntries` `1.05 s` (`31.5%`), `runM6SingleConvergenceSeed` `0.89 s` (`26.7%`), `MergeEncoded` `0.84 s` (`25.2%`), `DiffAndRepairBuckets` `0.83 s` (`24.9%`) | `2,499.96 MB`: `applyKVLocked` `1,224.70 MB` (`49.0%`), `MergeEncoded` `1,184.78 MB` (`47.4%`), `runM6SingleConvergenceSeed` `937.22 MB` (`37.5%`) | **`82.16 ms`** total (`0.74 ms` in `asyncmm`, `77.27 ms` Go runtime lock) |

### Ranked Optimization Targets Identified for Follow-Up in `tree-db/treedb-distributed`

1. **P1 (`asyncmm/shipper.go` — `CompositeCRDT` scratch reuse & pooled encode buffer, `74%` of M6-G1 allocs / `31%` of M6-G2 allocs / `47%` of M6-G3 allocs):** `MergeCompositeCRDT` currently allocates fresh `map[string]crdt.PNCounter` and `map[string]crdt.ORSet` maps and ignores `crdt.MergeScratch`, while `EncodeFieldLWW` / `EncodePNCounter` / `EncodeORSet` / `EncodeCompositeCRDT` allocate a fresh output `[]byte` on every mutation. Threading `*crdt.MergeScratch` into `MergeCompositeCRDT` and adding `AppendEncode*` scratch-backed encoders inside `mergeByMagic` will substantially reduce GC churn on high-rate inbound merge and heavy Merkle repair streams.
2. **P2 (`asyncmm/shipper.go` — batch-oriented `CommitHook` seam):** `PeerReplicationShipper.ApplyRemoteMergeBatch` currently invokes `CommitHook` once per individual mutation instead of once per `ReplicationBatch`. Adding an optional `BatchCommitHook(ctx, []IdempotentMergeEnvelope)` allows storage engines like TreeDB to coalesce an entire inbound batch into a single `treedb.Batch.WriteSync()` natively inside the shipper.
3. **P2 (`asyncmm/shipper.go` — `ApplyRemoteMergeBatch` single-lock batch apply):** Acquiring `s.mu` once per mutation inside `ApplyRemoteMergeBatch` (rather than coalescing lock acquisitions per batch when `commitHook == nil`) adds avoidable per-mutation lock traffic under high inbound concurrency.

---

## 6. Exact Reproducible CLI Commands

```sh
# Build pure-Go benchmark binary
GOWORK=off CGO_ENABLED=0 go build -trimpath -o /tmp/m6bench ./cmd/treedb_cluster_bench

# Full 5-run median M6 scorecard (all 3 gates, WAL-on relaxed — 3/3 PASS)
/tmp/m6bench -suite=m6 -scale=full -fsync=false -m6-repeats=5 \
  -out-json=/tmp/m6-scorecard-relaxed.json \
  -out-md=/tmp/m6-scorecard-relaxed.md

# Full 5-run median M6 durable companion run (fsync=true, ProfileCommandWALDurable)
/tmp/m6bench -suite=m6 -scale=full -fsync=true -m6-repeats=5 \
  -out-json=/tmp/m6-scorecard-durable.json \
  -out-md=/tmp/m6-scorecard-durable.md

# Separate diagnostic pprof capture per cell (never mixed with acceptance medians)
for cell in M6-G1 M6-G2 M6-G3; do
  /tmp/m6bench -suite=m6 -cells=$cell -scale=full -fsync=false -m6-repeats=1 \
    -pprof-dir=/tmp/pprof-$cell
done
```

---

## 7. Post-M6 `pprof` Optimization Sprint Re-Validation (`treedb-distributed@9940d458`, `treedb.dev v0.1.25`)

- **Audited revision:** `tree-db/treedb-distributed@9940d45824f7c1d18b23c1b086e2c302cb0c6a83` (`PR #209` zero-clone `AppendEncode{FieldLWW,PNCounter,ORSet}` + `MergeScratch`-backed stream-encoded `mergeCompositeEncoded`), `go1.26.0 linux/amd64`, `CGO_ENABLED=0`.
- **Binary SHA-256:** `f8335c5c43229587dc1c5aab59e6344c9efe0b681887b4395b92161c3677136a` (executed on exclusive leased `host111` `clease_bbb68dead2b3ccff` on `2026-12-26T08:59Z–09:01Z`).

| Cell / Metric (`host111` NVMe, `5`-run median / separate `pprof`) | Baseline (`362dec21`) | Post-Sprint (`9940d458`) | Delta / Outcome |
|---|---|---|---|
| **M6-G1** `MergeEncoded` / composite `alloc_space` (`pprof`, `fsync=false`) | `571.10 MB` (`74.0%` of `771.90 MB` total) | **`392.81 MB` (`66.8%` of `588.27 MB` total)** | **`-31.2%` (`-178.29 MB`) composite merge allocs; `-23.8%` total `M6-G1` allocs; `-26.3%` CPU (`760 ms -> 560 ms`)** |
| **M6-G1** Relaxed same-key max-region p99 (`fsync=false`, `150 ms` WAN) | `0.160 ms` (`987.8×` vs. `SSI` `157.81 ms`) | **`0.129 ms` (`1,220.1×` vs. `SSI` `157.09 ms`)** | **`-19.4%` lower max-region p99**; `100%` bit-identical SHA-256, `3,000/3,000` clicks conserved, `0` echo loops |
| **M6-G1** Durable same-key per-region ops/s & p99 (`fsync=true`, 1 shared NVMe) | `725–726 ops/s`, max p99 `3.646 ms` (`42.5×` vs. `SSI`) | **`746–748 ops/s`, max p99 `3.588 ms` (`43.2×` vs. `SSI`)** | **`+3.0%` durable per-region ops/s**, `100%` bit-identical SHA-256 on disk |
| **M6-G2** Inbound merge batch p99 & durable throughput (`250k` muts, `512`/batch) | Relaxed `478,126 mut/s` (p99 `2.530 ms`); Durable `69,939 mut/s` (p99 `14.429 ms`) | Relaxed `470,252 mut/s` (**p99 `2.150 ms`**); Durable **`70,901 mut/s`** (**p99 `13.642 ms`**) | **`-15.0%` relaxed batch p99; `-5.5%` durable batch p99 (`+1.4%` durable mut/s)**; `0` echoes, `100%` DB parity |
| **M6-G3** `1,000`-seed split-brain & `250k`-key Range Merkle (`fsync=false`) | `1,000/1,000` in `125.1 ms`; in-sync `0.023 ms`; `96.84%` sparse savings | **`1,000/1,000` in `122.7 ms`; in-sync `0.016 ms`; `96.84%` sparse savings** (`180,260 keys/s` heavy heal) | All `3/3` gates `PASS`, `0` diverged seeds; next `M6-G1` alloc target is `DecodeCompositeCRDT` / `DecodeORSet` (`209.06 MB` / `35.5%`) |

---

## 8. Wave-2 Scratch-Backed CRDT Decode & Wire-Sorted Composite Merge Re-Validation (`treedb-distributed@c544b130`, `treedb.dev v0.1.25`)

- **Audited revision:** `tree-db/treedb-distributed@c544b130c9043613635e94960b33c7f11d697a88` (`PR #213` double-buffered scratch-backed `Decode{FieldLWW,PNCounter,ORSet}`, two-pointer wire-sorted `mergeCompositeEncoded`, `ApplyLocalWrite` scratch reuse, and capped `MergeScratch` encode buffers emitting exact-sized results), `go1.26.0 linux/amd64`, `CGO_ENABLED=0`.
- **Binary SHA-256:** `d7bcd1330704b2e687cff1eb8c7c9e48f5a76a0da9fd45aa043a04d850a765dd` (executed on exclusive leased `host111` `clease_f57a43247d4976a5` on `2026-12-26T15:48Z–15:50Z`).

| Cell / Metric (`host111` NVMe, `5`-run median / separate `pprof`) | Baseline (`362dec21`) | Wave 1 (`9940d458`, `#209`) | Wave 2 (`c544b130`, `#213`) | Delta / Outcome |
|---|---|---|---|---|
| **M6-G1** Relaxed same-key max-region p99 (`fsync=false`, `150 ms` WAN) | `0.160 ms` (`987.8×` vs. `SSI`) | `0.129 ms` (`1,220.1×` vs. `SSI`) | **`0.067 ms` (`2,327.4×` vs. `SSI` `157.06 ms`)** (`p50 0.023 ms`, `37.3k–39.8k` ops/s/region, `111,767.6` agg ops/s) | **`-47.7%` max-region p99 vs. Wave 1 (`-57.8%` vs. baseline!)**; `100%` bit-identical SHA-256, `3,000/3,000` clicks conserved, `0` echo loops |
| **M6-G1** Durable same-key per-region ops/s & max p99 (`fsync=true`, 1 shared NVMe) | `725–726 ops/s`, p99 `3.646 ms` (`42.5×`) | `746–748 ops/s`, p99 `3.588 ms` (`43.2×`) | **`749–751 ops/s` (`2,247.3` agg), max p99 `3.445 ms` (`45.0×` vs. `SSI` `154.99 ms`)** | **`-4.0%` durable p99 vs. Wave 1 (`-5.5%` vs. baseline)**, `100%` bit-identical on-disk SHA-256 |
| **M6-G1** `pprof` CPU (`1`-run, `fsync=false`) | `760 ms` | `560 ms` (`DecodeCompositeCRDT` `200 ms`) | **`460 ms`** (`DecodeCompositeCRDT` & `decodeCRDTMap` **`0 ms` — eliminated from top 15**) | **`-17.9%` CPU vs. Wave 1 (`-39.5%` cumulative)** |
| **M6-G2** Relaxed inbound merge throughput & batch p99 (`250k` muts, `512`/batch) | `478,126 mut/s` (p99 `2.530 ms`) | `470,252 mut/s` (p99 `2.150 ms`) | **`536,664.0 mut/s` (`465.84 ms`), batch `1.026 / 1.805 ms` p50/p99** | **`+14.1%` throughput & `-16.0%` batch p99 vs. Wave 1 (`+12.2%` / `-28.7%` vs. baseline)**; `0` echoes, `100%` DB parity |
| **M6-G2** Durable inbound merge throughput & batch p99 (`fsync=true`, `wb.WriteSync()`) | `69,939 mut/s` (p99 `14.429 ms`) | `70,901 mut/s` (p99 `13.642 ms`) | **`71,356.0 mut/s` (`3,503.56 ms`), batch `10.197 / 13.625 ms` p50/p99** | **`+2.0%` durable throughput & `-5.6%` batch p99 vs. baseline**; `0` echoes, `100%` DB parity |
| **M6-G3** `1,000`-seed split-brain soak & `250k`-key Range Merkle (`fsync=false` / `fsync=true`) | `125.1 / 124.2 ms`; heavy `178.8k / 181.1k keys/s` | `122.7 ms`; heavy `180.3k keys/s` | **`97.25 / 98.66 ms` (`1,000/1,000` converged); in-sync `0.023–0.025 ms`; `96.84%` sparse savings (`37.1–39.5 ms`); heavy `197,948 / 196,617 keys/s` (`505.2–508.6 ms`)** | **`-20.7%` faster split-brain soak & `+9.8%` faster heavy Range Merkle heal vs. Wave 1** (`3/3` gates `PASS` in relaxed mode; `M6-G2` and `M6-G3` `PASS` in durable mode, while durable `M6-G1` max p99 `3.445 ms` exceeds the `1.5 ms` local-latency gate due to 3 regions sharing 1 consumer NVMe) |
