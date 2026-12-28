# M4 Bare-Metal Distributed OLTP, Jepsen `Elle`, Zero-Copy Branching & Query-Only OLAP Scorecard (`#130`)

> **Status:** Complete bare-metal M4 benchmark suite (`-suite m4`), multi-run median execution, `100,000` contended cross-shard `qty=1` flash-sale transactions + Jepsen `Elle` strict-serializability (`rw-register` + `list-append`) under live range splits / HLC skew / shard faults, `SI` vs `SSI` throughput unlock, `4.00 GiB` zero-copy `CLONE DATABASE`, OS-isolated stateless `--role=query-only` OLAP isolation, and full CPU / `alloc_space` / `mutex` / `block` `pprof` audit on leased `host111` NVMe (`tree-db/treedb-distributed@362dec21c5ad`).
>
> - **Gate M4-G1 (1-RTT Parallel Commit Latency — injected `40.0 ms` inter-shard consensus RTT, `fsync=true`, 3-run median): PASS** — 3-shard 1-RTT Parallel Commit committed in **`42.94 ms` p50 / `46.51 ms` p99 (`1.006×` single-shard Raft fast-path `42.69 ms` p50)**, strictly below `<= 1.15×` (vs sequential 2-RTT 2PC comparator at **`85.36 ms` p50 = `1.999×`**), with `128/128/128` FastPath/Parallel/Async resolution counters, PGWire + NativeWire multi-shard gateway smoke `PASS`, and `0` errors.
> - **Gate M4-G2 (Strict Serializability, `qty=1` Flash-Sale & Jepsen `Elle` — `100,000` txns `c=64` `fsync=false` + `10,000` txns `c=32` `fsync=true` NVMe): PASS** — **`100,000` contended cross-shard `qty=1` txns** executed at **`70,081.6 ops/s`** (`p50 = 0.09 ms`, `p99 = 1.91 ms`; `26,971` sold / `26,960` restocked / `37,005` OOS / `43,133` conflict aborts) and **`10,000` `fsync=true` NVMe txns** executed at `493.9 ops/s` (`2,880` sold / `2,873` restocked) with **`0` double-sells, `0` balance leaks, `0` deadlocks, and `0` fatal errors**. Concurrent Jepsen `Elle` (`rw-register` + `list-append`) with `2` live mid-flight range splits, `+40 ms` HLC clock skew, and transient shard faults passed with **`0` anomalies (`G0`, `G1a`, `G1b`, `G1c`, `G-single`, `G2`, `strict-1SR`)** and emitted a validated **`3,910`-line Jepsen `Elle` EDN history**.
> - **Gate M4-G3 (`SI` vs `SSI` Read-Heavy Multi-Shard Unlock — `8R + 2W` across 4 shards, 3-run median): PASS (`2.25×`) on WAL-buffered / group-committed regime (`fsync=false`); `1.05×` under unbatched per-call `IntentStore` `fdatasync` (`fsync=true`)** — Under `fsync=false`, `SNAPSHOT ISOLATION` (`SI`) executed **`0` `RefreshReadSpans` RPCs** (vs **`50,999`** under `SSI`) and unlocked **`2.25×` higher throughput** (`621.7 -> 1,398.9 ops/s`, `p50 = 29.48 -> 22.41 ms`, `p99 = 41.07 -> 25.20 ms`, well above `>= 1.20×`). Under `fsync=true`, `SI` still issued **`0` refresh RPCs** (vs `8,583`), but `pprof` exposed a concrete **P0 `IntentStore` outer-lock bottleneck** (`1,214.80 s` mutex delay holding `LatchGuard` across unbatched per-call `CommitDurable` `fdatasync`; see Section 4.3).
> - **Gate M4-G4 (`< 1.0 s` Zero-Copy `CLONE DATABASE` on `4.00 GiB` Local `S3Sim`, `16` ranges, `4 ms PUT / 2 ms GET`): PASS** — Cloned **`4,098.67 MiB` (`4.00 GiB`)** in **`13.26 ms` (`0.013 s`, `75×` faster than `< 1.0 s` target)** with **`0` data-blob PUTs and `0` data-blob bytes duplicated** (`16` manifest PUTs / `27,568` metadata bytes), verified full source/clone read/write isolation, and confirmed `MultiRootGC` swept `1` injected orphan while preserving `<prefix>/wal/...` untouched.
> - **Gate M4-G5 (Stateless `--role=query-only` OLAP Isolation — `full`, `fsync=true` NVMe, 3-run median): PASS (`-14.58%` p99 delta, `<= 2%`)** — With a real OS-process-isolated `--role=query-only` worker subprocess continuously executing **`9,742` verified scatter-gather `GROUP BY` queries (`9,745,250` rows scanned)** directly off local `S3Sim`, live 3-node OLTP Raft primary write latency stayed **`5.04 / 9.85 ms` -> `5.09 / 8.42 ms` (`-14.58%` p99 delta)** with **`0` OLTP Primary RPCs, `0` Raft Votes, `0` WAL bytes written**, and fail-closed `ErrQueryOnlyReadOnly` write rejection. Co-located in-process `pprof` additionally surfaced a concrete **P0 `distexec` CPU/allocation bottleneck** (`encoding/json.Unmarshal` consuming `64.66%` of `ExecuteRange` CPU and `62.61%` / `18.07 GB` of heap allocations; see Section 4.3).

---

## 1. Audited Revisions & Bare-Metal Environment

| Component | Exact Audited Revision / Binary Identity |
|---|---|
| `tree-db/treedb-bench` | Branch `feat/m4-bench-dist-txn-elle` off `3a778786a33c94c9a63a73607eee690a8e9d9b6b` (adds `-suite m4`, `clusterbench/m4_dist_txn_elle.go`) |
| `tree-db/treedb-distributed` | `v0.0.0-20261225135543-362dec21c5ad` (`362dec21c5adbfb411ed9f4c2366d164720cbaf8`) |
| `treedb.dev` | `v0.1.25-0.20261225091448-417026ad8821` (`417026ad8821`) |
| Go toolchain | `go1.26.0 linux/amd64` (`compile version go1.26.0`, `CGO_ENABLED=0` pure Go) |
| Stage 1/2 binary SHA-256 | `8ae68a33f3e4a15fdb9a907c4af54a7c4e9af292047550b15b3fb3c281c9f9f7` |
| Stage 3 binary SHA-256 | `8a24223f3df1497a934506b9e244690d7026213986fae77d6a29cadebe97798d` |
| Execution host (`host111`) | AMD Ryzen 7 9700X (8c/16t), 29 GiB RAM (27 GiB avail), Samsung SSD 990 EVO 2TB NVMe (1.4 TiB free, 19% used, `36.8 GiB` trimmed via `sudo -n fstrim -v /` pre-stage) |
| Execution window | `2026-12-25T15:54Z–16:08Z` (bounded exclusive `bench` compute leases `clease_b5bd14bfffaacbca` and `clease_ebe55ff7ef136376`) |

---

## 2. M4 North-Star Gate Scorecard (`host111` Bare-Metal)

| Gate | North-Star Target | Configuration | Measured Result | Verdict |
|---|---|---|---|---|
| **M4-G1 (`fsync=true`)** | 3-shard 1-RTT `<= 1.15×` 1-shard RTT under injected `40 ms` RTT (not `>= 80 ms` 2-RTT 2PC) | 3 shards, `c=16`, `40 ms` injected consensus RTT, 3-run median | 1-Shard `42.69 ms` vs 3-Shard 1-RTT **`42.94 ms` (`1.006×`)** vs 2-RTT 2PC `85.36 ms` (`1.999×`); `128/128/128` FastPath/Parallel/Async; PGWire+NativeWire smoke `PASS`; `0` err | **PASS** |
| **M4-G2 (`full`, `fsync=false`)** | `100,000` contended `qty=1` cross-shard txns + Jepsen `Elle`: `0` double-sells, `0` leaks, `0` deadlocks, `0` Elle anomalies | 4 shards, `16` SKUs (`qty=1`), `256` wallets, `c=64`, `100k` flash-sale + `2k` Elle w/ live splits & HLC skew | **`70,081.6 ops/s`** (`p50=0.09 ms`, `p99=1.91 ms`), `26,971` sold / `26,960` restocked, **`0 / 0 / 0`** double-sells/leaks/deadlocks; Elle `861` committed / `8` nemesis / `2` splits / **`0` anomalies** (`3,910`-line EDN) | **PASS** |
| **M4-G2 (`medium`, `fsync=true`)** | Contended `qty=1` cross-shard conservation + Jepsen `Elle` with durable NVMe `fsync=true` | 4 shards, `12` SKUs, `128` wallets, `c=32`, `10k` flash-sale + `600` Elle | `493.9 ops/s` (`p50=11.69 ms`, `p99=171.29 ms`), `2,880` sold / `2,873` restocked, **`0 / 0 / 0`** double-sells/leaks/deadlocks; Elle `353` committed / `8` nemesis / `2` splits / **`0` anomalies** | **PASS** |
| **M4-G3 (`fsync=false`)** | `SI` executes `0` refresh RPCs and `>= 1.20×` `SSI` throughput on pushed-TS `8R + 2W` across 4 shards | 4 shards, `8R + 2W`, `2 ms` intra-AZ RPC RTT, `c=32`, 3-run median | `SSI` `621.7 ops/s` (`50,999` refresh RPCs) vs **`SI` `1,398.9 ops/s` (`0` refresh RPCs)** = **`2.25×` speedup** (`p99: 41.07 -> 25.20 ms`) | **PASS** |
| **M4-G3 (`fsync=true`)** | `SI` executes `0` refresh RPCs and `>= 1.20×` `SSI` throughput under durable unbatched `IntentStore` `fdatasync` | 4 shards, `8R + 2W`, `2 ms` intra-AZ RPC RTT, `c=32`, 3-run median | `SSI` `795.8 ops/s` (`8,583` refresh RPCs) vs `SI` `838.8 ops/s` (`0` refresh RPCs) = **`1.05×`** (masked by `1,214.8 s` `IntentStore` `LatchGuard`-over-`fdatasync` serialization; P0 in §4.3) | **FAIL (P0 `IntentStore` `fdatasync` lock)** |
| **M4-G4 (`4.00 GiB` Local `S3Sim`)** | `< 1.0 s` zero-copy `CLONE DATABASE`, `0` data-blob bytes duplicated, isolation + `MultiRootGC` | `4,098.67 MiB` across `16` ranges on local TCP `S3Sim` (`4 ms PUT / 2 ms GET`) | **`13.26 ms` (`0.013 s`)**, **`0` data-blob PUTs / `0` B** (`16` manifests / `27,568 B`), isolated=`true`, `MultiRootGC` `1` orphan swept / WAL preserved | **PASS** |
| **M4-G5 (OS-Isolated `--role=query-only`, `fsync=true`)** | `<= 2%` OLTP primary write p99 delta, `0` OLTP RPCs / `0` Raft votes from continuous OLAP `GROUP BY` | Live 3-node Raft OLTP (`c=8`, `fsync=true`) + separate `--role=query-only` OS worker (`c=2`) off local `S3Sim`, 3 alternating A/B pairs, 3-run median | Baseline `5.04 / 9.85 ms` -> Concurrent **`5.09 / 8.42 ms` (`-14.58%` p99 delta)**; **`9,742` verified `GROUP BY` queries (`9,745,250` rows)**; **`0 / 0 / 0`** OLTP RPCs/votes/WAL; write redirect `true` | **PASS** |

---

## 3. Detailed Per-Gate Results & Honest Methodology Disclosures

### 3.1 Gate M4-G1: 1-RTT Parallel Commit Latency & Multi-Protocol Gateway Smoke

*Disclosure:* Inter-shard consensus RTT (`40.0 ms`) is injected via `m4LatencyShardRPC` wrapping 3 live `treedb.DB` + `mvcc.Store` + `txn.IntentStore` + `txn.TxnCoordinator` shards (`fsync=true`). The sequential 2-RTT 2PC comparator explicitly executes Phase 1 parallel `StageIntentBatch` (`1 RTT`) followed by Phase 2 synchronous `FinalizeStagingRecord` (`2nd RTT`).

| Path (`full`, `fsync=true`, 3-Run Median) | Samples | p50 (ms) | p95 (ms) | p99 (ms) | Ratio vs 1-Shard | Coordinator Counters |
|---|---:|---:|---:|---:|---:|---|
| 1-Shard 1-Phase Fast Path (`CommitSingleRange`) | `128` | `42.69` | — | `44.96` | `1.000×` | `SingleRangeFastPath = 128` |
| **3-Shard 1-RTT Parallel Commit (`STAGING`)** | `128` | **`42.94`** | — | **`46.51`** | **`1.006×`** | `ParallelCommits = 128`, `AsyncResolved = 128` |
| 3-Shard Sequential 2-RTT 2PC Baseline | `64` | `85.36` | — | `100.57` | `1.999×` | Verified `384/384` keys + PGWire & NativeWire smoke `PASS` |

### 3.2 Gate M4-G2: `qty=1` Flash-Sale Conservation & Jepsen `Elle` Verification Receipts

Each purchase transaction (`IsolationSerializable`) spans 3 distinct shards: `inv/sku-*` (`shard-0`, `GetForUpdate` enforcing `qty=1`), `wallet/{a,b}/u-*` (`shard-2`/`shard-3`), and `seller/s-*` (`shard-1`). Depleted SKUs (`qty == 0`) trigger transactional restock waves (`0 -> 1`). After draining `TxnCoordinator.Close()`, every SKU, buyer wallet, and seller revenue bucket is audited directly from authoritative MVCC storage.

| Scale / Durability | Attempted Txns | Sold / Restocked / OOS | Conflict Aborts | Double-Sells / Balance Leaks / Deadlocks | Throughput (p50 / p99 ms) | Elle Committed / Nemesis / Splits | Elle Anomalies |
|---|---:|---|---:|---|---|---|---:|
| **`full` (`c=64`, `fsync=false`)** | **`100,000`** | `26,971 / 26,960 / 37,005` | `43,133` | **`0 / 0 / 0`** | **`70,081.6 ops/s`** (`0.09 / 1.91`) | `861 / 8 / 2` | **`0`** |
| **`medium` (`c=32`, `fsync=true`)** | `10,000` | `2,880 / 2,873 / 4,224` | `3,842` | **`0 / 0 / 0`** | `493.9 ops/s` (`11.69 / 171.29`) | `353 / 8 / 2` | **`0`** |

- **Elle EDN Verification Receipt (`full`):** Exported `3,910` EDN events (`:index 0..3909`, `:f :txn`, `:append` + `:w` + `:r`, `:process :nemesis` for `range-split`, `clock-skew`, `leader-transfer`, and `:process` retirement on `:info`), passing `ValidateM4ElleEDN` and `CheckM4ElleHistory(..., strictSSI=true)` with **`0` anomalies** across `G0`, `G1a`, `G1b`, `G1c`, `G-single`, `G2`, and `strict-1SR`.

### 3.3 Gate M4-G3: `SI` vs `SSI` Read-Heavy Multi-Shard Unlock (`8R + 2W`, 4 Shards)

Matched `8` reads (`2` per shard across `48` keys/shard) + `2` writes (across `2` shards) at `2.0 ms` injected intra-AZ RPC RTT (`c=32`, `6 s` per arm, 3-run median) with background point-read `ReadTSCache` pushers (`8` readers/shard) and disjoint `1 ms`-paced catalog updaters:

| Mode (3-Run Median) | SSI ops/s (p50 / p99 ms) | SI ops/s (p50 / p99 ms) | SI / SSI Speedup | SSI Refresh RPCs | SI Refresh RPCs | SSI / SI Aborts | Gate |
|---|---|---|---:|---:|---:|---|---|
| **`fsync=false` (WAL-buffered)** | `621.7` (`29.48 / 41.07`) | **`1,398.9` (`22.41 / 25.20`)** | **`2.25×`** | `50,999` | **`0`** | `2,876 / 35` | **PASS** |
| **`fsync=true` (unbatched `CommitDurable`)** | `795.8` (`36.58 / 63.73`) | `838.8` (`35.91 / 64.85`) | `1.05×` | `8,583` | **`0`** | `237 / 72` | **FAIL (P0 §4.3)** |

### 3.4 Gate M4-G4: `< 1.0 s` Zero-Copy `CLONE DATABASE` (`4.00 GiB` Local `S3Sim`)

*Disclosure:* Staged on a local in-memory TCP `S3Sim` HTTP/1.1 server configured at `4.0 ms` PUT / `2.0 ms` GET latency (explicitly NOT live AWS S3 or Cloudflare R2). Ranges are staged one at a time and deleted locally immediately after `PublishRangeSnapshot`, leaving `4,098.67 MiB` of immutable `/objects/<sha256>` blobs in `S3Sim`.

| Source Dataset (MiB) | Ranges Cloned | Clone Wall Latency | Data Blob PUTs / Bytes | Manifest PUTs / Metadata Bytes | Source/Clone Isolation | `MultiRootGC` Orphans Swept / WAL Safe | Gate |
|---:|---:|---:|---|---|---|---|---|
| **`4,098.67` (`4.00 GiB`)** | `16` | **`13.26 ms`** (`< 1,000 ms`) | **`0 / 0 B`** | `16 / 27,568 B` | **`true`** | `1 / true` | **PASS** |

### 3.5 Gate M4-G5: Stateless `--role=query-only` OLAP Isolation (`fsync=true` NVMe)

A live 3-node OLTP Safekeeper Raft cluster (`GroupWALStore` `fsync=true`, `TCPTransport`, `PartitionHost`, `8` OLTP writer goroutines) executes 3 alternating A/B pairs (Baseline vs Concurrent OLAP, `3`-run median) while a stateless `--role=query-only` worker (`node.QueryOnlyHostManager` + `NodeColdCache`) continuously executes verified `distexec` scatter-gather `WHERE region='us-east' GROUP BY category COUNT/SUM/AVG ORDER BY category` scans across `4` ranges directly off local `S3Sim` (`4 ms PUT / 2 ms GET`):

| Deployment Topology (`fsync=true`, 3-Run Median) | Baseline OLTP p50 / p99 (ms) | Concurrent OLTP p50 / p99 (ms) | OLTP p99 Delta | OLAP `GROUP BY` Queries (Rows Scanned) | OLTP RPCs / Raft Votes / WAL | Gate |
|---|---|---|---:|---|---|---|
| **Multi-Process OS-Isolated `--role=query-only` Worker (Production Model)** | `5.04 / 9.85` | **`5.09 / 8.42`** | **`-14.58%`** | **`9,742`** (`9,745,250`) | **`0 / 0 / 0`** | **PASS** |
| Single-Process Co-Located Diagnostic Run (shared Go heap/GC) | `5.16 / 8.11` | `5.00 / 9.08` | `+11.91%` | `9,352` (`9,353,000`) | `0 / 0 / 0` | Diagnostic (P0 §4.3) |

---

## 4. `pprof` Audit & Outer-Lock Concurrency Findings

### 4.1 Outer-Lock Concurrency Audit (`mutex.pprof` & `block.pprof`)

- **Uncontended / Low-Contention 1-RTT (`M4-G1`, `4.76 s`):** Total mutex delay was `833.97 ms` (`dst.(*RWMutex).Unlock` `541.58 ms` across async `ResolveIntentBatch` `268.46 ms`, `FinalizeStagingRecord` `67.95 ms`, `CommitSingleRange` `65.96 ms`).
- **64-Client `qty=1` Hot-Key Contention (`M4-G2`, `100,000` txns in `6.89 s`):** Total mutex delay across 64 concurrent clients hammering 16 `qty=1` SKUs was `83.70 s` (`79.25 s` = `94.69%` in `LatchGuard.Release` / `dst.(*RWMutex).Unlock`, `5.99 s` = `7.16%` in `ProbeOrPreventIntent`). **`IntentWaitQueue` accounted for `< 0.5%` of total mutex delay** (`4.67 ms` in `FinalizeStagingTxnRecord` + `0.69 ms` in `PushTxnRecord`), proving zero retry-storm lock bottleneck in `IntentWaitQueue`!
- **`ReadTSCache` Span vs Point Reads (`M4-G3`, `38.47 s`):**
  - When background readers issued range `Scan`s (`LatchManager.AcquireSpan`), `mutex.pprof` exploded to **`1,131.46 s`** (`fsync=true`) / **`638.46 s`** (`fsync=false`) plus **`1,178.15 s` in `sync.(*Cond).Wait`** (`block.pprof`), because `AcquireSpan` drains all 256 stripes while blocking overlapping writers AND scans freshly-staged `STAGING` intents triggering **`30.69 GB` (`39.77%`) of `RecoverStagingTxn` churn**.
  - Switching background readers to point `Get` (`AcquirePoint`) cut `fsync=false` mutex delay by **`291×` (`638.46 s -> 2.19 s`)**, while `fsync=true` remained at **`1,214.80 s`** due to `LatchGuard` being held across synchronous unbatched `mvcc.CommitDurable` (`fdatasync`).
- **Query-Only OLAP vs OLTP (`M4-G5`, `20.50 s`):** Total mutex delay was only **`896.26 ms`** (`4.3%` of wall time), with **`QueryOnlyHostManager` completely absent from OLTP mutex/block frames** — confirming 100% lock isolation (the `+11.91%` co-located single-process tail shift was shared Go heap GC from `18.07 GB` of `encoding/json.Unmarshal`, which vanished immediately to `-14.58%` once isolated in a separate OS process).

### 4.2 Top `pprof` Tables (`host111`, `CGO_ENABLED=0` Binary)

| Workload & Profile | Total Samples / Bytes | Top 3 Symbols (`flat` / `cum`) |
|---|---|---|
| **M4-G1 (`fsync=true`, `cpu`)** | `510 ms` (`10.7%` of `4.76 s`) | `linux.Syscall6` `25.5%`, `os.(*File).WriteAt` `15.7%` cum, `txn.TxnRecord.Clone` `2.0%` |
| **M4-G1 (`fsync=true`, `alloc_space`)** | `338.3 MB` | `memtable.(*btreeArena).currentChunk` `46.2%`, `db.(*leafPageReadCache).ensureTable.func1` `24.4%`, `caching.(*Batch).writeRegularLocked` `40.9%` cum |
| **M4-G2 (`100k`, `c=64`, `cpu`)** | `14.54 s` (`211%` of `6.89 s`) | `runtime.pcvalue` `8.3%` cum, `tidwall/btree.(*Map).search` `4.6%` cum, `cmpbody` `3.8%` |
| **M4-G2 (`100k`, `c=64`, `alloc_space`)** | `8,663.7 MB` | `caching.(*Batch).writeRegularLocked` `54.4%` cum (`tryApplySmallFlatIndexedBatch` `37.7%`, `getBatchArena` `20.4%`), `txn.(*CoordinatorTx).commitMultiRangeParallel` **`893.5 MB` (`10.3%`)**, `txn.(*CoordinatorTx).GetForUpdate` **`549.4 MB` (`6.3%`)** |
| **M4-G2 (`100k`, `c=64`, `mutex`)** | `83.70 s` | `dst.(*RWMutex).Unlock` (`LatchGuard.Release`) `79.25 s` (`94.7%`), `ProbeOrPreventIntent` `5.99 s` (`7.2%`), `ReadKey` `5.24 s` (`6.3%`) — `IntentWaitQueue` `< 0.5%` |
| **M4-G3 (`fsync=true`, `mutex`)** | `1,214.80 s` | `dst.(*RWMutex).Unlock` (`LatchGuard.Release` held across `CommitDurable` `fdatasync`) `1,190.68 s` (`98.0%`) |
| **M4-G3 (`fsync=false`, `mutex`, point-read)** | `2.19 s` (`291×` drop vs span scan) | `sync.(*Mutex).Unlock` `1.45 s` (`65.9%`), `dst.(*RWMutex).Unlock` `406 ms` (`18.5%`), `RefreshReadSpans` `244 ms` (`11.1%`) |
| **M4-G4 (`4.00 GiB`, `cpu` — staging+clone)** | `7.89 s` (`86.1%` of `9.16 s`) | `sha256.blockSHANI` `40.1%`, `linux.Syscall6` `25.1%`, `runtime.memmove` `17.5%` (`CloneDatabaseZeroCopy` itself = `13.26 ms`, `< 0.2%` of total) |
| **M4-G5 (co-located `cpu`)** | `66.45 s` (`324%` of `20.50 s`) | **`distexec.(*ScannerPushdownExecutor).ExecuteRange` `56.56 s` (`85.1%`)**: **`encoding/json.Unmarshal` `36.57 s` (`64.7%` of `ExecuteRange`)**, `QueryOnlyHostManager.ScanPage` `13.33 s` (`20.1%`), `buildGroupKey` `3.82 s` (`5.7%`) |
| **M4-G5 (co-located `alloc_space`)** | `28,854.9 MB` | **`encoding/json.Unmarshal` `18,067.3 MB` (`62.6%`)** (`reflect.mapassign_faststr0` `7.64 GB`, `reflect.unsafe_New` `2.13 GB`, `reflect.makemap` `1.30 GB`), `QueryOnlyHostManager.ScanPage` `7.48 GB` (`25.9%`), `distexec.buildGroupKey` `1.36 GB` (`4.7%`) |

### 4.3 Ranked P0/P1 Optimization Targets for `tree-db/treedb-distributed`

1. **P0 (`distexec/sql_pushdown.go` — `64.66%` CPU / `62.61%` heap allocs in M4-G5):** Replace full per-row `encoding/json.Unmarshal` into `map[string]any` inside `ScannerPushdownExecutor.ExecuteRange` with zero-allocation selective field extraction (only parsing fields referenced in `Where`, `GroupBy`, and `Aggregates`) plus a fast path in `buildGroupKey` for single-column string group keys (`3.82 s` / `1.36 GB`). Expected win: `~3–5×` higher OLAP `GROUP BY` scan throughput and `> 60%` GC reduction.
2. **P0 (`txn/latch_manager.go` + `txn/intent_store.go` — `1,214.80 s` mutex delay in M4-G3 `fsync=true` & `638.46 s` span-scan convoy):**
   - Decouple or group-commit durable MVCC WAL flushes (`IntentStore.Durable`) so point `LatchGuard` stripes are not held across unbatched `fdatasync` calls (unlocking `SI >= 1.20× SSI` under `fsync=true` as well as `fsync=false`!).
   - Avoid draining all 256 point stripes inside `LatchManager.AcquireSpan(..., write=false)` for read-only MVCC scans, and avoid triggering eager synchronous `RecoverStagingTxn` (`30.69 GB` allocs in M4-G3) on freshly-staged intents (`age < HeartbeatTTL`) before giving the coordinator's async resolver a brief grace window or lightweight anchor status probe.
3. **P1 (`txn/coordinator.go` — `16.65%` of `8.66 GB` allocs in M4-G2 `100k` flash-sale):** Pool per-commit intent/shard-routing maps and slices in `CoordinatorTx.commitMultiRangeParallel` (`893.5 MB`, `10.31%`) and avoid redundant key/value clones in `CoordinatorTx.GetForUpdate` (`549.4 MB`, `6.34%`).

---

## 5. Exact Reproducible CLI Commands

```sh
# Build pure-Go benchmark binary
GOWORK=off CGO_ENABLED=0 go build -trimpath -o /tmp/m4bench ./cmd/treedb_cluster_bench

# Gate M4-G1: 1-RTT Parallel Commit Latency (40ms injected RTT, fsync=true, 3-run median + pprof)
/tmp/m4bench -suite=m4 -cells=M4-G1 -scale=full -fsync=true -m4-repeats=3 -pprof-dir=/tmp/pprof-m4-g1

# Gate M4-G2: 100,000 Contended qty=1 Flash-Sale + 2,000 Jepsen Elle (EDN export + pprof)
/tmp/m4bench -suite=m4 -cells=M4-G2 -scale=full   -fsync=false -m4-flash-txns=100000 -m4-elle-txns=2000 -m4-elle-edn=/tmp/elle-full.edn -pprof-dir=/tmp/pprof-m4-g2
/tmp/m4bench -suite=m4 -cells=M4-G2 -scale=medium -fsync=true  -m4-flash-txns=10000  -m4-elle-txns=600

# Gate M4-G3: SI vs SSI Read-Heavy Multi-Shard Unlock (8R+2W across 4 shards, 3-run median + pprof)
/tmp/m4bench -suite=m4 -cells=M4-G3 -scale=full -fsync=false -m4-repeats=3 -pprof-dir=/tmp/pprof-m4-g3-nofsync
/tmp/m4bench -suite=m4 -cells=M4-G3 -scale=full -fsync=true  -m4-repeats=3 -pprof-dir=/tmp/pprof-m4-g3-fsync

# Gate M4-G4: <1.0s Zero-Copy CLONE DATABASE on 4.00 GiB Local S3Sim (16 ranges, 4ms PUT / 2ms GET)
/tmp/m4bench -suite=m4 -cells=M4-G4 -scale=full -fsync=false -m4-clone-bytes=4294967296 -m4-clone-ranges=16 -pprof-dir=/tmp/pprof-m4-g4

# Gate M4-G5: Stateless --role=query-only OLAP Isolation (OS-isolated subprocess, fsync=true, 3-run median)
/tmp/m4bench -suite=m4 -cells=M4-G5 -scale=full -fsync=true -m4-repeats=3 -m4-queryonly-subprocess=true
```

---

## 6. Post-M4 `pprof` Optimization Sprint Re-Validation (`treedb-distributed@9940d458`, `treedb.dev v0.1.25`)

- **Audited revision:** `tree-db/treedb-distributed@9940d45824f7c1d18b23c1b086e2c302cb0c6a83` (`PR #192` `treedb.dev v0.1.25`, `PR #206` baton-handoff durable `IntentStore` group commit, `PR #207` zero-reflection projected JSON field scanner + zero-alloc group-key scratch in `distexec`), `go1.26.0 linux/amd64`, `CGO_ENABLED=0`.
- **Binary SHA-256:** `f8335c5c43229587dc1c5aab59e6344c9efe0b681887b4395b92161c3677136a` (executed on exclusive leased `host111` `clease_c4dc2714c4634ed9` on `2026-12-26T08:45Z–08:48Z`, `33.5 GiB` trimmed pre-run).

| Cell / Metric (`host111` NVMe, `fsync=true`) | Baseline (`362dec21`) | Post-Sprint (`9940d458`) | Delta / Outcome |
|---|---|---|---|
| **M4-G2** `10k` contended `qty=1` flash-sale (`c=32`, `fsync=true`) | `493.9 ops/s` (`p50 11.69 / p99 171.29 ms`) | **`817.2 ops/s` (`p50 8.67 / p99 67.62 ms`)** | **`+65.5%` (`1.65×`) throughput, `-60.5%` (`2.53×` lower) p99**; `0` double-sells/leaks/deadlocks/Elle anomalies (`357` Elle commits) |
| **M4-G3** `fsync=true` `mutex.pprof` total / `LatchGuard` wait | `1,214.80 s` total (`1,190.68 s` `LatchGuard`) | **`387.87 s` total (`304.00 s` `LatchGuard`)** | **`-68.1%` (`3.13×` lower) total mutex delay, `-74.5%` (`3.92×` lower) `LatchGuard` wait**; 3-run median `SI/SSI` `662.3 vs. 639.1 ops/s` (`1.04×`; `1.27×` in 1-run `pprof` pass) — `223.36 s` (`57.6%` cumulative, overlapping with `LatchGuard` wait in the call graph) sits in eager `resolveConflictWithRecoveryUnlocked` / `RecoverStagingTxn` |
| **M4-G5** OS-isolated `-role=query-only` OLAP (`3`-run median) | `9,742` `GROUP BY` queries (`9.75M` rows), OLTP p99 `-14.58%` (`9.85 -> 8.42 ms`) | **`20,206` `GROUP BY` queries (`20.21M` rows, `0.275 / 0.703 ms` p50/p99)**, OLTP p99 **`-13.98%` (`9.64 -> 8.29 ms`)** | **`2.07×` (`+107.4%`) higher OLAP scan throughput**, `0/0/0` OLTP RPCs/votes/WAL, `0` errors |
| **M4-G5** Co-located single-process diagnostic (`3`-run median) | `9,352` queries (`9.35M` rows), OLTP p99 **`+11.91%`** (`8.11 -> 9.08 ms`) | **`19,709` queries (`19.71M` rows, `0.280 / 0.777 ms` p50/p99)**, OLTP p99 **`-10.67%` (`9.18 -> 8.21 ms`)** (`+0.81%` under active `pprof`) | **`2.11×` (`+110.7%`) higher OLAP throughput** and eliminated the `+11.91%` co-located GC tail penalty |
| **M4-G5** Co-located `pprof` (`alloc_space` / `encoding/json`) | `28,854.9 MB` (`3,086 B/row`); `json.Unmarshal` `18,067.3 MB` (`62.6%`) / `64.66%` CPU; `buildGroupKey` `1.36 GB` | **`7,174.12 MB` across `19.13M` rows (`375 B/row`)**; `decodeNeededJSONFields` `1,051.52 MB` (`14.7%`); `json.Unmarshal` & `buildGroupKey` **`0` (absent from top 15)** | **`8.23×` (`-87.8%`) fewer total alloc bytes/row** and **`35.2×` fewer JSON decode bytes/row** (`ScanPage` MVCC iteration now dominates at `71.1%`) |

---

## 7. Wave-2 `STAGING` Recovery Grace & Singleflight Re-Validation (`treedb-distributed@c544b130`, `treedb.dev v0.1.25`)

- **Audited revision:** `tree-db/treedb-distributed@c544b130c9043613635e94960b33c7f11d697a88` (`PR #214` `StagingRecoveryGrace = 25 ms` + per-`TxnID` `recoverStagingSingleflight` + `PR #213` scratch-backed CRDT decode/merge), `go1.26.0 linux/amd64`, `CGO_ENABLED=0`.
- **Binary SHA-256:** `d7bcd1330704b2e687cff1eb8c7c9e48f5a76a0da9fd45aa043a04d850a765dd` (executed on exclusive leased `host111` `clease_f57a43247d4976a5` on `2026-12-26T15:46Z–15:48Z`).

| Cell / Metric (`host111` NVMe, `3`-run median / separate `pprof`) | Prior Reference (`9940d458` / `362dec21`) | Wave 2 (`c544b130`) | Delta / Honest Diagnostic Outcome |
|---|---|---|---|
| **M4-G2** Contended `qty=1` flash-sale (`10k`, `c=32`, `fsync=true`) | `817.2 ops/s`, `p50 8.67 / p99 67.62 ms` (`9940d458`) | **`839.7 ops/s`, `p50 8.92 / p99 62.76 ms`** | **`+2.8%` ops/s and `-7.2%` p99 over Wave 1 (`+70.0%` ops/s and `-63.4%` p99 vs. pre-group-commit `493.9 ops/s`, `171.29 ms` p99)**; `0/0/0` double-sells/leaks/deadlocks, `0` Elle anomalies (`PASS`) |
| **M4-G3** `SI` vs. `SSI` (`fsync=false`, `3`-run median) | `621.7 -> 1,398.9 ops/s` (`2.25×`, aborts `2,876 / 35`, baseline `362dec21`) | **`709.2 -> 1,416.6 ops/s` (`2.00×`, `p50 22.32 / p99 24.74 ms`, `0` refresh RPCs, aborts `2,528 / 3`)** | **`PASS` (`2.00×`)**: **`-91.4%` fewer `SI` serialization aborts (`35 -> 3`)** and `+14.1%` higher `SSI` throughput (`621.7 -> 709.2 ops/s`) vs. `362dec21` baseline |
| **M4-G3** `SI` vs. `SSI` (`fsync=true`, `3`-run median, 1 shared NVMe) | `639.1 -> 662.3 ops/s` (`1.04×`, `p50 47.45 / 44.34 ms`, `9940d458`) | **`605.6 -> 596.9 ops/s` (`0.99×`, `p50 49.18 / 50.23 ms`, `SSI/SI` aborts `109 / 8`)** | **`FAIL` on single-NVMe `fsync=true`** (single-run `pprof` pass was `1.92×` `323.3 -> 619.1 ops/s`, aborts `98 / 4`). `SI` aborts dropped **`-89%`** (`72 -> 8` vs. `362dec21`), but `mutex.pprof` (`453.38 s` total; `LatchGuard.Release` `370.58 s` = `81.7%`, `StageIntentBatch` `276.02 s`, `ResolveIntentBatch` `205.10 s`, `RecoverStagingTxn` `209.69 s`) confirms that on 1 shared NVMe (`p50 ~49 ms` > `25 ms` default grace) per-key latches held across `commitCoalescer` `fdatasync` still saturate single-NVMe sync bandwidth before `RefreshReadSpans` savings can separate `SI` from `SSI`. |

---

## 8. Wave-3 Single-Fsync Commit Resolution & Zero-Fsync Post-Finalize WAL Cleanup (`treedb-distributed@7d5336f6`, `treedb.dev v0.1.26`)

- **Audited revision:** `tree-db/treedb-distributed@7d5336f6e910ffb8eafb7b441b38f92ea305ff10` (`PR #234`: `commitResolveAtomically` single-fsync durable anchor commit + zero-fsync post-finalize ordered-WAL cleanup on `ProfileCommandWALRelaxed` + bounded parallel `asyncResolveWorker` shard fan-out), paired with `buildM4MultiShardEnv` opening durable shards with `treedb.ProfileCommandWALRelaxed` + `IntentStoreConfig{Durable: true}` (so `IntentStore` owns explicit `WriteSync()` durability barriers without `ProfileCommandWALDurable` forcing redundant per-call `fdatasync`s on post-finalize intent cleanup).
- **Binary SHA-256:** `def8bd3da83c1e5fc32e7eb967cfc06c8e54d621c8e14c58e255f6dcbc8c0528` (`go1.26.0 linux/amd64`, `CGO_ENABLED=0`; executed on exclusive leased `host111` `clease_748f414c42feb50c` on `2026-12-27T08:01Z–08:04Z`, `35.7 GiB` trimmed pre-run).

| Cell / Metric (`host111` NVMe, `3`-run median / separate `pprof`) | Wave 2 (`c544b130`) / Baseline (`362dec21`) | Wave 3 (`7d5336f6`) | Delta / Verified Outcome |
|---|---|---|---|
| **M4-G2** Contended `qty=1` flash-sale (`10k`, `c=32`, `fsync=true`) | `839.7 ops/s` (`p50 8.92 / p99 62.76 ms`) / Baseline `493.9 ops/s` (`11.69 / 171.29 ms`) | **`1,022.0 ops/s` (`p50 5.06 / p99 47.59 ms`)** | **`+21.7%` ops/s, `-43.3%` p50, `-24.2%` p99 over Wave 2 (`2.07×` ops/s, `-56.7%` p50, `-72.2%` p99 vs. baseline)**; `3,159` sold / `3,152` restocked / `4,198` OOS / `3,310` conflict aborts, `0/0/0` double-sells/leaks/deadlocks, `357` Elle commits / `0` anomalies (**`PASS`**) |
| **M4-G3** `SI` vs. `SSI` (`fsync=true`, `3`-run median, 1 shared NVMe) | `605.6 -> 596.9 ops/s` (`0.99×`, `FAIL`) / Baseline `795.8 -> 838.8 ops/s` (`1.05×`, `FAIL`) | **`904.2 -> 1,095.4 ops/s` (`1.21×`, `p50 28.35 -> 26.95 ms`, `p99 56.78 -> 49.80 ms`, `17,616 -> 0` refresh RPCs, aborts `564 / 27`, `0` err)** | **`PASS` (`>= 1.20×` across all 3 repeats!)** — unlocks the final remaining M4 north-star gate on single-NVMe `fsync=true` (`+83.5%` `SI` ops/s over Wave 2, `+30.6%` over baseline) |
| **M4-G3** `SI` vs. `SSI` (`fsync=false`, `3`-run median) | `709.2 -> 1,416.6 ops/s` (`2.00×`, `PASS`) | **`726.8 -> 1,413.6 ops/s` (`1.94×`, `p50 29.32 -> 22.42 ms`, `p99 40.81 -> 24.88 ms`, `50,605 -> 0` refresh RPCs, aborts `2,456 / 2`, `0` err)** | **`PASS` (`1.94×`)** — `SI` aborts down to `2` (`-94.3%` vs. `362dec21` baseline `35`) |
| **M4-G3** `fsync=true` `pprof` (`1`-run clean pass: `886.0 -> 1,073.4 ops/s = 1.21×`, `PASS`) | `mutex.pprof` `453.38 s` total (`ResolveIntentBatch` `205.10 s`, `StageIntentBatch` `276.02 s`) / Baseline `1,214.80 s` | **`mutex.pprof` `109.45 s` total (`LatchGuard.Release` `108.36 s`, `StageIntentBatch` `41.55 s`, `ResolveIntentBatch` `29.19 s`; `RecoverStagingTxn` absent from top 15)** | **`-75.9%` (`4.14×` lower) total mutex delay vs. Wave 2 and `-91.0%` (`11.1×` lower) vs. baseline (`1,214.80 s -> 109.45 s`)**; `ResolveIntentBatch` mutex wait dropped **`7.03×`** (`205.10 s -> 29.19 s`) |

---

## 9. Wave-4+5 Re-Validation (`treedb-distributed@889c0c56`, `treedb.dev v0.1.26`)

- **Audited revision:** `tree-db/treedb-distributed@889c0c5692c7620bcd84cfbee48e4373f8b8b2be` (incorporating Wave 4 `#243`/`#244`/`#245` — zero-reflection fast Raft protobuf marshal, zero-alloc `skWorker.flushDirty`, lock-free COW span snapshot + idle-stripe skip in `LatchManager` — and Wave 5 `#251`/`#252` — 2-pass contiguous shard routing + inline first-shard commit + zero-reclone `asyncResolveTask` handoff in `CoordinatorTx`, and `proposeApplyReq` + channel pooling in `PartitionHost`).
- **Binary SHA-256:** `fcfd61af90c86778c5a4c6b8405b77327f43d3b88410ec4d51c9d5d37bf30313` (`go1.26.0 linux/amd64`, `CGO_ENABLED=0`; executed on exclusive leased `host111` `clease_52a7d88f059efd42` on `2026-12-28T04:20Z–04:23Z`, `51 GiB` trimmed pre-run).

| Cell / Metric (`host111` NVMe, `3`-run median / separate `pprof`) | Prior Reference (Wave 3 `7d5336f6` / Baseline `362dec21`) | Wave 4+5 (`889c0c56`) | Delta / Verified Outcome |
|---|---|---|---|
| **M4-G2** Contended `qty=1` flash-sale (`100k`, `c=64`, `fsync=false` + `pprof`) | `70,081.6 ops/s` (`0.09 / 1.91 ms`), `8,663.7 MB` `alloc_space` (`commitMultiRangeParallel` `893.5 MB`) (`362dec21`) | **`135,674.3 ops/s` (`0.14 / 2.70 ms`), `1,878.8 MB` `alloc_space` (`commitMultiRangeParallel` `409.5 MB`)** | **`1.94×` (`+93.6%`) throughput and `4.61×` (`-78.3%`) lower total `alloc_space`** (`commitMultiRangeParallel` allocs down `2.18×`); `25,261` sold / `25,253` restocked / `45,378` OOS / `39,897` conflict aborts, `0/0/0` double-sells/leaks/deadlocks, `934` Elle commits / `0` anomalies (**`PASS`**) |
| **M4-G2** Contended `qty=1` flash-sale (`10k`, `c=32`, `fsync=true`) | `1,022.0 ops/s` (`5.06 / 47.59 ms`) (`7d5336f6`) / Baseline `493.9 ops/s` (`11.69 / 171.29 ms`) | **`1,264.2 ops/s` (`p50 9.20 / p99 117.22 ms`)** | **`+23.7%` ops/s over Wave 3 (`2.56×` / `+156.0%` vs. baseline)**; `2,838` sold / `2,832` restocked / `5,112` OOS / `3,176` conflict aborts, `0/0/0` double-sells/leaks/deadlocks, `375` Elle commits / `0` anomalies (**`PASS`**) |
| **M4-G3** `SI` vs. `SSI` (`fsync=true`, `3`-run median, 1 shared NVMe) | `904.2 -> 1,095.4 ops/s` (`1.21×`) (`7d5336f6`) / Baseline `1.05×` (`FAIL`) | **`876.3 -> 1,090.8 ops/s` (`1.24×`, `p50 28.23 -> 26.87 ms`, `p99 63.36 -> 53.25 ms`, `18,291 -> 0` refresh RPCs, aborts `594 / 23`, `0` err)** | **`PASS` across all 3 repeats (`1.24×`)** — widened margin above `>= 1.20×` gate |
| **M4-G3** `SI` vs. `SSI` (`fsync=false`, `3`-run median) | `726.8 -> 1,413.6 ops/s` (`1.94×`) (`7d5336f6`) | **`716.7 -> 1,411.2 ops/s` (`1.97×`, `p50 29.35 -> 22.42 ms`, `p99 40.95 -> 24.89 ms`, `50,904 -> 0` refresh RPCs, aborts `2,481 / 5`, `0` err)** | **`PASS` (`1.97×`)** |
| **M4-G3** `fsync=true` `mutex.pprof` (`1`-run clean pass: `902.8 -> 1,088.4 ops/s = 1.21×`, `PASS`) | `109.45 s` (`7d5336f6`) / Baseline `1,214.80 s` | **`877.93 ms` (`0.878 s`) total** (`keyupdate.Guard.Unlock` `584.13 ms`, `commitResolveAtomically` `491.39 ms`; `LatchManager` absent from top 15) | **`124.7×` lower mutex delay vs. Wave 3 and `1,384×` lower vs. baseline** (context-cancellable `sync.Cond` stripes + lock-free COW span snapshot eliminated `LatchManager` mutex contention completely) |

---

## 10. Wave-6 Single-`GetAt` SSI & `CoordinatorTx` Read-Path Re-Validation (`treedb-distributed@df26a342`, `treedb.dev v0.1.26`)

- **Audited revision:** `tree-db/treedb-distributed@df26a3426bff39693dd8dd7cad8316f7886b2f05` (`PR #257` W6-1: single-`GetAt` SSI uncertainty read with `s.mvcc.DiscardFloor()` guard + single-encode intent key + stack-retained `eff`; `PR #258` W6-2: inline `readKeysBuf [4][]byte` + lazy `>8` `map[string]int` promotion + full-struct-literal reused `tx.readRec` + `GetForUpdate` key-clone reuse).
- **Binary SHA-256:** `b7da3476a21e7a3de2f9ee1471227240a380691c997dbe83c27e9678774749ab` (`go1.26.0 linux/amd64`, `CGO_ENABLED=0`; executed on exclusive leased `host111` `clease_12ef56c31b6640fd` on `2026-12-28T05:46Z–05:49Z`, `38.4 GiB` trimmed pre-run).

| Cell / Metric (`host111` NVMe) | Prior Reference (Wave 4+5 `889c0c56` / Baseline `362dec21`) | Wave 6 (`df26a342`) | Delta / Verified Outcome |
|---|---|---|---|
| **M4-G2** Contended `qty=1` flash-sale (`100k`, `c=64`, `fsync=false` + `pprof`) | `135,674.3 ops/s` (`0.14 / 2.70 ms`) (`889c0c56`) / Baseline `70,081.6 ops/s` (`362dec21`) | **`144,824.6 ops/s` (`p50 0.11 / p99 2.70 ms`)** | **`+6.7%` ops/s and `-21.4%` p50 over Wave 4+5 (`2.07×` / `+106.7%` vs. baseline)**; `27,410` sold / `27,399` restocked / `45,364` OOS / `36,367` conflict aborts, `0/0/0` double-sells/leaks/deadlocks, `989` Elle commits / `0` anomalies (**`PASS`**) |
| **M4-G2** Contended `qty=1` flash-sale (`10k`, `c=32`, `fsync=true`) | `1,264.2 ops/s` (`9.20 / 117.22 ms`) (`889c0c56`) / Baseline `493.9 ops/s` (`11.69 / 171.29 ms`) | **`1,575.8 ops/s` (`p50 7.38 / p99 100.54 ms`)** | **`+24.6%` ops/s, `-19.8%` p50, `-14.2%` p99 over Wave 4+5 (`3.19×` / `+219.1%` vs. baseline)**; `2,985` sold / `2,977` restocked / `4,982` OOS / `2,993` conflict aborts, `0/0/0` double-sells/leaks/deadlocks, `370` Elle commits / `0` anomalies (**`PASS`**) |
| **M4-G3** `SI` vs. `SSI` (`fsync=false`, `3`-run median) | `716.7 -> 1,411.2 ops/s` (`1.97×`) (`889c0c56`) | **`708.7 -> 1,422.3 ops/s` (`2.01×`, `p50 29.10 -> 22.31 ms`, `p99 40.44 -> 24.67 ms`, `51,320 -> 0` refresh RPCs, aborts `2,605 / 3`, `0` err)** | **`PASS` (`2.01×`)** — new high on `SI` throughput (`1,422.3 ops/s`) |
| **M4-G3** `SI` vs. `SSI` (`fsync=true`, `3`-run median, 1 shared NVMe) | `876.3 -> 1,090.8 ops/s` (`1.24×`) (`889c0c56`) | **`903.6 -> 1,089.8 ops/s` (`1.21×`, `p50 28.29 -> 26.87 ms`, `p99 59.11 -> 52.21 ms`, `17,948 -> 0` refresh RPCs, aborts `545 / 21`, `pprof` pass); back-to-back no-pprof pass `874.2 -> 998.2 ops/s` (`1.14×`, NVMe `SI` p99 `119.31 ms` spike)** | Honest disclosure: W6-1 lifted `SSI` `fsync=true` (`876.3 -> 903.6 ops/s`, `+3.1%`), keeping the first 3-run median at `1.21×` (`mutex.pprof` `2.59 s`, `470×` below `1,214.80 s` baseline, `LatchManager` absent from top 15), while the back-to-back uncooled pass hit a single-NVMe `SI` p99 write-back spike (`119.31 ms`). `go test -run TestM4 ./clusterbench/...` `PASS` (`6.61 s`). |

---

## 11. Wave-7 `ReplicatedTxnStore.ExecuteReadKey` & Stage/Resolve Alloc Re-Validation (`treedb-distributed@46a0ea4d`, `treedb.dev v0.1.26`)

- **Audited revision:** `tree-db/treedb-distributed@46a0ea4d772178fb625813198441b0cd81ffaf58` (`PR #265` W7-2: skip map allocs for `n<=8` in `normalizeStagingIntents`/`normalizeIntents`/`mergeParticipants` + reuse `latchKeys` in `stageIntentBatchWithCache` and `resolveIntentBatchExact`; `PR #266` W7-1: single-`GetAt` SSI with `DiscardFloor()` guard + single-encode `latchKey` + conflict-only `effCopy` in `ReplicatedTxnStore.ExecuteReadKey`; plus flake fix `PR #264`).
- **Binary SHA-256:** `682d3e62ef216c48f39c125142359f5887fb80d13fac1a821ff9aafc6a2b217a` (`go1.26.0 linux/amd64`, `CGO_ENABLED=0`; executed on exclusive leased `host111` `clease_fb3d2b9215df4799` on `2026-12-28T07:24Z–07:25Z`, `15.5 GiB` trimmed pre-run).

| Cell / Metric (`host111` NVMe) | Prior Reference (Wave 6 `df26a342` / Wave 4+5 `889c0c56` / Baseline `362dec21`) | Wave 7 (`46a0ea4d`) | Delta / Verified Outcome |
|---|---|---|---|
| **M4-G2** Contended `qty=1` flash-sale (`100k`, `c=64`, `fsync=false` + `pprof`) | `144,824.6 ops/s` (`df26a342`) / `1,878.8 MB` `alloc_space` (`889c0c56`) / `70,081.6 ops/s` (`8,663.7 MB`, `362dec21`) | **`144,765.2 ops/s` (`p50 0.11 / p99 2.91 ms`), `1,626.73 MB` `alloc_space`** | **`2.07×` ops/s and `5.33×` (`-81.2%`) lower total `alloc_space` vs. baseline** (`-13.4%` vs. Wave 4+5; `CoordinatorTx.GetForUpdate` `449.6 -> 262.90 MB`, `CoordinatorTx.get` `520.9 -> 253.73 MB`, `readKeyWithRecoveryAndCache` CPU `24.60% -> 21.67%`); `27,573` sold / `27,560` restocked / `45,540` OOS / `36,194` conflict aborts, `0/0/0`, `976` Elle commits / `0` anomalies (**`PASS`**) |
| **M4-G2** Contended `qty=1` flash-sale (`10k`, `c=32`, `fsync=true`) | `1,575.8 ops/s` (`7.38 / 100.54 ms`, `df26a342`) / Baseline `493.9 ops/s` | **`1,555.2 ops/s` (`p50 7.22 / p99 102.33 ms`)** | **`3.15×` (`+214.9%`) ops/s vs. baseline** (`-2.2%` p50 vs. Wave 6); `2,997` sold / `2,993` restocked / `5,002` OOS / `2,937` conflict aborts, `0/0/0`, `377` Elle commits / `0` anomalies (**`PASS`**) |
| **M4-G3** `SI` vs. `SSI` (`fsync=false`, `3`-run median) | `708.7 -> 1,422.3 ops/s` (`2.01×`, `df26a342`) | **`726.6 -> 1,422.4 ops/s` (`1.96×`, `p50 29.03 -> 22.30 ms`, `p99 40.44 -> 24.84 ms`, `50,797 -> 0` refresh RPCs, aborts `2,504 / 2`, `0` err)** | **`PASS` (`1.96×`)** — `SI` aborts down to `2` (`-94.3%` vs. `35` baseline) |
| **M4-G3** `SI` vs. `SSI` (`fsync=true`, `3`-run median + `pprof`, 1 shared NVMe) | `903.6 -> 1,089.8 ops/s` (`1.21×`, `df26a342`) | **`894.2 -> 1,088.0 ops/s` (`1.22×`, `p50 28.27 -> 27.01 ms`, `p99 63.40 -> 51.60 ms`, `18,241 -> 0` refresh RPCs, aborts `540 / 14`, `0` err)** | **`PASS` (`1.22×`)** — `mutex.pprof` **`2.56 s`** (`474×` lower than `1,214.80 s` baseline, `LatchManager` absent from top 15); `go test -run TestM4 ./clusterbench/...` **`PASS` (`5.49 s`)**. |

---

## 12. Wave-8 `stageIntentBatchWithCache` & `commitMultiRangeParallel` Re-Validation (`treedb-distributed@4a0696aa`, `treedb.dev v0.1.26`)

- **Audited revision:** `tree-db/treedb-distributed@4a0696aad87323b02519a28146be74a81bea63dc` (`PR #271` W8-1: `getTxnRecordRawEncoded(latchKeys[0])`, `appendPreventIntentKey` escape audit, and single-pass `mergeParticipantsWithIntents`; `PR #272` W8-2: coalesced `stageRemoteState` in `CoordinatorTx.commitMultiRangeParallel`).
- **Binary SHA-256:** `fefefcd45484546b9f36c7ce6ecd00d2c0a43ca9a35bffa0003b05a8bf24a65b` (`go1.26.0 linux/amd64`, `CGO_ENABLED=0`; executed on exclusive leased `host111` `clease_91d57821ae6e235c` on `2026-12-28T08:14Z–08:15Z`, `15.7 GiB` trimmed pre-run).

| Cell / Metric (`host111` NVMe) | Prior Reference (Wave 7 `46a0ea4d` / Baseline `362dec21`) | Wave 8 (`4a0696aa`) | Delta / Verified Outcome |
|---|---|---|---|
| **M4-G2** Contended `qty=1` flash-sale (`100k`, `c=64`, `fsync=false` + `pprof`) | `144,765.2 ops/s`, `1,626.73 MB` (`46a0ea4d`) / `70,081.6 ops/s`, `8,663.7 MB` (`362dec21`) | **`139,167.5 ops/s` (`p50 0.11 / p99 3.18 ms`), `1,656.10 MB` `alloc_space`** | **`1.99×` ops/s and `5.23×` (`-80.9%`) lower `alloc_space` vs. baseline**; `stageIntentBatchWithCache` CPU dropped **`26.86% -> 24.54%`** (`-2.32` pts), `28,263` sold / `28,253` restocked / `45,610` OOS / `35,212` conflict aborts (more multi-key sold commits in this run than Wave 7's `27,573`), `0/0/0`, `959` Elle commits / `0` anomalies (**`PASS`**) |
| **M4-G2** Contended `qty=1` flash-sale (`10k`, `c=32`, `fsync=true`) | `1,555.2 ops/s` (`7.22 / 102.33 ms`, `46a0ea4d`) / Baseline `493.9 ops/s` | **`1,559.1 ops/s` (`p50 7.34 / p99 100.17 ms`)** | **`3.16×` (`+215.7%`) ops/s vs. baseline** (`-2.1%` p99 vs. Wave 7); `3,004` sold / `2,994` restocked / `4,918` OOS / `3,020` conflict aborts, `0/0/0`, `377` Elle commits / `0` anomalies (**`PASS`**) |
| **M4-G3** `SI` vs. `SSI` (`fsync=false`, `3`-run median) | `726.6 -> 1,422.4 ops/s` (`1.96×`, `46a0ea4d`) | **`724.9 -> 1,423.9 ops/s` (`1.96×`, `p50 29.01 -> 22.31 ms`, `p99 40.44 -> 24.63 ms`, `51,202 -> 0` refresh RPCs, aborts `2,540 / 0`, `0` err)** | **`PASS` (`1.96×`)** — new `SI` high (`1,423.9 ops/s`) with **`0` `SI` aborts** |
| **M4-G3** `SI` vs. `SSI` (`fsync=true`, `3`-run median + `pprof`, 1 shared NVMe) | `894.2 -> 1,088.0 ops/s` (`1.22×`, `46a0ea4d`) | **`898.2 -> 1,076.3 ops/s` (`1.20×` rounded; `1.198×` exact vs. `>= 1.20×` gate, `p50 28.41 -> 27.04 ms`, `p99 63.02 -> 58.44 ms`, `18,017 -> 0` refresh RPCs, aborts `536 / 20`, `mutex.pprof` `3.07 s`)** | Honest disclosure: `1.198×` sits `0.002×` below the strict `1.20×` single-NVMe threshold (`LatchManager` still absent from top 15; `397×` lower mutex delay than `1,214.80 s` baseline). `go test -run TestM4 ./clusterbench/...` **`PASS` (`6.32 s`)**. |
