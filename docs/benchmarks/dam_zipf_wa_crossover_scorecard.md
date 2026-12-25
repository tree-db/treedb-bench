# DAM Out-of-RAM Zipfian Write-Amplification Crossover, Cold `SCAN 50`, Cold Point Reads & `pprof` Scorecard (`WP-2A` / `tree-db/treedb-bench#119`)

## 1. Executive Summary

This scorecard validates **Theorems 1 & 2 (Equations (4)–(6))** of the TreeDB external-memory (DAM) model under strict out-of-RAM Linux cgroup v2 memory enforcement (`MemoryMax=2G`, `MemorySwapMax=0`, `GOMEMLIMIT=1400MiB`) on bare-metal System A (`host111`). Using a `6,000,000`-key (`5.86 GiB` / `6.29 GB` logical, `~3×` the `2 GiB` cgroup RAM cap) dataset with `24 B` fixed lexicographic keys and `1024 B` semi-compressible structured payloads (`> 512 B` default TreeDB pointer threshold $\tau$), we compare **TreeDB** (`treedb.dev@c6dffb4ad060`) against **Pebble (`v1.1.5`)** across five discrete power-law Zipfian skews ($s \in \{0.0, 0.5, 0.8, 0.99, 1.2\}$), a WAL-on relaxed control point at $s = 0.99$, cold `SCAN 50` and cold point-lookup workloads after rootless `POSIX_FADV_DONTNEED`, and dedicated `pprof` CPU/allocation passes.

### Headline Results

- **Out-of-RAM Physical Write Amplification (Theorem 2):** Across all five Zipfian skews ($s \in \{0.0, 0.5, 0.8, 0.99, 1.2\}$, `2,000,000` overwrites = `2.096 GB` logical), **TreeDB (`ProfileNoWALFast`) achieves `0.520×–0.706×` physical WA** (`delta(/proc/self/io write_bytes) / logical_bytes`), beating **Pebble (`DisableWAL: true`) settled post-full-compact WA (`2.551×–5.653×`) by `4.85×` to `8.01×`** (and beating Pebble pre-full-compact WA on every arm except $s = 1.2$, where Pebble defers `4.42 GB` of L0/L4/L5 compaction debt until full compaction).
- **Overwrite Throughput:** TreeDB outperforms Pebble by **`4.06×`** at $s = 0.0$ (`491.7k` vs `121.1k ops/s`), **`7.91×`** at $s = 0.5$ (`485.5k` vs `61.4k ops/s`), **`3.49×`** at $s = 0.8$ (`462.0k` vs `132.3k ops/s`), and **`1.51×`** at $s = 0.99$ (`532.4k` vs `351.9k ops/s`).
- **WAL-On Relaxed Control ($s = 0.99$):** TreeDB `command_wal_relaxed` writes **`0.616×` total WA (`1.292 GB` total, only `22.87 MB` Command WAL V2 bytes, `0.606×` excluding WAL)** vs. Pebble WAL `NoSync` **`2.129×` pre-compact / `4.276×` post-compact (`4.463 GB` / `8.962 GB`, `2.105 GB` WAL bytes, `1.125×` / `3.272×` excluding WAL)** — **`6.94×` fewer settled physical bytes** and **`92.0×` fewer WAL bytes**, because TreeDB Command WAL V2 logs compact `(24 B key, 12 B ValuePtr)` descriptors rather than duplicating `1024 B` payloads in the WAL.
- **Cold Point Lookups (`20,000` reads, 50% present / 50% absent, 100% byte-verified, Theorem 1):** TreeDB's `1.31 MB` (`0.036%` of DB) RAM-resident swizzled `index.db` routing spine delivers **`14,184 ops/s`** at $s = 0.99$ (`p50 = 16.0 µs`, `p99 = 223.7 µs`, **absent `p99 = 23.6 µs`**) vs. Pebble's **`7,684 ops/s`** (`p50 = 132.5 µs`, `p99 = 313.0 µs`, **absent `p99 = 323.9 µs`**) — **`1.85×` higher throughput, `8.28×` lower median latency, and `13.7×` lower absent-key `p99`**. At $s = 0.0$, TreeDB achieves **`14,675 ops/s`** vs. Pebble **`10,531 ops/s`** (`1.39×` throughput, `3.80×` lower `p50`, `2.14×` lower absent `p99`).
- **Cold `SCAN 50` (`10,000` arbitrary 50-key range scans, 100% verified, Theorem 1 Value-Separation Tradeoff):** Because `V = 1024 B > tau = 512 B` exercises WiscKey value separation, each `SCAN 50` in TreeDB visits only `1–2` canonical outer leaves (`0` internal I/Os) plus `50` `value_vlog` dereferences. At $s = 0.99$, TreeDB achieves **`2,125 ops/s`** with **`p50 = 416.8 µs`** (beating Pebble's `453.6 µs` median by `1.09×` and within `5.2%` of Pebble's `2,242 ops/s`, `p99 = 1,346.6 µs` vs. `764.5 µs`). After `1.70M` uniform random overwrites ($s = 0.0$), scattered `value_vlog` segments increase TreeDB `read_bytes/scan` to `348.0 KiB` (`1,544 ops/s`, `p50 = 546.6 µs`) vs. Pebble's inline SSTable blocks (`99.2 KiB/scan`, `2,804 ops/s`, `p50 = 328.9 µs`).

---

## 2. Hardware, Cgroup v2, Parity & Methodology Disclosure

| Parameter | Value |
| --- | --- |
| **Host (System A)** | `host111` (`mikers-MS-7E71`), bare-metal AMD Ryzen 7 9700X (8c/16t), 29 GiB RAM, Samsung SSD 990 EVO 2 TB NVMe (`1.4 TB` free / `19%` used; `sudo -n fstrim -v /` trimmed `15 GiB` immediately before run) |
| **OS / Kernel / Go** | Ubuntu Linux `7.0.0-31-generic x86_64`, Go `1.26.0`, `CGO_ENABLED=0 go build -trimpath` |
| **Engine Revisions** | TreeDB `treedb.dev v0.1.25-0.20261225184355-c6dffb4ad060` (post-B1/B2/B3); Pebble `github.com/cockroachdb/pebble v1.1.5` |
| **Cgroup v2 Enforcement** | Every timed phase ran in a fresh `systemd-run --user --scope -p MemoryMax=2G -p MemorySwapMax=0` subprocess, verified inside scope via `/proc/self/cgroup`: `memory.max = 2147483648` (`2 GiB`), `memory.swap.max = 0` |
| **RAM-Budget Parity** | `GOMEMLIMIT=1400MiB` for both engines; TreeDB `FlushThreshold=64MiB`, `LeafPageReadCacheEntries=8192` (~32 MiB); Pebble `Cache=256MiB`, `MemTableSize=64MiB`, `MemTableStopWritesThreshold=2` |
| **Dataset Geometry** | `N = 6,000,000` live keys; `E_key = 24 B` fixed lexicographic (`k/%021d0` present, `k/%021d1` interleaved absent); `V = 1024 B` deterministic semi-compressible structured JSON + seeded hex payload (`> 512 B` default $\tau$); logical DB payload `6,288,000,000 B` (`5.856 GiB`, `~2.93×` the `2 GiB` cgroup cap) |
| **Overwrite Workload** | `W_ops = 2,000,000` overwrites in `2,000` batches of `1,000` keys (`2,096,000,000 B` / `1.952 GiB` logical); exact discrete power-law Zipfian sampler $P(X=r) = (r+1)^{-s} / H_{N,s}$ for $s \in \{0.0, 0.5, 0.8, 0.99, 1.2\}$ (not `math/rand.NewZipf`) with 4-round Feistel cycle-walking bijective key permutation (`-key-mapping=scrambled`, `seed=42`) so hot keys distribute across the keyspace rather than collapsing onto one edge SSTable/leaf |
| **Base-Load Hygiene** | Each TreeDB arm was cleanly base-loaded (`6.6 s` per arm) and settled via `db.Checkpoint()` (TreeDB's `DependencyManifestV1` fail-closed inode verification rejects raw `cp -a` copies of live DB dirs); Pebble was base-loaded once, settled via `Flush()` + full `Compact()` (`levels = [0,0,0,0,0,0, 4.256 GB]`), and copied cleanly per arm; all base dirs were `posix_fadvise(POSIX_FADV_DONTNEED)`-evicted prior to overwrite |
| **WAL Parity** | Primary sweep: WAL disabled (`treedb.ProfileNoWALFast` vs. `pebble.Options{DisableWAL: true}`) aligning `/proc/self/io write_bytes` directly to Theorem 2 Eq. (4). Companion control at $s = 0.99$: `treedb.ProfileCommandWALRelaxed` vs. Pebble `DisableWAL: false` + `pebble.NoSync`, reporting both total `write_bytes` and `write_bytes - wal_bytes` |
| **Cold-Cache Hygiene** | After settlement (`Checkpoint` / `Flush` + background compaction settle), DB closed cleanly, rootless `unix.Fadvise(fd, 0, 0, unix.FADV_DONTNEED)` applied to every file in the DB directory (`31–32` files / `5.03–5.13 GB` for TreeDB; `1,282–2,179` files / `4.69–4.87 GB` for Pebble), then reopened in a fresh `MemoryMax=2G, MemorySwapMax=0` subprocess |
| **Correctness Verification** | `100%` of `20,000` cold point lookups (`10,000` present verified byte-for-byte against final post-overwrite payload version; `10,000` interleaved absent verified `ErrNotFound`) and `100%` of `10,000` `SCAN 50` scans (`500,000` consecutive key-value pairs verified for exact key sequence and embedded key ID) passed with zero mismatches across all arms |

---

## 3. Base-Load Steady-State Layout (`N = 6,000,000` Keys, `6.288 GB` Logical)

| Engine | Elapsed (s) | Throughput (ops/s) | Physical `write_bytes` | On-Disk Total | Component Breakdown | Empirical Compression Ratio |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| **TreeDB (`ProfileNoWALFast`)** | `6.68` | `898,755` | `3.673 GB` (`0.584×`) | `3.661 GB` | `index.db`: `1.31 MB` (`0.036%`), `leaf_vlog`: `126.88 MB`, `value_vlog`: `3.533 GB` | $\rho_{\text{val}} = 0.5618$ (`db.Stats()`), $\rho_{\text{leaf}} \approx 0.4388$ (at $P \approx 70{,}588$ leaves) |
| **Pebble (`DisableWAL: true`, post-full-compact)** | `26.13` | `229,613` | `4.277 GB` (`0.680×`) | `4.257 GB` | `L6` SSTables: `4.256 GB` (`L0–L5 = 0`) | $\rho_{\text{sst}} = 0.6769$ (`Metrics()`) |

> **Telemetry Note on `db.Stats()` (`vlog_outer_leaf_codec.*`):** On `treedb.dev@c6dffb4ad060`, `treedb.cache.vlog_payload_split.*.single_value` and `treedb.cache.vlog_block.ratio.*` accurately report `value_vlog` compression ($\rho_{\text{val}} = 0.5618$ on base-load, `0.414–0.567` during overwrites), while `treedb.cache.vlog_outer_leaf_codec.*` reports `0` in split `leaf_vlog` mode because `engine/caching/db.go` sums those counters across `db.lanes` only and does not include `db.leafLog` / `leafLogAppendLanes`. Exact outer-leaf stored volume is observed directly via public `treedb.leaf_generation.bytes.*` and `leaf_vlog/` directory bytes (`126.88 MB` base-load, yielding empirical $\rho_{\text{leaf}} \approx 0.439$ for $P \approx 70{,}588$ canonical 4 KiB leaves at ~85 keys/leaf).

---

## 4. Zipfian Overwrite Sweep & Theorem 2 Validation (`W_ops = 2,000,000`, `2.096 GB` Logical)

### 4.1 Measured Physical Write Amplification & Throughput (WAL Disabled, Eq. (4) Parity)

| Zipf $s$ | Coalescing $\gamma = K / W_{\text{ops}}$ ($K$) | Top-1% Key Share | TreeDB Throughput (ops/s) | TreeDB `write_bytes` | **TreeDB Measured WA** | Pebble Throughput (ops/s) | Pebble Pre-Compact `write_bytes` (**WA_pre**) | Pebble Deferred Debt (`Compact` time) | Pebble Post-Full-Compact `write_bytes` (**WA_post**) | **TreeDB WA Advantage (vs. Pebble Post / Pre)** |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`0.0`** | `0.8502` (`1,700,388`) | `0.99%` | **`491,669`** | `1.474 GB` | **`0.703×`** | `121,110` | `7.758 GB` (`3.702×`) | `114.4 MB` (`8.1 s`, `+3.39 GB`) | `11.146 GB` (`5.318×`) | **`7.56×` lower** (`5.26×` pre) |
| **`0.5`** | `0.7694` (`1,538,800`) | `9.97%` | **`485,524`** | `1.479 GB` | **`0.706×`** | `61,382` | `7.718 GB` (`3.682×`) | `101.9 MB` (`25.1 s`, `+4.13 GB`) | `11.849 GB` (`5.653×`) | **`8.01×` lower** (`5.22×` pre) |
| **`0.8`** | `0.5292` (`1,058,492`) | `37.30%` | **`462,019`** | `1.462 GB` | **`0.697×`** | `132,297` | `5.047 GB` (`2.408×`) | `251.4 MB` (`22.0 s`, `+3.85 GB`) | `8.897 GB` (`4.245×`) | **`6.09×` lower** (`3.45×` pre) |
| **`0.99`** | `0.2796` (`559,162`) | `69.88%` | **`532,428`** | `1.389 GB` | **`0.663×`** | `351,854` | `2.221 GB` (`1.060×`) | `84.7 MB` (`10.4 s`, `+4.51 GB`) | `6.734 GB` (`3.213×`) | **`4.85×` lower** (`1.60×` pre) |
| **`1.2`** | `0.0812` (`162,369`) | `93.78%` | **`681,321`** | `1.090 GB` | **`0.520×`** | `710,594` | `0.926 GB` (`0.442×`) | `77.3 MB` (`7.9 s`, `+4.42 GB`) | `5.347 GB` (`2.551×`) | **`4.90×` lower** (`0.85×` pre) |

> **Why Pre-Compact vs. Post-Full-Compact Both Matter:** At $s = 0.99$ and $s = 1.2$, Pebble's natural settle stops with `L0 + L4 + L5` holding `432 MB` ($s = 0.99$) and `130 MB` ($s = 1.2$) of uncompacted overwrites sitting above the `4.256 GB` `L6` base (`levels_pre = [4.4M, 0, 0, 0, 65.2M, 362.8M, 4256.3M]` at $s = 0.99$). Triggering `Compact` pays that deferred L5→L6 merge (`+4.51 GB` at $s = 0.99$, `+4.42 GB` at $s = 1.2$), revealing Pebble's true steady-state WA (`3.213×` and `2.551×`), whereas TreeDB's `Checkpoint()` leaves **zero** index duplication or deferred tree compaction debt (Theorem 3).

### 4.2 Empirical vs. Theorem 2 Closed-Form Predictions (Eqs. (4), (5) & (6))

Analytical constants locked per `#119`: $E_{\text{key}} = 24\text{ B}$, $V = 1024\text{ B} > \tau = 512\text{ B}$, $P_{\text{ptr}} = 12\text{ B}$, $B_{\text{leaf}} = B_{\text{page}} = 4096\text{ B}$, $P = 70{,}588$, $F = 100$, $\rho_{\text{leaf}} = 0.44$, empirical $\rho_{\text{val}}$ (`db.Stats()`), empirical $\rho_{\text{sst}} = 0.6769$ (`pebble.Metrics()`), $T = 10$, $L = \lceil \log_{10}(6.288\text{ GB} / 64\text{ MiB}) \rceil = 2$, $c_{\text{comp}} = 0.6$.

| Zipf $s$ | Empirical $\rho_{\text{val}}$ | TreeDB `leaf_vlog` Delta | TreeDB `value_vlog` Delta | TreeDB Measured WA | Eq. (4) Un-coalesced `value_vlog` + Leaf Model | Eq. (4) Ideal Coalesced Flush Bound ($\gamma\rho_{\text{val}}$) | Eq. (5) Inline LSM ($T=10, L=2, c_{\text{comp}}=0.6$) | Pebble Measured WA (Pre / Post) | Eq. (6) $K/\mathbb{E}[D(p)]$ vs. Crossover RHS (Inline / Value-Sep) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`0.0`** | `0.5635` | `+282.9 MB` | `+1.182 GB` | **`0.703×`** | `0.686×` (`-2.4%`) | `0.530×` | `6.906×` | `3.702×` / **`5.318×`** | `24.09` vs. `0.22` / `6.30` (**TreeDB wins both**) |
| **`0.5`** | `0.5667` | `+280.7 MB` | `+1.188 GB` | **`0.706×`** | `0.688×` (`-2.5%`) | `0.488×` | `6.250×` | `3.682×` / **`5.653×`** | `21.80` vs. `0.22` / `6.30` (**TreeDB wins both**) |
| **`0.8`** | `0.5627` | `+272.5 MB` | `+1.180 GB` | **`0.697×`** | `0.680×` (`-2.4%`) | `0.353×` | `4.299×` | `2.408×` / **`4.245×`** | `15.00` vs. `0.22` / `6.30` (**TreeDB wins both**) |
| **`0.99`** | `0.5319` | `+259.6 MB` | `+1.116 GB` | **`0.663×`** | `0.644×` (`-2.9%`) | `0.204×` | `2.271×` | `1.060×` / **`3.213×`** | `8.38` vs. `0.22` / `6.31` (**TreeDB wins both**) |
| **`1.2`** | `0.4144` | `+206.5 MB` | `+0.876 GB` | **`0.520×`** | `0.504×` (`-3.1%`) | `0.050×` | `0.659×` | `0.442×` / **`2.551×`** | `8.11` vs. `0.22` / `6.31` (**TreeDB wins both**) |

**Key Quantitative Reconciliation:**
1. **Why TreeDB tracks `0.504×–0.688×` within `2.4%–3.1%`:** In `ProfileNoWALFast`, TreeDB appends `1024 B` payloads to `value_vlog` on `Batch.Write()` prior to memtable deduplication, so `value_vlog` writes $1.0 \cdot \rho_{\text{val}} \cdot V/(E_{\text{key}}+V)$ (`0.405×–0.554×`) while the outer-leaf B+Tree rewrites add only `0.099×–0.135×` (`206.5–282.9 MB` across 1–2 flushes + checkpoint) — matching measured physical `write_bytes` within `2.4%–3.1%` (the remaining `~20–35 MB` is `index.db` Steiner internal COW pages and segment metadata). Equation (4)'s ideal coalesced bound (`0.050×–0.530×`) shows the additional headroom available if value-log appends were deferred until memtable flush.
2. **Why Pebble matches Eq. (5) Inline LSM (`E = 1048 B`) rather than Value-Separated LSM:** Pebble `v1.1.5` stores `1024 B` values inline inside SSTables (`E = E_key + V`), so every compaction level rewrites full values. Eq. (5) inline (`4.299×–6.906×` for $s \le 0.8$) closely tracks Pebble's measured post-compact WA (`4.245×–5.653×`), and at $s \ge 0.99$ Pebble's full compaction rewrite of `L6` (`4.256 GB`) lifts `WA_post` to `2.551×–3.213×`.
3. **Eq. (6) Crossover Condition Satisfied Across All Five Skews:** Even against a hypothetical value-separated LSM (`RHS = 6.30–6.31` keys/dirty leaf), TreeDB's per-run $K / \mathbb{E}[D(p)]$ (`8.11–24.09` keys/dirty leaf) exceeds the crossover threshold at every skew; against inline-SSTable Pebble (`RHS = 0.22`), TreeDB exceeds the crossover by `37×–110×`.

### 4.3 Companion WAL-On Relaxed Control Point ($s = 0.99$)

| Engine & Profile | Throughput (ops/s) | Total `write_bytes` (**WA_total**) | WAL Bytes (`db.Stats()` / `Metrics()`) | `write_bytes - wal_bytes` (**WA_no_wal**) | Post-Full-Compact `write_bytes` (**WA_post / WA_post_no_wal**) |
| --- | ---: | ---: | ---: | ---: | ---: |
| **TreeDB (`command_wal_relaxed`)** | **`138,926`** | **`1.292 GB` (`0.616×`)** | **`22.87 MB`** (`0.011×`) | **`1.269 GB` (`0.606×`)** | **`1.292 GB` (`0.616×` / `0.606×`)** |
| **Pebble (`DisableWAL: false`, `NoSync`)** | `138,191` | `4.463 GB` (`2.129×`) | `2.105 GB` (`1.004×`) | `2.359 GB` (`1.125×`) | `8.962 GB` (`4.276×` / `3.272×`) |

TreeDB `command_wal_relaxed` achieves slightly lower total write bytes than `ProfileNoWALFast` (`1.292 GB` vs. `1.389 GB`) because `ProfileCommandWALRelaxed` defaults `HotBlockCodecMinLZ=false` (using higher-ratio ZSTD/dict frames on `value_vlog`), while Command WAL V2 appends only `22.87 MB` of compact pointer-backed command records (`92.0×` smaller than Pebble's `2.105 GB` raw-payload WAL).

---

## 5. Cold `SCAN 50` & Cold Point Lookups (Theorem 1 Validation, Post-`FADV_DONTNEED`, Fresh `2 GiB` Cgroup)

### 5.1 Cold `SCAN 50` (`10,000` Arbitrary 50-Key Range Scans, `500,000` Keys Verified)

| Skew Arm | Engine | Scan Throughput (ops/s) | `p50` (µs) | `p99` (µs) | `/proc/self/io` `read_bytes / scan` | Files / Bytes Advised |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| **`s = 0.99`** | **TreeDB (`nowal`)** | `2,124.7` | **`416.8`** (`1.09×` better) | `1,346.6` | `282.8 KiB` | `31` files / `5.033 GB` |
| **`s = 0.99`** | **Pebble (`nowal`, settled)** | `2,242.1` | `453.6` | `764.5` | `91.7 KiB` | `2,179` files / `4.690 GB` |
| **`s = 0.0`** | **TreeDB (`nowal`)** | `1,544.3` | `546.6` | `2,388.6` | `348.0 KiB` | `32` files / `5.128 GB` |
| **`s = 0.0`** | **Pebble (`nowal`, settled)** | `2,803.6` | `328.9` | `706.4` | `99.2 KiB` | `1,282` files / `4.865 GB` |

### 5.2 Cold Point Lookups (`20,000` Lookups: `10,000` Present + `10,000` Absent Interleaved, 100% Byte-Verified)

| Skew Arm | Engine | Throughput (ops/s) | Overall `p50` (µs) | Overall `p99` (µs) | Present `p50` / `p99` (µs) | Absent `p50` / `p99` (µs) | `read_bytes / op` | Verified |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| **`s = 0.99`** | **TreeDB (`nowal`)** | **`14,184.1`** (**`1.85×`**) | **`16.0`** (**`8.28×`**) | **`223.7`** (**`1.40×`**) | `160.8` / **`235.5`** | **`13.5` / `23.6`** (**`13.7×`** `p99`) | `22.9 KiB` | `10,000 + 10,000` (100%) |
| **`s = 0.99`** | **Pebble (`nowal`, settled)** | `7,684.0` | `132.5` | `313.0` | `121.7` / `297.2` | `140.1` / `323.9` | `9.5 KiB` | `10,000 + 10,000` (100%) |
| **`s = 0.0`** | **TreeDB (`nowal`)** | **`14,675.2`** (**`1.39×`**) | **`19.9`** (**`3.80×`**) | **`240.5`** (**`1.12×`**) | `155.5` / `272.2` | **`17.6` / `128.3`** (**`2.14×`** `p99`) | `20.2 KiB` | `10,000 + 10,000` (100%) |
| **`s = 0.0`** | **Pebble (`nowal`, settled)** | `10,531.2` | `75.7` | `268.2` | `73.7` / `229.9` | `79.4` / `274.3` | `8.2 KiB` | `10,000 + 10,000` (100%) |

**Theorem 1 Interpretation:**
1. **Cold Point Lookups & Absent-Key Tail (`13.7×` win at `s = 0.99`):** TreeDB's `1.31 MB` internal routing spine fits wholly in RAM with swizzled pointers (`0` internal I/Os), so an absent lookup inspects at most one canonical outer-leaf frame (often already hot in the 8,192-entry / 32 MiB `LeafPageReadCache` after scanning/probing nearby ranges, yielding `13.5 µs` median and `23.6 µs` `p99`). By contrast, Pebble must consult filters/indexes across `2,179` SSTables spanning `L0`, `L4`, `L5`, and `L6`; under the `256 MiB` block cache / `2 GiB` cgroup cap, cold index/filter misses push Pebble's absent `p99` to `323.9 µs`.
2. **Cold `SCAN 50` Value-Separation Tradeoff (`V = 1024 B > tau = 512 B`):** As Theorem 1(1)–(2) explicitly predict, when `V > tau`, scanning `k = 50` consecutive keys incurs `0` internal I/Os and `1–2` outer-leaf reads **plus** `50` `value_vlog` record fetches. At `s = 0.99`, most keys preserve base-load sequential `value_vlog` locality, so TreeDB beats Pebble on median `SCAN 50` latency (`416.8 µs` vs. `453.6 µs`). At `s = 0.0`, `1.70M` uniform random overwrites fragment `value_vlog` references across old and new segments (`348.0 KiB/scan` vs. Pebble's `99.2 KiB/scan` inline SSTable blocks), giving inline-SSTable Pebble a `1.82×` scan advantage in the fragmented uniform `V > tau` corner — the exact dual of TreeDB's `7.56×` write-amplification advantage on the same arm.

---

## 6. Dedicated `pprof` CPU & Allocation Hotspots (Outside Timed Cells, $s = 0.99$)

Profiles were captured in standalone `-mode=pprof` subprocesses under the same `MemoryMax=2G, MemorySwapMax=0, GOMEMLIMIT=1400MiB` constraints (zero profiling overhead on any timed cell above).

### 6.1 Overwrite Pass (`W_ops = 2,000,000`, $s = 0.99$)

| Rank | TreeDB CPU (`7.39 s` samples, `3.96 s` wall) | TreeDB `alloc_space` (`5.01 GB` total) | Pebble CPU (`6.74 s` samples, `7.04 s` wall) | Pebble `alloc_space` (`8.89 GB` total) |
| --- | --- | --- | --- | --- |
| **1** | `runtime.memmove` (`8.80%` flat) | `engine/db.(*DB).maintenanceReachabilityScan.func11.3.4` (`2.36 GB`, `46.98%`) | `syscall/linux.Syscall6` (`18.99%` flat) | `pebble/internal/rawalloc.New` (`8.03 GB`, `90.33%`) |
| **2** | `lz4block.compressBlockCore` (`7.17%` flat) | `internal/valuelog.encodeLeafValuePtrSummaryTo.func1` (`0.83 GB`, `16.64%`) | `snappy.encodeBlock` (`9.50%` flat) | `fmt.Sprintf` [harness] (`0.45 GB`, `5.05%`) |
| **3** | `syscall/linux.Syscall6` (`6.36%` flat) | `fmt.Sprintf` [harness] (`0.46 GB`, `9.21%`) | `runtime.memmove` (`9.20%` flat) | `pebble/internal/manual.New` (`0.19 GB`, `2.18%`) |
| **4** | `main.fillPayload` [harness] (`5.82%` flat / `11.91%` cum) | `internal/valuelog.(*groupedFrameCache).storeEntryWithPin` (`0.32 GB`, `6.39%`) | `main.fillPayload` [harness] (`5.79%` flat) | `pebble/sstable.(*Writer).finishIndexBlock` (`0.06 GB`, `0.63%`) |
| **5** | `cmpbody` (`2.84%`) / `minlz.encodeBlockAsm64K` (`2.44%`) | `engine/db.(*valueLogRefDelta).mergeGroupedFrameDelta` (`0.19 GB`, `3.85%`) | `pebble/internal/arenaskl.(*Skiplist).findSpliceForLevel` (`4.90%` flat) | `main.fillPayload` [harness] (`0.03 GB` flat) |

### 6.2 Cold `SCAN 50` Pass (`5,000` Scans Post-`FADV_DONTNEED`, $s = 0.99$)

| Rank | TreeDB CPU (`870 ms` samples, `2.92 s` wall) | TreeDB `alloc_space` (`419.5 MB` total) | Pebble CPU (`760 ms` samples, `2.58 s` wall) | Pebble `alloc_space` (`770.1 MB` total) |
| --- | --- | --- | --- | --- |
| **1** | `syscall/linux.Syscall6` (`29.89%` flat — NVMe pread) | `internal/valuelog.getDecodeScratch` (`138.8 MB`, `33.08%`) | `syscall/linux.Syscall6` (`32.89%` flat — NVMe pread) | `pebble/internal/cache.newValue` (`675.1 MB`, `87.66%`) |
| **2** | `minlz.decodeBlockAsm` (`11.49%` flat) | `internal/valuelog.growRealloc` (`91.1 MB`, `21.71%`) | `snappy.decode` (`5.26%` flat) | `pebble/internal/manual.New` (`18.3 MB`, `2.38%`) |
| **3** | `internal/valuelog.(*File).readViaMmapAppend` (`11.49%` flat / `22.99%` cum) | `internal/valuelog.(*groupedFrameCache).storeEntryWithPin` (`85.3 MB`, `20.32%`) | `runtime/maps.ctrlGroup.matchH2` (`3.95%` flat) | `pebble/internal/cache.(*entryAllocCache).alloc` (`10.5 MB`, `1.36%`) |
| **4** | `go-crc32-asm.crc32IEEEVPCLMUL512` (`8.05%` flat) | `internal/valuelog.(*File).readGroupedCompressedFromFileToVerify` (`77.2 MB`, `18.41%`) | `runtime.tryDeferToSpanScan` (`3.95%` flat) | `fmt.Sprintf` [harness] (`9.5 MB`, `1.23%`) |
| **5** | `runtime.memmove` (`6.90%` flat) | `fmt.Sprintf` [harness] (`9.5 MB`, `2.26%`) | `pebble/internal/cache.(*Cache).getShard` (`2.63%` flat) | `runtime.mallocgc` (`5.5 MB`, `0.72%`) |

**Actionable Profiling Observations:**
- TreeDB allocates **`1.77×` less total memory** than Pebble during overwrite (`5.01 GB` vs. `8.89 GB`) and **`1.84×` less** during cold `SCAN 50` (`419.5 MB` vs. `770.1 MB`).
- **Two clear TreeDB follow-up optimization targets surfaced by `pprof`:**
  1. `maintenanceReachabilityScan.func11.3.4` (`2.36 GB`, `46.98%` of TreeDB overwrite allocs) + `encodeLeafValuePtrSummaryTo.func1` (`0.83 GB`, `16.64%`) account for `63.6%` of all TreeDB overwrite allocations.
  2. `valuelog.getDecodeScratch` / `growRealloc` (`229.9 MB`, `54.8%` of TreeDB cold-scan allocs) indicates per-read decode scratch growth during cold `value_vlog` frame reads.

---

## 7. Reproduction Commands

### Unit & Smoke Validation Gates
```sh
go vet -trimpath ./cmd/dam_zipf_wa_bench/...
go test -trimpath -race -count=1 ./cmd/dam_zipf_wa_bench/...
CGO_ENABLED=0 go build -trimpath -o /tmp/dam_zipf_bin ./cmd/dam_zipf_wa_bench
```

### Out-of-RAM Bare-Metal Execution (Linux cgroup v2 `MemoryMax=2G, MemorySwapMax=0`)
```sh
# 1. Verify cgroup v2 enforcement
systemd-run --user --scope -p MemoryMax=2G -p MemorySwapMax=0 python3 -c '
cg = open("/proc/self/cgroup").readline().strip().split(":", 2)[2]
print("memory.max=", open("/sys/fs/cgroup" + cg + "/memory.max").read().strip())
print("memory.swap.max=", open("/sys/fs/cgroup" + cg + "/memory.swap.max").read().strip())
'

# 2. Example s=0.99 arm (TreeDB ProfileNoWALFast; repeat for s in 0.0 0.5 0.8 0.99 1.2 and engine=pebble)
RUN="systemd-run --user --scope -q -p MemoryMax=2G -p MemorySwapMax=0 env GOMEMLIMIT=1400MiB"

$RUN /tmp/dam_zipf_bin -mode=baseload -engine=treedb -wal-mode=nowal \
  -dir=/tmp/dam_zipf_tdb_0_99 -keys=6000000 -batch-size=1000 \
  -treedb-flush-threshold=67108864 -treedb-leaf-cache-entries=8192

/tmp/dam_zipf_bin -mode=fadvise -dir=/tmp/dam_zipf_tdb_0_99

$RUN /tmp/dam_zipf_bin -mode=overwrite -engine=treedb -wal-mode=nowal \
  -dir=/tmp/dam_zipf_tdb_0_99 -keys=6000000 -w-ops=2000000 -batch-size=1000 -s=0.99 -seed=42 \
  -treedb-flush-threshold=67108864 -treedb-leaf-cache-entries=8192 \
  -point-reads=20000 -verify-manifest=/tmp/dam_zipf_tdb_0_99_verify.bin

/tmp/dam_zipf_bin -mode=fadvise -dir=/tmp/dam_zipf_tdb_0_99

$RUN /tmp/dam_zipf_bin -mode=coldread -engine=treedb -wal-mode=nowal \
  -dir=/tmp/dam_zipf_tdb_0_99 -keys=6000000 -seed=42 \
  -treedb-flush-threshold=67108864 -treedb-leaf-cache-entries=8192 \
  -scan-count=10000 -scan-len=50 -point-reads=20000 \
  -verify-manifest=/tmp/dam_zipf_tdb_0_99_verify.bin

# 3. Clean up multi-GiB DB directories immediately after recording metrics
rm -rf /tmp/dam_zipf_*
```
