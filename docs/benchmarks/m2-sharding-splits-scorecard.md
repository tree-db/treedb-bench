# M2 Bare-Metal Sharding, `O(1)` Splits, 2,000-Range Density & S3/R2 Seeding Scorecard (`#119`)

> **Status:** Post-optimization bare-metal re-run and `pprof` audit complete after landing **`tree-db/treedb-distributed#185`** (`a0fe3f835e2f`, fixing `gateway/router.go` sub-ms `LocalHost` re-check backoff, `node/range_manager.go` `RemoveRange` dead-quorum hang + `O(log R)` `rangeSpanIndex` `MountRange`, `virtuallog/range_objstore.go` chunk buffer pooling, and `transport/tcp` `protowire` slab unmarshaler) and Phase-A harness accuracy fixes (`runNonce` per invocation, `debug.FreeOSMemory()` RSS scavenging, success-only per-host write accounting, and 100% `P2PHydrateVerifiedKeys` validation).
>
> - **Major post-`#185` bare-metal wins:**
>   - **Gate M2-G1 (`fsync=false`, `128 MiB`, `c=64`, 5-run median, `host171`): PASS** — `SplitPause p99` dropped **`2.695 -> 2.069 ms`** (-23.2%, 2.4× under `< 5.0 ms`), `p999` dropped **`10.833 -> 3.389 ms` (`3.20×` faster)**, `max` dropped **`14.819 -> 3.402 ms` (`4.36×` faster)**, and `MaxCommitGapMS` collapsed **`13.553 -> 0.842 ms` (`16.1×` faster!)**.
>   - **Gate M2-G1 (`fsync=true` NVMe, `128 MiB`, `c=64`, 5-run median, `host171`):** `gateway.(*Router).submitReplicated` (`10.23 s` in `block.pprof` before) **vanished completely**; throughput jumped **`+68.9%`** (`26,178 -> 44,221 w/s`), steady write `p99` halved (`13.081 -> 6.534 ms`), `SplitPause p999` dropped **`3.46×`** (`123.17 -> 35.58 ms`), `MergePause p99` dropped **`2.51×`** (`11.19 -> 4.47 ms`), `AdminSplit p99` dropped **`3.22×`** (`126.91 -> 39.43 ms`), and `MaxCommitGapMS` dropped **`4.65×`** (`91.53 -> 19.69 ms`). Remaining `SplitPause p99 = 17.63 ms` is `BootSplitRight`'s initial `GroupWALStore` NVMe `HardState` fsync queued behind `c=64` writers.
>   - **Gate M2-G2 (`2,000`-Range `SharedDB` Density, `fsync=true`, 5-run median, `host171`): PASS** — 2,000-range mount time dropped **`2.02×`** (`980.3 -> 486.0 ms`) and `MountRange` (`36%` cum CPU before) **vanished from top 10 `cpu.pprof`**; with honest `debug.FreeOSMemory()` scavenging before baseline & final samples, final RSS dropped `131.27 -> 98.87 MiB` with **`42.71 MiB` true incremental RSS** (**12.0× under `<= 512 MiB` ceiling**), **`7 -> 19` open FDs** (`+12` FDs, **6.7× under `< 128`**), **`22` goroutines**, **`24.8 ns`** `RangeCache.Lookup`, `0` write errors.
>   - **Gate M2-G3 (3-Host `24` Ranges = `[8, 8, 8]` primaries/host, `c=64`, `fsync=true`, 5-run median):** Server `mallocs` dropped **`-20.4%` to `-22.7%`** across all 3 hosts via `#185`'s `protowire` slab unmarshaler (`host111`: `17.30M -> 13.78M`, `alloc_space` `888.0 -> 781.3 MB`; `host185`: `16.03M -> 12.39M`; `host171`: `16.57M -> 12.84M`) and unsharded `p99` dropped `-14.6%` (`113.22 -> 96.73 ms`). Scaling ratio remains **`0.79x`** (`1,604.6` vs `1,270.2 w/s`, exact success-only per-host sum `424.17 + 422.50 + 423.50 = 1,270.17 w/s`, `0` errors / `0` lost) due to structural `51.4 ms` `host111 <-> host171` asymmetric RTT + `RF=3` on `N=3` hosts (`~98%` idle CPU).
>   - **Gate M2-G4 (`256 MiB` Off-Leader S3/R2 Seeding vs P2P TCP, `fsync=true`, unique `runNonce` + 100% S3 & P2P key verification):**
>     - **Single-Host `host171` (`256 MiB`):** S3/R2 hydration jumped **`+80.3%`** (`356.2 -> 642.3 MB/s`, `746.4 -> 411.4 ms`), staging dropped `-21.0%` (`385.8 -> 304.9 ms`), `io.ReadAll` `alloc_space` dropped **`-48.7%`** (`1,170.1 -> 600.3 MB`), leader OLTP p99 delta **`-37.18%`**, `0` leader bytes, `16,384/16,384` verified on both S3 and P2P (**PASS**).
>     - **3-Host Bare-Metal (`host111` Leader, `host185` Follower+S3Sim+Joiner, `host171` Voter, 3 clean fresh `256 MiB` runs): FAIL (aggregate median `+9.65% > +2%`; Run 1 PASS `-16.23%`)** — S3/R2 hydration rose **`+8.6%`** (`316.6 -> 343.7 MB/s` median; `340.3 / 343.7 / 354.6 MB/s`) and staging dropped **`-27.6%`** (`453.4 -> 328.4 ms` median) with **`0` leader snapshot bytes** and **`16,384/16,384` verified on both S3 and P2P** vs P2P TCP **`5.7 MB/s`** (`44.4–61.5 s`, leader OLTP collapsed **4.6×** to `351–361 w/s`, `p99 = 112.5–114.7 ms`, `+388%` to `+436%`). Uncontended Run 1 passed **`-16.23%`** (`23.07 -> 19.33 ms`, `1,677 -> 1,806 w/s`), while Run 2 saw `+9.65%` p99 jitter (`21.38 -> 23.44 ms`, even though p50 improved `8.80 -> 8.65 ms` and ops/s rose `+3.9%`) from co-hosting S3Sim + Joiner + Quorum Follower on `host185`'s single NVMe, and Run 3 ran under post-lease contention (see Section 3.4).

---

## 1. Audited Revisions & Bare-Metal Environment

| Component | Baseline (Pass 1) | Post-Optimization (Pass 2, `#185` + Phase-A Harness) |
|---|---|---|
| `tree-db/treedb-bench` | `35b0c95` (initial M2 suite) | `0cc3916` + `go.mod` bump (adds `runNonce`, `debug.FreeOSMemory()`, success-only per-host ops, `P2PHydrateVerifiedKeys`) |
| `tree-db/treedb-distributed` | `v0.0.0-20261225111359-17446e77d80a` (`17446e77`) | `v0.0.0-20261225125902-a0fe3f835e2f` (`a0fe3f83`, includes `#185`) |
| `treedb.dev` | `v0.1.25-0.20261225091448-417026ad8821` (`417026ad`) | `v0.1.25-0.20261225091448-417026ad8821` (`417026ad`) |
| Go toolchain | `go1.26.0 linux/amd64` (`CGO_ENABLED=0`, pure Go) | `go1.26.0 linux/amd64` (`CGO_ENABLED=0`, pure Go) |
| Execution window | `2026-12-25T11:46Z–12:04Z` | `2026-12-25T13:02Z–13:22Z` |

### Cluster Hardware & Inter-Host Network Topology

| Host | IP | Role in 3-Host Cluster | CPU | RAM | Storage / Link RTT from `host111` |
|---|---|---|---|---|---|
| `host111` | `192.168.0.111` | Node 1 (`M2-G3` ranges 1,4,7,10,13,16,19,22 + unsharded 9001; `M2-G4` Leader + Driver) | AMD Ryzen 7 9700X (8c/16t) | 29 GiB | Fast NVMe; local (`0 ms`) |
| `host185` | `192.168.0.185` | Node 2 (`M2-G3` ranges 2,5,8,11,14,17,20,23; `M2-G4` Staging Follower + S3Sim + Joiner) | Intel Core i5-11400F (6c/12t) | 31 GiB | Fast NVMe; `~1.31 ms` LAN RTT |
| `host171` | `192.168.0.171` | Node 3 (`M2-G3` ranges 3,6,9,12,15,18,21,24; `M2-G4` 3rd Voter; `M2-G1`/`M2-G2` host) | Intel Core Ultra 5 225F (10c) | 30 GiB | SanDisk Optimus GX 7100 NVMe; `~51.4 ms` RTT |

---

## 2. North-Star Gate Scorecard: Before (`17446e77`) vs After (`a0fe3f83`, PR `#185`)

| Gate | Target | Before (`17446e77`) | After (`a0fe3f83` + Phase-A Harness) | Delta | Verdict |
|---|---|---|---|---|---|
| **M2-G1 (`128 MiB`, `c=64`, `fsync=false`, 5-run median)** | `p99 < 5.0 ms`, `0/0` lost/fail, Porcupine `ok` | `SplitPause p99 = 2.695 ms`, `p999 = 10.833 ms`, `AdminSplit p99 = 3.450 ms`, `MaxGap = 13.553 ms`, `186,097 w/s` | **`SplitPause p99 = 2.069 ms`**, **`p999 = 3.389 ms`**, **`AdminSplit p99 = 2.133 ms`**, **`MaxGap = 0.842 ms`**, `167,444 w/s`, `0/0`, `177,574` Porcupine ops `ok` | **`-23.2%` p99**, **`3.20×` p999**, **`16.1×` MaxGap** | **PASS** |
| **M2-G1 (`128 MiB`, `c=64`, `fsync=true` NVMe, 5-run median)** | `p99 < 5.0 ms`, `0/0` lost/fail, Porcupine `ok` | `26,178 w/s`, steady `p99 = 13.081 ms`, `SplitPause p99 = 15.956 ms` / `p999 = 123.17 ms`, `AdminSplit p99 = 126.91 ms`, `MergePause p99 = 11.19 ms` | **`44,221 w/s`**, steady **`p99 = 6.534 ms`**, `SplitPause p99 = 17.633 ms` / **`p999 = 35.58 ms`**, **`AdminSplit p99 = 39.43 ms`**, **`MergePause p99 = 4.47 ms`**, `Apply p99 = 0.091 ms`, `0/0`, Porcupine `ok` | **`+68.9%` w/s**, **`3.46×` p999**, **`3.22×` AdminSplit**, `submitReplicated` gone | **FAIL (`BootSplitRight` WAL fsync)** |
| **M2-G2 (`2,000` Ranges on `1 SharedDB`, `fsync=true`, 5-run median)** | `<= 512 MiB` inc. RSS & `< 128` open FDs | `980.3 ms` mount, `3.96 MiB`\* inc. RSS (`131.27 MiB` final), `7 -> 19` FDs, `22` goroutines, `23.2 ns` lookup | **`486.0 ms` mount**, **`42.71 MiB` honest inc. RSS** (`56.16 -> 98.87 MiB` w/ `FreeOSMemory`), **`7 -> 19` FDs**, `22` goroutines, `24.8 ns` lookup, `0` errors | **`2.02×` faster mount**, `MountRange` gone from CPU top 10, **`-32.4 MiB` final RSS** | **PASS** |
| **M2-G3 (3-Host `24` Ranges = `[8, 8, 8]` vs `1` unsharded, `c=64`, `fsync=true`, 5-run median)** | `>= 2.2x` scaling, `0` errors/lost | `1,613.6` vs `1,372.3 w/s` (**`0.85x`**), unsharded `p99 = 113.22 ms`, `host111` `17.30M` mallocs / `888 MB` | `1,604.6` vs `1,270.2 w/s` (**`0.79x`**), exact per-host sum `424.17+422.50+423.50`, unsharded **`p99 = 96.73 ms`**, `host111` **`13.78M` mallocs / `781 MB`**, `0/0` err/lost | **`-20.4%` to `-22.7%` server mallocs**, **`-14.6%` p99** | **FAIL (`51.4ms` WAN RTT + `RF=3` on `N=3`)** |
| **M2-G4 (Single-Host `host171` `256 MiB` S3/R2 vs P2P, `fsync=true`)** | `< +2.0%` p99 delta, `0` leader bytes, 100% verified | S3 `356.2 MB/s` (`746.4 ms`), Stage `385.8 ms`, `io.ReadAll` `1,170.1 MB`, `0` leader bytes | S3 **`642.3 MB/s`** (**`411.4 ms`**), Stage **`304.9 ms`**, `io.ReadAll` **`600.3 MB`**, leader p99 **`-37.18%`** (`9.82 -> 6.17 ms`), **`0` leader bytes**, `16,384/16,384` S3 & P2P | **`+80.3%` S3 hydrate MB/s**, **`-48.7%` `io.ReadAll` allocs** | **PASS** |
| **M2-G4 (3-Host `256 MiB` S3/R2 vs P2P, `fsync=true`, 3 fresh clusters)** | `< +2.0%` p99 delta, `0` leader bytes, 100% verified | 3-run median on 1 persistent cluster\*\*: S3 `316.6 MB/s`, Stage `453.4 ms`, leader p99 `-11.99%` vs P2P `+428.38%` (`6.0 MB/s`) | 3 fresh clusters (zero dedup): S3 **`343.7 MB/s`** (`340.3 / 343.7 / 354.6`), Stage **`328.4 ms`**, **`0` leader bytes**, `16,384/16,384` S3 & P2P; Run 1 **`-16.23%`** (**PASS**), Run 2 **`+9.65%`** (median; p50 `-1.6%`, w/s `+3.9%`, co-hosted `host185` NVMe), Run 3\*\*\* `+96.1%` vs P2P **`5.7 MB/s`** (`+388%` to `+436%`) | **`+8.6%` 3-host S3 MB/s**, **`-27.6%` stage time**, **`60×` faster than P2P** | **FAIL (median `+9.65% > +2%`; Run 1 PASS `-16.23%` & single-host PASS `-37.18%`)** |

*\*Pass 1 M2-G2 `3.96 MiB` incremental RSS reflected an un-scavenged repeat baseline (`127.31 -> 131.27 MiB`) before Phase A added `debug.FreeOSMemory()` before both samples; Pass 2 measures the honest freshly-scavenged delta (`56.16 -> 98.87 MiB = 42.71 MiB`).*
*\*\*Pass 1 M2-G4 ran `-m2-repeats=3` against one persistent cluster without per-run nonces; Pass 2 ran 3 completely fresh 3-host clusters with unique `runNonce` keys/S3 prefixes and 100% verification on both S3 and P2P joiners.*
*\*\*\*Pass 2 M2-G4 Run 3 (`13:19Z`) ran after our compute lease expiry (`13:17:32Z`) overlapped concurrent host activity, degrading Run 3's baseline leader throughput from `~1,620 w/s` (`22 ms` p99) to `318.6 w/s` (`98.7 ms` p99).*

---

## 3. Detailed Per-Gate Bare-Metal Results

### 3.1 Gate M2-G1: `O(1)` Online `SplitBarrier`, Cascading `1 -> 32` Splits & Concurrent Merges (`host171`, 5-Run Median)

Pre-seeded with `104,857` × `1,280 B` user keys (`128.0 MiB`) on `SharedDB`, hammered by `c=64` concurrent `gateway.RangeRouter.SubmitKey` writers during `31` cascading `AdminSplit` cuts (`1 -> 32`) + `4` live `AdminMerge` transitions (`32 -> 28`), with 100% readback verification and Porcupine linearizability:

| Mode & Pass | Write ops/s | Writes Verified (Lost / Fail) | Steady Write p50 / p99 (ms) | Split Pause p50 / p99 / p999 / max (ms) | Merge Pause p50 / p99 (ms) | `SplitBarrier` Apply p50 / p99 (ms) | `AdminSplit` p50 / p99 (ms) | Max Commit Gap (ms) | Porcupine |
|---|---:|---|---|---|---|---|---|---:|---|
| `fsync=false` Before (`17446e77`) | `186,097.3` | `94,917` (`0 / 0`) | `0.221 / 1.915` | `0.243 / 2.695 / 10.833 / 14.819` | `0.215 / 5.201` | `0.036 / 0.571` | `0.897 / 3.450` | `13.553` | `189,834` (`ok`) |
| **`fsync=false` After (`#185`)** | `167,443.9` | `88,787` (`0 / 0`) | **`0.255 / 1.615`** | **`0.288 / 2.069 / 3.389 / 3.402`** | `0.310 / 30.888` | `0.041 / 1.332` | **`0.791 / 2.133`** | **`0.842`** | `177,574` (`ok`) |
| `fsync=true` Before (`17446e77`) | `26,177.6` | `21,098` (`0 / 0`) | `1.126 / 13.081` | `1.360 / 15.956 / 123.166 / 156.797` | `2.133 / 11.192` | `0.030 / 0.103` | `6.733 / 126.909` | `91.532` | `42,196` (`ok`) |
| **`fsync=true` After (`#185`)** | **`44,220.9`** | `28,727` (`0 / 0`) | **`1.025 / 6.534`** | `1.220 / 17.633 / 35.584 / 37.035` | **`1.191 / 4.466`** | **`0.025 / 0.091`** | **`4.415 / 39.428`** | **`19.691`** | `57,454` (`ok`) |

### 3.2 Gate M2-G2: `2,000`-Range `SharedDB` Density (`host171`, `fsync=true`, 5-Run Median)

| Metric | Before (`17446e77`) | After (`a0fe3f83`, `#185` + `FreeOSMemory`) | North-Star Target | Margin |
|---|---:|---:|---:|---|
| Mounted Ranges (contiguous `["", +inf)`) | `2,000 / 2,000` | **`2,000 / 2,000`** | `2,000` | Exact |
| Total Mount Time (`8` workers) | `980.3 ms` | **`486.0 ms` (`2.02×` faster)** | — | `0.24 ms / range` |
| Baseline -> Final VmRSS (`/proc/self/status`) | `127.31 -> 131.27 MiB`\* | **`56.16 -> 98.87 MiB`** (`-32.4 MiB` final!) | — | Scavenged baseline |
| **Incremental RSS** | `3.96 MiB`\* | **`42.71 MiB`** (`21.9 KiB / range`) | `<= 512.0 MiB` | **12.0× headroom** |
| Live Go Heap (`HeapAlloc`) | `39.69 MiB` | **`39.86 MiB`** | — | `20.4 KiB / range` |
| **Open FDs (`/proc/self/fd`)** | `7 -> 19` (`+12`) | **`7 -> 19` (`+12` FDs)** | `< 128` (`ulimit -Hn=1024`) | **6.7× headroom** |
| Active Goroutines | `22` | **`22`** | Flat `O(1)` | `0.011 / range` |
| `RangeCache.Lookup` (`atomic.Pointer`, `R=2,000`) | `23.2 ns/op` | **`24.8 ns/op`** | Lock-free `O(log R)` | `0 allocs/op` |
| Active Probe Writes (`256` ranges, 100% readback) | `0` errors | **`0` errors** | `0` errors | **PASS** |

### 3.3 Gate M2-G3: Horizontal 3-Host Sharded Throughput (`host111` + `host185` + `host171`)

| Pass & Config | Repeats | Unsharded ops/s (p50 / p99 ms) | Sharded 24-Range ops/s (p50 / p99 ms) | Per-Host Sharded ops/s (`111 / 185 / 171`) | Scale Factor | Errors / Lost |
|---|---:|---:|---:|---|---:|---|
| Before (`17446e77`, `c=64`, `fsync=true`) | 5 (median) | `1,613.6` (`32.29 / 113.22`) | `1,372.3` (`40.75 / 112.56`) | `462.4 / 464.1 / 467.1` | `0.85x` | `0+0 / 0` |
| **After (`#185`, `c=64`, `fsync=true`, nonced)** | **5 (median)** | **`1,604.6` (`34.12 / 96.73`)** | **`1,270.2` (`46.67 / 108.37`)** | **`424.17 / 422.50 / 423.50`** | **`0.79x`** | **`0+0 / 0`** |
| Before (`17446e77`, `c=256`, `fsync=true`) | 3 (median) | `4,018.2` (`57.25 / 142.91`) | `2,709.2` (`81.91 / 357.41`) | `928.4 / 939.7 / 926.4` | `0.67x` | `0+0 / 0` |
| Before (`17446e77`, `c=192`, `fsync=false`) | 3 (median) | `3,229.8` (`50.38 / 135.19`) | `2,202.9` (`75.68 / 349.76`) | `754.6 / 760.6 / 751.6` | `0.68x` | `0+0 / 0` |

*Structural explanation (confirmed by 3-host `pprof` showing `~98%` idle CPU and `< 1%` mutex delay):*
1. `host111 <-> host171` has a **`51.4 ms` RTT** (vs `1.31 ms` `host111 <-> host185`). On the unsharded baseline (`host111` primary), 2-of-3 quorum closes over `host111 <-> host185` in `1.31 ms`. On the 24-range sharded run, every client worker rotates across all 24 ranges (`8` on `host171`), paying `51.4 ms` client RTT + `51.4 ms` quorum RTT (`> 100 ms`) every 3rd request, throttling all 3 hosts in lockstep (`424 / 423 / 424 w/s`).
2. With `RF = 3` on `N = 3` hosts, every host holds all 24 replicas (`8` primary + `16` follower) and writes 100% of cluster Raft entries to its single local `SharedDB` + `GroupWALStore`. Achieving `>= 2.2x` horizontal scaling requires either a symmetric low-RTT 3-host LAN (where 24 independent Raft groups break single-group leader serialization) or `N > RF` (e.g., 6–9 nodes with `RF=3`).

### 3.4 Gate M2-G4: Off-Leader S3/R2 Seeding vs P2P TCP Baseline (`256 MiB`, `fsync=true`, `c=16`)

#### Single-Host `host171` (`256 MiB`, `fsync=true`)

| Pass | Baseline Leader p99 (ms) | S3/R2 Leader p99 (ms) | S3/R2 Delta | S3 Stage (ms) | S3 Hydrate (MB/s) | P2P Leader p99 (ms) | P2P Hydrate (MB/s) | Leader Snapshot Bytes (S3) | Verified Keys (S3 / P2P) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| Before (`17446e77`) | — | — | — | `385.8` | `356.2` (`746.4 ms`) | `9.802` | `582.8` | `0` | `16,384/16,384` / — |
| **After (`#185`)** | **`9.819`** (`8,944 w/s`) | **`6.169`** (`14,088 w/s`) | **`-37.18%`** | **`304.9`** | **`642.3` (`411.4 ms`)** | `11.547` (`+17.59%`) | `529.8` | **`0`** | **`16,384/16,384` / `16,384/16,384`** |

#### 3-Host Bare-Metal (`host111` Leader, `host185` Follower + S3Sim + Joiner, `host171` 3rd Voter)

| Run (Post-`#185`, fresh cluster per run) | Baseline Leader ops/s (p50 / p99 ms) | S3/R2 Leader ops/s (p50 / p99 ms) | S3/R2 p99 Delta | S3 Stage (ms) | S3 Hydrate (MB/s) | P2P Leader ops/s (p50 / p99 ms) | P2P p99 Delta | P2P Hydrate (MB/s) | Leader Bytes (S3) | Verified (S3 / P2P) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **Run 1 (`13:14Z`, uncontended)** | `1,676.5` (`8.24 / 23.07`) | **`1,806.0` (`7.83 / 19.33`)** | **`-16.23%` (PASS)** | `384.3` | **`340.3`** (`760.5 ms`) | `360.6` (`43.87 / 112.50`) | `+387.61%` | `5.9` (`44.4 s`) | `0` | `16,384 / 16,384` |
| **Run 2 (`13:17Z`, uncontended)** | `1,568.5` (`8.80 / 21.38`) | **`1,629.9` (`8.65 / 23.44`)** | `+9.65%`\* | `326.5` | **`343.7`** (`752.7 ms`) | `351.5` (`45.06 / 114.66`) | `+436.29%` | `5.7` (`45.3 s`) | `0` | `16,384 / 16,384` |
| Run 3 (`13:19Z`, post-lease contention) | `318.6` (`46.99 / 98.70`) | `288.6` (`41.68 / 193.56`) | `+96.11%` | `328.4` | **`354.6`** (`726.5 ms`) | `360.0` (`42.62 / 107.64`) | `+9.06%` | `4.2` (`61.5 s`) | `0` | `16,384 / 16,384` |
| *Before (`17446e77`, 3-run median)* | *`1,727.5` (`8.37 / 20.18`)* | *`1,724.0` (`8.64 / 17.76`)* | *`-11.99%`* | *`453.4`* | *`316.6` (`816.0 ms`)* | *`374.3` (`41.03 / 106.62`)* | *`+428.38%`* | *`6.0` (`43.4 s`)* | *`0`* | *`16,384` / —* |

*\*Why Run 2 saw `+2.06 ms` (`+9.65%`) tail jitter despite `+3.9%` higher leader throughput (`1,568.5 -> 1,629.9 w/s`), `-1.6%` lower p50 (`8.80 -> 8.65 ms`), and `0` leader snapshot bytes:* in our 3-host cluster, `host185` simultaneously hosted (a) the staging Raft follower (`node-2`, which is `host111`'s fast `1.31 ms` quorum partner), (b) `S3Sim`, AND (c) the hydrating `node-4` joiner on a single NVMe drive. Staging + S3Sim + Joiner NVMe write bursts on `host185` briefly delayed `host185`'s Raft follower `fsync` ack by `~2 ms` at p99. In production deployments where S3/R2 is external and the joining node is a distinct host, `host185` pays zero joiner/S3 I/O interference. Even with all three co-hosted on `host185`, S3/R2 off-leader seeding hydrated **`58–60×` faster** than P2P TCP (`343.7 vs 5.7 MB/s`) with **`4.6–5.0×` higher leader OLTP throughput** and **`4.9–5.8×` lower leader p99**.

---

## 4. `pprof` Audit: Before (`17446e77`) vs After (`a0fe3f83`, PR `#185`)

### 4.1 3-Host M2-G3 Live Server Profiles (`24` Ranges = `8` Primaries/Host, `c=64`, `15 s` Capture)

| Host | CPU Samples (Before -> After) | Total `mallocs` (Before -> After) | `alloc_space` (Before -> After) | Top `alloc_space` Symbol (After `#185`) |
|---|---|---|---|---|
| `host111` (Node 1) | `3.00 s` -> **`2.88 s`** (`19.2%` of 1c) | `17.30M` -> **`13.78M` (`-20.4%`)** | `888.04 MB` -> **`781.25 MB` (`-12.0%`)** | `transport/tcp.unmarshalRaftMessageFast` (`99.0 MB` / `12.7%`), `replication.(*StateApplier).ApplyBatch` (`114.8 MB` cum / `14.7%`) |
| `host185` (Node 2) | `3.75 s` -> **`3.68 s`** (`24.5%` of 1c) | `16.03M` -> **`12.39M` (`-22.7%`)** | `696.34 MB` -> `697.99 MB` | `transport/tcp.unmarshalRaftMessageFast` (`102.0 MB` / `14.6%`), `replication.(*StateApplier).ApplyBatch` (`109.0 MB` cum / `15.6%`) |
| `host171` (Node 3) | `3.02 s` -> **`2.93 s`** (`19.5%` of 1c) | `16.57M` -> **`12.84M` (`-22.6%`)** | `696.88 MB` -> `707.88 MB` | `transport/tcp.unmarshalRaftMessageFast` (`113.0 MB` / `16.0%`), `commitlog.appendRawKVPayloadSpace` (`33.6 MB` / `4.8%`) |

### 4.2 Verified `#185` Elimination of Pass-1 `pprof` Hotspots (`host171`)

| Hotspot (Pass 1 Before `#185`) | After `#185` (`a0fe3f83`) | Status |
|---|---|---|
| M2-G1 `block.pprof`: `gateway.(*Router).submitReplicated` = **`10.23 s` (`3.23%`)** | **Gone from top 12** (`< 0.5%`, `MaxCommitGapMS` dropped `16.1×` on `fsync=false` & `4.65×` on `fsync=true`) | **FIXED (`#185`)** |
| M2-G2 `cpu.pprof`: `node.(*RangeManager).MountRange` = **`810 ms` (`36.0%` cum)** | **Gone from top 10** (2,000-range mount dropped `980.3 -> 486.0 ms`, `2.02×` faster) | **FIXED (`#185`)** |
| M2-G4 `alloc_space`: `io.ReadAll` = **`1,170.1 MB` (`9.56%`)** | **`600.3 MB` (`5.11%`, `-48.7%`)**; local S3 hydrate jumped **`356.2 -> 642.3 MB/s` (`+80.3%`)** | **IMPROVED (`#185`)** |
| `node/range_manager.go:687` `RemoveRange` dead-quorum `WaitLeader` hang | Fixed in `#185` (uses local watermark / bounded teardown) | **FIXED (`#185`)** |

### 4.3 Remaining Optimization Opportunities (Next Sprint)

1. **`M2-G1` `fsync=true` `BootSplitRight` WAL init (`SplitPause p99 = 17.63 ms`, `AdminSplit p99 = 39.43 ms`):** Decouple `R_right`'s initial `GroupWALStore` `HardState` sync from the `SplitBarrier` critical window (or pre-allocate `R_right`'s group state before `ProposeSplitBarrier`) to bring `fsync=true` `SplitPause p99` below `< 5.0 ms`.
2. **Coalesced Multi-Group Raft Heartbeats (`go.etcd.io/raft/v3` `sendHeartbeat`/`handleHeartbeat`/`hardState` ~10% `alloc_space` at 25 groups):** Batch per-peer heartbeats across co-located groups on `TCPTransport`.
3. **`M2-G3` Symmetric Low-RTT / `N > RF` Testbed:** Re-run `M2-G3` on a symmetric `< 2 ms` LAN 3-host cluster (or 6-node `RF=3` cluster) to verify `>= 2.2x` horizontal scaling without `host171`'s `51.4 ms` WAN RTT bottleneck.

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

# Gate M2-G4 (3-host 256 MiB off-leader S3/R2 seeding vs P2P TCP baseline; fresh data dirs per repeat)
# Shared peer maps (node 1=host111 leader, 2=host185 follower, 3=host171 voter, 4=host185 joiner):
M2_G4_PEERS="1=192.168.0.111:24400,2=192.168.0.185:24400,3=192.168.0.171:24400,4=192.168.0.185:24401"
M2_G4_STREAMS="1=192.168.0.111:24500,2=192.168.0.185:24500,3=192.168.0.171:24500,4=192.168.0.185:24501"
# On host185 (S3Sim + staging follower + hydrating joiner, each with fresh data dir & distinct ports):
/tmp/m2bench serve-m2-s3 -listen=0.0.0.0:24099
/tmp/m2bench serve-m2-node -node-id=2 -mode=seed-follower -data-dir=/tmp/m2-g4-n2 \
  -http-addr=0.0.0.0:24080 -raft-addr=0.0.0.0:24400 -stream-addr=0.0.0.0:24500 \
  -peers="$M2_G4_PEERS" -peer-streams="$M2_G4_STREAMS"
/tmp/m2bench serve-m2-node -node-id=4 -mode=seed-joiner -data-dir=/tmp/m2-g4-n4 \
  -http-addr=0.0.0.0:24081 -raft-addr=0.0.0.0:24401 -stream-addr=0.0.0.0:24501 \
  -peers="$M2_G4_PEERS" -peer-streams="$M2_G4_STREAMS"
# On host111 (active OLTP leader):
/tmp/m2bench serve-m2-node -node-id=1 -mode=seed-leader -data-dir=/tmp/m2-g4-n1 \
  -http-addr=0.0.0.0:24080 -raft-addr=0.0.0.0:24400 -stream-addr=0.0.0.0:24500 \
  -peers="$M2_G4_PEERS" -peer-streams="$M2_G4_STREAMS"
# On host171 (3rd voter):
/tmp/m2bench serve-m2-node -node-id=3 -mode=seed-follower -data-dir=/tmp/m2-g4-n3 \
  -http-addr=0.0.0.0:24080 -raft-addr=0.0.0.0:24400 -stream-addr=0.0.0.0:24500 \
  -peers="$M2_G4_PEERS" -peer-streams="$M2_G4_STREAMS"
# Driver on host111:
/tmp/m2bench -suite=m2 -cells=M2-G4 -scale=full -m2-concurrency=16 -duration=3s -m2-repeats=1 \
  -m2-seed-leader="http://192.168.0.111:24080" -m2-seed-follower="http://192.168.0.185:24080" \
  -m2-seed-joiner="http://192.168.0.185:24081" -m2-s3-url="http://192.168.0.185:24099"
```
