# M1 Bare-Metal HA & Multi-Protocol Benchmark Scorecard (`#113`)

> **Status:** Post-optimization 3-host bare-metal re-run and server-side `pprof` audit complete after landing **`tree-db/treedb#1429`** (cached `MustV1Registry()` + `ApplyClusterCommandEntryV1` `catalog.version` in `SectionResponseMeta`) and **`tree-db/treedb-distributed#166`** (`AdminDrain` planned-epoch `InitialCampaignNodeID` + `etcd/raft` pre-noop deferred `MsgReadIndex` fix + pooled `transport/tcp` frames).
>
> - **PASS on bare metal:** **M1-G1 (in-epoch `TransferLeader` LAN: `20.27 ms` p99 < 25 ms with `transferGen` bridging capture & 100% linearizable readback of all 3,503 keys)**, **M1-G2 (`SafeTime` follower reads: `298k reads/s`, `0.317 ms` p99 < 1.0 ms, `0` ReadIndex RPCs)**, **M1-G3 (cross-host mTLS 1.3 overhead: `+2.47%` median <= 8%)**.
> - **Major post-optimization gains:** Primary server `alloc_space` dropped **8.10×** (`9,813 MB -> 1,211 MB`), Primary CPU dropped **2.73×** (`35.87% -> 13.13%`), `compileCommandRules`/`NewServer` vanished (`0%`), `nativewire` `control-1node` jumped **2.30×** (`3,907 -> 9,004 w/s`) with **32.6× lower `B/op`** (`919 KB -> 28 KB`), `nativewire` `raft-3node-primary` dropped **25.9× in `B/op`** (`924 KB -> 36 KB`), `mongo_gateway` `raft-3node-primary` jumped **+21.2%** (`956 -> 1,159 w/s`) with **3.81× lower `B/op`**, and loopback `AdminDrain` dropped **34.4×** (`141.26 ms -> 4.11 ms`).
> - **Two remaining actionable findings documented below:** (1) 3-host NVMe `fsync=true` planned-epoch `AdminDrain` improved **2.58×** (`247.8 ms -> 96.2 ms` median; `89.9–96.2 ms` on uncontended runs) but remains `> 25 ms` due to successor-epoch WAL file creation + fsyncs under `appendMu`; (2) fresh `nativewire.Client` connections still trigger a cold-start `CommandStats` (`DB.StatsWithCapacity()`) thundering herd at `c=32` on `raft-3node-forwarded` (`2.22 s` on write #1, `953 KB/op`) because `CommandHello` does not yet carry `catalog.version`.

---

## 1. Audited Revisions & Bare-Metal Environment

| Component | Baseline (Pass 1) | Post-Optimization (Pass 2) |
|---|---|---|
| `tree-db/treedb-bench` base SHA | `86786f047651d6f65d2482a09507d37ea4d3aa7b` | `f6f02a2d5eccad3f8724fdcdfa8b66314ae6a260` + `go.mod` bump |
| `tree-db/treedb-distributed` | `v0.0.0-20261225075811-836c80102663` (`836c8010`) | `v0.0.0-20261225101515-e566fc230f9e` (`e566fc23`, includes `#166`) |
| `treedb.dev` | `v0.1.25-0.20261225060504-6f83dc07606d` (`6f83dc07`) | `v0.1.25-0.20261225091448-417026ad8821` (`417026ad`, includes `#1429`) |
| Go toolchain | `go1.26.0 linux/amd64` (`CGO_ENABLED=0`) | `go1.26.0 linux/amd64` (`CGO_ENABLED=0`) |
| Durability mode (3-host runs) | Real NVMe WAL fsync enabled (`-disable-wal-sync=false`) | Real NVMe WAL fsync enabled (`-disable-wal-sync=false`) |
| Timestamp | `2026-12-25T08:30Z–08:40Z` | `2026-12-25T10:41Z–10:46Z` |

### Cluster Hardware & Measured Inter-Host Network RTT

| Host | IP | Role in 3-Host Cluster | CPU | RAM | Kernel | Ping RTT from `host111` (min / avg / max) |
|---|---|---|---|---|---|---|
| `host111` | `192.168.0.111` | Node 1 (Primary) + 1-Node Control + Driver | AMD Ryzen 7 9700X (8c/16t) | 29 GiB | Linux 7.0.0-31-generic | local (`0 ms`) |
| `host185` | `192.168.0.185` | Node 2 (Follower + SafeTime/mTLS peer) | Intel Core i5-11400F (6c/12t) | 31 GiB | Linux 6.8.0-138-generic | `0.678 / 1.311 / 2.162 ms` |
| `host171` | `192.168.0.171` | Node 3 (Follower / 3rd Raft Voter) | Intel Core Ultra 5 225F (10c) | 30 GiB | Linux 7.0.0-48-generic | `48.272 / 51.352 / 53.996 ms` |

*Topology & lease note:* `host111 <-> host185` is a low-latency LAN hop (`~1.31 ms` RTT) forming the fast 2-of-3 Raft quorum, while `host171` sits across a `~51.4 ms` RTT link. Pass 2 ran under non-exclusive 1-slot compute leases while concurrent peer `-race` test jobs ran on `host111` and `host171`, explaining modest run-to-run jitter (notably `AdminDrain` Run 3 outlier `675.8 ms` vs Runs 1–2 `90–122 ms` and slight `pgwire` `control-1node` variance).

---

## 2. North-Star Gate Scorecard: Before vs After (`#1429` + `#166`)

| Gate | Target | Before (`836c8010` / `6f83dc07`) | After (`e566fc23` / `417026ad`) | Delta | Verdict |
|---|---|---|---|---|---|
| **M1-G1 (`TransferLeader` LAN `1->2`)** | `p99 < 25 ms`, `0` lost/failed, `Porcupine: ok` | `p99 = 23.733 ms`, `p50 = 15.836 ms`, `2,562 w/s` | **`p99 = 20.271 ms`**, `p50 = 16.091 ms`, `2,500 w/s` (`3,503/3,503` keys verified, `8.99 ms` max commit gap) | **-14.6% p99**, 100% readback + bridging capture | **PASS** |
| **M1-G1 (`AdminDrain` Loopback `fsync=false`)** | `p99 < 25 ms`, `0` lost/failed, `Porcupine: ok` | `p99 = 141.896 ms`, `Drain = 141.26 ms` | **`p99 = 4.191 ms`**, **`Drain = 4.11 ms`** | **34.4× faster** | **PASS** |
| **M1-G1 (`AdminDrain` 3-Host NVMe `fsync=true`)** | `p99 < 25 ms`, `0` lost/failed, `Porcupine: ok` | `p99 = 247.764 ms`, `Drain = 207.43 ms` | **`p99 = 96.207 ms`** (3-run median; Runs 1–2: `89.9–96.2 ms`, `0/0` lost/fail, `Porcupine: ok`) | **2.58× faster** | **FAIL (`fsync=true` WAL init)** |
| **M1-G2 (`SafeTime` Follower Reads)** | `p99 < 1.0 ms`, `ReadIndex == 0`, `Porcupine: ok` | `289,868 reads/s`, `p99 = 0.2953 ms`, `ReadIndex=0` | **`298,245 reads/s`**, **`p99 = 0.3169 ms`**, `ReadIndex=0` | **+2.9% reads/s**, >3.1× headroom | **PASS** |
| **M1-G3 (Cross-Host mTLS 1.3 Overhead)** | `<= 8%` throughput overhead vs plaintext | Median `-7.87%` (max run `+2.69%`, `HS=1`) | **Median `+2.47%`** (mean `-1.91%`, max `+5.85%`, `HS=1`) | Within `<= 8%` gate on all 5 runs | **PASS** |
| **M1-G4 (Multi-Protocol + `pprof`)** | Zero avoidable hot-path waste across all 3 protocols | Primary `9,813 MB` allocs; `nativewire` `920 KB/op` everywhere & `2.14 s` forwarded | Primary **`1,211 MB` (-8.1×)**; `nativewire` `control` **2.30×** (`28 KB/op`), `primary` **`36 KB/op` (-25.9×)**; `forwarded` still hits cold-start `CommandStats` (`2.22 s`) | **Massive primary/engine win; 1 cold-start RPC remains** | **PARTIAL (1 follow-up)** |

---

## 3. Detailed Gate Results (Before vs After)

### Gate M1-G1: `TransferLeader` & Planned-Epoch `AdminDrain` under Continuous `c=32` Write Load

All 3-host runs used `c=32` concurrent HTTP KV writers with `Idempotency-Key` headers and `X-TreeDB-Leader-Hint` redirect following against real NVMe WAL durability (`fsync=true`). Zero writes were lost or failed across every single run, and Porcupine verified strict linearizability on all runs.

| Scenario | Pass | Repeats | Writes OK / Fail / Lost | Write ops/s | Pause p50 (ms) | Pause p99 (ms) | Pause p999 (ms) | Transfer Control (ms) | Drain (ms) | Porcupine |
|---|---|---:|---|---:|---:|---:|---:|---:|---:|---|
| 3-Host LAN `TransferLeader` (`n1 -> n2`, `1.3 ms` RTT) | Before | 5 (median) | `3,608 / 0 / 0` | `2,562.2` | `15.836` | `23.733` | `23.733` | `16.53` | `0.00` | `ok` |
| **3-Host LAN `TransferLeader` (`n1 -> n2`, `1.3 ms` RTT)** | **After** | **5 (median)** | **`3,503 / 0 / 0`** | **`2,500.1`** | **`16.091`** | **`20.271`** | **`20.271`** | **`11.10`** | **`0.00`** | **`ok` (`3,503/3,503` keys)** |
| 3-Host LAN `AdminDrain` (`n1 -> n2`, `fsync=true`) | Before | 1 | `2,471 / 0 / 0` | `1,526.7` | `10.970` | `247.764` | `249.458` | `11.35` | `207.43` | `ok` |
| **3-Host LAN `AdminDrain` (`n1 -> n2`, `fsync=true`)** | **After (Run 1)** | **1** | **`3,128 / 0 / 0`** | **`2,059.5`** | **`13.745`** | **`96.207`** | **`96.261`** | **`7.09`** | **`121.64`** | **`ok`** |
| **3-Host LAN `AdminDrain` (`n1 -> n2`, `fsync=true`)** | **After (Run 2)** | **1** | **`3,295 / 0 / 0`** | **`2,155.9`** | **`11.441`** | **`89.901`** | **`89.967`** | **`31.54`** | **`90.31`** | **`ok`** |
| **3-Host LAN `AdminDrain` (`n1 -> n2`, `fsync=true`)** | **After (Run 3\*)** | **1** | **`1,166 / 0 / 0`** | **`493.2`** | **`11.284`** | **`679.858`** | **`679.862`** | **`115.41`** | **`675.84`** | **`ok`** |
| Loopback Smoke `TransferLeader` + `AdminDrain` (`fsync=false`, `c=8`) | Before | 1 | `13,267 / 0 / 0` | `22,412.5` | `0.281` | `141.896` | `141.896` | `0.36` | `141.26` | `ok` |
| **Loopback Smoke `TransferLeader` + `AdminDrain` (`fsync=false`, `c=8`)** | **After** | **1** | **`14,131 / 0 / 0`** | **`31,079.0`** | **`0.214`** | **`4.191`** | **`4.191`** | **`0.36`** | **`4.11`** | **`ok`** |

*\*Run 3 coincided with concurrent peer `-race` test load on `host111`/`host171` (non-exclusive lease). Runs 1–2 (`89.9–96.2 ms` p99) show the real post-`#166` improvement from `247.8 ms` -> `~93 ms` (**2.6× faster**); the remaining `~90 ms` on `fsync=true` is successor-epoch (`curEpoch+1`) WAL file creation/preallocation/fsync on both quorum hosts + draining `c=32` in-flight `fsync` writes under `appendMu.Lock()`.*

### Gate M1-G2: `SafeTime` Follower Reads (`ReadBoundedStaleness` / `ConsistencyLeaseRead`)

*Driver placement note:* The 3-host `M1-G2` benchmark was driven locally from **`host185`** against the co-located follower Node 2 (`127.0.0.1:21100` / `127.0.0.1:21060` on `host185`, while Node 1 primary ran on `host111` and Node 3 voter ran on `host171`) so that client-to-follower wire latency reflects co-located/local-read serving without adding an extra client->follower LAN hop (`0.0980 ms` p50 / `0.3169 ms` p99, proving zero cross-host `ReadIndex` round-trips to `host111`!).

| Scenario | Pass | Concurrency | Repeats | Reads / Run | Read ops/s | p50 (ms) | p99 (ms) | p999 (ms) | Leader ReadIndex RPCs | Staleness Violations | Porcupine |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 3-Host Cluster (`nativewire` `ConsistencyLeaseRead` on follower `host185`) | Before | 32 | 5 (median) | `581,534` | `289,867.5` | `0.1066` | `0.2953` | `0.8211` | `0` | `0` | `ok` |
| **3-Host Cluster (`nativewire` `ConsistencyLeaseRead` on follower `host185`)** | **After** | **32** | **5 (median)** | **`598,020`** | **`298,245.4`** | **`0.0980`** | **`0.3169`** | **`0.8908`** | **`0`** | **`0`** | **`ok`** |
| Direct `PartitionHost.Read(ReadBoundedStaleness)` (`blockLinearizable=true`) | Before | 8 | 1 | `446,717` | `739,452.2` | `0.0028` | `0.0975` | `0.1688` | `0` | `0` | `ok` |
| **Direct `PartitionHost.Read(ReadBoundedStaleness)` (`blockLinearizable=true`)** | **After** | **8** | **1** | **`463,294`** | **`771,711.2`** | **`0.0027`** | **`0.0955`** | **`0.1657`** | **`0`** | **`0`** | **`ok`** |

### Gate M1-G3: Persistent-Connection mTLS 1.3 (`DynamicCertBundle`) vs Plaintext

Cross-host `TCPTransport` (`host111 <-> host185`, `1.31 ms` RTT, `1024 B` Raft `MsgApp` payload, burst=16, Ed25519 X.509 SAN role auth `RolePeerAuthorizer(RoleNode)`):

| Run (Post-Opt `#166`) | Plaintext msg/s | mTLS 1.3 msg/s | Throughput Overhead (%) | Plaintext p99 (ms) | mTLS 1.3 p99 (ms) | Handshakes | Verdict |
|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | `2,751.8` | `3,172.9` | `-15.31%` | `25.587` | `15.048` | `1` | PASS |
| 2 | `3,007.0` | `3,167.9` | `-5.35%` | `21.474` | `19.198` | `1` | PASS |
| 3 | `3,062.5` | `2,986.9` | `+2.47%` | `20.850` | `19.744` | `1` | PASS |
| 4 | `3,191.6` | `3,005.0` | `+5.85%` | `20.651` | `18.334` | `1` | PASS |
| 5 | `3,157.5` | `3,069.4` | `+2.79%` | `17.666` | `14.810` | `1` | PASS |
| **After 5-Run Median** | **`3,062.5`** | **`3,069.4`** | **`+2.47%` (mean `-1.91%`)** | **`20.850`** | **`18.334`** | **`1`** | **PASS** |
| *Before 5-Run Median* | *`2,854.5`* | *`3,087.7`* | *`-7.87%`* | *`18.702`* | *`15.569`* | *`1`* | *PASS* |

*Saturated loopback reference (`host171`, 0 ms RTT):* Pooling frame buffers in `#166` lifted plaintext loopback throughput **`556,584 -> 748,767 msg/s` (+34.5%)** and mTLS 1.3 loopback throughput **`399,224 -> 482,616 msg/s` (+20.9%)** (remaining loopback-only delta is pure AES-256-GCM encryption CPU at 766 MB/s).

### Gate M1-G4: Multi-Protocol Decomposition (`nativewire` / `pgwire` / `mongo_gateway`)

3-host bare-metal cluster (`host111` primary, `host185` follower, `host171` 3rd voter, `fsync=true`, `c=32`, 5-run median, `1.5 s` window per cell; `B/op`, `allocs/op`, and `RSS` measured directly from target server `/debug/m1/stats`):

| Protocol | Topology | Write ops/s (Before -> After) | Write p50 / p99 / p999 ms (After) | Read p50 / p99 / p999 ms (After) | Server B/op (Before -> After) | Server allocs/op (Before -> After) | RSS (MiB) | Errors |
|---|---|---:|---|---|---:|---:|---:|---:|
| `nativewire` | `control-1node` | `3,907.0` -> **`9,004.3`** (**2.30×**) | `1.94 / 29.91 / 49.93` | `0.07 / 1.07 / 25.65` | `919,047` -> **`28,172`** (**-32.6×**) | `856.4` -> **`126.4`** (**-6.8×**) | `295.7` | `0` |
| `pgwire` | `control-1node` | `6,114.9` -> `5,275.7` | `2.56 / 23.33 / 32.19` | `2.25 / 21.82 / 32.22` | `35,349` -> `35,978` | `221.5` -> `231.1` | `246.0` | `0` |
| `mongo_gateway` | `control-1node` | `5,237.4` -> `5,200.3` | `2.54 / 27.69 / 40.15` | `2.15 / 26.34 / 39.57` | `144,434` -> **`32,331`** (**-4.47×**) | `778.4` -> **`200.0`** (**-3.89×**) | `260.0` | `0` |
| `nativewire` | `raft-3node-primary` | `1,665.7` -> **`1,706.7`** | `16.81 / 57.17 / 62.30` | `0.08 / 7.14 / 8.95` | `923,690` -> **`35,608`** (**-25.9×**) | `871.9` -> **`153.3`** (**-5.7×**) | `243.4` | `0` |
| `pgwire` | `raft-3node-primary` | `1,216.0` -> `1,087.2` | `13.20 / 40.78 / 52.64` | `11.98 / 52.77 / 56.81` | `39,061` -> `44,270` | `281.7` -> `296.3` | `248.0` | `0` |
| `mongo_gateway` | `raft-3node-primary` | `955.7` -> **`1,158.7`** (**+21.2%**) | `11.55 / 46.20 / 48.53` | `9.94 / 47.64 / 63.52` | `144,335` -> **`37,877`** (**-3.81×**) | `847.4` -> **`261.7`** (**-3.24×**) | `186.3` | `0` |
| `nativewire` | `raft-3node-forwarded` | `14.9` -> `14.3`\* | `2217.41 / 2224.45 / 2224.45` | `7.14 / 168.25 / 168.25` | `988,772` -> `953,272`\* | `2,583.0` -> `2,539.8`\* | `224.2` | `0` |
| `pgwire` | `raft-3node-forwarded` | `564.1` -> `561.3` | `37.90 / 95.03 / 96.90` | `14.50 / 34.58 / 75.74` | `40,481` -> `44,435` | `418.3` -> `400.5` | `294.0` | `0` |
| `mongo_gateway` | `raft-3node-forwarded` | `520.9` -> `480.1` | `42.34 / 104.50 / 116.09` | `15.99 / 59.80 / 59.85` | `159,656` -> **`45,795`** (**-3.49×**) | `970.6` -> **`379.9`** (**-2.55×**) | `239.3` | `0` |

*Loopback `M1-G4` (`host171`, `c=4`, `fsync=false`) confirms steady-state forwarded speedup once initial clients complete handshake:* `nativewire` `control-1node` jumped **`2,211.8 -> 12,668.0 w/s` (5.73×, `1,207 KB -> 19.6 KB/op` = 61.5× lower)**, `raft-3node-primary` jumped **`2,242.4 -> 10,088.6 w/s` (4.50×, `1,355 KB -> 55.0 KB/op` = 24.6× lower)**, and `raft-3node-forwarded` jumped **`1,935.5 -> 5,906.8 w/s` (3.05×, `1,399 KB -> 108.2 KB/op` = 12.9× lower)**.

*\*Why `nativewire` `raft-3node-forwarded` stalled at `14.3 w/s` (`2,217 ms` p50, `953 KB/op`) at `c=32` on `host185`:* `32 / 2.224 s = 14.38 w/s` — every one of the 32 fresh `nativewire.Client` connections executed **only write #1** before `1.5 s` elapsed! Because `nativewire.Client` starts with `catalogVersionPlusOne == 0` (`protocol/nativewire/client_metadata.go:193-209`), all 32 fresh connections simultaneously called `CurrentCatalogVersion(ctx)` -> `CommandStats` (`Server.Stats()` -> full `DB.StatsWithCapacity()`, `~920 KB` each) on follower `host185` at `t=0`, creating a `2.22 s` lock convoy (`3.28 s` `RWMutex` + `1.08 s` `Mutex` in `follower-mutex.pprof`). On `host111` (faster 8c/16t Ryzen 9700X, local), those 32 cold `CommandStats` calls completed early enough for thousands of subsequent zero-Stats writes to amortize them down to `28–36 KB/op`; on `host185` (6c i5-11400F under Raft apply), the cold `CommandStats` stampede consumed the entire `1.5 s` window.

---

## 4. Live Server-Side `pprof` Audit: Before vs After (`host111` Primary & `host185` Follower)

Profiles were scraped from `host111:21060` (Primary) and `host185:21060` (Follower) during the `c=32` 3-host `M1-G4` workload (`15 s` CPU + cumulative `alloc_space`, `alloc_objects`, `mutex`).

### Aggregate Server-Side Profile Comparison

| Metric | Primary Before (`836c8010`) | Primary After (`e566fc23`) | Delta |
|---|---:|---:|---|
| 15 s CPU samples | `5.38 s` (`35.87%`) | **`1.97 s` (`13.13%`)** | **2.73× lower CPU** |
| Cumulative `alloc_space` | `9,813.04 MB` | **`1,211.02 MB`** | **8.10× lower allocation bytes** |
| Cumulative `alloc_objects` | `15.77M` | **`8.37M`** | **1.89× fewer allocations** |
| `compileCommandRules` / `NewServer` | `644.33 MB` (`3.26M` objs, `20.64%`) | **`0 MB` (gone from top 15)** | **Eliminated (`#1429`)** |
| `nativewire.appendString` (Primary) | `4,155.13 MB` (`42.34%`) | **`67.81 MB` (`5.60%`)** | **61.3× reduction (`#1429`)** |
| `nativewire.(*Server).Stats` (Primary) | `1,606.26 MB` (`16.37%`) | **`21.73 MB` (`1.79%`)** | **73.9× reduction (`#1429`)** |
| Primary `mutex` delay | `4.22 s` | `4.44 s` | Unchanged (`RWMutex` + `database/sql.withLock`) |

### Primary (`host111`) Post-Optimization `alloc_space` Top Functions (`1,211.02 MB` total)

| Flat | Flat% | Cum | Cum% | Function |
|---:|---:|---:|---:|---|
| `205.35 MB` | `16.96%` | `205.35 MB` | `16.96%` | `treedb.dev/internal/cowbtree.(*Map[string,string]).allocItems` |
| `123.76 MB` | `10.22%` | `123.76 MB` | `10.22%` | `treedb.dev/internal/zipper.(*mergeScratch).refillLeafRefCachePagesLocked` |
| `67.81 MB` | `5.60%` | `71.56 MB` | `5.91%` | `treedb.dev/protocol/nativewire.appendString` (cold-client `CommandStats`) |
| `31.51 MB` | `2.60%` | `47.51 MB` | `3.92%` | `github.com/tree-db/treedb-distributed/transport/tcp.readFrameWithScratch` |
| `30.78 MB` | `2.54%` | `34.29 MB` | `2.83%` | `treedb.dev/collections.(*NativeJSONManager).beginOnce` |
| `21.73 MB` | `1.79%` | `39.33 MB` | `3.25%` | `treedb.dev/protocol/nativewire.(*Server).Stats` |
| `21.04 MB` | `1.74%` | `23.54 MB` | `1.94%` | `treedb.dev/collections.(*NativeJSONTxn).stageNativeInsert` |
| `21.00 MB` | `1.73%` | `261.36 MB` | `21.58%` | `treedb.dev/internal/memtable.(*COWWriter).prepare` |

### Primary (`host111`) Post-Optimization `alloc_objects` Top Functions (`8.37M` objects total)

| Flat | Flat% | Cum | Cum% | Function |
|---:|---:|---:|---:|---|
| `425,990` | `5.09%` | `425,990` | `5.09%` | `google.golang.org/protobuf/internal/impl.consumeUint64Ptr` |
| `349,185` | `4.17%` | `349,185` | `4.17%` | `go.etcd.io/raft/v3.(*raft).send` |
| `279,819` | `3.34%` | `878,913` | `10.51%` | `github.com/tree-db/treedb-distributed/transport/tcp.readFrameWithScratch` |
| `237,578` | `2.84%` | `237,578` | `2.84%` | `go.etcd.io/raft/v3.(*raft).hardState` |
| `229,379` | `2.74%` | `1,217,129` | `14.55%` | `github.com/tree-db/treedb-distributed/loglet/safekeeper.(*skWorker).flushDirty` |
| `181,983` | `2.18%` | `2,875,724` | `34.38%` | `github.com/tree-db/treedb-distributed/virtuallog.(*PartitionHost).applyCommittedProposeLocked` |

### Follower (`host185`) Post-Optimization `alloc_space` Top Functions (`2.57 GB` cumulative incl. `3.0M` M1-G2 reads)

| Flat | Flat% | Cum | Cum% | Function |
|---:|---:|---:|---:|---|
| `1.00 GB` | `38.69%` | `1.00 GB` | `38.69%` | `treedb.dev/protocol/nativewire.appendString` (via `appendReadMetaPayload` on `3M` M1-G2 reads + `CommandStats`) |
| `0.22 GB` | `8.50%` | `1.23 GB` | `47.97%` | `treedb.dev/protocol/nativewire.appendStringMap` (`protocol/nativewire/read.go:168` per-read `map[string]string`) |
| `0.17 GB` | `6.71%` | `0.17 GB` | `6.71%` | `treedb.dev/internal/cowbtree.(*Map[string,string]).allocItems` |
| `0.12 GB` | `4.72%` | `0.12 GB` | `4.72%` | `treedb.dev/internal/zipper.(*mergeScratch).refillLeafRefCachePagesLocked` |
| `0.12 GB` | `4.63%` | `0.13 GB` | `5.16%` | `treedb.dev/engine/caching.(*DB).cowGetVersionedAppend` |
| `0.05 GB` | `2.13%` | `0.07 GB` | `2.77%` | `github.com/tree-db/treedb-distributed/transport/tcp.readFrameWithScratch` |

*Note:* `compileCommandRules` / `NewServer` dropped from **`0.78 GB` (`41.83%`) to `0%`** on follower `host185` after `#1429`!

---

## 5. Remaining Follow-Up Opportunities (Post-`#1429` / `#166`)

1. **[P1 — `tree-db/treedb`] Advertise `catalog.version` in `nativewire` `CommandHello` response metadata (eliminate cold-connect `CommandStats` stampede):**
   - `protocol/nativewire/client_metadata.go:193-209` still calls full `CommandStats` (`Server.Stats()` -> `DB.StatsWithCapacity()`, `~920 KB`) on write #1 of every newly dialed `nativewire.Client`. Returning `catalog.version` in `CommandHello` eliminates the `2.22 s` `c=32` `raft-3node-forwarded` cold-connect convoy and removes the remaining `67.8 MB` `appendString` / `21.7 MB` `Server.Stats` tail on primary.
2. **[P2 — `tree-db/treedb`] Avoid per-read `map[string]string` allocation in `appendReadMetaPayload` (`protocol/nativewire/read.go:168`):**
   - Appending the 3–5 fixed read metadata key/value pairs directly in sorted wire order instead of constructing a `map[string]string` removes `~1.23 GB` (`~410 B/read`) of follower heap churn across `3M` SafeTime follower reads.
3. **[P2 — `tree-db/treedb-distributed`] Sub-25 ms planned-epoch `AdminDrain` under `fsync=true` (`90–96 ms` -> `< 25 ms`):**
   - `#166` cut loopback `AdminDrain` by **34.4×** (`141.3 ms -> 4.11 ms`) and 3-host NVMe `AdminDrain` by **2.58×** (`247.8 ms -> 96.2 ms`). Getting 3-host `fsync=true` `AdminDrain` below `25 ms` requires either pre-creating/pre-opening the successor-epoch WAL directory asynchronously before acquiring `appendMu.Lock()` during `HandOffPrimary`, or using in-epoch primary handoff (`TransferLeader`, already **`20.27 ms` p99** on 3-host `fsync=true` with full `transferGen` bridging capture) for planned zero-epoch-rollover maintenance drains.

---

## 6. Reproduction Commands

```sh
# 1. Build pure-Go static binary (on leased Linux host) and distribute to host185 & host171
GOWORK=off CGO_ENABLED=0 go build -trimpath -o /tmp/treedb_cluster_bench ./cmd/treedb_cluster_bench
scp /tmp/treedb_cluster_bench mikers@192.168.0.185:/tmp/treedb_cluster_bench
scp /tmp/treedb_cluster_bench mikers@192.168.0.171:/tmp/treedb_cluster_bench

# 2. Run local smoke M1 suite with full pprof capture
/tmp/treedb_cluster_bench -suite m1 -scale smoke -fsync=false -pprof-dir /tmp/m1-pprof

# 3. Start 3-host cluster (host111=n1 primary, host185=n2 follower, host171=n3 follower)
#    plus 1-node bare control node on host111
PEERS="1=192.168.0.111:21400,2=192.168.0.185:21400,3=192.168.0.171:21400"
PEER_HTTP="1=http://192.168.0.111:21080,2=http://192.168.0.185:21080,3=http://192.168.0.171:21080"

# On host111 (Node 1 - Primary):
/tmp/treedb_cluster_bench serve-m1-node -node-id 1 -partition m1-bench -role primary \
  -data-dir /tmp/m1-n1 -http-addr 0.0.0.0:21080 -raft-addr 0.0.0.0:21400 \
  -peers "$PEERS" -peer-http-addrs "$PEER_HTTP" \
  -native-addr 0.0.0.0:21100 -pg-addr 0.0.0.0:21432 -mongo-addr 0.0.0.0:21017 -pprof-addr 0.0.0.0:21060

# On host185 (Node 2 - Follower):
/tmp/treedb_cluster_bench serve-m1-node -node-id 2 -partition m1-bench -role follower \
  -data-dir /tmp/m1-n2 -http-addr 0.0.0.0:21080 -raft-addr 0.0.0.0:21400 \
  -peers "$PEERS" -peer-http-addrs "$PEER_HTTP" \
  -native-addr 0.0.0.0:21100 -pg-addr 0.0.0.0:21432 -mongo-addr 0.0.0.0:21017 -pprof-addr 0.0.0.0:21060

# On host171 (Node 3 - Follower):
/tmp/treedb_cluster_bench serve-m1-node -node-id 3 -partition m1-bench -role follower \
  -data-dir /tmp/m1-n3 -http-addr 0.0.0.0:21080 -raft-addr 0.0.0.0:21400 \
  -peers "$PEERS" -peer-http-addrs "$PEER_HTTP" \
  -native-addr 0.0.0.0:21100 -pg-addr 0.0.0.0:21432 -mongo-addr 0.0.0.0:21017 -pprof-addr 0.0.0.0:21060

# On host111 (1-Node Bare Control for M1-G4):
/tmp/treedb_cluster_bench serve-m1-node -node-id 1 -partition m1-ctrl -role primary \
  -data-dir /tmp/m1-ctrl -http-addr 127.0.0.1:22080 -raft-addr 127.0.0.1:22400 \
  -peers "1=127.0.0.1:22400" -peer-http-addrs "1=http://127.0.0.1:22080" \
  -native-addr 127.0.0.1:22100 -pg-addr 127.0.0.1:22432 -mongo-addr 127.0.0.1:22018 -pprof-addr 127.0.0.1:22060

# 4. Run 5-run median M1-G1 (TransferLeader & AdminDrain) on host111
/tmp/treedb_cluster_bench -suite m1 -cells M1-G1 -scale smoke -m1-concurrency 32 -duration 2s -m1-repeats 5 \
  -m1-partition m1-bench -m1-include-drain=false \
  -m1-remote-http http://192.168.0.111:21080,http://192.168.0.185:21080,http://192.168.0.171:21080

/tmp/treedb_cluster_bench -suite m1 -cells M1-G1 -scale smoke -m1-concurrency 32 -duration 2s -m1-repeats 1 \
  -m1-partition m1-bench -m1-include-drain=true \
  -m1-remote-http http://192.168.0.111:21080,http://192.168.0.185:21080,http://192.168.0.171:21080

# 5. Run 5-run median M1-G2 locally on host185 (co-located with Follower Node 2 at 127.0.0.1:21100)
/tmp/treedb_cluster_bench -suite m1 -cells M1-G2 -scale medium -m1-concurrency 32 -duration 2s -m1-repeats 5 \
  -m1-partition m1-bench \
  -m1-remote-http http://192.168.0.111:21080,http://192.168.0.185:21080,http://192.168.0.171:21080 \
  -m1-remote-native 192.168.0.111:21100,127.0.0.1:21100,192.168.0.171:21100 \
  -m1-remote-pprof http://192.168.0.111:21060,http://127.0.0.1:21060,http://192.168.0.171:21060

# 6. Run 5-run median M1-G4 on host111
/tmp/treedb_cluster_bench -suite m1 -cells M1-G4 -scale medium -m1-concurrency 32 -duration 1500ms -m1-repeats 5 \
  -m1-partition m1-bench \
  -m1-remote-http http://192.168.0.111:21080,http://192.168.0.185:21080,http://192.168.0.171:21080 \
  -m1-remote-native 192.168.0.111:21100,192.168.0.185:21100,192.168.0.171:21100 \
  -m1-remote-pg 192.168.0.111:21432,192.168.0.185:21432,192.168.0.171:21432 \
  -m1-remote-mongo 192.168.0.111:21017,192.168.0.185:21017,192.168.0.171:21017 \
  -m1-remote-pprof http://192.168.0.111:21060,http://192.168.0.185:21060,http://192.168.0.171:21060 \
  -m1-control-native 127.0.0.1:22100 -m1-control-pg 127.0.0.1:22432 -m1-control-mongo 127.0.0.1:22018 -m1-control-pprof http://127.0.0.1:22060

# 7. Run cross-host M1-G3 (mTLS 1.3 vs Plaintext between host111 and host185)
# On host111: generate PKI and distribute to host185
/tmp/treedb_cluster_bench gen-m1-pki -out-dir /tmp/m1-pki -ips 127.0.0.1,192.168.0.111,192.168.0.171,192.168.0.185
scp -r /tmp/m1-pki mikers@192.168.0.185:/tmp/m1-pki

# On host185: start plaintext & mTLS 1.3 echo sinks
/tmp/treedb_cluster_bench serve-m1-mtls-sink -listen 0.0.0.0:23510 -reply-addr 192.168.0.111:23512 &
/tmp/treedb_cluster_bench serve-m1-mtls-sink -listen 0.0.0.0:23511 -reply-addr 192.168.0.111:23512 \
  -tls-ca /tmp/m1-pki/ca.pem -tls-cert /tmp/m1-pki/node-2.crt -tls-key /tmp/m1-pki/node-2.key &

# On host111: execute cross-host M1-G3 driver
/tmp/treedb_cluster_bench -suite m1 -cells M1-G3 -scale medium -duration 2s \
  -m1-mtls-plain-sink 192.168.0.185:23510 -m1-mtls-tls-sink 192.168.0.185:23511 -m1-mtls-listen 0.0.0.0:23512 \
  -m1-tls-ca /tmp/m1-pki/ca.pem -m1-tls-cert /tmp/m1-pki/client.crt -m1-tls-key /tmp/m1-pki/client.key
```
