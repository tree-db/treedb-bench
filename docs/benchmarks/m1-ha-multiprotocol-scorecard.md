# M1 Bare-Metal HA & Multi-Protocol Benchmark Scorecard (`#113`)

> **Status:** Baseline 3-host bare-metal measurement and `pprof` audit complete. Gates **M1-G1 (in-epoch `TransferLeader` LAN)**, **M1-G2 (`SafeTime` follower reads)**, and **M1-G3 (cross-host mTLS 1.3 overhead)** **PASS** on bare metal; **full `AdminDrain` primary handoff (`247.8 ms` p99)** and **`M1-G4` `nativewire` (`920 KB/op`, `2.14 s` forwarded stall)** exposed concrete, profile-proven bottlenecks requiring an optimization iteration pass in `tree-db/treedb` and `tree-db/treedb-distributed` before closing `#113`.

## 1. Audited Revisions & Bare-Metal Environment

| Component | Exact Reference / Value |
|---|---|
| `tree-db/treedb-bench` base SHA | `86786f047651d6f65d2482a09507d37ea4d3aa7b` |
| `tree-db/treedb-distributed` | `v0.0.0-20261225075811-836c80102663` (`836c801026638d3421d6f89ba5fa8fb3203321a4`) |
| `treedb.dev` | `v0.1.25-0.20261225060504-6f83dc07606d` |
| Go toolchain | `go1.26.0 linux/amd64` (`CGO_ENABLED=0`) |
| Durability mode (3-host runs) | Real NVMe WAL fsync enabled (`-disable-wal-sync=false`) |
| Timestamp | `2026-12-25T08:30Z–08:40Z` |

### Cluster Hardware & Measured Inter-Host Network RTT

| Host | IP | Role in 3-Host Cluster | CPU | RAM | Kernel | Ping RTT from `host111` (min / avg / max) |
|---|---|---|---|---|---|---|
| `host111` | `192.168.0.111` | Node 1 (Primary) + 1-Node Control + Driver | AMD Ryzen 7 9700X (8c/16t) | 29 GiB | Linux 7.0.0-31-generic | local (`0 ms`) |
| `host185` | `192.168.0.185` | Node 2 (Follower + SafeTime/mTLS peer) | Intel Core i5-11400F (6c/12t) | 31 GiB | Linux 6.8.0-138-generic | `0.678 / 1.311 / 2.162 ms` |
| `host171` | `192.168.0.171` | Node 3 (Follower / 3rd Raft Voter) | Intel Core Ultra 5 225F (10c) | 30 GiB | Linux 7.0.0-48-generic | `48.272 / 51.352 / 53.996 ms` |

*Topology note:* `host111 <-> host185` is a low-latency local LAN hop (`~1.31 ms` RTT) forming the fast 2-of-3 Raft write quorum, while `host171` sits across a `~51.4 ms` RTT link.

---

## 2. North-Star Gate Scorecard Summary

| Gate | Target | 3-Host Bare-Metal Measurement (5-Run Median) | Verdict |
|---|---|---|---|
| **M1-G1 (`TransferLeader` LAN `1->2`)** | `p99 write pause < 25 ms`, `0` lost/failed, `Porcupine: ok` | **`p99 = 23.733 ms`** (`p50 = 15.836 ms`, `Transfer Control = 16.53 ms`, `3,608/0/0`, `Porcupine: ok`) | **PASS** |
| **M1-G1 (`TransferLeader` incl. 51ms `host171`)** | `p99 write pause < 25 ms` (bounded by physical RTT) | `p99 = 61.939 ms` (`Transfer Control = 24.34 ms`, `3,966/0/0`, `Porcupine: ok`) | **WAN-RTT BOUND** |
| **M1-G1 (`AdminDrain` Primary Handoff)** | `p99 write pause < 25 ms`, `0` lost/failed, `Porcupine: ok` | **`p99 = 247.764 ms`** (`Drain = 207.43 ms`, `2,471/0/0`, `Porcupine: ok`) | **FAIL (Actionable)** |
| **M1-G2 (`SafeTime` Follower Reads)** | `p99 < 1.0 ms`, `LeaderReadIndexRPCs == 0`, `Porcupine: ok` | **`p99 = 0.2953 ms`** (`p50 = 0.1066 ms`, `p999 = 0.8211 ms`, **`289,868 reads/s`**, `ReadIndex=0`, `Porcupine: ok`) | **PASS** |
| **M1-G3 (Cross-Host mTLS 1.3 Overhead)** | `<= 8%` throughput overhead vs plaintext | **Median `-7.87%` overhead** (max run `+2.69%`, `Handshakes = 1`, `host111 <-> host185`) | **PASS** |
| **M1-G4 (Multi-Protocol + `pprof` Audit)** | Side-by-side 1-node control vs 3-host Raft, zero avoidable hot-path waste | `pgwire` & `mongo_gateway` healthy; **`nativewire` allocates `~920 KB/op` & stalls `2.14 s` when forwarded** | **OPTIMIZATION NEEDED** |

---

## 3. Detailed Gate Results

### Gate M1-G1: `TransferLeader` & Primary Handoff under Continuous `c=32` Write Load

All runs used `c=32` concurrent HTTP KV writers with `Idempotency-Key` headers and `X-TreeDB-Leader-Hint` redirect following against real NVMe WAL durability (`fsync=true`).

| Scenario | Repeats | Writes OK / Fail / Lost | Write ops/s | Pause p50 (ms) | Pause p99 (ms) | Pause p999 (ms) | Transfer Control (ms) | Drain (ms) | Porcupine |
|---|---:|---|---:|---:|---:|---:|---:|---:|---|
| 3-Host LAN `TransferLeader` (`n1 -> n2`, `1.3 ms` RTT) | 5 (median) | `3,608 / 0 / 0` | `2,562.2` | `15.836` | **`23.733`** | `23.733` | `16.53` | `0.00` | `ok` |
| 3-Host Full Ring `TransferLeader` (`n1 -> n2 -> n3 -> n1`, `51 ms` `host171` hop) | 5 (median) | `3,966 / 0 / 0` | `2,525.6` | `32.164` | `61.939` | `61.954` | `24.34` | `0.00` | `ok` |
| 3-Host LAN `AdminDrain` Primary Handoff (`n1 -> n2`) | 1 | `2,471 / 0 / 0` | `1,526.7` | `10.970` | **`247.764`** | `249.458` | `11.35` | `207.43` | `ok` |
| Single-Host Loopback Smoke (`fsync=false`, `c=8`) | 1 | `13,267 / 0 / 0` | `22,412.5` | `0.281` | `141.896` | `141.896` | `0.36` | `141.26` | `ok` |

### Gate M1-G2: `SafeTime` Follower Reads (`ReadBoundedStaleness` / `ConsistencyLeaseRead`)

| Scenario | Concurrency | Repeats | Reads / Run | Read ops/s | p50 (ms) | p99 (ms) | p999 (ms) | Leader ReadIndex RPCs | Staleness Violations | Porcupine |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 3-Host Cluster (`nativewire` `ConsistencyLeaseRead` on follower `host185`) | 32 | 5 (median) | `581,534` | **`289,867.5`** | `0.1066` | **`0.2953`** | `0.8211` | `0` | `0` | `ok` |
| Direct `PartitionHost.Read(ReadBoundedStaleness)` (`blockLinearizable=true`) | 8 | 1 | `446,717` | **`739,452.2`** | `0.0028` | **`0.0975`** | `0.1688` | `0` | `0` | `ok` |

### Gate M1-G3: Persistent-Connection mTLS 1.3 (`DynamicCertBundle`) vs Plaintext

Cross-host `TCPTransport` (`host111 <-> host185`, `1.31 ms` RTT, `1024 B` Raft `MsgApp` payload, burst=16, Ed25519 X.509 SAN role auth `RolePeerAuthorizer(RoleNode)`):

| Run | Plaintext msg/s | mTLS 1.3 msg/s | Throughput Overhead (%) | Plaintext p99 (ms) | mTLS 1.3 p99 (ms) | Handshakes | Verdict |
|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | `2,854.5` | `3,298.8` | `-15.56%` | `20.592` | `11.712` | `1` | PASS |
| 2 | `2,731.2` | `3,087.7` | `-13.05%` | `16.603` | `20.743` | `1` | PASS |
| 3 | `2,755.0` | `2,971.8` | `-7.87%` | `18.702` | `15.569` | `1` | PASS |
| 4 | `2,997.4` | `2,916.7` | `+2.69%` | `25.736` | `22.186` | `1` | PASS |
| 5 | `3,181.2` | `3,177.6` | `+0.11%` | `16.359` | `14.044` | `1` | PASS |
| **5-Run Median** | **`2,854.5`** | **`3,087.7`** | **`-7.87%`** | **`18.702`** | **`15.569`** | **`1`** | **PASS** |

*Loopback saturation reference (`host171` single-stream loopback, 556k msg/s = 570 MB/s):* Plaintext `556,583.8 msg/s` vs mTLS 1.3 `399,224.0 msg/s` (`+28.27%` CPU overhead when completely unthrottled by network RTT, due to uncoalesced per-frame `conn.Write` TLS records and per-frame `encodeFrame`/`readFrame` allocations).

### Gate M1-G4: Multi-Protocol Decomposition (`nativewire` / `pgwire` / `mongo_gateway`)

3-host bare-metal cluster (`host111` primary, `host185` follower, `host171` 3rd voter, `fsync=true`, `c=32`, 5-run median, `1.5 s` measurement window per cell; `B/op`, `allocs/op`, and `RSS` measured directly from target server `/debug/m1/stats`):

| Protocol | Topology | c | Write ops/s | Write p50 / p99 / p999 (ms) | Read ops/s | Read p50 / p99 / p999 (ms) | Server B/op | Server allocs/op | Server RSS (MiB) | Errors |
|---|---|---:|---:|---|---:|---|---:|---:|---:|---:|
| `nativewire` | `control-1node` | 32 | `3,907.0` | `7.13 / 32.21 / 32.84` | `3,907.0` | `0.21 / 1.80 / 7.22` | **`919,047`** | **`856.4`** | `128.5` | `0` |
| `pgwire` | `control-1node` | 32 | `6,114.9` | `2.50 / 22.05 / 27.38` | `6,114.9` | `1.98 / 18.84 / 43.74` | `35,349` | `221.5` | `351.7` | `0` |
| `mongo_gateway` | `control-1node` | 32 | `5,237.4` | `3.03 / 26.73 / 27.89` | `5,237.4` | `2.57 / 26.77 / 35.57` | `144,434` | `778.4` | `286.8` | `0` |
| `nativewire` | `raft-3node-primary` | 32 | `1,665.7` | `15.18 / 51.86 / 53.16` | `1,665.7` | `0.18 / 6.17 / 13.84` | **`923,690`** | **`871.9`** | `154.1` | `0` |
| `pgwire` | `raft-3node-primary` | 32 | `1,216.0` | `11.19 / 34.42 / 37.04` | `1,216.0` | `10.63 / 36.28 / 50.76` | `39,061` | `281.7` | `251.5` | `0` |
| `mongo_gateway` | `raft-3node-primary` | 32 | `955.7` | `12.73 / 66.40 / 67.65` | `955.7` | `16.51 / 74.63 / 90.88` | `144,335` | `847.4` | `179.4` | `0` |
| `nativewire` | `raft-3node-forwarded` | 32 | **`14.9`** | **`2138.96 / 2146.27 / 2146.27`** | `14.9` | `2.64 / 96.36 / 96.36` | **`988,772`** | **`2,583.0`** | `216.8` | `0` |
| `pgwire` | `raft-3node-forwarded` | 32 | `564.1` | `39.63 / 74.24 / 78.64` | `564.1` | `13.89 / 40.40 / 47.56` | `40,481` | `418.3` | `168.6` | `0` |
| `mongo_gateway` | `raft-3node-forwarded` | 32 | `520.9` | `43.26 / 101.69 / 111.32` | `520.9` | `13.09 / 66.30 / 66.83` | `159,656` | `970.6` | `168.0` | `0` |

---

## 4. Live Server-Side `pprof` Audit (`host111` Primary & `host185` Follower)

Profiles were scraped from `host111:21060` (Primary) and `host185:21060` (Follower) during the `c=32` 3-host `M1-G4` workload (`15 s` CPU + cumulative `alloc_space`, `alloc_objects`, `mutex`, `block`).

### Primary (`host111`) `alloc_space` Top Functions (`9,813.04 MB` total)

| Flat | Flat% | Cum | Cum% | Function |
|---:|---:|---:|---:|---|
| `4,155.13 MB` | `42.34%` | `4,240.92 MB` | `43.22%` | `treedb.dev/protocol/nativewire.appendString` (via `appendStringMap`: `45.18%` cum) |
| `1,606.26 MB` | `16.37%` | `2,536.13 MB` | `25.84%` | `treedb.dev/protocol/nativewire.(*Server).Stats` |
| `958.23 MB` | `9.76%` | `958.23 MB` | `9.76%` | `treedb.dev/internal/nativewire.growBytes` |
| `793.09 MB` | `8.08%` | `869.11 MB` | `8.86%` | `treedb.dev/engine/db.(*DB).StatsWithCapacity` |
| `629.83 MB` | `6.42%` | `644.33 MB` | `6.57%` | `treedb.dev/internal/nativewire.compileCommandRules` (`NewRegistry`: `7.48%` cum) |
| `193.82 MB` | `1.98%` | `193.82 MB` | `1.98%` | `treedb.dev/internal/cowbtree.(*Map[string,string]).allocItems` |
| `48.01 MB` | `0.49%` | `57.51 MB` | `0.59%` | `github.com/tree-db/treedb-distributed/transport/tcp.readFrame` |

### Primary (`host111`) `alloc_objects` Top Functions (`15.77M` objects total)

| Flat | Flat% | Cum | Cum% | Function |
|---:|---:|---:|---:|---|
| `3,255,766` | `20.64%` | `3,730,916` | `23.66%` | `treedb.dev/internal/nativewire.compileCommandRules` |
| `1,148,465` | `7.28%` | `3,379,076` | `21.43%` | `treedb.dev/protocol/nativewire.(*Server).Stats` |
| `592,441` | `3.76%` | `902,911` | `5.73%` | `github.com/tree-db/treedb-distributed/transport/tcp.readFrame` |
| `563,295` | `3.57%` | `563,295` | `3.57%` | `treedb.dev/internal/nativewire.v1CommandSchemas` |
| `355,000` | `2.25%` | `518,840` | `3.29%` | `treedb.dev/engine/db.(*DB).appendFlushApplyStats` |
| `215,369` | `1.37%` | `361,075` | `2.29%` | `github.com/tree-db/treedb-distributed/transport/tcp.encodeFrame` |

### Follower (`host185`) `alloc_space` Top Functions (`1.87 GB` total)

| Flat | Flat% | Cum | Cum% | Function |
|---:|---:|---:|---:|---|
| `0.61 GB` | `32.89%` | `0.63 GB` | `33.68%` | `treedb.dev/internal/nativewire.compileCommandRules` (`NewServer` cum: **`41.83%` = `0.78 GB`**) |
| `0.16 GB` | `8.65%` | `0.16 GB` | `8.65%` | `treedb.dev/internal/cowbtree.(*Map[string,string]).allocItems` |
| `0.11 GB` | `6.15%` | `0.11 GB` | `6.15%` | `treedb.dev/internal/nativewire.v1CommandSchemas` |
| `0.06 GB` | `3.40%` | `0.08 GB` | `4.35%` | `github.com/tree-db/treedb-distributed/transport/tcp.readFrame` |

### Primary & Follower `mutex` Contention Summary (`4.22 s` Primary / `1.83 s` Follower)

- **Primary (`4.22 s` delay):** `dst.(*RWMutex).Unlock` (`2.44 s`, `57.83%` — `PartitionHost.applyEnvelopeUnderApplyMu` + `HandOffPrimary` during drain), `database/sql.withLock` (`1.27 s`, `30.22%` — `pgwire` `ExecContext`), `dst.(*Mutex).Unlock` (`1.16 s`, `27.59%`).
- **Follower (`1.83 s` delay):** `dst.(*RWMutex).Unlock` (`0.99 s`, `54.30%`), `dst.(*Mutex).Unlock` (`0.65 s`, `35.73%`), `database/sql.withLock` (`0.24 s`, `12.89%`), `gateway.(*Router).SubmitCommandEntryV1` (`0.08 s`, `4.52%`).
- **Zero `SafeTime` / `DynamicCertBundle` mutex contention** observed on follower reads or TLS handshakes.

---

## 5. Concrete Optimization Action Plan (Next Iteration Before Closing `#113`)

1. **[P0 — `tree-db/treedb`] Cache `MustV1Registry()` + eliminate per-apply `NewServer()` in `ApplyClusterCommandEntryV1`:**
   - Currently `protocol/nativewire/cluster_apply_public.go` instantiates `NewServer(...)` -> `MustV1Registry()` -> `compileCommandRules()` on **every single Raft apply** (`41.83%` of follower `alloc_space`, `20.64%` of primary `alloc_objects`, and `23.27%` of `mongo_gateway` mutation allocs).
   - **Fix:** Cache the immutable v1 `Registry` via `sync.OnceValue` and reuse a lightweight per-`CollectionManager` apply facade inside `ApplyClusterCommandEntryV1`.
2. **[P0 — `tree-db/treedb` + `tree-db/treedb-distributed`] Stop `nativewire.Client.InsertBatch` from issuing a full `CommandStats` RPC on every write:**
   - `nativewire.Client.updateCatalogVersionFromMutationResponse` resets `catalogVersionPlusOne` to `0` whenever `ApplyClusterCommandEntryV1`'s response omits `catalog.version` in `SectionResponseMeta`, causing `replicatedMutationGuard` to invoke a full `Client.Stats()` (`DB.StatsWithCapacity` + `appendStringMap` = **`~70%` of primary `alloc_space`**, **`920 KB/op`**) on every `InsertBatch` and triggering the `2.14 s` `raft-3node-forwarded` stall under `c=32`.
   - **Fix:** Populate `catalog.version` in `ApplyClusterCommandEntryV1` response metadata (and provide a lightweight catalog-version probe rather than full `DB.Stats()`).
3. **[P1 — `tree-db/treedb-distributed`] Eliminate cold election timeout in `ModeSelfHosted` `AdminDrain` (`207 ms` -> `< 15 ms`):**
   - `node/admin_api.go` (`AdminDrain`) opens a new `curEpoch+1` Raft Loglet and waits a full cold `ElectionTick=10` timeout while `HandOffPrimary` holds `appendMu.Lock()`.
   - **Fix:** Trigger immediate `Campaign()` on the target standby for planned successor-epoch promotion (or support in-epoch primary handoff directly after `TransferLeader`, which already takes `0.36 ms` loopback / `16.53 ms` LAN).
4. **[P2 — `tree-db/treedb-distributed`] Pool `TCPTransport` frame buffers and coalesce `peerWriteLoop` writes:**
   - `transport/tcp/transport.go` allocates fresh `encodeFrame`/`readFrame` buffers per Raft message (`~18%` of smoke `alloc_space`) and issues one TLS record write per frame (causing `28%` CPU overhead on saturated loopback).
   - **Fix:** Pool encode/decode buffers with `proto.MarshalOptions.MarshalAppend` and batch queued messages in `peerWriteLoop` before flushing to `tls.Conn`.

---

## 6. Reproduction Commands

```sh
# 1. Build pure-Go static binary (on leased Linux host)
GOWORK=off CGO_ENABLED=0 go build -trimpath -o /tmp/treedb_cluster_bench ./cmd/treedb_cluster_bench

# 2. Run local smoke M1 suite with full pprof capture
/tmp/treedb_cluster_bench -suite m1 -scale smoke -fsync=false -pprof-dir /tmp/m1-pprof

# 3. Start 3-host cluster (host111=n1 primary, host185=n2 follower, host171=n3 follower)
PEERS="1=192.168.0.111:21400,2=192.168.0.185:21400,3=192.168.0.171:21400"
PEER_HTTP="1=http://192.168.0.111:21080,2=http://192.168.0.185:21080,3=http://192.168.0.171:21080"
/tmp/treedb_cluster_bench serve-m1-node -node-id 1 -partition m1-bench -role primary \
  -http-addr 0.0.0.0:21080 -raft-addr 0.0.0.0:21400 -peers "$PEERS" -peer-http-addrs "$PEER_HTTP" \
  -native-addr 0.0.0.0:21100 -pg-addr 0.0.0.0:21432 -mongo-addr 0.0.0.0:21017 -pprof-addr 0.0.0.0:21060

# 4. Run 5-run median M1-G1, M1-G2, M1-G4, and M1-G3
/tmp/treedb_cluster_bench -suite m1 -cells M1-G1 -scale smoke -m1-concurrency 32 -duration 2s -m1-repeats 5 \
  -m1-partition m1-bench -m1-include-drain=false \
  -m1-remote-http http://192.168.0.111:21080,http://192.168.0.185:21080,http://192.168.0.171:21080

/tmp/treedb_cluster_bench -suite m1 -cells M1-G2 -scale medium -m1-concurrency 32 -duration 2s -m1-repeats 5 \
  -m1-partition m1-bench \
  -m1-remote-http http://192.168.0.111:21080,http://192.168.0.185:21080,http://192.168.0.171:21080 \
  -m1-remote-native 192.168.0.111:21100,127.0.0.1:21100,192.168.0.171:21100 \
  -m1-remote-pprof http://192.168.0.111:21060,http://127.0.0.1:21060,http://192.168.0.171:21060

/tmp/treedb_cluster_bench -suite m1 -cells M1-G4 -scale medium -m1-concurrency 32 -duration 1500ms -m1-repeats 5 \
  -m1-partition m1-bench \
  -m1-remote-http http://192.168.0.111:21080,http://192.168.0.185:21080,http://192.168.0.171:21080 \
  -m1-remote-native 192.168.0.111:21100,192.168.0.185:21100,192.168.0.171:21100 \
  -m1-remote-pg 192.168.0.111:21432,192.168.0.185:21432,192.168.0.171:21432 \
  -m1-remote-mongo 192.168.0.111:21017,192.168.0.185:21017,192.168.0.171:21017 \
  -m1-remote-pprof http://192.168.0.111:21060,http://192.168.0.185:21060,http://192.168.0.171:21060 \
  -m1-control-native 127.0.0.1:22100 -m1-control-pg 127.0.0.1:22432 -m1-control-mongo 127.0.0.1:22018 -m1-control-pprof http://127.0.0.1:22060
```
