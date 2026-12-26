# Live 3-Host Bare-Metal Standalone Verification & Scorecard (`NET-1`)

**Date:** 2026-12-26 UTC  
**Audited `tree-db/treedb-distributed` Commit:** `9914dd11447c4eb214c7e0faacefbea66b672425` (post-`CLI-1`..`CLI-5` standalone binaries: `treedb-node`, `treedb-controlplane`)  
**Harness Command:** `treedb_cluster_bench -suite live3host` + `treedb_cluster_bench seed-live-objstore` (`CGO_ENABLED=0` `linux/amd64` binaries)  
**Overall Result:** **ALL 4 LIVE CELLS PASSED (`L1`, `L2`, `L3`, `L4`)**

## Hardware Topology & Measured Physical Network RTT

All daemons ran as compiled pure-Go (`CGO_ENABLED=0`) standalone binaries on three physical Ubuntu Linux hosts with **zero synthetic `tc netem` rules** and **real WAL fsync enabled** (default `treedb-node` durability):

| Host | IP | CPU | RAM | Kernel | Role in Suite |
|---|---|---|---|---|---|
| `host111` | `192.168.0.111` | AMD Ryzen 7 9700X (16 logical CPUs) | 29 GiB | Linux `7.0.0-31-generic` | L1 Node 1 (`us-east-1a`), L2 `-role=query-only`, L3 pgwire + `dr-recover`, L4 `us-east`, bench driver |
| `host171` | `192.168.0.171` | Intel Core Ultra 5 225F (10 logical CPUs) | 30 GiB | Linux `7.0.0-48-generic` | L1 Node 2 (`eu-west-1a`), L2/L3 cross-host S3 HTTP (`:26099`), L4 `eu-west` |
| `host185` | `192.168.0.185` | Intel Core i5-11400F (12 logical CPUs) | 31 GiB | Linux `6.8.0-138-generic` | L1 Node 3 (`us-east-1b`, isolated ephemeral ports `26143..26183`, zero interference with production services) |

Measured baseline ICMP RTT (10 packets, 100 ms interval, prior to benchmark execution):
- `host111 <-> host185`: min `0.796 ms`, avg `2.489 ms`, max `5.424 ms`, mdev `1.508 ms`
- `host171 <-> host185`: min `0.450 ms`, avg `0.659 ms`, max `0.965 ms`, mdev `0.168 ms`
- `host111 <-> host171`: min `3.875 ms`, avg `59.391 ms`, max `115.999 ms`, mdev `52.419 ms` (physical wireless hop exhibiting authentic WAN-like latency and jitter)

## Object-Store & Cloudflare R2 Provenance

- **Cloudflare R2 Status:** `INFRASTRUCTURE_UNAVAILABLE (external R2 bucket grant; TREEDB_R2_TEST_URI unset across laptop and host111; production buckets are strictly untouched)`.
- **Live Cross-Host Object-Store Endpoint:** Cells `L2` and `L3` exercised live cross-host S3-compatible HTTP (`treedb_cluster_bench serve-m2-s3 -listen 0.0.0.0:26099` running `clusterbench.S3SimHandler` on `host171` with `-put-latency=0s -get-latency=0s`) accessed over the physical `host111 <-> host171` network (`http://192.168.0.171:26099`, prefix `live3host` and DR prefix `live3host-dr`).

---

## Cell L1: 3-Host mTLS 1.3 Cluster, Locality/Clock Health, Multi-Protocol Writes & Failover

- **Topology:** 3 standalone `treedb-node -mode=selfhosted` processes on `host111`, `host171`, and `host185` with strict mTLS 1.3 (`-tls-require-client-cert`), real WAL fsync (`-disable-wal-sync=false`), `-clock-source=ntp -clock-max-offset=250ms`, and explicit `-locality` labels.
- **Health, Node ID & Clock Verification (`/healthz` + `/admin/status` over mTLS 1.3):**
  - `https://192.168.0.111:26181` (Node 1): `locality="region=us-east,zone=us-east-1a"`, `clock_source="ntp"`, `clock_fenced=false`, RTT `1.27 ms`
  - `https://192.168.0.171:26182` (Node 2): `locality="region=eu-west,zone=eu-west-1a"`, `clock_source="ntp"`, `clock_fenced=false`, RTT `21.67 ms`
  - `https://192.168.0.185:26183` (Node 3): `locality="region=us-east,zone=us-east-1b"`, `clock_source="ntp"`, `clock_fenced=false`, RTT `15.55 ms`
- **Serial 1-Client Durable Quorum Writes (100 ops across the three database wire protocols plus HTTP KV, 0 errors, fsync ON, mTLS 1.3):**

| Endpoint | Ops | Errors | Throughput (ops/s) | Min (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `http_kv` (`PUT /kv/...`) | 100 | 0 | `161.1` | `3.11` | `5.22` | `10.65` | `17.05` | `17.42` |
| `nativewire` (`InsertBatch`, `AckRaftCommitted`) | 100 | 0 | `159.1` | `2.48` | `5.14` | `12.53` | `18.53` | `23.03` |
| `pgwire` (`INSERT` + `SELECT` verify) | 100 | 0 | `140.1` | `2.93` | `6.05` | `15.39` | `23.43` | `32.28` |
| `mongo_gateway` (`insert` `n=1` + `find` `firstBatch` verify) | 100 | 0 | `154.3` | `2.82` | `5.58` | `12.41` | `15.69` | `20.09` |

- **Live Rotating Leadership Transfer & Graceful Drain (idle control-plane RPCs, 0 concurrent foreground writers):**
  - `POST /admin/transfer-leader` (3 distinct rotating cross-host Raft leadership hops `1 -> 2 -> 3 -> 1`, verifying `LeaderID == TargetNodeID` on every hop): `[12.625, 9.856, 8.199] ms`, median **`9.856 ms`**.
  - `POST /admin/drain` (graceful primary handoff across physical hosts): **`144.144 ms`** (`admin_drain_verified=true`).
  - Post-failover durable KV write on the new active primary: **PASS** (`post_failover_write_pass=true`).

---

## Cell L2: Standalone `-role=query-only` Analytical & Hybrid Search Over Cross-Host Object Store

- **Topology:** Standalone `treedb-node -mode=cloud-cold -role=query-only -query-database=livebench` on `host111` lazily mounting 48 MVCC analytical/vector documents published to `http://192.168.0.171:26099` (`live3host/branches/livebench/ranges/range-1/manifest.json`).

| Operation | Cold / First-Call (ms) | Warm p50 (ms, n=10) | Warm p99/Max (ms, n=10) | Verification |
|---|---:|---:|---:|---|
| `POST /v1/query/plan` (`GROUP BY category`, `SUM`, `COUNT`) | `494.60` (initial snapshot mount) | `0.25` | `0.73` | 3 ordered category groups (`compute`, `network`, `storage`) validated on cold + all 10 warm calls |
| `POST /v1/query/hybrid` (BM25 + cosine vector top-3) | `0.85` (post-mount first call) | `0.31` | `0.92` | 3 hits returned; `top1 = row/000`, decoded `id_b64 == "row/000"` validated on cold + all 10 warm calls |

- **Strict Read-Only Isolation Proof:**
  - `oltp_primary_rpcs = 0`, `wal_bytes_written = 0`, `raft_votes = 0`.
  - `POST /v1/kv/write` rejected fail-closed with **HTTP `409 Conflict`** (`write_rejected_409 = true`).

---

## Cell L3: Standalone SQL `CLONE DATABASE` Over `pgwire` & `treedb-controlplane dr-recover -config` (`0600`)

- **Topology:** Standalone `treedb-node -mode=selfhosted -pg-addr=... -s3-endpoint=http://192.168.0.171:26099 -s3-prefix=live3host` on `host111` (exercising lazy/auto-refreshing opt-in `PITRBranchManager` against externally seeded `prod` catalog) + compiled `treedb-controlplane dr-recover -config /tmp/.../dr.json` (`0600` file permissions, zero credentials in `argv`) against `live3host-dr`.

| Operation | Latency / RTO (ms) | Verification |
|---|---:|---|
| `CLONE DATABASE prod TO staging_... AS OF SYSTEM TIME ...;` | `36.96` | Empirically verified `clone_new_data_blobs = 0` via before/after `objects/` listing on `host171:26099` (`clone_zero_data_copied = true`); duplicate target rejected with SQLSTATE `42P04` |
| `treedb-controlplane dr-recover -config dr.json -dry-run` | — | `dr_dry_run_ok = true`, `1` range validated, zero secrets in `argv` |
| `treedb-controlplane dr-recover -config dr.json -dry-run=false` | `192.66` | `dr_cutover_ok = true`, `1` range restored cleanly from cross-host S3 HTTP |

---

## Cell L4: Cross-Host Standalone Async Active-Active CRDTs (`host111` `us-east` <-> `host171` `eu-west`, mTLS 1.3)

- **Topology:** Two standalone `treedb-node` binaries running `-async-crdt-table=profiles -async-crdt-policy=LWW_FIELD -async-crdt-repair-interval=2s` over mTLS 1.3 (`RoleNode` authorization on `/v1/async-crdt/replicate` and `/v1/async-crdt/merkle`), with durable local TreeDB CRDT persistence (`fsync` ON).
- **Workload:** 50 local disjoint-field writes to shared keys `profile/000`..`profile/049` on `us-east` (`host111`) and 50 on `eu-west` (`host171`), measured from the driver on `host111`:

| Region Endpoint | Writes | Min (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Notes |
|---|---:|---:|---:|---:|---:|---|
| `us-east` (`host111:26481`) | 50 | `2.20` | `2.30` | `5.11` | `5.76` | Driver co-located on `host111`; pure local TreeDB WAL commit (0 WAN hops) |
| `eu-west` (`host171:26482`) | 50 | `2.75` | `6.61` | `25.93` | `189.70` | Driver on `host111` crossing physical `host111 <-> host171` wireless link to `eu-west` |

- **Cross-Host Convergence & Anti-Entropy:**
  - Verified every expected peer acknowledged the highest sequence written in this run (`maxSeqByRegion`) AND both nodes returned identical non-empty 256-bucket Range Merkle root digests: **`23.62 ms`** (`merkle_roots_match = true`).
  - Echo loops suppressed: `0` (`echoes_suppressed_sum = 0`); Merkle repair errors: `0` (`repair_errors_sum = 0`).

---

## Reproduction Commands

```sh
# 1. Build pure-Go standalone binaries (tree-db/treedb-distributed@9914dd11)
CGO_ENABLED=0 go build -trimpath -o treedb-node ./cmd/treedb-node
CGO_ENABLED=0 go build -trimpath -o treedb-controlplane ./cmd/treedb-controlplane

# 2. Build cluster benchmark harness (tree-db/treedb-bench)
CGO_ENABLED=0 go build -trimpath -o treedb_cluster_bench ./cmd/treedb_cluster_bench

# 3. Generate mTLS 1.3 PKI covering all 3 host IPs
./treedb_cluster_bench gen-m1-pki -out-dir ./pki -ips 127.0.0.1,192.168.0.111,192.168.0.171,192.168.0.185

# 4. Seed cross-host object store (host171:26099)
./treedb_cluster_bench serve-m2-s3 -listen 0.0.0.0:26099 -put-latency 0s -get-latency 0s
./treedb_cluster_bench seed-live-objstore -endpoint http://192.168.0.171:26099 -prefix live3host -num-docs 48

# 5. Execute individual or combined live3host verification cells
./treedb_cluster_bench -suite live3host -cells L1,L2,L3,L4 ...
```
