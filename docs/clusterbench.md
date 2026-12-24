# TreeDB ClusterBench (`clusterbench` + `treedb-cluster-bench`)

`clusterbench` is a permanent, reusable consensus, multi-tenant cluster benchmark, fault-injection, and Jepsen-grade linearizability harness for TreeDB-backed replication architectures.

It serves both the **Phase 0 Track 0A consensus bake-off** (`tree-db/treedb#258`, `tree-db/treedb-bench#15`, `#16`, `#17`) and ongoing Phase 1/2/3 evaluations of `tree-db/treedb-distributed` and future consensus Loglets (e.g., VRR / Multi-Paxos).

---

## Core Framework Architecture (`clusterbench/`)

| File | Responsibility |
|---|---|
| `driver.go` | `ClusterDriver` interface, `ReadConsistency` (`ReadLinearizable` / `ReadEventual`), `ClusterConfig`, `ClusterTelemetry`, `SnapshotRejoinResult`, optional `CASDriver` + `AppendTxnDriver` (Elle `list-append`) extensions, and 1-line driver registry (`RegisterDriver` / `NewDriver` / `ListDrivers`). |
| `telemetry_linux.go`, `telemetry_other.go` | Process RSS (`/proc/self/status` `VmRSS` on Linux), heap allocs, goroutines, open FDs (`/proc/self/fd`), and process CPU time (`getrusage`). |
| `faultnet.go` | Rootless multiplexed loopback TCP fault injector (`FaultyNetwork`): pipelined one-way propagation delay (`LinkDelay/2 ± LinkJitter/2`), asymmetric per-link drop matrix (`BlockLink`, `SetPartitionGroups`, `SetMajoritiesRing`), `PartitionNode`, `PauseNode`/`ResumeNode` (SIGSTOP/GC pause simulation), instant TCP connection sever on `SeverNode` (`KillNode`), atomic `WireBytesSent`/`WireBytesRecv`, and transparent `AddTCPProxy` helper. |
| `s3sim.go` | Local real-TCP S3-compatible conditional CAS HTTP server (`S3Sim`): `PUT` with `If-None-Match: *` and `If-Match: <etag>` (HTTP 412 on conflict), `GET`, `HEAD`, `DELETE`, HTTP 206 `Range` reads, `ListObjectsV2` XML pagination, configurable `PutLatency`/`GetLatency`, Jepsen `s3-fault` injection (503 / 412 / extra latency), atomic counters, zero-dependency `S3Client`, and native compatibility with `treedb.dev/objstore.NewHTTPBackend`. |
| `linearizability.go` | Real **Porcupine** (`github.com/anishathalye/porcupine`, MIT, pure Go) linearizability verification via `CheckOperationsVerbose` partitioned independently per `(Partition, Key)` + explicit zero-committed-write-loss check. Accurately models Jepsen `:ok`, `:fail`, and `:info` (open-ended completion timestamps for `:info` writes/deletes/CAS; omits `:info` reads from Porcupine; fails closed on `porcupine.Unknown`; auto-dumps interactive Porcupine HTML timelines on `porcupine.Illegal`). |
| `jepsen_edn.go` | Exact `jepsen-io/jepsen` EDN history exporter (`WriteJepsenEDNFile`) emitting monotonic `:index`, `:invoke`/`:ok`/`:fail`/`:info`, `:process :nemesis` events, proper EDN string escaping, and mandatory **process-ID retirement on `:info`** so exported `.edn` histories are directly analyzable by official Clojure Knossos / Elle (`tree-db/treedb-bench#17`). |
| `nemesis.go` | Deterministic-seeded Jepsen nemesis scheduler (`partition-one`, `partition-halves`, `partition-majorities-ring`, `kill-leader`, `kill-node`, `kill-majority` + restart, `pause-node`, `s3-fault`, `heal`) logging every `:start`/`:stop` into `HistoryRecorder`. |
| `cells.go`, `report.go` | Benchmark cells `B1`–`B6` (`-scale smoke|medium|full`), latency percentile summaries, JSON report export, and Markdown scorecard rendering. |

---

## Built-In Drivers (`clusterbench/drivers/`)

### 1. `etcd-multiraft` (`clusterbench/drivers/etcdmultiraft`)
- **Consensus:** `go.etcd.io/raft/v3` (`raft.RawNode`, `v3.7.0`).
- **Multi-Tenant Scaling:** Fixed sharded worker pool (`<= 16` workers/node) + 1 shared ticker per node (**zero goroutines per idle group**), automatic **quiescence** after idle ticks (`quiesceIdleTicks = 25`), wake-on-demand on client traffic or fault, and **coalesced per-peer TCP message batching** over `FaultyNetwork`.
- **Durability & Storage:** Shared group-commit CRC32-checksummed WAL (`shared.GroupWAL`, 1 fsync per coalesced batch across all hosted partitions per node) + 1 shared key-prefixed `treedb.DB` per node (`StorageLayout: "shared-prefixed-treedb-per-node"`).
- **Reads / Atomic Ops / Snapshots:** `ReadIndex` linearizable reads, local eventual reads, atomic `CASDriver` + `AppendTxnDriver` inside Raft apply, and `treedb.dev/objstore` immutable snapshot manifest transfer via `S3Sim`.

### 2. `safekeeper` (`clusterbench/drivers/safekeeper`)
- **Architecture:** Neon/Delos-style disaggregated storage & consensus (`StorageLayout: "disaggregated-1-owner-treedb+wal-only-safekeepers"`).
- **Log Quorum:** N WAL-only `go.etcd.io/raft/v3` Safekeeper nodes persisting ONLY compact WAL frames in `shared.GroupWAL` (**zero TreeDB indexing or compaction on log nodes**).
- **Compute/Index Owner:** 1 Active TreeDB Owner indexing mutations locally and publishing immutable `treedb.dev/objstore` snapshots to `S3Sim`.
- **Failover:** Killing/partitioning the Active Owner promotes a Standby Owner that hydrates from the latest `S3Sim` snapshot manifest (`objstore.OpenRemoteSnapshot`) and replays the exact Safekeeper WAL tail for zero-loss linearizable failover. Supports atomic `CASDriver` + `AppendTxnDriver` evaluated in exact Safekeeper log order.

### 3. `s3cas` (`clusterbench/drivers/s3cas`)
- **Architecture:** SlateDB/Turbopuffer-style zero-Raft, object-store-native CAS (`StorageLayout: "s3-cas-wal+local-treedb-nvme-cache"`). Speaks directly to `S3Sim` via stdlib `net/http` (`If-None-Match: *` and `If-Match: <etag>`).
- **Zero Idle Overhead:** On-demand micro-batch flushers (`Extra["batch_window"]`, default `5ms`) exit immediately when queues drain (**zero goroutines per idle partition**).
- **Fencing & Durability:** Atomic manifest epoch CAS (`If-Match: <etag>`) + sequential WAL fence segments (`If-None-Match: *`) guarantee zombie writers fail closed with HTTP 412 (`ErrPreconditionFail`). Linearizable reads verify unfenced ownership via a single S3 `HEAD` on `wal/<nextSeq>.wal` before reading the local TreeDB NVMe cache. Supports atomic `CASDriver`, `AppendTxnDriver`, and `treedb.dev/objstore` snapshot compaction + instant cold-mount failover.

### 4. `dragonboat` (`clusterbench/drivers/dragonboat`) — Verified Upstream Compatibility Blocker
Tested empirically on `host111` (`go version go1.26.0 linux/amd64`) against `treedb-bench`'s required `github.com/cockroachdb/pebble v1.1.5` (pinned by `cmd/unified_bench`):

- **`github.com/lni/dragonboat/v4@v4.0.0-20250723143628-076c7f6497dc` (latest `master`)** fails to compile:
  ```text
  # github.com/lni/dragonboat/v4/internal/vfs
  .../internal/vfs/vfs.go:54:17: cannot use (*PebbleFS)(nil) (value of type *PebbleFS) as "github.com/cockroachdb/pebble/vfs".FS value in variable declaration: *PebbleFS does not implement "github.com/cockroachdb/pebble/vfs".FS (missing method OpenReadWrite)
  .../internal/vfs/vfs.go:73:9: cannot use p.fs.Create(name) (value of interface type "github.com/lni/vfs".File) as "github.com/cockroachdb/pebble/vfs".File value in return statement: "github.com/lni/vfs".File does not implement "github.com/cockroachdb/pebble/vfs".File (missing method Fd)
  ```
- **`github.com/lni/dragonboat/v3@v3.3.8`** fails identically:
  ```text
  # github.com/lni/dragonboat/v3/internal/vfs
  .../internal/vfs/vfs.go:47:17: *PebbleFS does not implement "github.com/cockroachdb/pebble/vfs".FS (missing method GetDiskUsage)
  .../internal/vfs/vfs.go:61:9: "github.com/lni/goutils/vfs".File does not implement "github.com/cockroachdb/pebble/vfs".File (missing method Fd)
  ```

Because `treedb-bench` must not downgrade `github.com/cockroachdb/pebble v1.1.5`, `dragonboat` is omitted from the root `go.mod` and registered as an honest unavailable driver stub (`ErrDriverUnavailable` + `UnavailableReason()`) skipped automatically by `-drivers=all`. If Phase `0A-2` (`#16`) requires bare-metal Dragonboat measurements, Dragonboat can be hosted in an isolated Go submodule (with its own `go.mod` pinning Dragonboat's legacy `pebble` version) implementing the exact same `clusterbench.ClusterDriver` interface.

---

## Benchmark Cells (`B1`–`B6`)

| Cell | Alias | What It Measures |
|---|---|---|
| `B1` | `idle-density` | Multi-tenant partition sweep (`smoke: 1,16`; `medium: 1,100,500`; `full: 1,100,500,2000`; 95% idle / 5% active at 10 ops/s): RSS MiB, goroutines, open FDs, idle CPU %, background wire B/s, active vs quiescent groups, storage layout, disk MiB. |
| `B2` | `oltp-3az` | Sustained 4 KiB writes across 3 nodes with real fsync + simulated `1.5ms` cross-AZ RTT: write ops/s, p50/p95/p99 latency, wire bytes per logical MB, fsyncs/s, linearizable vs eventual read p50/p99. |
| `B3` | `serverless-cas` | Simulated S3 Express (`4ms` PUT / `2ms` GET) & S3 Standard (`40ms` PUT / `20ms` GET): micro-batched write ops/s & latency, concurrent `If-None-Match` CAS contention (`1` winner + `N-1` HTTP 412s), and cold-mount partition handoff latency on `KillNode(1)`. |
| `B4` | `mass-failover` | Leaders concentrated on node 1 (`initial_leader=1`) under active concurrent writers -> `KillNode(1)` -> measures failover RTO50 / RTO99 / max across partitions, Porcupine linearizability, and zero committed-write loss. |
| `B5` | `snapshot-catchup` | Isolates lagging follower (node 3), writes 4 KiB burst, runs concurrent foreground writers while executing `TriggerSnapshotAndRejoin` (`objstore` snapshot publish + heal + catch-up) -> measures catch-up wall time, snapshot/wire bytes, and foreground write p99 interference. |
| `B6` | `jepsen-nemesis` | Deterministic-seeded Jepsen nemesis campaign (`partition-one`, `partition-halves`, `partition-majorities-ring`, `kill-leader`, `kill-node`, `kill-majority`+restart, `pause-node`, `s3-fault`, `heal`) with concurrent `Put`/`Delete`/`CAS`/`Get(ReadLinearizable)` clients -> gates on `porcupine.Ok` + zero committed-write loss + emits Jepsen EDN and Porcupine HTML artifacts. |

---

## Plugging In Future Drivers (`tree-db/treedb-distributed`, VRR, Multi-Paxos)

Create a package implementing `clusterbench.ClusterDriver` (and optionally `CASDriver`, `AppendTxnDriver`, `LinkMatrixDriver`, `PauseableDriver`, `S3FaultDriver`, `LeaderAwareDriver`) and register it in `init()`:

```go
package myloglet

import "github.com/tree-db/treedb-bench/clusterbench"

func init() {
    clusterbench.RegisterDriver("treedb-vrr", func() clusterbench.ClusterDriver {
        return New()
    })
}
```

Import `_ "path/to/myloglet"` in `clusterbench/drivers/all/all.go` (or your own `main` package), and it immediately inherits all 6 benchmark cells, `FaultyNetwork`, `S3Sim`, Porcupine verification, Jepsen EDN export, and JSON/Markdown scorecards.

---

## Reproduction Commands

Build the CLI:

```sh
make cluster-bench
```

List drivers and compatibility status:

```sh
./bin/treedb-cluster-bench -list-drivers
```

Fast multi-driver smoke run across all 6 cells with JSON, Markdown, Jepsen EDN, and Porcupine HTML outputs:

```sh
./bin/treedb-cluster-bench \
  -drivers=all \
  -cells=B1,B2,B3,B4,B5,B6 \
  -scale=smoke \
  -out-json=/tmp/clusterbench/scorecard.json \
  -out-md=/tmp/clusterbench/scorecard.md \
  -jepsen-edn=/tmp/clusterbench/edn/ \
  -jepsen-viz=/tmp/clusterbench/viz/ \
  -jepsen-seed=42
```

Bare-metal full-scale Track `0A-2` run (on leased Linux NVMe host such as `host111`):

```sh
./bin/treedb-cluster-bench \
  -drivers=etcd-multiraft,safekeeper,s3cas \
  -cells=B1,B2,B3,B4,B5,B6 \
  -scale=full \
  -rtt=1.5ms \
  -fsync=true \
  -out-json=/tmp/clusterbench-full/scorecard.json \
  -out-md=/tmp/clusterbench-full/scorecard.md \
  -jepsen-edn=/tmp/clusterbench-full/edn/ \
  -jepsen-viz=/tmp/clusterbench-full/viz/
```

Run `-race` unit & fault tests (on leased remote Linux compute):

```sh
go vet -trimpath ./clusterbench/... ./cmd/treedb_cluster_bench
go test -trimpath -race -short -timeout 10m ./clusterbench/... ./cmd/treedb_cluster_bench
```
