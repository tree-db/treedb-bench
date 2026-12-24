# Official Jepsen (`jepsen-io/jepsen`), Knossos & Elle Verification Service

`tree-db/treedb-bench` integrates official [`jepsen-io/jepsen`](https://github.com/jepsen-io/jepsen) (**Knossos** register linearizability + **Elle** `list-append` strict serializability + offline EDN cross-verification + Phase 0/Phase 1 nemeses) as a permanent, opt-in verification service for both:

- **Phase 0 (`clusterbench`):** In-process consensus drivers (`etcd-multiraft`, `safekeeper`, `s3cas`) exposed via `treedb-cluster-bench serve-jepsen` and controlled through `POST /v1/admin/nemesis`.
- **Phase 1+ (`tree-db/treedb-distributed`):** Standalone multi-host / Docker daemon clusters implementing the exact same `/v1/*` JSON HTTP contract under real OS/container nemeses (`iptables`/`tc`, `SIGKILL`/`SIGSTOP`, clock skew).

Default Go CI (`.github/workflows/ci.yml`) remains fast and JVM/Docker-free (using pure-Go Porcupine + in-process Jepsen nemeses from `0A-1`). Official Clojure Jepsen, Knossos, and Elle run via opt-in `Makefile` targets (`jepsen-verify-edn`, `jepsen-docker-smoke`) or directly on leased Linux hosts (`host185` / `host111`) with Docker or Leiningen.

---

## Architecture Overview

| Component | Path | Responsibility |
|---|---|---|
| Go HTTP/JSON bridge | `clusterbench/jepsenhttp/` | Thin `net/http` bridge wrapping any `clusterbench.ClusterDriver` + optional `S3Sim`. Strictly fails closed with `HTTP 501 Not Implemented` if optional atomic/fault interfaces (`CASDriver`, `AppendTxnDriver`, `LinkMatrixDriver`, `PauseableDriver`, `S3FaultDriver`, `LeaderAwareDriver`) are not implemented. |
| CLI bridge server | `cmd/treedb_cluster_bench/serve_jepsen.go` | `treedb-cluster-bench serve-jepsen` subcommand launching a live `ClusterDriver` + `S3Sim` behind `jepsenhttp.Server` with graceful SIGINT/SIGTERM shutdown and optional atomic `-ready-file`. |
| Official Jepsen suite | `jepsen/src/jepsen/treedb.clj` | Official `jepsen.client/Client` with automatic unique per-run key namespace isolation (`--key-prefix`), `register` workload (**Knossos** `cas-register` with `:absent` sentinel), `append` workload (**Elle** `list-append` `:strict-serializable`), `http-bridge` nemesis (Phase 0 with upfront `/v1/health` capability preflight), `os-container` nemesis (`jepsen.nemesis/compose` across partitions/pauses/honest `pkill`+leader lookup/clock skew), and a fail-closed `nemesis-checker`. |
| Offline EDN verifier | `jepsen/src/jepsen/verify_edn.clj` | Parses any `--jepsen-edn` file exported by Go `clusterbench`, verifies monotonic `:index` & `:info` process-ID retirement, partitions multi-key histories per key, and cross-checks linearizability with official `knossos.competition/analysis`. |
| Negative-control fixtures | `jepsen/fixtures/` | Synthetic non-linearizable EDN histories (`stale_read_invalid.edn`, `lost_write_invalid.edn`) proving Knossos fails closed (exit non-zero) on stale reads and lost committed writes. |
| Docker & runner scripts | `jepsen/docker/`, `jepsen/scripts/` | `Dockerfile` (`control` + `os-node` targets), `docker-compose.yml` (Phase 0 bridge + Phase 1 `os-container` profile), `verify_edn.sh`, and `run_jepsen.sh`. |

---

## HTTP/JSON Bridge Contract (`clusterbench/jepsenhttp`)

The `/v1/*` contract is reusable verbatim by Phase 1 standalone `treedb-cluster` daemons:

| Method & Path | Request JSON | Success Response (`200 OK`) | Error / Fail-Closed Semantics |
|---|---|---|---|
| `GET /v1/health` | — | `{"ok":true,"driver":"...","nodes":3,"partitions":4,"capabilities":{...},"leaders":{...},"telemetry":{...}}` | `405` on non-GET; `503` if driver unavailable |
| `POST /v1/kv/read` | `{"partition":1,"key":"k","consistency":"linearizable"\|"eventual"}` | `{"found":bool,"value":"..."}` | `400` invalid partition/key/consistency; `503`/`504` (`ambiguous:false`) mapped to Jepsen `:fail` |
| `POST /v1/kv/write` | `{"partition":1,"key":"k","value":"v"}` | `{"ok":true}` | `400` invalid input -> `:fail`; `412` precondition failed (`ambiguous:false`) -> `:fail`; `503`/`504` (`ambiguous:true`) -> `:info` |
| `POST /v1/kv/delete` | `{"partition":1,"key":"k"}` | `{"ok":true}` | Same deterministic vs ambiguous classification as `/v1/kv/write` |
| `POST /v1/kv/cas` | `{"partition":1,"key":"k","expected_exists":bool,"expected_value":"...","new_value":"..."}` | `{"swapped":bool,"actual_exists":bool,"actual_value":"..."}` | **`501 Not Implemented`** if driver lacks `CASDriver` (never emulated with `Get`+`Put`); `swapped:false` maps to Jepsen `:fail` `:cas-mismatch` |
| `POST /v1/txn/append` | `{"partition":1,"ops":[{"type":"r","key":"0"},{"type":"append","key":"0","value":1}]}` | `{"ops":[{"type":"r","key":"0","result":[]},{"type":"append","key":"0","value":1}]}` | **`501 Not Implemented`** if driver lacks `AppendTxnDriver`; `400` on malformed ops |
| `POST /v1/admin/nemesis` | `{"action":"partition-one"\|"partition-halves"\|"partition-majorities-ring"\|"kill-leader"\|"kill-node"\|"restart-node"\|"pause-node"\|"resume-node"\|"s3-fault"\|"heal","node":0,"partition":0,"duration_ms":0,"seed":42}` | `{"ok":true,"action":"...","executed_action":"...","target_nodes":[...],"detail":"...","healed":bool}` | **`501 Not Implemented`** when the wrapped driver lacks the required fault interface (`LinkMatrixDriver`, `PauseableDriver`, `S3FaultDriver`+`S3Sim`, or `LeaderAwareDriver`) |
| `POST /v1/admin/snapshot` | `{"partition":1,"lagging_node":0}` | `{"ok":true,"partition":1,"lagging_node_id":3,"snapshot_id":"...","snapshot_bytes":...,"wire_bytes":...,"replay_entries":...,"duration_ms":...}` | `400` invalid partition/node; `503`/`504` on failure |

### Sound `:ok` / `:fail` / `:info` Mapping & `:absent` Sentinel

1. **Error classification:** Every non-2xx error carries `{"error":"...","code":"...","ambiguous":bool}`. In `jepsen/src/jepsen/treedb.clj`:
   - Deterministic rejections (`400`, `405`, `412`, `413`, `501`, or `ambiguous: false`) map to `:fail`.
   - Indeterminate mutation errors (`503`, `504`, `500`, socket timeouts, connection resets) map to **`:info`** so Jepsen permanently retires the process ID and Knossos/Elle treat the mutation as possibly committed.
   - Side-effect-free read failures map to `:fail`.
2. **Strict lost-write detection (`:absent` sentinel):** Official `knossos.model/cas-register` treats `nil` on `:read` as a wildcard (for invocation templates). Both `jepsen/src/jepsen/verify_edn.clj` and `jepsen/src/jepsen/treedb.clj` initialize `(knossos.model/cas-register :absent)` and encode missing/deleted keys on `:ok` reads and `:cas` expectations as `:absent`. As a result, a lost committed write (write `"v1"` `:ok` followed by not-found read `nil` `:ok`) is strictly rejected with `valid? false` rather than matching the wildcard!
3. **Fail-closed nemesis verification (`nemesis-checker` + `/v1/health` preflight):** In `http-bridge` mode, `treedb-test` validates requested fault names and queries `GET /v1/health` upfront so unsupported combinations (e.g., `clock` in `http-bridge` mode, `partition-majorities-ring` against a driver with `link_matrix: false`, or `s3-fault` against a driver with `s3_fault_foreground: false`) fail immediately. Additionally, `nemesis-checker` inside `checker/compose` fails the run (`:valid? false`) if any nemesis invocation returned an error/non-200 status/exception, if any requested fault failed to execute (including `:kill-node-fallback`), if `:s3-fault` observed zero `s3_requests_during_fault` or zero `s3_faults_injected`, or if final recovery/heal failed.
4. **Per-run key namespace isolation:** Every `treedb-test` invocation generates a unique `:key-prefix` (overridable via `--key-prefix`) applied to all wire keys sent to `/v1/kv/*` and `/v1/txn/append`, while keeping clean logical keys in Knossos/Elle histories so successive tests against a persistent bridge/cluster never collide on prior state.

---

## Running `serve-jepsen` (Phase 0)

Build the binary and launch the HTTP bridge against any registered `ClusterDriver`:

```sh
make cluster-bench
./bin/treedb-cluster-bench serve-jepsen \
  -listen=127.0.0.1:18080 \
  -driver=etcd-multiraft \
  -nodes=3 \
  -partitions=4 \
  -rtt=1.5ms \
  -fsync=true \
  -s3-latency=4ms
```

Verify liveness and capabilities:

```sh
curl -fsS http://127.0.0.1:18080/v1/health
```

---

## Offline Knossos EDN Cross-Verification (`0A-1` / `0A-2` Audits)

Export a real `B6` Jepsen EDN history with Go `clusterbench` and verify it with official Clojure Knossos (`knossos.competition/analysis`), including negative controls (`stale_read_invalid.edn` and `lost_write_invalid.edn`):

```sh
# One-command build + B6 smoke EDN export + Knossos verification + negative controls:
make jepsen-verify-edn

# Verify an existing EDN artifact exported by 0A-1 or 0A-2 (e.g. host111 full shootout):
make jepsen-verify-edn JEPSEN_EDN=/tmp/clusterbench/etcd-multiraft.b6.edn

# Direct script invocation (uses native `lein` if installed, else Docker `clojure:temurin-21-lein` with cached volume `treedb-jepsen-m2`):
./jepsen/scripts/verify_edn.sh --negative-control /tmp/clusterbench/etcd-multiraft.b6.edn
```

Exit codes:
- `0` iff structural checks pass AND every key in the history is strictly linearizable (`valid? true`).
- `1` if any key is non-linearizable (`valid? false` or `:unknown`) or structural invariants (monotonic `:index`, `:info` process-ID retirement) fail.

---

## End-to-End Official Jepsen Smoke Runs (Knossos + Elle)

Run both official Jepsen workloads (`register` via Knossos and `append` via Elle `list-append` `:strict-serializable`) with `partition-majorities-ring` over the Phase 0 `http-bridge` nemesis:

```sh
# Starts serve-jepsen automatically, runs register + append, writes standard Jepsen store/ reports:
make jepsen-docker-smoke

# Customize driver, nemesis catalog, duration, or concurrency:
make jepsen-docker-smoke \
  JEPSEN_DRIVER=safekeeper \
  JEPSEN_NEMESIS=partition-majorities-ring,kill-leader,pause-node \
  JEPSEN_TIME_LIMIT=30 \
  JEPSEN_CONCURRENCY=6

# Exercise foreground object-store S3 fault injection against s3cas:
make jepsen-docker-smoke \
  JEPSEN_DRIVER=s3cas \
  JEPSEN_WORKLOADS=register \
  JEPSEN_NEMESIS=kill-leader,pause-node,s3-fault \
  JEPSEN_TIME_LIMIT=18 \
  JEPSEN_CONCURRENCY=4
```

Standard Jepsen artifacts (`history.edn`, `history.txt`, `results.edn`, `jepsen.log`, `timeline.html`) are written under `jepsen/store/` (gitignored).

### Docker Compose Execution

```sh
# Phase 0 (http-bridge):
docker compose -f jepsen/docker/docker-compose.yml up --abort-on-container-exit --exit-code-from jepsen-control
```

---

## Phase 0 → Phase 1 Reuse (`tree-db/treedb-distributed` OS/Container Nemeses)

When Phase 1 standalone `treedb-cluster` daemons implement the `/v1/kv/{read,write,delete,cas}`, `/v1/txn/append`, `/v1/health`, and `/v1/admin/snapshot` endpoints:

1. Build Linux `treedb-cluster` binaries into `bin/` (or set `TREEDB_CLUSTER_BIN_DIR`).
2. Start the Phase 1 OS-level container topology (`n1`, `n2`, `n3` with `NET_ADMIN`, `iptables`, `tc`, and SSH; `SYS_TIME` is intentionally omitted because Linux containers share the host realtime clock):
   ```sh
   docker compose -f jepsen/docker/docker-compose.yml --profile os-container up -d n1 n2 n3
   ```
3. Run the **exact same** `jepsen.treedb` Clojure suite in `os-container` mode targeting per-node HTTP endpoints (`--node-port 18080`) with real OS-level nemeses (`iptables` `partition-majorities-ring` / `partition-halves`, `SIGSTOP`/`SIGCONT` `hammer-time`, or `SIGKILL`; `--nemesis clock` requires isolated VMs or `libfaketime` rather than shared-host Docker):
   ```sh
   lein run test \
     --nodes n1,n2,n3 \
     --username root --password root \
     --nemesis-mode os-container \
     --nemesis partition-majorities-ring \
     --node-port 18080 \
     --workload append \
     --concurrency 6 \
     --time-limit 60
   ```

---

## Verified Execution Receipts (`host185`)

All 4 acceptance criteria were verified empirically on leased `host185` (`linux/amd64`, Go `1.26.0`, Docker `29.1.3`, `clojure:temurin-21-lein` / `treedb-jepsen-control:local`, official `jepsen 0.3.8`, `knossos 0.3.12`, `elle 0.2.2`):

### 1. Go Format, Vet, Race Tests & CI Parity (`go.mod` / `.github/workflows/ci.yml` untouched)
```sh
gofmt -l clusterbench cmd/treedb_cluster_bench
go vet -trimpath ./clusterbench/... ./cmd/treedb_cluster_bench ./cmd/benchprof ./internal/benchprof ./cmd/unified_bench ./cmd/mongo_gateway_bench ./cmd/clickbench_treedb
go test -p 1 -trimpath -race -count=1 -timeout 10m ./clusterbench/... ./cmd/treedb_cluster_bench
go build -trimpath ./cmd/treedb_cluster_bench ./cmd/unified_bench ./cmd/benchprof ./cmd/mongo_gateway_bench ./cmd/clickbench_treedb
```
- `clusterbench/jepsenhttp`: **PASS** (`2.794s`, including fail-closed `HTTP 501` negative tests for missing `CASDriver`, `AppendTxnDriver`, `LinkMatrixDriver`, `PauseableDriver`, `S3FaultDriver`, `LeaderAwareDriver`, plus full `etcd-multiraft` round-trip tests for `/v1/health`, `/v1/kv/{read,write,delete,cas}`, `/v1/txn/append`, `/v1/admin/nemesis`, `/v1/admin/snapshot`).
- `cmd/treedb_cluster_bench`: **PASS** (`16.001s`, existing B5/B6 smoke tests + `TestCLI_ServeJepsenLifecycleAndEndpoints`).
- All remaining `clusterbench/...` packages (`clusterbench`, `dragonboat`, `etcdmultiraft`, `s3cas`, `safekeeper`, `shared`): **PASS**.

### 2. Offline Knossos EDN Cross-Verifier (`make jepsen-verify-edn`)
```sh
make jepsen-verify-edn
```
- Real `etcd-multiraft.b6.edn` (`B6` smoke, seed `42`, `5/5` fault steps, Porcupine `ok`, `0/1117` lost writes, `4076` EDN events = `4064` client + `12` nemesis across `17` keys):
  - Official `knossos.competition/analysis (knossos.model/cas-register)`: **`"valid?" : true`** (`340.3 ms`, exit `0`).
- Negative control 1 (`jepsen/fixtures/stale_read_invalid.edn`, stale read `"v1"` after `"v2"` committed):
  - Official Knossos: **`"valid?" : false`** (`28.6 ms`, exit `1`).
- Negative control 2 (`jepsen/fixtures/lost_write_invalid.edn`, absent read `nil` -> `:absent` after `"committed-v1"` committed):
  - Official Knossos: **`"valid?" : false`** (`31.5 ms`, exit `1`).

### 3. Official Jepsen End-to-End Smoke Runs (Knossos `register` + Elle `append`)
```sh
make jepsen-docker-smoke \
  JEPSEN_DRIVER=etcd-multiraft \
  JEPSEN_WORKLOADS="register append" \
  JEPSEN_NEMESIS=partition-majorities-ring \
  JEPSEN_CONCURRENCY=4 \
  JEPSEN_TIME_LIMIT=15
```
- **`register` (official Knossos `cas-register` + `timeline/html`):**
  - Store: `jepsen/store/treedb-register-http-bridge-partition-majorities-ring/<ts>/{results.edn,history.edn,history.txt,jepsen.log,test.jepsen,independent/}`
  - Result: **`{:valid? true}`** (`284` ops: `227` ok, `57` fail CAS mismatches, `0` info; `150` reads, `62` writes, `72` CAS across `13` independent keys; `:nemesis :partition-majorities-ring` + `:heal` confirmed in `history.txt`).
- **`append` (official Elle `list-append` `:strict-serializable`):**
  - Store: `jepsen/store/treedb-append-http-bridge-partition-majorities-ring/<ts>/{results.edn,history.edn,history.txt,jepsen.log,test.jepsen}`
  - Result: **`{:valid? true}`** (`301` multi-key read/append transactions: `301` ok, `0` fail, `0` info; `:nemesis :partition-majorities-ring` + `:heal` confirmed in `history.txt`).
- **Multi-fault stress check (`JEPSEN_NEMESIS=partition-majorities-ring,kill-leader,pause-node,s3-fault`, `JEPSEN_TIME_LIMIT=18`, `JEPSEN_NEMESIS_INTERVAL=2`):**
  - Both `register` (Knossos) and `append` (Elle `:strict-serializable`, `349/349` ok multi-key transactions) passed with **`{:valid? true}`** while injecting `partition-majorities-ring`, `kill-leader`, `pause-node`, `s3-fault`, and `heal`.
- **Phase 1 `os-node` Dockerfile target:** Verified `docker build --target os-node -f jepsen/docker/Dockerfile jepsen` builds cleanly with `openssh-server`, `iptables`, `iproute2`, `procps`, and `curl`.
