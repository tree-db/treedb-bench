# PostgreSQL and TreeDB YCSB

Run one worker-count/workload cell against a disposable database. The runner
reports load, warmup, measurement, and verification separately. Server and
foreign table setup are owned by the caller.

## Build and run

Use a leased Linux host and separate clean benchmark and TreeDB checkouts. Build
all Go components of the experiment in a temporary workspace that uses the
same TreeDB checkout. Replace the two paths and the Go parallelism with the
leased host's values.

```sh
bench=/path/to/treedb-bench
engine=/path/to/treedb
parallelism=3
scratch=$(mktemp -d)
engine_sha=$(git -C "$engine" rev-parse HEAD)
test -z "$(git -C "$engine" status --porcelain)" || exit 1
export GOWORK="$scratch/go.work"
(
  cd "$scratch"
  go work init "$bench" "$engine"
)
cd "$bench"
go test -p "$parallelism" -trimpath -race ./cmd/pg_ycsb
go vet -p "$parallelism" -trimpath ./cmd/pg_ycsb
go run -p "$parallelism" -trimpath ./cmd/pg_ycsb -help
go build -p "$parallelism" -trimpath -ldflags "-X main.engineBuildSHA=$engine_sha" \
  -o "$scratch/pg_ycsb" ./cmd/pg_ycsb

"$scratch/pg_ycsb" -engine-sha "$engine_sha" -arm embedded-sql -workload F \
  -records 1000 -warmup-ops 100 -ops 1000 -clients 4 -seed 42 -payload-bytes 128 \
  -scan-length 8 -load-batch 2000 -timeout 10m -op-timeout 30s > embedded-F.json
```

The binary checks `-engine-sha` against the build stamp. The caller checks the
clean checkout and uses that revision for the wire servers and FDW owner. Build
the wire servers from the same workspace.

```sh
go build -p "$parallelism" -trimpath -o "$scratch/nativewire" treedb.dev/cmd/treedb-native-server
go build -p "$parallelism" -trimpath -o "$scratch/pgwire" treedb.dev/cmd/treedb-pgwire
```

For isolated NativeWire and pgwire servers, use the following launch commands
in separate processes. Each server prints its bound address.

```sh
"$scratch/nativewire" -addr 127.0.0.1:0 -dir "$scratch/native-data" -profile command_wal_durable
"$scratch/pgwire" -addr 127.0.0.1:0 -dir "$scratch/row-data" -default-engine row -durability command-wal-durable
"$scratch/pgwire" -addr 127.0.0.1:0 -dir "$scratch/doc-data" -default-engine document -durability durable
```

Repeat the client command with each arm and the same workload flags. Supply the appropriate
connection and profile arguments for each cell.

| `-arm` | Client and setup |
| --- | --- |
| `embedded-sql` | TreeDB `database/sql` in-process with a row table. Uses a new temporary directory by default. `-dir` can name a new directory under an existing parent. The runner closes and removes its directory. |
| `nativewire` | `-native-addr HOST:PORT` for a standalone TreeDB NativeWire server. Creates a BSON document collection with the unique ascending `int64` index `ycsb_id` on `id`. Inserts and updates request `AckSynced`. |
| `pgwire-row` | `-dsn URL -server-durability command-wal-durable` for TreeDB pgwire launched in that profile. Explicit `ENGINE = row` with a primary key on `id`. |
| `pgwire-document` | `-dsn URL -server-durability durable` for TreeDB pgwire launched in that profile. Explicit `ENGINE = document` with BSON format and a unique index on `id`. |
| `postgres` | `-dsn URL` for PostgreSQL. Uses a logged heap table with a primary key on `id`. Requires `fsync=on` and `synchronous_commit=on`. |
| `postgres-fdw` | `-dsn URL -precreated -server-durability command-wal-durable` for PostgreSQL with the durable TreeDB owner. Requires a freshly created `treedb_ipc` foreign table backed by a persistent TreeDB store and the same PostgreSQL settings. Record the FDW engine and owner options in the matrix manifest. |

Set `PG_YCSB_DSN` to supply the DSN through the environment. For either
isolated TreeDB pgwire listener above, use a passwordless loopback URL such as
`postgres://benchmark@127.0.0.1:PORT/postgres?sslmode=disable`. For remote
PostgreSQL with password authentication, configure certificate and hostname
verification with `sslmode=verify-full` and the appropriate root certificate.
The runner creates and drops its external destination unless `-precreated` is given.
If the SQL server does not acknowledge CREATE or report a definite rejection,
the failed cell reports a cleanup error with `actual_target` for reconciliation.
`-target` defaults to `ycsb`. The runner uses it as a prefix for a unique
external target and reports the resulting name in `actual_target`. With
`-precreated`, it uses the exact name. Precreated targets must be empty and
isolated, and the caller removes them after the run. Precreated PostgreSQL heap
and foreign tables need `BIGINT` `id`, `BIGINT` `bucket`, and `BYTEA` `payload`
columns. The heap table needs a usable B-tree primary key on `id`. The FDW
requires exactly those three columns in that order. Both TreeDB pgwire arms
require runner-created targets because the catalog cannot verify the key on
`id` for caller-owned tables. The row arm creates a `BIGINT` primary key on
`id`. The document arm creates a BSON table with a unique int64 index on `id`.
The SQL columns are `id BIGINT`, `bucket BIGINT`, and `payload BYTEA`.
NativeWire uses the equivalent BSON `int64` fields and generic BSON binary
payload. `bucket` is `id % 128`.
The pgwire and FDW owner durability flag records the launcher-verified profile.
A compatibility `SHOW` from TreeDB pgwire does not verify its runtime profile.

## Workload and controls

| Workload | Operation mix | Key selection |
| --- | --- | --- |
| A | 50% point read, 50% update | Per-worker Zipfian |
| B | 95% point read, 5% update | Per-worker Zipfian |
| C | 100% point read | Per-worker Zipfian |
| D | 95% point read, 5% insert | Per-worker latest |
| E | 95% ordered scan, 5% insert | Zipfian scan starts in the loaded key space |
| F | 50% point read, 50% read-modify-write | Per-worker Zipfian |

Operation proportions are sampling probabilities. The result records the exact
attempted and completed count for each operation. Each worker has its own
connection, PCG stream, counters, and disjoint mutation keys. Zipfian selection
uses exponent 1.1 on each worker's initial key partition. D gives the
highest probabilities to the worker's own recent inserts, then walks backward
over loaded keys in its partition. E scans exactly `-scan-length` consecutive
loaded ids. SQL uses an ordered id range and NativeWire uses an indexed
ordered range. Newly inserted ids cannot change which rows another worker's
scan should return. F performs a point read followed by a single autocommit or
synced update on a key owned by that worker. It uses two calls and provides no
atomic RMW transaction guarantee.

The matched three-field schema, per-worker locality, fixed-length scans, and
binary payloads are variations from upstream YCSB. Load uses sequential ids and
one multi-value SQL insert or NativeWire batch per acknowledgment. `-load-batch`
defaults to 2000, with a shorter last batch. Warmup has independent per-worker
random streams and its acknowledged writes are included in the reference state.
The runner checks read results during both phases, then verifies cardinality
and every row's final contents against the reference state. An acknowledged
update overwritten before any read of that key can escape detection. Teardown
runs outside measurement under its own bounded context.

Pass `-measure-dir PATH` to report `disk_bytes_before_cleanup` after successful
verification. The runner waits 250 ms, then sums the logical sizes of regular
files recursively under the directory before closing clients or cleaning up
the target. It skips symlinks and fails the cell on a traversal error or cell
timeout. Use a dedicated storage directory for each cell and give Embedded
SQL the same explicit path for `-dir` and `-measure-dir`. The field is
omitted when `-measure-dir` is omitted.

Every valid invocation emits one JSON cell with a result status, durability
evidence, settings, operation counters, per-phase trace checksums, latency and
verification. Latency uses log2 nanosecond bins where bin 0 is zero and bin
`i` covers `2^(i-1)` through `2^i-1`. Reported p50, p95, and p99 use bin
upper bounds. Histograms bear only completed logical operations. Physical
read/write/scan counts are successful calls during the stated phase, including
the two component calls of F. Error details and partial counters remain
available when a cell fails. A missing row, wrong bucket or payload, unexpected
result count, timeout, or cleanup failure disqualifies the cell. Exit codes are
0 for `passed`, 1 for `failed`, and 2 for invalid invocation
or a backend-reported `unsupported` cell. Invalid invocation is on stderr
and valid unsupported cells emit JSON. Do not compare the throughput of failed
or different-semantics cells.

The runner accepts 1–128 workers and requires at least one initial record and
one measured operation per worker. It accepts up to 10 million initial records
and 100 million operations per phase. Warmup may have zero operations. It uses
16–4096 byte payloads, 1–2000 rows per load acknowledgment, and 1–1024 rows per
scan. Workload E requires the scan length to fit within the initial records.
Choose a load batch that fits
the target's configured protocol frame limits. Verification scans all seeded
rows and reads all acknowledged inserts, so reserve cell time for this pass.
`-timeout` sets the cell deadline and `-op-timeout` sets operation and cleanup
deadlines. Cleanup waits for synchronous close and Embedded SQL directory
removal to finish, then reports a deadline error if they took too long. A
successful backend acknowledgment that is available after the load deadline is
counted in the load report alongside the deadline error and a failed cell.
