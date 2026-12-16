# PostgreSQL and TreeDB comparison

Use fresh, clean checkouts on a leased Linux host, Python 3.11+, Go 1.26,
a C compiler, and a private, writable PostgreSQL 17 installation with
server headers, pgbench, libpq, and its dependencies. Use an extracted Debian PG17 tree containing
`usr/lib/postgresql/17/{bin,lib}`, `usr/include/postgresql/17/server`,
and `usr/share/postgresql/17/extension`. Build as a non-root user.
The builder copies this private tree into a fresh `bin/pg17` and installs
the extension there. Keep the output outside the source prefix. Use only
that copy with the matching binaries. Never use a system installation.
Use treedb-integrations 81f9a0d or a compatible successor with the run
signal handlers and sampled mixed-read API. Cancellation during teardown
is deferred until the coordinator finishes reaping services.
Each measurement starts private services and a new data directory.

| Arm | API and data model | Workloads |
| --- | --- | --- |
| postgres | PostgreSQL heap over TCP | All |
| postgres-fdw | PostgreSQL over TCP to the TreeDB FDW with Unix IPC | YCSB and the three-column SQL replay |
| pgwire-row | TreeDB pgwire over TCP, typed rows | All, with individual failures recorded |
| pgwire-document | TreeDB pgwire over TCP, BSON documents | YCSB and direct queries with explicit typed projections |
| nativewire | TreeDB NativeWire over TCP, BSON documents | YCSB |
| embedded-sql | TreeDB Embedded SQL in the client process | YCSB |

NativeWire carries document operations. It does not accept SQL. The libpq
replay requires a server. Use the four-way postgres-fdw replay for separate
in-process SQL timings. The FDW test store has a fixed schema incompatible
with the stock banking tables. The document backend cannot provide the
typed COPY and pgbench constraints. Its direct loads use typed inserts.

## Build and run

Set GO_P from the compute lease and use absolute paths. Set LIBPQ to the
actual shared library path if required by the FDW harness. On a private
Debian package extraction add the prefix's usr/include to CPATH and the
libpq directory to LD_LIBRARY_PATH. Run from the benchmark checkout.

```sh
export ENGINE_DIR=/path/to/treedb
export FDW_DIR=/path/to/treedb-integrations/postgres-fdw
export PG_PRIVATE_PREFIX=/path/to/private-pg17
export GOMAXPROCS="${GO_P:?use assigned Go parallelism}"
export GOFLAGS="-p=$GO_P"
work=$(mktemp -d)
python3 -B -m unittest discover -s scripts/pg_matrix
python3 -B scripts/pg_matrix/run.py --plan --preset full >"$work/plan.jsonl"
bash scripts/pg_matrix/build.sh "$work/bin"
python3 -B scripts/pg_matrix/run.py --preset smoke --bin "$work/bin" \
  --sha "$(git -C "$ENGINE_DIR" rev-parse HEAD)" --fdw "$FDW_DIR" \
  --prefix "$work/bin/pg17" --work-dir "$work" --out "$work/smoke"
```

Smoke requests 1,000 records and 200 operations at one and four clients.
Full requests 64,000, 1,000,000 and 10,000,000 records at 1, 4, 8, 16,
32, 64 and 128 clients. It rotates arm order across three repetitions,
with 100,000 requested operations per cell. Use `--preset full` with
`--records`, `--clients`, `--suite` or `--workload` to split jobs at complete
workload, size and concurrency boundaries. Keep all three repetitions and
every arm in plan order within each job so the arm order rotates. Reserve
`--arm` and `--rep` for diagnostics. Use a new output directory per job.
The default timeout is 600 seconds per cell, including setup. Size the job
and `--timeout` for the data volume. The whole preset spans 6,048 cells,
including explicit unsupported combinations.

Recheck the raw rows against the full plan after reassembly. Reject duplicate,
missing, out-of-order or failed required cells. Match host, settings, engine,
harness and binary identities within each capture. Check operation counts,
durability, seed, traces and checksums across arms **within each repetition**.
Pair engine revisions by the same repetition. Require all three matched
repetitions before computing full-preset medians.

SQL replay deliberately samples new keys each repetition. The pinned harness
uses client index `i` and repetition `rep` to seed ordinary replay with
`23 + 17*i + 71*rep`, mixed readers with `101 + 19*i + 73*rep` and the
mixed writer with `101 + 73*rep`. The runner checks the returned repetition
and compares write digests within that repetition. Digests may differ
between repetitions. COPY uses deterministic input. The CLI seed applies
to YCSB and pgbench, and SQL records have a null seed.
Separate coverage files cannot qualify a combined group.
Never rank a partial group.

## Reading results

- manifest.json contains source and binary identities, hardware and settings.
  The builder verifies the Go module workspace. The runner records and checks
  digests of all five binaries and the installed FDW library, control and SQL
  files. It also checks Go build IDs and benchmark and FDW revisions before launch.
- results.jsonl keeps successes, failures and unsupported cells. coverage.json
  checks required arms, matching parameters, positive completed work, errors
  and verification. A failed cell makes the process exit nonzero. Check the
  numbered directory for client logs. Treat raw logs and retained failed
  databases as private. Verify cleanup and rerun infrastructure failures.
- YCSB reports warmup and timed trace hashes, final readback checksums,
  throughput and nanosecond latency percentiles. See ../../cmd/pg_ycsb for
  client-specific durability and semantics. Never compare unlike traces.
- Direct SQL uses BIGINT keys, bucket modulo 128 and 128-byte payloads.
  The FDW replay owns deterministic read and update sequences. Query and
  mixed read/write percentiles are in microseconds. Direct SQL and pgbench
  round the requested operations down to a whole per-client count, minimum
  one. Mixed uses one writer with half that count, minimum ten. COPY uses
  single-stream text batches of up to 2,000 rows. Check cardinality and
  read back ID, bucket and payload at the first, middle and last keys.
  Each mixed reader checks all 128 rows of query 0 and every 32nd query
  thereafter, outside the timed request but inside overall throughput.
  Report its rows/s and
  batch latency separately. Other writes use durable acknowledgment.
- pgbench uses prepared stock select-only and tpcb-like scripts after
  identical manual schema creation and text COPY. Stock initialization
  uses unsupported multi-table operations and storage options. Report
  account_rows and scale separately from the requested size. Minimum
  scale one means 100,000 accounts. Check transaction counts, history and
  balances. A zero exit can include failed transactions. The runner checks
  completed, planned and failed counts before parsing latencies. See the
  failed cell's reason and its pgbench.log and pgbench_log.* files. Keep
  aborted or incomplete runs out of comparisons.
- process_cpu_seconds covers the whole cell including setup and shutdown.
  max_child_rss_kib is the largest child high-water mark, not a simultaneous
  sum. Disk bytes include the private cluster or service data directories,
  including WAL, after a 250 ms settling period. For YCSB, the client
  samples the whole cell directory via `-measure-dir` after verification
  and before it drops the table or collection or deletes the database.
  A missing or zero pre-cleanup sample fails the cell. For SQL and
  pgbench the runner measures before server shutdown. These measures
  cannot be attributed solely to timed operations. Allocation evidence
  requires the separate focused Go benchmarks.

## Comparing engine revisions

Use fresh output directories for both revisions. Supply all shards of one
revision together. Keep failed attempts separately and document the reason
for any replacement run. The [diagnostic baseline](../../docs/benchmarks/pg17-baseline/README.md)
illustrates the difference between compatibility and throughput evidence.

```sh
python3 -B scripts/pg_matrix/report.py --before "$work"/baseline-* \
  --after "$work"/candidate-* >"$work/comparison.json"
```

The tool requires distinct engine revisions and the same harness, host,
settings and cell keys. It rejects duplicate cells, mixed builds, group
splits and results recorded outside plan order. Keep each job in the canonical
order from the unfiltered plan. Check SQL update digests for matching arms
and matching before/after repetitions. The SQL replay varies the trace by
repetition. YCSB repeats the same seed and trace. The final report requires matching Go build stamps and recorded
SHA-256 digests for every program and installed FDW file. Results include the
median, minimum and maximum of the three repetitions. The range describes
run-to-run variation. Each p99 summary is the median of three reported
p99 values. YCSB latency estimates use histogram bucket upper bounds.
The reader checks the raw YCSB engine, client, workload, durability, load
acknowledgments, warmup trace, verification counts and checksums against
each passing record. It rejects failed cleanup, errors and timeouts.
The report recomputes YCSB throughput and p50, p95 and p99 from the
client's elapsed time, completed operations and log2 histogram. It checks
that disk usage agrees with the positive sample taken before cleanup.
Use the emitted raw records for operation counts, trace hashes and errors.

Exit status zero requires both full plans, 100,000 requested operations,
and all applicable cells passing. Incomplete captures produce a nonzero
status. An unmatched group has no performance ratios. The before and after
exclusion lists include unsupported cells and failures. Never use a
partial set of arms or substitute timings from another host.
