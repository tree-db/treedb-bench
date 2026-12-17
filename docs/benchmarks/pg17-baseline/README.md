# PostgreSQL 17 compatibility and performance

TreeDB is pre-alpha. The [merged compatibility replay](main/README.md)
on [851dacbf](https://github.com/tree-db/treedb/commit/851dacbfd3cc0ebbe702e71387bd839ff69d2574)
matched 32 of 41 statements, up from 23, without losing any previous
matches. Three of 229 upstream files still match exactly. Six of seven
client exercises pass. SQLAlchemy reflection and Hindsight migration
remain blocked. See the [nine differences](main/README.md#remaining-differences)
for the type and error behavior that clients still need to handle.

## Six paths on the merged engine

The [matched YCSB runs](matched/README.md) cover A through F on 33faaf80
and 851dacbf. All 216 short runs passed the trace, operation count and
readback checks. Each used runner 707cae7, PostgreSQL 17.12 where applicable,
64,000 records, four clients, 128-byte payloads and one Go worker per process
on host171. These are medians of three 400-operation runs on 851dacbf.
C reads 400 records. A reads 194 and updates 206. The p99 values are
histogram bucket upper bounds in microseconds.

| Path | Access | C ops/s | C p99 µs | A ops/s | A p99 µs |
| --- | --- | ---: | ---: | ---: | ---: |
| PostgreSQL heap | SQL to PostgreSQL | 80,271.4 | 131.07 | 19,198.0 | 524.29 |
| PostgreSQL + TreeDB FDW | SQL to PostgreSQL, then IPC | 76,173.1 | 131.07 | 7,654.7 | 4,194.30 |
| TreeDB pgwire row | SQL on typed rows | 39,900.4 | 1,048.58 | 9,388.1 | 1,048.58 |
| TreeDB pgwire document | SQL on BSON fields | 41.4 | 268,435.46 | 43.1 | 268,435.46 |
| TreeDB NativeWire | Document API by key | 97,531.6 | 262.14 | 625.0 | 16,777.22 |
| TreeDB Embedded SQL | SQL in process | 252,228.9 | 16.38 | 10,461.1 | 524.29 |

NativeWire reads a document directly by key. The SQL document query
filters on a projected BSON field. Even a unique index on that field
left the [projected scan](bson/README.md) in place. Restricting projection
to matching rows could hide errors in other rows or bypass the scan limit.
TreeDB Embedded SQL avoids a network hop.

On A the [NativeWire driver](https://github.com/tree-db/treedb-bench/blob/707cae794fb4834e710dddce86c47b9cccd27d72/cmd/pg_ycsb/native.go#L180)
requests a synced acknowledgment on each update. That path includes a
[flush and checkpoint](https://github.com/tree-db/treedb/blob/851dacbfd3cc0ebbe702e71387bd839ff69d2574/protocol/nativewire/server_mutation.go#L977-L989).
A write profile is needed to attribute the time. Treat these short runs
as diagnostics. Even the unchanged PostgreSQL control moved 24% on A.
Each path has its own acknowledgment costs.

## What held up in longer runs

The [longer test](longer/README.md) alternated build order over six
pairs. It covers the five paths that completed the separate 100,000-read
attempt. Both builds hit the 600-second deadline on pgwire document.
Keep that timeout visible when comparing the following results.
All 360 observations in the rerun passed. Another 35 from an earlier
attempt with mismatched worker counts were excluded as a group.

The table gives median operations per second on 851dacbf. Each run
used 64,000 rows and four clients. C used 100,000 operations, the
other workloads used 4,000. A and F each wrote roughly half the time.
E included eight-row scans. See the [paired changes](longer/README.md)
for before and after p99 latency, CPU, observed ranges and the exact mixes.

| Path | A | B | C | D | E | F |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 29,540.1 | 74,235.0 | 94,382.5 | 76,292.6 | 58,079.3 | 27,556.1 |
| PostgreSQL + TreeDB FDW | 11,862.8 | 39,427.9 | 95,160.3 | 35,102.2 | 30,171.4 | 11,327.7 |
| TreeDB pgwire row | 8,662.6 | 30,679.3 | 76,924.7 | 34,257.2 | 28,511.4 | 7,917.4 |
| TreeDB NativeWire | 630.4 | 6,077.3 | 163,344.4 | 6,362.3 | 6,996.0 | 629.6 |
| TreeDB Embedded SQL | 11,297.2 | 61,806.2 | 194,682.9 | 68,207.6 | 36,807.9 | 11,311.7 |

The apparent 50.5% drop for NativeWire C in the short runs did not
recur. In the longer runs the median paired change was +2.8% with a
range of −26.6% to +42.2%. Pgwire row C was 1.5% to 5.1% faster in
all six pairs. The PostgreSQL control varied even with unchanged software.

Pgwire row throughput was lower in every 4,000-operation pair on A and D.
The median changes were −6.0% and −14.3%. Their median p99 buckets
doubled. The short D result had pointed in the opposite direction.

### SQL writes at 100,000 operations

The [SQL follow-up](write-check/README.md) repeated the five workloads
with writes on PostgreSQL heap and TreeDB pgwire row. Both use the
same fixed trace for a given workload. Each cell below summarizes six
pairs. The change column uses the median of the six throughput ratios.
It can differ from the change between the two column medians. The C row
is the read-only control from the five-path test.

| Workload | PostgreSQL ops/s after | pgwire ops/s before | pgwire ops/s after | pgwire paired change | pgwire change range | pgwire p99 µs before → after |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 29,432.8 | 8,600.1 | 8,361.1 | -2.9% | -5.0% to -0.2% | 2,097.15 → 2,097.15 |
| B | 77,165.0 | 38,792.6 | 38,682.2 | -0.1% | -2.8% to +3.5% | 524.29 → 524.29 |
| C | 94,382.5 | 75,045.8 | 76,924.7 | +1.9% | +1.5% to +5.1% | 262.14 → 262.14 |
| D | 77,788.4 | 38,664.0 | 38,890.5 | +1.0% | -1.7% to +2.9% | 524.29 → 524.29 |
| E | 61,218.3 | 31,374.6 | 31,681.3 | +0.7% | -0.2% to +3.5% | 1,048.58 → 1,048.58 |
| F | 28,946.5 | 7,587.5 | 7,730.5 | +1.9% | -0.5% to +4.4% | 2,097.15 → 2,097.15 |

A remained slower across all six pairs. Its p99 difference did not
persist. D changed by +1.0% with individual pairs on both sides of
zero. The 4,000-operation decline on D did not recur at this length.
Preserve the write results as open performance findings. A profile
on the same durable path and a controlled comparison between intermediate
commits are needed before attributing a difference to any particular patch.

## Qualification coverage

The full plan contains 6,048 cells per engine revision. Of those, 4,275
require a measurement and 1,773 have an explicit exclusion. The 810
required pgwire document cells include all six YCSB mixes. A timeout
on this path blocks the comparison even when every other path finishes.
The [100,000-read YCSB C runs](full-read/README.md) use the full
operation count for one repetition at 64k records and four clients.
On both builds, five paths verified the same trace. The pgwire document
path exceeded the 600-second deadline on both attempts. No rate can be
inferred from a timeout. Final qualification stays open in [#32](https://github.com/tree-db/treedb-bench/issues/32).

The [smoke plan and SQL replay](checks-171/README.md) keep excluded
paths and failed attempts visible. The smoke result changed from
133 passes, 57 exclusions and two failures to 134 passes, 57 exclusions
and one failure. On each build four SQL paths agreed on both update and
mixed read/write traces in each of three repetitions with zero timed retries.

## Stock pgbench concurrency

The select-only sweep covers 1, 4, 8, 16, 32, 64 and 128 clients.
It uses prepared statements, scale one and 100,000 account rows.
Each point below is a median of three runs at 64 clients. The worker
limit applies to the Go server. PostgreSQL uses separate backend
processes and was measured again for each configuration.

| Go workers | Engine | pgwire TPS | pgwire p99 µs | PostgreSQL TPS | PostgreSQL p99 µs |
| --- | --- | ---: | ---: | ---: | ---: |
| [1](select-only/README.md) | 33faaf80 | 164,246 | 2,233 | 644,635 | 239 |
| 1 | 851dacbf | 176,509 | 1,734 | 696,772 | 182 |
| [3](select-concurrency/README.md) | 33faaf80 | 418,378 | 744 | 672,791 | 172 |
| 3 | 851dacbf | 449,131 | 618 | 694,034 | 174 |

On 851dacbf, one worker reached 176,399 TPS at four clients, then stayed
between 173k and 179k through 128 clients while latency rose. With three
workers pgwire reached 449,131 TPS at 64 clients and 442,375 at 128.
These read-only results do not establish write scalability.

[Stock banking](banking/README.md) now completes 200/200 transactions at
one client. At four clients pgwire committed 114/200 and PostgreSQL
committed 200/200. A separate verbose run on the reviewed timestamp
change traced all 18 failures in 40 attempts to serialization conflicts
at END. A two-session branch update reproduced the conflict without
using the history table. The original smoke reader treated a pgbench
failure marker as a latency. The corrected reader retains the failure
and reports the transaction counts.

### Why qualification is still open

The report covers the selected [merged engine](https://github.com/tree-db/treedb/commit/851dacbfd3cc0ebbe702e71387bd839ff69d2574) and [baseline](https://github.com/tree-db/treedb/commit/33faaf8080000c48a9c1f9d7a6ef5d4689ce388d). It preserves the original YCSB document predicate, the stock banking script, durability and the 600-second whole-cell deadline. Both builds timed out on the same full-length YCSB C document cell at the smallest record count. Four-client banking on the merged build committed only 114/200. These failures make full acceptance impossible on the pinned pair. The qualification ticket owns reporting and replay. Product changes to query execution or transaction conflicts require a new engine revision.

- **Document SQL** · [The projection tests](https://github.com/tree-db/treedb/pull/394) reject a matching-only index probe. It can bypass invalid projections on other rows and scan-budget errors. The SQL and collections owners need a safe route with proven field semantics, visibility, scan accounting and fallback. Require equivalent rows and errors with and without the index, then verify the 100,000-read workload including checksums under the original deadline. Keep direct document access as its own path.
- **Transactions** · [The timestamp fix](https://github.com/tree-db/treedb/pull/403) removes the command 9 error at one client. Two simultaneous updates to the same branch still conflict at commit. The transaction owner should compare concurrent UPDATE behavior under READ COMMITTED and verify the balance and history sums. The stock script must finish without silently retrying or dropping failures.
- **Write throughput** · Profile the prepared row path through durable acknowledgment using the same trace. Hold the PG control, engine build, payload, worker limit and database size fixed except for the change being isolated. Compare alternating pairs on intermediate commits and reject a faster result if it changes readback or durable acknowledgment.
- **Replay** · The benchmark owner retains the failed evidence and should repeat the complete comparison on repaired builds. Preserve the original baseline, label any new comparison separately and keep [#32](https://github.com/tree-db/treedb-bench/issues/32) open until every required path and every material change has a disposition.

## Earlier host185 pilots without disk sampling

The short YCSB pilots used the same seeded operations and verification
across all six paths. Each entry is median operations per second over
three repetitions of 400 operations on 64,000 records with four clients
and one Go worker per process. The runs are too short to establish a
ranking. The tables below give the spread and p99 for each path.
All 108 client records passed the identity, operation count, warmup and
checksum checks. These pilots predate measurement of disk usage before
cleanup. The qualification reader rejects them for that reason.

| Path | API and storage | A | B | C | D | E | F |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | SQL over TCP | 1,025 | 10,468 | 35,185 | 8,311 | 7,096 | 947 |
| PostgreSQL + TreeDB FDW | SQL over TCP + IPC | 982 | 9,538 | 26,614 | 7,527 | 6,959 | 1,006 |
| TreeDB pgwire row | SQL on typed rows | 555 | 4,890 | 30,646 | 8,583 | 2,938 | 788 |
| TreeDB pgwire document | SQL on BSON | 20.3 | 21.1 | 18.6 | 20.2 | 14.8 | 12.2 |
| TreeDB NativeWire | Document API on BSON | 47.6 | 584 | 55,231 | 507 | 461 | 48.2 |
| TreeDB Embedded SQL | In-process SQL | 1,081 | 7,420 | 97,335 | 6,510 | 7,099 | 1,068 |

A mixes reads and updates. B is read-heavy. C reads only. D reads
recent keys and inserts new ones. E scans short ranges and inserts.
F mixes reads and read-modify-write operations.

The BSON paths answer different questions. NativeWire reads documents by
key. The observed pgwire document query scanned for the SQL id even with
a unique index present. On NativeWire the median dropped from 55,231
ops/s on C to 584 on B. Each update requested a synced acknowledgment.
Separating the cost of that acknowledgment from other write work requires
a profile. The pgwire row path uses a typed primary key.

## Baseline compatibility

| Check | PostgreSQL 17.12 | TreeDB | What failed |
| --- | --- | --- | --- |
| [Curated statements](semantics.json) | [41/41](pg-control.json) | 23 matched, 16 differed, 2 unsupported | Integer keys returned as text, transaction defaults, view definitions, casts and errors |
| [Driver exercises](clients.json) | 7 passed | 6 passed | SQLAlchemy reflection after Alembic table creation returned 42P01 |
| [Hindsight](hindsight.json) | Migration and three retain/recall samples passed | Migration blocked | pg_try_advisory_lock returned XX000 |
| Stock select-only pgbench | 2 passed | 2 passed | None at one and four clients |
| Stock tpcb-like pgbench | 2 passed | 2 failed | [History INSERT with CURRENT_TIMESTAMP](timestamp.log) returned 0A000. A timestamp literal and NULL succeeded. |

The [negative control](pg-injected.json) produced exactly one mismatch.
Several statements reuse one table. A single OID discrepancy therefore affects multiple cases.
For example, id in the CRUD fixture has type 23 on PostgreSQL and 25 on TreeDB.
SELECT 1/0 yielded NULL in place of SQLSTATE 22012.
The two unsupported cases exercise JSON record population.
The application control uses deterministic local model substitutes. Prisma and Drizzle
exercise SQL and transactions through their public clients.

The [upstream schedule](upstream.json) completed all 229 files with no missing inputs
or panics. Three files matched the expected output byte for byte. The 7,502 result sets
and 28,108 error diagnostic lines count output volume. Many upstream cases deliberately
exercise errors. The [Wave 7 run](https://github.com/snissn/gomap/actions/runs/48199617273)
also had three matches and 7,502 result sets. Counting 26 echoed comments restores its
28,134 error-line count. The curated comparison uses its own denominator.

## Four-way SQL diagnostics

[Raw replay](sql.jsonl) on host185, PostgreSQL 17.12, 64,000 rows, 128-byte payload,
[FDW harness e013688](https://github.com/tree-db/treedb-integrations/commit/e0136882793178a7dbc38cfc39d2cbbb6d540d)
with TCP transport. Each cell shows median queries/s and median p99 in microseconds
over three short runs. There were zero timed retries. Each client made 1,000 point
queries, 250 range or secondary queries, or 166 updates per repetition.
Embedded SQL runs in process. The network paths include request and response costs.

| Operation | Clients | PostgreSQL | PostgreSQL + TreeDB FDW | TreeDB pgwire row | TreeDB Embedded SQL |
| --- | ---: | ---: | ---: | ---: | ---: |
| point | 1 | 25,740 / 52.6 | 16,854 / 80.6 | 29,037 / 46.0 | 150,800 / 14.8 |
| point | 4 | 56,618 / 105.2 | 30,851 / 612.7 | 49,991 / 204.7 | 84,098 / 19.8 |
| range8 | 1 | 19,297 / 65.0 | 12,288 / 102.5 | 19,696 / 68.2 | 58,928 / 33.4 |
| range8 | 4 | 58,437 / 90.7 | 17,967 / 1,139.4 | 37,371 / 181.8 | 48,492 / 31.1 |
| range128 | 1 | 10,683 / 114.1 | 6,581 / 211.1 | 6,583 / 191.4 | 5,869 / 300.5 |
| range128 | 4 | 28,236 / 181.3 | 10,448 / 1,100.7 | 8,320 / 1,226.7 | 6,761 / 216.2 |
| secondary_keyonly | 1 | 21,293 / 62.1 | 13,673 / 92.8 | 13,095 / 96.1 | 16,594 / 106.2 |
| secondary_keyonly | 4 | 36,877 / 292.5 | 26,647 / 357.4 | 12,477 / 732.8 | 12,303 / 208.0 |
| secondary | 1 | 21,226 / 67.5 | 11,110 / 146.7 | 11,110 / 121.8 | 14,568 / 129.8 |
| secondary | 4 | 49,656 / 113.0 | 22,302 / 760.5 | 15,655 / 444.2 | 16,527 / 158.6 |
| update | 1 | 180 / 20,988.1 | 242 / 10,802.6 | 263 / 7,878.5 | 286 / 5,953.1 |
| update | 4 | 619 / 9,057.8 | 532 / 17,864.5 | 602 / 10,351.2 | 551 / 12,026.7 |

Embedded SQL had the highest point throughput. PostgreSQL led on 128-row ranges
at both client counts. At four clients, pgwire row was close to PostgreSQL on
updates but took over six times as long at p99 for 128-row ranges.
### Historical Wave 5

The [archived TCP run](https://github.com/tree-db/treedb-integrations/blob/d9d1893b86b3e7ea2176b326526ed2fac333e39c/postgres-fdw/results/four_way_sql_wave5.jsonl)
used gomap eba396b63 on host185 with four Go workers per process.
The replay above used one. Both sampled 64,000 rows with three
repetitions. These are the earlier four-client medians in queries/s.

| Query | PostgreSQL | FDW | pgwire row | Embedded SQL |
| --- | ---: | ---: | ---: | ---: |
| Point | 89,011 | 50,030 | 81,589 | 547,985 |
| Range of 128 | 32,106 | 19,600 | 26,937 | 52,355 |

All eight medians were lower in the replay. The large Embedded SQL
gap warrants a repeat at four Go workers with the same harness on both
revisions. Concurrency and the changed harness prevent attribution to
the engine. The older update path also used different mutation semantics.
Keep these results separate from the read-path experiments below.

## Earlier six-path matrix

The [smoke manifest](smoke-manifest.json) pins the provisional validation merge and
FDW revision. On host171, 1,000 records and 200 requested operations at one and four clients
produced [192 observations](smoke-results.jsonl). All 72 YCSB A–F cells passed,
including trace and final checksum comparisons. Direct SQL passed 55 cells and
pgbench passed six. There were 57 exclusions and two failures.
[Coverage](smoke-coverage.json) identifies applicable arms per workload.
The initial mixed SQL smoke checked row counts and committed updates.
The original COPY check sampled payloads by key. These captures predate
the checks for sampled mixed row contents and COPY bucket equality.
The banking scripts used identical manually loaded scale-one tables with 100,000 accounts.

The [first larger pilot](pilot-manifest.json) on host185 stopped after the first
[six observations](pilot-results.jsonl) of workload A. Pgwire document exceeded
the 240-second deadline. The other five paths completed 1,993 reads and 2,007
updates at four clients and 64,000 records. That run has no complete three-repetition group.
The manifest lists the requested plan. Only the observations file records completed cells.
NativeWire uses BSON documents and synced acknowledgments. Pgwire document uses
SQL against BSON with a unique id index. Each arm records its configured durability.

### Merged harness checks on the baseline engine

On host171 the [merged runner](https://github.com/tree-db/treedb-bench/commit/707cae794fb4834e710dddce86c47b9cccd27d72)
used [the original engine and FDW](merged-smoke-manifest.json).
[All 192 cells](merged-smoke-results.jsonl) reproduced the original counts
under the stricter mixed and COPY verifiers. All 12 YCSB groups
[matched](merged-smoke-coverage.json). Both stock banking runs
aborted at command 9 on pgwire row before the [timestamp change](banking/README.md).

A [second run](replay-check-manifest.json) checked update and mixed
read/write replay at 64,000 rows and four clients. The command used
`--preset full --suite sql --records 64000 --clients 4 --workload mixed_rw
--workload update --ops 40 --timeout 160` to validate pairing at low cost.
[All 24 applicable cells](replay-check-results.jsonl) returned the planned
repetition. Each of the [six groups](replay-check-coverage.json) had one
write digest shared across the four SQL servers. Each workload had three
distinct digests across repetitions. The other 12 cells have no libpq
endpoint. The low operation count rules out a performance conclusion.

A separate [full-sized point attempt](deadline-manifest.json) at runner
765c3de used 100,000 operations, 64,000 rows and one client. The first
pgwire document cell hit the 600-second whole-cell deadline after 599.48
CPU seconds. The job ended during the next repetition. The [eight recorded
outcomes](deadline-results.jsonl) include the first timeout and exclude
the interrupted cell. No median or ranking is available for that job.

### Timeout diagnostics

The single incomplete repetition below is for troubleshooting. Do not rank
the paths. Load and verification run outside the measurement interval.
The 240-second deadline covers the entire cell. The pgwire document failure
does not identify the phase that exhausted the deadline. All five completed
arms returned the same final checksum. The common process limit was
GOMAXPROCS=1. The host was busy during this pilot.

| Path | Timed ops | Timed seconds | p99 bucket upper bound (ms) | Whole cell wall seconds | Whole cell CPU seconds |
| --- | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL | 4,000 | 3.48 | 16.78 | 5.92 | 1.89 |
| PostgreSQL + TreeDB FDW | 4,000 | 3.97 | 33.55 | 6.94 | 2.68 |
| TreeDB pgwire row | 4,000 | 4.70 | 33.55 | 7.35 | 2.00 |
| TreeDB pgwire document | deadline | — | — | 240.15 | 229.18 |
| TreeDB NativeWire | 4,000 | 91.44 | 536.87 | 104.41 | 8.35 |
| TreeDB Embedded SQL | 4,000 | 4.43 | 33.55 | 6.40 | 1.06 |

The pgwire document cell used almost a full CPU while NativeWire used
8.35 CPU seconds across 104.41 seconds of wall time. Profile document
execution and measure time spent waiting on the NativeWire path separately
before attributing either result to a specific operation.

### Shorter workload A pilot

On the same host185 and binaries, all [18 observations](short-a-results.jsonl)
passed in [three rotated repetitions](short-a-coverage.json). The [manifest](short-a-manifest.json)
records seed 42, four clients, 64,000 records and GOMAXPROCS=1. Each cell ran
40 warmup operations and 400 timed operations, with 194 reads and 206 updates.
Warmup and measurement traces and final checksums matched. The table uses
medians across runs. Percentiles are histogram bucket upper bounds. CPU and
wall times include startup, load, verification and shutdown.

| Path | Median ops/s | Min–max ops/s | p50 / p95 / p99 (ms) | Cell CPU (s) | Cell wall (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL | 1,024.9 | 898.9–1,298.2 | 8.389 / 8.389 / 8.389 | 1.15 | 3.79 |
| PostgreSQL + TreeDB FDW | 981.8 | 970.4–1,051.1 | 8.389 / 8.389 / 16.777 | 1.45 | 3.30 |
| TreeDB pgwire row | 554.7 | 537.9–817.9 | 8.389 / 16.777 / 33.554 | 1.11 | 2.44 |
| TreeDB pgwire document | 20.3 | 19.5–20.9 | 268.435 / 536.871 / 536.871 | 56.65 | 59.55 |
| TreeDB NativeWire | 47.6 | 37.3–48.7 | 67.109 / 268.435 / 536.871 | 1.40 | 12.73 |
| TreeDB Embedded SQL | 1,081.3 | 690.0–1,169.9 | 4.194 / 8.389 / 16.777 | 0.52 | 1.50 |

Treat this as a diagnostic. The host load varied and some timed intervals
lasted less than half a second. The provisional build predates the separate
binary digest checks. The data cannot establish which of the three fastest
paths leads or predict higher concurrency.

A separate [EXPLAIN probe](document-plan.log) on the same engine with
psql 17.5 created the same document table and unique int64 ID index, with
64,000 rows and an input literal intended to encode a 128-byte payload.
The psql display did not establish the length of the stored bytes. These
probes provide plan evidence only. Literal ID lookups, with and
without a bigint cast, and a bounded ID range all showed
`parallel_projected_scan` with no selected index. The [bound-parameter probe](document-bound.log)
repeated the plans with psql `\bind`, including the adapter's explicit
bigint casts. It also found no selected index. The point query took
45 ms and the eight-row scan 78 ms in this single probe. The archived
bound output omits trailing display padding.

NativeWire accesses BSON by document ID. For single updates the client
requests `AckSynced`. On [the tested server](https://github.com/tree-db/treedb/blob/33faaf8080000c48a9c1f9d7a6ef5d4689ce388d/protocol/nativewire/server_mutation.go#L965-L989),
that acknowledgment flushes the collection and calls a storage checkpoint.
The [manager](https://github.com/tree-db/treedb/blob/33faaf8080000c48a9c1f9d7a6ef5d4689ce388d/collections/api.go#L3915-L3930)
uses the shared COW owner's accepted-prefix sync on the default route.
This is a candidate cause of the write gap. We have yet to measure the
time spent in each step.

### Short YCSB BC pilot

The [manifest](short-bc-manifest.json), [raw cells](short-bc-results.jsonl) and [coverage](short-bc-coverage.json)
use the same configuration and units as short A. All 36 cells passed.

YCSB B 381 reads · 19 updates

| Path | Median ops/s | Min–max ops/s | p50 / p95 / p99 (ms) | Cell CPU (s) | Cell wall (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL | 10,468.0 | 10,217.9–11,025.0 | 0.131 / 0.262 / 8.389 | 1.06 | 2.07 |
| PostgreSQL + TreeDB FDW | 9,538.5 | 4,285.8–9,771.3 | 0.131 / 0.524 / 8.389 | 1.44 | 2.60 |
| TreeDB pgwire row | 4,889.9 | 2,646.7–10,470.5 | 0.131 / 4.194 / 8.389 | 0.99 | 1.69 |
| TreeDB pgwire document | 21.1 | 19.8–21.7 | 268.435 / 268.435 / 536.871 | 51.17 | 52.26 |
| TreeDB NativeWire | 584.4 | 459.4–592.0 | 0.066 / 2.097 / 268.435 | 0.89 | 3.79 |
| TreeDB Embedded SQL | 7,420.3 | 6,599.2–10,535.1 | 0.016 / 0.262 / 8.389 | 0.48 | 1.15 |

YCSB C 400 reads

| Path | Median ops/s | Min–max ops/s | p50 / p95 / p99 (ms) | Cell CPU (s) | Cell wall (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL | 35,184.7 | 27,934.7–37,323.0 | 0.131 / 0.262 / 0.262 | 1.21 | 2.70 |
| PostgreSQL + TreeDB FDW | 26,614.2 | 24,910.2–28,456.1 | 0.262 / 0.262 / 0.262 | 1.45 | 2.54 |
| TreeDB pgwire row | 30,646.4 | 27,451.9–35,360.6 | 0.131 / 0.262 / 0.262 | 0.98 | 1.63 |
| TreeDB pgwire document | 18.6 | 14.5–20.1 | 268.435 / 536.871 / 536.871 | 54.31 | 55.02 |
| TreeDB NativeWire | 55,230.6 | 51,743.2–90,572.8 | 0.066 / 0.131 / 0.131 | 0.80 | 3.04 |
| TreeDB Embedded SQL | 97,334.7 | 33,930.8–111,412.5 | 0.008 / 0.033 / 0.033 | 0.50 | 1.25 |

The NativeWire read-only median was 55,231 ops/s. With 19 updates
among 400 operations, the median fell to 584 ops/s and the p99 bucket
rose from 0.131 to 268.435 ms. The pgwire document arm spent about
one CPU-second per wall second even for read-only C. Profile read
execution and write waits separately before attributing these gaps.
These short runs do not support scaling or durability claims.

Exclude all YCSB disk values from these provisional runs. The runner
measured after client cleanup, which removed the data for some arms.
The checksum covers observed values and the final state. A later write
can mask a dropped intermediate update when no intervening read saw it.

### Short YCSB DE pilot

The [manifest](short-de-manifest.json), [raw cells](short-de-results.jsonl) and [coverage](short-de-coverage.json)
use the same configuration and units as short A. All 36 cells passed.

YCSB D 22 inserts · 378 reads

| Path | Median ops/s | Min–max ops/s | p50 / p95 / p99 (ms) | Cell CPU (s) | Cell wall (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL | 8,311.4 | 6,963.6–10,743.9 | 0.131 / 4.194 / 8.389 | 1.12 | 2.28 |
| PostgreSQL + TreeDB FDW | 7,526.5 | 7,453.5–8,316.5 | 0.131 / 4.194 / 8.389 | 1.44 | 2.64 |
| TreeDB pgwire row | 8,583.1 | 3,999.2–8,636.7 | 0.131 / 4.194 / 8.389 | 0.90 | 1.46 |
| TreeDB pgwire document | 20.2 | 15.9–21.2 | 268.435 / 536.871 / 536.871 | 52.73 | 53.55 |
| TreeDB NativeWire | 507.0 | 497.8–541.2 | 0.066 / 67.109 / 268.435 | 0.88 | 4.04 |
| TreeDB Embedded SQL | 6,510.0 | 4,962.8–8,345.4 | 0.016 / 4.194 / 8.389 | 0.45 | 1.17 |

YCSB E 23 inserts · 377 scans

| Path | Median ops/s | Min–max ops/s | p50 / p95 / p99 (ms) | Cell CPU (s) | Cell wall (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL | 7,096.0 | 6,327.7–8,156.0 | 0.262 / 4.194 / 8.389 | 1.30 | 2.41 |
| PostgreSQL + TreeDB FDW | 6,958.9 | 4,118.4–8,248.0 | 0.262 / 4.194 / 8.389 | 1.95 | 3.17 |
| TreeDB pgwire row | 2,937.6 | 2,299.3–3,570.8 | 0.524 / 8.389 / 8.389 | 1.54 | 2.33 |
| TreeDB pgwire document | 14.8 | 11.5–16.1 | 268.435 / 536.871 / 536.871 | 64.32 | 65.80 |
| TreeDB NativeWire | 461.1 | 397.6–473.1 | 0.131 / 134.218 / 268.435 | 1.02 | 4.67 |
| TreeDB Embedded SQL | 7,098.7 | 4,633.3–7,792.8 | 0.033 / 4.194 / 8.389 | 0.58 | 1.26 |

### Validation after the disk sampling fix

With [harness be52b7b](precleanup-manifest.json) combining matrix 2ed0de3,
YCSB dd70680 and integrations edf0f67 on the same 33faaf80 engine, the
[192 smoke cells](precleanup-results.jsonl) again yielded 133 passing,
57 unsupported and two failing banking cases. [Group coverage](precleanup-coverage.json)
records the one-repetition checks. The client measured the private data
directory before cleanup in all 72 YCSB cells. All samples were positive
and matched the enclosing record. Each of four supported mixed cells
verified six reads. Three COPY cells each verified three complete rows.
Use this revision for the smoke disk check only. The short pilot tables
above come from the earlier revision.

### Short YCSB F pilot

The [manifest](short-f-manifest.json), [raw cells](short-f-results.jsonl) and [coverage](short-f-coverage.json)
use the same configuration and units as short A. All 18 cells passed.

YCSB F 194 reads · 206 read-modify-writes

| Path | Median ops/s | Min–max ops/s | p50 / p95 / p99 (ms) | Cell CPU (s) | Cell wall (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL | 946.8 | 943.5–1,016.2 | 8.389 / 8.389 / 16.777 | 1.38 | 2.72 |
| PostgreSQL + TreeDB FDW | 1,005.6 | 953.2–1,024.1 | 8.389 / 8.389 / 16.777 | 1.92 | 3.42 |
| TreeDB pgwire row | 788.2 | 525.7–1,230.6 | 8.389 / 16.777 / 16.777 | 1.24 | 2.50 |
| TreeDB pgwire document | 12.2 | 9.2–12.8 | 536.871 / 536.871 / 1073.742 | 78.63 | 87.45 |
| TreeDB NativeWire | 48.2 | 45.8–51.7 | 67.109 / 268.435 / 268.435 | 1.60 | 12.26 |
| TreeDB Embedded SQL | 1,068.4 | 1,068.3–1,079.9 | 4.194 / 8.389 / 16.777 | 0.59 | 1.62 |

## Read-path changes

Two narrower experiments isolate work inside the server. Both ran on the same
Ryzen 7 9700X Linux host with Go 1.26.3, 64,000 rows, 128-byte payloads and
the fast storage profile. The table shows four-client medians from
[416 measurements including controls](read-paths.tsv). The pgwire client uses
prepared binary messages over loopback. Embedded SQL runs in process.
These experiments exclude durable update and cross-host costs.

| Query | API | Before → after, queries/s | Before → after, p99 µs |
| --- | --- | ---: | ---: |
| Secondary, key only | pgwire | 39,333 → 170,114 | 317.0 → 56.7 |
| Secondary, payload | pgwire | 38,012 → 143,418 | 327.4 → 68.7 |
| Secondary, key only | Embedded SQL | 40,950 → 224,844 | 622.1 → 64.8 |
| Secondary, payload | Embedded SQL | 39,408 → 192,076 | 650.8 → 30.0 |
| Primary, 128 rows | pgwire | 77,888 → 89,035 | 124.9 → 107.7 |

[Secondary reads](https://github.com/tree-db/treedb/pull/361) compare
cda71d6 with 7b8096c over four visits of 12,000 queries per source and case.
The covered projection eliminated two document fetches. Payloads still come
from the same snapshot. A tail increase for Embedded SQL point reads did
not recur over six CPU-pinned visits of 50,000 queries per source and case.

[Range streaming](https://github.com/tree-db/treedb/pull/386) compares
1e4316d with 53191f3 over six visits of 22,000 queries per source and case.
Both sides use the same updated benchmark reader. Allocations fell from
155 to 28 per 128-row query. In the longer 100,000-query controls,
secondary throughput fell 0.1–0.7% and p99 rose 0.5–3.0%. Four-client point
p99 moved from 34.70 to 34.72 µs after an initial 5% increase.
Both PRs include the commands and profile results. Compare within each
experiment using the same iteration count, query, client count and API.

## Interim integration before the final merges

The [local merge](integration/merge.json) combines the transaction, view,
array, recordset and secondary-index branches before the latest review fixes.
To reconstruct the tree, check out the listed base and merge each listed
commit in order with a merge commit, retaining both quickstart sections.
Verify the resulting Git tree hash. This checkpoint is separate from final
qualification on main.

On host171, PostgreSQL 17.12 again [matched all 41](integration/pg-control.json)
and the [injected control](integration/pg-injected.json) differed once.
[TreeDB matched 30](integration/semantics.json), up from 23. Both isolation
checks, the view definition, all three array casts and the invalid scalar
cast now match. All previous matches held. Seven cases still return integer
keys as text. One more reports a different integer width. Division by zero
still returns NULL. Both record population cases now return 42704 when
the fixture uses an isolated schema. [SQLAlchemy](integration/clients.json)
and [Hindsight](integration/hindsight.json) remained blocked at the same steps.

[Upstream regression](integration/upstream.json) returned exactly the same
three matching files out of 229. It emitted 7,533 result sets and 28,056
diagnostic lines, with no missing inputs or panics. These counts depend on
earlier statements and do not measure a percentage of SQL support. All
[229 client exits](integration/upstream.tsv) were zero. The [first attempt](integration/invalid-client.tsv)
could not load libpq and was discarded. The retry used the baseline psql
wrapper that sets the private library path inside the isolated environment.

## Reproduction

Follow the [matrix guide](../../../scripts/pg_matrix/README.md) to reproduce setup.
The smoke used the default smoke preset. The pilot used the full preset filtered by
`--suite ycsb --records 64000 --clients 4 --ops 4000 --timeout 240`.
For the matched YCSB runs use `--preset full --suite ycsb --records 64000
--clients 4 --ops 400 --timeout 150` in three jobs. Add `--workload A
--workload F`, `--workload B --workload C` and `--workload D --workload E`
to the respective jobs. Repeat with binaries built from each engine revision.
Machine-specific scratch paths have been removed from failure records.
Run `sha256sum -c SHA256SUMS` here to check the archived inputs.
