# PostgreSQL 17 compatibility and performance baseline

TreeDB is pre-alpha. This is an initial diagnostic capture on
[33faaf80](https://github.com/tree-db/treedb/commit/33faaf8080000c48a9c1f9d7a6ef5d4689ce388d).
Final qualification stays open in [#32](https://github.com/tree-db/treedb-bench/issues/32).
The branch measurements below must be rerun on the merged harness on the same hardware
for the engine baseline and the final revision.

## Compatibility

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
exercise errors. The [earlier run](https://github.com/snissn/gomap/actions/runs/48199617273)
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
The [historical four-way comparison](https://github.com/tree-db/treedb-integrations/tree/d9d1893b/postgres-fdw/results)
uses different update behavior. Keep its timings separate.

## Six-path matrix

The [smoke manifest](smoke-manifest.json) pins the provisional validation merge and
FDW revision. On host171, 1,000 records and 200 requested operations at one and four clients
produced [192 observations](smoke-results.jsonl). All 72 YCSB A–F cells passed,
including trace and final checksum comparisons. Direct SQL passed 55 cells and
pgbench passed six. There were 57 exclusions and two failures.
[Coverage](smoke-coverage.json) identifies applicable arms per workload.
The banking scripts used identical manually loaded scale-one tables with 100,000 accounts.

The [first larger pilot](pilot-manifest.json) on host185 stopped after the first
[six observations](pilot-results.jsonl) of workload A. Pgwire document exceeded
the 240-second deadline. The other five paths completed 1,993 reads and 2,007
updates at four clients and 64,000 records. No group has three complete repetitions.
The manifest lists the requested plan. Only the observations file records completed cells.
NativeWire uses BSON documents and synced acknowledgments. Pgwire document uses
SQL against BSON with a unique id index. Each arm records its configured durability.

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

## Reproduction

Follow the [matrix guide](../../../scripts/pg_matrix/README.md) to reproduce setup.
The smoke used the default smoke preset. The pilot used the full preset filtered by
`--suite ycsb --records 64000 --clients 4 --ops 4000 --timeout 240`.
Machine-specific scratch paths have been removed from failure records.
Run `sha256sum -c SHA256SUMS` here to check the archived inputs.
