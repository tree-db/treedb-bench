# Stock pgbench banking transactions

All runs used PostgreSQL 17.12 pgbench, scale one, the built-in prepared tpcb-like script and one try per transaction. The [matrix](../../../../scripts/pg_matrix/README.md) uses seed 42. The [original engine](../checks-171/before/smoke/results.jsonl) rejected CURRENT_TIMESTAMP in the history INSERT at command 9 for both client counts. [The fix](https://github.com/tree-db/treedb/pull/403) supports an unquoted standalone CURRENT_TIMESTAMP in INSERT VALUES targeting plain TIMESTAMP.

## Transaction readback at 3cc10c2c

Separate 40-transaction runs used seed 20261215. One client committed all 40. Four clients committed 22. The history timestamps were all non-null and within the UTC test window. History deltas and the three balance sums agreed at 12,075 and 5,182 respectively. PostgreSQL committed 40/40 at both client counts.

A separate four-client replay with verbose errors completed 22 transactions. All 18 failures occurred at END (command 10). Two sessions updating the same branch without touching the history table reproduced 40001 on the second COMMIT both before and after the change. Only the first update persisted.

## Stock smoke

The original 707cae7 runner attempted to parse failed transactions as latencies and classified these cells as failed. The table below counts every duration and failure marker from the raw logs. The corrected reader recomputes each row and rejects the incomplete cases. Counts are retained even when pgbench exits zero. The archived files omit private service logs and machine paths.

| Engine | Client count | Path | Planned | Completed | Failed |
| --- | ---: | --- | ---: | ---: | ---: |
| [3cc10c2c](3cc10c2c/counts.json) | 1 | postgres | 200 | 200 | 0 |
| [3cc10c2c](3cc10c2c/counts.json) | 1 | pgwire-row | 200 | 200 | 0 |
| [3cc10c2c](3cc10c2c/counts.json) | 4 | postgres | 200 | 200 | 0 |
| [3cc10c2c](3cc10c2c/counts.json) | 4 | pgwire-row | 200 | 111 | 89 |
| [851dacbf](851dacbf/counts.json) | 1 | postgres | 200 | 200 | 0 |
| [851dacbf](851dacbf/counts.json) | 1 | pgwire-row | 200 | 200 | 0 |
| [851dacbf](851dacbf/counts.json) | 4 | postgres | 200 | 200 | 0 |
| [851dacbf](851dacbf/counts.json) | 4 | pgwire-row | 200 | 114 | 86 |

The counts files include the same checks for select-only. In each transaction list, a number is the logged duration in microseconds and a failure marker is a transaction without a usable latency. The order groups records by log file. No failed cell contributes to throughput or percentiles.
