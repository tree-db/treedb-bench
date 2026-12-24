# Full-length YCSB C on both builds

This is one attempt per build at the full operation count. All six paths use the same
64,000 records, 128-byte values, four clients and seed 42 on host171 with
one Go worker per process. Each cell has a 600-second deadline including
load, 10,000 warmup operations, 100,000 timed operations, verification
and shutdown. A missed deadline cannot be turned into a throughput
estimate. A single attempt cannot establish a ranking. Individual rates
cover the timed client work. The p99 is a histogram bucket upper bound in
microseconds. Wall and CPU seconds include the entire cell.

Run the matrix with `--preset full --suite ycsb --records 64000 --clients 4 --rep 1 --workload C`
using the [matrix guide](../../../../scripts/pg_matrix/README.md).
This single repetition is excluded by the three-repetition report reader.

The raw files include every result in launch order. Local scratch paths
of failed services are omitted. For successful cells the client trace,
completed count, readback and latency histogram were checked independently.

## [33faaf80](https://github.com/tree-db/treedb/commit/33faaf8080000c48a9c1f9d7a6ef5d4689ce388d)

[Build and settings](before/manifest.json) · [Results](before/results.jsonl) · [Coverage](before/coverage.json)

| Path | Completed and verified | Observed ops/s | p99 μs | Wall seconds | CPU seconds |
| --- | ---: | ---: | ---: | ---: | ---: |
| postgres | 100,000 | 91,634.6 | 131.07 | 2.29 | 3.78 |
| postgres-fdw | 100,000 | 98,787.2 | 262.14 | 2.56 | 4.54 |
| pgwire-row | 100,000 | 75,037.5 | 262.14 | 2.37 | 3.15 |
| pgwire-document | TimeoutError | — | — | 600.04 | 605.07 |
| nativewire | 100,000 | 167,016.9 | 131.07 | 1.35 | 1.48 |
| embedded-sql | 100,000 | 186,276.4 | 16.38 | 1.21 | 0.94 |

## [851dacbf](https://github.com/tree-db/treedb/commit/851dacbfd3cc0ebbe702e71387bd839ff69d2574)

[Build and settings](after/manifest.json) · [Results](after/results.jsonl) · [Coverage](after/coverage.json)

| Path | Completed and verified | Observed ops/s | p99 μs | Wall seconds | CPU seconds |
| --- | ---: | ---: | ---: | ---: | ---: |
| postgres | 100,000 | 96,432.3 | 131.07 | 2.23 | 3.79 |
| postgres-fdw | 100,000 | 101,301.4 | 131.07 | 2.53 | 4.44 |
| pgwire-row | 100,000 | 78,350.3 | 262.14 | 2.35 | 3.14 |
| pgwire-document | TimeoutError | — | — | 600.04 | 605.04 |
| nativewire | 100,000 | 186,383.7 | 65.53 | 1.24 | 1.41 |
| embedded-sql | 100,000 | 192,175.1 | 16.38 | 1.18 | 0.93 |
