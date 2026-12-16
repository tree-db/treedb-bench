# Prepared pgbench select-only

Each run uses a fresh scale-one database, PostgreSQL 17.12 pgbench, seed 42 and the built-in select-only script over loopback TCP on host171. TreeDB serves typed row tables using pgwire with one Go worker. PostgreSQL uses its usual separate backend processes. The [matrix](../../../../scripts/pg_matrix/README.md) builds and loads the stock tables with COPY. It checks the account count before the run and sampled balances and empty history afterward. The four other paths cannot run this script under their benchmark contracts.

Run with `--preset full --suite pgbench --records 64000 --workload select-only`. The 64k plan slot maps to 100,000 account rows because one is the minimum scale. Each client performs floor(100,000 / clients) prepared transactions. Each cell has one attempt per transaction. The pgbench client uses up to eight threads. The tables report the median over three repetitions, with min–max for throughput. Latencies are per-transaction microseconds. CPU seconds cover the entire cell including startup and load. Peak RSS is the largest child high-water mark. These read-only groups cannot establish banking or document performance.

## [33faaf80](https://github.com/tree-db/treedb/commit/33faaf8080000c48a9c1f9d7a6ef5d4689ce388d)

[Inputs](before/manifest.json) · [Results](before/results.jsonl) · [Coverage](before/coverage.json)

| Clients | Path | Transactions | TPS | Min–max TPS | p50 / p95 / p99 μs | CPU s | RSS MiB | Disk MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | postgres | 100,000 | 82,350 | 76,117–82,693 | 12 / 13 / 14 | 1.78 | 54.2 | 69.6 |
| 1 | pgwire-row | 100,000 | 92,438 | 87,354–94,493 | 9 / 12 / 32 | 1.51 | 235.6 | 68.3 |
| 4 | postgres | 100,000 | 311,518 | 302,506–329,014 | 10 / 13 / 15 | 1.73 | 54.2 | 69.6 |
| 4 | pgwire-row | 100,000 | 167,090 | 160,585–167,633 | 18 / 36 / 60 | 1.35 | 291.1 | 68.3 |
| 8 | postgres | 100,000 | 429,777 | 405,531–448,918 | 15 / 24 / 37 | 2.09 | 54.0 | 69.6 |
| 8 | pgwire-row | 100,000 | 165,269 | 164,294–168,368 | 38 / 78 / 170 | 1.43 | 296.0 | 68.3 |
| 16 | postgres | 100,000 | 577,371 | 576,761–677,025 | 17 / 36 / 51 | 1.95 | 54.3 | 69.6 |
| 16 | pgwire-row | 100,000 | 164,779 | 161,046–165,816 | 78 / 172 / 300 | 1.46 | 301.2 | 68.3 |
| 32 | postgres | 100,000 | 647,635 | 632,963–670,178 | 24 / 62 / 98 | 2.05 | 54.2 | 69.6 |
| 32 | pgwire-row | 100,000 | 164,372 | 160,352–167,383 | 162 / 360 / 995 | 1.48 | 299.2 | 68.3 |
| 64 | postgres | 99,968 | 644,635 | 641,536–679,260 | 60 / 120 / 239 | 2.40 | 54.3 | 69.6 |
| 64 | pgwire-row | 99,968 | 164,246 | 163,635–167,042 | 327 / 739 / 2,233 | 1.48 | 305.2 | 68.3 |
| 128 | postgres | 99,968 | 609,803 | 561,183–613,289 | 123 / 321 / 899 | 3.21 | 54.3 | 69.6 |
| 128 | pgwire-row | 99,968 | 162,498 | 161,482–164,481 | 685 / 1,707 / 3,871 | 1.53 | 302.4 | 68.3 |

## [851dacbf](https://github.com/tree-db/treedb/commit/851dacbfd3cc0ebbe702e71387bd839ff69d2574)

[Inputs](after/manifest.json) · [Results](after/results.jsonl) · [Coverage](after/coverage.json)

| Clients | Path | Transactions | TPS | Min–max TPS | p50 / p95 / p99 μs | CPU s | RSS MiB | Disk MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | postgres | 100,000 | 101,033 | 78,291–103,887 | 9 / 13 / 14 | 1.52 | 54.4 | 69.6 |
| 1 | pgwire-row | 100,000 | 89,344 | 88,544–99,952 | 10 / 12 / 18 | 1.56 | 270.0 | 68.3 |
| 4 | postgres | 100,000 | 301,244 | 292,613–313,350 | 12 / 14 / 19 | 1.75 | 54.6 | 69.6 |
| 4 | pgwire-row | 100,000 | 176,399 | 168,399–176,900 | 18 / 34 / 41 | 1.37 | 299.3 | 68.3 |
| 8 | postgres | 100,000 | 448,511 | 409,507–454,521 | 15 / 24 / 33 | 2.08 | 54.6 | 69.6 |
| 8 | pgwire-row | 100,000 | 173,842 | 172,188–181,973 | 37 / 73 / 151 | 1.39 | 306.5 | 68.3 |
| 16 | postgres | 100,000 | 641,289 | 593,923–657,475 | 18 / 37 / 51 | 1.95 | 54.5 | 69.6 |
| 16 | pgwire-row | 100,000 | 176,838 | 173,612–177,376 | 76 / 161 / 240 | 1.39 | 308.3 | 68.3 |
| 32 | postgres | 100,000 | 682,673 | 669,905–688,857 | 25 / 61 / 94 | 2.03 | 54.5 | 69.6 |
| 32 | pgwire-row | 100,000 | 178,494 | 178,190–182,353 | 154 / 313 / 679 | 1.40 | 302.2 | 68.3 |
| 64 | postgres | 99,968 | 696,772 | 693,096–698,008 | 59 / 110 / 182 | 2.38 | 54.5 | 69.6 |
| 64 | pgwire-row | 99,968 | 176,509 | 175,780–176,684 | 318 / 654 / 1,734 | 1.40 | 326.8 | 68.3 |
| 128 | postgres | 99,968 | 599,174 | 551,237–635,945 | 129 / 297 / 678 | 3.19 | 54.6 | 69.6 |
| 128 | pgwire-row | 99,968 | 173,291 | 171,761–174,809 | 658 / 1,400 / 3,498 | 1.52 | 314.0 | 68.3 |
