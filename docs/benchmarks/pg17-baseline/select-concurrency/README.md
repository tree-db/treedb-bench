# Prepared pgbench select-only with three Go workers

Each run uses a fresh scale-one database, PostgreSQL 17.12 pgbench, seed 42 and the built-in select-only script over loopback TCP on host171. TreeDB serves typed row tables using pgwire with three Go workers. PostgreSQL uses its usual separate backend processes. The [matrix](../../../../scripts/pg_matrix/README.md) builds and loads the stock tables with COPY. It checks the account count before the run and sampled balances and empty history afterward. The four other paths cannot run this script under their benchmark contracts.

Run with `--preset full --suite pgbench --records 64000 --workload select-only`. The 64k plan slot maps to 100,000 account rows because one is the minimum scale. Each client performs floor(100,000 / clients) prepared transactions. Each cell has one attempt per transaction. The pgbench client uses up to eight threads. The tables report the median over three repetitions, with min–max for throughput. Latencies are per-transaction microseconds. CPU seconds cover the entire cell including startup and load. Peak RSS is the largest child high-water mark. These read-only groups cannot establish banking or document performance.

## [33faaf80](https://github.com/tree-db/treedb/commit/33faaf8080000c48a9c1f9d7a6ef5d4689ce388d)

[Inputs](before/manifest.json) · [Results](before/results.jsonl) · [Coverage](before/coverage.json)

| Clients | Path | Transactions | TPS | Min–max TPS | p50 / p95 / p99 μs | CPU s | RSS MiB | Disk MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | postgres | 100,000 | 100,673 | 79,143–105,888 | 9 / 12 / 13 | 1.53 | 54.2 | 69.6 |
| 1 | pgwire-row | 100,000 | 97,825 | 93,235–103,339 | 9 / 10 / 14 | 1.52 | 238.9 | 68.3 |
| 4 | postgres | 100,000 | 300,743 | 299,059–310,780 | 11 / 14 / 15 | 1.72 | 54.4 | 69.6 |
| 4 | pgwire-row | 100,000 | 173,852 | 159,686–275,562 | 13 / 27 / 174 | 1.78 | 260.4 | 68.3 |
| 8 | postgres | 100,000 | 413,729 | 407,005–438,733 | 15 / 24 / 34 | 2.09 | 54.1 | 69.6 |
| 8 | pgwire-row | 100,000 | 390,662 | 379,736–393,722 | 16 / 34 / 73 | 1.57 | 271.0 | 68.3 |
| 16 | postgres | 100,000 | 567,937 | 561,385–644,425 | 20 / 37 / 53 | 2.02 | 54.1 | 69.6 |
| 16 | pgwire-row | 100,000 | 406,506 | 403,582–424,538 | 29 / 78 / 178 | 1.52 | 272.8 | 68.3 |
| 32 | postgres | 100,000 | 650,500 | 623,321–667,851 | 26 / 64 / 102 | 2.06 | 54.2 | 69.6 |
| 32 | pgwire-row | 100,000 | 415,434 | 403,441–420,165 | 56 / 176 / 468 | 1.57 | 292.4 | 68.3 |
| 64 | postgres | 99,968 | 672,791 | 658,607–710,368 | 60 / 117 / 172 | 2.40 | 54.0 | 69.6 |
| 64 | pgwire-row | 99,968 | 418,378 | 406,460–419,150 | 116 / 394 / 744 | 1.57 | 289.0 | 68.3 |
| 128 | postgres | 99,968 | 607,764 | 545,838–618,101 | 125 / 311 / 758 | 3.19 | 54.2 | 69.6 |
| 128 | pgwire-row | 99,968 | 405,938 | 404,521–412,946 | 234 / 809 / 1,500 | 1.65 | 306.8 | 68.3 |

## [851dacbf](https://github.com/tree-db/treedb/commit/851dacbfd3cc0ebbe702e71387bd839ff69d2574)

[Inputs](after/manifest.json) · [Results](after/results.jsonl) · [Coverage](after/coverage.json)

| Clients | Path | Transactions | TPS | Min–max TPS | p50 / p95 / p99 μs | CPU s | RSS MiB | Disk MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | postgres | 100,000 | 78,914 | 76,928–106,396 | 12 / 13 / 14 | 1.86 | 54.7 | 69.6 |
| 1 | pgwire-row | 100,000 | 99,947 | 93,937–100,296 | 9 / 12 / 14 | 1.54 | 270.8 | 68.3 |
| 4 | postgres | 100,000 | 303,463 | 299,673–319,609 | 11 / 14 / 16 | 1.73 | 54.3 | 69.6 |
| 4 | pgwire-row | 100,000 | 173,338 | 163,490–293,076 | 13 / 25 / 182 | 1.77 | 289.4 | 68.3 |
| 8 | postgres | 100,000 | 441,191 | 417,347–441,788 | 15 / 24 / 33 | 2.09 | 54.6 | 69.6 |
| 8 | pgwire-row | 100,000 | 390,107 | 370,960–423,400 | 16 / 32 / 59 | 1.57 | 292.3 | 68.3 |
| 16 | postgres | 100,000 | 656,357 | 630,907–686,135 | 16 / 36 / 50 | 1.89 | 54.6 | 69.6 |
| 16 | pgwire-row | 100,000 | 422,815 | 414,774–430,472 | 29 / 76 / 171 | 1.52 | 300.2 | 68.3 |
| 32 | postgres | 100,000 | 663,914 | 644,583–673,823 | 25 / 61 / 93 | 2.02 | 54.4 | 69.6 |
| 32 | pgwire-row | 100,000 | 435,825 | 421,525–443,939 | 56 / 165 / 417 | 1.52 | 302.7 | 68.3 |
| 64 | postgres | 99,968 | 694,034 | 629,177–704,620 | 58 / 110 / 174 | 2.36 | 54.4 | 69.6 |
| 64 | pgwire-row | 99,968 | 449,131 | 431,402–449,717 | 111 / 346 / 618 | 1.54 | 317.2 | 68.3 |
| 128 | postgres | 99,968 | 632,829 | 529,024–639,010 | 123 / 339 / 802 | 3.24 | 54.7 | 69.6 |
| 128 | pgwire-row | 99,968 | 442,375 | 440,037–447,815 | 220 / 703 / 1,243 | 1.59 | 324.0 | 68.3 |
