# Six ways to run the same YCSB trace

These short runs check the cost of changing the API and storage layout.
A direct document key fetch and a SQL predicate on a BSON field can
return identical bytes through very different execution plans.

Each workload has 64,000 initial records, four clients, 128-byte values,
400 timed operations and three repetitions on host171. The seed is 42.
Each process has one Go worker. See the [runner](../../../../scripts/pg_matrix/README.md)
for deployment, durability, warmup and verification. Compare the seeded
mixes recorded below, including the number of read-modify-write operations.
A successful group requires the same operations and readback on every path.
There is no extrapolation to the 100,000-operation preset.

The tables show medians except for the throughput range across the
three runs. Latencies are histogram bucket upper bounds. CPU covers the
whole cell including setup and shutdown. Peak child RSS is the largest
individual high-water mark. Disk usage includes the database and logs
before cleanup. The runs have no allocation instrumentation. Short bursts
and shared machine conditions make small differences unreliable.

## Change between the two builds

These are percentage changes in median throughput from 33faaf80 to 851dacbf.
Each cell compares the same path and trace. A positive number means the
second run was faster. A star marks non-overlapping observed throughput
ranges across three runs per side. It does not indicate statistical
significance. Both builds used runner 707cae7 and integration 81f9a0d.

| Path | A | B | C | D | E | F |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | -23.7% ★ | -20.0% | -2.6% | -16.6% | +15.3% ★ | -15.8% |
| PostgreSQL + TreeDB FDW | +11.3% | -6.2% | +24.5% | -39.1% | -15.6% | -20.6% |
| TreeDB pgwire row | +21.9% | +3.0% | -22.5% | +96.8% ★ | -15.6% | +26.9% |
| TreeDB pgwire document | -3.3% ★ | -3.8% ★ | -4.5% ★ | -4.2% ★ | -2.9% ★ | -1.8% |
| TreeDB NativeWire | -0.7% ★ | +11.0% | -50.5% ★ | -18.7% | -12.2% | +0.2% |
| TreeDB Embedded SQL | -0.9% | +5.2% | +2.3% | +16.2% | -2.7% | -3.7% |

The PostgreSQL heap software is unchanged. Its variation shows the limits
of these short observations. Runs were grouped by build. Other changes
between the two engine revisions include [compression policy](https://github.com/tree-db/treedb/pull/407).
The deltas cannot isolate any one change. Reproduce the paired checks
from the repository root with the command below. The report should show
six matched groups and `complete: false`, with exit status 1 because the
default full plan was not run.

```sh
d=docs/benchmarks/pg17-baseline/matched
python3 scripts/pg_matrix/report.py --before "$d"/before/y* --after "$d"/after/y*
```

## Baseline on [33faaf80](https://github.com/tree-db/treedb/commit/33faaf8080000c48a9c1f9d7a6ef5d4689ce388d)

Each entry gives median operations per second across three runs.

| Path | A | B | C | D | E | F |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 25,167.9 | 78,696.2 | 82,428.9 | 77,977.2 | 43,709.6 | 22,127.8 |
| PostgreSQL + TreeDB FDW | 6,876.1 | 45,680.5 | 61,194.9 | 43,641.1 | 34,090.1 | 8,726.9 |
| TreeDB pgwire row | 7,699.0 | 45,019.2 | 51,496.4 | 21,567.5 | 17,884.3 | 6,872.5 |
| TreeDB pgwire document | 44.5 | 42.8 | 43.4 | 44.7 | 35.0 | 28.3 |
| TreeDB NativeWire | 629.5 | 6,801.7 | 196,835.8 | 6,406.0 | 6,335.5 | 623.7 |
| TreeDB Embedded SQL | 10,551.6 | 63,778.7 | 246,509.6 | 50,308.5 | 40,473.3 | 9,364.6 |

### Baseline A

194 read, 206 update. [Inputs](before/yAF/manifest.json) · [Results](before/yAF/results.jsonl) · [Coverage](before/yAF/coverage.json)

| Path | Ops/s min–max | p50 / p95 / p99 ms | Cell CPU s | Peak child MiB | Disk MiB | Load s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 25,019.2–26,220.3 | 0.262 / 0.524 / 0.524 | 0.64 | 56.9 | 67.2 | 0.206 |
| PostgreSQL + TreeDB FDW | 6,712.3–12,576.1 | 0.524 / 2.097 / 4.194 | 0.98 | 226.8 | 106.9 | 0.363 |
| TreeDB pgwire row | 7,491.9–9,212.4 | 0.524 / 2.097 / 4.194 | 0.69 | 304.1 | 68.3 | 0.444 |
| TreeDB pgwire document | 44.2–44.8 | 134.218 / 134.218 / 268.435 | 24.69 | 118.1 | 24.0 | 0.456 |
| TreeDB NativeWire | 629.2–656.2 | 8.389 / 16.777 / 16.777 | 0.67 | 108.4 | 32.3 | 0.278 |
| TreeDB Embedded SQL | 10,048.9–10,622.8 | 0.262 / 0.262 / 0.524 | 0.37 | 296.1 | 68.3 | 0.166 |

### Baseline B

381 read, 19 update. [Inputs](before/yBC/manifest.json) · [Results](before/yBC/results.jsonl) · [Coverage](before/yBC/coverage.json)

| Path | Ops/s min–max | p50 / p95 / p99 ms | Cell CPU s | Peak child MiB | Disk MiB | Load s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 68,962.9–80,269.9 | 0.066 / 0.131 / 0.524 | 0.64 | 54.7 | 67.1 | 0.212 |
| PostgreSQL + TreeDB FDW | 41,282.2–59,022.8 | 0.066 / 0.262 / 0.524 | 0.97 | 222.5 | 106.9 | 0.348 |
| TreeDB pgwire row | 31,439.6–46,629.1 | 0.066 / 0.524 / 0.524 | 0.66 | 304.8 | 68.3 | 0.442 |
| TreeDB pgwire document | 42.8–42.8 | 134.218 / 134.218 / 268.435 | 25.22 | 117.4 | 20.0 | 0.469 |
| TreeDB NativeWire | 6,727.8–7,795.5 | 0.016 / 2.097 / 16.777 | 0.38 | 93.9 | 32.1 | 0.287 |
| TreeDB Embedded SQL | 44,166.0–65,882.7 | 0.004 / 0.066 / 0.262 | 0.35 | 265.9 | 68.3 | 0.165 |

### Baseline C

400 read. [Inputs](before/yBC/manifest.json) · [Results](before/yBC/results.jsonl) · [Coverage](before/yBC/coverage.json)

| Path | Ops/s min–max | p50 / p95 / p99 ms | Cell CPU s | Peak child MiB | Disk MiB | Load s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 63,318.8–115,478.0 | 0.066 / 0.066 / 0.131 | 0.65 | 54.6 | 67.1 | 0.209 |
| PostgreSQL + TreeDB FDW | 60,525.5–63,690.8 | 0.066 / 0.131 / 0.131 | 0.95 | 228.5 | 106.9 | 0.339 |
| TreeDB pgwire row | 41,039.9–86,808.9 | 0.066 / 0.131 / 0.131 | 0.65 | 301.7 | 68.3 | 0.444 |
| TreeDB pgwire document | 43.3–43.4 | 134.218 / 134.218 / 134.218 | 25.13 | 118.5 | 20.0 | 0.475 |
| TreeDB NativeWire | 157,459.4–196,930.4 | 0.033 / 0.033 / 0.033 | 0.34 | 94.0 | 28.1 | 0.296 |
| TreeDB Embedded SQL | 241,335.9–248,014.6 | 0.004 / 0.008 / 0.016 | 0.35 | 272.7 | 68.3 | 0.168 |

### Baseline D

22 insert, 378 read. [Inputs](before/yDE/manifest.json) · [Results](before/yDE/results.jsonl) · [Coverage](before/yDE/coverage.json)

| Path | Ops/s min–max | p50 / p95 / p99 ms | Cell CPU s | Peak child MiB | Disk MiB | Load s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 64,712.7–79,290.4 | 0.066 / 0.262 / 0.524 | 0.64 | 54.4 | 67.1 | 0.208 |
| PostgreSQL + TreeDB FDW | 39,839.7–45,698.0 | 0.066 / 0.262 / 0.524 | 0.99 | 222.5 | 106.9 | 0.382 |
| TreeDB pgwire row | 20,418.1–26,594.9 | 0.066 / 0.524 / 4.194 | 0.68 | 311.0 | 68.3 | 0.449 |
| TreeDB pgwire document | 44.7–44.8 | 134.218 / 134.218 / 134.218 | 25.43 | 119.0 | 20.0 | 0.475 |
| TreeDB NativeWire | 6,304.7–6,658.3 | 0.016 / 4.194 / 16.777 | 0.38 | 93.6 | 32.1 | 0.290 |
| TreeDB Embedded SQL | 43,035.5–62,579.3 | 0.004 / 0.262 / 0.524 | 0.34 | 270.7 | 68.3 | 0.166 |

### Baseline E

23 insert, 377 scan. [Inputs](before/yDE/manifest.json) · [Results](before/yDE/results.jsonl) · [Coverage](before/yDE/coverage.json)

| Path | Ops/s min–max | p50 / p95 / p99 ms | Cell CPU s | Peak child MiB | Disk MiB | Load s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 42,593.2–48,001.4 | 0.066 / 0.262 / 0.524 | 0.65 | 54.5 | 67.1 | 0.213 |
| PostgreSQL + TreeDB FDW | 32,810.6–34,175.5 | 0.066 / 0.262 / 1.049 | 1.00 | 223.8 | 106.9 | 0.357 |
| TreeDB pgwire row | 15,669.3–27,934.4 | 0.131 / 0.524 / 4.194 | 0.67 | 308.0 | 68.3 | 0.437 |
| TreeDB pgwire document | 34.9–35.0 | 134.218 / 268.435 / 268.435 | 28.22 | 119.2 | 20.0 | 0.473 |
| TreeDB NativeWire | 4,625.4–6,394.7 | 0.066 / 4.194 / 16.777 | 0.39 | 95.1 | 32.1 | 0.291 |
| TreeDB Embedded SQL | 37,118.3–42,767.5 | 0.016 / 0.262 / 0.524 | 0.36 | 273.7 | 68.3 | 0.166 |

### Baseline F

194 read, 206 read modify write. [Inputs](before/yAF/manifest.json) · [Results](before/yAF/results.jsonl) · [Coverage](before/yAF/coverage.json)

| Path | Ops/s min–max | p50 / p95 / p99 ms | Cell CPU s | Peak child MiB | Disk MiB | Load s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 14,205.0–25,718.2 | 0.262 / 0.524 / 0.524 | 0.65 | 56.9 | 67.2 | 0.206 |
| PostgreSQL + TreeDB FDW | 7,231.3–10,415.3 | 0.524 / 1.049 / 2.097 | 0.97 | 228.7 | 106.9 | 0.330 |
| TreeDB pgwire row | 6,241.8–6,966.6 | 0.524 / 2.097 / 4.194 | 0.71 | 305.3 | 68.3 | 0.452 |
| TreeDB pgwire document | 27.9–28.4 | 134.218 / 268.435 / 268.435 | 29.99 | 118.4 | 24.0 | 0.454 |
| TreeDB NativeWire | 592.7–652.5 | 8.389 / 16.777 / 16.777 | 0.64 | 109.1 | 32.3 | 0.279 |
| TreeDB Embedded SQL | 9,166.2–10,046.4 | 0.262 / 0.262 / 0.262 | 0.37 | 296.5 | 68.3 | 0.172 |

## Final on [851dacbf](https://github.com/tree-db/treedb/commit/851dacbfd3cc0ebbe702e71387bd839ff69d2574)

Each entry gives median operations per second across three runs.

| Path | A | B | C | D | E | F |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 19,198.0 | 62,981.6 | 80,271.4 | 65,021.3 | 50,406.2 | 18,626.1 |
| PostgreSQL + TreeDB FDW | 7,654.7 | 42,857.8 | 76,173.1 | 26,561.1 | 28,784.3 | 6,931.7 |
| TreeDB pgwire row | 9,388.1 | 46,386.9 | 39,900.4 | 42,438.7 | 15,102.3 | 8,718.9 |
| TreeDB pgwire document | 43.1 | 41.2 | 41.4 | 42.9 | 33.9 | 27.8 |
| TreeDB NativeWire | 625.0 | 7,548.7 | 97,531.6 | 5,208.7 | 5,561.9 | 624.9 |
| TreeDB Embedded SQL | 10,461.1 | 67,071.9 | 252,228.9 | 58,475.7 | 39,363.7 | 9,020.1 |

### Final A

194 read, 206 update. [Inputs](after/yAF/manifest.json) · [Results](after/yAF/results.jsonl) · [Coverage](after/yAF/coverage.json)

| Path | Ops/s min–max | p50 / p95 / p99 ms | Cell CPU s | Peak child MiB | Disk MiB | Load s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 18,308.1–20,131.9 | 0.262 / 0.524 / 0.524 | 0.64 | 54.5 | 67.2 | 0.206 |
| PostgreSQL + TreeDB FDW | 7,094.0–7,994.4 | 0.524 / 2.097 / 4.194 | 1.01 | 227.2 | 106.9 | 0.375 |
| TreeDB pgwire row | 7,413.3–9,414.8 | 0.524 / 1.049 / 1.049 | 0.68 | 303.3 | 68.3 | 0.431 |
| TreeDB pgwire document | 43.0–43.9 | 134.218 / 134.218 / 268.435 | 25.42 | 136.8 | 20.0 | 0.456 |
| TreeDB NativeWire | 621.5–625.9 | 8.389 / 16.777 / 16.777 | 0.64 | 94.1 | 32.3 | 0.259 |
| TreeDB Embedded SQL | 9,982.3–10,573.3 | 0.262 / 0.262 / 0.524 | 0.38 | 294.1 | 68.3 | 0.173 |

### Final B

381 read, 19 update. [Inputs](after/yBC/manifest.json) · [Results](after/yBC/results.jsonl) · [Coverage](after/yBC/coverage.json)

| Path | Ops/s min–max | p50 / p95 / p99 ms | Cell CPU s | Peak child MiB | Disk MiB | Load s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 53,877.1–73,118.7 | 0.066 / 0.262 / 1.049 | 0.63 | 54.4 | 67.1 | 0.212 |
| PostgreSQL + TreeDB FDW | 21,807.3–48,558.5 | 0.066 / 0.524 / 0.524 | 0.94 | 232.4 | 106.9 | 0.351 |
| TreeDB pgwire row | 40,868.5–47,147.8 | 0.066 / 0.524 / 0.524 | 0.67 | 321.0 | 68.3 | 0.437 |
| TreeDB pgwire document | 40.9–41.2 | 134.218 / 134.218 / 268.435 | 26.18 | 129.3 | 20.0 | 0.453 |
| TreeDB NativeWire | 7,349.9–7,669.8 | 0.016 / 2.097 / 16.777 | 0.35 | 92.5 | 32.1 | 0.258 |
| TreeDB Embedded SQL | 65,748.8–72,749.9 | 0.004 / 0.066 / 0.262 | 0.36 | 288.8 | 68.3 | 0.175 |

### Final C

400 read. [Inputs](after/yBC/manifest.json) · [Results](after/yBC/results.jsonl) · [Coverage](after/yBC/coverage.json)

| Path | Ops/s min–max | p50 / p95 / p99 ms | Cell CPU s | Peak child MiB | Disk MiB | Load s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 71,004.0–89,219.5 | 0.066 / 0.066 / 0.131 | 0.63 | 54.7 | 67.1 | 0.211 |
| PostgreSQL + TreeDB FDW | 39,838.7–76,557.8 | 0.066 / 0.066 / 0.131 | 0.91 | 232.4 | 106.9 | 0.336 |
| TreeDB pgwire row | 37,111.1–90,966.1 | 0.066 / 0.131 / 1.049 | 0.66 | 307.8 | 68.3 | 0.425 |
| TreeDB pgwire document | 41.4–41.5 | 134.218 / 134.218 / 268.435 | 26.14 | 124.1 | 20.0 | 0.453 |
| TreeDB NativeWire | 79,781.0–102,958.8 | 0.033 / 0.131 / 0.262 | 0.30 | 93.8 | 28.1 | 0.254 |
| TreeDB Embedded SQL | 184,057.2–253,252.1 | 0.004 / 0.008 / 0.016 | 0.35 | 287.7 | 68.3 | 0.172 |

### Final D

22 insert, 378 read. [Inputs](after/yDE/manifest.json) · [Results](after/yDE/results.jsonl) · [Coverage](after/yDE/coverage.json)

| Path | Ops/s min–max | p50 / p95 / p99 ms | Cell CPU s | Peak child MiB | Disk MiB | Load s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 63,309.9–65,628.4 | 0.066 / 0.262 / 0.524 | 0.64 | 54.4 | 67.1 | 0.212 |
| PostgreSQL + TreeDB FDW | 22,493.2–43,448.6 | 0.066 / 0.524 / 1.049 | 0.99 | 232.6 | 106.9 | 0.361 |
| TreeDB pgwire row | 38,480.4–42,735.9 | 0.066 / 0.524 / 0.524 | 0.66 | 322.4 | 68.3 | 0.440 |
| TreeDB pgwire document | 42.8–42.9 | 134.218 / 134.218 / 134.218 | 26.33 | 130.7 | 20.0 | 0.454 |
| TreeDB NativeWire | 4,967.2–7,020.5 | 0.016 / 4.194 / 16.777 | 0.35 | 91.7 | 32.1 | 0.253 |
| TreeDB Embedded SQL | 48,778.5–62,643.3 | 0.004 / 0.262 / 0.524 | 0.36 | 289.6 | 68.3 | 0.178 |

### Final E

23 insert, 377 scan. [Inputs](after/yDE/manifest.json) · [Results](after/yDE/results.jsonl) · [Coverage](after/yDE/coverage.json)

| Path | Ops/s min–max | p50 / p95 / p99 ms | Cell CPU s | Peak child MiB | Disk MiB | Load s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 49,152.0–54,872.1 | 0.066 / 0.262 / 0.524 | 0.65 | 54.5 | 67.1 | 0.211 |
| PostgreSQL + TreeDB FDW | 17,836.8–36,667.2 | 0.131 / 0.524 / 1.049 | 0.95 | 233.8 | 106.9 | 0.341 |
| TreeDB pgwire row | 14,106.5–16,292.9 | 0.131 / 1.049 / 4.194 | 0.69 | 312.8 | 68.3 | 0.426 |
| TreeDB pgwire document | 33.8–34.0 | 134.218 / 268.435 / 268.435 | 29.10 | 133.3 | 20.0 | 0.459 |
| TreeDB NativeWire | 5,087.6–6,078.8 | 0.066 / 8.389 / 16.777 | 0.35 | 95.8 | 32.1 | 0.264 |
| TreeDB Embedded SQL | 34,428.0–41,683.9 | 0.016 / 0.262 / 0.262 | 0.37 | 292.4 | 68.3 | 0.175 |

### Final F

194 read, 206 read modify write. [Inputs](after/yAF/manifest.json) · [Results](after/yAF/results.jsonl) · [Coverage](after/yAF/coverage.json)

| Path | Ops/s min–max | p50 / p95 / p99 ms | Cell CPU s | Peak child MiB | Disk MiB | Load s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 15,978.7–24,614.1 | 0.262 / 0.524 / 2.097 | 0.65 | 54.4 | 67.2 | 0.210 |
| PostgreSQL + TreeDB FDW | 6,858.3–7,851.2 | 0.524 / 2.097 / 4.194 | 0.97 | 235.6 | 106.9 | 0.362 |
| TreeDB pgwire row | 5,103.4–8,814.6 | 0.524 / 1.049 / 2.097 | 0.68 | 307.1 | 68.3 | 0.430 |
| TreeDB pgwire document | 26.8–27.9 | 268.435 / 268.435 / 268.435 | 31.00 | 131.4 | 20.0 | 0.454 |
| TreeDB NativeWire | 616.1–667.6 | 8.389 / 16.777 / 16.777 | 0.64 | 95.9 | 32.3 | 0.267 |
| TreeDB Embedded SQL | 7,491.5–9,263.5 | 0.262 / 0.262 / 0.524 | 0.39 | 295.7 | 68.3 | 0.180 |
