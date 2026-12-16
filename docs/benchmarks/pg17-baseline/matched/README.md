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
