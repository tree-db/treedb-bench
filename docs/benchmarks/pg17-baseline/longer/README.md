# Sensitivity to sample duration and run order

The [six-path diagnostics](../matched/README.md) measured only 400 operations.
For example, the NativeWire C sample lasted 2.0–2.6 ms on the baseline and
3.8–5.1 ms on 851dacbf. The [separate six-path run](../full-read/README.md)
includes the original document SQL attempts at 100,000 reads. This additional
experiment compares the other five paths over longer intervals. It cannot fill
missing cells in that report or qualify the full matrix.

Each of six pairs used a fresh database for each path on host171. Odd pairs
ran 33faaf80 then 851dacbf. Even pairs reversed the order. Each invocation
used the same [707cae7 runner](../../../../scripts/pg_matrix/README.md)
and binaries as the original capture. To replay, use the following options
with the matching build for each side. Run C, A, B, D, E then F. For each workload
cycle the repetition number through 1, 2 and 3 twice to rotate the arm
order. Use 100,000 operations for C and 4,000 for each other workload. These counts exclude
an additional 10% for warmup. Keep the default seed 42, one Go worker per process
and the 600-second cell deadline.

```sh
--preset full --suite ycsb --records 64000 --clients 4 --rep "$rep" \
  --workload "$mix" --ops "$ops" --arm postgres --arm postgres-fdw \
  --arm pgwire-row --arm nativewire --arm embedded-sql
```

The [excluded first attempt](excluded.json) contains 35 observations.
Its baseline launcher used three Go workers and the second build used
one. All seven jobs were set aside, including the unpaired job. The
new run enforces one worker on each side and checks both manifests.

The paired change is the median of six individual throughput ratios minus
one. Its range covers all six observations. Other columns are separate
medians for each build. The latency columns are medians of histogram bucket upper bounds in microseconds.
CPU seconds include setup and teardown. The raw results include p50, p95,
memory, disk bytes and load cost. The control is the same PostgreSQL
release on both sides. A single change cannot be isolated from these builds.

## C · 100,000 read operations

| Path | Before ops/s | After ops/s | Median change | Change range | Before → after p99 µs | Before → after CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 92,642.9 | 94,382.5 | -2.0% | -5.0% to +16.6% | 131.07 → 131.07 | 3.82 → 4.12 |
| PostgreSQL + TreeDB FDW | 94,713.3 | 95,160.3 | -1.4% | -5.3% to +8.0% | 196.61 → 131.07 | 4.74 → 4.66 |
| TreeDB pgwire row | 75,045.8 | 76,924.7 | +1.9% | +1.5% to +5.1% | 262.14 → 262.14 | 3.17 → 3.14 |
| TreeDB NativeWire | 159,274.0 | 163,344.4 | +2.8% | -26.6% to +42.2% | 196.61 → 196.61 | 1.49 → 1.46 |
| TreeDB Embedded SQL | 185,813.4 | 194,682.9 | +4.4% | -2.8% to +7.8% | 16.38 → 16.38 | 0.96 → 0.92 |

1 [before](C1_before/results.jsonl) → [after](C1_after/results.jsonl) · 2 [after](C2_after/results.jsonl) → [before](C2_before/results.jsonl) · 3 [before](C3_before/results.jsonl) → [after](C3_after/results.jsonl) · 4 [after](C4_after/results.jsonl) → [before](C4_before/results.jsonl) · 5 [before](C5_before/results.jsonl) → [after](C5_after/results.jsonl) · 6 [after](C6_after/results.jsonl) → [before](C6_before/results.jsonl)

## A · 1,993 read operations, 2,007 update operations

| Path | Before ops/s | After ops/s | Median change | Change range | Before → after p99 µs | Before → after CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 29,316.4 | 29,540.1 | +0.4% | -8.3% to +50.2% | 524.29 → 524.29 | 0.82 → 0.81 |
| PostgreSQL + TreeDB FDW | 11,998.3 | 11,862.8 | -3.4% | -8.1% to +10.1% | 2,097.15 → 2,097.15 | 1.36 → 1.38 |
| TreeDB pgwire row | 9,345.4 | 8,662.6 | -6.0% | -22.4% to -0.9% | 1,048.58 → 2,097.15 | 0.94 → 0.95 |
| TreeDB NativeWire | 630.5 | 630.4 | -0.2% | -2.8% to +1.9% | 33,554.43 → 33,554.43 | 3.50 → 3.48 |
| TreeDB Embedded SQL | 11,990.9 | 11,297.2 | -3.0% | -13.1% to +0.9% | 2,097.15 → 2,097.15 | 0.55 → 0.56 |

1 [before](A1_before/results.jsonl) → [after](A1_after/results.jsonl) · 2 [after](A2_after/results.jsonl) → [before](A2_before/results.jsonl) · 3 [before](A3_before/results.jsonl) → [after](A3_after/results.jsonl) · 4 [after](A4_after/results.jsonl) → [before](A4_before/results.jsonl) · 5 [before](A5_before/results.jsonl) → [after](A5_after/results.jsonl) · 6 [after](A6_after/results.jsonl) → [before](A6_before/results.jsonl)

## B · 3,785 read operations, 215 update operations

| Path | Before ops/s | After ops/s | Median change | Change range | Before → after p99 µs | Before → after CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 71,060.3 | 74,235.0 | +5.7% | -4.3% to +15.4% | 524.29 → 262.14 | 0.78 → 0.76 |
| PostgreSQL + TreeDB FDW | 35,356.4 | 39,427.9 | +4.0% | -22.7% to +47.0% | 1,048.58 → 1,048.58 | 1.18 → 1.13 |
| TreeDB pgwire row | 37,044.2 | 30,679.3 | -10.5% | -22.3% to +7.4% | 1,048.58 → 1,048.58 | 0.80 → 0.79 |
| TreeDB NativeWire | 5,987.4 | 6,077.3 | +1.3% | -7.2% to +13.0% | 16,777.22 → 16,777.22 | 0.76 → 0.72 |
| TreeDB Embedded SQL | 52,460.2 | 61,806.2 | +15.3% | -6.6% to +35.6% | 262.14 → 262.14 | 0.40 → 0.41 |

1 [before](B1_before/results.jsonl) → [after](B1_after/results.jsonl) · 2 [after](B2_after/results.jsonl) → [before](B2_before/results.jsonl) · 3 [before](B3_before/results.jsonl) → [after](B3_after/results.jsonl) · 4 [after](B4_after/results.jsonl) → [before](B4_before/results.jsonl) · 5 [before](B5_before/results.jsonl) → [after](B5_after/results.jsonl) · 6 [after](B6_after/results.jsonl) → [before](B6_before/results.jsonl)

## D · 207 insert operations, 3,793 read operations

| Path | Before ops/s | After ops/s | Median change | Change range | Before → after p99 µs | Before → after CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 70,497.2 | 76,292.6 | +8.7% | +0.9% to +39.5% | 262.14 → 262.14 | 0.79 → 0.77 |
| PostgreSQL + TreeDB FDW | 37,502.1 | 35,102.2 | -4.7% | -40.7% to +63.6% | 1,048.58 → 1,572.86 | 1.15 → 1.16 |
| TreeDB pgwire row | 42,040.9 | 34,257.2 | -14.3% | -24.0% to -6.6% | 524.29 → 1,048.58 | 0.78 → 0.80 |
| TreeDB NativeWire | 6,621.1 | 6,362.3 | -0.4% | -15.8% to +18.0% | 16,777.22 → 16,777.22 | 0.72 → 0.69 |
| TreeDB Embedded SQL | 50,495.8 | 68,207.6 | +37.2% | -12.7% to +75.0% | 262.14 → 1,048.58 | 0.39 → 0.40 |

1 [before](D1_before/results.jsonl) → [after](D1_after/results.jsonl) · 2 [after](D2_after/results.jsonl) → [before](D2_before/results.jsonl) · 3 [before](D3_before/results.jsonl) → [after](D3_after/results.jsonl) · 4 [after](D4_after/results.jsonl) → [before](D4_before/results.jsonl) · 5 [before](D5_before/results.jsonl) → [after](D5_after/results.jsonl) · 6 [after](D6_after/results.jsonl) → [before](D6_before/results.jsonl)

## E · 205 insert operations, 3,795 scan operations

| Path | Before ops/s | After ops/s | Median change | Change range | Before → after p99 µs | Before → after CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 57,272.7 | 58,079.3 | +2.3% | -6.2% to +33.0% | 262.14 → 393.22 | 0.83 → 0.82 |
| PostgreSQL + TreeDB FDW | 32,074.3 | 30,171.4 | +6.3% | -26.7% to +36.5% | 1,048.58 → 1,572.86 | 1.22 → 1.23 |
| TreeDB pgwire row | 29,318.3 | 28,511.4 | +1.0% | -12.2% to +4.6% | 1,048.58 → 1,048.58 | 0.85 → 0.84 |
| TreeDB NativeWire | 6,936.3 | 6,996.0 | -0.5% | -7.3% to +4.4% | 16,777.22 → 16,777.22 | 0.77 → 0.76 |
| TreeDB Embedded SQL | 31,558.4 | 36,807.9 | +13.2% | +3.2% to +32.4% | 262.14 → 786.43 | 0.44 → 0.43 |

1 [before](E1_before/results.jsonl) → [after](E1_after/results.jsonl) · 2 [after](E2_after/results.jsonl) → [before](E2_before/results.jsonl) · 3 [before](E3_before/results.jsonl) → [after](E3_after/results.jsonl) · 4 [after](E4_after/results.jsonl) → [before](E4_before/results.jsonl) · 5 [before](E5_before/results.jsonl) → [after](E5_after/results.jsonl) · 6 [after](E6_after/results.jsonl) → [before](E6_before/results.jsonl)

## F · 1,993 read operations, 2,007 read modify write operations

| Path | Before ops/s | After ops/s | Median change | Change range | Before → after p99 µs | Before → after CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 26,543.7 | 27,556.1 | +3.4% | -1.8% to +6.1% | 524.29 → 524.29 | 0.87 → 0.87 |
| PostgreSQL + TreeDB FDW | 11,367.8 | 11,327.7 | -2.5% | -7.6% to +8.8% | 2,097.15 → 2,097.15 | 1.44 → 1.42 |
| TreeDB pgwire row | 8,232.9 | 7,917.4 | -5.0% | -8.1% to +2.3% | 2,097.15 → 2,097.15 | 1.06 → 1.03 |
| TreeDB NativeWire | 629.8 | 629.6 | -0.4% | -3.7% to +2.6% | 33,554.43 → 33,554.43 | 3.59 → 3.48 |
| TreeDB Embedded SQL | 10,943.7 | 11,311.7 | +3.9% | -1.1% to +12.6% | 2,097.15 → 2,097.15 | 0.59 → 0.58 |

1 [before](F1_before/results.jsonl) → [after](F1_after/results.jsonl) · 2 [after](F2_after/results.jsonl) → [before](F2_before/results.jsonl) · 3 [before](F3_before/results.jsonl) → [after](F3_after/results.jsonl) · 4 [after](F4_after/results.jsonl) → [before](F4_before/results.jsonl) · 5 [before](F5_before/results.jsonl) → [after](F5_after/results.jsonl) · 6 [after](F6_after/results.jsonl) → [before](F6_before/results.jsonl)
