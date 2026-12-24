# Checking the pgwire row result at 100,000 operations

The [4,000-operation test](../longer/README.md) showed a pgwire row
throughput drop in six of six A pairs and six of six D pairs. This follow-up checks duration
sensitivity using the same database size, seed, clients, worker count,
durability settings and binaries. Only the two SQL endpoints below
participate. No result fills a cell in the full comparison.

Each of six pairs used a fresh database for each path on host171. Odd
pairs ran 33faaf80 then 851dacbf. Even pairs reversed the order. Use
the [runner](../../../../scripts/pg_matrix/README.md) with one Go worker
and the default 100,000 operations after 10,000 warmup operations.
Run A, B, D, E and F. Cycle the repetition number through 1, 2 and 3 twice for each workload. See the [five-path test](../longer/README.md) for C at 100,000 operations.

```sh
--preset full --suite ycsb --records 64000 --clients 4 --rep "$rep" \
  --workload "$mix" --arm postgres --arm pgwire-row
```

The paired change is the median of six individual throughput ratios minus
one. Its range covers all six observations. Other columns are separate
medians for each build. The latency columns are medians of histogram bucket upper bounds in microseconds.
CPU seconds include setup and teardown. The raw results include p50, p95,
memory, disk bytes and load cost. The control is the same PostgreSQL
release on both sides. A single change cannot be isolated from these builds.

## A · 50,058 read operations, 49,942 update operations

| Path | Before ops/s | After ops/s | Median change | Change range | Before → after p99 µs | Before → after CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 29,420.1 | 29,432.8 | +0.0% | -5.2% to +4.9% | 524.29 → 524.29 | 4.95 → 4.93 |
| TreeDB pgwire row | 8,600.1 | 8,361.1 | -2.9% | -5.0% to -0.2% | 2,097.15 → 2,097.15 | 9.31 → 9.33 |

1 [before](A1_before/results.jsonl) → [after](A1_after/results.jsonl) · 2 [after](A2_after/results.jsonl) → [before](A2_before/results.jsonl) · 3 [before](A3_before/results.jsonl) → [after](A3_after/results.jsonl) · 4 [after](A4_after/results.jsonl) → [before](A4_before/results.jsonl) · 5 [before](A5_before/results.jsonl) → [after](A5_after/results.jsonl) · 6 [after](A6_after/results.jsonl) → [before](A6_before/results.jsonl)

## B · 95,014 read operations, 4,986 update operations

| Path | Before ops/s | After ops/s | Median change | Change range | Before → after p99 µs | Before → after CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 77,898.8 | 77,165.0 | -0.2% | -9.9% to +12.2% | 262.14 → 262.14 | 4.33 → 4.15 |
| TreeDB pgwire row | 38,792.6 | 38,682.2 | -0.1% | -2.8% to +3.5% | 524.29 → 524.29 | 4.04 → 4.07 |

1 [before](B1_before/results.jsonl) → [after](B1_after/results.jsonl) · 2 [after](B2_after/results.jsonl) → [before](B2_before/results.jsonl) · 3 [before](B3_before/results.jsonl) → [after](B3_after/results.jsonl) · 4 [after](B4_after/results.jsonl) → [before](B4_before/results.jsonl) · 5 [before](B5_before/results.jsonl) → [after](B5_after/results.jsonl) · 6 [after](B6_after/results.jsonl) → [before](B6_before/results.jsonl)

## D · 5,015 insert operations, 94,985 read operations

| Path | Before ops/s | After ops/s | Median change | Change range | Before → after p99 µs | Before → after CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 79,340.8 | 77,788.4 | -1.1% | -12.7% to +2.8% | 262.14 → 262.14 | 4.49 → 4.34 |
| TreeDB pgwire row | 38,664.0 | 38,890.5 | +1.0% | -1.7% to +2.9% | 524.29 → 524.29 | 4.18 → 4.29 |

1 [before](D1_before/results.jsonl) → [after](D1_after/results.jsonl) · 2 [after](D2_after/results.jsonl) → [before](D2_before/results.jsonl) · 3 [before](D3_before/results.jsonl) → [after](D3_after/results.jsonl) · 4 [after](D4_after/results.jsonl) → [before](D4_before/results.jsonl) · 5 [before](D5_before/results.jsonl) → [after](D5_after/results.jsonl) · 6 [after](D6_after/results.jsonl) → [before](D6_before/results.jsonl)

## E · 4,998 insert operations, 95,002 scan operations

| Path | Before ops/s | After ops/s | Median change | Change range | Before → after p99 µs | Before → after CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 63,240.8 | 61,218.3 | -0.2% | -15.0% to +7.3% | 524.29 → 262.14 | 5.41 → 5.54 |
| TreeDB pgwire row | 31,374.6 | 31,681.3 | +0.7% | -0.2% to +3.5% | 1,048.58 → 1,048.58 | 5.22 → 5.18 |

1 [before](E1_before/results.jsonl) → [after](E1_after/results.jsonl) · 2 [after](E2_after/results.jsonl) → [before](E2_before/results.jsonl) · 3 [before](E3_before/results.jsonl) → [after](E3_after/results.jsonl) · 4 [after](E4_after/results.jsonl) → [before](E4_before/results.jsonl) · 5 [before](E5_before/results.jsonl) → [after](E5_after/results.jsonl) · 6 [after](E6_after/results.jsonl) → [before](E6_before/results.jsonl)

## F · 50,058 read operations, 49,942 read modify write operations

| Path | Before ops/s | After ops/s | Median change | Change range | Before → after p99 µs | Before → after CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL heap | 29,021.3 | 28,946.5 | -0.3% | -2.0% to +0.3% | 524.29 → 524.29 | 6.17 → 6.21 |
| TreeDB pgwire row | 7,587.5 | 7,730.5 | +1.9% | -0.5% to +4.4% | 2,097.15 → 2,097.15 | 11.29 → 11.28 |

1 [before](F1_before/results.jsonl) → [after](F1_after/results.jsonl) · 2 [after](F2_after/results.jsonl) → [before](F2_before/results.jsonl) · 3 [before](F3_before/results.jsonl) → [after](F3_after/results.jsonl) · 4 [after](F4_after/results.jsonl) → [before](F4_before/results.jsonl) · 5 [before](F5_before/results.jsonl) → [after](F5_after/results.jsonl) · 6 [after](F6_after/results.jsonl) → [before](F6_before/results.jsonl)
