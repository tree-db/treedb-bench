# SQL replay and smoke checks on host171

The 192-cell smoke plan runs one repetition per case. It tests correctness and support. The separate SQL replay uses four clients, 64,000 rows and only 40 timed operations in each of three repetitions. The verification digest must match across all four SQL paths in each repetition and must change across repetitions. This checks the update stream. Such short bursts do not establish sustained rates.

See the [runner](../../../../scripts/pg_matrix/README.md) for commands and per-path contracts. Each raw result retains every measured attempt, including failed cells. Only the temporary path on the host is removed.

## Before · smoke on [33faaf80](https://github.com/tree-db/treedb/commit/33faaf8080000c48a9c1f9d7a6ef5d4689ce388d)

Go parallelism 1 · [Inputs](before/smoke/manifest.json) · [Results](before/smoke/results.jsonl) · [Coverage](before/smoke/coverage.json)

133 passed, 57 unsupported, 2 failed.

- pgwire-row, tpcb-like, 1 client(s), repetition 1 failed with RuntimeError.
- pgwire-row, tpcb-like, 4 client(s), repetition 1 failed with RuntimeError.

## Before · reps on [33faaf80](https://github.com/tree-db/treedb/commit/33faaf8080000c48a9c1f9d7a6ef5d4689ce388d)

Go parallelism 1 · [Inputs](before/reps/manifest.json) · [Results](before/reps/results.jsonl) · [Coverage](before/reps/coverage.json)

24 passed, 12 unsupported, 0 failed.


All four applicable paths matched the mixed_rw trace in each repetition. Total timed retries were 0.

All four applicable paths matched the update trace in each repetition. Total timed retries were 0.

## After · smoke on [851dacbf](https://github.com/tree-db/treedb/commit/851dacbfd3cc0ebbe702e71387bd839ff69d2574)

Go parallelism 1 · [Inputs](after/smoke/manifest.json) · [Results](after/smoke/results.jsonl) · [Coverage](after/smoke/coverage.json)

134 passed, 57 unsupported, 1 failed.

- pgwire-row, tpcb-like, 4 client(s), repetition 1 failed with ValueError.

## After · reps on [851dacbf](https://github.com/tree-db/treedb/commit/851dacbfd3cc0ebbe702e71387bd839ff69d2574)

Go parallelism 1 · [Inputs](after/reps/manifest.json) · [Results](after/reps/results.jsonl) · [Coverage](after/reps/coverage.json)

24 passed, 12 unsupported, 0 failed.


All four applicable paths matched the mixed_rw trace in each repetition. Total timed retries were 0.

All four applicable paths matched the update trace in each repetition. Total timed retries were 0.
