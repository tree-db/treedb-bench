# `cmd/rls_columnar_bench`

Standalone Go module benchmarking multi-tenant Row-Level Security (RLS), columnar pushdown, pure/disjoint-part metadata aggregates, covering-index counts, mixed residual `WHERE` + `IS NULL`/`IS NOT NULL` filtering, foreign `JOIN` semi-join pushdown, and GC-isolated Monday-morning concurrent bursts.

Lives as its own submodule so it can pin the latest merged `treedb.dev` SHA without changing the root `treedb-bench` module's release pin.

## Usage

```sh
cd cmd/rls_columnar_bench
go run . -rows 300000 -rows-1m 1000200 -burst-conc 60 -out /tmp/rls_bench.json
```

Quick smoke check:

```sh
cd cmd/rls_columnar_bench
go run . -rows 15000 -rows-1m 0 -warmup 1 -iters 3 -burst-conc 10
```

Temp database directories are automatically created under `os.TempDir()` and cleaned up on exit unless `-work-dir` is specified.
