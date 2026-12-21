# tree-db/treedb-bench

Cross-engine comparative benchmarks, profilers, and report harnesses for [TreeDB](https://github.com/tree-db/treedb) (`treedb.dev`).

## Local Unmerged Engine Profiling (`go.work`)

By default `go.mod` pins a tagged `treedb.dev` release for reproducible audits. To benchmark an unmerged local checkout of `tree-db/treedb`:

```sh
make work-local TREEDB=../treedb
go build -o bin/unified-bench ./cmd/unified_bench
```

`go.work` and `go.work.sum` are gitignored so `go.mod` stays clean.

## Auto-Compression Comparison (`cmd/auto_compression`)

Repeatable comparison harness (`schema_version: auto_compression/v1`) for TreeDB auto-compression against explicit `off`, `block_*` (`snappy`, `lz4`, `minlz`, `zstd`), `dict_zstd`, and `legacy_control` using only public `treedb.dev` APIs:

```sh
# Deterministic plan (no execution)
go run ./cmd/auto_compression -suite smoke -plan

# Self-contained smoke run
go run ./cmd/auto_compression -suite smoke -out "$RUN/smoke"

# Full manifest-driven run
go run ./cmd/auto_compression -suite full -manifest "$MANIFEST" -out "$RUN/full"
```

See `cmd/auto_compression/example_manifest.json` for a minimal synthetic manifest. Invalid cells (mismatched input/output digests, failed `Close`, read mismatch, stale results, unexpected fallbacks, or synthetic candidates routed through `legacy_control`) suppress ranking and cause a non-zero exit.

