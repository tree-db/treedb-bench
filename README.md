# tree-db/treedb-bench

Cross-engine comparative benchmarks, profilers, and report harnesses for [TreeDB](https://github.com/tree-db/treedb) (`treedb.dev`).

## Local Unmerged Engine Profiling (`go.work`)

By default `go.mod` pins a tagged `treedb.dev` release for reproducible audits. To benchmark an unmerged local checkout of `tree-db/treedb`:

```sh
make work-local TREEDB=../treedb
go build -o bin/unified-bench ./cmd/unified_bench
```

`go.work` and `go.work.sum` are gitignored so `go.mod` stays clean.
