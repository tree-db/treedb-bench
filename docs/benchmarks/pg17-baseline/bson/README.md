# The cost of looking up a BSON field through SQL


A unique BSON index on an integer field does not guarantee a point
lookup. For example, compare the following table to one loaded with
the same documents and no index.

```sql
CREATE TABLE indexed_docs (id BIGINT, bucket BIGINT, payload BYTEA)
  ENGINE = document WITH (document_format = 'bson');
CREATE UNIQUE INDEX indexed_docs_id ON indexed_docs (id ASC)
  WITH (value_type='int64');
EXPLAIN SELECT id,bucket,payload FROM indexed_docs WHERE id=42;
EXPLAIN SELECT id,bucket,payload FROM indexed_docs
  WHERE id>=42 AND id<=169 ORDER BY id;
```

At [237a333](https://github.com/tree-db/treedb/commit/237a3332e18903f53c95b11533cc87edba69b399),
both tables used `parallel_projected_scan` with no selected index.
The same held for binary parameters with `$1::bigint` and
`$2::bigint`. A NativeWire document key lookup exercises a different
operation. SQL here tests a field in the document.

The scan can encounter a projection error before it filters out a row.
For example, selecting `id,bucket` for `id=1` can fail if the row with
`id=2` contains a fractional Decimal128 bucket. The scan also enforces
`MaxScanDocs`. Reading only matching index entries would miss both
failures. The regression tests show this difference and check the first
occurrence of a duplicate BSON key.

An indexed implementation would need to prove that top-level types,
ordering and casts agree, account for skipped errors and scan limits,
and preserve row-level security, residual filters and cancellation.
Use the scan when these conditions cannot be established. The test
probe reads candidates and their binary payloads from one collection
read view. The captured values survive a concurrent replacement and
deletion. A new view observes each change. This proves snapshot
consistency for the probe alone.

Run from the repository root on Linux. The tests log the plans. The
benchmarks use 64,000 documents per table with 128-byte payloads. Each
client warms up with 12 reads. The timed visits alternate table order
for three pairs at one and four clients. The row control requests two
rows through a secondary index with command WAL durability. Documents
use the durable profile settings of `treedb-pgwire -bench-tuning`.

```sh
export GOMAXPROCS=2 GOFLAGS=-p=2 GOWORK=off
go test ./query ./protocol/pgwire -count=1 -v -run BSONInt64
go test -c -o /tmp/bson-read.test ./protocol/pgwire
/tmp/bson-read.test -test.run '^$' -test.bench '^BenchmarkPGWire_BSONInt64RowGuard' -test.benchtime 20000x -test.benchmem
/tmp/bson-read.test -test.run '^$' -test.bench '^BenchmarkPGWire_BSONInt64(Point|Range128)$' -test.benchtime 100x -test.benchmem -test.cpuprofile /tmp/bson.cpu -test.memprofile /tmp/bson.heap -test.timeout 20m
go tool pprof -top /tmp/bson-read.test /tmp/bson.cpu
go tool pprof -top -sample_index=alloc_space /tmp/bson-read.test /tmp/bson.heap
```

On a Ryzen 7 9700X with Linux amd64, Go 1.26.0 and two Go workers,
all visits completed without errors or retries. The document figures
are medians of three visits of 100 operations each. With this few reads
the p99 is sensitive to individual requests. The row guard uses one
20,000-operation visit per client count and a different query.

| Read | Clients | Table | Ops/s (min–max) | p50 / p95 / p99 ms | B/op | Allocs/op |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| RowGuard | 1 | row | 40456.0 | 0.022 / 0.035 / 0.057 | 44,024 | 263 |
| RowGuard | 4 | row | 64966.0 | 0.053 / 0.106 / 0.178 | 44,024 | 262 |
| Point | 1 | plain | 76.2 (75.8–76.5) | 12.841 / 15.164 / 18.035 | 1,042,703 | 64,169 |
| Point | 1 | indexed_docs | 75.9 (75.2–76.0) | 12.830 / 16.262 / 17.806 | 1,043,284 | 64,173 |
| Point | 4 | plain | 85.1 (84.7–85.5) | 43.784 / 77.992 / 91.131 | 1,045,747 | 64,170 |
| Point | 4 | indexed_docs | 84.7 (84.1–85.0) | 45.124 / 72.065 / 86.215 | 1,046,493 | 64,175 |
| Range128 | 1 | plain | 62.8 (62.4–62.9) | 15.808 / 19.038 / 20.440 | 1,223,438 | 64,964 |
| Range128 | 1 | indexed_docs | 62.8 (62.7–63.8) | 15.770 / 17.892 / 19.744 | 1,221,866 | 64,968 |
| Range128 | 4 | plain | 72.0 (70.4–72.9) | 54.080 / 89.762 / 100.825 | 1,224,323 | 64,965 |
| Range128 | 4 | indexed_docs | 71.5 (70.9–72.9) | 53.451 / 87.115 / 110.711 | 1,224,914 | 64,970 |

The indexed and plain scans had similar throughput. Across the document
process, including setup and warmup, projected scan workers accounted for
98.08% of sampled CPU time. Splitting field paths in
`query.splitUnnestPath` accounted for 64.94% of sampled allocated bytes
(3,822.56 MiB). The process used 102.24 user and 0.33 system CPU seconds,
with peak RSS 124,656 KiB. The separate row control used 1.24 user and
0.22 system seconds with peak RSS 350,412 KiB. These profiles include
client work and cannot isolate server latency.


## Source data

- [Timed reads](X7bench.log) and [row guard](X7guard.log)
- [CPU](X7cpu.log), allocated bytes by [flat](X7heap.log) and [cumulative](X7cum.log) attribution
- Resource accounting for [documents](X7time-doc.log) and [row guard](X7time.log)
- [Test build](X7.buildinfo.log) and [binary SHA-256](X7.sha.log)

The row guard builds the index before COPY. Building it after the 64k load
exhausted the immutable memtable budget (XX000), even with intermediate
checkpoints. The guard measures the read path alone. The different driver,
host, revision and worker count rule out comparing these rates with the
[matched YCSB runs](../matched/README.md).
