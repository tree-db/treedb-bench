# TreeDB Raw Engine (`unified-bench`) Refresh — December 16, 2026

This note archives the December 16, 2026 raw key-value (`unified-bench`) benchmark refresh of [`tree-db/treedb-bench`](https://github.com/tree-db/treedb-bench), pinned to [`tree-db/treedb`](https://github.com/tree-db/treedb) engine revision [`f6827fd379ebba18a27e75c9b81c16d715d24afb`](https://github.com/tree-db/treedb/commit/f6827fd379ebba18a27e75c9b81c16d715d24afb) (`treedb.dev v0.1.4-0.20261216031557-f6827fd379eb`).

All runs were executed on the bare-metal Linux amd64 benchmark host (`host111`: AMD Ryzen 7 9700X, 16 threads, 29 GiB RAM, Samsung 990 EVO NVMe) under an exclusive compute lease with `unified-bench` built directly against the pinned `go.mod` (`GOWORK=off go build -trimpath ./cmd/unified_bench`).

Key engine changes since the December 14 refresh (`treedb@96c3930a`) include:
- Memtable hash-table pooling, single-pass 8-byte word-wide LCP + ping-pong MSD radix sort, direct sorted snapshot population (eliminating intermediate `indexBuf`), and cache-line-padded lock-free atomic iterator leases (`#281`, `#299`, `#315`, `#347`).
- Direct inline RawKVBatch command-WAL encoding (`#295`), streamlined canonical stable-iterator flush merge (`#309`), internal key carry-forward in `stitchSpanNativeRecursive` (`#310`), and top-down sift-hole `MergingIterator` heap (`#317`).
- Multi-shard range-iterator background flush triggering (`#363`), eliminating multi-shard queue buildup during `Prefix Scan`.

## 1. Raw TreeDB Engine (`800,000` mixed-length keys, `128 B` values)

Matches the 4-column raw-engine matrix published on `treedb.dev/benchmarks#raw-engine`:

```sh
./bin/unified-bench -dbs treedb -profile wal_on_fast -key-shape varlen_mixed -keys 800000 -checkpoint-between-tests
./bin/unified-bench -dbs treedb -profile wal_on_fast -key-shape varlen_mixed -keys 800000
./bin/unified-bench -dbs treedb -profile fast -key-shape varlen_mixed -keys 800000 -checkpoint-between-tests
./bin/unified-bench -dbs treedb -profile fast -key-shape varlen_mixed -keys 800000
```

| Operation | WAL on · checkpoint | WAL on · no checkpoint | Fast · checkpoint | Fast · no checkpoint |
| --- | ---: | ---: | ---: | ---: |
| Sequential Write | 1,685,480 | 1,681,840 | 4,472,041 | 4,420,641 |
| Random Write | 1,399,523 | 1,386,773 | 3,125,655 | 2,833,674 |
| Dataset Write (Random) | 1,572,140 | 1,472,550 | 3,793,435 | 3,195,787 |
| Dataset Write (Sorted) | 1,432,926 | 1,356,643 | 2,977,141 | 2,610,815 |
| Batch Write | 10,621,949 | 9,882,401 | 17,634,219 | 17,298,475 |
| Batch Write (Steady) | 3,328,176 | 951,241 | 4,303,153 | 3,547,846 |
| Batch Random | 6,726,323 | 7,030,687 | 11,456,032 | 13,095,242 |
| Batch Delete | 8,299,989 | 8,789,312 | 15,700,795 | 16,052,957 |
| Batch Small Seq | 4,062,750 | 3,359,474 | 4,433,393 | 3,558,785 |
| Random Delete | 1,634,446 | 1,511,560 | 3,938,520 | 3,198,376 |
| Random Read | 179,278 | 171,247 | 480,491 | 458,085 |
| Random Read (Parallel) | 1,736,339 | 1,932,235 | 5,452,089 | 5,019,037 |
| Random Read (Parallel, Snapshot Per Key) | 778,089 | 723,557 | 3,267,324 | 3,929,667 |
| Random Read (Batch) | 512,180 | 488,653 | 472,150 | 1,974,924 |
| Full Scan | 11,199,236 | 11,479,542 | 11,191,576 | 9,624,728 |
| Prefix Scan | 5,040,052 | 5,096,011 | 4,979,880 | 8,581,475 |

## 2. Three-Profile Comparison vs. Pebble (`100,000` keys, `128 B` values)

### 2.1 `wal_on_fast` and `fast` (`varlen_mixed` and `be8`)

```sh
./bin/unified-bench -dbs treedb,pebble -profile wal_on_fast -key-shape varlen_mixed -keys 100000
./bin/unified-bench -dbs treedb,pebble -profile fast -key-shape varlen_mixed -keys 100000
./bin/unified-bench -dbs treedb,pebble -profile wal_on_fast -key-shape be8 -keys 100000
```

| Test | TreeDB `wal_on_fast` (`varlen`) | Pebble `wal_on_fast` (`varlen`) | TreeDB `fast` (`varlen`) | Pebble `fast` (`varlen`) | TreeDB `wal_on_fast` (`be8`) | Pebble `wal_on_fast` (`be8`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Sequential Write | 1,545,302 | 713,833 | 4,137,447 | 647,479 | 1,592,068 | 873,436 |
| Random Write | 1,536,512 | 882,013 | 3,723,886 | 885,898 | 1,491,156 | 900,774 |
| Dataset Write (Random) | 1,544,038 | 977,258 | 3,835,884 | 1,066,943 | 1,557,919 | 915,242 |
| Dataset Write (Sorted) | 1,395,280 | 947,927 | 3,406,136 | 975,025 | 1,510,976 | 1,057,010 |
| Batch Write | 7,226,148 | 476,499 | 10,306,875 | 497,081 | 9,187,289 | 473,281 |
| Batch Write (Steady) | 437,526 | 474,055 | 686,404 | 466,681 | 479,040 | 496,317 |
| Batch Random | 6,007,829 | 440,729 | 9,871,672 | 431,491 | 9,686,986 | 460,584 |
| Batch Delete | 7,625,261 | 1,723,589 | 11,763,459 | 1,657,913 | 9,616,800 | 3,305,212 |
| Batch Small Seq | 2,764,305 | 1,097,451 | 2,804,374 | 1,031,772 | 2,831,580 | 1,400,567 |
| Random Delete | 1,195,857 | 1,409,208 | 3,450,276 | 1,453,062 | 1,954,068 | 1,516,081 |
| Random Read | 1,133,157 | 524,277 | 1,142,727 | 542,854 | 1,192,342 | 622,167 |
| Random Read (Parallel) | 16,506,479 | 5,344,591 | 16,841,427 | 5,247,478 | 20,006,939 | 5,438,739 |
| Random Read (Parallel, Snapshot Per Key) | 7,709,693 | - | 7,636,348 | - | 7,569,919 | - |
| Random Read (Batch) | 2,642,988 | 611,270 | 2,901,817 | 615,558 | 3,857,899 | 678,494 |
| Full Scan | 5,964,149 | 10,227,778 | 7,488,569 | 10,559,502 | 7,743,908 | 11,386,594 |
| Prefix Scan | 13,699,736 | 8,048,483 | 13,974,062 | 7,960,305 | 16,140,801 | 9,675,698 |

### 2.2 `durable` (`command_wal_durable` vs. Pebble `Sync: true`, `varlen_mixed`)

#### Full 16-test suite (`-keys 3000`)

```sh
./bin/unified-bench -dbs treedb,pebble -profile durable -key-shape varlen_mixed -keys 3000
```

| Test | TreeDB (`durable`) | Pebble (`durable`) | Ratio |
| --- | ---: | ---: | ---: |
| Sequential Write | 1,362 | 267 | 5.10× |
| Random Write | 1,369 | 267 | 5.13× |
| Dataset Write (Random) | 1,360 | 268 | 5.07× |
| Dataset Write (Sorted) | 1,365 | 268 | 5.09× |
| Batch Write | 1,183,523 | 716,173 | 1.65× |
| Batch Write (Steady) | 80,640 | 93,231 | 0.86× |
| Batch Random | 1,952,013 | 376,323 | 5.19× |
| Batch Delete | 887,122 | 735,920 | 1.21× |
| Batch Small Seq | 127,760 | 26,203 | 4.88× |
| Random Delete | 1,370 | 267 | 5.13× |
| Random Read | 893,929 | 756,970 | 1.18× |
| Random Read (Parallel) | 14,373,013 | 7,725,265 | 1.86× |
| Random Read (Parallel, Snapshot Per Key) | 6,763,928 | - | - |
| Random Read (Batch) | 3,711,411 | 883,540 | 4.20× |
| Full Scan | 21,603,072 | 5,746,042 | 3.76× |
| Prefix Scan | 13,066,879 | 6,101,143 | 2.14× |

#### 100k batch + scan suite (`-keys 100000`, 7/7 TreeDB sweep)

```sh
./bin/unified-bench -dbs treedb,pebble -profile durable -key-shape varlen_mixed -keys 100000 \
  -test batch_write,batch_write_steady,batch_random,batch_delete,batch_small_seq,full_scan,prefix_scan
```

| Test | TreeDB (`durable`, 100k) | Pebble (`durable`, 100k) | Ratio |
| --- | ---: | ---: | ---: |
| Batch Write | 4,140,077 | 494,789 | 8.37× |
| Batch Write (Steady) | 1,274,404 | 440,982 | 2.89× |
| Batch Random | 3,209,756 | 418,043 | 7.68× |
| Batch Delete | 2,533,180 | 1,581,255 | 1.60× |
| Batch Small Seq | 129,672 | 56,636 | 2.29× |
| Full Scan | 8,391,443 | 6,907,530 | 1.21× |
| Prefix Scan | 16,778,144 | 16,313,110 | 1.03× |
