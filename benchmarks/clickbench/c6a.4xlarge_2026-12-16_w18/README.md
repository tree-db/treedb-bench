# TreeDB ClickBench 100M Qualification — Official AWS EC2 `c6a.4xlarge` Wave 18 (2026-12-16)

## Environment & Build
- **Instance:** AWS EC2 `c6a.4xlarge` (`us-east-1`, 16 vCPU AMD EPYC 7R13, 32 GiB RAM / 30 GiB usable, `Swap: 0B`, `500 GiB gp2` EBS, Ubuntu 24.04 LTS)
- **Engine:** [`tree-db/treedb@85fa8987d974`](https://github.com/tree-db/treedb/commit/85fa8987d974230dcecc1856ca8b28c33cd47659) (Wave 18: `#441` large-dict `AutoCodecBalanced` MinLZ Pareto + `#442` direct columnar batch builders & crash-safe bulk atomic-commit ingest; pure Go, `CGO_ENABLED=0`, Go 1.26.0, 100% SQL via `treedb.dev/sql`)
- **Dataset:** Official `https://datasets.clickhouse.com/hits_compatible/hits.tsv.gz` (`99,997,497` rows × 105 columns, decompressed to `70.3 GiB` `hits.tsv` prior to timed load, matching official `ClickHouse/ClickBench` `run.sh`)
- **Storage layout:** `-engine column -omit-pk-index -profile durable -compression minlz -compact -compact-compression auto -compact-auto-profile balanced`, `ORDER BY (CounterID, EventDate, UserID)`

## Official `c6a.4xlarge` Scorecard (Real `echo 3 > /proc/sys/vm/drop_caches`)

| Configuration | Passed | Cold Sum (43Q) | Hot Sum (43Q) | Hot GM0 | Hot GM10 | Disk (WAL-excl) | Load + Compact | Swaps |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **TreeDB Wave 18 `c6a.4xlarge` · 12 GiB cache (`AutoCodecBalanced`)** | **43/43** | **10.488 s** | **5.639 s** | **0.0513 s** | **0.0594 s** | **8.42 GiB** (8.53 GiB post-reopen) | **489.8 s + 741.4 s = 1,231.1 s** | **0** |
| **TreeDB Wave 18 `c6a.4xlarge` · 4 GiB cache (`AutoCodecBalanced`)** | **43/43** | **13.695 s** | **8.038 s** (min2,3: 8.169 s) | **0.0616 s** | **0.0707 s** | **8.42 GiB** (8.53 GiB post-reopen) | **1,231.1 s** | **0** |
| TreeDB Wave 17 `c6a.4xlarge` · 12 GiB cache (`minlz`) | 43/43 | 10.352 s | 5.635 s | 0.0511 s | 0.0594 s | 9.28 GiB | 1,722.4 s + 1,313.7 s = 3,036.2 s | 0 |

### Wave 18 Delta on Identical `c6a.4xlarge` Hardware
- **Durable Load (`70.3 GiB hits.tsv`):** `1,722.39 s → 489.76 s` (**3.52× faster, -71.6%**; load alone beats ClickHouse `546 s`)
- **GlobalSortMerge Compaction (`AutoCodecBalanced`):** `1,313.66 s → 741.35 s` (**1.77× faster, -43.6%**, `1189 → 222` parts, `Swaps: 0`)
- **Total Load + Compact:** `3,036.2 s → 1,231.1 s` (**2.47× faster, -59.5%**)
- **Disk Size (WAL-excl):** `9.28 GiB → 8.42 GiB` post-compact / `8.53 GiB` post-reopen (**-0.86 GiB / -9.3%**, smaller than ClickHouse `8.83 GiB`)
- **12 GiB Cache Queries (real `drop_caches`):** **Hot `5.639 s`** (`+0.004 s` vs pure `minlz`, identical `0.0594 s` GM10), **Cold `10.488 s`** (all 43 queries `<= 1.133 s`), exact 43/43 row parity.

## Reproduction Commands
```sh
# 1. Durable Bulk Load + AutoCodecBalanced GlobalSortMerge Compact (from decompressed hits.tsv)
GOMEMLIMIT=20GiB ./clickbench_treedb \
  -data /data/hits.tsv -db-dir /data/treedb_hits \
  -engine column -omit-pk-index -profile durable -compression minlz \
  -workers 16 -batch-size 500000 -target-batch-mb 128 \
  -compact -compact-compression auto -compact-auto-profile balanced \
  -queries 0 -tries 1 -progress -out ec2_load_compact.json

# 2. Official Cold + Hot 43/43 (tries=3 after real OS page-cache drop)
sync && echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null
TREEDB_COLUMN_BLOCK_CACHE_MB=12288 GOMEMLIMIT=22GiB ./clickbench_treedb \
  -db-dir /data/treedb_hits -skip-load -profile durable -compression minlz \
  -max-memory-gb 16 -queries all -tries 3 -progress -out ec2_12g_43q.json
```
