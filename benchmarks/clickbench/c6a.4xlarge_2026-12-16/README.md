# TreeDB ClickBench 100M Qualification — Official AWS EC2 `c6a.4xlarge` (2026-12-16)

## Environment & Build
- **Instance:** AWS EC2 `c6a.4xlarge` (`us-east-1`, 16 vCPU AMD EPYC 7R13, 32 GiB RAM / 30 GiB usable, `Swap: 0B`, `500 GiB gp2` EBS)
- **Engine:** [`tree-db/treedb@abab02f0e373`](https://github.com/tree-db/treedb/commit/abab02f0e373e8d701fc71851a83f0b423d8f894) (pure Go, `CGO_ENABLED=0`, Go 1.26.0, 100% SQL via `treedb.dev/sql`)
- **Dataset:** Official `https://datasets.clickhouse.com/hits_compatible/hits.tsv.gz` (`99,997,497` rows × 105 columns, decompressed to `hits.tsv` prior to timed load, matching official `ClickHouse/ClickBench` `run.sh`)
- **Storage layout:** `-engine column -omit-pk-index -profile durable -compression minlz -compact`, `ORDER BY (CounterID, EventDate, UserID)`

## Official `c6a.4xlarge` Scorecard (Real `echo 3 > /proc/sys/vm/drop_caches`)

| Configuration | Passed | Cold Sum (43Q) | Hot Sum (43Q) | Hot GM0 | Hot GM10 | Disk (WAL-excl) | Swaps |
|---|---:|---:|---:|---:|---:|---:|---:|
| **TreeDB `c6a.4xlarge` · 12 GiB cache** | **43/43** | **10.352 s** | **5.635 s** | **0.0511 s** | **0.0594 s** | **9.28 GiB** | **0** |
| **TreeDB `c6a.4xlarge` · 4 GiB cache** | **43/43** | **13.420 s** | **8.097 s** | **0.0622 s** | **0.0711 s** | **9.28 GiB** | **0** |

- **Load + Compact:** `1,722.39 s` durable parallel load (`99,997,497` rows) + `0.18 s` checkpoint + `1,313.66 s` `GlobalSortMerge` compaction (`969 → 227` parts, `Swaps: 0`).
- **Cold `gp2` EBS validation:** Every single one of all 43 queries completed in `<= 1.023 s` cold (`Q01` Cold `0.217 s`, `Q28` Cold `1.023 s`) and `<= 0.806 s` hot (`Q18` `0.806 s`, `Q32` `0.685 s`).
- **Row parity:** Exact 43/43 row-count match against bare-metal `host111` calibration runs.

## Same-Host Bare-Metal Reference (`host111`, AMD Ryzen 7 9700X, 29 GiB RAM, NVMe)

| Engine | Cold Sum (43Q) | Hot Sum (43Q) | Hot GM0 | Hot GM10 | Disk |
|---|---:|---:|---:|---:|---:|
| **TreeDB Stage S · 12 GiB cache** (`minlz`) | **7.201 s** | **3.787 s** | **0.0294 s** | **0.0404 s** | 9.13 GiB |
| **TreeDB Stage T2 · 12 GiB cache** (`AutoCodecBalanced`) | 9.440 s | 4.332 s | 0.0323 s | 0.0426 s | **8.47 GiB** |
| **TreeDB Stage T · 4 GiB cache** (`minlz` + `avo` AVX2) | 10.535 s | **6.581 s** | 0.0379 s | 0.0502 s | 9.13 GiB |
| ClickHouse `26.11.18.10` | 34.034 s | 9.203 s | 0.1243 s | 0.1243 s | 8.83 GiB |
| Rayforce `v3.5.0` | 6.776 s | 4.315 s | 0.0105 s | 0.0399 s | 19.55 GiB |

## Reproduction Commands
```sh
# 1. Load + GlobalSortMerge Compact (from decompressed hits.tsv)
GOMEMLIMIT=20GiB ./clickbench_treedb   -data /data/hits.tsv -db-dir /data/treedb_hits   -engine column -omit-pk-index -profile durable -compression minlz   -workers 16 -batch-size 256000 -target-batch-mb 1024   -compact -queries 0 -tries 1 -progress -out ec2_load_compact.json

# 2. Official Cold + Hot 43/43 (tries=3 after real OS page-cache drop)
sync && echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null
TREEDB_COLUMN_BLOCK_CACHE_MB=12288 GOMEMLIMIT=22GiB ./clickbench_treedb   -db-dir /data/treedb_hits   -engine column -omit-pk-index -profile durable -compression minlz   -skip-load -queries all -tries 3 -progress -out ec2_12g_43q.json
```
