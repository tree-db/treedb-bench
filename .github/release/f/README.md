# Benchmark engine qualification

Dispatch **Qualify TreeDB Engine** on `tree-db/treedb-bench` main with the
[engine release request](https://github.com/tree-db/treedb/blob/main/.github/release/a/README.md)
as `request`, and select the resolution mode below. The workflow run and its
bench checkout must match the request's benchmark SHA. The engine and planned
cluster commits must already be reachable from their repositories' main
branches. The receipt uses the policy and contract from the requested engine
commit.

| Mode | Engine | Cluster |
| --- | --- | --- |
| `candidate` | Temporary replacement at `engine_sha` | Two runs, one with the version already pinned in bench `go.mod` and one with a temporary replacement at `cluster_sha`. |
| `released` | Published module version from the request and `go.mod` | Published module version from the request and `go.mod`, resolved to the requested cluster SHA. |

The command verifies the effective Go module graph, the published module origin
and checksum, and embedded build metadata for the unified and cluster
executables. All Go commands run with `GOWORK=off`. Candidate replacements use
separate temporary modfiles, and released mode uses the checked-in files with
`-mod=readonly`.

The dispatch has one `bench-engine` job. It runs vet and full tests, the existing
CI race package set (clusterbench, cluster CLI, PG YCSB), tagged SQLite
correctness tests and a compiled SQLite test binary. It builds
`unified_bench`, `treedb_cluster_bench`, `benchprof`, `mongo_gateway_bench` and
`clickbench_treedb`, and compiles the bundled LMDB comparator using `-tags=lmdb`.
`-tags=sqlite_bench` and `-tags=lmdb` need CGO. Optional `rocksdb` and
`usearch_bench` need native RocksDB and USearch libraries and headers that the
runner doesn't install. `vlogprof` is for manual profiling. The retired
Dragonboat comparison remains unavailable with the workspace's Pebble version.
The PR fixture job runs separately from the dispatch.

Unified uses a 128-key Quicksilver fixture, eight updates, 256 operations per
fixed read phase and a 40 ms concurrent read phase. A separate process verifies
128 present keys and 128 expected misses against the retained database.
Cluster B5 smoke transfers a snapshot and checks all 128 values in each of the
hot, cold and self-hosted modes. Reports with missing or zero validated
operations fail the job. Its diagnostic artifact retains commands, module
resolution, Go test JSON, stderr and smoke reports. Its success artifact
`bench-engine` includes the plan-bound receipt, evidence and raw smoke reports.
Both job and command deadlines apply, and the workflow does not retry failed
commands automatically.

Run the Python fixtures from the repository root:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s .github/release/f -p 'test_*.py'
```

For a replay on an isolated leased Linux host, export the original dispatch
identity (`GITHUB_REPOSITORY`, `GITHUB_SHA`, `GITHUB_WORKFLOW_SHA`,
`GITHUB_WORKFLOW_REF` and `GITHUB_EVENT_NAME`). Fetch main history and tags in
sibling engine and cluster checkouts, and run from the matching bench checkout
with fresh out-of-tree directories:

```sh
umask 0022
PYTHONDONTWRITEBYTECODE=1 python3 .github/release/f/qualify.py qualify \
  --request "$REQUEST" --mode candidate --engine "$ENGINE_CHECKOUT" \
  --cluster "$CLUSTER_CHECKOUT" --out "$EVIDENCE_DIR" --scratch "$WORK_DIR" \
  --go-parallel "$LEASE_GO_P"
```

The negative fixtures replay a B5 success with zero validated keys, a binary
with a substituted cluster replacement, and a successful Go package without
its required test's pass event. Keep the diagnostics from failed runs and use a
fresh request for changed commits. Remove the temporary checkouts, databases
and binaries after collecting evidence.
