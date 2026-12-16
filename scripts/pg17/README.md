# PostgreSQL 17 regression scorecard

Use a disposable, unprivileged Linux environment with psql, Go, GNU tar, coreutils, curl and Python 3.10+. The upstream SQL includes psql shell commands. Use a scratch account without secrets or access to other databases. The archive is pinned by SHA-256. The manual PG17 workflow takes the full engine commit as input.

On a leased host, build from a clean engine checkout and run from the benchmark repository root. Keep the binary outside the checkout.

```sh
export ENGINE_SHA=$(git -C "$ENGINE_DIR" rev-parse HEAD)
export PGWIRE_BIN=$(mktemp -d)/treedb-pgwire
(cd "$ENGINE_DIR" && CGO_ENABLED=0 go build -trimpath -buildvcs=true -o "$PGWIRE_BIN" ./cmd/treedb-pgwire)
export SCORECARD_JSON_OUT="$PWD/results/$ENGINE_SHA/scorecard.json"
bash scripts/pg17/scorecard.sh
python3 -m unittest discover -s scripts/pg17 -p test_scorecard.py
```

Set PG_ARCHIVE to a previously downloaded REL_17_12 GitHub tag archive for offline runs. Set PREVIOUS_SCORECARD_JSON to an earlier artifact for deltas. Use a fresh output path every time. Remove the temporary binary directory after collecting evidence.

The runner starts a private loopback server with the row engine and command-wal-durable, then runs the 229 upstream schedule entries serially. The default timeout is 60 seconds per file. Files are compared byte for byte against the primary expected output. Results include intentional errors and formatting differences. Emitted row counts measure activity only. A successful run may have SQL differences. A missing input, timeout, client or server failure, panic or incomplete schedule invalidates qualification.

Keep scorecard.json and its .files directory together. Inspect results.tsv, failures.txt, binary hash, psql version and per-test diffs before using any totals. The previous baseline is [gomap run 48199617273](https://github.com/snissn/gomap/actions/runs/48199617273). Client versions and paths can affect exact output.

## First standalone baseline

On host171 with psql 17.12 and clean engine 33faaf8080000c48a9c1f9d7a6ef5d4689ce388d (Go 1.26.0, CGO disabled), every psql process exited successfully. All 229 entries ran, with no missing inputs or server panics. The exact matches were md5, comments and sanity_check. Compared with [the pre-split run](https://github.com/snissn/gomap/actions/runs/48199617273), both runs recorded three exact files and 7,502 result sets. The old substring counter would also reproduce the historical 28,134 lines containing ERROR here. Excluding 26 echoes of SQL comments leaves 28,108 diagnostic lines. This measurement change conveys no semantic improvement. The initial host185 run with psql 17.5 emitted 7,485 sets and 28,194 unfiltered lines. Retain the client version when comparing environments.

See the [JSON summary](upstream-baseline/scorecard.json) and [per-file statuses](upstream-baseline/results.tsv). The manual workflow archives full logs and diffs for each run.
