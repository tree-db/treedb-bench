# Statement-level PostgreSQL 17 comparison

Use Python 3.10+ on Linux, psycopg[binary]==3.2.13 and two disposable databases. Start a private PostgreSQL 17 control and the pinned row-mode command-wal-durable pgwire server. Set REFERENCE_DSN and CANDIDATE_DSN in the environment. Only use endpoints dedicated to the test. Each group creates a random schema, checks search_path, uses one autocommit connection with explicit transaction statements and drops the schema on normal exit. Discard the databases after failures or timeouts.

On an isolated Linux account with PostgreSQL 17 tools on PATH, a Go toolchain and a compute lease, run the following from the benchmark repository root. Set GO_P to the assigned parallelism and use an environment without other local users. The disposable pgwire endpoint trusts loopback connections.

```bash
set -euo pipefail
umask 077
work=$(mktemp -d)
export ENGINE_SHA=33faaf8080000c48a9c1f9d7a6ef5d4689ce388d
git clone https://github.com/tree-db/treedb.git "$work/engine"
git -C "$work/engine" checkout --detach "$ENGINE_SHA"
(cd "$work/engine" && CGO_ENABLED=0 GOWORK=off go build -p "$GO_P" -trimpath -buildvcs=true -o "$work/server" ./cmd/treedb-pgwire)
python3 -m venv "$work/venv"
source "$work/venv/bin/activate"
python3 -m pip install 'psycopg[binary]==3.2.13'
initdb -D "$work/pg" -U postgres --auth-local=trust --auth-host=reject --no-locale -E UTF8
pg_ctl -D "$work/pg" -l "$work/pg.log" -o "-c listen_addresses='' -k $work" -w start
"$work/server" -dir "$work/db" -default-engine row -durability command-wal-durable -addr 127.0.0.1:0 >"$work/address" 2>"$work/server.log" &
pid=$!
trap 'kill "$pid" || true; wait "$pid" || true; pg_ctl -D "$work/pg" -m fast -w stop' EXIT
for i in {1..100}; do [[ -s "$work/address" ]] && break; sleep 0.1; done
port=$(cut -d: -f2 "$work/address")
[[ "$port" =~ ^[0-9]+$ ]]
export REFERENCE_DSN="host=$work user=postgres dbname=postgres"
export CANDIDATE_DSN="host=127.0.0.1 port=$port user=postgres dbname=treedb sslmode=disable"
python3 -m unittest discover -s scripts/pg17 -p test_oracle.py
CANDIDATE_DSN="$REFERENCE_DSN" python3 scripts/pg17/oracle.py --candidate-id pg17 --out control.json
CANDIDATE_DSN="$REFERENCE_DSN" python3 scripts/pg17/oracle.py --candidate-id pg17 --inject-mismatch --out negative.json && exit 1 || test $? = 1
python3 -c 'import json; r=json.load(open("negative.json")); assert r["calibration"]=="injected" and r["counts"]=={"match":40,"mismatch":1} and not r.get("failures")'
python3 scripts/pg17/oracle.py --candidate-id "$ENGINE_SHA" --out treedb.json
```

Use fresh output paths. On shell exit the trap stops both services. Remove the temporary directory after reviewing the logs. A valid calibration has exactly one ordered mismatch and all other statements matching.

Exit 0 requires a nonempty all-match report. Exit 1 retains differences. Check the JSON for server versions, client version, supplied candidate identity and the two observations for each statement. Connect timeout is five seconds and the session alarm is 30 seconds per side. Use an outer job timeout as a backstop. The failures array retains session and cleanup errors independently of any completed comparisons. Transaction-state divergence or a failed prerequisite write marks subsequent observations in the same group as possible cascades. Only explicit SQLSTATE 0A000 counts as unsupported. Unexpected reference errors invalidate the control.

The curated cases compare PostgreSQL type OIDs, decoded values, affected counts, transaction status and SQLSTATE. Ordering is significant except where explicitly disabled, and duplicates always count. This suite does not compare error prose, every possible query, or textual output of the upstream regression schedule. A result applies only to the named cases and builds.

## Initial run

On host185, the PostgreSQL 17.5 [control](baseline/control.json) matched all 41 cases. The [negative control](baseline/negative.json) caught exactly one injected ordered value. All three reports retain all 41 observations. The [full TreeDB run](baseline/treedb.json) on clean engine 33faaf8080000c48a9c1f9d7a6ef5d4689ce388d matched 23, differed on 16 and returned feature-not-supported for two. For example, an integer primary key came back as text (OID 25), the session reported repeatable read, and integer division by zero returned NULL. Both JSON population functions reported SQLSTATE 0A000. Server version in the candidate record is the compatibility banner. Use the commit for engine identity.
