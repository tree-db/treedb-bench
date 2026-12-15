# Statement-level PostgreSQL 17 comparison

Use Python 3.10+ on Linux, psycopg[binary]==3.2.13 and two disposable databases. Start a private PostgreSQL 17 control and the pinned row-mode command-wal-durable pgwire server. Set REFERENCE_DSN and CANDIDATE_DSN in the environment. Only use endpoints dedicated to the test. Each group creates a random schema, checks search_path, uses one autocommit connection with explicit transaction statements and drops the schema on normal exit. Discard the databases after failures or timeouts.

From the benchmark repository root, run the unit tests and calibrate with the same real PostgreSQL 17 endpoint on both sides. The second control must exit 1 with a single wrong row in the order case. An empty report, timeout or failed setup invalidates calibration.

```sh
python3 -m unittest discover -s scripts/pg17 -p test_oracle.py
CANDIDATE_DSN="$REFERENCE_DSN" python3 scripts/pg17/oracle.py --candidate-id pg17 --out control.json
CANDIDATE_DSN="$REFERENCE_DSN" python3 scripts/pg17/oracle.py --candidate-id pg17 --inject-mismatch --out negative.json
python3 scripts/pg17/oracle.py --candidate-id "$ENGINE_SHA" --out treedb.json
```

Exit 0 requires a nonempty all-match report. Exit 1 retains differences. Check the JSON for server versions, client version, supplied candidate identity and the two observations for each statement. Connect timeout is five seconds and the session alarm is 30 seconds per side. Use an outer job timeout as a backstop. Setup failures include cleanup errors. Transaction-state divergence or a failed prerequisite write marks subsequent observations in the same group as possible cascades. Only explicit SQLSTATE 0A000 counts as unsupported. Unexpected reference errors invalidate the control.

The curated cases compare PostgreSQL type OIDs, decoded values, affected counts, transaction status and SQLSTATE. Ordering is significant except where explicitly disabled, and duplicates always count. This suite does not compare error prose, every possible query, or textual output of the upstream regression schedule. A result applies only to the named cases and builds.

## Initial run

On host185, the PostgreSQL 17.5 [control](baseline/control.json) matched all 41 cases. The [negative control](baseline/negative.json) caught exactly one injected ordered value. These two summaries retain only differing observations. The [full TreeDB run](baseline/treedb.json) on clean engine 33faaf8080000c48a9c1f9d7a6ef5d4689ce388d matched 23, differed on 16 and returned feature-not-supported for two. For example, an integer primary key came back as text (OID 25), the session reported repeatable read, and integer division by zero returned NULL. Both JSON population functions reported SQLSTATE 0A000. Server version in the candidate record is the compatibility banner. Use the commit for engine identity.
