# PostgreSQL driver and migration probes

These probes require two dedicated disposable databases. Use a private PostgreSQL 17 control and a fresh TreeDB pgwire process with the row engine and command-wal-durable. Use loopback PostgreSQL URLs in REFERENCE_DSN and CANDIDATE_DSN with sslmode=disable. The control must have its own credentials. TreeDB pgwire is pre-alpha and has no production authentication or TLS. Set ENGINE_SHA to the full commit of the clean candidate build.

On a leased Linux host, use Python 3.12, uv, Node 22.15 and Go 1.26 with the assigned parallelism. Run from the benchmark repository root.

```sh
cd scripts/pg_clients
uv venv --python 3.12 .venv
uv pip install -r requirements.txt
(cd node && npm ci --ignore-scripts && ./node_modules/.bin/prisma generate)
(cd go && export GOWORK=off && go vet -trimpath ./... && go test -trimpath ./... && go build -trimpath -o probe .)
.venv/bin/python -m unittest
node --test node/probe.test.js
.venv/bin/python run.py --engine-sha "$ENGINE_SHA" --out /tmp/clients.json
```

Use a fresh output path. The runner injects one bad expected value into the psycopg control. If that fails as expected, each driver runs against the control and only then against TreeDB. Use --client repeatedly to select a subset after installing the dependencies. Each process gets a fresh table, 45 seconds and its own connection. The parent drops that table via psycopg. Discard both databases after the run. Use a job-level timeout for setup and cleanup. An exit of 1 includes failed or incomplete controls. Inspect the per-client statuses before drawing conclusions.

Each fixture creates a table, checks catalog metadata, inserts a row, performs a bound upsert with RETURNING, checks a savepoint rollback, rolls back another change and verifies the committed value. SQLAlchemy uses Alembic Operations and dialect reflection. GORM uses its migrator. Prisma uses the generated client and its raw SQL and interactive transaction APIs. Drizzle uses the node-postgres driver and its SQL template and transaction APIs. The latter two exercise DDL via those clients, without running a schema migration CLI. These cases do not establish compatibility with all ORM-generated SQL, migration tools or pool settings.

The [verified baseline](baseline.json) used PostgreSQL 17.12 and TreeDB 33faaf80. All seven controls passed. Six TreeDB probes reached readback. SQLAlchemy raised 42P01 while reflecting the new table after Alembic creation. The failing generated SELECT is retained without bind values. Do not infer which catalog relation failed from the SQLSTATE alone.

SQL failures retain the statement template with the random table name normalized to fixture. Bound values, connection errors and DSNs are excluded.
