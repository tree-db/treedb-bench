# Hindsight over PostgreSQL

The [paired run](baseline.json) used Hindsight [39803fb](https://github.com/hindsightai/hindsight/tree/39803fb540f41e2ce3d6dde674acdf6329b504eb), Python 3.12.10 on Linux x86-64, PostgreSQL 17.12 with pgvector 0.8.7 available, and TreeDB 33faaf80 with row storage and command-wal-durable. Hindsight's PostgreSQL backend migrated the control. Each of three banks retained a fact and returned its ID and the expected keyword on recall. TreeDB returned XX000 for pg_try_advisory_lock during migration. No candidate application samples exist. Migration locking must provide real session ownership, contention, unlock and disconnect behavior before retesting. Later migration and extension requirements remain unverified.

Use two **fresh, disposable, private loopback databases**. The test runs migrations and writes data. Supply REFERENCE_DSN and CANDIDATE_DSN as PostgreSQL URLs with explicit 127.0.0.1 addresses, different ports, database names and optional sslmode=disable. Use credentials only for these fixtures. Set ENGINE_SHA to the full revision of the clean build used to launch the candidate. The caller owns the endpoints and their cleanup. TreeDB pgwire is pre-alpha and does not provide production authentication or TLS.

Run from the benchmark checkout on a leased Linux host with uv and git installed. The frozen Python dependencies exclude the local source package. Use a fresh output path.

```sh
fixture="$PWD/scripts/pg_clients/hindsight"
tmp=$(mktemp -d)
git clone --filter=blob:none https://github.com/hindsightai/hindsight.git "$tmp/source"
git -C "$tmp/source" checkout --detach 39803fb540f41e2ce3d6dde674acdf6329b504eb
uv venv --python 3.12.10 "$tmp/venv"
uv pip install --python "$tmp/venv/bin/python" -r "$fixture/requirements.txt" -e "$tmp/source/hindsight-api-slim"
"$tmp/venv/bin/python" -B -m unittest discover -s "$fixture"
"$tmp/venv/bin/python" -B "$fixture/run.py" --source "$tmp/source" --engine-sha "$ENGINE_SHA" --out "$tmp/report.json"
```

The unmodified PostgreSQLBackend and MemoryEngine run in separate child processes per endpoint. Use the upstream mock LLM, deterministic 384-dimensional token vectors and local dot-product ranking. Python socket connections are restricted to the selected database. No hosted model keys are required. Samples use elapsed nanoseconds, including the first call. They only check application compatibility. Exit 1 retains an unqualified report, including setup failures or a failed control. Each arm times out after 240 seconds. Invalid invocation exits 2. Review the earliest failing stage before interpreting a comparison.

The parent keeps the most recent stage and completed samples when an arm times out. An interrupted arm can never qualify. Missing Python packages appear by module name in setup diagnostics. Each recall timer starts after the stage checkpoint.
