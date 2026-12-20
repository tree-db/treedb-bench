# Bench release guardrails

For an isolated SQL comparison dispatch
`gh workflow run pg17.yml -R tree-db/treedb-bench -f engine_sha=FULL_SHA`.
Use the complete guard for publication. From a reviewed checkout run
`gh workflow run release-guardrails.yml -R tree-db/treedb-bench --ref main -f mode=candidate -F request=@request.json`.
Repeat in released mode after the dependency PR. The request must identify
the workflow commit, the intended engine commit and its module version.
Require the bench-guardrails receipt for that attempt.

Both workflows run the pinned PostgreSQL schedule on the same ephemeral
Linux runner against v0.1.23 and the candidate. The stable run must retain
all exact cases in scripts/pg17/upstream-baseline/results.tsv. Every exact
stable case must still pass on the candidate. Missing files, fewer than
229 distinct cases, a changed schedule, nonzero client exits and panics
also block. Download both scorecards and their .files directories to
diagnose lost matches. Use a clean environment without credentials. The
schedule includes psql shell commands. Advance the stable commit and
reviewed baseline together in a reviewed PR after qualification.

The release job also requires the existing 40,000-key append-only
snapshot test on each source. Its existing minimum ratio is 0.002.
The iterator and value-log dictionary benchmarks use the exact engine
packages and eight alternating CPU-pinned pairs. Missing or invalid samples
block. The report retains raw iterations, times, compression ratios,
bytes and allocations per operation plus median and variance. Timing and
compression deltas are observational until a reviewed calibration on
equivalent hardware. The old gomap auto/off CPU-profile limits have not
been validated for this split module. Do not apply them to these samples.

Run the guard and scorecard unit tests with Python unittest discovery
on .github/release/g and scripts/pg17 respectively. The former includes a
lost pass masked by a gain. The guardrails artifact contains raw results
even after a failed step. No release credentials are required.
