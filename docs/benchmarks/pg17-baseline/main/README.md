# PostgreSQL 17.12 replay on [851dacbf](https://github.com/tree-db/treedb/commit/851dacbfd3cc0ebbe702e71387bd839ff69d2574)

The [baseline](../README.md) is 33faaf80. The replay used the [merged test runner](https://github.com/tree-db/treedb-bench/tree/707cae794fb4834e710dddce86c47b9cccd27d72/scripts). The curated checks reuse tables, so a single difference in a column type can affect several statements. An exact upstream file match compares the whole output including intended errors and formatting.

| Check | Baseline | Replay |
| --- | ---: | ---: |
| [Curated statements matching rows, types, affected counts, errors and transaction state](semantics.json) | 23/41 | 32/41 |
| [Exact upstream files](upstream.tsv) | 3/229 | 3/229 |
| [Result sets printed](upstream.json) | 7,502 | 7,539 |
| Error lines printed, including expected errors | 28,108 | 28,048 |
| [Client exercises](clients.json) | 6/7 | 6/7 |
| [Hindsight migration](hindsight.json) | Blocked | Blocked |

New matches include `default_level`, `level`, `populate`, `populate_set`, `array_nulls`, `array_empty`, `array_bad`, `definition`, `bad_cast`. No previous match was lost. PostgreSQL [matched itself](pg-control.json) on all 41 statements. The [injected failure](pg-injected.json) changed exactly one result. Both upstream runs completed with zero missing files and zero server panics. Result set and error line totals measure output volume.

SQLAlchemy introspection still failed with 42P01 after Alembic created the table. Hindsight stopped at pg_try_advisory_lock during migration. The PostgreSQL control completed all seven client exercises and three Hindsight retain and recall samples using deterministic local model substitutes.

## What still breaks

Six statements return the same values with a 64-bit integer type (OID 20) where PostgreSQL reports a 32-bit integer (OID 23). Two more return text (OID 25) with the value `'1'` where PostgreSQL returns the integer `1`. The view definition now matches, but the value read through the view still changes type. The ninth case, integer division by zero, returns a NULL row on TreeDB. PostgreSQL rejects it with SQLSTATE 22012. The subsequent query runs, with the integer-width difference above.

The only exact upstream matches were `md5`, `comments` and `sanity_check`. The nine new curated matches and unchanged count of exact files measure different things. A single differing line is enough to fail an entire file.

## Remaining differences

Type identifiers are PostgreSQL OIDs. A dash means that the query returned no column metadata or no error, as appropriate.

| Statement | Earlier status | Differing fields | PG types | TreeDB types | PG error | TreeDB error |
| --- | --- | --- | --- | --- | --- | --- |
| `unordered` | mismatch | types | 23, 25 | 20, 25 | – | – |
| `update` | mismatch | types, rows | 23, 25 | 25, 25 | – | – |
| `join` | mismatch | types | 23, 25 | 20, 25 | – | – |
| `readback` | mismatch | types | 23, 25 | 20, 25 | – | – |
| `in_tx` | mismatch | types | 23 | 20 | – | – |
| `rolled_back` | mismatch | types | 23 | 20 | – | – |
| `view_read` | mismatch | types, rows | 23 | 25 | – | – |
| `division` | mismatch | types, affected, error, rows | – | 701 | 22012 | – |
| `after_errors` | mismatch | types | 25, 25, 16, 23 | 25, 25, 16, 20 | – | – |
