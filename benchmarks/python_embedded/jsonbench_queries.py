"""Official JSONBench Bluesky Q1-Q5 query specifications and parity helpers.

Mirrors ``tree-db/JSONBench`` queries (ClickHouse / DuckDB / TreeDB) with
lossless JSON storage and canonical cross-engine result normalization so
TreeDB, DuckDB (persistent and ``json_view``), Polars, and SQLite can be
verified bit-for-bit against the DuckDB reference engine.
"""

from __future__ import annotations

import json
import random
from dataclasses import dataclass
from typing import Any, Mapping, Sequence

try:
    from .queries import canonical_result_sha256, results_match
except ImportError:  # pragma: no cover
    from queries import canonical_result_sha256, results_match  # type: ignore

JSONBENCH_TABLE_NAME = "bluesky"
JSONBENCH_OLTP_TABLE_NAME = "bluesky_oltp"

JSONBENCH_STAGE_3B_COLUMNS: tuple[str, ...] = (
    "did",
    "time_us",
    "kind",
    "event",
    "operation",
)
JSONBENCH_STAGE_3B_LARGE_ROW_LIMIT = 1_000_000


def jsonbench_stage_3b_row_limit_for_tier(tier: str) -> int | None:
    if tier == "jb-10m":
        return JSONBENCH_STAGE_3B_LARGE_ROW_LIMIT
    return None


def treedb_bluesky_collection_meta_json(*, with_aggregate_metadata: bool = False) -> str:
    """Return TreeDB CollectionMeta JSON for lossless Bluesky JSON + columnar paths.

    Stores the full Bluesky JSON document losslessly via
    ``document_format="json"`` + ``retained_payload="non-column"``
    (``semantic-stream-v1``) + ``reconstruction="retained_payload_and_columns"``
    while shredding the five declared JSONBench paths into typed column parts
    ordered by ``(kind, operation, event, did, time_us)``.
    """
    column_store: dict[str, Any] = {
        "enabled": True,
        "omit_primary_key_index": True,
        "columns": [
            {
                "name": "event",
                "path": "commit.collection",
                "value_type": "string",
                "dictionary": True,
                "nullable": True,
                "owner": "typed_column_part",
            },
            {
                "name": "did",
                "path": "did",
                "value_type": "string",
                "dictionary": True,
                "nullable": True,
                "owner": "typed_column_part",
            },
            {
                "name": "kind",
                "path": "kind",
                "value_type": "string",
                "dictionary": True,
                "nullable": True,
                "owner": "typed_column_part",
            },
            {
                "name": "operation",
                "path": "commit.operation",
                "value_type": "string",
                "dictionary": True,
                "nullable": True,
                "owner": "typed_column_part",
            },
            {
                "name": "time_us",
                "path": "time_us",
                "value_type": "int64",
                "owner": "typed_column_part",
            },
        ],
        "sort_key": [
            {"column": "time_us"},
        ],
        "retained_payload": "non-column",
        "retained_payload_encoding": "semantic-stream-v1",
        "reconstruction": "retained-payload-and-columns",
    }
    if with_aggregate_metadata:
        column_store["aggregate_metadata"] = [
            {
                "name": "event_count",
                "group_column": "event",
                "kind": "count",
            },
            {
                "name": "feed_event_hour_count",
                "column": "time_us",
                "group_column": "event",
                "kind": "group-hour-count",
                "predicates": [
                    {"column": "kind", "value": "commit"},
                    {"column": "operation", "value": "create"},
                    {
                        "column": "event",
                        "kind": "in_list",
                        "values": [
                            "app.bsky.feed.post",
                            "app.bsky.feed.repost",
                            "app.bsky.feed.like",
                        ],
                    },
                ],
            },
        ]
    meta = {
        "name": JSONBENCH_TABLE_NAME,
        "options": {
            "document_format": "json",
            "primary_layout": "column_shredded",
            "column_store": column_store,
        },
    }
    return json.dumps(meta)


@dataclass(frozen=True)
class JSONBenchQuerySpec:
    id: str
    description: str
    treedb_sql: str
    duckdb_sql: str
    sqlite_sql: str
    ordered: bool = True


JSONBENCH_QUERIES: tuple[JSONBenchQuerySpec, ...] = (
    JSONBenchQuerySpec(
        id="Q1",
        description="Event counts by commit.collection",
        treedb_sql=(
            "SELECT COALESCE(data.commit.collection, '') AS event, count() AS count "
            "FROM bluesky AS data GROUP BY event ORDER BY count DESC"
        ),
        duckdb_sql=(
            "SELECT COALESCE(j->>'$.commit.collection', '') AS event, count() AS count "
            "FROM bluesky GROUP BY event ORDER BY count DESC"
        ),
        sqlite_sql=(
            "SELECT COALESCE(json_extract(j, '$.commit.collection'), '') AS event, COUNT(*) AS count "
            "FROM bluesky GROUP BY event ORDER BY count DESC"
        ),
        ordered=False,  # Tie-breaking for equal-count rare collections can vary across engines
    ),
    JSONBenchQuerySpec(
        id="Q2",
        description="Commit-create event counts and distinct users",
        treedb_sql=(
            "SELECT COALESCE(data.commit.collection, '') AS event, count() AS count, "
            "uniqExact(COALESCE(data.did, '')) AS users "
            "FROM bluesky AS data "
            "WHERE data.kind = 'commit' AND data.commit.operation = 'create' "
            "GROUP BY event ORDER BY count DESC"
        ),
        duckdb_sql=(
            "SELECT COALESCE(j->>'$.commit.collection', '') AS event, count() AS count, "
            "count(DISTINCT COALESCE(j->>'$.did', '')) AS users "
            "FROM bluesky "
            "WHERE (j->>'$.kind' = 'commit') AND (j->>'$.commit.operation' = 'create') "
            "GROUP BY event ORDER BY count DESC"
        ),
        sqlite_sql=(
            "SELECT COALESCE(json_extract(j, '$.commit.collection'), '') AS event, COUNT(*) AS count, "
            "COUNT(DISTINCT COALESCE(json_extract(j, '$.did'), '')) AS users "
            "FROM bluesky "
            "WHERE json_extract(j, '$.kind') = 'commit' AND json_extract(j, '$.commit.operation') = 'create' "
            "GROUP BY event ORDER BY count DESC"
        ),
        ordered=False,
    ),
    JSONBenchQuerySpec(
        id="Q3",
        description="Hourly distribution of posts, reposts, and likes (UTC)",
        treedb_sql=(
            "SELECT data.commit.collection AS event, "
            "toHour(fromUnixTimestamp64Micro(data.time_us)) AS hour_of_day, "
            "count() AS count "
            "FROM bluesky AS data "
            "WHERE data.kind = 'commit' AND data.commit.operation = 'create' "
            "AND data.commit.collection IN ['app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like'] "
            "GROUP BY event, hour_of_day ORDER BY hour_of_day, event"
        ),
        duckdb_sql=(
            "SELECT j->>'$.commit.collection' AS event, "
            "hour(TO_TIMESTAMP(CAST(j->>'$.time_us' AS BIGINT) / 1000000)) AS hour_of_day, "
            "count() AS count "
            "FROM bluesky "
            "WHERE (j->>'$.kind' = 'commit') AND (j->>'$.commit.operation' = 'create') "
            "AND (j->>'$.commit.collection' IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like')) "
            "GROUP BY event, hour_of_day ORDER BY hour_of_day, event"
        ),
        sqlite_sql=(
            "SELECT json_extract(j, '$.commit.collection') AS event, "
            "((CAST(json_extract(j, '$.time_us') AS INTEGER) / 3600000000) % 24) AS hour_of_day, "
            "COUNT(*) AS count "
            "FROM bluesky "
            "WHERE json_extract(j, '$.kind') = 'commit' AND json_extract(j, '$.commit.operation') = 'create' "
            "AND json_extract(j, '$.commit.collection') IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like') "
            "GROUP BY event, hour_of_day ORDER BY hour_of_day, event"
        ),
        ordered=True,
    ),
    JSONBenchQuerySpec(
        id="Q4",
        description="Top 3 earliest posters by minimum post timestamp (microseconds)",
        treedb_sql=(
            "SELECT COALESCE(did, '') AS user_id, MIN(time_us) AS first_post_us "
            "FROM bluesky "
            "WHERE kind = 'commit' AND \"commit.operation\" = 'create' "
            "AND \"commit.collection\" = 'app.bsky.feed.post' "
            "GROUP BY COALESCE(did, '') ORDER BY first_post_us ASC LIMIT 3"
        ),
        duckdb_sql=(
            "SELECT COALESCE(j->>'$.did', '') AS user_id, "
            "MIN(CAST(j->>'$.time_us' AS BIGINT)) AS first_post_us "
            "FROM bluesky "
            "WHERE (j->>'$.kind' = 'commit') AND (j->>'$.commit.operation' = 'create') "
            "AND (j->>'$.commit.collection' = 'app.bsky.feed.post') "
            "GROUP BY user_id ORDER BY first_post_us ASC LIMIT 3"
        ),
        sqlite_sql=(
            "SELECT COALESCE(json_extract(j, '$.did'), '') AS user_id, "
            "MIN(CAST(json_extract(j, '$.time_us') AS INTEGER)) AS first_post_us "
            "FROM bluesky "
            "WHERE json_extract(j, '$.kind') = 'commit' AND json_extract(j, '$.commit.operation') = 'create' "
            "AND json_extract(j, '$.commit.collection') = 'app.bsky.feed.post' "
            "GROUP BY user_id ORDER BY first_post_us ASC LIMIT 3"
        ),
        ordered=True,
    ),
    JSONBenchQuerySpec(
        id="Q5",
        description="Top 3 longest poster activity spans (milliseconds)",
        treedb_sql=(
            "SELECT data.did::String AS user_id, "
            "date_diff('milliseconds', min(fromUnixTimestamp64Micro(data.time_us)), max(fromUnixTimestamp64Micro(data.time_us))) AS activity_span "
            "FROM bluesky AS data "
            "WHERE data.kind = 'commit' AND data.commit.operation = 'create' "
            "AND data.commit.collection = 'app.bsky.feed.post' AND data.did != '' "
            "GROUP BY user_id ORDER BY activity_span DESC LIMIT 3"
        ),
        duckdb_sql=(
            "SELECT j->>'$.did' AS user_id, "
            "CAST((MAX(CAST(j->>'$.time_us' AS BIGINT)) - MIN(CAST(j->>'$.time_us' AS BIGINT))) // 1000 AS BIGINT) AS activity_span "
            "FROM bluesky "
            "WHERE (j->>'$.kind' = 'commit') AND (j->>'$.commit.operation' = 'create') "
            "AND (j->>'$.commit.collection' = 'app.bsky.feed.post') "
            "AND COALESCE(j->>'$.did', '') != '' "
            "GROUP BY user_id ORDER BY activity_span DESC LIMIT 3"
        ),
        sqlite_sql=(
            "SELECT json_extract(j, '$.did') AS user_id, "
            "CAST((MAX(CAST(json_extract(j, '$.time_us') AS INTEGER)) - MIN(CAST(json_extract(j, '$.time_us') AS INTEGER))) / 1000 AS INTEGER) AS activity_span "
            "FROM bluesky "
            "WHERE json_extract(j, '$.kind') = 'commit' AND json_extract(j, '$.commit.operation') = 'create' "
            "AND json_extract(j, '$.commit.collection') = 'app.bsky.feed.post' "
            "AND COALESCE(json_extract(j, '$.did'), '') != '' "
            "GROUP BY user_id ORDER BY activity_span DESC LIMIT 3"
        ),
        ordered=True,
    ),
)

JSONBENCH_QUERY_MAP: dict[str, JSONBenchQuerySpec] = {q.id: q for q in JSONBENCH_QUERIES}


def canonical_jsonbench_sha256(query_id: str, rows: Sequence[Sequence[Any]]) -> str:
    spec = JSONBENCH_QUERY_MAP[query_id]
    return canonical_result_sha256(rows, sort_rows=not spec.ordered)


def jsonbench_results_match(
    query_id: str,
    left: Sequence[Sequence[Any]],
    right: Sequence[Sequence[Any]],
) -> bool:
    spec = JSONBENCH_QUERY_MAP[query_id]
    return results_match(left, right, sort_rows=not spec.ordered)


def build_jsonbench_oltp_workload(
    *,
    num_seed_rows: int = 2_000,
    num_lookups: int = 1_000,
    num_inserts: int = 1_000,
    seed: int = 20261226,
) -> dict[str, Any]:
    """Deterministic Bluesky JSON OLTP workload (seed rows, point lookups, single-row durable inserts)."""
    rng = random.Random(seed)
    base_us = 1_725_494_400_000_000

    def _make_row(idx: int) -> tuple[str, str, int, str, str]:
        row_id = f"bsky:{idx:08d}"
        did = f"did:plc:oltp{idx % 500:05d}"
        ts = base_us + idx * 1_000_000
        coll = "app.bsky.feed.post" if idx % 2 == 0 else "app.bsky.feed.like"
        payload = json.dumps(
            {
                "did": did,
                "time_us": ts,
                "kind": "commit",
                "commit": {
                    "operation": "create",
                    "collection": coll,
                    "rkey": f"rk{idx:08d}",
                    "record": {"text": f"oltp bluesky event {idx}"},
                },
            },
            separators=(",", ":"),
        )
        return (row_id, did, ts, coll, payload)

    seed_rows = [_make_row(i) for i in range(num_seed_rows)]
    lookup_ids = [seed_rows[rng.randrange(num_seed_rows)][0] for _ in range(num_lookups)]
    insert_rows = [_make_row(num_seed_rows + i) for i in range(num_inserts)]
    return {
        "seed_rows": seed_rows,
        "lookup_ids": lookup_ids,
        "insert_rows": insert_rows,
    }


JSONBENCH_OLTP_DDL_TREEDB = (
    f"CREATE TABLE {JSONBENCH_OLTP_TABLE_NAME} ("
    "_id TEXT PRIMARY KEY, "
    "did TEXT NOT NULL, "
    "time_us BIGINT NOT NULL, "
    "collection TEXT NOT NULL, "
    "doc_json TEXT NOT NULL"
    ") ENGINE = row;"
)

JSONBENCH_OLTP_DDL_DUCKDB = (
    f"CREATE TABLE {JSONBENCH_OLTP_TABLE_NAME} ("
    "_id VARCHAR PRIMARY KEY, "
    "did VARCHAR NOT NULL, "
    "time_us BIGINT NOT NULL, "
    "collection VARCHAR NOT NULL, "
    "doc_json JSON NOT NULL"
    ");"
)

JSONBENCH_OLTP_DDL_SQLITE = (
    f"CREATE TABLE {JSONBENCH_OLTP_TABLE_NAME} ("
    "_id TEXT PRIMARY KEY, "
    "did TEXT NOT NULL, "
    "time_us INTEGER NOT NULL, "
    "collection TEXT NOT NULL, "
    "doc_json TEXT NOT NULL"
    ");"
)
