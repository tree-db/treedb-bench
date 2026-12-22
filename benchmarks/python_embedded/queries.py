"""Frozen ClickBench queries (Q00-Q42), Stage 3B/4B contracts, and canonical digest helpers.

Queries are pinned verbatim to:
  tree-db/treedb-bench@7722a27:cmd/clickbench_treedb/queries.go
"""

from __future__ import annotations

import datetime as dt
import decimal
import hashlib
import json
import math
import random
from dataclasses import dataclass
from typing import Any, Mapping, Sequence

CLICKBENCH_QUERIES_SOURCE_REPO = "tree-db/treedb-bench"
CLICKBENCH_QUERIES_SOURCE_REF = "7722a27"
CLICKBENCH_QUERIES_SOURCE_PATH = "cmd/clickbench_treedb/queries.go"

DEFAULT_FLOAT_REL_TOL = 1e-6

SPOTLIGHT_QUERY_IDS: tuple[str, ...] = (
    "Q00",
    "Q04",
    "Q09",
    "Q12",
    "Q18",
    "Q23",
    "Q28",
    "Q32",
    "Q36",
    "Q42",
)

OFFSET_TIE_SENSITIVE_QUERY_IDS: tuple[str, ...] = (
    "Q08",
    "Q09",
    "Q10",
    "Q11",
    "Q12",
    "Q13",
    "Q14",
    "Q15",
    "Q16",
    "Q17",
    "Q18",
    "Q21",
    "Q22",
    "Q23",
    "Q24",
    "Q25",
    "Q27",
    "Q28",
    "Q30",
    "Q31",
    "Q32",
    "Q33",
    "Q34",
    "Q35",
    "Q36",
    "Q37",
    "Q38",
    "Q39",
    "Q40",
    "Q41",
)

STAGE_3B_COLUMNS: tuple[str, ...] = (
    "WatchID",
    "EventTime",
    "EventDate",
    "CounterID",
    "UserID",
    "RegionID",
    "SearchPhrase",
    "URL",
)
STAGE_3B_LARGE_TIER_ROW_LIMIT = 1_000_000
STAGE_3B_FULL_TABLE_TIERS: tuple[str, ...] = ("synthetic", "cb-100k", "cb-1m")
STAGE_3B_LIMITED_TIERS: tuple[str, ...] = ("cb-10m", "cb-100m")

STAGE_4B_TABLE_NAME = "hits_oltp"
STAGE_4B_COLUMNS: tuple[tuple[str, str], ...] = (
    ("_id", "TEXT PRIMARY KEY"),
    ("user_id", "BIGINT NOT NULL"),
    ("counter_id", "INT NOT NULL"),
    ("event_date", "TEXT NOT NULL"),
    ("url", "TEXT NOT NULL"),
    ("search_phrase", "TEXT NOT NULL"),
)
STAGE_4B_DDL_SQLITE = (
    "CREATE TABLE IF NOT EXISTS hits_oltp ("
    "_id TEXT PRIMARY KEY, "
    "user_id BIGINT NOT NULL, "
    "counter_id INT NOT NULL, "
    "event_date TEXT NOT NULL, "
    "url TEXT NOT NULL, "
    "search_phrase TEXT NOT NULL"
    "); "
    "CREATE INDEX IF NOT EXISTS idx_hits_oltp_user_id ON hits_oltp (user_id);"
)
STAGE_4B_DDL_DUCKDB = STAGE_4B_DDL_SQLITE
STAGE_4B_DDL_TREEDB = (
    "CREATE TABLE IF NOT EXISTS hits_oltp ("
    "_id TEXT PRIMARY KEY, "
    "user_id BIGINT NOT NULL, "
    "counter_id INT NOT NULL, "
    "event_date TEXT NOT NULL, "
    "url TEXT NOT NULL, "
    "search_phrase TEXT NOT NULL"
    ") ENGINE = row;"
)
STAGE_4B_DEFAULT_LOOKUPS = 1000
STAGE_4B_DEFAULT_INSERTS = 1000
STAGE_4B_DEFAULT_SEED = 20261222


CLICKBENCH_QUERIES_LIST: tuple[str, ...] = (
    "SELECT COUNT(*) FROM hits",
    "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0",
    "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits",
    "SELECT AVG(UserID) FROM hits",
    "SELECT COUNT(DISTINCT UserID) FROM hits",
    "SELECT COUNT(DISTINCT SearchPhrase) FROM hits",
    "SELECT MIN(EventDate), MAX(EventDate) FROM hits",
    "SELECT AdvEngineID, COUNT(*) FROM hits WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY COUNT(*) DESC",
    "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY RegionID ORDER BY u DESC LIMIT 10",
    "SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c, AVG(ResolutionWidth), COUNT(DISTINCT UserID) FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 10",
    "SELECT MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits WHERE MobilePhoneModel <> '' GROUP BY MobilePhoneModel ORDER BY u DESC LIMIT 10",
    "SELECT MobilePhone, MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits WHERE MobilePhoneModel <> '' GROUP BY MobilePhone, MobilePhoneModel ORDER BY u DESC LIMIT 10",
    "SELECT SearchPhrase, COUNT(*) AS c FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
    "SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10",
    "SELECT SearchEngineID, SearchPhrase, COUNT(*) AS c FROM hits WHERE SearchPhrase <> '' GROUP BY SearchEngineID, SearchPhrase ORDER BY c DESC LIMIT 10",
    "SELECT UserID, COUNT(*) FROM hits GROUP BY UserID ORDER BY COUNT(*) DESC LIMIT 10",
    "SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10",
    "SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase LIMIT 10",
    "SELECT UserID, extract(minute FROM EventTime) AS m, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, m, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10",
    "SELECT UserID FROM hits WHERE UserID = 435090932899640449",
    "SELECT COUNT(*) FROM hits WHERE URL LIKE '%google%'",
    "SELECT SearchPhrase, MIN(URL), COUNT(*) AS c FROM hits WHERE URL LIKE '%google%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
    "SELECT SearchPhrase, MIN(URL), MIN(Title), COUNT(*) AS c, COUNT(DISTINCT UserID) FROM hits WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
    "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10",
    "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY EventTime LIMIT 10",
    "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY SearchPhrase LIMIT 10",
    "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY EventTime, SearchPhrase LIMIT 10",
    "SELECT CounterID, AVG(length(URL)) AS l, COUNT(*) AS c FROM hits WHERE URL <> '' GROUP BY CounterID HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25",
    r"SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '\1') AS k, AVG(length(Referer)) AS l, COUNT(*) AS c, MIN(Referer) FROM hits WHERE Referer <> '' GROUP BY k HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25",
    "SELECT SUM(ResolutionWidth), SUM(ResolutionWidth + 1), SUM(ResolutionWidth + 2), SUM(ResolutionWidth + 3), SUM(ResolutionWidth + 4), SUM(ResolutionWidth + 5), SUM(ResolutionWidth + 6), SUM(ResolutionWidth + 7), SUM(ResolutionWidth + 8), SUM(ResolutionWidth + 9), SUM(ResolutionWidth + 10), SUM(ResolutionWidth + 11), SUM(ResolutionWidth + 12), SUM(ResolutionWidth + 13), SUM(ResolutionWidth + 14), SUM(ResolutionWidth + 15), SUM(ResolutionWidth + 16), SUM(ResolutionWidth + 17), SUM(ResolutionWidth + 18), SUM(ResolutionWidth + 19), SUM(ResolutionWidth + 20), SUM(ResolutionWidth + 21), SUM(ResolutionWidth + 22), SUM(ResolutionWidth + 23), SUM(ResolutionWidth + 24), SUM(ResolutionWidth + 25), SUM(ResolutionWidth + 26), SUM(ResolutionWidth + 27), SUM(ResolutionWidth + 28), SUM(ResolutionWidth + 29), SUM(ResolutionWidth + 30), SUM(ResolutionWidth + 31), SUM(ResolutionWidth + 32), SUM(ResolutionWidth + 33), SUM(ResolutionWidth + 34), SUM(ResolutionWidth + 35), SUM(ResolutionWidth + 36), SUM(ResolutionWidth + 37), SUM(ResolutionWidth + 38), SUM(ResolutionWidth + 39), SUM(ResolutionWidth + 40), SUM(ResolutionWidth + 41), SUM(ResolutionWidth + 42), SUM(ResolutionWidth + 43), SUM(ResolutionWidth + 44), SUM(ResolutionWidth + 45), SUM(ResolutionWidth + 46), SUM(ResolutionWidth + 47), SUM(ResolutionWidth + 48), SUM(ResolutionWidth + 49), SUM(ResolutionWidth + 50), SUM(ResolutionWidth + 51), SUM(ResolutionWidth + 52), SUM(ResolutionWidth + 53), SUM(ResolutionWidth + 54), SUM(ResolutionWidth + 55), SUM(ResolutionWidth + 56), SUM(ResolutionWidth + 57), SUM(ResolutionWidth + 58), SUM(ResolutionWidth + 59), SUM(ResolutionWidth + 60), SUM(ResolutionWidth + 61), SUM(ResolutionWidth + 62), SUM(ResolutionWidth + 63), SUM(ResolutionWidth + 64), SUM(ResolutionWidth + 65), SUM(ResolutionWidth + 66), SUM(ResolutionWidth + 67), SUM(ResolutionWidth + 68), SUM(ResolutionWidth + 69), SUM(ResolutionWidth + 70), SUM(ResolutionWidth + 71), SUM(ResolutionWidth + 72), SUM(ResolutionWidth + 73), SUM(ResolutionWidth + 74), SUM(ResolutionWidth + 75), SUM(ResolutionWidth + 76), SUM(ResolutionWidth + 77), SUM(ResolutionWidth + 78), SUM(ResolutionWidth + 79), SUM(ResolutionWidth + 80), SUM(ResolutionWidth + 81), SUM(ResolutionWidth + 82), SUM(ResolutionWidth + 83), SUM(ResolutionWidth + 84), SUM(ResolutionWidth + 85), SUM(ResolutionWidth + 86), SUM(ResolutionWidth + 87), SUM(ResolutionWidth + 88), SUM(ResolutionWidth + 89) FROM hits",
    "SELECT SearchEngineID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits WHERE SearchPhrase <> '' GROUP BY SearchEngineID, ClientIP ORDER BY c DESC LIMIT 10",
    "SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits WHERE SearchPhrase <> '' GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10",
    "SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10",
    "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC LIMIT 10",
    "SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, URL ORDER BY c DESC LIMIT 10",
    "SELECT ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3, COUNT(*) AS c FROM hits GROUP BY ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3 ORDER BY c DESC LIMIT 10",
    "SELECT URL, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND DontCountHits = 0 AND IsRefresh = 0 AND URL <> '' GROUP BY URL ORDER BY PageViews DESC LIMIT 10",
    "SELECT Title, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND DontCountHits = 0 AND IsRefresh = 0 AND Title <> '' GROUP BY Title ORDER BY PageViews DESC LIMIT 10",
    "SELECT URL, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND IsRefresh = 0 AND IsLink <> 0 AND IsDownload = 0 GROUP BY URL ORDER BY PageViews DESC LIMIT 10 OFFSET 1000",
    "SELECT TraficSourceID, SearchEngineID, AdvEngineID, CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src, URL AS Dst, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND IsRefresh = 0 GROUP BY TraficSourceID, SearchEngineID, AdvEngineID, Src, Dst ORDER BY PageViews DESC LIMIT 10 OFFSET 1000",
    "SELECT URLHash, EventDate, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND IsRefresh = 0 AND TraficSourceID IN (-1, 6) AND RefererHash = 3594120000172545465 GROUP BY URLHash, EventDate ORDER BY PageViews DESC LIMIT 10 OFFSET 100",
    "SELECT WindowClientWidth, WindowClientHeight, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND IsRefresh = 0 AND DontCountHits = 0 AND URLHash = 2868770270353813622 GROUP BY WindowClientWidth, WindowClientHeight ORDER BY PageViews DESC LIMIT 10 OFFSET 10000",
    "SELECT DATE_TRUNC('minute', EventTime) AS M, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-14' AND EventDate <= '2013-07-15' AND IsRefresh = 0 AND DontCountHits = 0 GROUP BY DATE_TRUNC('minute', EventTime) ORDER BY DATE_TRUNC('minute', EventTime) LIMIT 10 OFFSET 1000",
)

CLICKBENCH_QUERIES: dict[str, str] = {
    f"Q{idx:02d}": sql for idx, sql in enumerate(CLICKBENCH_QUERIES_LIST)
}


@dataclass(frozen=True)
class Stage4BWorkload:
    """Deterministic Stage 4B mixed OLTP workload."""

    table_name: str
    lookup_ids: tuple[str, ...]
    insert_rows: tuple[dict[str, Any], ...]
    durable_inserts: bool = True


def stage_3b_row_limit_for_tier(tier: str) -> int | None:
    """Return the Stage 3B projected-extract row limit for the given tier."""
    if tier in STAGE_3B_FULL_TABLE_TIERS:
        return None
    if tier in STAGE_3B_LIMITED_TIERS:
        return STAGE_3B_LARGE_TIER_ROW_LIMIT
    raise ValueError(f"Unknown tier: {tier!r}")


def is_offset_tie_sensitive(query_id: str) -> bool:
    """Return True when the query uses LIMIT ... OFFSET ... without full tie-breaking."""
    return query_id in OFFSET_TIE_SENSITIVE_QUERY_IDS


def build_stage_4b_workload(
    existing_ids: Sequence[str],
    num_lookups: int = STAGE_4B_DEFAULT_LOOKUPS,
    num_inserts: int = STAGE_4B_DEFAULT_INSERTS,
    seed: int = STAGE_4B_DEFAULT_SEED,
) -> Stage4BWorkload:
    """Build deterministic point lookups and single-row inserts for hits_oltp."""
    if not existing_ids and num_lookups > 0:
        raise ValueError("existing_ids must be non-empty when num_lookups > 0")
    rng = random.Random(seed)
    lookup_ids = tuple(rng.choice(existing_ids) for _ in range(num_lookups))
    insert_rows = tuple(
        {
            "_id": f"oltp-insert-{idx:06d}",
            "user_id": 9_000_000_000_000 + idx,
            "counter_id": 62 if idx % 3 == 0 else (100 + (idx % 17)),
            "event_date": f"2013-07-{1 + (idx % 31):02d}",
            "url": f"https://example.com/oltp/{idx}",
            "search_phrase": f"oltp phrase {idx % 50}",
        }
        for idx in range(num_inserts)
    )
    return Stage4BWorkload(
        table_name=STAGE_4B_TABLE_NAME,
        lookup_ids=lookup_ids,
        insert_rows=insert_rows,
        durable_inserts=True,
    )


def _format_canonical_float(value: float, rel_tol: float = DEFAULT_FLOAT_REL_TOL) -> str:
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "Infinity" if value > 0 else "-Infinity"
    if value == 0.0:
        return "0"
    # Snap near-integer values within relative tolerance to exact integers.
    rounded_int = round(value)
    if rounded_int != 0 and abs(value - rounded_int) <= rel_tol * abs(rounded_int):
        return str(int(rounded_int))
    # Round to significant digits implied by rel_tol (6 sig figs for 1e-6).
    sig_digits = max(1, int(round(-math.log10(rel_tol))))
    return f"{value:.{sig_digits}g}"


def _format_canonical_datetime(value: dt.datetime) -> str:
    if value.tzinfo is not None:
        value = value.astimezone(dt.timezone.utc).replace(tzinfo=None)
    if value.microsecond:
        return value.strftime("%Y-%m-%dT%H:%M:%S.%f").rstrip("0")
    return value.strftime("%Y-%m-%dT%H:%M:%S")


def _normalize_temporal_string(value: str) -> str:
    text = value.strip()
    candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
    if len(candidate) >= 19 and candidate[4] == "-" and candidate[7] == "-" and candidate[10] in (" ", "T"):
        try:
            parsed = dt.datetime.fromisoformat(candidate.replace(" ", "T", 1))
            return _format_canonical_datetime(parsed)
        except ValueError:
            return text
    if len(text) == 10 and text[4] == "-" and text[7] == "-":
        try:
            dt.date.fromisoformat(text)
            return text
        except ValueError:
            return text
    return text


def normalize_value(
    value: Any,
    *,
    rel_tol: float = DEFAULT_FLOAT_REL_TOL,
    column_name: str | None = None,
    coerce_numeric_strings: bool = False,
) -> Any:
    """Normalize a single scalar cell for cross-engine canonical digest comparison."""
    if value is None:
        return None
    if isinstance(value, bool):
        return str(int(value))
    if isinstance(value, dt.datetime):
        return _format_canonical_datetime(value)
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, decimal.Decimal):
        if value.is_nan():
            return "NaN"
        if value.is_infinite():
            return "Infinity" if value > 0 else "-Infinity"
        if value == 0:
            return "0"
        if value == value.to_integral_value():
            return str(int(value))
        return _format_canonical_float(float(value), rel_tol=rel_tol)
    if isinstance(value, int):
        col = (column_name or "").lower()
        if col == "eventdate" and value >= 0:
            return (dt.date(1970, 1, 1) + dt.timedelta(days=value)).isoformat()
        if col == "eventtime" and value >= 0:
            return dt.datetime.fromtimestamp(value, tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        return str(value)
    if isinstance(value, float):
        return _format_canonical_float(value, rel_tol=rel_tol)
    if isinstance(value, str):
        col = (column_name or "").lower()
        if col in ("eventdate", "eventtime"):
            normalized_dt = _normalize_temporal_string(value)
            if normalized_dt != value.strip():
                return normalized_dt
            if coerce_numeric_strings:
                try:
                    as_int = int(value.strip())
                    return normalize_value(as_int, rel_tol=rel_tol, column_name=column_name)
                except ValueError:
                    pass
        if coerce_numeric_strings:
            stripped = value.strip()
            if stripped:
                try:
                    return str(int(stripped))
                except ValueError:
                    try:
                        return _format_canonical_float(float(stripped), rel_tol=rel_tol)
                    except ValueError:
                        pass
        return value
    return str(value)


def normalize_row(
    row: Sequence[Any],
    *,
    columns: Sequence[str] | None = None,
    rel_tol: float = DEFAULT_FLOAT_REL_TOL,
    coerce_numeric_strings: bool = False,
) -> list[Any]:
    """Normalize a single result row."""
    out: list[Any] = []
    for idx, val in enumerate(row):
        col_name = columns[idx] if columns and idx < len(columns) else None
        out.append(
            normalize_value(
                val,
                rel_tol=rel_tol,
                column_name=col_name,
                coerce_numeric_strings=coerce_numeric_strings,
            )
        )
    return out


def _sort_key(row: Sequence[Any]) -> str:
    return json.dumps(row, ensure_ascii=False, separators=(",", ":"))


def normalize_rows(
    rows: Sequence[Sequence[Any]],
    *,
    columns: Sequence[str] | None = None,
    sort_rows: bool = True,
    rel_tol: float = DEFAULT_FLOAT_REL_TOL,
    coerce_numeric_strings: bool = False,
) -> list[list[Any]]:
    """Normalize a sequence of result rows and optionally sort deterministically."""
    normalized = [
        normalize_row(
            row,
            columns=columns,
            rel_tol=rel_tol,
            coerce_numeric_strings=coerce_numeric_strings,
        )
        for row in rows
    ]
    if sort_rows:
        normalized.sort(key=_sort_key)
    return normalized


def canonical_result_sha256(
    rows: Sequence[Sequence[Any]],
    *,
    columns: Sequence[str] | None = None,
    sort_rows: bool = True,
    rel_tol: float = DEFAULT_FLOAT_REL_TOL,
    coerce_numeric_strings: bool = False,
) -> str:
    """Compute a deterministic SHA-256 hex digest for a query result set."""
    normalized = normalize_rows(
        rows,
        columns=columns,
        sort_rows=sort_rows,
        rel_tol=rel_tol,
        coerce_numeric_strings=coerce_numeric_strings,
    )
    payload = json.dumps(normalized, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _is_exact_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _to_exact_int_if_possible(val: Any, *, coerce_numeric_strings: bool) -> int | None:
    if isinstance(val, bool):
        return int(val)
    if _is_exact_int(val):
        return val
    if isinstance(val, decimal.Decimal) and val.is_finite() and val == val.to_integral_value():
        return int(val)
    if coerce_numeric_strings and isinstance(val, str):
        s = val.strip()
        if s and s.isascii() and (s.isdigit() or (len(s) > 1 and s[0] in "+-" and s[1:].isdigit())):
            return int(s)
    return None


def values_equal(
    a: Any,
    b: Any,
    *,
    rel_tol: float = DEFAULT_FLOAT_REL_TOL,
    column_name: str | None = None,
    coerce_numeric_strings: bool = False,
) -> bool:
    """Compare two scalar values preserving exact integers/text and applying tolerance only to floats."""
    if a is None or b is None:
        return a is None and b is None
    ia = _to_exact_int_if_possible(a, coerce_numeric_strings=coerce_numeric_strings)
    ib = _to_exact_int_if_possible(b, coerce_numeric_strings=coerce_numeric_strings)
    if ia is not None and ib is not None:
        return ia == ib
    is_approx_pair = isinstance(a, (float, decimal.Decimal)) or isinstance(b, (float, decimal.Decimal))
    if not is_approx_pair and coerce_numeric_strings and isinstance(a, str) and isinstance(b, str):
        try:
            float(a.strip())
            float(b.strip())
            is_approx_pair = True
        except ValueError:
            pass
    if is_approx_pair:
        try:
            fa = float(a)
            fb = float(b)
        except (TypeError, ValueError):
            return False
        if math.isnan(fa) and math.isnan(fb):
            return True
        if math.isinf(fa) or math.isinf(fb):
            return fa == fb
        return math.isclose(fa, fb, rel_tol=rel_tol, abs_tol=rel_tol)
    if (
        isinstance(a, (dt.datetime, dt.date))
        or isinstance(b, (dt.datetime, dt.date))
        or (column_name or "").lower() in ("eventdate", "eventtime")
    ):
        return normalize_value(a, rel_tol=rel_tol, column_name=column_name, coerce_numeric_strings=coerce_numeric_strings) == normalize_value(
            b, rel_tol=rel_tol, column_name=column_name, coerce_numeric_strings=coerce_numeric_strings
        )
    if isinstance(a, bytes):
        a = a.decode("utf-8", errors="replace")
    if isinstance(b, bytes):
        b = b.decode("utf-8", errors="replace")
    return a == b


def _rows_equal(
    ra: Sequence[Any],
    rb: Sequence[Any],
    *,
    columns: Sequence[str] | None = None,
    rel_tol: float = DEFAULT_FLOAT_REL_TOL,
    coerce_numeric_strings: bool = False,
) -> bool:
    if len(ra) != len(rb):
        return False
    for idx, (va, vb) in enumerate(zip(ra, rb)):
        col_name = columns[idx] if columns and idx < len(columns) else None
        if not values_equal(
            va,
            vb,
            rel_tol=rel_tol,
            column_name=col_name,
            coerce_numeric_strings=coerce_numeric_strings,
        ):
            return False
    return True


def _is_numeric_bucket_value(v: Any, *, coerce_numeric_strings: bool) -> bool:
    if isinstance(v, (bool, int, float, decimal.Decimal)):
        return True
    if coerce_numeric_strings and isinstance(v, str):
        s = v.strip()
        if s:
            try:
                float(s)
                return True
            except ValueError:
                return False
    return False


def _row_exact_key(
    row: Sequence[Any],
    *,
    columns: Sequence[str] | None = None,
    rel_tol: float = DEFAULT_FLOAT_REL_TOL,
    coerce_numeric_strings: bool = False,
) -> str:
    parts = []
    for idx, v in enumerate(row):
        col = columns[idx] if columns and idx < len(columns) else None
        if (col or "").lower() in ("eventdate", "eventtime"):
            parts.append(
                normalize_value(
                    v,
                    rel_tol=rel_tol,
                    column_name=col,
                    coerce_numeric_strings=coerce_numeric_strings,
                )
            )
        elif _is_numeric_bucket_value(v, coerce_numeric_strings=coerce_numeric_strings):
            parts.append(None)
        else:
            parts.append(
                normalize_value(
                    v,
                    rel_tol=rel_tol,
                    column_name=col,
                    coerce_numeric_strings=coerce_numeric_strings,
                )
            )
    return json.dumps(parts, ensure_ascii=False, separators=(",", ":"))


def _bipartite_rows_match(
    left: Sequence[Sequence[Any]],
    right: Sequence[Sequence[Any]],
    *,
    columns: Sequence[str] | None,
    rel_tol: float,
    coerce_numeric_strings: bool,
) -> bool:
    if len(left) != len(right):
        return False

    def _has_approx(rows: Sequence[Sequence[Any]]) -> bool:
        for row in rows:
            for v in row:
                if isinstance(v, (float, decimal.Decimal)):
                    return True
                if coerce_numeric_strings and isinstance(v, str):
                    s = v.strip()
                    if s and _to_exact_int_if_possible(s, coerce_numeric_strings=True) is None:
                        try:
                            float(s)
                            return True
                        except ValueError:
                            pass
        return False

    # Use O(n) exact Counter matching when no approximate float/Decimal values exist
    # (avoids quadratic graphs and recursion on duplicate rows like Q19).
    if not _has_approx(left) and not _has_approx(right):
        def _exact_sig(row: Sequence[Any]) -> str:
            vals = [
                normalize_value(
                    v,
                    rel_tol=rel_tol,
                    column_name=(columns[idx] if columns and idx < len(columns) else None),
                    coerce_numeric_strings=coerce_numeric_strings,
                )
                for idx, v in enumerate(row)
            ]
            return json.dumps(vals, ensure_ascii=False, separators=(",", ":"))

        counts: dict[str, int] = {}
        for rb in right:
            s = _exact_sig(rb)
            counts[s] = counts.get(s, 0) + 1
        for ra in left:
            s = _exact_sig(ra)
            c = counts.get(s, 0)
            if c <= 0:
                return False
            counts[s] = c - 1
        return True

    # Full iterative bipartite matching when approximate values exist so any match
    # (including an exactly equal pair) can be reassigned by augmenting paths.
    n = len(left)
    adj: list[list[int]] = [
        [
            j
            for j in range(n)
            if _rows_equal(
                left[i],
                right[j],
                columns=columns,
                rel_tol=rel_tol,
                coerce_numeric_strings=coerce_numeric_strings,
            )
        ]
        for i in range(n)
    ]
    match_l = [-1] * n
    match_r = [-1] * n
    # Iterative augmenting-path search (no recursion limit).
    for start in range(n):
        seen = [False] * n
        parent_r = [-1] * n
        stack: list[int] = [start]
        found_r = -1
        while stack and found_r == -1:
            u = stack.pop()
            for v in adj[u]:
                if seen[v]:
                    continue
                seen[v] = True
                parent_r[v] = u
                if match_r[v] == -1:
                    found_r = v
                    break
                stack.append(match_r[v])
        if found_r == -1:
            return False
        cur_r = found_r
        while cur_r != -1:
            prev_u = parent_r[cur_r]
            next_r = match_l[prev_u]
            match_r[cur_r] = prev_u
            match_l[prev_u] = cur_r
            cur_r = next_r
    return True


def results_match(
    rows_a: Sequence[Sequence[Any]],
    rows_b: Sequence[Sequence[Any]],
    *,
    columns: Sequence[str] | None = None,
    sort_rows: bool = True,
    rel_tol: float = DEFAULT_FLOAT_REL_TOL,
    coerce_numeric_strings: bool = False,
) -> bool:
    """Return True if two result sets match using exact integer/text equality and raw float tolerance."""
    if len(rows_a) != len(rows_b):
        return False
    if not sort_rows:
        return all(
            _rows_equal(
                ra,
                rb,
                columns=columns,
                rel_tol=rel_tol,
                coerce_numeric_strings=coerce_numeric_strings,
            )
            for ra, rb in zip(rows_a, rows_b)
        )
    buckets_a: dict[str, list[Sequence[Any]]] = {}
    buckets_b: dict[str, list[Sequence[Any]]] = {}
    for ra in rows_a:
        key = _row_exact_key(ra, columns=columns, rel_tol=rel_tol, coerce_numeric_strings=coerce_numeric_strings)
        buckets_a.setdefault(key, []).append(ra)
    for rb in rows_b:
        key = _row_exact_key(rb, columns=columns, rel_tol=rel_tol, coerce_numeric_strings=coerce_numeric_strings)
        buckets_b.setdefault(key, []).append(rb)
    if set(buckets_a.keys()) != set(buckets_b.keys()):
        return False
    for key, left in buckets_a.items():
        if not _bipartite_rows_match(
            left,
            buckets_b[key],
            columns=columns,
            rel_tol=rel_tol,
            coerce_numeric_strings=coerce_numeric_strings,
        ):
            return False
    return True


def query_metadata(query_id: str) -> Mapping[str, Any]:
    """Return metadata for a ClickBench query ID (Q00-Q42)."""
    if query_id not in CLICKBENCH_QUERIES:
        raise KeyError(f"Unknown ClickBench query ID: {query_id!r}")
    return {
        "id": query_id,
        "sql": CLICKBENCH_QUERIES[query_id],
        "spotlight": query_id in SPOTLIGHT_QUERY_IDS,
        "offset_tie_sensitive": is_offset_tie_sensitive(query_id),
    }
