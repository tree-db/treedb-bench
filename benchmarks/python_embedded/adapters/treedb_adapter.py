"""TreeDB embedded Python adapter wrapping treedb-embedded (TDB_CABI_V1).

Follows the B1 contract (tree-db/treedb-integrations PR #26):
- Opens columnar stores with ``sizing="columnar"``,
  ``allow_copy_from_file=True``, and ``copy_from_roots=[...]`` so
  ``OpenBackendWithCachedLeafLog`` backs ``ENGINE = column``,
  ``GlobalSortMerge``, ``AdvanceColumnAssetDurableFallback``, and
  ``ColumnAssetGC``. Raw KV operations return ``ERR_UNSUPPORTED`` under
  ``sizing="columnar"``.
- Stage 2 compaction runs ``col.compact_column_store(..., run_asset_gc=True)``
  followed by ``db.compact_storage()`` and fails loudly on non-empty
  ``asset_gc_error``.
- Stage 3A prefers ``reopen_mode="read_only_v1"`` (``read_only=True``) when
  supported by the installed wheel, falling back gracefully to
  ``reopen_mode="writable_v1"`` on older wheels where ``read_only=true`` is
  KV-only in ``TDB_CABI_V1``.
- Stage 3B prefers zero-copy Arrow streaming via ``pyarrow.table(db.execute_arrow(...))``
  (``extract_format="arrow_c_stream"``), falling back to ``execute_columns()``
  and then legacy ``fetchall()`` on older wheels. Native ``DatabaseTypeName()``
  column types are used when populated; otherwise columns are cast explicitly
  using the frozen ClickBench schema.
- Stage 4B opens ``hits_oltp`` with ``ENGINE = row`` under ``sizing="columnar"``
  (chosen so both columnar and row tables share the same backend handle without
  switching presets; ``ENGINE = row`` works on both ``columnar`` and
  ``embedded``). No standalone ``BEGIN``/``COMMIT``/``ROLLBACK`` is issued on
  C ABI SQL; writes run in autocommit mode.
"""

from __future__ import annotations

import datetime as dt
import os
import time
from pathlib import Path
from typing import Any, Mapping, Sequence

try:
    from .base import EmbeddedAdapter
    from ..metrics import DirSize, dir_size_bytes
    from ..queries import (
        STAGE_4B_DDL_TREEDB,
        STAGE_4B_DEFAULT_INSERTS,
        STAGE_4B_DEFAULT_LOOKUPS,
        STAGE_4B_DEFAULT_SEED,
        STAGE_4B_TABLE_NAME,
        build_stage_4b_workload,
    )
except ImportError:  # pragma: no cover - direct script/sys.path import fallback
    from adapters.base import EmbeddedAdapter  # type: ignore
    from metrics import DirSize, dir_size_bytes  # type: ignore
    from queries import (  # type: ignore
        STAGE_4B_DDL_TREEDB,
        STAGE_4B_DEFAULT_INSERTS,
        STAGE_4B_DEFAULT_LOOKUPS,
        STAGE_4B_DEFAULT_SEED,
        STAGE_4B_TABLE_NAME,
        build_stage_4b_workload,
    )

# Optional wheel import guard so unit tests and non-wheel CI environments can
# import this module without treedb-embedded installed.
try:
    import treedb as _treedb  # type: ignore
except ImportError:  # pragma: no cover - exercised in non-wheel CI
    _treedb = None

REOPEN_MODE_READ_ONLY_V1 = "read_only_v1"
REOPEN_MODE_WRITABLE_V1 = "writable_v1"
DEFAULT_SIZING = "columnar"
DEFAULT_PROFILE = "command_wal_durable"
STAGE_4B_SIZING_CHOICE = "columnar"
STAGE_4B_INDEX_DDL = (
    f"CREATE INDEX IF NOT EXISTS idx_{STAGE_4B_TABLE_NAME}_user_id "
    f"ON {STAGE_4B_TABLE_NAME} (user_id);"
)

# Maps caller-facing durability modes (schema enum or TreeDB public profile
# names) to (treedb_profile, schema_durability_mode).
DURABILITY_MODE_MAP: dict[str, tuple[str, str]] = {
    "command_wal_durable": ("command_wal_durable", "strict_durable"),
    "strict_durable": ("command_wal_durable", "strict_durable"),
    "no_wal_fast": ("no_wal_fast", "disable_wal"),
    "disable_wal": ("no_wal_fast", "disable_wal"),
    "command_wal_relaxed": ("command_wal_relaxed", "relaxed_sync"),
    "relaxed_sync": ("command_wal_relaxed", "relaxed_sync"),
}

# Official 105-column ClickBench hits schema matching
# cmd/clickbench_treedb/schema.go verbatim.
CLICKBENCH_HITS_COLUMNS: tuple[tuple[str, str], ...] = (
    ("WatchID", "BIGINT NOT NULL"),
    ("JavaEnable", "SMALLINT NOT NULL"),
    ("Title", "TEXT NOT NULL"),
    ("GoodEvent", "SMALLINT NOT NULL"),
    ("EventTime", "TIMESTAMP NOT NULL"),
    ("EventDate", "Date NOT NULL"),
    ("CounterID", "INTEGER NOT NULL"),
    ("ClientIP", "INTEGER NOT NULL"),
    ("RegionID", "INTEGER NOT NULL"),
    ("UserID", "BIGINT NOT NULL"),
    ("CounterClass", "SMALLINT NOT NULL"),
    ("OS", "SMALLINT NOT NULL"),
    ("UserAgent", "SMALLINT NOT NULL"),
    ("URL", "TEXT NOT NULL"),
    ("Referer", "TEXT NOT NULL"),
    ("IsRefresh", "SMALLINT NOT NULL"),
    ("RefererCategoryID", "SMALLINT NOT NULL"),
    ("RefererRegionID", "INTEGER NOT NULL"),
    ("URLCategoryID", "SMALLINT NOT NULL"),
    ("URLRegionID", "INTEGER NOT NULL"),
    ("ResolutionWidth", "SMALLINT NOT NULL"),
    ("ResolutionHeight", "SMALLINT NOT NULL"),
    ("ResolutionDepth", "SMALLINT NOT NULL"),
    ("FlashMajor", "SMALLINT NOT NULL"),
    ("FlashMinor", "SMALLINT NOT NULL"),
    ("FlashMinor2", "TEXT NOT NULL"),
    ("NetMajor", "SMALLINT NOT NULL"),
    ("NetMinor", "SMALLINT NOT NULL"),
    ("UserAgentMajor", "SMALLINT NOT NULL"),
    ("UserAgentMinor", "VARCHAR(255) NOT NULL"),
    ("CookieEnable", "SMALLINT NOT NULL"),
    ("JavascriptEnable", "SMALLINT NOT NULL"),
    ("IsMobile", "SMALLINT NOT NULL"),
    ("MobilePhone", "SMALLINT NOT NULL"),
    ("MobilePhoneModel", "TEXT NOT NULL"),
    ("Params", "TEXT NOT NULL"),
    ("IPNetworkID", "INTEGER NOT NULL"),
    ("TraficSourceID", "SMALLINT NOT NULL"),
    ("SearchEngineID", "SMALLINT NOT NULL"),
    ("SearchPhrase", "TEXT NOT NULL"),
    ("AdvEngineID", "SMALLINT NOT NULL"),
    ("IsArtifical", "SMALLINT NOT NULL"),
    ("WindowClientWidth", "SMALLINT NOT NULL"),
    ("WindowClientHeight", "SMALLINT NOT NULL"),
    ("ClientTimeZone", "SMALLINT NOT NULL"),
    ("ClientEventTime", "TIMESTAMP NOT NULL"),
    ("SilverlightVersion1", "SMALLINT NOT NULL"),
    ("SilverlightVersion2", "SMALLINT NOT NULL"),
    ("SilverlightVersion3", "INTEGER NOT NULL"),
    ("SilverlightVersion4", "SMALLINT NOT NULL"),
    ("PageCharset", "TEXT NOT NULL"),
    ("CodeVersion", "INTEGER NOT NULL"),
    ("IsLink", "SMALLINT NOT NULL"),
    ("IsDownload", "SMALLINT NOT NULL"),
    ("IsNotBounce", "SMALLINT NOT NULL"),
    ("FUniqID", "BIGINT NOT NULL"),
    ("OriginalURL", "TEXT NOT NULL"),
    ("HID", "INTEGER NOT NULL"),
    ("IsOldCounter", "SMALLINT NOT NULL"),
    ("IsEvent", "SMALLINT NOT NULL"),
    ("IsParameter", "SMALLINT NOT NULL"),
    ("DontCountHits", "SMALLINT NOT NULL"),
    ("WithHash", "SMALLINT NOT NULL"),
    ("HitColor", "CHAR NOT NULL"),
    ("LocalEventTime", "TIMESTAMP NOT NULL"),
    ("Age", "SMALLINT NOT NULL"),
    ("Sex", "SMALLINT NOT NULL"),
    ("Income", "SMALLINT NOT NULL"),
    ("Interests", "SMALLINT NOT NULL"),
    ("Robotness", "SMALLINT NOT NULL"),
    ("RemoteIP", "INTEGER NOT NULL"),
    ("WindowName", "INTEGER NOT NULL"),
    ("OpenerName", "INTEGER NOT NULL"),
    ("HistoryLength", "SMALLINT NOT NULL"),
    ("BrowserLanguage", "TEXT NOT NULL"),
    ("BrowserCountry", "TEXT NOT NULL"),
    ("SocialNetwork", "TEXT NOT NULL"),
    ("SocialAction", "TEXT NOT NULL"),
    ("HTTPError", "SMALLINT NOT NULL"),
    ("SendTiming", "INTEGER NOT NULL"),
    ("DNSTiming", "INTEGER NOT NULL"),
    ("ConnectTiming", "INTEGER NOT NULL"),
    ("ResponseStartTiming", "INTEGER NOT NULL"),
    ("ResponseEndTiming", "INTEGER NOT NULL"),
    ("FetchTiming", "INTEGER NOT NULL"),
    ("SocialSourceNetworkID", "SMALLINT NOT NULL"),
    ("SocialSourcePage", "TEXT NOT NULL"),
    ("ParamPrice", "BIGINT NOT NULL"),
    ("ParamOrderID", "TEXT NOT NULL"),
    ("ParamCurrency", "TEXT NOT NULL"),
    ("ParamCurrencyID", "SMALLINT NOT NULL"),
    ("OpenstatServiceName", "TEXT NOT NULL"),
    ("OpenstatCampaignID", "TEXT NOT NULL"),
    ("OpenstatAdID", "TEXT NOT NULL"),
    ("OpenstatSourceID", "TEXT NOT NULL"),
    ("UTMSource", "TEXT NOT NULL"),
    ("UTMMedium", "TEXT NOT NULL"),
    ("UTMCampaign", "TEXT NOT NULL"),
    ("UTMContent", "TEXT NOT NULL"),
    ("UTMTerm", "TEXT NOT NULL"),
    ("FromTag", "TEXT NOT NULL"),
    ("HasGCLID", "SMALLINT NOT NULL"),
    ("RefererHash", "BIGINT NOT NULL"),
    ("URLHash", "BIGINT NOT NULL"),
    ("CLID", "INTEGER NOT NULL"),
)

# Extra column names used by the local synthetic fixture in datasets.py.
_EXTRA_COLUMN_SQL_TYPES: dict[str, str] = {
    "ResponseTiming": "INTEGER NOT NULL",
}

_CLICKBENCH_SQL_TYPES: dict[str, str] = {
    **dict(CLICKBENCH_HITS_COLUMNS),
    **_EXTRA_COLUMN_SQL_TYPES,
}


def is_treedb_available() -> bool:
    """Return True if the treedb-embedded Python package can be imported."""
    return _treedb is not None


def _require_treedb() -> Any:
    if _treedb is None:
        raise ImportError(
            "treedb-embedded Python wheel is not installed. "
            "Install it from tree-db/treedb-integrations or run on a host with the wheel available."
        )
    return _treedb


def normalize_durability_mode(mode: str) -> tuple[str, str]:
    """Map a durability mode or profile name to ``(treedb_profile, schema_mode)``."""
    key = mode.strip().lower()
    if key not in DURABILITY_MODE_MAP:
        raise ValueError(
            f"Unsupported durability_mode {mode!r}; expected one of "
            f"{sorted(DURABILITY_MODE_MAP)}"
        )
    return DURABILITY_MODE_MAP[key]


def build_hits_create_table_ddl(
    columns: Sequence[tuple[str, str]] | None = None,
    *,
    table_name: str = "hits",
    omit_primary_key_index: bool = True,
) -> str:
    """Build ``CREATE TABLE hits (...) ENGINE = column ... ORDER BY (...)`` DDL."""
    cols = columns if columns is not None else CLICKBENCH_HITS_COLUMNS
    col_defs = ",\n    ".join(f"{name} {sql_type}" for name, sql_type in cols)
    with_clause = " WITH (omit_primary_key_index = true)" if omit_primary_key_index else ""
    return (
        f"CREATE TABLE {table_name} (\n"
        f"    {col_defs}\n"
        f") ENGINE = column{with_clause} ORDER BY (CounterID, EventDate, UserID)"
    )


def _arrow_type_to_sql_type(arrow_type: Any, col_name: str) -> str:
    tstr = str(arrow_type).lower()
    if col_name == "EventDate" or tstr.startswith("date"):
        return "Date NOT NULL"
    if col_name == "EventTime" or tstr.startswith("timestamp"):
        return "TIMESTAMP NOT NULL"
    if tstr in ("int64", "uint64"):
        return "BIGINT NOT NULL"
    if tstr in ("int32", "uint32"):
        return "INTEGER NOT NULL"
    if tstr in ("int16", "int8", "uint16", "uint8"):
        return "SMALLINT NOT NULL"
    if tstr in ("float", "float32", "double", "float64"):
        return "DOUBLE NOT NULL"
    if tstr == "bool":
        return "BOOLEAN NOT NULL"
    return _CLICKBENCH_SQL_TYPES.get(col_name, "TEXT NOT NULL")


def build_hits_ddl_for_parquet(
    parquet_path: Path,
    *,
    omit_primary_key_index: bool = True,
) -> tuple[str, bool]:
    """Return ``(ddl, is_canonical_105)`` matching the Parquet file schema if needed.

    Uses the canonical 105-column ClickBench DDL whenever the Parquet file matches
    or when PyArrow is unavailable; adapts cleanly for fixtures like ``datasets.py``
    synthetic Parquet (which has ``ResponseTiming`` and integer epoch timestamps).
    """
    canonical_names = [name for name, _ in CLICKBENCH_HITS_COLUMNS]
    try:
        import pyarrow.parquet as pq  # type: ignore
    except ImportError:
        return build_hits_create_table_ddl(omit_primary_key_index=omit_primary_key_index), True

    schema = pq.read_schema(str(parquet_path))
    pq_names = list(schema.names)
    if pq_names == canonical_names:
        return build_hits_create_table_ddl(omit_primary_key_index=omit_primary_key_index), True

    adapted_cols: list[tuple[str, str]] = []
    for field in schema:
        name = field.name
        if name in _CLICKBENCH_SQL_TYPES:
            # Prefer exact Parquet type for timestamp/int columns when a fixture
            # stores epoch seconds as int64 (e.g. ClientEventTime/LocalEventTime).
            tstr = str(field.type).lower()
            if name in ("ClientEventTime", "LocalEventTime") and tstr.startswith("int"):
                adapted_cols.append((name, "BIGINT NOT NULL"))
            else:
                adapted_cols.append((name, _CLICKBENCH_SQL_TYPES[name]))
        else:
            adapted_cols.append((name, _arrow_type_to_sql_type(field.type, name)))
    return (
        build_hits_create_table_ddl(
            adapted_cols, omit_primary_key_index=omit_primary_key_index
        ),
        False,
    )


def _quote_sql_path(path: Path | str) -> str:
    return str(path).replace("'", "''")


def _sql_type_to_pyarrow(pa: Any, sql_type: str) -> Any:
    upper = sql_type.upper()
    if "TIMESTAMP" in upper:
        return pa.timestamp("s", tz="UTC")
    if upper.startswith("DATE"):
        return pa.date32()
    if "BIGINT" in upper:
        return pa.int64()
    if "SMALLINT" in upper:
        return pa.int16()
    if "INT" in upper:
        return pa.int32()
    if "DOUBLE" in upper or "FLOAT" in upper:
        return pa.float64()
    if "BOOL" in upper:
        return pa.bool_()
    return pa.string()


def _coerce_value_for_sql_type(val: Any, sql_type: str) -> Any:
    if val is None:
        return None
    upper = sql_type.upper()
    if "TIMESTAMP" in upper:
        if isinstance(val, dt.datetime):
            if val.tzinfo is None:
                return val.replace(tzinfo=dt.timezone.utc)
            return val.astimezone(dt.timezone.utc)
        if isinstance(val, (int, float)) and not isinstance(val, bool):
            return dt.datetime.fromtimestamp(int(val), tz=dt.timezone.utc)
        if isinstance(val, str):
            text = val.strip()
            if text.endswith("Z"):
                text = text[:-1] + "+00:00"
            try:
                parsed = dt.datetime.fromisoformat(text.replace(" ", "T", 1))
                if parsed.tzinfo is None:
                    return parsed.replace(tzinfo=dt.timezone.utc)
                return parsed.astimezone(dt.timezone.utc)
            except ValueError:
                return dt.datetime.fromtimestamp(int(text), tz=dt.timezone.utc)
    if upper.startswith("DATE"):
        if isinstance(val, dt.datetime):
            return val.date()
        if isinstance(val, dt.date):
            return val
        if isinstance(val, int) and not isinstance(val, bool):
            return dt.date(1970, 1, 1) + dt.timedelta(days=val)
        if isinstance(val, str):
            text = val.strip()
            if len(text) >= 10:
                try:
                    return dt.date.fromisoformat(text[:10])
                except ValueError:
                    pass
            return dt.date(1970, 1, 1) + dt.timedelta(days=int(text))
    if "INT" in upper:
        if isinstance(val, bool):
            return int(val)
        return int(val)
    if "DOUBLE" in upper or "FLOAT" in upper:
        return float(val)
    if "BOOL" in upper:
        return bool(val)
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="replace")
    return str(val)


def convert_rows_to_arrow(
    rows: Sequence[Sequence[Any]],
    columns: Sequence[str],
    schema_types: Mapping[str, str] | None = None,
) -> Any:
    """Convert ``fetchall()`` rows to a PyArrow Table using explicit manifest/schema types.

    ``treedb.dev v0.1.24`` omits ``RowsColumnTypeDatabaseTypeName``, so types are
    cast explicitly rather than inferred dynamically.
    """
    import pyarrow as pa  # type: ignore

    type_map = dict(_CLICKBENCH_SQL_TYPES)
    if schema_types:
        type_map.update(schema_types)

    arrays: list[Any] = []
    fields: list[Any] = []
    for col_idx, col_name in enumerate(columns):
        sql_type = type_map.get(col_name, "TEXT")
        pa_type = _sql_type_to_pyarrow(pa, sql_type)
        coerced = [
            _coerce_value_for_sql_type(row[col_idx], sql_type) if col_idx < len(row) else None
            for row in rows
        ]
        arrays.append(pa.array(coerced, type=pa_type))
        fields.append(pa.field(col_name, pa_type))
    return pa.Table.from_arrays(arrays, schema=pa.schema(fields))


def _is_unsupported_error(exc: Exception) -> bool:
    if isinstance(exc, (AttributeError, NotImplementedError)):
        return True
    msg = str(exc).lower()
    return any(
        token in msg
        for token in (
            "unsupported",
            "not supported",
            "kv-only",
            "require a writable",
            "read_only=true",
            "read-only",
        )
    )


def _convert_columns_batch_to_arrow(
    batch: Mapping[str, Any],
    fallback_columns: Sequence[str],
    schema_types: Mapping[str, str] | None = None,
) -> tuple[Any, list[str], str]:
    """Convert a ``treedb.execute_columns()`` dict payload to a PyArrow Table.

    Returns ``(table, column_names, schema_cast_source)``.
    """
    import pyarrow as pa  # type: ignore

    num_rows = int(batch.get("num_rows", 0))
    raw_cols = list(batch.get("columns") or [])
    type_map = dict(_CLICKBENCH_SQL_TYPES)
    if schema_types:
        type_map.update(schema_types)

    arrays: list[Any] = []
    fields: list[Any] = []
    col_names: list[str] = []
    all_native_types = bool(raw_cols)

    for idx, col in enumerate(raw_cols):
        name = str(col.get("name") or (fallback_columns[idx] if idx < len(fallback_columns) else f"col_{idx}"))
        col_names.append(name)
        native_type = str(col.get("type") or "").strip()
        if not native_type:
            all_native_types = False
        sql_type = native_type or type_map.get(name, "")
        kind = str(col.get("kind") or "mixed")
        null_bitmap = col.get("null_bitmap")
        validity_buf = pa.py_buffer(null_bitmap) if null_bitmap is not None else None

        if kind == "int64":
            arr = pa.Array.from_buffers(
                pa.int64(),
                num_rows,
                [validity_buf, pa.py_buffer(col.get("data") or b"")],
            )
            pa_type = pa.int64()
        elif kind == "float64":
            arr = pa.Array.from_buffers(
                pa.float64(),
                num_rows,
                [validity_buf, pa.py_buffer(col.get("data") or b"")],
            )
            pa_type = pa.float64()
        elif kind == "bool":
            arr = pa.Array.from_buffers(
                pa.bool_(),
                num_rows,
                [validity_buf, pa.py_buffer(col.get("data") or b"")],
            )
            pa_type = pa.bool_()
        elif kind == "utf8":
            arr = pa.Array.from_buffers(
                pa.string(),
                num_rows,
                [
                    validity_buf,
                    pa.py_buffer(col.get("offsets") or b""),
                    pa.py_buffer(col.get("data") or b""),
                ],
            )
            pa_type = pa.string()
        elif kind == "bytes":
            arr = pa.Array.from_buffers(
                pa.binary(),
                num_rows,
                [
                    validity_buf,
                    pa.py_buffer(col.get("offsets") or b""),
                    pa.py_buffer(col.get("data") or b""),
                ],
            )
            pa_type = pa.binary()
        else:
            pa_type = _sql_type_to_pyarrow(pa, sql_type or "TEXT")
            values = [
                _coerce_value_for_sql_type(v, sql_type or "TEXT")
                for v in (col.get("values") or [])
            ]
            arr = pa.array(values, type=pa_type)

        if sql_type and kind != "mixed":
            target_type = _sql_type_to_pyarrow(pa, sql_type)
            if target_type != pa_type:
                if pa.types.is_timestamp(target_type) or pa.types.is_date(target_type):
                    if pa.types.is_integer(pa_type) and pa.types.is_date(target_type):
                        arr = arr.cast(pa.int32()).cast(target_type)
                    elif pa.types.is_integer(pa_type) and pa.types.is_timestamp(target_type):
                        arr = arr.cast(pa.timestamp("s", tz="UTC"))
                    else:
                        values = [_coerce_value_for_sql_type(v, sql_type) for v in arr.to_pylist()]
                        arr = pa.array(values, type=target_type)
                else:
                    arr = arr.cast(target_type)
                pa_type = target_type

        arrays.append(arr)
        fields.append(pa.field(name, pa_type))

    cast_source = "database_type_name" if all_native_types else "manifest_explicit"
    return pa.Table.from_arrays(arrays, schema=pa.schema(fields)), col_names, cast_source


class TreeDBAdapter(EmbeddedAdapter):
    """Embedded Python adapter for ``treedb-embedded``."""

    engine_id = "treedb"

    def __init__(
        self,
        *,
        sizing: str = DEFAULT_SIZING,
        profile: str = DEFAULT_PROFILE,
        copy_from_roots: Sequence[Path | str] | None = None,
        workers: int | None = None,
        compact_compression: str = "auto",
        compact_auto_profile: str = "balanced",
        treedb_module: Any | None = None,
    ) -> None:
        self._treedb_override = treedb_module
        self.sizing = sizing
        self.profile, self.schema_durability_mode = normalize_durability_mode(profile)
        self._copy_from_roots = [str(Path(r).resolve()) for r in copy_from_roots] if copy_from_roots else None
        self.workers = workers if workers is not None else max(1, os.cpu_count() or 1)
        self.compact_compression = compact_compression
        self.compact_auto_profile = compact_auto_profile

        self._db: Any | None = None
        self._work_dir: Path | None = None
        self._active_copy_roots: list[str] = list(self._copy_from_roots) if self._copy_from_roots else []
        self._active_sizing: str | None = None
        self._active_profile: str | None = None
        self._active_schema_durability_mode: str | None = None
        self.reopen_mode: str = REOPEN_MODE_WRITABLE_V1
        self.last_compact_stats: dict[str, Any] | None = None
        self.last_compact_storage_result: str | None = None
        self.last_ddl_canonical_105: bool | None = None
        self.caveats: list[str] = []

    def _module(self) -> Any:
        if self._treedb_override is not None:
            return self._treedb_override
        return _require_treedb()

    def engine_version(self) -> str:
        mod = self._module()
        if hasattr(mod, "engine_version"):
            return str(mod.engine_version())
        return str(getattr(mod, "__version__", "unknown"))

    def _open_db(
        self,
        work_dir: Path,
        *,
        copy_roots: Sequence[str],
        sizing: str | None = None,
        profile: str | None = None,
        read_only: bool = False,
    ) -> Any:
        mod = self._module()
        effective_roots = [str(Path(r).resolve()) for r in copy_roots]
        if not effective_roots:
            effective_roots = [str(work_dir.resolve())]
        effective_sizing = sizing or self.sizing
        effective_profile, effective_schema_mode = normalize_durability_mode(profile or self.profile)
        self._active_copy_roots = effective_roots
        db = mod.open(
            str(work_dir),
            profile=effective_profile,
            sizing=effective_sizing,
            read_only=read_only,
            allow_copy_from_file=True,
            copy_from_roots=effective_roots,
        )
        self._active_sizing = effective_sizing
        self._active_profile = effective_profile
        self._active_schema_durability_mode = effective_schema_mode
        return db

    def load(
        self,
        parquet_path: Path,
        work_dir: Path,
        *,
        durability_mode: str = "command_wal_durable",
        workers: int | None = None,
    ) -> float:
        """Create ``hits`` as ``ENGINE = column`` and load ``parquet_path`` via ``COPY``."""
        pq_path = Path(parquet_path).resolve()
        db_dir = Path(work_dir)
        db_dir.mkdir(parents=True, exist_ok=True)
        self.profile, self.schema_durability_mode = normalize_durability_mode(durability_mode)
        self.close()

        copy_roots = list(self._copy_from_roots) if self._copy_from_roots else [str(pq_path.parent)]
        if str(pq_path.parent) not in copy_roots:
            copy_roots.append(str(pq_path.parent))

        effective_workers = workers if workers is not None else self.workers
        ddl, is_canonical = build_hits_ddl_for_parquet(pq_path, omit_primary_key_index=True)
        self.last_ddl_canonical_105 = is_canonical
        if not is_canonical:
            self.caveats.append(
                "Adapted hits DDL column list to match non-105-column Parquet fixture"
            )

        self._work_dir = db_dir
        self._db = self._open_db(db_dir, copy_roots=copy_roots)

        t0 = time.perf_counter()
        self._db.execute(ddl)
        copy_sql = (
            f"COPY hits FROM '{_quote_sql_path(pq_path)}' "
            f"WITH (FORMAT parquet, WORKERS {int(effective_workers)})"
        )
        self._db.execute(copy_sql)
        if hasattr(self._db, "checkpoint"):
            self._db.checkpoint()
        return time.perf_counter() - t0

    def compact(self) -> float:
        """Run Stage 2 global sort-merged column compaction + asset GC + storage compaction."""
        if self._db is None:
            raise RuntimeError("Database is not open; call load() or reopen() before compact()")

        t0 = time.perf_counter()
        with self._db.collection("hits") as col:
            stats = col.compact_column_store(
                merge_insert_only_parts=True,
                global_sort_merge=True,
                typed_column_compression=self.compact_compression,
                auto_codec_profile=self.compact_auto_profile,
                run_asset_gc=True,
            )
        gc_error = str((stats or {}).get("asset_gc_error") or "").strip()
        if gc_error:
            raise RuntimeError(f"Column store asset GC failed: {gc_error}")
        self.last_compact_stats = dict(stats) if stats is not None else {}

        storage_res = self._db.compact_storage()
        self.last_compact_storage_result = str(storage_res) if storage_res is not None else ""
        if hasattr(self._db, "checkpoint"):
            self._db.checkpoint()
        return time.perf_counter() - t0

    def reopen(self, work_dir: Path, *, read_only: bool = False) -> float:
        """Close and reopen ``work_dir``.

        Defaults to writable reopen (``writable_v1``) so mutating stages
        (Stages 2, 4A, 4B) always receive a writable handle. Read-only stages
        (Stages 3A, 3B) opt in via ``read_only=True``, preferring
        ``read_only_v1`` and falling back gracefully to ``writable_v1`` on
        older wheels where ``read_only=True`` is KV-only.
        """
        db_dir = Path(work_dir)
        copy_roots = self._active_copy_roots or (
            list(self._copy_from_roots) if self._copy_from_roots else [str(db_dir.resolve())]
        )
        self.close()
        self._work_dir = db_dir

        t0 = time.perf_counter()
        if read_only:
            ro_db: Any | None = None
            fallback_reason: str | None = None
            try:
                ro_db = self._open_db(db_dir, copy_roots=copy_roots, read_only=True)
                # On older TDB_CABI_V1 wheels, open(read_only=True) succeeds for KV
                # and rejects SQL/collections on first call.
                ro_db.execute("SELECT 1")
                self._db = ro_db
                self.reopen_mode = REOPEN_MODE_READ_ONLY_V1
                return time.perf_counter() - t0
            except Exception as exc:
                if not _is_unsupported_error(exc):
                    if ro_db is not None:
                        try:
                            ro_db.close()
                        except Exception:
                            pass
                    raise
                fallback_reason = str(exc)
                if ro_db is not None:
                    try:
                        ro_db.close()
                    except Exception:
                        pass

            self._db = self._open_db(db_dir, copy_roots=copy_roots, read_only=False)
            self.reopen_mode = REOPEN_MODE_WRITABLE_V1
            if fallback_reason:
                note = f"reopen_mode={REOPEN_MODE_WRITABLE_V1}: fallback from read_only=True ({fallback_reason})"
                if note not in self.caveats:
                    self.caveats.append(note)
            return time.perf_counter() - t0

        self._db = self._open_db(db_dir, copy_roots=copy_roots, read_only=False)
        self.reopen_mode = REOPEN_MODE_WRITABLE_V1
        return time.perf_counter() - t0

    def disk_usage(self, work_dir: Path | None = None) -> DirSize:
        """Return total and WAL-excluded bytes under ``work_dir`` using TreeDB rules."""
        target = Path(work_dir) if work_dir is not None else self._work_dir
        if target is None:
            raise ValueError("work_dir must be provided when database has not been opened")
        return dir_size_bytes(target, engine="treedb")

    def run_query(self, query_id: str, sql: str) -> tuple[list[tuple[Any, ...]], list[str] | None]:
        """Execute a SQL query and return ``(rows, column_names)``."""
        if self._db is None:
            raise RuntimeError(f"Database is not open; cannot execute {query_id}")
        res = self._db.execute(sql)
        raw_cols = getattr(res, "columns", None)
        col_names = [c[0] for c in raw_cols] if raw_cols else None
        rows = list(res.fetchall())
        return rows, col_names

    def run_stage_3b(
        self,
        columns: Sequence[str],
        *,
        row_limit: int | None = None,
    ) -> Mapping[str, Any]:
        """Run Stage 3B projected extract.

        Prefers A12's zero-copy Arrow stream (``pyarrow.table(db.execute_arrow(...))``),
        falling back cleanly to ``execute_columns()`` and then legacy ``fetchall()``
        on older wheels. Uses native ``DatabaseTypeName()`` types when populated.
        """
        if self._db is None:
            raise RuntimeError("Database is not open; cannot run Stage 3B")
        col_list = ", ".join(columns)
        sql = f"SELECT {col_list} FROM hits"
        if row_limit is not None:
            sql += f" LIMIT {int(row_limit)}"

        try:
            import pyarrow as _pa  # type: ignore
        except ImportError:
            _pa = None
        arrow_available = _pa is not None

        # 1. Preferred path: zero-copy Arrow C stream (A12).
        if arrow_available and hasattr(self._db, "execute_arrow"):
            t0 = time.perf_counter()
            try:
                stream_obj = self._db.execute_arrow(sql)
                table = _pa.table(stream_obj)
                extract_seconds = time.perf_counter() - t0
                return {
                    "status": "ok",
                    "columns": list(table.column_names),
                    "row_count": int(table.num_rows),
                    "row_limit": row_limit,
                    "extract_seconds": extract_seconds,
                    "fetchall_seconds": None,
                    "arrow_convert_seconds": 0.0,
                    "pyarrow_available": True,
                    "arrow_nbytes": int(table.nbytes),
                    "extract_format": "arrow_c_stream",
                    "schema_cast_source": "arrow_c_stream",
                }
            except Exception as exc:
                if not _is_unsupported_error(exc):
                    raise
                note = f"Stage 3B execute_arrow fallback: {exc}"
                if note not in self.caveats:
                    self.caveats.append(note)

        # 2. Secondary fallback: binary execute_columns() batch.
        if arrow_available and hasattr(self._db, "execute_columns"):
            t0 = time.perf_counter()
            try:
                col_batch = self._db.execute_columns(sql)
                table, out_cols, cast_source = _convert_columns_batch_to_arrow(col_batch, columns)
                extract_seconds = time.perf_counter() - t0
                return {
                    "status": "ok",
                    "columns": out_cols,
                    "row_count": int(table.num_rows),
                    "row_limit": row_limit,
                    "extract_seconds": extract_seconds,
                    "fetchall_seconds": None,
                    "arrow_convert_seconds": 0.0,
                    "pyarrow_available": True,
                    "arrow_nbytes": int(table.nbytes),
                    "extract_format": "execute_columns",
                    "schema_cast_source": cast_source,
                }
            except Exception as exc:
                if not _is_unsupported_error(exc):
                    raise
                note = f"Stage 3B execute_columns fallback: {exc}"
                if note not in self.caveats:
                    self.caveats.append(note)

        # 3. Legacy fallback: fetchall() with native DatabaseTypeName() when populated.
        t0 = time.perf_counter()
        res = self._db.execute(sql)
        rows = list(res.fetchall())
        fetchall_seconds = time.perf_counter() - t0

        raw_cols = getattr(res, "columns", None)
        out_cols = [c[0] for c in raw_cols] if raw_cols and len(raw_cols) == len(columns) else list(columns)

        native_types: dict[str, str] = {}
        if raw_cols:
            for col in raw_cols:
                if isinstance(col, (tuple, list)) and len(col) >= 2:
                    cname, ctype = str(col[0]), str(col[1] or "").strip()
                    if ctype:
                        native_types[cname] = ctype
        has_all_native_types = bool(out_cols) and all(c in native_types for c in out_cols)
        schema_cast_source = "database_type_name" if has_all_native_types else "manifest_explicit"

        arrow_seconds: float | None = None
        arrow_nbytes: int | None = None
        if _pa is not None:
            t_arrow = time.perf_counter()
            table = convert_rows_to_arrow(rows, out_cols, schema_types=native_types or None)
            arrow_seconds = time.perf_counter() - t_arrow
            arrow_nbytes = int(table.nbytes)

        extract_seconds = time.perf_counter() - t0
        return {
            "status": "ok",
            "columns": out_cols,
            "row_count": len(rows),
            "row_limit": row_limit,
            "extract_seconds": extract_seconds,
            "fetchall_seconds": fetchall_seconds,
            "arrow_convert_seconds": arrow_seconds,
            "pyarrow_available": arrow_available,
            "arrow_nbytes": arrow_nbytes,
            "extract_format": "fetchall",
            "schema_cast_source": schema_cast_source,
        }

    def run_stage_4b(
        self,
        *,
        num_lookups: int = STAGE_4B_DEFAULT_LOOKUPS,
        num_inserts: int = STAGE_4B_DEFAULT_INSERTS,
        seed: int = STAGE_4B_DEFAULT_SEED,
        work_dir: Path | None = None,
        existing_rows: Sequence[Mapping[str, Any]] | None = None,
        durability_mode: str | None = None,
    ) -> Mapping[str, Any]:
        """Run Stage 4B mixed workload on ``hits_oltp`` (``ENGINE = row``).

        Uses ``sizing="columnar"`` when opening a new handle so the row-engine
        table shares the same backend preset as columnar stages without
        switching profiles. When reusing an already-open handle, defaults to
        its active profile, rejects explicit ``durability_mode`` mismatches
        before writing, and reports the handle's actual effective sizing.
        All statements execute in autocommit mode (no standalone
        ``BEGIN``/``COMMIT``/``ROLLBACK`` on C ABI SQL).
        """
        if self._db is None:
            if work_dir is None:
                raise RuntimeError("Database is not open; call load(), reopen(), or pass work_dir")
            effective_mode = durability_mode if durability_mode is not None else "command_wal_durable"
            profile, schema_mode = normalize_durability_mode(effective_mode)
            db_dir = Path(work_dir)
            db_dir.mkdir(parents=True, exist_ok=True)
            self._work_dir = db_dir
            self.profile = profile
            self.schema_durability_mode = schema_mode
            self._db = self._open_db(
                db_dir,
                copy_roots=[str(db_dir.resolve())],
                sizing=STAGE_4B_SIZING_CHOICE,
                profile=profile,
            )
            effective_sizing = self._active_sizing or STAGE_4B_SIZING_CHOICE
        else:
            if work_dir is not None and self._work_dir is not None:
                req_dir = Path(work_dir).resolve()
                active_dir = self._work_dir.resolve()
                if req_dir != active_dir:
                    raise ValueError(
                        f"Stage 4B work_dir {str(req_dir)!r} does not match open handle "
                        f"work_dir {str(active_dir)!r}; close() and reopen with the requested directory"
                    )
            profile = self._active_profile or self.profile
            schema_mode = self._active_schema_durability_mode or self.schema_durability_mode
            effective_sizing = self._active_sizing or self.sizing
            if durability_mode is not None:
                req_profile, req_schema_mode = normalize_durability_mode(durability_mode)
                if req_profile != profile:
                    raise ValueError(
                        f"Stage 4B durability_mode {durability_mode!r} "
                        f"(profile={req_profile!r}, schema_mode={req_schema_mode!r}) "
                        f"does not match open handle profile={profile!r} "
                        f"(schema_mode={schema_mode!r}); close() and reopen with the requested profile"
                    )

        self._db.execute(STAGE_4B_DDL_TREEDB)
        secondary_index_created = False
        secondary_index_caveat: str | None = None
        try:
            self._db.execute(STAGE_4B_INDEX_DDL)
            secondary_index_created = True
        except Exception as exc:
            msg = str(exc)
            if "command_wal_v2" in msg or "collection catalog index mutation" in msg:
                secondary_index_caveat = (
                    "Secondary index idx_hits_oltp_user_id skipped under command_wal_v2: "
                    f"{msg}"
                )
                self.caveats.append(secondary_index_caveat)
            else:
                raise

        seed_rows: list[Mapping[str, Any]]
        if existing_rows is not None:
            seed_rows = list(existing_rows)
        else:
            count = max(1, min(num_lookups, 1000))
            seed_rows = [
                {
                    "_id": f"oltp-seed-{i:06d}",
                    "user_id": 1_000_000 + i,
                    "counter_id": 62 if i % 2 == 0 else 101,
                    "event_date": f"2013-07-{1 + (i % 31):02d}",
                    "url": f"https://example.com/seed/{i}",
                    "search_phrase": f"seed phrase {i % 25}",
                }
                for i in range(count)
            ]

        # Clear any generated insert rows from prior runs outside the timed section
        # so repeated Stage 4B invocations measure fresh inserts.
        self._db.execute(
            f"DELETE FROM {STAGE_4B_TABLE_NAME} WHERE _id LIKE 'oltp-insert-%'"
        )
        delete_by_id_sql = f"DELETE FROM {STAGE_4B_TABLE_NAME} WHERE _id = $1"
        insert_sql = (
            f"INSERT INTO {STAGE_4B_TABLE_NAME} "
            "(_id, user_id, counter_id, event_date, url, search_phrase) "
            "VALUES ($1, $2, $3, $4, $5, $6)"
        )
        existing_ids: list[str] = []
        for row in seed_rows:
            doc_id = str(row["_id"])
            existing_ids.append(doc_id)
            self._db.execute(delete_by_id_sql, [doc_id])
            self._db.execute(
                insert_sql,
                [
                    doc_id,
                    int(row["user_id"]),
                    int(row["counter_id"]),
                    str(row["event_date"]),
                    str(row["url"]),
                    str(row["search_phrase"]),
                ],
            )
        if hasattr(self._db, "checkpoint"):
            self._db.checkpoint()

        workload = build_stage_4b_workload(
            existing_ids,
            num_lookups=num_lookups,
            num_inserts=num_inserts,
            seed=seed,
        )

        lookup_sql = (
            f"SELECT _id, user_id, counter_id, event_date, url, search_phrase "
            f"FROM {STAGE_4B_TABLE_NAME} WHERE _id = $1"
        )
        lookup_hits = 0
        t_lookup = time.perf_counter()
        for doc_id in workload.lookup_ids:
            res = self._db.execute(lookup_sql, [doc_id])
            if res.fetchone() is not None:
                lookup_hits += 1
        oltp_lookup_seconds = time.perf_counter() - t_lookup

        t_insert = time.perf_counter()
        for row in workload.insert_rows:
            self._db.execute(
                insert_sql,
                [
                    str(row["_id"]),
                    int(row["user_id"]),
                    int(row["counter_id"]),
                    str(row["event_date"]),
                    str(row["url"]),
                    str(row["search_phrase"]),
                ],
            )
        if hasattr(self._db, "checkpoint"):
            self._db.checkpoint()
        oltp_insert_seconds = time.perf_counter() - t_insert

        return {
            "status": "ok",
            "table_name": STAGE_4B_TABLE_NAME,
            "sizing": effective_sizing,
            "durability_mode": schema_mode,
            "profile": profile,
            "transaction_mode": "autocommit_cabi_v1",
            "secondary_index_created": secondary_index_created,
            "secondary_index_caveat": secondary_index_caveat,
            "num_lookups": len(workload.lookup_ids),
            "lookup_hits": lookup_hits,
            "num_inserts": len(workload.insert_rows),
            "oltp_lookup_seconds": oltp_lookup_seconds,
            "oltp_insert_seconds": oltp_insert_seconds,
        }

    def close(self) -> None:
        """Close the open TreeDB database handle if present."""
        if self._db is not None:
            try:
                self._db.close()
            finally:
                self._db = None
                self._active_sizing = None
                self._active_profile = None
                self._active_schema_durability_mode = None
