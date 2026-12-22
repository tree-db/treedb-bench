"""Dataset manifest loading, atomic download/slicing, SHA-256 checks, and synthetic fixture."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import random
import sys
import tempfile
import urllib.request
from pathlib import Path
from typing import Any

DATA_DIR_ENV = "TREEDB_BENCH_DATA_DIR"
_LOCAL_MANIFEST_PATH = Path(__file__).resolve().parent / "manifest.json"
_INSTALLED_MANIFEST_PATH = Path(sys.prefix) / "share" / "treedb_python_embedded_bench" / "manifest.json"
MANIFEST_PATH = _LOCAL_MANIFEST_PATH if _LOCAL_MANIFEST_PATH.exists() else _INSTALLED_MANIFEST_PATH
DEFAULT_SYNTHETIC_ROWS = 1000
DEFAULT_SYNTHETIC_SEED = 20261222
_HASH_CHUNK_BYTES = 1024 * 1024


def load_manifest(path: Path | str | None = None) -> dict[str, Any]:
    """Load the frozen python_embedded manifest.json."""
    target = Path(path) if path is not None else MANIFEST_PATH
    with target.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def resolve_data_dir(explicit: Path | str | None = None) -> Path:
    """Resolve the dataset cache directory from explicit path or TREEDB_BENCH_DATA_DIR."""
    if explicit is not None:
        return Path(explicit)
    env_val = os.environ.get(DATA_DIR_ENV)
    if env_val:
        return Path(env_val)
    raise EnvironmentError(
        f"{DATA_DIR_ENV} is not set and no explicit data directory was provided"
    )


def sha256_file(path: Path | str) -> str:
    """Compute lowercase SHA-256 hex digest of a file."""
    h = hashlib.sha256()
    with Path(path).open("rb") as fh:
        while True:
            chunk = fh.read(_HASH_CHUNK_BYTES)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def verify_sha256(path: Path | str, expected_sha256: str) -> str:
    """Verify a file's SHA-256 digest matches expected_sha256 (case-insensitive)."""
    actual = sha256_file(path)
    expected = expected_sha256.strip().lower()
    if actual != expected:
        raise ValueError(
            f"SHA-256 mismatch for {path}: expected {expected}, got {actual}"
        )
    return actual


def _atomic_temp_path(dest_path: Path) -> Path:
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{dest_path.name}.",
        suffix=".tmp",
        dir=str(dest_path.parent),
    )
    os.close(fd)
    return Path(tmp_name)


def atomic_download(
    url: str,
    dest_path: Path | str,
    *,
    expected_sha256: str | None = None,
    timeout: int = 300,
) -> Path:
    """Atomically download a URL to dest_path and optionally verify SHA-256."""
    dest = Path(dest_path)
    tmp_path = _atomic_temp_path(dest)
    h = hashlib.sha256()
    bytes_written = 0
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "treedb-bench/0.1"})
        with urllib.request.urlopen(req, timeout=timeout) as resp, tmp_path.open("wb") as out:
            content_length_raw = resp.headers.get("Content-Length") if hasattr(resp, "headers") else None
            expected_length: int | None = None
            if content_length_raw is not None:
                try:
                    parsed_len = int(content_length_raw.strip())
                    if parsed_len >= 0:
                        expected_length = parsed_len
                except ValueError:
                    expected_length = None
            while True:
                chunk = resp.read(_HASH_CHUNK_BYTES)
                if not chunk:
                    break
                h.update(chunk)
                out.write(chunk)
                bytes_written += len(chunk)
            out.flush()
            os.fsync(out.fileno())
        if expected_length is not None and bytes_written != expected_length:
            raise ValueError(
                f"Incomplete download for {url}: expected {expected_length} bytes (Content-Length), got {bytes_written}"
            )
        if expected_sha256 is not None:
            actual = h.hexdigest()
            expected = expected_sha256.strip().lower()
            if actual != expected:
                raise ValueError(
                    f"SHA-256 mismatch downloading {url}: expected {expected}, got {actual}"
                )
        os.replace(tmp_path, dest)
    finally:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
    return dest


def _require_pyarrow():
    try:
        import pyarrow as pa  # type: ignore
        import pyarrow.parquet as pq  # type: ignore
    except ImportError as exc:
        raise ImportError(
            "pyarrow is required for Parquet fixture generation and slicing; "
            "install with `pip install '.[arrow]'` or `pip install '.[dev]'`"
        ) from exc
    return pa, pq


def build_prefix_slice(
    source_parquet: Path | str,
    dest_parquet: Path | str,
    max_rows: int,
    *,
    batch_size: int = 65536,
    expected_sha256: str | None = None,
) -> Path:
    """Deterministically slice the first max_rows rows of a Parquet file atomically."""
    if max_rows <= 0:
        raise ValueError(f"max_rows must be positive, got {max_rows}")
    _, pq = _require_pyarrow()

    src = Path(source_parquet)
    dest = Path(dest_parquet)
    tmp_path = _atomic_temp_path(dest)
    writer = None
    remaining = max_rows

    try:
        pf = pq.ParquetFile(src)
        for batch in pf.iter_batches(batch_size=min(batch_size, max_rows)):
            if remaining <= 0:
                break
            if batch.num_rows > remaining:
                batch = batch.slice(0, remaining)
            if writer is None:
                writer = pq.ParquetWriter(tmp_path, batch.schema)
            writer.write_batch(batch)
            remaining -= batch.num_rows
        if writer is None:
            raise ValueError(f"Source Parquet file {src} contains 0 rows")
        if remaining > 0:
            raise ValueError(
                f"Source Parquet file {src} contains fewer than requested {max_rows} rows "
                f"(short by {remaining} rows)"
            )
        writer.close()
        writer = None

        if expected_sha256 is not None:
            verify_sha256(tmp_path, expected_sha256)
        os.replace(tmp_path, dest)
    finally:
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
    return dest


def generate_synthetic_dataset(
    dest_path: Path | str,
    *,
    num_rows: int = DEFAULT_SYNTHETIC_ROWS,
    seed: int = DEFAULT_SYNTHETIC_SEED,
) -> Path:
    """Generate a deterministic ClickBench-shaped Parquet fixture for local tests.

    Guarantees non-empty results for CounterID = 62 and July 2013 predicates
    (including 2013-07-14..2013-07-15), AdvEngineID <> 0, URL LIKE '%google%',
    Title LIKE '%Google%' AND URL NOT LIKE '%.google.%', UserID lookup,
    RefererHash/URLHash filters, and Stage 3B/4B columns.
    """
    if num_rows <= 0:
        raise ValueError(f"num_rows must be positive, got {num_rows}")
    pa, pq = _require_pyarrow()

    rng = random.Random(seed)
    base_date = dt.date(2013, 7, 1)
    mobile_models = ["iPhone", "Galaxy S4", "Nexus 4", "Lumia 920", ""]
    search_phrases = [
        "treedb benchmark",
        "clickbench parquet",
        "google search tips",
        "embedded sql engine",
        "",
    ]
    sample_urls = [
        "https://www.google.com/search?q=treedb",
        "https://news.example.com/google-update",
        "https://example.org/docs/clickbench",
        "https://shop.example.net/item/42",
        "https://docs.treedb.dev/architecture",
    ]
    sample_titles = [
        "Google Search Tips",
        "TreeDB Embedded Benchmark",
        "ClickBench Hits Overview",
        "Google News Digest",
        "Fast Storage Engine",
    ]
    sample_referers = [
        "https://www.google.com/url?q=1",
        "https://www.example.com/landing",
        "http://blog.example.org/post/7",
        "",
    ]
    regions = [1, 2, 3, 213, 225, 1000]

    cols: dict[str, list[Any]] = {
        "WatchID": [],
        "JavaEnable": [],
        "Title": [],
        "GoodEvent": [],
        "EventTime": [],
        "EventDate": [],
        "CounterID": [],
        "ClientIP": [],
        "RegionID": [],
        "UserID": [],
        "CounterClass": [],
        "OS": [],
        "UserAgent": [],
        "URL": [],
        "Referer": [],
        "IsRefresh": [],
        "RefererCategoryID": [],
        "RefererRegionID": [],
        "URLCategoryID": [],
        "URLRegionID": [],
        "ResolutionWidth": [],
        "ResolutionHeight": [],
        "ResolutionDepth": [],
        "FlashMajor": [],
        "FlashMinor": [],
        "FlashMinor2": [],
        "NetMajor": [],
        "NetMinor": [],
        "UserAgentMajor": [],
        "UserAgentMinor": [],
        "CookieEnable": [],
        "JavascriptEnable": [],
        "IsMobile": [],
        "MobilePhone": [],
        "MobilePhoneModel": [],
        "Params": [],
        "IPNetworkID": [],
        "TraficSourceID": [],
        "SearchEngineID": [],
        "SearchPhrase": [],
        "AdvEngineID": [],
        "IsArtifical": [],
        "WindowClientWidth": [],
        "WindowClientHeight": [],
        "ClientTimeZone": [],
        "ClientEventTime": [],
        "SilverlightVersion1": [],
        "SilverlightVersion2": [],
        "SilverlightVersion3": [],
        "SilverlightVersion4": [],
        "PageCharset": [],
        "CodeVersion": [],
        "IsLink": [],
        "IsDownload": [],
        "IsNotBounce": [],
        "FUniqID": [],
        "OriginalURL": [],
        "HID": [],
        "IsOldCounter": [],
        "IsEvent": [],
        "IsParameter": [],
        "DontCountHits": [],
        "WithHash": [],
        "HitColor": [],
        "LocalEventTime": [],
        "Age": [],
        "Sex": [],
        "Income": [],
        "Interests": [],
        "Robotness": [],
        "RemoteIP": [],
        "WindowName": [],
        "OpenerName": [],
        "HistoryLength": [],
        "BrowserLanguage": [],
        "BrowserCountry": [],
        "SocialNetwork": [],
        "SocialAction": [],
        "HTTPError": [],
        "SendTiming": [],
        "DNSTiming": [],
        "ConnectTiming": [],
        "ResponseTiming": [],
        "FetchTiming": [],
        "SocialSourceNetworkID": [],
        "SocialSourcePage": [],
        "ParamPrice": [],
        "ParamOrderID": [],
        "ParamCurrency": [],
        "ParamCurrencyID": [],
        "OpenstatServiceName": [],
        "OpenstatCampaignID": [],
        "OpenstatAdID": [],
        "OpenstatSourceID": [],
        "UTMSource": [],
        "UTMMedium": [],
        "UTMCampaign": [],
        "UTMContent": [],
        "UTMTerm": [],
        "FromTag": [],
        "HasGCLID": [],
        "RefererHash": [],
        "URLHash": [],
        "CLID": [],
    }

    for i in range(num_rows):
        is_july_62 = i < max(1, num_rows // 2)
        if is_july_62:
            counter_id = 62
            day_offset = 13 + (i % 2) if i % 4 == 0 else (i % 31)
            event_date = base_date + dt.timedelta(days=day_offset)
            dont_count = 0
            is_refresh = 0
        else:
            counter_id = 100 + (i % 25)
            event_date = base_date + dt.timedelta(days=(i % 31))
            dont_count = 1 if i % 10 == 0 else 0
            is_refresh = 1 if i % 9 == 0 else 0

        event_dt = dt.datetime(
            event_date.year,
            event_date.month,
            event_date.day,
            (i // 60) % 24,
            i % 60,
            (i * 7) % 60,
            tzinfo=dt.timezone.utc,
        )
        epoch_sec = int(event_dt.timestamp())

        user_id = 435090932899640449 if i == 0 else (1_000_000 + (i % 150))
        url = sample_urls[i % len(sample_urls)]
        title = sample_titles[i % len(sample_titles)]
        referer = sample_referers[i % len(sample_referers)]
        phrase = search_phrases[i % len(search_phrases)]
        model = mobile_models[i % len(mobile_models)]
        trafic_src = -1 if i % 3 == 0 else (6 if i % 3 == 1 else 2)
        ref_hash = 3594120000172545465 if i % 5 == 0 else rng.randint(1, 10**12)
        url_hash = 2868770270353813622 if i % 5 == 0 else rng.randint(1, 10**12)

        cols["WatchID"].append(5_000_000_000 + i)
        cols["JavaEnable"].append(1)
        cols["Title"].append(title)
        cols["GoodEvent"].append(1)
        cols["EventTime"].append(dt.datetime.fromtimestamp(epoch_sec, tz=dt.timezone.utc))
        cols["EventDate"].append(event_date)
        cols["CounterID"].append(counter_id)
        cols["ClientIP"].append(10_000 + (i % 64))
        cols["RegionID"].append(regions[i % len(regions)])
        cols["UserID"].append(user_id)
        cols["CounterClass"].append(0)
        cols["OS"].append(i % 5)
        cols["UserAgent"].append(i % 10)
        cols["URL"].append(url)
        cols["Referer"].append(referer)
        cols["IsRefresh"].append(is_refresh)
        cols["RefererCategoryID"].append(0)
        cols["RefererRegionID"].append(0)
        cols["URLCategoryID"].append(0)
        cols["URLRegionID"].append(0)
        cols["ResolutionWidth"].append(1024 + (i % 5) * 200)
        cols["ResolutionHeight"].append(768 + (i % 4) * 100)
        cols["ResolutionDepth"].append(24)
        cols["FlashMajor"].append(11)
        cols["FlashMinor"].append(0)
        cols["FlashMinor2"].append("")
        cols["NetMajor"].append(0)
        cols["NetMinor"].append(0)
        cols["UserAgentMajor"].append(28)
        cols["UserAgentMinor"].append("0")
        cols["CookieEnable"].append(1)
        cols["JavascriptEnable"].append(1)
        cols["IsMobile"].append(1 if model else 0)
        cols["MobilePhone"].append(1 if model else 0)
        cols["MobilePhoneModel"].append(model)
        cols["Params"].append("")
        cols["IPNetworkID"].append(100 + (i % 20))
        cols["TraficSourceID"].append(trafic_src)
        cols["SearchEngineID"].append(i % 3)
        cols["SearchPhrase"].append(phrase)
        cols["AdvEngineID"].append(1 if i % 4 == 0 else 0)
        cols["IsArtifical"].append(0)
        cols["WindowClientWidth"].append(1000 + (i % 4) * 120)
        cols["WindowClientHeight"].append(700 + (i % 4) * 90)
        cols["ClientTimeZone"].append(0)
        cols["ClientEventTime"].append(epoch_sec)
        cols["SilverlightVersion1"].append(0)
        cols["SilverlightVersion2"].append(0)
        cols["SilverlightVersion3"].append(0)
        cols["SilverlightVersion4"].append(0)
        cols["PageCharset"].append("utf-8")
        cols["CodeVersion"].append(1)
        cols["IsLink"].append(1 if i % 3 == 0 else 0)
        cols["IsDownload"].append(0)
        cols["IsNotBounce"].append(1)
        cols["FUniqID"].append(7_000_000_000 + i)
        cols["OriginalURL"].append(url)
        cols["HID"].append(i)
        cols["IsOldCounter"].append(0)
        cols["IsEvent"].append(0)
        cols["IsParameter"].append(0)
        cols["DontCountHits"].append(dont_count)
        cols["WithHash"].append(0)
        cols["HitColor"].append("C")
        cols["LocalEventTime"].append(epoch_sec)
        cols["Age"].append(25 + (i % 30))
        cols["Sex"].append(i % 2)
        cols["Income"].append(1)
        cols["Interests"].append(0)
        cols["Robotness"].append(0)
        cols["RemoteIP"].append(20_000 + (i % 64))
        cols["WindowName"].append(0)
        cols["OpenerName"].append(0)
        cols["HistoryLength"].append(1 + (i % 5))
        cols["BrowserLanguage"].append("en")
        cols["BrowserCountry"].append("US")
        cols["SocialNetwork"].append("")
        cols["SocialAction"].append("")
        cols["HTTPError"].append(0)
        cols["SendTiming"].append(10)
        cols["DNSTiming"].append(5)
        cols["ConnectTiming"].append(15)
        cols["ResponseTiming"].append(40)
        cols["FetchTiming"].append(60)
        cols["SocialSourceNetworkID"].append(0)
        cols["SocialSourcePage"].append("")
        cols["ParamPrice"].append(0)
        cols["ParamOrderID"].append("")
        cols["ParamCurrency"].append("")
        cols["ParamCurrencyID"].append(0)
        cols["OpenstatServiceName"].append("")
        cols["OpenstatCampaignID"].append("")
        cols["OpenstatAdID"].append("")
        cols["OpenstatSourceID"].append("")
        cols["UTMSource"].append("")
        cols["UTMMedium"].append("")
        cols["UTMCampaign"].append("")
        cols["UTMContent"].append("")
        cols["UTMTerm"].append("")
        cols["FromTag"].append("")
        cols["HasGCLID"].append(0)
        cols["RefererHash"].append(ref_hash)
        cols["URLHash"].append(url_hash)
        cols["CLID"].append(0)

    schema = pa.schema(
        [
            ("WatchID", pa.int64()),
            ("JavaEnable", pa.int16()),
            ("Title", pa.string()),
            ("GoodEvent", pa.int16()),
            ("EventTime", pa.timestamp("s", tz="UTC")),
            ("EventDate", pa.date32()),
            ("CounterID", pa.int32()),
            ("ClientIP", pa.int32()),
            ("RegionID", pa.int32()),
            ("UserID", pa.int64()),
            ("CounterClass", pa.int16()),
            ("OS", pa.int16()),
            ("UserAgent", pa.int16()),
            ("URL", pa.string()),
            ("Referer", pa.string()),
            ("IsRefresh", pa.int16()),
            ("RefererCategoryID", pa.int16()),
            ("RefererRegionID", pa.int32()),
            ("URLCategoryID", pa.int16()),
            ("URLRegionID", pa.int32()),
            ("ResolutionWidth", pa.int16()),
            ("ResolutionHeight", pa.int16()),
            ("ResolutionDepth", pa.int16()),
            ("FlashMajor", pa.int16()),
            ("FlashMinor", pa.int16()),
            ("FlashMinor2", pa.string()),
            ("NetMajor", pa.int16()),
            ("NetMinor", pa.int16()),
            ("UserAgentMajor", pa.int16()),
            ("UserAgentMinor", pa.string()),
            ("CookieEnable", pa.int16()),
            ("JavascriptEnable", pa.int16()),
            ("IsMobile", pa.int16()),
            ("MobilePhone", pa.int16()),
            ("MobilePhoneModel", pa.string()),
            ("Params", pa.string()),
            ("IPNetworkID", pa.int32()),
            ("TraficSourceID", pa.int16()),
            ("SearchEngineID", pa.int16()),
            ("SearchPhrase", pa.string()),
            ("AdvEngineID", pa.int16()),
            ("IsArtifical", pa.int16()),
            ("WindowClientWidth", pa.int16()),
            ("WindowClientHeight", pa.int16()),
            ("ClientTimeZone", pa.int16()),
            ("ClientEventTime", pa.int64()),
            ("SilverlightVersion1", pa.int16()),
            ("SilverlightVersion2", pa.int16()),
            ("SilverlightVersion3", pa.int32()),
            ("SilverlightVersion4", pa.int16()),
            ("PageCharset", pa.string()),
            ("CodeVersion", pa.int32()),
            ("IsLink", pa.int16()),
            ("IsDownload", pa.int16()),
            ("IsNotBounce", pa.int16()),
            ("FUniqID", pa.int64()),
            ("OriginalURL", pa.string()),
            ("HID", pa.int32()),
            ("IsOldCounter", pa.int16()),
            ("IsEvent", pa.int16()),
            ("IsParameter", pa.int16()),
            ("DontCountHits", pa.int16()),
            ("WithHash", pa.int16()),
            ("HitColor", pa.string()),
            ("LocalEventTime", pa.int64()),
            ("Age", pa.int16()),
            ("Sex", pa.int16()),
            ("Income", pa.int16()),
            ("Interests", pa.int16()),
            ("Robotness", pa.int16()),
            ("RemoteIP", pa.int32()),
            ("WindowName", pa.int32()),
            ("OpenerName", pa.int32()),
            ("HistoryLength", pa.int16()),
            ("BrowserLanguage", pa.string()),
            ("BrowserCountry", pa.string()),
            ("SocialNetwork", pa.string()),
            ("SocialAction", pa.string()),
            ("HTTPError", pa.int16()),
            ("SendTiming", pa.int32()),
            ("DNSTiming", pa.int32()),
            ("ConnectTiming", pa.int32()),
            ("ResponseTiming", pa.int32()),
            ("FetchTiming", pa.int32()),
            ("SocialSourceNetworkID", pa.int16()),
            ("SocialSourcePage", pa.string()),
            ("ParamPrice", pa.int64()),
            ("ParamOrderID", pa.string()),
            ("ParamCurrency", pa.string()),
            ("ParamCurrencyID", pa.int16()),
            ("OpenstatServiceName", pa.string()),
            ("OpenstatCampaignID", pa.string()),
            ("OpenstatAdID", pa.string()),
            ("OpenstatSourceID", pa.string()),
            ("UTMSource", pa.string()),
            ("UTMMedium", pa.string()),
            ("UTMCampaign", pa.string()),
            ("UTMContent", pa.string()),
            ("UTMTerm", pa.string()),
            ("FromTag", pa.string()),
            ("HasGCLID", pa.int16()),
            ("RefererHash", pa.int64()),
            ("URLHash", pa.int64()),
            ("CLID", pa.int32()),
        ]
    )

    table = pa.table(cols, schema=schema)
    dest = Path(dest_path)
    tmp_path = _atomic_temp_path(dest)
    try:
        pq.write_table(
            table,
            tmp_path,
            compression="snappy",
            use_dictionary=True,
            write_statistics=True,
        )
        os.replace(tmp_path, dest)
    finally:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
    return dest
