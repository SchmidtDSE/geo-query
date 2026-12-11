"""Results of recent identical read-only queries (#618).

Every visitor to a report app sends the same opening SQL. Without this, each of
them waits the full query time. With it, the first visitor's result is kept for
QUERY_CACHE_TTL seconds and the others get it at once.

Where entries live. In S3, never in pod memory: under stateless HTTP and an
idle-routing proxy a repeated request rarely reaches the same replica. An entry
is one small parquet file,

    <TILE_BUCKET_BASE>/query-cache/<key>.parquet

holding the result text and when it was computed. The cache is on only for a
private tile bucket (TILE_BUCKET_PRIVATE=1, #594), since a result can be
computed from a caller's private sources. QUERY_CACHE_BASE overrides the place
(a local directory in tests). QUERY_CACHE_TTL=0 turns the cache off.

The key is a hash of:
- the SQL text and the arguments that change what it reads (s3_endpoint,
  s3_scope, s3_region, s3_url_style);
- the caller's token name, when the caller has private grants (#583) or the SQL
  reads the upload store (#586), so such a result is served only to that caller;
- the image's GIT_SHA, so a new build never serves an older build's rendering;
- QUERY_CACHE_EPOCH, which an operator changes to drop every entry at once,
  for example after rewriting a source file in place.

What is cached: a single SELECT (or WITH / FROM) statement that names no
statement that writes or changes state, calls no function whose value changes
between runs (random(), now(), ...), passes no s3_key or s3_secret, and does not
read s3://public-output, which agents rewrite in place (#571). Only results that
succeeded are kept, up to QUERY_CACHE_MAX_BYTES each.

Keys. Entries are read and written on a connection that holds only the tile key
and never runs caller SQL, like the tile marker connections (tiles/db.py).

Failing open. The cache must never slow a query down by more than a moment. Its
connection gives up on S3 after QUERY_CACHE_TIMEOUT seconds (default 2) with no
retries, where DuckDB's defaults are 30 s and three retries. A failure other
than "not there" (an outage, a timeout, refused credentials) turns the cache off
on this replica for QUERY_CACHE_BACKOFF seconds (default 60): calls run their
queries as if there were no cache, and nothing is read or written.
"""
import hashlib
import os
import re
import sys
import threading
import time

import duckdb

from dbconfig import connect_config, disable_persistent_secrets_sql, first_row, lock_down
from s3config import sql_quote

FORMAT = "1"
_DEFAULT_TTL = 3600.0
_DEFAULT_MAX_BYTES = 1024 * 1024
_DEFAULT_TIMEOUT = 2.0
_DEFAULT_BACKOFF = 60.0
META_KEY = "geo-query/cache"

# Statements other than a read, and words that change session state.
_NOT_READ = re.compile(
    r"\b(copy|insert|update|delete|merge|create|drop|alter|attach|detach|set|reset|"
    r"pragma|call|install|load|export|import|use|checkpoint|vacuum|begin|commit|"
    r"rollback|prepare|execute|truncate)\b", re.IGNORECASE)
# Functions whose value changes between runs of the same SQL.
_VOLATILE = re.compile(
    r"\b(random|uuid|gen_random_uuid|uuidv4|uuidv7|setseed|now|today|current_date|"
    r"current_time|current_timestamp|get_current_time|get_current_timestamp|localtime|"
    r"localtimestamp|transaction_timestamp|nextval|currval|sample|tablesample)\b", re.IGNORECASE)
_READ_START = re.compile(r"(select|with|from)\b|\(", re.IGNORECASE)
# String literals, quoted identifiers and comments, matched in one left-to-right
# pass so a quote inside a comment or `--` inside a string is read correctly.
# What they hold cannot run, so they are blanked before the checks below.
_INERT = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|--[^\n]*|/\*.*?\*/", re.DOTALL)
# Sources that are rewritten in place: a result from them may be stale at once.
_MUTABLE = ("public-output",)
# Results that are not a successful query (queryworker's messages).
_FAILED = ("SQL Error", "Query stopped", "Query cancelled")


def ttl() -> float:
    raw = os.environ.get("QUERY_CACHE_TTL", "").strip()
    try:
        value = float(raw) if raw else _DEFAULT_TTL
    except ValueError:
        return _DEFAULT_TTL
    return max(value, 0.0)


def max_bytes() -> int:
    raw = os.environ.get("QUERY_CACHE_MAX_BYTES", "").strip()
    try:
        value = int(raw) if raw else _DEFAULT_MAX_BYTES
    except ValueError:
        return _DEFAULT_MAX_BYTES
    return value if value > 0 else _DEFAULT_MAX_BYTES


def timeout() -> float:
    raw = os.environ.get("QUERY_CACHE_TIMEOUT", "").strip()
    try:
        value = float(raw) if raw else _DEFAULT_TIMEOUT
    except ValueError:
        return _DEFAULT_TIMEOUT
    return value if value > 0 else _DEFAULT_TIMEOUT


def backoff() -> float:
    raw = os.environ.get("QUERY_CACHE_BACKOFF", "").strip()
    try:
        value = float(raw) if raw else _DEFAULT_BACKOFF
    except ValueError:
        return _DEFAULT_BACKOFF
    return max(value, 0.0)


# Monotonic time until which the cache is off on this replica, after a failure.
_off_until = 0.0
_off_lock = threading.Lock()


def _available() -> bool:
    return time.monotonic() >= _off_until


def _trip(what: str, e: Exception) -> None:
    """Turn the cache off on this replica for backoff() seconds."""
    global _off_until
    with _off_lock:
        already_off = not _available()
        _off_until = time.monotonic() + backoff()
    if not already_off:
        # The type only: an S3 error can carry the key ID.
        print(f"⚠️ query cache off for {backoff():g}s after a failed {what}: "
              f"{type(e).__name__}", file=sys.stderr)


def _absent_object(e: Exception) -> bool:
    """True when the error says only that the entry does not exist."""
    text = str(e)
    return "404" in text or "Not Found" in text or "No files found" in text


def _store():
    from tiles.store import public_store
    return public_store()


def base() -> str:
    """Where entries go, or '' when the cache is off."""
    if ttl() <= 0:
        return ""
    explicit = os.environ.get("QUERY_CACHE_BASE", "").strip().rstrip("/")
    if explicit:
        return explicit
    from tiles.store import tile_bucket_private, tile_bucket_problem
    if not tile_bucket_private() or tile_bucket_problem() is not None:
        return ""
    store = _store()
    if not store.base.startswith("s3://"):
        return ""
    return f"{store.base}/query-cache"


def is_read_only(sql: str) -> bool:
    """True for one statement that only reads and gives the same answer each run.

    Conservative: an unquoted column called `load` or `sample` makes the query
    uncached, which costs only the cache. Words and semicolons inside string
    literals, quoted identifiers and comments are ignored."""
    text = _INERT.sub(" ", sql).strip().rstrip(";").strip()
    if not text or ";" in text or not _READ_START.match(text):
        return False
    return not (_NOT_READ.search(text) or _VOLATILE.search(text))


def _owner(sql: str, caller: str) -> str:
    """The caller's name when the result may hold that caller's private data."""
    if not caller:
        return ""
    from tiles.store import has_grants
    import uploads
    upload_base = uploads.upload_base()
    if has_grants(caller) or (upload_base and upload_base in sql):
        return caller
    return ""


def key_for(sql: str, *, s3_key=None, s3_secret=None, s3_endpoint=None, s3_scope=None,
            s3_region=None, s3_url_style=None, caller: str = "") -> str | None:
    """The cache key for this call, or None when it is not cached."""
    if not base() or s3_key or s3_secret or not _available():
        return None
    if any(m in sql.lower() for m in _MUTABLE) or not is_read_only(sql):
        return None
    parts = [FORMAT, os.environ.get("GIT_SHA", "unknown"),
             os.environ.get("QUERY_CACHE_EPOCH", "").strip(), sql, s3_endpoint or "",
             s3_scope or "", s3_region or "", s3_url_style or "", _owner(sql, caller)]
    return hashlib.sha256("\0".join(parts).encode("utf-8")).hexdigest()


def _path(key: str) -> str:
    return f"{base()}/{key}.parquet"


_con = None
_con_base = None
_con_lock = threading.Lock()


def _connection() -> duckdb.DuckDBPyConnection:
    """The shared connection for entries: the tile key only, no read caches (an
    entry is rewritten in place when it expires), never caller SQL. Use a cursor
    per call."""
    global _con, _con_base
    with _con_lock:
        here = base()
        if _con is None or _con_base != here:
            con = duckdb.connect(":memory:", config=connect_config(1))
            con.sql(disable_persistent_secrets_sql())
            con.sql("LOAD httpfs")
            con.sql("SET enable_external_file_cache=false")
            con.sql("SET enable_http_metadata_cache=false")
            con.sql("SET enable_object_cache=false")
            # Fail fast: a cache that waits on an unreachable store holds up
            # every query behind it.
            con.sql(f"SET http_timeout={max(1, round(timeout()))}")
            con.sql("SET http_retries=0")
            if here.startswith("s3://"):
                stmt = _store().secret_sql()
                if stmt:
                    con.sql(stmt)
            else:
                os.makedirs(here, exist_ok=True)
            lock_down(con, extra_dirs=(here,))
            _con, _con_base = con, here
        return _con


def lookup(key: str) -> tuple[str, float] | None:
    """(result text, age in seconds) of a live entry, or None."""
    path = _path(key)
    if "://" not in path and not os.path.exists(path):
        return None
    started = time.monotonic()
    try:
        row = first_row(_connection().cursor().sql(
            f"SELECT result, created_at FROM read_parquet('{sql_quote(path)}')"))
    except Exception as e:
        # Absent (a 404) is an ordinary miss. Anything else, or an answer that
        # took as long as the timeout, means the store is in trouble.
        if not _absent_object(e) or time.monotonic() - started >= timeout():
            _trip("lookup", e)
        return None
    if row is None:
        return None
    age = time.time() - row[1]
    if age < 0 or age > ttl():
        return None
    return row[0], age


def cacheable_result(text: str) -> bool:
    return (bool(text) and not text.startswith(_FAILED)
            and len(text.encode("utf-8")) <= max_bytes())


def store(key: str, text: str) -> None:
    """Keep a result. Failures are logged and otherwise ignored."""
    if not cacheable_result(text):
        return
    try:
        _connection().cursor().execute(
            f"COPY (SELECT ?::VARCHAR AS result, ?::DOUBLE AS created_at) "
            f"TO '{sql_quote(_path(key))}' (FORMAT parquet)", [text, time.time()])
    except Exception as e:
        _trip("store", e)


def store_later(key: str, text: str) -> None:
    """store() on a background thread, so the caller is not kept waiting."""
    if cacheable_result(text):
        threading.Thread(target=store, args=(key, text), daemon=True).start()
