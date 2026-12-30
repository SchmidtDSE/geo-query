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

Public callers elsewhere (#689). PUBLIC_QUERY_CACHE_BASE, for example
s3://public-output/query-cache, holds the entries of public callers
(tiles/store.py), written and read anonymously on the default S3 endpoint; `off`
gives public callers no cache. Anyone may be able to write there, so entries are
signed and their names are keyed, both from TILE_NAME_KEY: an entry the server
did not write is a miss, and a name cannot be computed from the SQL. Without
TILE_NAME_KEY public callers get no cache there. A missing object answers 403
in a bucket that cannot be listed, so there 403 is a miss too.

The key is a hash of:
- the SQL text and the arguments that change what it reads (s3_endpoint,
  s3_scope, s3_region, s3_url_style);
- the caller's token name, when the caller has private grants (#583) or the SQL
  reads the upload store (#586), so such a result is served only to that caller;
- the image's GIT_SHA, so a new build never serves an older build's rendering;
- QUERY_CACHE_EPOCH, which an operator changes to drop every entry at once;
- the sources' fingerprint, when there is one (#620, below).

Sources (#620). Before each lookup, the files the SQL names are listed: every
s3:// or https:// path written as a string literal, after the https-to-s3
rewrite, globs included. Each file's path, size and last-modified time go into
the key, so a file rewritten in place gives a new key and a fresh result. When
every path resolves, the entry lives QUERY_CACHE_SOURCE_TTL (default 7 days).
When any does not (it matches no file, has no last-modified time, the listing
fails or runs past QUERY_CACHE_TIMEOUT, or the SQL names no path), the entry
gets the plain QUERY_CACHE_TTL. A path the SQL builds at run time (with ||,
format() and the like) leaves a literal that matches no file, so it too falls
back to the TTL. QUERY_CACHE_SOURCE_TTL=0 turns the listing off.

The listing runs on its own connection: the caller's read secrets (the same
ones the query gets: default, registry, grants and uploads), locked down like a
query connection, and no caller SQL. read_blob() with only filename, size and
last_modified selected costs one S3 LIST per glob and one HEAD per plain path,
and reads no file's content (measured: a 122-file h0=* glob is two LIST
requests, about 0.1 s).

What is cached: a single SELECT (or WITH / FROM) statement that names no
statement that writes or changes state, calls no function whose value changes
between runs (random(), now(), ...), passes no s3_key or s3_secret, and does not
read s3://public-output, which agents rewrite in place (#571), other than
uploads in PUBLIC_UPLOAD_BASE, which are never rewritten. Only results that
succeeded are kept, up to QUERY_CACHE_MAX_BYTES each.

Keys. Entries are read and written on a connection that holds only the tile key
and never runs caller SQL, like the tile marker connections (tiles/db.py).

Failing open. The cache must never slow a query down by more than a moment. Its
connection gives up on S3 after QUERY_CACHE_TIMEOUT seconds (default 2) with no
retries, where DuckDB's defaults are 30 s and three retries. A failure other
than "not there" (an outage, a timeout, refused credentials) turns the cache off
in that place on this replica for QUERY_CACHE_BACKOFF seconds (default 60): calls run their
queries as if there were no cache, and nothing is read or written.
"""
import hashlib
import hmac
import os
import re
import sys
import threading
import time

import duckdb

from dbconfig import connect_config, disable_persistent_secrets_sql, first_row, lock_down
from s3config import default_s3_secret_sql, sql_quote

FORMAT = "2"
_DEFAULT_TTL = 3600.0
_DEFAULT_SOURCE_TTL = 7 * 86400.0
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


def source_ttl() -> float:
    """Lifetime of an entry whose sources were all fingerprinted (#620); 0
    turns the listing off."""
    raw = os.environ.get("QUERY_CACHE_SOURCE_TTL", "").strip()
    try:
        value = float(raw) if raw else _DEFAULT_SOURCE_TTL
    except ValueError:
        return _DEFAULT_SOURCE_TTL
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


# For each base, the monotonic time until which the cache there is off on this
# replica, after a failure.
_off_until: dict[str, float] = {}
_off_lock = threading.Lock()


def _available(where: str) -> bool:
    return time.monotonic() >= _off_until.get(where, 0.0)


def _trip(where: str, what: str, e: Exception) -> None:
    """Turn the cache at `where` off on this replica for backoff() seconds."""
    with _off_lock:
        already_off = not _available(where)
        _off_until[where] = time.monotonic() + backoff()
    if not already_off:
        # The type only: an S3 error can carry the key ID.
        print(f"⚠️ query cache off for {backoff():g}s after a failed {what}: "
              f"{type(e).__name__}", file=sys.stderr)


def _absent_object(e: Exception, public: bool = False) -> bool:
    """True when the error says only that the entry does not exist. In a public
    store that includes 403, and an object that is no entry of ours."""
    text = str(e)
    if public and ("403" in text or not isinstance(e, duckdb.IOException)
                   and isinstance(e, duckdb.Error)):
        return True
    return "404" in text or "Not Found" in text or "No files found" in text


def _store():
    from tiles.store import bucket_store
    return bucket_store()


def public_setting() -> str:
    """PUBLIC_QUERY_CACHE_BASE: a place for public callers' entries, 'off', or
    '' when they go where everyone's do."""
    raw = os.environ.get("PUBLIC_QUERY_CACHE_BASE", "").strip().rstrip("/")
    return "off" if raw.lower() == "off" else raw


def _entry_key() -> bytes:
    from tiles.integrity import derived_key
    return derived_key(b"query-cache-v1")


def public_problem() -> str | None:
    if public_setting() not in ("", "off") and not _entry_key():
        return ("PUBLIC_QUERY_CACHE_BASE is set but TILE_NAME_KEY is not: entries there "
                "could not be signed, so public callers get no query cache")
    return None


def base_for(caller: str) -> str:
    """Where this caller's entries go, or '' when it has no cache."""
    public = public_setting()
    if public:
        from tiles.store import is_public_caller
        if is_public_caller(caller):
            return "" if public == "off" or public_problem() or ttl() <= 0 else public
    return base()


def _is_public_path(path: str) -> bool:
    public = public_setting()
    return public not in ("", "off") and path.startswith(public + "/")


def _signature(path: str, text: str, created_at: float) -> str:
    return hmac.new(_entry_key(), f"{path}\0{created_at!r}\0{text}".encode("utf-8"),
                    hashlib.sha256).hexdigest()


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
    """The caller's name for a private caller, or when the result may hold that
    caller's uploads."""
    if not caller:
        return ""
    from tiles.store import is_private_caller
    import uploads
    upload_base = uploads.upload_base()
    public_uploads = uploads.public_upload_base()
    if (is_private_caller(caller) or (upload_base and upload_base in sql)
            or (public_uploads and public_uploads in sql)):
        return caller
    return ""


def _reads_mutable(sql: str) -> bool:
    """True when the SQL reads a place whose files are rewritten in place. An
    upload is not: its name is random and written once."""
    import uploads
    text = sql.lower()
    public_uploads = uploads.public_upload_base().lower()
    if public_uploads:
        text = text.replace(public_uploads + "/", "")
    return any(m in text for m in _MUTABLE)


def key_for(sql: str, *, s3_key=None, s3_secret=None, s3_endpoint=None, s3_scope=None,
            s3_region=None, s3_url_style=None, caller: str = "", sources: str = "") -> str | None:
    """The path of this call's entry, or None when it is not cached. `sources`
    is source_fingerprint()'s value, or '' when there is none."""
    where = base_for(caller)
    if not where or s3_key or s3_secret or not _available(where):
        return None
    if _reads_mutable(sql) or not is_read_only(sql):
        return None
    parts = [FORMAT, os.environ.get("GIT_SHA", "unknown"),
             os.environ.get("QUERY_CACHE_EPOCH", "").strip(), sql, s3_endpoint or "",
             s3_scope or "", s3_region or "", s3_url_style or "", _owner(sql, caller),
             sources]
    text = "\0".join(parts).encode("utf-8")
    if _is_public_path(where + "/"):
        name = hmac.new(_entry_key(), text, hashlib.sha256).hexdigest()
    else:
        name = hashlib.sha256(text).hexdigest()
    return f"{where}/{name}.parquet"


def _set_global(con, settings) -> None:
    for setting in settings:
        con.sql(f"SET GLOBAL {setting}")


_cons: dict[str, duckdb.DuckDBPyConnection] = {}
_con_lock = threading.Lock()


def _connection(here: str) -> duckdb.DuckDBPyConnection:
    """The shared connection for entries under `here`: the tile key only, or for
    the public base the default S3 secret only; no read caches (an
    entry is rewritten in place when it expires), never caller SQL. Use a cursor
    per call."""
    with _con_lock:
        con = _cons.get(here)
        if con is None:
            con = duckdb.connect(":memory:", config=connect_config(1))
            con.sql(disable_persistent_secrets_sql())
            con.sql("LOAD httpfs")
            # GLOBAL: every call uses a cursor, which takes global settings
            # only. A plain SET left cursors on DuckDB's 30 s timeout and three
            # retries.
            _set_global(con, (
                "enable_external_file_cache=false",
                "enable_http_metadata_cache=false",
                "enable_object_cache=false",
                # Fail fast: a cache that waits on an unreachable store holds
                # up every query behind it.
                f"http_timeout={max(1, round(timeout()))}",
                "http_retries=0",
            ))
            if here.startswith("s3://"):
                stmt = (default_s3_secret_sql() if _is_public_path(here + "/")
                        else _store().secret_sql())
                if stmt:
                    con.sql(stmt)
            else:
                os.makedirs(here, exist_ok=True)
            lock_down(con, extra_dirs=(here,))
            _cons[here] = con
        return con


def lookup(path: str, max_age: float | None = None) -> tuple[str, float] | None:
    """(result text, age in seconds) of the entry at `path` (from key_for), if
    it is younger than `max_age` (by default ttl()), or None."""
    where, public = os.path.dirname(path), _is_public_path(path)
    if "://" not in path and not os.path.exists(path):
        return None
    started = time.monotonic()
    try:
        row = first_row(_connection(where).cursor().sql(
            f"SELECT result, created_at{', sig' if public else ''} FROM read_parquet('{sql_quote(path)}')"))
    except Exception as e:
        # Absent (a 404) is an ordinary miss. Anything else, or an answer that
        # took as long as the timeout, means the store is in trouble.
        if not _absent_object(e, public) or time.monotonic() - started >= timeout():
            _trip(where, "lookup", e)
        return None
    if row is None:
        return None
    if public and not (isinstance(row[0], str) and isinstance(row[1], float)
                       and isinstance(row[2], str) and row[2].isascii()
                       and hmac.compare_digest(row[2], _signature(path, row[0], row[1]))):
        return None
    age = time.time() - row[1]
    if age < 0 or age > (ttl() if max_age is None else max_age):
        return None
    return row[0], age


def cacheable_result(text: str) -> bool:
    return (bool(text) and not text.startswith(_FAILED)
            and len(text.encode("utf-8")) <= max_bytes())


def store(path: str, text: str) -> None:
    """Keep a result at `path` (from key_for). Failures are logged and otherwise ignored."""
    if not cacheable_result(text):
        return
    where, now = os.path.dirname(path), time.time()
    columns, values = "?::VARCHAR AS result, ?::DOUBLE AS created_at", [text, now]
    if _is_public_path(path):
        columns += ", ?::VARCHAR AS sig"
        values.append(_signature(path, text, now))
    try:
        _connection(where).cursor().execute(
            f"COPY (SELECT {columns}) TO '{sql_quote(path)}' (FORMAT parquet)", values)
    except Exception as e:
        _trip(where, "store", e)


def store_later(path: str, text: str) -> None:
    """store() on a background thread, so the caller is not kept waiting."""
    if cacheable_result(text):
        threading.Thread(target=store, args=(path, text), daemon=True).start()


# --- Sources (#620) ---------------------------------------------------------

_REMOTE = ("s3://", "https://")


def source_paths(sql: str) -> list[str] | None:
    """The remote paths the SQL names as string literals, after the https-to-s3
    rewrite, or None when it names none or names one this cannot list (another
    scheme). Literals inside comments do not count."""
    from s3config import rewrite_sql_hrefs
    sql, _ = rewrite_sql_hrefs(sql)
    paths = []
    for m in _INERT.finditer(sql):
        token = m.group(0)
        if not token.startswith("'"):
            continue
        value = token[1:-1].replace("''", "'")
        if "://" not in value:
            continue
        if not value.startswith(_REMOTE):
            return None
        paths.append(value)
    return sorted(set(paths)) or None


def _listing_connection(s3_endpoint=None, s3_scope=None, s3_region=None, s3_url_style=None,
                        grantee: str = "") -> duckdb.DuckDBPyConnection:
    """A connection with the caller's read secrets, locked down, for listing."""
    from queryworker import finish_connection
    from s3config import source_secret_sql
    con = duckdb.connect(":memory:", config=connect_config(1))
    try:
        con.sql(disable_persistent_secrets_sql())
        con.sql("LOAD httpfs")
        # GLOBAL so the cursors each call uses take them. A listing must see
        # the files as they are now, and give up quickly.
        _set_global(con, (
            "enable_external_file_cache=false",
            "enable_http_metadata_cache=false",
            f"http_timeout={max(1, round(timeout()))}",
            "http_retries=0",
        ))
        for stmt in source_secret_sql():
            con.sql(stmt)
        finish_connection(con, s3_endpoint=s3_endpoint, s3_scope=s3_scope, s3_region=s3_region,
                          s3_url_style=s3_url_style, grantee=grantee)
    except BaseException:
        con.close()
        raise
    return con


# Listing connections, one per set of secrets, kept a few minutes: building one
# costs about 0.15 s (LOAD httpfs), a listing on a kept one about 0.02 s. Kept
# briefly so rotated key files and changed grants are picked up; a stale one
# can only make a listing fail, which falls back to the plain TTL.
_LISTING_LIFETIME = 300.0
_LISTING_MAX = 16
_listing: dict[tuple, tuple[duckdb.DuckDBPyConnection, float]] = {}
_listing_lock = threading.Lock()


def _listing_cursor(*secrets) -> duckdb.DuckDBPyConnection:
    now = time.monotonic()
    with _listing_lock:
        kept = _listing.get(secrets)
        if kept is None or now - kept[1] > _LISTING_LIFETIME:
            # Dropped, not closed: another thread may still hold a cursor.
            if len(_listing) >= _LISTING_MAX:
                _listing.pop(min(_listing, key=lambda k: _listing[k][1]))
            kept = (_listing_connection(*secrets), now)
            _listing[secrets] = kept
        return kept[0].cursor()


def _list(con, path: str) -> list[tuple]:
    """(filename, size, last_modified) of every file `path` matches."""
    return con.sql(
        f"SELECT filename, size, last_modified::VARCHAR FROM read_blob('{sql_quote(path)}') "
        f"ORDER BY filename").fetchall()


def source_fingerprint(sql: str, *, s3_endpoint=None, s3_scope=None, s3_region=None,
                       s3_url_style=None, grantee: str = "") -> str:
    """A hash of every file the SQL names, or '' when any cannot be listed.

    Never raises and never takes much longer than timeout(): the cache must not
    slow a query down. '' means the entry gets the plain ttl()."""
    if source_ttl() <= 0:
        return ""
    paths = source_paths(sql)
    if not paths:
        return ""
    started = time.monotonic()
    cur = None
    timer = None
    try:
        cur = _listing_cursor(s3_endpoint, s3_scope, s3_region, s3_url_style, grantee)
        # One budget for the whole listing: a ** glob over a large bucket can
        # take many LIST pages.
        timer = threading.Timer(max(0.0, timeout() - (time.monotonic() - started)), cur.interrupt)
        timer.start()
        digest = hashlib.sha256()
        for path in paths:
            rows = _list(cur, path)
            if not rows or any(r[2] is None for r in rows):
                return ""
            digest.update(path.encode("utf-8") + b"\0")
            for name, size, modified in rows:
                digest.update(f"{name}\t{size}\t{modified}\n".encode("utf-8"))
        return digest.hexdigest()
    except Exception as e:
        # The type only: an S3 error can carry the key ID.
        print(f"⚠️ query cache: sources not fingerprinted ({type(e).__name__}); "
              f"plain TTL", file=sys.stderr)
        return ""
    finally:
        if timer is not None:
            timer.cancel()
        if cur is not None:
            cur.close()
