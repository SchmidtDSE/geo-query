"""Private exports (#388): files from export_results for apps with private data.

A public app's export goes to public-output, written by the query worker
anonymously (server.py). An app with private data gets its file in its private
store instead, and only its own token can fetch it:

    tile bucket prefix (#594)    s3://<tile bucket>/exports/<app>/<name>
    own store (TILE_STORES)      <base>/exports/<name>

The bucket-root prefix lets one 30-day expiry rule on `exports/` cover every
app, as `uploads/` does. The file is written in two steps, so the store's key
never sits on a connection that runs caller SQL:

1. The query worker runs the caller's SELECT and writes it as Parquet to a
   fresh local directory under EXPORT_WORK_ROOT (work_dir). The worker admits
   only that directory, and only under that root.
2. write_object() converts the Parquet file to the asked format straight into
   the store, on a connection that holds only the store's key, scoped to the
   export prefix, and runs no caller SQL. This is the split uploads use (#586).

GET /exports/<app>/<name> serves the file to that app's token (read_object).
The link is the store's url_base, the same base as the app's private tile URLs,
so the app's proxy rewrites and authorises it the same way.

Download terms are not checked here: the app applies each dataset's STAC
terms, and the server keeps no list of datasets (Carl, 2026-12-30).
"""
import dataclasses
import os
import re
import shutil
import tempfile

import duckdb

from dbconfig import connect_config, disable_persistent_secrets_sql, lock_down
from tiles.store import TileStore, _bucket_base, _configured, private_store
from s3config import sql_quote

NAME = re.compile(r"[a-z0-9][a-z0-9-]{0,40}-[0-9a-f]{16}\.(csv|parquet|geojson)")

MEDIA_TYPES = {
    "csv": "text/csv",
    "parquet": "application/vnd.apache.parquet",
    "geojson": "application/geo+json",
}


def max_bytes() -> int:
    """EXPORT_MAX_BYTES, default 1 GiB: the largest private file, as Parquet
    from the worker and as the written file. The server reads a file whole to
    serve it."""
    try:
        return int(os.environ.get("EXPORT_MAX_BYTES", "").strip() or 1 << 30)
    except ValueError:
        return 1 << 30


def work_root() -> str:
    root = os.environ.get("EXPORT_WORK_ROOT", "").strip() or os.path.join(
        os.environ.get("DUCKDB_TEMP_ROOT", "").strip() or "/tmp", "geo-query-exports")
    return os.path.realpath(root)


def work_dir() -> str:
    """A new local directory for one export's Parquet file. Remove it with
    shutil.rmtree when done."""
    root = work_root()
    os.makedirs(root, exist_ok=True)
    return tempfile.mkdtemp(prefix="export-", dir=root)


def admitted_work_dir(path: str) -> str:
    """`path` if it is a directory directly under the work root, else ''. The
    worker admits a write directory only through this."""
    if not path:
        return ""
    real = os.path.realpath(path)
    if os.path.dirname(real) != work_root() or not os.path.isdir(real):
        return ""
    return real


def store_for(owner: str) -> TileStore | None:
    """The store holding `owner`'s exports: its private tile store with the
    base moved to the export prefix. None when it has no private store."""
    store = private_store(owner)
    if store is None:
        return None
    cfg = _configured().get(owner)
    if isinstance(cfg, dict) and str(cfg.get("base", "")).strip():
        base = f"{store.base}/exports"
    else:
        bucket = _bucket_base()
        if "://" in bucket:
            scheme, rest = bucket.split("://", 1)
            bucket = f"{scheme}://{rest.split('/', 1)[0]}"
        base = f"{bucket}/exports/{owner}"
    return dataclasses.replace(store, base=base)


def link(store: TileStore, owner: str, name: str) -> str:
    return f"{store.url_base}/exports/{owner}/{name}"


def _connection(store: TileStore, extra_dirs=()) -> duckdb.DuckDBPyConnection:
    """Holds only the store's key, scoped to the export prefix. Never runs
    caller SQL."""
    con = duckdb.connect(":memory:", config=connect_config(1))
    con.sql(disable_persistent_secrets_sql())
    con.sql("LOAD httpfs")
    con.sql("LOAD spatial")
    stmt = store.secret_sql()
    if stmt:
        con.sql(stmt)
    lock_down(con, extra_dirs=(*extra_dirs, store.base))
    return con


def object_size(con, path: str) -> int | None:
    try:
        rows = con.execute("SELECT size FROM read_blob(?)", [path]).fetchall()
    except duckdb.Error:
        return None
    return int(rows[0][0]) if rows else None


def write_object(store: TileStore, src: str, name: str, options: str) -> int:
    """Convert the Parquet file `src` (in a work_dir) to `name` in the store,
    with the COPY `options` of its format. Returns the written size."""
    dest = f"{store.base}/{name}"
    if "://" not in dest:
        os.makedirs(store.base, exist_ok=True)
    con = _connection(store, extra_dirs=(os.path.dirname(src),))
    try:
        con.sql(f"COPY (SELECT * FROM read_parquet('{sql_quote(src)}')) "
                f"TO '{sql_quote(dest)}' ({options})")
        size = object_size(con, dest)
    finally:
        con.close()
    return size if size is not None else -1


def read_object(store: TileStore, name: str) -> bytes | None:
    """The file's bytes, or None when it is missing or larger than max_bytes."""
    con = _connection(store)
    try:
        path = f"{store.base}/{name}"
        size = object_size(con, path)
        if size is None or size > max_bytes():
            return None
        rows = con.execute("SELECT content FROM read_blob(?)", [path]).fetchall()
    except duckdb.Error:
        return None
    finally:
        con.close()
    return bytes(rows[0][0]) if rows else None


def remove_work_dir(path: str) -> None:
    if admitted_work_dir(path):
        shutil.rmtree(path, ignore_errors=True)
