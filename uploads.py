"""A private, server-side store for uploaded tables (#586).

An app PUTs a file (GeoJSON, GeoParquet or plain parquet) to /uploads with its
bearer token. The server converts it to parquet and writes it to

    <UPLOAD_BASE>/<caller>/<sha256 of the file>.parquet

where <caller> is the name of the token. Later `query` calls read it by that
path with read_parquet(). The browser never holds a key: the app's proxy adds
the token, as it does for every other route.

UPLOAD_BASE defaults to the `uploads/` prefix at the root of the private tile
bucket (TILE_BUCKET_BASE with TILE_BUCKET_PRIVATE=1, #594), where a lifecycle
rule expires objects after 30 days. It is at the bucket root, not under a
deployment's tile prefix, so that one rule covers every deployment sharing the
bucket. Objects are named by content hash and the token names are the same on
those deployments, so sharing the prefix is harmless.

Public callers elsewhere (#689). PUBLIC_UPLOAD_BASE, for example
s3://public-output/uploads, moves the uploads of public callers (not private,
tiles/store.py) out of the private bucket. They are written and read
anonymously on the default S3 endpoint, at

    <PUBLIC_UPLOAD_BASE>/<caller>/<64 random hex characters>.parquet

Such a bucket accepts anyone's writes, so the name must not be computable: with
the content hash, anyone holding the same file could overwrite it. The same file
uploaded twice is therefore stored twice. Use it only for a bucket that cannot
be listed. Uploads made before the setting stay readable where they are.

Keys (private uploads):
- Writing uses the tile key (TILE_WRITE_*), on a connection that holds only that
  key, scoped to UPLOAD_BASE, and that runs no caller SQL. It reads only a
  parquet file the server itself wrote.
- The uploaded file is parsed on a separate connection that holds no key and
  can read only the upload's temporary directory. GeoJSON goes through GDAL
  with only its GeoJSON driver allowed.
- Query connections get the bucket's read-only key (UPLOAD_READ_KEY_ID /
  UPLOAD_READ_SECRET), scoped to <UPLOAD_BASE>/<caller>/. A caller's SQL can so
  read only its own uploads: any other path in the bucket falls back to the
  default secret and is refused.

Rows: when the file has a geometry column, the output gains h0, h8 and h10
(UBIGINT, as the h3 extension returns them) and is sorted by h0, so it joins to
the hex datasets with partition pruning.
- A point is one row, keeping its geometry (as WKB) and its cell.
- A polygon or multipolygon becomes one row per res-10 cell whose centre it
  contains, for each of its parts (`part`, from 1), with the feature's other
  columns (`feature`, from 1) and without its geometry, which would otherwise be
  repeated on every cell. A part too small to contain a cell centre gets the
  cell at a point inside it (ST_PointOnSurface), so a concave sliver's cell
  still touches the sliver.
- Any other geometry is one row with its WKB and null cells.
A file with no geometry column is stored as it is.
"""
import hashlib
import os
import re
import secrets
import shutil
import tempfile

import duckdb

from dbconfig import connect_config, disable_persistent_secrets_sql, first_row, lock_down, memory_limit_sql, spill_sql
from s3config import default_s3_secret_sql, infer_use_ssl, sql_quote

# A token name as it may appear in an object key (same rule as tiles/store.py).
_CALLER = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9._-]{0,61}[A-Za-z0-9])?")
_DEFAULT_MAX_BYTES = 100 * 1024 * 1024
FILL_RES = 10


class UploadError(Exception):
    """The upload is refused. `status` is the HTTP status to answer with."""

    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


def _truthy(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in ("1", "true", "yes")


def upload_base() -> str:
    """Where uploads go, or '' when this deployment offers none.

    UPLOAD_BASE if set (a local directory in tests). Otherwise
    s3://<tile bucket>/uploads, but only for a private tile bucket: uploads
    must never go to a bucket that anyone can list.
    """
    explicit = os.environ.get("UPLOAD_BASE", "").strip().rstrip("/")
    if explicit:
        return explicit
    if not _truthy("TILE_BUCKET_PRIVATE"):
        return ""
    base = os.environ.get("TILE_BUCKET_BASE", "").strip()
    if not base.startswith("s3://"):
        return ""
    bucket = base[len("s3://"):].split("/", 1)[0]
    if not bucket or bucket.startswith("public-"):
        return ""
    return f"s3://{bucket}/uploads"


def public_upload_base() -> str:
    """PUBLIC_UPLOAD_BASE: where public callers' uploads go, or '' when they go
    where everyone's do."""
    return os.environ.get("PUBLIC_UPLOAD_BASE", "").strip().rstrip("/")


def _goes_public(caller: str) -> bool:
    from tiles.store import is_public_caller
    return bool(public_upload_base()) and is_public_caller(caller)


def max_upload_bytes() -> int:
    raw = os.environ.get("UPLOAD_MAX_BYTES", "").strip()
    try:
        value = int(raw) if raw else _DEFAULT_MAX_BYTES
        return value if value > 0 else _DEFAULT_MAX_BYTES
    except ValueError:
        return _DEFAULT_MAX_BYTES


def time_limit() -> float:
    """Seconds the server waits for store_upload before it answers 503 (#675)."""
    try:
        value = float(os.environ.get("UPLOAD_TIME_LIMIT", "") or 180)
        return value if value > 0 else 180.0
    except ValueError:
        return 180.0


def _endpoint() -> str:
    return os.environ.get("TILE_WRITE_ENDPOINT", "").strip()


def _key_secret_sql(name: str, key_id: str, secret: str, scope: str) -> str:
    endpoint = _endpoint()
    use_ssl = (os.environ.get("TILE_WRITE_USE_SSL") or infer_use_ssl(endpoint)).strip().lower()
    url_style = os.environ.get("TILE_WRITE_URL_STYLE", "path")
    return (
        f"CREATE OR REPLACE SECRET {name} ("
        f"TYPE S3, KEY_ID '{sql_quote(key_id)}', SECRET '{sql_quote(secret)}', "
        f"ENDPOINT '{sql_quote(endpoint)}', URL_STYLE '{sql_quote(url_style)}', "
        f"USE_SSL '{sql_quote(use_ssl)}', SCOPE '{sql_quote(scope)}')"
    )


def _read_key() -> tuple[str, str]:
    return (os.environ.get("UPLOAD_READ_KEY_ID", "").strip(),
            os.environ.get("UPLOAD_READ_SECRET", "").strip())


def caller_prefix(caller: str) -> str:
    return f"{upload_base()}/{caller}/"


def read_secret_sql(caller: str) -> str | None:
    """CREATE SECRET for a query connection: the read-only key, scoped to the
    caller's own uploads. None when uploads are off or the caller has no name."""
    base = upload_base()
    key_id, secret = _read_key()
    if not caller or not _CALLER.fullmatch(caller) or not base.startswith("s3://") or not key_id:
        return None
    return _key_secret_sql("upload_read", key_id, secret, caller_prefix(caller))


def read_credentials() -> tuple[str, ...]:
    """The read key's values, for redacting error text."""
    return tuple(v for v in _read_key() if v)


def _requested() -> bool:
    """Whether the deployment asks for uploads: UPLOAD_BASE or the read key is set."""
    return bool(os.environ.get("UPLOAD_BASE", "").strip() or _read_key()[0])


def problem() -> str | None:
    """Why uploads, asked for, cannot be offered; None if they can or are off.
    server.py refuses to start on a problem, as it does for the tile bucket."""
    public = public_upload_base()
    if "://" in public and not public.startswith("s3://"):
        return f"PUBLIC_UPLOAD_BASE must be an s3:// path, not {public!r}"
    if not _requested():
        return None
    base = upload_base()
    if not base:
        return ("UPLOAD_READ_KEY_ID is set but there is no private tile bucket for uploads "
                "(TILE_BUCKET_BASE with TILE_BUCKET_PRIVATE=1), and no UPLOAD_BASE")
    if "://" not in base:
        return None  # a local directory (tests)
    if not base.startswith("s3://"):
        return f"UPLOAD_BASE must be an s3:// path, not {base!r}"
    bucket = base[len("s3://"):].split("/", 1)[0]
    if bucket.startswith("public-"):
        return f"UPLOAD_BASE is in {bucket!r}, and public-* buckets allow anonymous reads"
    if not os.environ.get("TILE_WRITE_KEY_ID", "").strip():
        return "uploads need the tile key (TILE_WRITE_KEY_ID, TILE_WRITE_SECRET) to write"
    if not _endpoint():
        return "uploads need TILE_WRITE_ENDPOINT"
    if not _read_key()[0]:
        return "uploads need a read key (UPLOAD_READ_KEY_ID, UPLOAD_READ_SECRET)"
    return None


def enabled() -> bool:
    """Whether the private upload store is offered."""
    return _requested() and problem() is None


def enabled_for(caller: str) -> bool:
    return problem() is None if _goes_public(caller) else enabled()


# ---------------------------------------------------------------------------
# Connections
# ---------------------------------------------------------------------------

def _connection(extensions, extra_dirs) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:", config=connect_config())
    con.sql(disable_persistent_secrets_sql())
    for ext in extensions:
        con.sql(f"LOAD {ext}")
    mem = memory_limit_sql()
    if mem:
        con.sql(mem)
    for stmt in spill_sql():
        con.sql(stmt)
    con.sql("SET preserve_insertion_order=false")
    return con


def _parse_connection(workdir: str) -> duckdb.DuckDBPyConnection:
    """For parsing the uploaded file: no key, and only `workdir` readable."""
    con = _connection(("spatial", "h3"), ())
    lock_down(con, extra_dirs=(workdir,))
    return con


def _writer_connection(workdir: str) -> duckdb.DuckDBPyConnection:
    """For writing UPLOAD_BASE: only the tile key, scoped to it. Never runs
    caller SQL, and reads only the parquet the parse step wrote."""
    base = upload_base()
    con = _connection(("httpfs",), ())
    if base.startswith("s3://"):
        con.sql(_key_secret_sql(
            "upload_write",
            os.environ.get("TILE_WRITE_KEY_ID", "").strip(),
            os.environ.get("TILE_WRITE_SECRET", "").strip(),
            base + "/",
        ))
    lock_down(con, extra_dirs=(workdir, base))
    return con


def _public_writer_connection(workdir: str) -> duckdb.DuckDBPyConnection:
    """For writing PUBLIC_UPLOAD_BASE: no server key, the default S3 secret only."""
    con = _connection(("httpfs",), ())
    con.sql(default_s3_secret_sql())
    lock_down(con, extra_dirs=(workdir, public_upload_base()))
    return con


def _write_credentials() -> tuple[str, ...]:
    return tuple(v for v in (os.environ.get("TILE_WRITE_KEY_ID", "").strip(),
                             os.environ.get("TILE_WRITE_SECRET", "").strip()) if v)


def _redact(text: str) -> str:
    for value in (*_write_credentials(), *read_credentials()):
        text = text.replace(value, "[redacted]")
    return text


# ---------------------------------------------------------------------------
# Conversion
# ---------------------------------------------------------------------------

def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def detect_format(data: bytes) -> str:
    """'parquet' or 'geojson', by content. Raises UploadError otherwise."""
    if data[:4] == b"PAR1" and data[-4:] == b"PAR1":
        return "parquet"
    head = data[:64].lstrip()
    if head.startswith(b"\xef\xbb\xbf"):
        head = head[3:].lstrip()
    if head.startswith(b"{"):
        return "geojson"
    raise UploadError("Send GeoJSON, GeoParquet or parquet.", status=415)


def _source_sql(fmt: str, path: str) -> str:
    if fmt == "parquet":
        return f"SELECT * FROM read_parquet('{sql_quote(path)}')"
    return f"SELECT * FROM ST_Read('{sql_quote(path)}', allowed_drivers=['GeoJSON'])"


def convert_sql(con, fmt: str, src_path: str, out_path: str) -> None:
    """Write the converted table to `out_path` (local parquet)."""
    con.sql(f"CREATE TEMP TABLE src AS {_source_sql(fmt, src_path)}")
    columns = con.sql("DESCRIBE src").fetchall()
    geoms = [c[0] for c in columns if str(c[1]).upper().startswith("GEOMETRY")]
    out = f"'{sql_quote(out_path)}'"
    if not geoms:
        con.sql(f"COPY src TO {out} (FORMAT parquet, COMPRESSION zstd)")
        return
    g = _ident(geoms[0])
    others = [c[0] for c in columns if c[0] != geoms[0] and c[0] not in ("h0", "h8", "h10", "OGC_FID")]
    attrs = "".join(f"{_ident(c)}, " for c in others)
    cells = (f"h3_cell_to_parent(h10, 0) AS h0, h3_cell_to_parent(h10, 8) AS h8, h10")
    con.sql(f"""
        CREATE TEMP TABLE feat AS
        SELECT row_number() OVER () AS feature, {attrs}{g} AS g FROM src
    """)
    con.sql(f"""
        COPY (
          WITH parts AS (
            SELECT feature, {attrs}unnest(ST_Dump(g)) AS d
            FROM feat WHERE ST_GeometryType(g) IN ('POLYGON', 'MULTIPOLYGON')
          ),
          numbered AS (
            SELECT feature, {attrs}row_number() OVER (PARTITION BY feature ORDER BY d.path) AS part, d.geom AS pg
            FROM parts
          ),
          filled AS (
            SELECT feature, {attrs}part,
                   h3_polygon_wkt_to_cells(ST_AsText(pg), {FILL_RES}) AS cs,
                   ST_PointOnSurface(pg) AS c
            FROM numbered
          ),
          poly AS (
            SELECT feature, {attrs}part, NULL::BLOB AS geometry,
                   unnest(CASE WHEN len(cs) > 0 THEN cs
                               ELSE [h3_latlng_to_cell(ST_Y(c), ST_X(c), {FILL_RES})] END) AS h10
            FROM filled
          ),
          pts AS (
            SELECT feature, {attrs}NULL::BIGINT AS part, ST_AsWKB(g)::BLOB AS geometry,
                   h3_latlng_to_cell(ST_Y(g), ST_X(g), {FILL_RES}) AS h10
            FROM feat WHERE ST_GeometryType(g) = 'POINT'
          ),
          rest AS (
            SELECT feature, {attrs}NULL::BIGINT AS part, ST_AsWKB(g)::BLOB AS geometry,
                   NULL::UBIGINT AS h10
            FROM feat
            WHERE g IS NULL OR ST_GeometryType(g) NOT IN ('POINT', 'POLYGON', 'MULTIPOLYGON')
          ),
          allrows AS (
            SELECT * FROM poly UNION ALL BY NAME SELECT * FROM pts
            UNION ALL BY NAME SELECT * FROM rest
          )
          SELECT * EXCLUDE (h10), {cells} FROM allrows ORDER BY h0, h8, h10
        ) TO {out} (FORMAT parquet, COMPRESSION zstd)
    """)


def _describe(con, path: str) -> dict:
    p = f"'{sql_quote(path)}'"
    rows = first_row(con.sql(f"SELECT sum(num_rows) FROM parquet_file_metadata({p})"))[0]
    cols = con.sql(f"DESCRIBE SELECT * FROM read_parquet({p})").fetchall()
    return {"path": path, "rows": int(rows or 0),
            "columns": [{"name": c[0], "type": str(c[1])} for c in cols]}


def _exists(con, path: str) -> bool:
    """Whether `path` is already stored.

    On S3, glob() of a path with no wildcard does not check the object: it
    returns the path whether or not it exists. A trailing wildcard makes it
    list the prefix, which returns only keys that exist.
    """
    rows = con.sql(f"SELECT file FROM glob('{sql_quote(path)}*')").fetchall()
    return any(r[0] == path for r in rows)


def store_upload(caller: str, data: bytes) -> dict:
    """Store `data` for `caller`; return {path, rows, columns, existed}.

    Raises UploadError for a refused upload.
    """
    if not enabled_for(caller):
        raise UploadError("Uploads are not offered on this server.", status=404)
    if not caller or not _CALLER.fullmatch(caller):
        raise UploadError("Uploads need a named token.", status=403)
    if not data:
        raise UploadError("The upload is empty.")
    if len(data) > max_upload_bytes():
        raise UploadError(f"The upload is larger than {max_upload_bytes()} bytes.", status=413)
    fmt = detect_format(data)
    public = _goes_public(caller)
    if public:
        path = f"{public_upload_base()}/{caller}/{secrets.token_hex(32)}.parquet"
    else:
        path = f"{caller_prefix(caller)}{hashlib.sha256(data).hexdigest()}.parquet"
    if "://" not in path:
        os.makedirs(os.path.dirname(path), exist_ok=True)

    workdir = tempfile.mkdtemp(prefix="upload-")
    try:
        writer = _public_writer_connection(workdir) if public else _writer_connection(workdir)
        try:
            if not public and _exists(writer, path):
                return {**_describe(writer, path), "existed": True}
            src = os.path.join(workdir, "src." + ("parquet" if fmt == "parquet" else "geojson"))
            out = os.path.join(workdir, "out.parquet")
            with open(src, "wb") as f:
                f.write(data)
            parser = _parse_connection(workdir)
            try:
                convert_sql(parser, fmt, src, out)
            except duckdb.Error as e:
                raise UploadError(f"Could not read the file: {type(e).__name__}: {str(e)[:500]}")
            finally:
                parser.close()
            writer.sql(f"COPY (SELECT * FROM read_parquet('{sql_quote(out)}')) "
                       f"TO '{sql_quote(path)}' (FORMAT parquet, COMPRESSION zstd)")
            return {**_describe(writer, path), "existed": False}
        except duckdb.Error as e:
            raise UploadError(_redact(f"Could not store the upload: {type(e).__name__}: {e}"),
                              status=502)
        finally:
            writer.close()
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
