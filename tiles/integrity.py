"""Signed tileset metadata and the check that a tileset's files are intact.

Public tilesets live in a bucket that accepts anonymous writes and expires its
objects (#685), so before one is reused or served the server confirms that it
is still what was built:

- metadata.json lists every parquet file of the tileset with its ETag. Files
  are always read by these names, never by a glob: the bucket cannot be listed
  anonymously, and a glob would also pick up a file someone else added.
- metadata.json, lock.json and failed.json are signed with a key derived from
  TILE_NAME_KEY, so a changed ETag list (or an invented failure message, which
  a model would read) is ignored. The signature covers the object's path, so a
  file copied from another tileset does not pass. Without TILE_NAME_KEY
  nothing is signed, and the ETags catch only expiry and accidents.

A store written only with the server's own key (tiles.store.keyed) needs none
of that, so its files are only checked for existence, against expiry rules (#680).
"""
import concurrent.futures
import hashlib
import hmac
import json
import os
import threading
import time

import duckdb
import httpx

from s3config import default_object_url
from tiles.store import keyed, public_store

SIGNATURE_FIELD = "sig"

# How long a file whose ETag matched is served without asking again.
_VERIFY_SECONDS = float(os.environ.get("TILE_VERIFY_SECONDS", "60"))
_HEAD_WORKERS = 32
_HEAD_ATTEMPTS = 3
_VERIFIED_MAX = 50_000


class StorageUnavailable(Exception):
    """Storage gave no usable answer, so nothing is known about the files."""


# ---------------------------------------------------------------------------
# Signatures
# ---------------------------------------------------------------------------

def derived_key(purpose: bytes) -> bytes:
    """A key for one purpose, derived from TILE_NAME_KEY; b"" when it is unset."""
    key = os.environ.get("TILE_NAME_KEY", "").strip()
    if not key:
        return b""
    return hmac.new(key.encode("utf-8"), purpose, hashlib.sha256).digest()


def _signing_key() -> bytes:
    return derived_key(b"tile-marker-signature-v1")


def is_signed_location(uri: str) -> bool:
    """True when JSON at `uri` must carry this deployment's signature: it is in
    a public store that others can write, and there is a key to sign with."""
    store = public_store()
    return (not keyed(store) and uri.startswith(f"{store.base}/hex/")
            and bool(_signing_key()))


def _signature(uri: str, payload: dict) -> str:
    # Through JSON once, so the text is the same before writing and after reading.
    body = json.dumps(json.loads(json.dumps(payload)), sort_keys=True)
    return hmac.new(_signing_key(), f"{uri}\0{body}".encode("utf-8"), hashlib.sha256).hexdigest()


def sign(uri: str, payload: dict) -> dict:
    """`payload` as it should be written at `uri`."""
    if not is_signed_location(uri):
        return payload
    return {**payload, SIGNATURE_FIELD: _signature(uri, payload)}


def verified_payload(uri: str, payload) -> dict | None:
    """`payload` as read from `uri` without its signature, or None if it should
    be signed and is not signed correctly."""
    if not isinstance(payload, dict):
        return None
    body = {k: v for k, v in payload.items() if k != SIGNATURE_FIELD}
    if is_signed_location(uri):
        sig = payload.get(SIGNATURE_FIELD)
        if not isinstance(sig, str) or not sig.isascii():
            return None
        if not hmac.compare_digest(sig, _signature(uri, body)):
            return None
    return body


# ---------------------------------------------------------------------------
# File tags
# ---------------------------------------------------------------------------

_client = None
_client_lock = threading.Lock()


def _http() -> httpx.Client:
    global _client
    with _client_lock:
        if _client is None:
            _client = httpx.Client(
                timeout=10.0,
                limits=httpx.Limits(max_connections=_HEAD_WORKERS,
                                    max_keepalive_connections=_HEAD_WORKERS))
        return _client


def file_tag(uri: str) -> str | None:
    """The ETag of a public-store file, or None if it does not exist.

    One anonymous HEAD request. A bucket that cannot be listed answers 403 for
    a missing object, so 403 counts as missing. Raises StorageUnavailable when
    storage gives no answer. A local file (tests) gets a tag from its size and
    modification time.
    """
    if not uri.startswith("s3://"):
        try:
            st = os.stat(uri)
        except FileNotFoundError:
            return None
        return f"{st.st_size}-{st.st_mtime_ns}"
    problem = ""
    for attempt in range(_HEAD_ATTEMPTS):
        if attempt:
            time.sleep(0.2 * attempt)
        try:
            r = _http().head(default_object_url(uri))
        except httpx.HTTPError as e:
            problem = type(e).__name__
            continue
        if r.status_code == 200 and r.headers.get("etag"):
            return r.headers["etag"]
        if r.status_code in (403, 404):
            return None
        problem = f"HTTP {r.status_code}"
    raise StorageUnavailable(f"could not check {uri}: {problem}")


def file_tags(uris: list[str]) -> list:
    """file_tag() of each uri, in order, several at a time."""
    if len(uris) <= 1:
        return [file_tag(u) for u in uris]
    with concurrent.futures.ThreadPoolExecutor(min(_HEAD_WORKERS, len(uris))) as pool:
        return list(pool.map(file_tag, uris))


# (uri, etag) -> time.monotonic() of the last match. Only saves repeat HEADs;
# another replica simply asks for itself.
_verified: dict = {}


def _changed(files: dict[str, str | None], max_age: float) -> bool:
    """True if any file is missing or no longer has its recorded ETag."""
    now = time.monotonic()
    todo = [(u, t) for u, t in files.items()
            if now - _verified.get((u, t), float("-inf")) >= max_age]
    for (uri, tag), found in zip(todo, file_tags([u for u, _ in todo])):
        if not tag or found != tag:
            _verified.pop((uri, tag), None)
            return True
        if len(_verified) >= _VERIFIED_MAX:
            _verified.clear()
        _verified[(uri, tag)] = now
    return False


def files_servable(store, output_uri: str, files: dict) -> bool:
    """Whether `files` (name -> ETag, relative to output_uri) may be served.

    Checked for a store others can write. A keyed store's files are trusted.
    """
    if keyed(store):
        return True
    return not _changed({output_uri + n: t for n, t in files.items()}, _VERIFY_SECONDS)


def _listed(con, output_uri: str, files) -> bool:
    """Whether a listing of a keyed store shows every one of `files`."""
    quoted = output_uri.replace("'", "''")
    found = {r[0] for r in con.sql(
        f"SELECT file FROM glob('{quoted}res=*/**/*.parquet')").fetchall()}
    return all(output_uri + n in found for n in files)


def files_present(con, store, output_uri: str, files: dict) -> bool:
    """files_servable() without the memory of earlier checks, and for a keyed
    store too: used after a tile's files failed to read. Raises
    StorageUnavailable when storage gives no answer."""
    if not keyed(store):
        return not _changed({output_uri + n: t for n, t in files.items()}, 0)
    try:
        return _listed(con, output_uri, files)
    except duckdb.Error as e:
        # The type only: an S3 error can carry the key ID.
        raise StorageUnavailable(f"could not list the tileset: {type(e).__name__}") from None


def tileset_intact(con, store, output_uri: str, metadata: dict) -> bool:
    """Whether every file of a built tileset is still there, unchanged.

    `con` must be able to list a keyed store. A tileset from before files
    were recorded counts as not intact, so its next registration rebuilds it.
    """
    files = metadata.get("files")
    if not files:
        return False
    if keyed(store):
        return _listed(con, output_uri, files)
    try:
        return not _changed({output_uri + n: t for n, t in files.items()}, 0)
    except StorageUnavailable:
        return False
