"""Where a caller's hex tiles live, and who may read them (#583).

The public store is the deployment's TILE_BUCKET_BASE (or PUBLIC_TILE_BASE,
see the end), served at
/tiles/hex/<hash>/... to anyone the deployment admits. Nothing about it changes
here.

A caller granted private S3 sources (s3config `callers`) must not write tiles to
the public store: the tiles are aggregates of its private data. Such a caller
gets a private store from TILE_STORES, a JSON object keyed by token name:

    TILE_STORES='{"app-a": {"base": "s3://app-a-private/tiles",
                            "endpoint": "s3.example.org",
                            "key_id": "...", "secret": "...",
                            "url_base": "https://app-a.example.org/mcp"}}'

- `base` holds the pyramids, at <base>/hex/<hash>/.
- `endpoint`, `key_id`, `secret` (and optional `region`, `url_style`,
  `use_ssl`) are a key that can list, read and write `base`. It is scoped to
  `base` and held only by connections that never run caller SQL.
  `key_id_file` and `secret_file` may name files under KEY_FILE_ROOT in place
  of `key_id` and `secret` (#639). They are read on every use, so a rotated
  mounted Secret takes effect with no restart. A store whose files cannot be
  read is refused, never used without its key.
- `url_base` is where the app's browser fetches tiles: the app's own proxy,
  which adds its token. Defaults to MCP_PUBLIC_BASE_URL.

PRIVATE_CALLERS (#692), a comma-separated list of token names, gives the same
treatment to apps behind a login that have no granted source: their tiles and
exports go to a private store, never the public one.

Private tiles are served at /tiles/hex-<caller>/<hash>/..., only to requests
authorised by that caller's token. A private caller with no store cannot
build tiles: register_hex_tiles refuses rather than fall back to the public
store.

A private tile bucket (#594). With TILE_BUCKET_PRIVATE=1, TILE_BUCKET_BASE is a
bucket with no anonymous access, read and written with the tile key
(TILE_WRITE_KEY_ID / TILE_WRITE_SECRET, see tiles.db). The key is held only by
connections that never run caller SQL, including the one that serves public
tiles. A private caller with no TILE_STORES entry then gets a prefix of that
bucket, <TILE_BUCKET_BASE>/private/<caller>/, served only to its token, so no
app needs a bucket or key of its own.

Public tiles outside the private bucket (#685). PUBLIC_TILE_BASE moves only the
public store, for example to s3://public-output: public tiles are then written
anonymously with no key, while owner prefixes, the query cache, uploads and
private exports stay in TILE_BUCKET_BASE. Anyone may be able to write there, so
the tilesets are signed and checked before use (tiles/integrity.py).
"""
import json
import os
import re
import sys
from dataclasses import dataclass

from s3config import (KeyFileError, default_endpoint, get_sources, granted_callers,
                      infer_use_ssl, resolve_key_pair, sql_quote)

PUBLIC_NAMESPACE = "hex"
_PRIVATE_PREFIX = "hex-"
# A token name as it can appear in a URL path segment. Token names are file
# names in a mounted Secret; anything outside this set gets no private store.
_OWNER = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9._-]{0,61}[A-Za-z0-9])?")


class TileStoreError(Exception):
    """The caller may not build or read hex tiles on this server."""


@dataclass(frozen=True)
class TileStore:
    namespace: str          # URL segment: /tiles/<namespace>/<hash>/...
    base: str               # pyramids at <base>/hex/<hash>/
    url_base: str           # origin + prefix of the tile URLs handed out
    owner: str = ""         # token name allowed to read; "" for the public store
    secret: tuple = ()      # the store's key, as sorted (name, value) pairs
    # The store's key is kept off connections that run caller SQL: it is
    # written, read and served only through tiles.db.store_*_connection().
    # True for every private store, and for the public store in a private
    # tile bucket (#594).
    isolated: bool = False

    @property
    def private(self) -> bool:
        return bool(self.owner)

    def output_uri(self, h: str) -> str:
        return f"{self.base}/hex/{h}/"

    def tile_url_template(self, h: str) -> str:
        return f"{self.url_base}/tiles/{self.namespace}/{h}/{{z}}/{{x}}/{{y}}.pbf"

    def secret_sql(self) -> str | None:
        """CREATE SECRET for an isolated store's key, scoped to its base."""
        if not self.isolated:
            return None
        sec = dict(self.secret)
        endpoint = sec.get("endpoint", "")
        if not endpoint or not sec.get("key_id"):
            return None  # a local base (tests) needs no key
        use_ssl = str(sec.get("use_ssl", infer_use_ssl(endpoint))).strip().lower()
        parts = [
            "TYPE S3",
            f"KEY_ID '{sql_quote(sec.get('key_id', ''))}'",
            f"SECRET '{sql_quote(sec.get('secret', ''))}'",
            f"ENDPOINT '{sql_quote(endpoint)}'",
            f"URL_STYLE '{sql_quote(sec.get('url_style', 'path'))}'",
            f"USE_SSL '{sql_quote(use_ssl)}'",
            f"SCOPE '{sql_quote(self.base)}'",
        ]
        if sec.get("region"):
            parts.append(f"REGION '{sql_quote(sec['region'])}'")
        return "CREATE OR REPLACE SECRET tile_store (" + ", ".join(parts) + ")"

    def credentials(self) -> tuple[str, ...]:
        """The key's values, for redacting error text."""
        sec = dict(self.secret)
        return tuple(v for v in (sec.get("key_id"), sec.get("secret")) if v)


def _public_base_url() -> str:
    return os.environ.get("MCP_PUBLIC_BASE_URL", "https://duckdb-mcp.nrp-nautilus.io").rstrip("/")


def tile_bucket_private() -> bool:
    """True when TILE_BUCKET_BASE is a private bucket (TILE_BUCKET_PRIVATE=1)."""
    return os.environ.get("TILE_BUCKET_PRIVATE", "").strip().lower() in ("1", "true", "yes")


def _bucket_base() -> str:
    return os.environ.get("TILE_BUCKET_BASE", "s3://public-output").rstrip("/")


def _bucket_key() -> tuple:
    """The tile key (TILE_WRITE_*), as TileStore.secret pairs; () if unset."""
    key_id = os.environ.get("TILE_WRITE_KEY_ID", "").strip()
    if not key_id:
        return ()
    endpoint = os.environ.get("TILE_WRITE_ENDPOINT", "").strip() or default_endpoint()
    sec = {
        "endpoint": endpoint,
        "key_id": key_id,
        "secret": os.environ.get("TILE_WRITE_SECRET", "").strip(),
        "url_style": os.environ.get("TILE_WRITE_URL_STYLE", "path"),
        "use_ssl": (os.environ.get("TILE_WRITE_USE_SSL") or infer_use_ssl(endpoint)).strip().lower(),
    }
    return tuple(sorted(sec.items()))


def tile_bucket_problem() -> str | None:
    """Why TILE_BUCKET_PRIVATE cannot be honoured, or None if it can (#598).

    TILE_BUCKET_PRIVATE is the operator's word that the bucket is private; this
    only catches the plain mistakes, and server.py refuses to start on them.
    Local bases (tests) are allowed. An S3 base needs the tile key, since the
    tile connections hold no other credential for it, and a bucket named
    public-* is refused: by the lab's convention those allow anonymous reads.
    """
    if not tile_bucket_private():
        return None
    base = _bucket_base()
    if "://" not in base:
        return None
    bucket = base.split("://", 1)[1].split("/", 1)[0]
    if bucket.startswith("public-"):
        return (f"TILE_BUCKET_PRIVATE is set but the tile bucket is named {bucket!r}, "
                "and public-* buckets allow anonymous reads")
    if not _bucket_key():
        return ("TILE_BUCKET_PRIVATE is set but no tile key is: set TILE_WRITE_KEY_ID "
                "and TILE_WRITE_SECRET to a key for the tile bucket")
    return None


def _prefixes_allowed() -> bool:
    """Whether owner prefixes may go under TILE_BUCKET_BASE. The server does
    not start when this is false (#598); the check stays as a second guard."""
    return tile_bucket_problem() is None


def public_tile_base() -> str:
    """Where public tiles go: PUBLIC_TILE_BASE, or else TILE_BUCKET_BASE."""
    return os.environ.get("PUBLIC_TILE_BASE", "").strip().rstrip("/") or _bucket_base()


def public_store() -> TileStore:
    if public_tile_base() != _bucket_base():
        return TileStore(namespace=PUBLIC_NAMESPACE, base=public_tile_base(),
                         url_base=_public_base_url())
    return bucket_store()


def keyed(store: TileStore) -> bool:
    """True when `store` is written with a key of the server's (an isolated
    store, or TILE_BUCKET_BASE with TILE_WRITE_KEY_ID set). Otherwise it is
    written anonymously, so others may be able to write there too."""
    return store.isolated or (bool(os.environ.get("TILE_WRITE_KEY_ID", "").strip())
                              and store.base == _bucket_base())


def bucket_store() -> TileStore:
    """TILE_BUCKET_BASE itself, with its key when it is a private bucket."""
    if tile_bucket_private():
        return TileStore(namespace=PUBLIC_NAMESPACE, base=_bucket_base(),
                         url_base=_public_base_url(), secret=_bucket_key(), isolated=True)
    return TileStore(namespace=PUBLIC_NAMESPACE, base=_bucket_base(), url_base=_public_base_url())


def _configured() -> dict:
    raw = os.environ.get("TILE_STORES", "").strip()
    if not raw:
        return {}
    try:
        stores = json.loads(raw)
    except Exception as e:
        print(f"⚠️ TILE_STORES is not valid JSON; no private tile stores: {e}", file=sys.stderr)
        return {}
    if not isinstance(stores, dict):
        print("⚠️ TILE_STORES must be an object keyed by token name; ignored", file=sys.stderr)
        return {}
    return stores


def private_store(owner: str) -> TileStore | None:
    """The private store for `owner`, or None.

    Its TILE_STORES entry if it has one. Otherwise, in a private tile bucket
    (#594), a private caller gets <TILE_BUCKET_BASE>/private/<owner>,
    under the deployment's tile key scoped to that prefix.
    """
    if not owner or not _OWNER.fullmatch(owner):
        return None
    cfg = _configured().get(owner)
    if not isinstance(cfg, dict) or not str(cfg.get("base", "")).strip():
        if tile_bucket_private() and is_private_caller(owner) and _prefixes_allowed():
            return TileStore(namespace=_PRIVATE_PREFIX + owner,
                             base=f"{_bucket_base()}/private/{owner}",
                             url_base=_public_base_url(), owner=owner,
                             secret=_bucket_key(), isolated=True)
        return None
    base = str(cfg["base"]).strip().rstrip("/")
    try:
        cfg = resolve_key_pair(cfg)
    except KeyFileError as e:
        # Without its key the store would be read and written anonymously.
        print(f"⚠️ TILE_STORES entry {owner!r} unavailable: {e}", file=sys.stderr)
        return None
    secret = tuple(sorted(
        (k, str(v)) for k, v in cfg.items()
        if k in ("endpoint", "key_id", "secret", "region", "url_style", "use_ssl") and v is not None
    ))
    url_base = str(cfg.get("url_base") or _public_base_url()).rstrip("/")
    return TileStore(namespace=_PRIVATE_PREFIX + owner, base=base, url_base=url_base,
                     owner=owner, secret=secret, isolated=True)


def has_grants(caller: str) -> bool:
    """True when any registry source is granted to `caller`."""
    if not caller:
        return False
    for src in get_sources():
        callers = granted_callers(src)
        if callers is not None and caller in callers:
            return True
    return False


def private_callers() -> frozenset[str]:
    """PRIVATE_CALLERS: token names of apps whose files must stay behind their
    login, whether or not a private source is granted to them (#692)."""
    raw = os.environ.get("PRIVATE_CALLERS", "")
    return frozenset(name.strip() for name in raw.split(",") if name.strip())


def is_private_caller(caller: str) -> bool:
    """True when `caller` is listed in PRIVATE_CALLERS or has a granted source."""
    return bool(caller) and (caller in private_callers() or has_grants(caller))


def is_public_caller(caller: str) -> bool:
    """True when `caller`'s files may go to public storage: it is not private
    and has no TILE_STORES entry, readable or not."""
    cfg = _configured().get(caller) if caller else None
    own = isinstance(cfg, dict) and bool(str(cfg.get("base", "")).strip())
    return not own and not is_private_caller(caller)


def unknown_private_callers(token_names) -> list[str]:
    """PRIVATE_CALLERS names that are no loaded token: likely a typo, which
    would leave the app it was meant for public."""
    return sorted(private_callers() - set(token_names))


def store_for_caller(caller: str) -> TileStore:
    """The store a caller's hex tile builds and status polls use.

    Raises TileStoreError for a private caller with no private store, so its
    tiles never fall back to the public bucket.
    """
    store = private_store(caller)
    if store is not None:
        return store
    cfg = _configured().get(caller)
    if isinstance(cfg, dict) and str(cfg.get("base", "")).strip():
        # It has a store of its own; never fall back to the public one.
        raise TileStoreError(
            "Hex tiles are not available to this app right now: the key of its private "
            "tile store could not be read. Ask the server's operators."
        )
    if is_private_caller(caller):
        raise TileStoreError(
            "Hex tiles are not available to this app on this server: it is a private "
            "app, and no private tile store is configured for it. Ask the server's "
            "operators to add one (TILE_STORES) or to use a private tile bucket "
            "(TILE_BUCKET_PRIVATE)."
        )
    return public_store()


def store_for_namespace(namespace: str) -> TileStore | None:
    """The store a /tiles/<namespace>/... URL names, or None if it names none."""
    if namespace == PUBLIC_NAMESPACE:
        return public_store()
    if namespace.startswith(_PRIVATE_PREFIX):
        return private_store(namespace[len(_PRIVATE_PREFIX):])
    return None
