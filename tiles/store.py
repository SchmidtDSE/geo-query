"""Where a caller's hex tiles live, and who may read them (#583).

The public store is the deployment's TILE_BUCKET_BASE, served at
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
- `url_base` is where the app's browser fetches tiles: the app's own proxy,
  which adds its token. Defaults to MCP_PUBLIC_BASE_URL.

Private tiles are served at /tiles/hex-<caller>/<hash>/..., only to requests
authorised by that caller's token. A caller with grants and no store cannot
build tiles: register_hex_tiles refuses rather than fall back to the public
store.
"""
import json
import os
import re
import sys
from dataclasses import dataclass

from s3config import get_sources, granted_callers, infer_use_ssl, sql_quote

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
    secret: tuple = ()      # private store key, as sorted (name, value) pairs

    @property
    def private(self) -> bool:
        return bool(self.owner)

    def output_uri(self, h: str) -> str:
        return f"{self.base}/hex/{h}/"

    def tile_url_template(self, h: str) -> str:
        return f"{self.url_base}/tiles/{self.namespace}/{h}/{{z}}/{{x}}/{{y}}.pbf"

    def secret_sql(self) -> str | None:
        """CREATE SECRET for a private store's key, scoped to its base."""
        if not self.private:
            return None
        sec = dict(self.secret)
        endpoint = sec.get("endpoint", "")
        if not endpoint:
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


def public_store() -> TileStore:
    base = os.environ.get("TILE_BUCKET_BASE", "s3://public-output").rstrip("/")
    return TileStore(namespace=PUBLIC_NAMESPACE, base=base, url_base=_public_base_url())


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
    """The private store configured for `owner`, or None."""
    if not owner or not _OWNER.fullmatch(owner):
        return None
    cfg = _configured().get(owner)
    if not isinstance(cfg, dict) or not str(cfg.get("base", "")).strip():
        return None
    base = str(cfg["base"]).strip().rstrip("/")
    secret = tuple(sorted(
        (k, str(v)) for k, v in cfg.items()
        if k in ("endpoint", "key_id", "secret", "region", "url_style", "use_ssl") and v is not None
    ))
    url_base = str(cfg.get("url_base") or _public_base_url()).rstrip("/")
    return TileStore(namespace=_PRIVATE_PREFIX + owner, base=base, url_base=url_base,
                     owner=owner, secret=secret)


def has_grants(caller: str) -> bool:
    """True when any registry source is granted to `caller`."""
    if not caller:
        return False
    for src in get_sources():
        callers = granted_callers(src)
        if callers is not None and caller in callers:
            return True
    return False


def store_for_caller(caller: str) -> TileStore:
    """The store a caller's hex tile builds and status polls use.

    Raises TileStoreError for a caller with grants and no private store, so its
    tiles never fall back to the public bucket.
    """
    store = private_store(caller)
    if store is not None:
        return store
    if has_grants(caller):
        raise TileStoreError(
            "Hex tiles are not available to this app on this server: it reads private "
            "data, and no private tile store is configured for it. Ask the server's "
            "operators to add one (TILE_STORES)."
        )
    return public_store()


def store_for_namespace(namespace: str) -> TileStore | None:
    """The store a /tiles/<namespace>/... URL names, or None if it names none."""
    if namespace == PUBLIC_NAMESPACE:
        return public_store()
    if namespace.startswith(_PRIVATE_PREFIX):
        return private_store(namespace[len(_PRIVATE_PREFIX):])
    return None
