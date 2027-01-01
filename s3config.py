"""Deployment-level S3 configuration: the default backend and the source registry.

Single source of truth (#268/#271/#264) for everything that maps dataset hrefs to
DuckDB S3 access, consumed by the query engine (server.get_isolated_db and the
https→s3 rewrite of caller SQL) and the tile subsystem
(tiles.db.build_tile_connection):

- **Default backend** — one env surface (S3_DEFAULT_ENDPOINT / S3_DEFAULT_URL_STYLE /
  S3_DEFAULT_USE_SSL) for the unscoped `s3` secret, so repointing a deployment at
  another backend (MinIO, source.coop, ...) covers query AND hex tiles.

- **Source registry** — data-driven routing for every *known* non-default source
  (#264). Each entry can carry:
    name                 registry key; sanitized into the DuckDB secret name
    https_prefix         hrefs starting with this are rewritten to s3_prefix
    s3_prefix            replacement prefix (s3:// form DuckDB can glob)
    secret               when set, a prefix-scoped DuckDB secret is created on
                         every connection: {endpoint, scope, region?, url_style?,
                         use_ssl?, key_id?, secret?, key_id_file?,
                         secret_file?}. key_id_file/secret_file name files
                         under KEY_FILE_ROOT holding the pair, read on every
                         use (#639); see resolve_key_pair.
    callers              optional list of token names (#583). The secret then
                         goes only on query connections for those callers, and
                         never on the shared tile connections; it must have a
                         scope. Without `callers`, every connection gets the
                         secret.
  Built-ins cover the NRP Ceph endpoint (rewrite only; no secret of its own —
  its paths route via the default `s3` secret) and the
  anonymous source.coop mirror (gateway rewrite + scoped `source_coop` secret).

  Deployments extend/override via the S3_SOURCES env var: a JSON list of entries,
  merged over the built-ins by name ("disabled": true removes one). Example:
    S3_SOURCES='[{"name": "campus_minio",
                  "https_prefix": "https://minio.example.edu/",
                  "s3_prefix": "s3://",
                  "secret": {"endpoint": "minio.example.edu",
                             "scope": "s3://mirror-data"}}]'

The fully STAC-native end state carries endpoint/routing on the asset itself
(storage extension); this registry is the server-side stand-in until then.
"""
import json
import os
import re
import sys
from urllib.parse import quote


def sql_quote(value: str) -> str:
    """Escape a value for embedding in a single-quoted SQL string literal.

    Secret parameters are interpolated into CREATE SECRET statements; a stray
    quote would otherwise break the statement — and the resulting parser error
    can echo the statement (credentials included) back to the caller (#271).
    """
    return (value or "").replace("'", "''")


def default_endpoint() -> str:
    """The deployment's default S3 endpoint (bare host, no scheme).

    Unset = the NRP Ceph internal endpoint (back-compat)."""
    return os.environ.get("S3_DEFAULT_ENDPOINT", "rook-ceph-rgw-nautiluss3.rook")


def infer_use_ssl(endpoint: str) -> str:
    """In-cluster rook endpoints are plain http; everything else defaults to SSL."""
    return "false" if endpoint.startswith("rook") else "true"


def default_s3_secret_sql(name: str = "s3") -> str:
    """CREATE SECRET statement for the deployment's default (anonymous) S3 backend.

    Env is read at call time, not import time, so per-request connections pick
    up changes without a restart and tests can monkeypatch. USE_SSL is inferred
    from the endpoint unless S3_DEFAULT_USE_SSL overrides it.
    """
    endpoint = default_endpoint()
    url_style = os.environ.get("S3_DEFAULT_URL_STYLE", "path")
    use_ssl = (
        os.environ.get("S3_DEFAULT_USE_SSL") or infer_use_ssl(endpoint)
    ).strip().lower()
    return (
        f"CREATE OR REPLACE SECRET {name} ("
        f"TYPE S3, KEY_ID '', SECRET '', "
        f"ENDPOINT '{sql_quote(endpoint)}', URL_STYLE '{sql_quote(url_style)}', "
        f"USE_SSL '{sql_quote(use_ssl)}')"
    )


def default_object_url(uri: str) -> str:
    """The http(s) URL of an s3:// object on the default backend, for a plain
    anonymous request. Follows the same settings as default_s3_secret_sql()."""
    bucket, _, key = uri.removeprefix("s3://").partition("/")
    endpoint = default_endpoint()
    use_ssl = (os.environ.get("S3_DEFAULT_USE_SSL") or infer_use_ssl(endpoint)).strip().lower()
    scheme = "http" if use_ssl == "false" else "https"
    path = quote(key, safe="/")
    if os.environ.get("S3_DEFAULT_URL_STYLE", "path") == "vhost":
        return f"{scheme}://{bucket}.{endpoint}/{path}"
    return f"{scheme}://{endpoint}/{bucket}/{path}"


# -------------------------------------------------------------------------
# Source registry
# -------------------------------------------------------------------------
def _builtin_sources() -> list[dict]:
    # Computed per call (not module-level), so env changes and test monkeypatching
    # take effect.
    return [
        {
            # Primary NRP Ceph. The STAC catalog publishes external SSL hrefs;
            # rewriting strips the host so DuckDB can glob, and paths then route
            # via the deployment-default `s3` secret (internal endpoint in-cluster)
            # — which is why this entry has no secret of its own.
            "name": "nrp_ceph",
            "https_prefix": "https://s3-west.nrp-nautilus.io/",
            "s3_prefix": "s3://",
        },
        {
            # Anonymous source.coop mirror (#260). STAC entries publish assets
            # under the data.source.coop HTTPS gateway, which cannot list/glob;
            # the AWS-bucket form can. The bucket name is endpoint-unique, so the
            # prefix-scoped secret routes it unambiguously alongside Ceph paths.
            "name": "source_coop",
            "https_prefix": "https://data.source.coop/",
            "s3_prefix": "s3://us-west-2.opendata.source.coop/",
            "secret": {
                "endpoint": "s3.us-west-2.amazonaws.com",
                "region": "us-west-2",
                "scope": "s3://us-west-2.opendata.source.coop",
            },
        },
    ]


# Env vars holding registry entries, merged in this order. S3_SOURCES_PRIVATE
# has the same format and is meant to be set from a Secret, so a private
# source's bucket, host and key stay out of a public manifest (#583).
_SOURCE_ENVS = ("S3_SOURCES", "S3_SOURCES_PRIVATE")


def get_sources() -> list[dict]:
    """The active source registry: built-ins merged with the S3_SOURCES and
    S3_SOURCES_PRIVATE env JSON, in that order.

    Env entries merge over built-ins by name (top-level keys replace; new names
    append; {"disabled": true} removes). A malformed value is reported and
    ignored rather than taking the server down. Parsed per call — the inputs are
    tiny and this keeps env changes and tests cheap and correct. Entries may
    hold keys, so warnings never echo them.
    """
    sources = {s["name"]: s for s in _builtin_sources()}
    for var in _SOURCE_ENVS:
        raw = os.environ.get(var, "").strip()
        if not raw:
            continue
        try:
            for entry in json.loads(raw):
                name = entry.get("name")
                if not name:
                    print(f"⚠️ {var} entry without a name skipped", file=sys.stderr)
                    continue
                if entry.get("disabled"):
                    sources.pop(name, None)
                    continue
                sources[name] = {**sources.get(name, {}), **entry}
        except json.JSONDecodeError as e:
            # A decode error gives a position, never the text around it.
            print(f"⚠️ {var} is not valid JSON — ignored: {e}", file=sys.stderr)
        except Exception as e:
            print(f"⚠️ {var} is not a list of entries — ignored: {type(e).__name__}", file=sys.stderr)
    return list(sources.values())


def rewrite_href(href: str) -> str:
    """Registry-driven https→s3 prefix rewrite for data access (read_parquet).

    Returns the href unchanged when no source matches — unknown hosts pass
    through, they are never guessed at (see route_hint for the advisory path).
    """
    for src in get_sources():
        hp, sp = src.get("https_prefix"), src.get("s3_prefix")
        if hp and sp and href.startswith(hp):
            return sp + href[len(hp):]
    return href


def rewrite_sql_hrefs(sql: str) -> tuple[str, int]:
    """Rewrite registered https prefixes to s3:// in a SQL string (#528).

    A model that takes a path from any STAC client gets the published https
    href, and DuckDB cannot glob over https (`h0=*`) or route it to the
    deployment's secret. This applies `rewrite_href` to every string literal
    that starts with a registered https prefix, so such paths work as-is.
    Only a literal's start is matched ('https://…), never text elsewhere.
    Returns the SQL and the number of rewrites.
    """
    total = 0
    for src in get_sources():
        hp, sp = src.get("https_prefix"), src.get("s3_prefix")
        if not (hp and sp):
            continue
        sql, n = re.subn("'" + re.escape(hp), lambda _m, sp=sp: "'" + sp, sql)
        total += n
    return sql, total


# Virtual-hosted AWS S3: BUCKET.s3.amazonaws.com or BUCKET.s3.REGION.amazonaws.com.
_VHOST_S3 = re.compile(r"^(?P<bucket>[^/]+?)\.(?P<endpoint>s3(?:[.-][a-z0-9-]+)?\.amazonaws\.com)$")


# Hosts a caller may name as `s3_endpoint` on the `query` tool. The endpoint
# decides where an s3:// read actually goes, so an unchecked one would let a
# caller point the server at any host it can reach, including in-cluster
# services. Exact host names only: no scheme, port or path.
_CLIENT_ENDPOINTS = (
    "s3-west.nrp-nautilus.io",    # NRP Ceph, external; the default for caller keys
    "s3.carlboettiger.info",      # lab mirror (RustFS since 2026-11-18) and private buckets
    "minio.carlboettiger.info",   # alias of s3.carlboettiger.info, kept for old links
)
_AWS_S3_HOST = re.compile(r"s3(?:[.-][a-z0-9-]+)?\.amazonaws\.com")


def allowed_client_endpoints() -> set[str]:
    """Exact hosts accepted as `s3_endpoint`: the built-ins above, the deployment
    default, every registry source's secret endpoint, and S3_ALLOWED_ENDPOINTS
    (comma-separated). Standard AWS S3 hosts are accepted separately."""
    hosts = {h.lower() for h in _CLIENT_ENDPOINTS}
    hosts.add(default_endpoint().lower())
    for src in get_sources():
        endpoint = (src.get("secret") or {}).get("endpoint")
        if endpoint:
            hosts.add(endpoint.strip().lower())
    extra = os.environ.get("S3_ALLOWED_ENDPOINTS", "")
    hosts.update(h.strip().lower() for h in extra.split(",") if h.strip())
    return hosts


def bare_endpoint(endpoint: str | None) -> str | None:
    """`https://host/` as `host`, the form DuckDB's ENDPOINT takes (#669).
    Only https is dropped: an http:// endpoint is still refused, since it asks
    for a plain connection. The result still has to pass check_client_endpoint."""
    if endpoint is None:
        return None
    endpoint = endpoint.strip()
    if endpoint[:8].lower() == "https://":
        endpoint = endpoint[8:].removesuffix("/")
    return endpoint


def check_client_endpoint(endpoint: str) -> None:
    """Raise ValueError unless `endpoint` is an S3 host this server accepts."""
    host = (endpoint or "").strip().lower()
    if host in allowed_client_endpoints() or _AWS_S3_HOST.fullmatch(host):
        return
    raise ValueError(
        f"s3_endpoint {endpoint!r} is not an S3 endpoint this server accepts. "
        f"Use a bare host name such as s3-west.nrp-nautilus.io; ask the server's "
        f"operators to add another (S3_ALLOWED_ENDPOINTS)."
    )


def _secret_identifier(name: str) -> str:
    """Sanitize a registry name into a DuckDB identifier for CREATE SECRET."""
    ident = re.sub(r"[^A-Za-z0-9_]", "_", name)
    return ident if not ident[:1].isdigit() else f"s_{ident}"


def granted_callers(src: dict) -> list[str] | None:
    """The token names a registry entry is granted to, or None for every caller.

    An entry without `callers` is for every connection, as before #583. A
    `callers` that is not a list of names grants nobody: a typo must not open
    a private bucket to every caller (a bare string would otherwise match by
    substring).
    """
    if "callers" not in src:
        return None
    callers = src["callers"]
    if isinstance(callers, list) and all(isinstance(c, str) and c for c in callers):
        return callers
    print(f"⚠️ S3_SOURCES entry {src.get('name')!r}: `callers` must be a list of "
          f"token names; it is granted to nobody", file=sys.stderr)
    return []


# -------------------------------------------------------------------------
# Key pairs read from files (#639)
# -------------------------------------------------------------------------
# A Kubernetes Secret mounted as a volume is updated in place after a rotation,
# so reading the files on every use picks up a new pair with no restart.
_DEFAULT_KEY_FILE_ROOT = "/etc/mcp-sources"


class KeyFileError(Exception):
    """A key file named by a source or tile store could not be read. The
    message never holds the file's contents."""


def key_file_root() -> str:
    """The only directory key files may be read from (KEY_FILE_ROOT)."""
    return os.environ.get("KEY_FILE_ROOT", "").strip() or _DEFAULT_KEY_FILE_ROOT


def read_key_file(path) -> str:
    """The stripped contents of a key file under key_file_root().

    The resolved path must stay under the root, so a configuration cannot name
    some other file in the pod (a service-account token, say) and send it to an
    endpoint as a key. Kubelet's `..data` symlinks resolve inside the mount.
    """
    if not isinstance(path, str) or not path.strip():
        raise KeyFileError("a key file path is empty")
    root = os.path.realpath(key_file_root())
    real = os.path.realpath(path.strip())
    if os.path.commonpath([root, real]) != root:
        raise KeyFileError(f"a key file is outside {key_file_root()}")
    try:
        with open(real, encoding="utf-8") as f:
            value = f.read().strip()
    except (OSError, UnicodeDecodeError) as e:
        raise KeyFileError(f"a key file could not be read ({type(e).__name__})") from None
    if not value:
        raise KeyFileError("a key file is empty")
    return value


def resolve_key_pair(sec: dict) -> dict:
    """A copy of `sec` with key_id/secret read from key_id_file/secret_file.

    An entry naming files uses them and nothing else; one without keeps its
    inline values. Raises KeyFileError when a named file cannot be read.
    """
    if not sec.get("key_id_file") and not sec.get("secret_file"):
        return sec
    out = {k: v for k, v in sec.items() if k not in ("key_id_file", "secret_file")}
    out["key_id"] = read_key_file(sec.get("key_id_file"))
    out["secret"] = read_key_file(sec.get("secret_file"))
    return out


# An endpoint that can never resolve (RFC 6761). A granted source whose key
# cannot be read gets a secret with this endpoint over its scope, so its paths
# fail there instead of falling to the anonymous default secret (#639).
UNAVAILABLE_ENDPOINT = "key-unavailable.invalid"


def _secret_stmt(src: dict) -> str | None:
    """The CREATE SECRET statement for one registry entry, or None if it has none.

    All values are quote-escaped; USE_SSL is inferred from the endpoint unless
    the entry says otherwise. Raises KeyFileError when the entry names key
    files that cannot be read.
    """
    sec = src.get("secret")
    if not sec or not sec.get("endpoint"):
        return None
    sec = resolve_key_pair(sec)
    use_ssl = str(sec.get("use_ssl", infer_use_ssl(sec["endpoint"]))).strip().lower()
    parts = [
        "TYPE S3",
        f"KEY_ID '{sql_quote(sec.get('key_id', ''))}'",
        f"SECRET '{sql_quote(sec.get('secret', ''))}'",
        f"ENDPOINT '{sql_quote(sec['endpoint'])}'",
        f"URL_STYLE '{sql_quote(sec.get('url_style', 'path'))}'",
        f"USE_SSL '{sql_quote(use_ssl)}'",
    ]
    if sec.get("region"):
        parts.append(f"REGION '{sql_quote(sec['region'])}'")
    if sec.get("scope"):
        parts.append(f"SCOPE '{sql_quote(sec['scope'])}'")
    return (
        f"CREATE OR REPLACE SECRET {_secret_identifier(src['name'])} ("
        + ", ".join(parts)
        + ")"
    )


def source_secret_sql() -> list[str]:
    """CREATE SECRET statements for the registry sources granted to every caller.

    Run on every DuckDB connection (query workers, tiles, markers) so scoped
    routing is identical everywhere. Entries with `callers` are left out: they
    go only on a query connection for one of those callers (granted_secret_sql).
    Shared connections, which serve every caller and write public tiles, never
    hold them.
    """
    stmts = []
    for src in get_sources():
        if granted_callers(src) is None:
            try:
                stmt = _secret_stmt(src)
            except KeyFileError as e:
                print(f"⚠️ S3_SOURCES entry {src.get('name')!r} skipped: {e}", file=sys.stderr)
                continue
            if stmt:
                stmts.append(stmt)
    return stmts


def _granted_sources(caller: str) -> list[dict]:
    """The scoped registry entries granted to `caller`; [] for an empty caller."""
    if not caller:
        return []
    out = []
    for src in get_sources():
        callers = granted_callers(src)
        if callers is None or caller not in callers:
            continue
        if not (src.get("secret") or {}).get("scope"):
            # Unscoped, it would compete with the default `s3` secret for
            # every path, a tie DuckDB breaks arbitrarily (#271).
            print(f"⚠️ S3_SOURCES entry {src.get('name')!r} has `callers` but no "
                  f"secret.scope; it is not granted", file=sys.stderr)
            continue
        out.append(src)
    return out


def _unavailable_stmt(src: dict) -> str:
    """A secret over the source's scope that can reach no host."""
    return (
        f"CREATE OR REPLACE SECRET {_secret_identifier(src['name'])} ("
        f"TYPE S3, KEY_ID '', SECRET '', ENDPOINT '{UNAVAILABLE_ENDPOINT}', "
        f"URL_STYLE 'path', USE_SSL 'true', "
        f"SCOPE '{sql_quote(src['secret']['scope'])}')"
    )


def granted_secret_sql(caller: str) -> list[str]:
    """CREATE SECRET statements for the registry sources granted to `caller`,
    the name of the bearer token that authorised the request (#583).

    Empty for an empty caller (auth off, or an exempt route). A source whose
    key files cannot be read gets a secret that reaches no host, never none:
    without one its paths would go to the anonymous default secret (#639).
    """
    stmts = []
    for src in _granted_sources(caller):
        try:
            stmt = _secret_stmt(src)
        except KeyFileError as e:
            print(f"⚠️ Granted source {src.get('name')!r} unavailable: {e}", file=sys.stderr)
            stmt = _unavailable_stmt(src)
        if stmt:
            stmts.append(stmt)
    return stmts


def unavailable_source_error(caller: str, sql: str) -> str | None:
    """A plain refusal when `sql` names a path in a source granted to `caller`
    whose key files cannot be read, else None (#639). Names the source, never
    a file path or its contents."""
    for src in _granted_sources(caller):
        scope = src["secret"]["scope"].rstrip("/")
        if scope not in sql:
            continue
        try:
            resolve_key_pair(src["secret"])
        except KeyFileError:
            return (f"SQL Error: the private source {src['name']!r} is unavailable on this "
                    f"server: its key could not be read. Ask the server's operators.")
    return None


def granted_credentials(caller: str) -> tuple[str, ...]:
    """Key IDs and secrets of the registry sources granted to `caller`, for
    redaction: an S3 error can repeat the key ID, and that text reaches the
    model (#583). Read from key files where an entry names them."""
    values = []
    for src in _granted_sources(caller):
        try:
            sec = resolve_key_pair(src.get("secret") or {})
        except KeyFileError:
            continue  # nothing of it reaches a connection
        values += [sec.get("key_id") or "", sec.get("secret") or ""]
    return tuple(v for v in values if v)
