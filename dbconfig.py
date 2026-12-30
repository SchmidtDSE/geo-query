"""DuckDB session configuration derived from deployment env.

Companion to s3config.py (which owns the S3 secrets): this owns the non-S3
`SET` statements whose value depends on the deployment/pod rather than the
query. Env is read at call time, not import time, so per-connection setup picks
up changes without a restart and tests can monkeypatch — the same contract as
s3config.default_s3_secret_sql().
"""
import os
import re
import sys
import uuid

from s3config import sql_quote

# Fraction of the pod's memory *limit* a DuckDB connection may use before it
# spills to temp_directory. Each connection gets all of it (see
# duckdb_memory_limit). The headroom absorbs allocations DuckDB doesn't count
# against memory_limit (the Python process, httpfs buffers, uvicorn) so the
# cgroup never OOM-kills the pod — an OOM takes out every co-tenant query on the replica, not
# just the offender, whereas spilling only makes the one oversized query slower
# (#270).
_MEMORY_LIMIT_FRACTION = 0.8

# Share of the node's MemAvailable, read when a query starts, that the query may
# use. The pod limit (160Gi) is larger than some nodes' RAM, and NRP nodes keep
# no reserved memory, so a query held only to 80% of the pod limit took two
# nodes down on 2026-12-30 (suncave-3, unseenu). Half, not all: another query on
# the same node may have started but not grown yet, and DuckDB does not count
# every allocation against memory_limit. QUERY_NODE_MEMORY_SHARE overrides it.
_NODE_MEMORY_SHARE = 0.5

# Never cap below this: a query with less would fail outright instead of spilling.
_NODE_CAP_FLOOR = 1 * 2**30

# Fraction of the container's ephemeral-storage *limit* one DuckDB instance may
# spill before its query fails with DuckDB's own "max_temp_directory_size"
# error. Unset, DuckDB defaults to 90% of the *node's* free disk — it cannot see
# the container limit (50Gi on NRP, a namespace LimitRange default), so a big
# spill ran past it and the kubelet evicted the pod: #270's spill-not-OOM traded
# an OOM kill for an eviction with the same blast radius (#423).
#
# The cap is per instance, and DuckDB's count runs ~30% under the bytes on disk,
# so it is a backstop: 0.7 is ~91% of the limit on disk. A pod runs one query at
# a time (#551), so one query alone can use most of the pod's space. A hex tile
# build spilling heavily at the same moment could push the pod past its limit;
# nothing guards that overlap now that the spill guard (#428) is gone.
_TEMP_DIRECTORY_FRACTION = 0.7

# SI (10^3) and binary (2^10) byte units, plus the k8s "Ki/Mi/Gi/Ti" quantities.
_BYTE_UNITS = {
    "": 1, "b": 1,
    "k": 10**3, "kb": 10**3, "ki": 2**10, "kib": 2**10,
    "m": 10**6, "mb": 10**6, "mi": 2**20, "mib": 2**20,
    "g": 10**9, "gb": 10**9, "gi": 2**30, "gib": 2**30,
    "t": 10**12, "tb": 10**12, "ti": 2**40, "tib": 2**40,
}


def _parse_bytes(text: str) -> int:
    """Parse a byte count: a plain integer (the Downward API emits bytes) or a
    k8s/SI quantity like '96Gi', '2Gi', '500Mi', '10G'. Raises ValueError otherwise.
    """
    m = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([a-zA-Z]*)\s*", text or "")
    if not m:
        raise ValueError(f"unparseable byte quantity: {text!r}")
    num, unit = m.group(1), m.group(2).lower()
    if unit not in _BYTE_UNITS:
        raise ValueError(f"unknown byte unit {unit!r} in {text!r}")
    return int(float(num) * _BYTE_UNITS[unit])


def _fraction_of_pod_limit(var: str, fraction: float, setting: str) -> str | None:
    """`fraction` of the k8s quantity in env `var`, as a DuckDB MiB string, or
    None when unset, unparseable, or zero (caller leaves DuckDB's default)."""
    raw = os.environ.get(var, "").strip()
    if not raw:
        return None
    try:
        total = _parse_bytes(raw)
    except ValueError as e:
        print(f"⚠️ {var} ignored ({e}); using DuckDB's default {setting}",
              file=sys.stderr)
        return None
    budget_mib = int(total * fraction) // (1024 * 1024)
    if budget_mib <= 0:
        return None
    return f"{budget_mib}MiB"


def duckdb_memory_limit() -> str | None:
    """The DuckDB `memory_limit` for each connection on this pod, or None to
    leave DuckDB's own default in place.

    Resolution order:
    - DUCKDB_MEMORY_LIMIT (explicit override) wins, passed through verbatim so an
      operator can set '120GB', '160GiB', '-1' (unlimited), etc. (DuckDB units:
      KB/MB/GB/TB or KiB/MiB/GiB/TiB, or -1; no '%' form.) It is per connection.
    - else POD_MEMORY_LIMIT (wire the pod's cgroup limit in via the Downward API —
      resourceFieldRef limits.memory): ~80% of it, for every connection. One heavy
      query may use the whole budget: heavy single queries come before parallel
      work. A pod runs one query at a time, in its own worker process (#551).
    - else None. In a plain local run DuckDB sizes itself from detected RAM, which
      is only unsafe under a container cgroup — where detection can read the node's
      RAM, not the pod's, and DuckDB allocates past the limit and gets OOM-killed
      before it ever spills (#270).
    """
    explicit = os.environ.get("DUCKDB_MEMORY_LIMIT", "").strip()
    if explicit:
        return explicit
    return _fraction_of_pod_limit("POD_MEMORY_LIMIT", _MEMORY_LIMIT_FRACTION, "memory_limit")


def connect_config(threads: int | None = None) -> dict:
    """Config for `duckdb.connect()`, set at creation because a later SET does
    not reach worker threads that are already running (duckdb/duckdb#22189).

    - pin_threads off: on hosts with more than 64 cores DuckDB 1.5 pins worker i
      to CPU i, so every instance in every pod on the node stacks its workers on
      the same low cores (#509).
    - allocator_background_threads: return freed memory to the OS in the
      background. Without it an idle connection kept memory it no longer used
      (#519).
    - threads, when given; otherwise DuckDB's default, which reads cgroup cpu.max.
    """
    cfg = {"pin_threads": "off", "allocator_background_threads": True}
    if threads:
        cfg["threads"] = int(threads)
    return cfg


def query_threads() -> int | None:
    """Worker threads per query connection: QUERY_THREADS, or None for DuckDB's
    default (the pod's CPU limit)."""
    raw = os.environ.get("QUERY_THREADS", "").strip()
    try:
        return int(raw) if raw and int(raw) > 0 else None
    except ValueError:
        print(f"⚠️ QUERY_THREADS ignored ({raw!r}); using DuckDB's default", file=sys.stderr)
        return None


def query_time_limit() -> float | None:
    """Seconds a `query` may run before it is interrupted (#523): QUERY_TIME_LIMIT,
    default 900 (above the 10-minute client timeout). 0 turns the limit off."""
    raw = os.environ.get("QUERY_TIME_LIMIT", "").strip()
    try:
        value = float(raw) if raw else 900.0
    except ValueError:
        print(f"⚠️ QUERY_TIME_LIMIT ignored ({raw!r}); using 900 s", file=sys.stderr)
        value = 900.0
    return value if value > 0 else None


def duckdb_max_temp_directory_size() -> str | None:
    """The DuckDB `max_temp_directory_size` for this pod, or None to leave
    DuckDB's default (90% of the disk under temp_directory).

    Same resolution as duckdb_memory_limit(): DUCKDB_MAX_TEMP_DIRECTORY_SIZE
    verbatim, else half of POD_EPHEMERAL_LIMIT (Downward API — resourceFieldRef
    limits.ephemeral-storage), else None (#423).
    """
    explicit = os.environ.get("DUCKDB_MAX_TEMP_DIRECTORY_SIZE", "").strip()
    if explicit:
        return explicit
    return _fraction_of_pod_limit("POD_EPHEMERAL_LIMIT", _TEMP_DIRECTORY_FRACTION,
                                  "max_temp_directory_size")


def _node_available(meminfo: str) -> int | None:
    """MemAvailable for the whole node, in bytes, or None if unreadable."""
    try:
        with open(meminfo) as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    return None


def node_memory_share() -> float:
    """QUERY_NODE_MEMORY_SHARE, default 0.5. 0 turns the node cap off."""
    raw = os.environ.get("QUERY_NODE_MEMORY_SHARE", "").strip()
    try:
        value = float(raw) if raw else _NODE_MEMORY_SHARE
    except ValueError:
        print(f"⚠️ QUERY_NODE_MEMORY_SHARE ignored ({raw!r}); using {_NODE_MEMORY_SHARE}",
              file=sys.stderr)
        value = _NODE_MEMORY_SHARE
    return min(max(value, 0.0), 1.0)


def query_memory_limit(meminfo: str = "/proc/meminfo") -> str | None:
    """The memory_limit for a connection opened now: the pod budget from
    duckdb_memory_limit(), capped at a share of the node's available memory.

    An explicit DUCKDB_MEMORY_LIMIT is the operator's choice and is not capped.
    """
    if os.environ.get("DUCKDB_MEMORY_LIMIT", "").strip():
        return duckdb_memory_limit()
    pod = duckdb_memory_limit()
    share = node_memory_share()
    if not pod or share <= 0:
        return pod
    available = _node_available(meminfo)
    if available is None:
        return pod
    cap_mib = max(int(available * share), _NODE_CAP_FLOOR) // (1024 * 1024)
    pod_mib = _parse_bytes(pod) // (1024 * 1024)
    return f"{cap_mib}MiB" if cap_mib < pod_mib else pod


def memory_limit_sql(meminfo: str = "/proc/meminfo") -> str:
    """`SET memory_limit=...` for one connection, or '' when unconfigured (caller skips).

    Run on every DuckDB connection (query and tiles) so the spill-not-OOM
    protection is identical on both paths, and again when a prepared worker
    takes a query, since the node's free memory may have changed since.
    """
    value = query_memory_limit(meminfo)
    return f"SET memory_limit='{sql_quote(value)}'" if value else ""


def spill_sql() -> list[str]:
    """`SET` statements giving this connection its own bounded spill directory.

    Run on every DuckDB connection (query and tiles), after any SETUP_SQL
    `temp_directory`, and before the connection has spilled — DuckDB refuses to
    switch temp_directory once it has been used.

    - A private temp_directory per connection. Every instance names its spill
      files identically (`duckdb_temp_storage_DEFAULT-0.tmp`, ...), so two
      concurrently spilling instances in one process sharing '/tmp' overwrite
      each other's blocks and segfault the server — every co-tenant query on the
      pod dies with it (#423). DuckDB creates the directory on first spill and
      removes it on close. Root is DUCKDB_TEMP_ROOT (default '/tmp').
    - max_temp_directory_size, when the pod limit is known (see
      duckdb_max_temp_directory_size).
    """
    root = os.environ.get("DUCKDB_TEMP_ROOT", "").strip() or "/tmp"
    stmts = [f"SET temp_directory='{sql_quote(os.path.join(root, f'duckdb-{uuid.uuid4().hex}'))}'"]
    cap = duckdb_max_temp_directory_size()
    if cap:
        stmts.append(f"SET max_temp_directory_size='{sql_quote(cap)}'")
    return stmts


# ---------------------------------------------------------------------------
# Filesystem lockdown (NRP incident, 2026-11-06)
# ---------------------------------------------------------------------------
# Every connection runs caller-supplied SQL, and DuckDB can read any local file
# by default (read_text, read_blob, glob, ATTACH, COPY ... TO). On 2026-11-06
# that let someone read the pod's Kubernetes service-account token through the
# public `query` tool. Each connection is therefore locked to remote storage
# plus its own spill directory before any caller SQL runs.
#
# All of it is DuckDB's own configuration, enforced by the engine on every file
# and URL access:
# - `allowed_directories` + `enable_external_access=false`: only the listed
#   remote prefixes and the connection's spill directory are reachable.
# - Extension autoload/autoinstall and community extensions off: no extension
#   code runs beyond what the server loaded.
# - `lock_configuration=true` last: caller SQL can change no setting at all
#   (SET, RESET and PRAGMA all fail), so it cannot undo any of the above or
#   raise memory_limit. Spilling to the connection's temp_directory still works.

# Remote prefixes caller SQL may read and write. Plain http:// is deliberately
# absent: it would reach unencrypted in-cluster services.
_REMOTE_PREFIXES = ("s3://", "https://")

# DuckDB 2.0's httpfs reads the system CA bundle from disk to verify every TLS
# connection, and enable_external_access=false refuses that read unless the file
# is allowed (#577). Without it, every S3 source or https URL reached over TLS
# fails (rustfs, source.coop on AWS, caller endpoints); plain-http internal Ceph
# does not notice. Only the bundle file itself is admitted, read-only public
# certificates, never its directory. These are the paths DuckDB itself tries.
_CA_BUNDLE_CANDIDATES = (
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/ca-bundle.pem",
    "/etc/ssl/cert.pem",
)


def ca_bundle_paths() -> list[str]:
    """The CA bundle files present on this host, for `allowed_paths` (#577)."""
    return [p for p in _CA_BUNDLE_CANDIDATES if os.path.isfile(p)]


def disable_persistent_secrets_sql() -> str:
    """Run first on a fresh connection, before any CREATE SECRET.

    Without it the secret manager lazily opens ~/.duckdb/stored_secrets on the
    first remote read, which the lockdown then refuses.
    """
    return "SET allow_persistent_secrets=false"


def first_row(rel):
    """The first row of a DuckDB relation, or None if it has none.

    DuckDB 2.0 removed `Relation.fetchone()`, and `execute(...).fetchone()`
    leaves the connection busy until the result is drained, so use this.
    """
    rows = rel.fetchall()
    return rows[0] if rows else None


def pin_sql_semantics(conn) -> None:
    """Fix two DuckDB 2.0 settings that caller SQL cannot SET once the
    connection is locked (#443).

    - The spheroid functions (`ST_Area_Spheroid`, `ST_Length_Spheroid`,
      `ST_Distance_Spheroid`) raise until `geometry_always_xy` is set. `true`
      (the 2.1 default) reads lon/lat, the order every catalog GeoParquet uses,
      so `ST_Area_Spheroid(geom)` is correct as models now write it. Since #533
      dropped the flip recipe, about 92% of their spheroid calls are unflipped,
      and `false` made them NaN or silently wrong (#560).
    - Arrow lambdas (`x -> x + 1`) are a binder error. Models may still write
      them, so the old syntax stays enabled; `lambda x: ...` works as well.
    """
    conn.sql("SET lambda_syntax='ENABLE_SINGLE_ARROW'")
    # The setting exists only once spatial is loaded.
    spatial = conn.sql(
        "SELECT count(*) FROM duckdb_settings() WHERE name = 'geometry_always_xy'"
    ).fetchall()[0][0]
    if spatial:
        conn.sql("SET geometry_always_xy=true")


def lock_down(conn, extra_dirs=()) -> None:
    """Restrict `conn` to remote storage plus its own spill directory, then
    freeze its configuration.

    Call last, after every SET, LOAD and CREATE SECRET the server needs: once
    locked, any setting change, INSTALL, LOAD of a new extension and any local
    path fail. `extra_dirs` admits local directories the server itself writes (a
    local TILE_BUCKET_BASE in tests). Raises on failure — a connection that
    cannot be locked must not run caller SQL.
    """
    pin_sql_semantics(conn)
    temp_dir = conn.sql("SELECT current_setting('temp_directory')").fetchall()[0][0]
    allowed = list(_REMOTE_PREFIXES)
    for d in (temp_dir, *extra_dirs):
        if d and "://" not in d:
            allowed.append(d.rstrip("/") + "/")
    conn.sql("SET allowed_directories=[" + ", ".join(f"'{sql_quote(a)}'" for a in allowed) + "]")
    bundles = ca_bundle_paths()
    if bundles:
        conn.sql("SET allowed_paths=[" + ", ".join(f"'{sql_quote(p)}'" for p in bundles) + "]")
    conn.sql("SET autoinstall_known_extensions=false")
    conn.sql("SET autoload_known_extensions=false")
    conn.sql("SET allow_community_extensions=false")
    conn.sql("SET enable_external_access=false")
    conn.sql("SET lock_configuration=true")


# Shown with the DuckDB error when caller SQL tries to change the locked setup.
LOCKED_HINT = (
    "This server configures every connection itself (settings, extensions, S3 "
    "secrets). Remove SET, RESET, PRAGMA and INSTALL statements and run the "
    "query again."
)


def locked_hint(error: str) -> str:
    """The hint to add to a DuckDB error, or '' if the error is unrelated."""
    if "configuration has been locked" in error or "extensions" in error and "Permission Error" in error:
        return LOCKED_HINT
    return ""
