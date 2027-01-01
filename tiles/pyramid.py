"""Pyramid SQL generation and registration.

register_hex_tiles() materializes a partitioned parquet pyramid to object storage.
Tile requests read directly from the pyramid — no coordination needed.
"""
import hashlib
import json
import os
import re
import sys
import time
import uuid
from decimal import Decimal
from typing import List

import duckdb

from dbconfig import first_row

from tiles import integrity
from tiles.store import _public_base_url, keyed, public_store, public_tile_base  # noqa: F401 (server.py imports _public_base_url from here)
from tiles.tile_math import content_hash

# DuckDB's ST_AsMVT emits a single layer named "layer" (see probe in
# tests/test_tile_pyramid.py). Clients reference this via MapLibre's
# `source-layer` option.
MVT_LAYER_NAME = "layer"

# Builds are tracked across pods via lock.json. The owning pod refreshes the
# lock's heartbeat_at every server._LOCK_HEARTBEAT_SECONDS while the build runs;
# a lock whose heartbeat is older than this is treated as abandoned (the owning
# pod crashed / was killed / rolled out mid-build). Kept a few heartbeat
# intervals so brief S3 hiccups don't false-expire a live build, but far below
# the old fixed 900s so a dead build's "running" ghost resolves in ~2 min, not
# 15 (#184). Configurable for ops.
_LOCK_STALE_SECONDS = int(os.environ.get("TILE_LOCK_STALE_SECONDS", "120"))


def _ident(name: str) -> str:
    """Quote a column name from caller SQL as a DuckDB identifier.

    Column names come from the caller and are pasted into statements the
    server runs, including on the tile writer connection, so an embedded
    double quote must not end the identifier."""
    return '"' + name.replace('"', '""') + '"'


def _phase_1_select(user_sql: str, qh: str, phase1_values: str, finest_res: int) -> str:
    """The SELECT inside phase 1: caller SQL aggregated to the finest level."""
    return (
        f"  WITH src AS (\n"
        f"    SELECT *, CAST(h3_cell_to_parent({qh}, 0) AS BIGINT) AS h0\n"
        f"    FROM (\n{user_sql}\n    )\n"
        f"  )\n"
        f"  SELECT {qh} AS h,\n"
        f"         h0,\n"
        f"         {phase1_values},\n"
        f"         {finest_res} AS res\n"
        f"  FROM src\n"
        f"  GROUP BY 1, 2"
    )


def _mode_phase_1_select(user_sql: str, qh: str, qc: str, finest_res: int) -> str:
    """The SELECT inside phase 1 for MODE: the most common class among the
    caller's rows in each finest cell, ties to the smallest class."""
    return (
        f"  WITH src AS (\n"
        f"    SELECT *, CAST(h3_cell_to_parent({qh}, 0) AS BIGINT) AS h0\n"
        f"    FROM (\n{user_sql}\n    )\n"
        f"  ),\n"
        f"  per_class AS (\n"
        f"    SELECT {qh} AS h, h0, {qc} AS v, COUNT(*) AS n\n"
        f"    FROM src WHERE {qc} IS NOT NULL\n"
        f"    GROUP BY 1, 2, 3\n"
        f"  )\n"
        f"  SELECT h,\n"
        f"         h0,\n"
        f"         first(v ORDER BY n DESC, v ASC) AS {qc},\n"
        f"         {finest_res} AS res\n"
        f"  FROM per_class\n"
        f"  GROUP BY 1, 2"
    )


# MODE keeps, per pyramid level, how many finest cells of each class lie under
# each hex, so a parent's class is the dominant one by area at every zoom and
# not the mode of its children's modes (#638). These counts live under this
# prefix of the tileset, which the tile endpoint never reads (it reads res=N/).
MODE_COUNTS_DIR = "__mode/"


def _mode_level_statements(output_uri: str, qc: str, finest_res: int, res: int) -> tuple:
    """The two COPYs that build one coarser MODE level: the per-class counts of
    finest cells under each hex at `res`, then the dominant class per hex."""
    counts_uri = f"{output_uri}{MODE_COUNTS_DIR}"
    if res == finest_res - 1:
        # Each finest cell counts once, for its own class.
        counts_src = (
            f"  SELECT h3_cell_to_parent(h, {res}) AS h, h0, {qc} AS v, COUNT(*) AS n,\n"
            f"         {res} AS res\n"
            f"  FROM read_parquet('{output_uri}res={res + 1}/**/*.parquet', hive_partitioning=true)\n"
            f"  GROUP BY 1, 2, 3"
        )
    else:
        counts_src = (
            f"  SELECT h3_cell_to_parent(h, {res}) AS h, h0, v, SUM(n) AS n,\n"
            f"         {res} AS res\n"
            f"  FROM read_parquet('{counts_uri}res={res + 1}/*.parquet', hive_partitioning=true)\n"
            f"  GROUP BY 1, 2, 3"
        )
    counts = (
        "COPY (\n" + counts_src + f"\n) TO '{counts_uri}' "
        f"(FORMAT PARQUET, PARTITION_BY (res), OVERWRITE_OR_IGNORE)"
    )
    level = (
        "COPY (\n"
        f"  SELECT h, h0, first(v ORDER BY n DESC, v ASC) AS {qc}, {res} AS res\n"
        f"  FROM read_parquet('{counts_uri}res={res}/*.parquet', hive_partitioning=true)\n"
        f"  GROUP BY 1, 2\n"
        f") TO '{output_uri}' "
        f"(FORMAT PARQUET, PARTITION_BY (res), OVERWRITE_OR_IGNORE)"
    )
    return counts, level


def build_pyramid_statements(
    user_sql: str,
    finest_res: int,
    min_res: int,
    agg: str,
    value_columns: List[str],
    h3_column: str,
    output_uri: str,
) -> List[str]:
    """Return the ordered list of COPY statements that build a partitioned pyramid.

    Two-phase design:
      Phase 1 (first statement): one COPY reads user_sql, aggregates by (h, h0),
        and writes only res=finest_res partitioned by (res, h0).
      Phase 2 (remaining statements): for res = finest_res - 1 down to min_res,
        each COPY reads the previously written res+1 partition (already aggregated,
        small) and writes res. Working set per Phase 2 step is bounded by the
        cardinality of the previous res, which shrinks ~7x per step.

    Partitioning strategy (#189): only the FINEST level is partitioned by
    (res, h0). The h0 partitioning earns its keep at *serve* time only on the
    finest level — high-zoom tiles hit a huge level and need file-level h0
    pruning. Coarser levels are written PARTITION_BY (res) only, with h0 kept as
    a data column (so the serve-side `SEMI JOIN ... USING (h0)` still works).
    Reason: writing a level as ~122 tiny h0 files costs ~0.8s/file of Ceph
    object overhead regardless of cell count, so coarse levels (which hold few
    cells) paid 60-100s each to write near-empty partitions; a single file
    writes in <1s. Benchmarked in-cluster: ~2.6-3x faster builds, and coarse
    tiles even serve ~1.6x faster single-file (one file beats globbing 122).

    AVG mode stores an internal `__pyramid_weight` column alongside the aggregate
    so parent rollups produce correctly weighted averages instead of an
    unweighted mean-of-means. AVG averages over the children present, so it
    suits values where a missing child means "no data" (carbon, elevation).

    SHARE is for a fraction of each cell (0-1, e.g. cover_frac). A parent is the
    mean over ALL its children, and a child the SQL omits counts as 0, so a
    parent's share is the share of its whole area (#431 item 7). Each Phase 2
    step goes down one resolution, so the divisor is the child count: 7, or 6
    under a pentagon.

    MODE is for a class column (integer or string). The finest level keeps the
    most common class among the SQL's rows per cell. Each coarser level keeps
    the class covering the most finest cells under the hex, ties to the
    smallest class, using per-class counts written under MODE_COUNTS_DIR. Each
    of its Phase 2 entries is a tuple of two statements (counts, then level).
    MODE takes exactly one class column.
    """
    _VALID_AGG = {"AVG", "SUM", "MIN", "MAX", "COUNT", "COUNT_DISTINCT", "SHARE", "MODE"}
    agg_upper = agg.upper()
    if agg_upper not in _VALID_AGG:
        raise ValueError(f"agg must be one of {_VALID_AGG}, got {agg!r}")
    if agg_upper != "COUNT" and not value_columns:
        raise ValueError(
            "user SQL must return at least one value column after the H3 index "
            "(or use agg='COUNT')"
        )

    qh = _ident(h3_column)

    if agg_upper == "MODE":
        if len(value_columns) != 1:
            raise ValueError(
                "agg='MODE' takes exactly one class column after the H3 index; "
                f"got {len(value_columns)}. Register one tileset per class column."
            )
        qc = _ident(value_columns[0])
        statements = [
            "COPY (\n"
            + _mode_phase_1_select(user_sql, qh, qc, finest_res)
            + f"\n) TO '{output_uri}' "
            f"(FORMAT PARQUET, PARTITION_BY (res, h0), OVERWRITE_OR_IGNORE)"
        ]
        for res in range(finest_res - 1, min_res - 1, -1):
            statements.append(_mode_level_statements(output_uri, qc, finest_res, res))
        return statements

    # Per-agg expressions at finest (Phase 1, aggregating raw source rows)
    # and at parent levels (Phase 2, rolling up the previous resolution).
    if agg_upper == "COUNT":
        phase1_values = "COUNT(*) AS count"
        phase2_values = "SUM(count) AS count"
    elif agg_upper == "SUM":
        phase1_values = ", ".join(f'SUM({_ident(c)}) AS {_ident(c)}' for c in value_columns)
        phase2_values = ", ".join(f'SUM({_ident(c)}) AS {_ident(c)}' for c in value_columns)
    elif agg_upper == "MIN":
        phase1_values = ", ".join(f'MIN({_ident(c)}) AS {_ident(c)}' for c in value_columns)
        phase2_values = ", ".join(f'MIN({_ident(c)}) AS {_ident(c)}' for c in value_columns)
    elif agg_upper == "MAX":
        phase1_values = ", ".join(f'MAX({_ident(c)}) AS {_ident(c)}' for c in value_columns)
        phase2_values = ", ".join(f'MAX({_ident(c)}) AS {_ident(c)}' for c in value_columns)
    elif agg_upper == "COUNT_DISTINCT":
        # Distinct-count per hex (e.g. species richness). NOT re-aggregatable:
        # a parent's distinct count can't be derived from its children's counts
        # because sibling children share keys (#331). So this is exact only at
        # the finest level; parents use MAX as a defensible lower bound.
        # Phase 1: exact distinct count of each key column, grouped by (h, h0).
        phase1_values = ", ".join(
            f'COUNT(DISTINCT {_ident(c)}) AS {_ident(c)}' for c in value_columns
        )
        # Phase 2: MAX up the pyramid. A parent's true richness is >= its
        # largest child, so MAX never overstates (unlike SUM, which would
        # double-count keys shared across siblings) — a lower bound at coarse
        # zoom. See render_recipe / value_stats note and h3-guide.md.
        phase2_values = ", ".join(f'MAX({_ident(c)}) AS {_ident(c)}' for c in value_columns)
    elif agg_upper == "SHARE":
        # Phase 1: one share per finest cell (AVG if the SQL returned several rows).
        phase1_values = ", ".join(f'AVG({_ident(c)}) AS {_ident(c)}' for c in value_columns)
        # Phase 2: sum of the children present over the full child count, so
        # absent children count as 0. Pentagons have 6 children, not 7.
        def phase2_values(res: int) -> str:
            n_children = f"(CASE WHEN h3_is_pentagon(h3_cell_to_parent(h, {res})) THEN 6 ELSE 7 END)"
            return ", ".join(
                f'SUM({_ident(c)}) / {n_children} AS {_ident(c)}' for c in value_columns
            )
    else:  # AVG
        # Phase 1: average raw source rows + carry COUNT for weighted parents.
        phase1_values = (
            ", ".join(f'AVG({_ident(c)}) AS {_ident(c)}' for c in value_columns)
            + ", COUNT(*) AS __pyramid_weight"
        )
        # Phase 2: weighted average = SUM(v*weight) / SUM(weight). Propagate weight.
        phase2_values = (
            ", ".join(
                f'SUM({_ident(c)} * __pyramid_weight) / SUM(__pyramid_weight) AS {_ident(c)}' for c in value_columns
            )
            + ", SUM(__pyramid_weight) AS __pyramid_weight"
        )

    # Phase 1: scan user_sql, derive h0 once in the src CTE, aggregate at finest.
    phase_1 = (
        "COPY (\n"
        + _phase_1_select(user_sql, qh, phase1_values, finest_res)
        + f"\n) TO '{output_uri}' "
        f"(FORMAT PARQUET, PARTITION_BY (res, h0), OVERWRITE_OR_IGNORE)"
    )

    statements = [phase_1]

    # Phase 2: each parent res reads from the previously written res+1.
    # Coarser levels are PARTITION_BY (res) only — h0 stays a data column (still
    # SELECTed below), so serve-side h0 filtering works but we don't pay the
    # per-h0-file write overhead on these small levels (#189).
    for res in range(finest_res - 1, min_res - 1, -1):
        src_uri = f"{output_uri}res={res + 1}/**/*.parquet"
        stmt = (
            "COPY (\n"
            f"  SELECT h3_cell_to_parent(h, {res}) AS h,\n"
            f"         h0,\n"
            f"         {phase2_values(res) if callable(phase2_values) else phase2_values},\n"
            f"         {res} AS res\n"
            f"  FROM read_parquet('{src_uri}', hive_partitioning=true)\n"
            f"  GROUP BY 1, 2\n"
            f") TO '{output_uri}' "
            f"(FORMAT PARQUET, PARTITION_BY (res), OVERWRITE_OR_IGNORE)"
        )
        statements.append(stmt)

    return statements


def _bucket_base() -> str:
    return os.environ.get("TILE_BUCKET_BASE", "s3://public-output").rstrip("/")


# Buckets whose objects can be rewritten in place: anyone may write to
# public-output, so the same SQL text can read different data later (#571).
# Catalog data is immutable and needs no fingerprint. TILE_CACHE_MUTABLE_BUCKETS
# (comma-separated bucket names) replaces the default; the deployment's own
# tile bucket always counts.
_STRING_LITERAL = re.compile(r"'((?:[^']|'')*)'")


def _mutable_buckets() -> list[str]:
    raw = os.environ.get("TILE_CACHE_MUTABLE_BUCKETS", "public-output")
    return [b.strip().strip("/") for b in raw.split(",") if b.strip().strip("/")]


def mutable_source_paths(sql: str) -> list[str]:
    """String literals in *sql* that name a path in a mutable bucket, as
    s3://<bucket>/..., http(s)://<host>/<bucket>/..., or under
    TILE_BUCKET_BASE or PUBLIC_TILE_BASE."""
    prefixes = [re.escape(b + "/") for b in {_bucket_base(), public_tile_base()}]
    for b in _mutable_buckets():
        prefixes += [rf"s3://{re.escape(b)}/", rf"https?://[^/']+/{re.escape(b)}/"]
    pattern = re.compile("^(?:" + "|".join(prefixes) + ")")
    found = {lit.replace("''", "'") for lit in _STRING_LITERAL.findall(sql)}
    return sorted(p for p in found if pattern.match(p))


def source_fingerprint(con, sql: str) -> str:
    """A fingerprint of the mutable files *sql* reads, for the tile cache key (#571).

    Empty when the SQL reads no mutable path, so its cache key is unchanged.
    Otherwise each path (globs included) is listed with read_blob, which reports
    size and last-modified time without reading the content. If a path cannot
    be listed, or a file reports no modified time, the registration gets a
    one-off key: it is built fresh rather than risk serving another file's tiles.
    """
    paths = mutable_source_paths(sql)
    if not paths:
        return ""
    parts = []
    for path in paths:
        quoted = path.replace("'", "''")
        try:
            rows = con.sql(
                f"SELECT filename, size, epoch_us(last_modified) "
                f"FROM read_blob('{quoted}') ORDER BY filename"
            ).fetchall()
        except Exception:
            rows = None
        if not rows or any(r[2] is None for r in rows):
            return f"uncached:{uuid.uuid4().hex}"
        parts.append(f"{path}\n{rows!r}")
    return hashlib.sha1("\n".join(parts).encode("utf-8")).hexdigest()





# Viridis color ramp — matplotlib's `viridis` sampled at 6 evenly-spaced
# points. Perceptually uniform and colorblind-safe, and legible on both light
# and dark basemaps; replaces the old red ramp (#238). 6 stops is plenty for
# MapLibre's linear interpolation to read as a smooth gradient.
_VIRIDIS_STOPS = (
    (0.0, "#440154"),
    (0.2, "#414487"),
    (0.4, "#2a788e"),
    (0.6, "#22a884"),
    (0.8, "#7ad151"),
    (1.0, "#fde725"),
)


def _suggest_scale(by_res: dict, finest_res: int) -> str:
    """Heuristic scale hint (#238): right-skewed data (max far above the mean)
    reads better on a log color ramp. Computed from the finest-res stats already
    scanned, so it costs nothing extra. Informational only — render_recipe stays
    linear unless the caller explicitly passes color_scale="log"."""
    finest = by_res.get(str(finest_res), {})
    mx, mean = finest.get("max"), finest.get("mean")
    if mean and mean > 0 and mx is not None and mx / mean > 10:
        return "log"
    return "linear"


# Max fill-extrusion height (meters) the largest value maps to. A starting
# default for the 3D variant (#238) — the client owns pitch and can rescale
# this paint property for its zoom range.
_EXTRUSION_MAX_HEIGHT = 50000


def _ramp_value(frac: float, vmin: float, vmax: float, color_scale: str) -> float:
    """Map a ramp fraction (0..1) to a data value across [vmin, vmax].
    color_scale="log" spaces inputs geometrically (low values get more of the
    ramp — right for the skewed data hex maps usually show); log needs positive
    inputs, so the low bound is floored to a positive value. Anything other than
    "log" is linear."""
    if color_scale == "log":
        lo = vmin if vmin and vmin > 0 else (vmax / 1000.0 if vmax and vmax > 0 else 1.0)
        hi = vmax if vmax and vmax > lo else lo * 10.0
        return lo * ((hi / lo) ** frac)
    return vmin + frac * (vmax - vmin)


def _color_ramp_stops(vmin: float, vmax: float, color_scale: str = "linear") -> list:
    """Flatten the viridis ramp into a MapLibre `interpolate` stop list over
    [vmin, vmax]: [value0, color0, value1, color1, ...]. Inputs are strictly
    ascending (vmax > vmin is guaranteed by the caller's degenerate guard), as
    MapLibre requires."""
    stops: list = []
    for frac, color in _VIRIDIS_STOPS:
        stops.extend([_ramp_value(frac, vmin, vmax, color_scale), color])
    return stops


def _height_ramp_stops(vmin: float, vmax: float, color_scale: str, height_max: float) -> list:
    """Like _color_ramp_stops but the outputs are extrusion heights (0..height_max)
    instead of colors, over the same (possibly log-spaced) stop inputs — so the
    3D height and the color encode the value identically."""
    stops: list = []
    for frac, _color in _VIRIDIS_STOPS:
        stops.extend([_ramp_value(frac, vmin, vmax, color_scale), frac * height_max])
    return stops


# A fixed qualitative palette for class maps (Tableau 10). Classes beyond ten
# reuse it in order, so neighbouring classes in the list still differ.
_CLASS_PALETTE = (
    "#4e79a7", "#f28e2b", "#e15759", "#76b7b2", "#59a14f",
    "#edc948", "#b07aa1", "#ff9da7", "#9c755f", "#bab0ac",
)
_CLASS_FALLBACK_COLOR = "#cccccc"


def _class_color_expr(col: str, classes: list) -> list | str:
    """A MapLibre `match` on the class column, one palette color per class.
    `match` labels must all be strings or all numbers, so mixed lists (which a
    single DuckDB column cannot produce) are not handled."""
    if not classes:
        return _CLASS_FALLBACK_COLOR
    pairs: list = []
    for i, c in enumerate(classes):
        pairs.extend([c["value"], _CLASS_PALETTE[i % len(_CLASS_PALETTE)]])
    return ["match", ["get", col], *pairs, _CLASS_FALLBACK_COLOR]


def is_class_tileset(meta: dict) -> bool:
    """True for a MODE tileset, whose value_stats list classes, not min/max."""
    cols = meta.get("value_columns") or []
    return bool(cols) and "classes" in meta.get("value_stats", {}).get(cols[0], {})


def render_recipe(
    meta: dict,
    tile_url_template: str,
    color_scale: str = "linear",
    layer_style: str = "fill",
) -> dict:
    """Return {source, layer}: a paste-ready MapLibre vector tile source + layer
    with a viridis color ramp over the first value column, or for a MODE
    tileset a `match` with one color per class.

    color_scale ∈ {"linear", "log"} controls how the ramp is spread across the
    data domain; anything other than "log" is treated as linear.

    layer_style ∈ {"fill", "fill-extrusion"} picks a flat 2D fill (default) or a
    3D extrusion whose height also encodes the value; anything other than
    "fill-extrusion" is treated as "fill"."""
    col = meta["value_columns"][0]
    source = {"type": "vector", "tiles": [tile_url_template], "minzoom": 0, "maxzoom": 14}
    source_layer = meta.get("layer_name", MVT_LAYER_NAME)
    if is_class_tileset(meta):
        # A class map: one color per class. color_scale and layer_style do
        # not apply (_apply_render_opts says so in render_note).
        classes = meta["value_stats"][col]["classes"]
        paint = {"fill-color": _class_color_expr(col, classes), "fill-opacity": 0.7}
        return {"source": source,
                "layer": {"type": "fill", "source-layer": source_layer, "paint": paint}}
    by_res = meta.get("value_stats", {}).get(col, {}).get("by_res", {})
    stats = by_res.get(str(meta["finest_res"])) or (next(iter(by_res.values())) if by_res else None)
    vmin = stats["min"] if stats and stats.get("min") is not None else 0
    vmax = stats["max"] if stats and stats.get("max") is not None else vmin
    if vmax == vmin:
        vmax = vmin + 1  # degenerate domain — keep the interpolate stops distinct
    color_stops = ["interpolate", ["linear"], ["get", col], *_color_ramp_stops(vmin, vmax, color_scale)]
    if layer_style == "fill-extrusion":
        paint = {
            "fill-extrusion-color": color_stops,
            "fill-extrusion-height": [
                "interpolate", ["linear"], ["get", col],
                *_height_ramp_stops(vmin, vmax, color_scale, _EXTRUSION_MAX_HEIGHT),
            ],
            "fill-extrusion-base": 0,
            "fill-extrusion-opacity": 0.85,
        }
        layer = {"type": "fill-extrusion", "source-layer": source_layer, "paint": paint}
    else:
        paint = {"fill-color": color_stops, "fill-opacity": 0.7}
        layer = {"type": "fill", "source-layer": source_layer, "paint": paint}
    return {"source": source, "layer": layer}


# COUNT_DISTINCT is exact only at the finest resolution; coarser levels roll up
# with MAX, a lower bound (see build_pyramid_statements, #331). Surface this in
# the result so a caller styling coarse zooms knows the values under-count.
_COUNT_DISTINCT_ROLLUP_NOTE = (
    "COUNT_DISTINCT is exact at the finest resolution (finest_res); coarser "
    "pyramid levels roll up with MAX, a lower bound on the true distinct count "
    "(a parent's richness is at least its largest child, but siblings may share "
    "keys). Values are accurate at high zoom and under-count at low zoom."
)


# Building tiles is not displaying them (#330). The done payload carries a
# paste-ready MapLibre recipe, and weak models read that plus `status: "done"`
# as "the map is updated", narrate success and never hand off — observed at
# ~50% on qwen against the real apps. Nothing else in the response says the
# layer is not on the map yet, and this text is read at exactly the moment that
# decision is made, so it states the required next action first.
#
# The client tool is named because the generic phrasing is what failed: a model
# that cannot identify which tool to call stops. Deployments without it are
# still served — the MapLibre recipe remains, and is offered as the fallback.
_DISPLAY_HANDOFF_NOTE = (
    "Tiles are built, but they are NOT on the map yet. To display them, call "
    "your client's map-display tool (`add_hex_tile_layer` in the geo-agent "
    "apps) with `tile_url` copied verbatim from `tile_url_template` above, "
    "plus a `value_column` from `value_columns`. If your client has no such "
    "tool, `source` and `layer` are a paste-ready MapLibre recipe."
)


def _rollup_note(agg: str) -> str | None:
    """Human-facing caveat about rollup fidelity for aggs whose coarse levels
    are not exact. None when the agg is exact at every level."""
    if agg.upper() == "COUNT_DISTINCT":
        return _COUNT_DISTINCT_ROLLUP_NOTE
    return None


def _json_dumps_escaped(obj) -> str:
    # DuckDB's COPY ... (FORMAT CSV, QUOTE '') writes the raw string. We must
    # escape any single quotes in the JSON so they don't break the SQL literal.
    return json.dumps(obj).replace("'", "''")


# H3 cell/index/partition columns follow the `h<res>` convention (h0..h15) —
# `h0` is the hive partition key the pyramid build derives itself, and callers
# routinely carry an `h<res>` index column through the SELECT for joins. None of
# these are values, so they must not appear in value_columns (#319): they'd
# corrupt suggested_scale, waste a value_stats scan, and — since downstream
# defaults value_column to value_columns[0] — color the map by meaningless H3
# integers instead of the real metric.
_H3_COLUMN_RE = re.compile(r"^h\d+$")


def _strip_h3_columns(columns: List[str]) -> List[str]:
    """Drop H3 cell/index/partition columns (names matching `^h\\d+$`) from a
    list of candidate value columns. See #319."""
    return [c for c in columns if not _H3_COLUMN_RE.match(c)]


def _inspect_user_sql(con: duckdb.DuckDBPyConnection, user_sql: str):
    """Run user SQL with LIMIT 0 to extract column names without materializing data.

    Returns (h3_column, value_columns). value_columns may be empty — the caller
    is responsible for validating that an empty list is acceptable for the
    chosen aggregation (only agg="COUNT" supports it).
    """
    columns = con.sql(f"SELECT * FROM (\n{user_sql}\n) LIMIT 0").columns
    if not columns:
        raise ValueError("user SQL returned no columns")
    return columns[0], list(columns[1:])


def _read_existing_metadata(con: duckdb.DuckDBPyConnection, output_uri: str):
    """Return the cached metadata dict if metadata.json exists at output_uri,
    else None. Mirrors endpoint._read_metadata for s3 vs local paths.
    """
    return _read_json_marker(con, f"{output_uri}metadata.json")


def _read_json_marker(con: duckdb.DuckDBPyConnection, uri: str):
    """Return parsed JSON dict at uri, or None if absent, unreadable or, where
    markers are signed (tiles/integrity.py), not signed by this deployment.
    Mirrors _read_existing_metadata's local-vs-remote handling."""
    try:
        if not uri.startswith("s3://") and not uri.startswith("http"):
            if not os.path.exists(uri):
                return None
            with open(uri, "r") as f:
                return integrity.verified_payload(uri, json.loads(f.read().strip()))
        row = first_row(con.sql(f"SELECT content FROM read_text('{uri}')"))
        if row is None:
            return None
        return integrity.verified_payload(uri, json.loads(row[0]))
    except Exception:
        return None


def _write_json_marker(con: duckdb.DuckDBPyConnection, uri: str, payload: dict) -> None:
    """Write payload as a single-row CSV-as-JSON file at uri, signed where
    markers are signed (tiles/integrity.py). For local-fs
    paths, ensures the parent dir exists (DuckDB COPY does not auto-mkdir,
    and these markers may fire before build_hex_tiles' own makedirs)."""
    if not uri.startswith("s3://") and not uri.startswith("http"):
        parent = os.path.dirname(uri)
        if parent:
            os.makedirs(parent, exist_ok=True)
    sql = (
        f"COPY (SELECT '{_json_dumps_escaped(integrity.sign(uri, payload))}' AS j) "
        f"TO '{uri}' (FORMAT CSV, HEADER false, QUOTE '')"
    )
    con.sql(sql)


def write_lock(con: duckdb.DuckDBPyConnection, output_uri: str, pod_id: str,
               started_at: float | None = None) -> None:
    """Write {output_uri}lock.json announcing this pod owns the in-progress
    build for this hash. Overwrites any prior lock at the same path.

    `started_at` marks when the build began and is preserved across heartbeats
    (so reported elapsed keeps growing); `heartbeat_at` is bumped to now on every
    write and is what staleness is judged on. The owning pod re-writes the lock
    periodically (server heartbeat) so a live build stays fresh; once the pod
    stops (done/crash), heartbeat_at ages out and lock_is_stale flips true."""
    now = time.time()
    payload = {
        "started_at": now if started_at is None else started_at,
        "pod_id": pod_id,
        "heartbeat_at": now,
    }
    _write_json_marker(con, f"{output_uri}lock.json", payload)


def read_lock(con: duckdb.DuckDBPyConnection, output_uri: str):
    """Return the lock dict {started_at, pod_id} or None if no lock.json."""
    return _read_json_marker(con, f"{output_uri}lock.json")


def lock_is_stale(lock: dict | None, now: float | None = None,
                  max_age: float | None = None) -> bool:
    """A missing lock is 'stale' (treated the same as absent). A lock whose last
    heartbeat is older than `max_age` (default _LOCK_STALE_SECONDS) is considered
    abandoned. Falls back to started_at for pre-heartbeat locks written by older
    pods."""
    if lock is None:
        return True
    beat = lock.get("heartbeat_at", lock.get("started_at"))
    if not isinstance(beat, (int, float)):
        return True
    if now is None:
        now = time.time()
    return (now - beat) > (_LOCK_STALE_SECONDS if max_age is None else max_age)


def write_failed(con: duckdb.DuckDBPyConnection, output_uri: str, error: str) -> None:
    """Write {output_uri}failed.json recording a build exception. Readers
    treat this as terminal-failed for the hash until a new register_hex_tiles
    overwrites it."""
    payload = {"error": str(error), "failed_at": time.time()}
    _write_json_marker(con, f"{output_uri}failed.json", payload)


def read_failed(con: duckdb.DuckDBPyConnection, output_uri: str):
    """Return the failed dict {error, failed_at} or None if no failed.json."""
    return _read_json_marker(con, f"{output_uri}failed.json")


def tile_paths_for_hash(h: str, store=None) -> dict:
    """Return {output_uri, tile_url_template} for a content hash in `store`
    (the public store by default)."""
    store = store or public_store()
    return {
        "output_uri": store.output_uri(h),
        "tile_url_template": store.tile_url_template(h),
    }


def read_existing_metadata(con: duckdb.DuckDBPyConnection, output_uri: str):
    """Public alias for _read_existing_metadata — server.py reads this directly."""
    return _read_existing_metadata(con, output_uri)


def cached_result_dict(plan: dict, cached: dict) -> dict:
    result = {
        "tile_url_template": plan["tile_url_template"],
        "hash": plan["hash"],
        "bounds": cached["bounds"],
        "finest_res": cached["finest_res"],
        "min_res": cached["min_res"],
        "zoom_offset": cached["zoom_offset"],
        "value_columns": cached["value_columns"],
        "value_stats": cached["value_stats"],
        "layer_name": cached.get("layer_name", MVT_LAYER_NAME),
        "feature_count_finest": cached["feature_count_finest"],
        "cache_hit": True,
    }
    note = _rollup_note(cached.get("agg", ""))
    if note:
        result["rollup_note"] = note
    result["next_step"] = _DISPLAY_HANDOFF_NOTE
    result.update(render_recipe(cached, plan["tile_url_template"]))
    return result


def prepare_hex_tiles(
    con: duckdb.DuckDBPyConnection,
    sql: str,
    finest_res: int | None = None,
    min_res: int = 2,
    agg: str = "AVG",
    zoom_offset: int = 2,
    store=None,
    meta_con: duckdb.DuckDBPyConnection | None = None,
) -> dict:
    """Inspect user SQL, resolve finest_res, compute the content hash, and
    check the S3 cache. Fast — no COPY runs here.

    `store` is where the pyramid goes (tiles/store.py; the public store by
    default). A private store's pyramids are keyed by their owner as well, so
    two callers never share one. `meta_con` reads the cached metadata; pass a
    connection holding the store's key when `con` (which runs caller SQL) has
    none.

    The connection must have httpfs, spatial, and h3 extensions loaded.

    When finest_res is None (the LLM-facing path), it's auto-detected from the
    H3 column's actual resolution via h3_get_resolution on a one-row probe.
    Pass an explicit finest_res only from test / REPL code where you need to
    force a specific value.

    Value-column contract:
    - agg="COUNT": user SQL needs only the H3 index column. Output has a single
      `count` column (row count per hex at parent resolutions; 1 at finest).
      Any extra columns in the user SQL are ignored.
    - Other aggs: user SQL must return at least one value column after the H3
      index. Each is aggregated via `agg` at every resolution including the finest
      (one row per (h, h0) cell at every level). For agg="COUNT_DISTINCT" the
      value column is the KEY to count distinctly (e.g. specieskey); the result
      is exact at finest_res and a MAX-based lower bound at coarser levels (#331).

    Returns a "plan" dict with everything build_hex_tiles needs, plus a
    `cached` field that is the persisted metadata if the tileset already
    exists on disk (otherwise None).
    """
    h3_column, sql_value_columns = _inspect_user_sql(con, sql)
    if finest_res is None:
        # Read one cell from the user SQL and ask H3 what its resolution is.
        # Avoids forcing the LLM to invent a finest_res — the data already knows.
        probe = first_row(con.sql(
            f'SELECT h3_get_resolution({_ident(h3_column)}) FROM (\n{sql}\n) LIMIT 1'
        ))
        if probe is None or probe[0] is None:
            raise ValueError(
                "Cannot auto-detect finest_res: user SQL returned no rows, or "
                f"the first column ({h3_column!r}) is not an H3 cell. Narrow "
                "the SQL until it returns at least one row whose first column "
                "is an H3 index."
            )
        finest_res = int(probe[0])
    if finest_res < min_res:
        raise ValueError(f"finest_res ({finest_res}) must be >= min_res ({min_res})")

    if agg.upper() == "COUNT":
        value_columns = ["count"]
    else:
        # Drop carried H3 index/partition columns (h0, h3, …) so a partition key
        # is never advertised as a value (#319). Runs before the empty-check so
        # `SELECT h8, h0` (no real value) still raises below.
        value_columns = _strip_h3_columns(sql_value_columns)
        if not value_columns:
            raise ValueError(
                "user SQL must return at least one value column after the H3 index "
                "(or use agg='COUNT')"
            )

    store = store or public_store()
    sources = source_fingerprint(con, sql)
    if store.private:
        sources = f"{sources}\nowner={store.owner}"
    h = content_hash(sql=sql, finest_res=finest_res, min_res=min_res, agg=agg,
                     zoom_offset=zoom_offset, sources=sources)
    paths = tile_paths_for_hash(h, store)
    output_uri = paths["output_uri"]

    cached = _read_existing_metadata(meta_con or con, output_uri)
    if cached is not None and not ("bounds" in cached and "feature_count_finest" in cached):
        cached = None  # metadata.json is malformed — treat as miss, will rebuild.
    replaces_built_at = None
    if cached is not None and not integrity.tileset_intact(
            meta_con or con, store, output_uri, cached):
        # Its files expired or were changed (#680, #685): build it again.
        print(f"[tile-build] hash={h} files missing or changed; rebuilding", file=sys.stderr)
        replaces_built_at = cached.get("built_at", 0)
        cached = None

    return {
        "hash": h,
        "output_uri": output_uri,
        "tile_url_template": paths["tile_url_template"],
        "store_keyed": keyed(store),
        "sql": sql,
        "agg": agg,
        "finest_res": finest_res,
        "min_res": min_res,
        "zoom_offset": zoom_offset,
        "h3_column": h3_column,
        "value_columns": value_columns,
        "cached": cached,
        # Set when a finished tileset is being replaced: a lock that started
        # before this time belongs to that build, not to one now running.
        "replaces_built_at": replaces_built_at,
    }


def lock_belongs_to_finished_build(lock: dict | None, built_at) -> bool:
    """True when `lock` was taken by the build that finished at `built_at`."""
    if lock is None or built_at is None:
        return False
    started = lock.get("started_at")
    return isinstance(started, (int, float)) and started <= built_at


# Added to every pyramid COPY. The files are then read by the names DuckDB
# reports, so the bucket never has to allow listing, and each build's names are
# its own, so a rebuild never mixes with files an earlier build left behind.
_COPY_TAIL = "OVERWRITE_OR_IGNORE)"
_COPY_TAIL_NAMED = "OVERWRITE_OR_IGNORE, FILENAME_PATTERN 'data_{uuid}', RETURN_FILES true)"


def _named_copy(con, stmt: str) -> list[str]:
    """Run one pyramid COPY and return the files it wrote."""
    assert stmt.endswith(_COPY_TAIL), "unexpected pyramid statement shape"
    rows = con.execute(stmt[:-len(_COPY_TAIL)] + _COPY_TAIL_NAMED).fetchall()
    return list(rows[0][1] or []) if rows else []


def file_list_sql(uris: list[str]) -> str:
    """`uris` as a DuckDB list literal, for read_parquet()."""
    return "[" + ", ".join("'" + u.replace("'", "''") + "'" for u in uris) + "]"


def _stream_phase_1(con, writer_con, phase_1: str, output_uri: str) -> list[str]:
    """Run phase 1 across two connections: `con` runs the caller's SQL and
    aggregates it, and `writer_con` writes the result to `output_uri`.
    Returns the files written.

    The aggregate streams between them as Arrow record batches, so caller SQL
    never runs on the connection holding the tile write key, and nothing is
    staged on local disk. DuckDB reads a Python Arrow stream on one thread,
    so this write is less parallel than the single-connection COPY; the
    aggregation itself (the costly part) still runs fully parallel on `con`.
    """
    head = "COPY (\n"
    tail = f"\n) TO '{output_uri}' "
    cut = phase_1.rindex(tail)
    assert phase_1.startswith(head), "unexpected phase 1 statement shape"
    select_sql, copy_options = phase_1[len(head):cut], phase_1[cut + len(tail):]
    reader = con.sql(select_sql).to_arrow_reader(_PHASE_1_BATCH_ROWS)
    view = "__pyramid_phase_1"
    writer_con.register(view, reader)
    try:
        return _named_copy(
            writer_con, f"COPY (SELECT * FROM {view}) TO '{output_uri}' {copy_options}")
    finally:
        writer_con.unregister(view)
        reader.close()


# Rows per Arrow batch in a streamed phase 1. Large enough that per-batch
# overhead is negligible, small enough to keep the handoff's memory modest.
_PHASE_1_BATCH_ROWS = 1_000_000


# The most classes listed in a MODE tileset's value_stats and colored in its
# recipe. More than this is unusual for a class map; the rest are counted in
# n_classes and drawn in the fallback color.
_MODE_CLASS_CAP = 50


def _mode_value_stats(con, level_files: dict, col: str, stat_levels, finest_res: int) -> dict:
    """value_stats for a MODE tileset: the classes at the finest level with the
    number of finest cells each holds, most common first, capped at
    _MODE_CLASS_CAP; and per level, the number of classes and the most common."""
    qc = _ident(col)

    def counts(res):
        return con.sql(
            f"SELECT {qc} AS v, COUNT(*) AS n FROM read_parquet({file_list_sql(level_files[res])}) "
            f"WHERE {qc} IS NOT NULL GROUP BY 1 ORDER BY n DESC, v ASC"
        ).fetchall()

    def jsonable(v):
        return float(v) if isinstance(v, Decimal) else v

    by_res = {}
    for res in stat_levels:
        rows = counts(res)
        by_res[str(res)] = {
            "n_classes": len(rows),
            "top": jsonable(rows[0][0]) if rows else None,
        }
    finest = counts(finest_res)
    stats = {
        "classes": [{"value": jsonable(v), "count": n} for v, n in finest[:_MODE_CLASS_CAP]],
        "n_classes": len(finest),
        "by_res": by_res,
    }
    if len(finest) > _MODE_CLASS_CAP:
        stats["classes_note"] = (
            f"Only the {_MODE_CLASS_CAP} most common of {len(finest)} classes are "
            "listed and colored; the rest draw in the fallback color."
        )
    return {col: stats}


def build_hex_tiles(
    con: duckdb.DuckDBPyConnection,
    plan: dict,
    writer_con: duckdb.DuckDBPyConnection | None = None,
) -> dict:
    """Run the COPY, compute per-resolution stats and bounds, and write
    metadata.json. Returns the same shape as register_hex_tiles minus
    cache_hit (caller decides whether to add that key).

    The connection must have httpfs, spatial, and h3 extensions loaded and
    SHOULD be exclusive to this build — DuckDB serialises queries on a
    connection, so sharing a connection with other writers will block them
    for the duration of the COPY.

    With `writer_con` (deployments with a tile write key, see
    tiles.db.split_tile_writes), `con` only runs the caller's SQL and every
    write and read-back of the tile bucket happens on `writer_con`, which
    never runs caller SQL. Without it, `con` does everything, as before.
    """
    source_con = con
    if writer_con is not None:
        con = writer_con
    sql = plan["sql"]
    agg = plan["agg"]
    finest_res = plan["finest_res"]
    min_res = plan["min_res"]
    zoom_offset = plan["zoom_offset"]
    h3_column = plan["h3_column"]
    value_columns = plan["value_columns"]
    output_uri = plan["output_uri"]

    h = plan["hash"]
    statements = build_pyramid_statements(
        user_sql=sql,
        finest_res=finest_res,
        min_res=min_res,
        agg=agg,
        value_columns=value_columns,
        h3_column=h3_column,
        output_uri=output_uri,
    )
    if not output_uri.startswith("s3://"):
        os.makedirs(output_uri, exist_ok=True)

    def _jsonable(v):
        # DuckDB returns DECIMAL for literal-typed numerics; coerce to float
        # so the metadata sidecar stays JSON-serializable.
        if isinstance(v, Decimal):
            return float(v)
        return v

    # Per-phase timing — the COPY loop is the dominant build cost (#178).
    build_t0 = time.perf_counter()
    copy_seconds = 0.0

    # Phase 1 always: materialize the finest resolution (the pyramid's base level).
    s0 = time.perf_counter()
    if writer_con is not None:
        written = _stream_phase_1(source_con, writer_con, statements[0], output_uri)
    else:
        written = _named_copy(con, statements[0])
    if not written:
        raise ValueError("the SQL returned no rows, so there are no hexes to draw")
    level_files = {finest_res: written}
    mode_counts: list[str] = []
    dt = time.perf_counter() - s0
    copy_seconds += dt
    print(f"[tile-build] hash={h} phase=1 res={finest_res} copy={dt:.1f}s", file=sys.stderr)

    bounds_t0 = time.perf_counter()
    bounds_row = first_row(con.sql(
        f"SELECT "
        f"MIN(h3_cell_to_lat(h)) AS s, MAX(h3_cell_to_lat(h)) AS n, "
        f"MIN(h3_cell_to_lng(h)) AS w, MAX(h3_cell_to_lng(h)) AS e, "
        f"COUNT(*) AS ct "
        f"FROM read_parquet({file_list_sql(written)})"
    ))
    w, s, e, n, feature_count = bounds_row[2], bounds_row[0], bounds_row[3], bounds_row[1], bounds_row[4]
    bounds_seconds = time.perf_counter() - bounds_t0

    # Phase 2: build parent resolutions.
    for i, stmt in enumerate(statements[1:], start=1):
        s0 = time.perf_counter()
        res = finest_res - i
        above = f"'{output_uri}res={res + 1}/**/*.parquet'"
        if isinstance(stmt, tuple):  # MODE: per-class counts, then the level
            counts, level = stmt
            counts_glob = f"'{output_uri}{MODE_COUNTS_DIR}res={{}}/*.parquet'"
            counts = counts.replace(above, file_list_sql(level_files[res + 1]))
            counts = counts.replace(counts_glob.format(res + 1), file_list_sql(mode_counts))
            mode_counts = _named_copy(con, counts)
            stmt = level.replace(counts_glob.format(res), file_list_sql(mode_counts))
        else:
            stmt = stmt.replace(above, file_list_sql(level_files[res + 1]))
        level_files[res] = _named_copy(con, stmt)
        dt = time.perf_counter() - s0
        copy_seconds += dt
        print(
            f"[tile-build] hash={h} phase=2 res={finest_res - i} copy={dt:.1f}s",
            file=sys.stderr,
        )

    stats_t0 = time.perf_counter()
    stat_levels = range(min_res, finest_res + 1)
    value_stats = {}
    if agg.upper() == "MODE":
        value_stats = _mode_value_stats(con, level_files, value_columns[0], stat_levels, finest_res)
    for col in ([] if agg.upper() == "MODE" else value_columns):
        by_res = {}
        for res in stat_levels:
            # MEAN comes free from the same scan as MIN/MAX and drives the
            # log-scale suggestion below (#238).
            row = first_row(con.sql(
                f'SELECT MIN({_ident(col)}) AS mn, MAX({_ident(col)}) AS mx, AVG({_ident(col)}) AS av '
                f"FROM read_parquet({file_list_sql(level_files[res])})"
            ))
            by_res[str(res)] = {
                "min": _jsonable(row[0]),
                "max": _jsonable(row[1]),
                "mean": _jsonable(row[2]),
            }
        value_stats[col] = {"by_res": by_res, "suggested_scale": _suggest_scale(by_res, finest_res)}
    stats_seconds = time.perf_counter() - stats_t0

    print(
        f"[tile-build] hash={h} DONE "
        f"finest_res={finest_res} min_res={min_res} "
        f"copy={copy_seconds:.1f}s stats={stats_seconds:.1f}s bounds={bounds_seconds:.1f}s "
        f"total={time.perf_counter() - build_t0:.1f}s "
        f"feature_count_finest={feature_count}",
        file=sys.stderr,
    )

    uris = [u for res in stat_levels for u in level_files[res]]
    if plan["store_keyed"]:
        tags = [None] * len(uris)
    else:
        tags = integrity.file_tags(uris)
        if not all(tags):
            raise RuntimeError("a tile file disappeared while the tileset was being built")

    metadata = {
        "finest_res": finest_res,
        "min_res": min_res,
        "agg": agg,
        "zoom_offset": zoom_offset,
        "value_columns": value_columns,
        "value_stats": value_stats,
        "layer_name": MVT_LAYER_NAME,
        "bounds": [w, s, e, n],
        "feature_count_finest": feature_count,
        "built_at": time.time(),
        # Every file of the tileset by name, with its ETag in a public store.
        "files": {u.removeprefix(output_uri): t for u, t in zip(uris, tags)},
    }
    _write_json_marker(con, f"{output_uri}metadata.json", metadata)

    result = {
        "tile_url_template": plan["tile_url_template"],
        "hash": plan["hash"],
        "bounds": [w, s, e, n],
        "finest_res": finest_res,
        "min_res": min_res,
        "zoom_offset": zoom_offset,
        "value_columns": value_columns,
        "value_stats": value_stats,
        "layer_name": MVT_LAYER_NAME,
        "feature_count_finest": feature_count,
    }
    note = _rollup_note(agg)
    if note:
        result["rollup_note"] = note
    result["next_step"] = _DISPLAY_HANDOFF_NOTE
    result.update(render_recipe(metadata, plan["tile_url_template"]))
    return result


def register_hex_tiles(
    con: duckdb.DuckDBPyConnection,
    sql: str,
    finest_res: int | None = None,
    min_res: int = 2,
    agg: str = "AVG",
    zoom_offset: int = 2,
) -> dict:
    """Materialize a partitioned parquet pyramid and return tile-endpoint metadata.

    Synchronous: prepare → (cached return | full build) on the calling thread.
    The MCP server wraps this with a background-executor pattern so the agent
    sees a quick "running" response on long jobs; library callers (tests,
    REPL) keep the simple sync semantics.

    The connection must have httpfs, spatial, and h3 extensions loaded.

    When finest_res is None (the LLM-facing path), it's auto-detected from the
    H3 column's actual resolution via h3_get_resolution on a one-row probe.

    Value-column contract:
    - agg="COUNT": user SQL needs only the H3 index column. Output has a single
      `count` column (row count per hex at parent resolutions; 1 at finest).
      Any extra columns in the user SQL are ignored.
    - Other aggs: user SQL must return at least one value column after the H3
      index. Each is aggregated via `agg` at parent resolutions and passed
      through raw at the finest level. Carried H3 index/partition columns
      (names matching `h<res>`, e.g. h0, h3) are dropped from value_columns —
      they're join/partition keys, not values (#319).
    - agg="COUNT_DISTINCT": the value column is the key counted distinctly per
      hex (species richness = distinct specieskey per cell). Exact at finest_res;
      coarser levels roll up with MAX (a lower bound — see `rollup_note`, #331).
    """
    plan = prepare_hex_tiles(
        con=con, sql=sql, finest_res=finest_res,
        min_res=min_res, agg=agg, zoom_offset=zoom_offset,
    )
    if plan["cached"] is not None:
        return cached_result_dict(plan, plan["cached"])
    return build_hex_tiles(con, plan)
