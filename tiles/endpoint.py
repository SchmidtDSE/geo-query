"""Starlette request handler for /tiles/{namespace}/{name}/{z}/{x}/{y}.pbf.

Verified DuckDB signatures (from Task 1 probe, commit 0ff46e8):
- ST_AsMVTGeom(geom, bounds[, extent, buffer, clip_geom]) -> GEOMETRY
  bounds must be BOX_2D, not GEOMETRY. Use struct cast: {'min_x':…}::BOX_2D
- ST_AsMVT(col0[, col1..col4]) -> BLOB  (aggregate)
- h3_polygon_wkt_to_cells(wkt, resolution) -> UBIGINT[]
- h3_cell_to_boundary_wkt(cell) -> VARCHAR
- ST_Transform requires always_xy=true (4th arg) for EPSG:4326→EPSG:3857
"""
import math
import os
import re
import sys
import time
import anyio
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from auth import CALLER_TOKEN
from dbconfig import first_row
from tiles import integrity
from tiles.db import store_marker_connection, store_serve_connection
from tiles.store import keyed, store_for_namespace
from tiles.pyramid import (file_list_sql, lock_is_stale, read_existing_metadata, read_failed,
                           read_lock)
from tiles.tile_math import (
    h3_edge_padding_deg,
    tile_xyz_to_lnglat_bounds,
    zoom_to_h3_res,
)


MVT_CONTENT_TYPE = "application/vnd.mapbox-vector-tile"

# Tile content is deterministic per (hash, z, x, y): the hash is content-addressed
# from the registration inputs, so the same URL always produces the same bytes
# unless the tileset is explicitly purged and rebuilt. "immutable" tells browsers
# and CDNs to serve cached responses without revalidation.
TILE_CACHE_CONTROL = "public, max-age=86400, immutable"
# A private store's tiles are for one caller: no shared cache may keep them.
PRIVATE_TILE_CACHE_CONTROL = "private, max-age=86400, immutable"


def _lng_to_merc_x(lng: float) -> float:
    """Convert longitude (degrees) to Web Mercator X (EPSG:3857)."""
    return lng * 20037508.34 / 180.0


def _lat_to_merc_y(lat: float) -> float:
    """Convert latitude (degrees) to Web Mercator Y (EPSG:3857)."""
    y = math.log(math.tan((90.0 + lat) * math.pi / 360.0)) / (math.pi / 180.0)
    return y * 20037508.34 / 180.0


# Tileset names are content hashes (tile_math.content_hash: 16 hex chars). They
# come from the URL path and are interpolated into SQL, so anything else is
# refused before it reaches DuckDB.
_TILESET_NAME = re.compile(r"^[0-9a-f]{16}$")


def _valid_tileset(namespace: str, name: str) -> bool:
    return store_for_namespace(namespace) is not None and bool(_TILESET_NAME.match(name))


def _readable_store(namespace: str, name: str):
    """The store a request may read, or None (answered with 404).

    A private store (#583) is readable only by its owner's token. Anyone else
    gets the same 404 as for a tileset that does not exist, so a URL tells a
    stranger nothing.
    """
    if not _valid_tileset(namespace, name):
        return None
    store = store_for_namespace(namespace)
    if store.private and CALLER_TOKEN.get() != store.owner:
        return None
    return store


def _tileset_dir(namespace: str, name: str) -> str:
    return f"{store_for_namespace(namespace).base}/hex/{name}"


# (store base, name) -> metadata, oldest dropped first. A tileset's metadata
# changes only when it is rebuilt after its files expired or were changed; the
# check in _tile_files notices that and drops the entry.
_META_CACHE_MAX = 500


def _get_cached_metadata(app_state, store, name: str, refresh: bool = False):
    """The tileset's verified metadata, or None. Kept on app.state after the
    first read. Read uncached by DuckDB (marker_connection), since a rebuild
    rewrites it."""
    cache = getattr(app_state, "_tile_meta_cache", None)
    if cache is None:
        cache = app_state._tile_meta_cache = {}
    key = (store.base, name)
    if refresh:
        cache.pop(key, None)
    meta = cache.get(key)
    if meta is None:
        meta = read_existing_metadata(store_marker_connection(store).cursor(), store.output_uri(name))
        if meta is not None:
            if len(cache) >= _META_CACHE_MAX:
                cache.pop(next(iter(cache), None), None)
            cache[key] = meta
    return meta


# How long a client is told to wait before fetching metadata.json again while
# the tileset's build is still running (#500).
BUILDING_RETRY_AFTER_SECONDS = 5


def _build_in_progress(namespace: str, name: str):
    """Return the seconds a live build of this tileset has run, or None.

    A build is live while its lock.json has a fresh heartbeat and no
    failed.json was written after the lock's build started. Called only when
    metadata.json is missing, so a finished tileset never pays for these reads.
    Reads go through marker_connection(): the tile connection would keep
    returning the lock's first heartbeat.
    """
    output_uri = f"{_tileset_dir(namespace, name)}/"
    cur = store_marker_connection(store_for_namespace(namespace)).cursor()
    lock = read_lock(cur, output_uri)
    if lock is None or lock_is_stale(lock):
        return None
    started = lock.get("started_at")
    if not isinstance(started, (int, float)):
        return None
    failed = read_failed(cur, output_uri)
    if failed is not None and failed.get("failed_at", 0) >= started:
        return None
    return round(time.time() - started, 1)


def _boundary_geom_sql(touches_dateline: bool) -> str:
    """Return a SQL scalar expression for cell `src.h`'s H3 boundary polygon,
    already projected to EPSG:3857 (web mercator).

    Non-dateline tiles: ST_Transform of the raw EPSG:4326 boundary.

    Dateline tiles: `h3_cell_to_boundary_wkt` emits a cell straddling +/-180 as
    a single ring whose longitudes jump +179.9 -> -179.9 (#164). We rebuild it
    in a continuous frame (shift each vertex +/-360 to stay within 180 deg of
    the cell's center longitude) AND project to mercator *by hand* rather than
    via ST_Transform. ST_Transform re-normalizes longitude into [-180,180],
    which would undo the unwrap (e.g. -180.16 -> +179.84) and recreate a
    globe-spanning polygon -> the horizontal streaks of #201. Mercator x is
    linear in lng, so projecting the shifted (possibly out-of-range) longitudes
    directly keeps the cell continuous just past the world edge, where
    ST_AsMVTGeom clips it cleanly. Only the edge tile columns pass
    touches_dateline=True. x/y formulas match _lng_to_merc_x / _lat_to_merc_y
    (and EPSG:3857) so dateline cells line up with the ST_Transform'd rest.
    """
    if not touches_dateline:
        return ("ST_Transform(h3_cell_to_boundary_wkt(src.h)::GEOMETRY, "
                "'EPSG:4326', 'EPSG:3857', true)")
    scale = 20037508.34 / 180.0
    return f"""(
        WITH _v AS (
          SELECT ST_X(d.geom) AS x, ST_Y(d.geom) AS y, d.path[1] AS idx
          FROM UNNEST(ST_Dump(ST_Points(
                 h3_cell_to_boundary_wkt(src.h)::GEOMETRY))) AS u(d)
        ),
        _c AS (
          SELECT (MAX(x) - MIN(x)) > 180 AS crosses,
                 h3_cell_to_lng(src.h) AS ref
          FROM _v
        )
        SELECT ST_MakePolygon(ST_MakeLine(list(ST_Point(
          (CASE WHEN _c.crosses AND (_v.x - _c.ref) >  180 THEN _v.x - 360
                WHEN _c.crosses AND (_v.x - _c.ref) < -180 THEN _v.x + 360
                ELSE _v.x END) * {scale},
          ln(tan((90.0 + _v.y) * pi() / 360.0)) / (pi() / 180.0) * {scale}
          ) ORDER BY _v.idx)))
        FROM _v, _c
      )"""


def _padded_bounds(z: int, x: int, y: int, target_res: int) -> tuple:
    """(south, north, west, east) of the window cells are selected from."""
    west, south, east, north = tile_xyz_to_lnglat_bounds(z, x, y)
    # Widen the cell-selection window by ~one hex circumradius so boundary-
    # crossing hexes are emitted by every tile they touch (#188). pad_lng grows
    # with latitude; use the pole-most edge so the wider side covers the tile.
    pad_lat, pad_lng = h3_edge_padding_deg(target_res, max(abs(north), abs(south)))
    south_p = south - pad_lat
    north_p = north + pad_lat
    west_p = west - pad_lng
    east_p = east + pad_lng
    return south_p, north_p, west_p, east_p


def _bbox_h0_sql(z: int, south_p: float, north_p: float, west_p: float, east_p: float) -> str:
    """SQL for the h0 cells a tile may touch (see _build_tile_sql)."""
    if z <= 2:
        return "SELECT CAST(UNNEST(h3_get_res0_cells()) AS BIGINT) AS h0"
    # 8x8 grid → sample spacing ~tile_width/7. At z>=3 tile width <= 45°
    # while h0 diameter is ~15° (Earth/12 cells), so every overlapping h0
    # cell receives at least one sample point. Sample the padded bbox so an
    # edge hex sitting in a neighboring h0 partition isn't pruned away.
    #
    # Bounds are CAST to DOUBLE: a sub-1 high-precision float literal (e.g.
    # 0.2033…, produced when the seam pad shifts an equator/meridian tile
    # edge off 0.0) is typed by DuckDB as DECIMAL(18,17) — one integer digit
    # — and the grid subtraction with the opposite bound (>=10°) overflows it,
    # 500-ing equatorial mid-zoom tiles on global data (#204). Double
    # arithmetic sidesteps the decimal typing entirely.
    def _d(v: float) -> str:
        return f"CAST({v!r} AS DOUBLE)"
    lat_expr = f"{_d(south_p)} + (i/7.0) * ({_d(north_p)} - {_d(south_p)})"
    lng_expr = f"{_d(west_p)} + (j/7.0) * ({_d(east_p)} - {_d(west_p)})"
    return (
        "SELECT DISTINCT CAST(h3_latlng_to_cell(\n"
        f"  {lat_expr},\n"
        f"  {lng_expr},\n"
        "  0\n"
        ") AS BIGINT) AS h0\n"
        "FROM range(8) t1(i), range(8) t2(j)"
    )


def _build_tile_sql(namespace: str, name: str, z: int, x: int, y: int,
                    target_res: int, finest_res: int,
                    files: list | None = None) -> str:
    """Produce the SQL that returns a single BLOB row (the MVT for this tile).

    `files` names the tileset files to read (see _tile_files). Without it, for
    a tileset from before files were recorded, the level is read by a glob.

    Strategy:
      1. Compute the tile's lng/lat bbox and web-mercator BOX_2D (Python-side).
      2. Restrict the parquet scan to the h0 partitions overlapping the tile
         bbox. SEMI JOIN against a `bbox_h0` CTE lets DuckDB hive-prune the
         partitioned pyramid to a handful of files instead of scanning the
         entire globe at the target resolution.
      3. Filter pyramid rows where the cell's center lat/lng falls inside the
         tile bbox *widened by one hex circumradius* (h3_edge_padding_deg).
         A hex straddling a tile edge has its center in one tile but its body
         in both; the pad makes every tile it touches emit it, so the renderer
         draws the full hex on both sides of the seam (#188). The same hex thus
         appears in several neighboring tiles — harmless for rendering, and
         ST_AsMVTGeom's buffer lets MapLibre stitch the duplicates seamlessly.
      4. Project cell geometries with ST_AsMVTGeom then aggregate with ST_AsMVT.

    bbox_h0 candidate-cell derivation:
      H3's polygon_wkt_to_cells uses "center inside polygon" semantics. At
      res=0 a single base cell is ~1700 km wide, so any tile smaller than that
      contains no h0 centers and the polygon call returns nothing. Instead we
      sample h3_latlng_to_cell across a grid covering the bbox. At z<=2 the
      tile is large enough that grid sampling can still miss h0s in the gaps
      (sample spacing > h0 diameter), so we fall back to the full set of 122
      base cells — cheap at low zoom because the target partition is small.

    Notes:
    - ST_AsMVTGeom requires BOX_2D (not GEOMETRY). We build it as a struct cast.
    - ST_Transform needs always_xy=true (4th arg) for EPSG:4326→EPSG:3857.
    """
    west, south, east, north = tile_xyz_to_lnglat_bounds(z, x, y)
    tileset = _tileset_dir(namespace, name)
    # Only the edge tile columns (x=0 west=-180, x=2^z-1 east=+180) can hold
    # cells whose boundary crosses the antimeridian; unwrap geometry only there.
    touches_dateline = west <= -179.999 or east >= 179.999
    boundary_geom = _boundary_geom_sql(touches_dateline)
    # ST_AsMVTGeom bounds stay the *exact* tile bbox — the merc projection must
    # map cell coords to true tile pixels. The seam pad widens only the cell
    # SELECTION window (below), not the projection bounds.
    mx_w = _lng_to_merc_x(west)
    mx_e = _lng_to_merc_x(east)
    my_s = _lat_to_merc_y(south)
    my_n = _lat_to_merc_y(north)

    south_p, north_p, west_p, east_p = _padded_bounds(z, x, y, target_res)
    bbox_h0_sql = _bbox_h0_sql(z, south_p, north_p, west_p, east_p)
    source = (file_list_sql([f"{tileset}/{f}" for f in files]) if files is not None
              else f"'{tileset}/res={target_res}/**/*.parquet'")

    return f"""
        WITH bbox_h0 AS (
          {bbox_h0_sql}
        ),
        src AS (
          SELECT p.* FROM read_parquet(
            {source},
            hive_partitioning=true
          ) p
          SEMI JOIN bbox_h0 USING (h0)
          WHERE h3_cell_to_lat(p.h) BETWEEN {south_p} AND {north_p}
            AND h3_cell_to_lng(p.h) BETWEEN {west_p} AND {east_p}
        ),
        projected AS (
          SELECT
            ST_AsMVTGeom(
              -- boundary_geom is already EPSG:3857 (_boundary_geom_sql projects
              -- it; the dateline branch by hand to avoid ST_Transform re-wrapping
              -- the unwrap into globe-spanning streaks, #201).
              -- ST_MakeValid repairs cells whose mercator projection is still
              -- degenerate/self-intersecting — at coarse zoom near the mercator
              -- latitude limit (~±85.05°) a projected H3 boundary can become
              -- invalid, and ST_AsMVTGeom (an aggregate over the whole tile)
              -- raises TopologyException, 500-ing the *entire* tile on one bad
              -- cell. Validating per-cell keeps one degenerate hex from taking
              -- down a global/pole-spanning tileset's coarse tiles (#197).
              ST_MakeValid({boundary_geom}),
              {{'min_x': {mx_w}, 'min_y': {my_s}, 'max_x': {mx_e}, 'max_y': {my_n}}}::BOX_2D,
              4096, 256, true
            ) AS geom,
            src.* EXCLUDE (h, h0)
          FROM src
        )
        SELECT ST_AsMVT(projected) FROM projected WHERE geom IS NOT NULL
    """


def _run_tile_query(con, sql: str) -> bytes:
    """Run the tile SQL on a fresh cursor and return raw MVT bytes (or empty)."""
    cur = con.cursor()
    row = first_row(cur.sql(sql))
    if row is None or row[0] is None:
        return b""
    return bytes(row[0])


_H0_PARTITION = re.compile(r"/h0=(\d+)/")


def _tile_files(con, meta: dict, z: int, x: int, y: int, target_res: int) -> list:
    """The tileset files one tile reads: the level's files, and on a level
    partitioned by h0 only those for the h0 cells the tile may touch."""
    level = [f for f in meta["files"] if f.startswith(f"res={target_res}/")]
    if z <= 2 or not any(_H0_PARTITION.search(f) for f in level):
        return level
    bounds = _padded_bounds(z, x, y, target_res)
    h0s = {str(r[0]) for r in con.cursor().sql(_bbox_h0_sql(z, *bounds)).fetchall()}
    return [f for f in level if (m := _H0_PARTITION.search(f)) is None or m.group(1) in h0s]


def _plan_tile(app_state, con, store, namespace: str, name: str, z: int, x: int, y: int,
               recheck: bool = False):
    """(sql, target_res) for one tile. (None, None) when there is no such
    tileset or its files are gone or changed; (None, res) when the tile is
    empty. Raises StorageUnavailable when the files could not be checked.
    `recheck` reads the metadata and checks the files again, whatever is
    remembered: used after the files failed to read."""
    for refresh in ((True,) if recheck else (False, True)):
        meta = _get_cached_metadata(app_state, store, name, refresh=refresh)
        if meta is None:
            return None, None
        target_res = _target_res(meta, z)
        if not meta.get("files"):
            # Built before files were recorded. Read by a glob, which is only
            # safe where nobody else can write.
            if not keyed(store):
                return None, None
            return _build_tile_sql(namespace, name, z, x, y, target_res, meta["finest_res"]), target_res
        files = _tile_files(con, meta, z, x, y, target_res)
        if not files:
            return None, target_res
        tags, uri = {f: meta["files"][f] for f in files}, store.output_uri(name)
        if (integrity.files_present(store_marker_connection(store).cursor(), store, uri, tags)
                if recheck else integrity.files_servable(store, uri, tags)):
            return _build_tile_sql(namespace, name, z, x, y, target_res, meta["finest_res"],
                                   files=files), target_res
        # Perhaps another replica rebuilt the tileset: read its metadata again.
    print(f"[tile-serve] {namespace}/{name} files missing or changed; not served", file=sys.stderr)
    return None, None


def _target_res(meta: dict, z: int) -> int:
    # Adaptive zoom->res (#188): bounds + feature_count_finest let the mapping
    # pick the finest res that keeps each tile within the cell budget, so bounded
    # data (CA) shows finer hexes at mid-zoom than global data does. Both fields
    # are present in all post-#178 metadata; .get keeps pre-#178 tilesets on the
    # legacy linear mapping. Budget is ops-tunable via TILE_TARGET_CELLS_PER_TILE.
    return zoom_to_h3_res(
        z,
        min_res=meta["min_res"],
        finest_res=meta["finest_res"],
        zoom_offset=meta["zoom_offset"],
        feature_count_finest=meta.get("feature_count_finest"),
        bounds=meta.get("bounds"),
        target_cells_per_tile=int(
            os.environ.get("TILE_TARGET_CELLS_PER_TILE", "4000")
        ),
    )


def _serve_connection(request: Request, store):
    """The shared tile connection, or an isolated store's own (#583, #594)."""
    if store.isolated:
        return store_serve_connection(store)
    return request.app.state.tile_con


def _cache_control(store) -> str:
    return PRIVATE_TILE_CACHE_CONTROL if store.private else TILE_CACHE_CONTROL


async def serve_metadata(request: Request) -> Response:
    """GET /tiles/{namespace}/{name}/metadata.json

    Serve the tileset's metadata sidecar (value_stats, bounds, layer_name,
    value_columns, finest_res, ...) from the same origin as the tiles. The
    client derives this URL from the tile_url template by swapping the
    `/{z}/{x}/{y}.pbf` suffix for `metadata.json`, then reads the color-scale
    inputs directly — so they never have to be transcribed through an LLM's
    tool-call arguments (where weak models corrupt the large value_stats JSON,
    silently dropping the layer-add; see the hex-not-showing investigation).
    """
    namespace = request.path_params["namespace"]
    name = request.path_params["name"]

    store = _readable_store(namespace, name)
    if store is None:
        return Response(status_code=404)

    meta = await anyio.to_thread.run_sync(
        _get_cached_metadata, request.app.state, store, name
    )
    if meta is None:
        # A build still running answers 202 rather than 404, so a client
        # that fetches early can tell "not ready yet" from "no such tileset"
        # (#500). Tiles keep their 404: a map library would keep a 2xx tile.
        elapsed = await anyio.to_thread.run_sync(
            _build_in_progress, namespace, name
        )
        if elapsed is None:
            return Response(status_code=404)
        return JSONResponse(
            {"status": "running", "elapsed_seconds": elapsed},
            status_code=202,
            headers={
                "Cache-Control": "no-store",
                "Retry-After": str(BUILDING_RETRY_AFTER_SECONDS),
            },
        )
    # The file list and build time are the server's own bookkeeping.
    public = {k: v for k, v in meta.items() if k not in ("files", "built_at")}
    return JSONResponse(public, headers={"Cache-Control": _cache_control(store)})


async def serve_tile(request: Request) -> Response:
    """GET /tiles/{namespace}/{name}/{z}/{x}/{y}.pbf"""
    namespace = request.path_params["namespace"]
    name = request.path_params["name"]
    z = int(request.path_params["z"])
    x = int(request.path_params["x"])
    y = int(request.path_params["y"])

    store = _readable_store(namespace, name)
    if store is None:
        return Response(status_code=404)

    con = _serve_connection(request, store)
    failed_sql = None
    # A read can fail because a file was overwritten or expired since it was
    # last checked. Then check again: a lost tileset answers 404, and one
    # rebuilt meanwhile, whose files have new names, is read once more.
    for recheck in (False, True):
        try:
            sql, target_res = await anyio.to_thread.run_sync(
                _plan_tile, request.app.state, con, store, namespace, name, z, x, y, recheck)
        except integrity.StorageUnavailable as e:
            print(f"Tile {z}/{x}/{y} not checked: {e}", file=sys.stderr)
            return Response(status_code=503, headers={"Cache-Control": "no-store", "Retry-After": "5"})
        if target_res is None:
            return Response(status_code=404)
        if sql is None:
            return Response(status_code=204, headers={"Cache-Control": _cache_control(store)})
        if sql == failed_sql:
            return Response(status_code=500)
        t0 = time.perf_counter()
        try:
            mvt_bytes = await anyio.to_thread.run_sync(_run_tile_query, con, sql)
            break
        except Exception as e:
            print(f"Tile {z}/{x}/{y} error: {e}", file=sys.stderr)
            failed_sql = sql
    else:
        return Response(status_code=500)
    # Per-tile serve timing (#178) — grep [tile-serve] to spot fat/slow tiles
    # (the symptom of an over-fine zoom->resolution mapping).
    print(
        f"[tile-serve] {namespace}/{name} z={z} x={x} y={y} res={target_res} "
        f"bytes={len(mvt_bytes)} {(time.perf_counter() - t0) * 1000:.0f}ms",
        file=sys.stderr,
    )

    if not mvt_bytes:
        return Response(status_code=204, headers={"Cache-Control": _cache_control(store)})
    return Response(
        content=mvt_bytes,
        media_type=MVT_CONTENT_TYPE,
        headers={"Cache-Control": _cache_control(store)},
    )
