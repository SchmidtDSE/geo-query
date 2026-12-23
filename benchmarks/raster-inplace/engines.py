"""Point-read engines for the in-place raster benchmark (#644).

Each engine reads red, nir and scl for every (fix, scene) pair in a pairs table
and returns (fix_id, scene_id, red, nir, scl). Reads go through the counting
proxy (proxy.py), so URLs are rewritten from the sentinel-cogs host to it.

Every engine runs with CONCURRENCY-way parallelism: a thread pool for the
Python engines and `threads` for DuckDB.

Usage: python engines.py ENGINE PAIRS_PARQUET PROXY_URL OUT_DIR
Runs the engine twice in one process (cold, then warm) and writes
OUT_DIR/<engine>.parquet and OUT_DIR/<engine>.json.
"""

import json
import os
import resource
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pyarrow.parquet as pq

COG_PREFIX = "https://sentinel-cogs.s3.us-west-2.amazonaws.com/"
CONCURRENCY = int(os.environ.get("CONCURRENCY", "16"))
NODATA = -9999

# GDAL settings for COGs over HTTP, as titiler and rio-tiler deployments use them.
GDAL_ENV = dict(
    GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR",
    CPL_VSIL_CURL_ALLOWED_EXTENSIONS=".tif",
    GDAL_HTTP_MERGE_CONSECUTIVE_RANGES="YES",
    GDAL_INGESTED_BYTES_AT_OPEN="32768",
    VSI_CACHE="TRUE",
    GDAL_HTTP_MAX_RETRY="3",
    GDAL_HTTP_RETRY_DELAY="1",
)


def _rows(pairs, proxy):
    rows = pairs.to_pylist()
    for r in rows:
        for b in ("red", "nir", "scl"):
            r[b + "_url"] = r[b].replace(COG_PREFIX, proxy + "/")
    return rows


def _by_scene(rows):
    g = {}
    for r in rows:
        g.setdefault(r["scene_id"], []).append(r)
    return list(g.values())


def _table(out):
    return pa.Table.from_pylist(out, schema=pa.schema([
        ("fix_id", pa.int64()), ("scene_id", pa.string()),
        ("red", pa.int32()), ("nir", pa.int32()), ("scl", pa.int32())]))


def gdal(rows):
    """rasterio (GDAL /vsicurl/): open each band of a scene once, read 1x1 windows."""
    import rasterio
    from rasterio.windows import Window

    def scene(group):
        r0 = group[0]
        out = {id(r): {} for r in group}
        for band, res in (("red", 10), ("nir", 10), ("scl", 20)):
            with rasterio.open(r0[band + "_url"]) as ds:
                for r in group:
                    c, w = (r["col10"], r["row10"]) if res == 10 else (r["col20"], r["row20"])
                    out[id(r)][band] = int(ds.read(1, window=Window(c, w, 1, 1))[0, 0])
        return [dict(fix_id=r["fix_id"], scene_id=r["scene_id"], **out[id(r)]) for r in group]

    with rasterio.Env(**GDAL_ENV), ThreadPoolExecutor(CONCURRENCY) as ex:
        return _table([x for g in ex.map(scene, _by_scene(rows)) for x in g])


def riotiler(rows):
    """rio-tiler Reader.point per pair and band, as a stateless point endpoint does."""
    import rasterio
    from rio_tiler.io import Reader

    def one(r):
        v = {}
        for band in ("red", "nir", "scl"):
            with Reader(r[band + "_url"]) as src:
                v[band] = int(src.point(r["lon"], r["lat"]).data[0])
        return dict(fix_id=r["fix_id"], scene_id=r["scene_id"], **v)

    with rasterio.Env(**GDAL_ENV), ThreadPoolExecutor(CONCURRENCY) as ex:
        return _table(list(ex.map(one, rows)))


def _duckdb(extension):
    import duckdb
    con = duckdb.connect()
    con.sql(f"SET threads={CONCURRENCY}")
    con.sql("LOAD httpfs")
    con.sql(f"LOAD {extension}")
    return con


def raster_row(rows):
    """DuckDB raster: RT_RasterValue per pair and band."""
    con = _duckdb("raster")
    con.register("p", pa.Table.from_pylist(rows))
    return _arrow(con.sql(f"""
        SELECT fix_id, scene_id,
          RT_RasterValue(red_url, 0, col10::INT, row10::INT, {NODATA}::DOUBLE)::INT AS red,
          RT_RasterValue(nir_url, 0, col10::INT, row10::INT, {NODATA}::DOUBLE)::INT AS nir,
          RT_RasterValue(scl_url, 0, col20::INT, row20::INT, {NODATA}::DOUBLE)::INT AS scl
        FROM p"""))


def raster_batch(rows):
    """DuckDB raster: RT_RasterValues once per scene and band."""
    con = _duckdb("raster")
    con.register("p", pa.Table.from_pylist(rows))
    return _arrow(con.sql(f"""
        WITH g AS (
          SELECT scene_id, any_value(red_url) red_url, any_value(nir_url) nir_url, any_value(scl_url) scl_url,
                 list(fix_id ORDER BY fix_id) fids,
                 list(col10::INT ORDER BY fix_id) c10, list(row10::INT ORDER BY fix_id) r10,
                 list(col20::INT ORDER BY fix_id) c20, list(row20::INT ORDER BY fix_id) r20
          FROM p GROUP BY scene_id),
        v AS (
          SELECT scene_id, fids,
                 RT_RasterValues(red_url, 0, c10, r10, {NODATA}::DOUBLE) reds,
                 RT_RasterValues(nir_url, 0, c10, r10, {NODATA}::DOUBLE) nirs,
                 RT_RasterValues(scl_url, 0, c20, r20, {NODATA}::DOUBLE) scls
          FROM g)
        SELECT unnest(fids) fix_id, scene_id,
               unnest(reds)::INT red, unnest(nirs)::INT nir, unnest(scls)::INT scl
        FROM v"""))


def cog_row(rows):
    """DuckDB cog: RS_Value per pair and band, in native UTM coordinates."""
    con = _duckdb("cog")
    con.register("p", pa.Table.from_pylist(rows))
    return _arrow(con.sql("""
        SELECT fix_id, scene_id,
          RS_Value(red_url, x, y)::INT AS red,
          RS_Value(nir_url, x, y)::INT AS nir,
          RS_Value(scl_url, x, y)::INT AS scl
        FROM p"""))


def cog_batch(rows):
    """DuckDB cog: RS_Values once per scene and band."""
    con = _duckdb("cog")
    con.register("p", pa.Table.from_pylist(rows))
    return _arrow(con.sql("""
        WITH g AS (
          SELECT scene_id, any_value(red_url) red_url, any_value(nir_url) nir_url, any_value(scl_url) scl_url,
                 list(fix_id ORDER BY fix_id) fids, list(x ORDER BY fix_id) xs, list(y ORDER BY fix_id) ys
          FROM p GROUP BY scene_id),
        v AS (
          SELECT scene_id, fids, RS_Values(red_url, xs, ys) reds, RS_Values(nir_url, xs, ys) nirs,
                 RS_Values(scl_url, xs, ys) scls
          FROM g)
        SELECT unnest(fids) fix_id, scene_id,
               unnest(reds)::INT red, unnest(nirs)::INT nir, unnest(scls)::INT scl
        FROM v"""))


def _arrow(rel):
    t = rel.arrow()
    return t.read_all() if hasattr(t, "read_all") else t


ENGINES = {"gdal": gdal, "riotiler": riotiler, "raster_row": raster_row,
           "raster_batch": raster_batch, "cog_row": cog_row, "cog_batch": cog_batch}


def _proxy(proxy, path):
    return json.loads(urllib.request.urlopen(proxy + path, timeout=30).read())


def main():
    name, pairs_path, proxy, out_dir = sys.argv[1:5]
    fn = ENGINES[name]
    rows = _rows(pq.read_table(pairs_path), proxy)
    runs = []
    result = None
    for phase in os.environ.get("PHASES", "cold,warm").split(","):
        _proxy(proxy, "/__reset")
        t0 = time.perf_counter()
        err = None
        try:
            result = fn(rows)
        except Exception as e:
            err = f"{type(e).__name__}: {str(e).splitlines()[0][:300]}"
        secs = time.perf_counter() - t0
        runs.append(dict(phase=phase, seconds=round(secs, 2), error=err, **_proxy(proxy, "/__stats")))
        print(json.dumps(dict(engine=name, **runs[-1])), flush=True)
        if err:
            break
    peak_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    meta = dict(engine=name, pairs=len(rows), concurrency=CONCURRENCY, peak_rss_mb=round(peak_mb), runs=runs)
    with open(os.path.join(out_dir, f"{name}.json"), "w") as f:
        json.dump(meta, f, indent=1)
    if result is not None:
        pq.write_table(result, os.path.join(out_dir, f"{name}.parquet"))


if __name__ == "__main__":
    main()
