"""Zonal-statistics benchmark for in-place rasters (#644).

Zones are H3 resolution-7 cells (about 5 km2) that hold the fixes of a scale.
Each (cell, scene) pair takes every scene whose footprint holds the cell centre
and whose date is within +-8 days of a fix in the cell. For each pair the task
returns the pixels inside the cell with data, the clear pixels, the snow pixels,
and the mean NDVI over clear pixels.

Pixel rules, shared by every engine:
  - A 10 m pixel belongs to the cell when its centre is inside the hexagon.
  - The read window is the cell's UTM envelope with each edge rounded to the
    nearest pixel boundary (the rule the cog extension uses).
  - SCL comes from the 20 m pixel holding the 10 m pixel's centre (the 10 m and
    20 m grids share an origin in every tile).
  - Data: SCL != 0. Clear: SCL not in (0, 1, 3, 8, 9, 10, 11). Snow: SCL = 11.

Usage:
  python zonal.py prep DATA_DIR SCALE            writes zpairs_<scale>.parquet
  python zonal.py run DATA_DIR SCALE OUT_DIR [ENGINE ...]
  python zonal.py engine ENGINE ZPAIRS PROXY OUT_DIR   (used by run)
"""

import json
import os
import resource
import subprocess
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).parent
COG_PREFIX = "https://sentinel-cogs.s3.us-west-2.amazonaws.com/"
CONCURRENCY = int(os.environ.get("CONCURRENCY", "16"))
EXCLUDE = (0, 1, 3, 8, 9, 10, 11)
SCHEMA = pa.schema([("cell", pa.string()), ("scene_id", pa.string()), ("n_data", pa.int64()),
                    ("n_clear", pa.int64()), ("n_snow", pa.int64()), ("ndvi_mean", pa.float64())])


# ---------------------------------------------------------------- prep

def prep(data: Path, scale: str):
    import datetime as dt
    import duckdb
    import shapely
    from pyproj import Transformer

    con = duckdb.connect()
    con.sql("LOAD h3")
    fixes = f"'{data / f'pairs_{scale}.parquet'}'"
    # Fixes of the scale are those in its point pairs table; take their cells and dates.
    cells = con.sql(f"""
        SELECT h3_h3_to_string(h3_latlng_to_cell(f.lat, f.lon, 7)) AS cell,
               min(f.time) AS t0, max(f.time) AS t1
        FROM '{data / 'fixes.parquet'}' f
        WHERE f.fix_id IN (SELECT fix_id FROM {fixes})
        GROUP BY 1""").fetchall()
    scenes = pq.read_table(data / "scenes.parquet").to_pylist()
    tiles = {r["mgrs"]: r for r in pq.read_table(data / "tiles.parquet").to_pylist()}
    for s in scenes:
        s["t"] = dt.datetime.fromisoformat(s["datetime"].replace("Z", "+00:00"))
        s["geom"] = shapely.from_wkb(s["geom_wkb"])
    tree = shapely.STRtree([s["geom"] for s in scenes])
    out = []
    win = dt.timedelta(days=8)
    for cell, t0, t1 in cells:
        boundary = con.sql(f"SELECT h3_cell_to_boundary_wkt('{cell}')").fetchall()[0][0]
        hexagon = shapely.from_wkt(boundary)
        for i in tree.query(hexagon.centroid, predicate="within"):
            s = scenes[i]
            if not (t0 - win <= s["t"] <= t1 + win):
                continue
            t = tiles[s["mgrs"]]
            tr = Transformer.from_crs(4326, s["epsg"], always_xy=True)
            xs, ys = tr.transform(*hexagon.exterior.coords.xy)
            utm = shapely.Polygon(zip(xs, ys))
            minx, miny, maxx, maxy = utm.bounds
            row = dict(cell=cell, scene_id=s["id"], cloud=s["cloud"], epsg=s["epsg"],
                       red=s["red"], nir=s["nir"], scl=s["scl"], wkt_4326=boundary, wkt_utm=utm.wkt,
                       x0=t["x0"], y0=t["y0"])
            for res in (10, 20):
                c0, c1 = round((minx - t["x0"]) / res), round((maxx - t["x0"]) / res)
                r0, r1 = round((t["y0"] - maxy) / res), round((t["y0"] - miny) / res)
                row.update({f"c0_{res}": c0, f"r0_{res}": r0, f"w_{res}": c1 - c0, f"h_{res}": r1 - r0})
            out.append(row)
    t = pa.Table.from_pylist(out)
    pq.write_table(t, data / f"zpairs_{scale}.parquet")
    print(f"{scale}: {len(cells)} cells, {len(t)} (cell, scene) pairs, "
          f"{len(set(t.column('scene_id').to_pylist()))} scenes")


# ---------------------------------------------------------------- engines

def _stats(red, nir, scl, inside):
    import numpy as np
    data = inside & (scl != 0)
    clear = inside & ~np.isin(scl, EXCLUDE)
    r, n = red[clear].astype("float64"), nir[clear].astype("float64")
    s = r + n
    ok = s != 0
    ndvi = float(((n[ok] - r[ok]) / s[ok]).mean()) if ok.any() else None
    return int(data.sum()), int(clear.sum()), int((inside & (scl == 11)).sum()), ndvi


def _scl_up(scl20, p):
    """SCL at each 10 m pixel of the window, from the 20 m pixel holding its centre."""
    import numpy as np
    rows = (p["r0_10"] + np.arange(p["h_10"])) // 2 - p["r0_20"]
    cols = (p["c0_10"] + np.arange(p["w_10"])) // 2 - p["c0_20"]
    rows = rows.clip(0, scl20.shape[0] - 1)
    cols = cols.clip(0, scl20.shape[1] - 1)
    return scl20[rows][:, cols]


def gdal(rows):
    """rasterio windows per (cell, scene), hexagon mask by pixel centre."""
    import rasterio
    import shapely
    from rasterio.features import geometry_mask
    from rasterio.windows import Window
    from engines import GDAL_ENV

    def scene(group):
        out = []
        with rasterio.open(group[0]["red_url"]) as R, rasterio.open(group[0]["nir_url"]) as N, \
                rasterio.open(group[0]["scl_url"]) as S:
            for p in group:
                w10 = Window(p["c0_10"], p["r0_10"], p["w_10"], p["h_10"])
                w20 = Window(p["c0_20"], p["r0_20"], p["w_20"], p["h_20"])
                red, nir = R.read(1, window=w10, boundless=True, fill_value=0), N.read(1, window=w10, boundless=True, fill_value=0)
                scl = _scl_up(S.read(1, window=w20, boundless=True, fill_value=0), p)
                inside = ~geometry_mask([shapely.from_wkt(p["wkt_utm"])], out_shape=red.shape,
                                        transform=R.window_transform(w10), all_touched=False)
                out.append(dict(cell=p["cell"], scene_id=p["scene_id"],
                                **dict(zip(("n_data", "n_clear", "n_snow", "ndvi_mean"), _stats(red, nir, scl, inside)))))
        return out

    groups = {}
    for p in rows:
        groups.setdefault(p["scene_id"], []).append(p)
    with rasterio.Env(**GDAL_ENV), ThreadPoolExecutor(CONCURRENCY) as ex:
        return pa.Table.from_pylist([x for g in ex.map(scene, groups.values()) for x in g], schema=SCHEMA)


def riotiler(rows):
    """rio-tiler Reader.feature per (cell, scene) and band, as a stateless zonal endpoint does."""
    import numpy as np
    import rasterio
    import shapely
    from rio_tiler.io import Reader
    from rasterio.crs import CRS
    from engines import GDAL_ENV

    def one(p):
        shape = shapely.geometry.mapping(shapely.from_wkt(p["wkt_utm"]))
        crs = CRS.from_epsg(p["epsg"])
        with Reader(p["red_url"]) as src:
            red = src.feature(shape, shape_crs=crs, dst_crs=crs, max_size=None)
        h, w = red.height, red.width
        with Reader(p["nir_url"]) as src:
            nir = src.feature(shape, shape_crs=crs, dst_crs=crs, max_size=None, height=h, width=w)
        with Reader(p["scl_url"]) as src:
            scl = src.feature(shape, shape_crs=crs, dst_crs=crs, max_size=None, height=h, width=w,
                              resampling_method="nearest")
        inside = ~red.array.mask[0]
        stats = _stats(red.array.data[0], nir.array.data[0], scl.array.data[0], inside)
        return dict(cell=p["cell"], scene_id=p["scene_id"],
                    **dict(zip(("n_data", "n_clear", "n_snow", "ndvi_mean"), stats)))

    with rasterio.Env(**GDAL_ENV), ThreadPoolExecutor(CONCURRENCY) as ex:
        return pa.Table.from_pylist(list(ex.map(one, rows)), schema=SCHEMA)


def cog(rows):
    """DuckDB cog: RS_BandAsArray per (cell, scene) and band, masking and NDVI in SQL."""
    import duckdb
    con = duckdb.connect()
    con.sql(f"SET threads={CONCURRENCY}")
    con.sql("LOAD cog")
    con.register("p", pa.Table.from_pylist(rows))
    excl = ", ".join(map(str, EXCLUDE))
    t = con.sql(f"""
        WITH a AS (
          SELECT cell, scene_id, c0_10, r0_10, w_10, c0_20, r0_20, w_20, h_20,
                 RS_BandAsArray(red_url, 1, wkt_utm) AS red,
                 RS_BandAsArray(nir_url, 1, wkt_utm) AS nir,
                 RS_BandAsArray(scl_url, 1, wkt_utm) AS scl
          FROM p),
        px AS (
          SELECT cell, scene_id,
            list_transform(range(len(red)), i -> {{
              'r': red[i + 1], 'n': nir[i + 1],
              's': coalesce(scl[1 + least(greatest((r0_10 + i // w_10) // 2 - r0_20, 0), h_20 - 1) * w_20
                                  + least(greatest((c0_10 + i % w_10) // 2 - c0_20, 0), w_20 - 1)], 0)
            }}) AS v
          FROM a)
        SELECT cell, scene_id,
          len(list_filter(v, x -> x.r IS NOT NULL AND x.s <> 0))::BIGINT AS n_data,
          len(list_filter(v, x -> x.r IS NOT NULL AND x.s NOT IN ({excl})))::BIGINT AS n_clear,
          len(list_filter(v, x -> x.r IS NOT NULL AND x.s = 11))::BIGINT AS n_snow,
          list_avg(list_transform(list_filter(v, x -> x.r IS NOT NULL AND x.s NOT IN ({excl}) AND x.r + x.n <> 0),
                                  x -> (x.n - x.r) / (x.n + x.r))) AS ndvi_mean
        FROM px""").arrow()
    return t.read_all() if hasattr(t, "read_all") else t


ENGINES = {"gdal": gdal, "riotiler": riotiler, "cog": cog}


def _proxy(proxy, path):
    return json.loads(urllib.request.urlopen(proxy + path, timeout=30).read())


def engine_main(name, zpairs, proxy, out_dir):
    rows = pq.read_table(zpairs).to_pylist()
    for r in rows:
        for b in ("red", "nir", "scl"):
            r[b + "_url"] = r[b].replace(COG_PREFIX, proxy + "/")
    runs, result = [], None
    for phase in os.environ.get("PHASES", "cold,warm").split(","):
        _proxy(proxy, "/__reset")
        t0 = time.perf_counter()
        err = None
        try:
            result = ENGINES[name](rows)
        except Exception as e:
            err = f"{type(e).__name__}: {str(e).splitlines()[0][:300]}"
        runs.append(dict(phase=phase, seconds=round(time.perf_counter() - t0, 2), error=err,
                         **_proxy(proxy, "/__stats")))
        print(json.dumps(dict(engine=name, **runs[-1])), flush=True)
        if err:
            break
    meta = dict(engine=name, pairs=len(rows), concurrency=CONCURRENCY,
                peak_rss_mb=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024), runs=runs)
    Path(out_dir, f"z_{name}.json").write_text(json.dumps(meta, indent=1))
    if result is not None:
        pq.write_table(result, Path(out_dir, f"z_{name}.parquet"))


def run_main(data, scale, out, engines):
    import duckdb
    out.mkdir(parents=True, exist_ok=True)
    port = int(os.environ.get("PROXY_PORT", "18703"))
    proxy = subprocess.Popen([sys.executable, str(HERE / "proxy.py"), str(port)])
    time.sleep(1)
    try:
        for e in engines:
            py = os.environ.get("COG_PYTHON", sys.executable) if e == "cog" else sys.executable
            env = dict(os.environ, PYTHONPATH=str(HERE), AWS_SKIP_SIGNATURE="true")
            try:
                subprocess.run([py, str(HERE / "zonal.py"), "engine", e, str(data / f"zpairs_{scale}.parquet"),
                                f"http://127.0.0.1:{port}", str(out)], env=env,
                               timeout=int(os.environ.get("ENGINE_TIMEOUT", "3600")))
            except subprocess.TimeoutExpired:
                Path(out, f"z_{e}.json").write_text(json.dumps(dict(engine=e, error="timeout")))
    finally:
        proxy.terminate()
    con = duckdb.connect()
    ref = out / "z_gdal.parquet"
    for meta_path in sorted(out.glob("z_*.json")):
        meta = json.loads(meta_path.read_text())
        res = out / f"z_{meta['engine']}.parquet"
        cmp = None
        if ref.exists() and res.exists():
            cmp = con.sql(f"""
                SELECT count(*) pairs,
                       count(*) FILTER (WHERE r.n_data = e.n_data AND r.n_clear = e.n_clear AND r.n_snow = e.n_snow) counts_equal,
                       round(max(abs(r.ndvi_mean - e.ndvi_mean)), 4) max_ndvi_diff,
                       round(median(abs(r.n_data - e.n_data) / nullif(r.n_data, 0)), 4) med_rel_count_diff
                FROM '{ref}' r LEFT JOIN '{res}' e USING (cell, scene_id)""").fetchall()[0]
        for run in meta.get("runs", []):
            print(dict(engine=meta["engine"], phase=run["phase"], seconds=run["seconds"], requests=run["requests"],
                       mib=round(run["bytes"] / 2**20, 1), error=run["error"], peak_rss_mb=meta["peak_rss_mb"],
                       compare=cmp))
        if "runs" not in meta:
            print(meta)


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "prep":
        prep(Path(sys.argv[2]), sys.argv[3])
    elif mode == "engine":
        sys.path.insert(0, str(HERE))
        engine_main(*sys.argv[2:6])
    else:
        run_main(Path(sys.argv[2]), sys.argv[3], Path(sys.argv[4]), sys.argv[5:] or list(ENGINES))
