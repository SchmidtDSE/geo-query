"""Build the inputs for the in-place raster benchmark (#644).

Writes to DATA_DIR:
  fixes.parquet   Red Desert to Hoback mule deer fixes, 2016-2019
  scenes.parquet  Sentinel-2 L2A COG scenes on Earth Search over the herd, deduplicated
  tiles.parquet   UTM origin of each MGRS tile at 10 m and 20 m
  pairs_<scale>.parquet  one row per (fix, scene) whose footprint holds the fix
                  and whose date is within +-8 days, with UTM pixel indices

Every engine reads the pairs table, so all engines do the same reads and the
benchmark measures I/O, not lookup or reprojection.

Usage: python prep.py DATA_DIR
"""

import datetime as dt
import json
import sys
import urllib.request
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pystac_client
import rasterio
import shapely
from pyproj import Transformer

TRACKS_URL = "https://s3-west.nrp-nautilus.io/public-usgs-ungulate-migration/ungulate-routes-wy-timed.geojson"
HERD = "RedDesertRoutesVer12019update"
EARTH_SEARCH = "https://earth-search.aws.element84.com/v1"
WINDOW_DAYS = 8
COG_PREFIX = "https://sentinel-cogs.s3.us-west-2.amazonaws.com/"


def fixes(data: Path):
    out = data / "fixes.parquet"
    if out.exists():
        return pq.read_table(out)
    req = urllib.request.Request(TRACKS_URL, headers={"Accept-Encoding": "gzip"})
    raw = urllib.request.urlopen(req).read()
    if raw[:2] == b"\x1f\x8b":
        import gzip
        raw = gzip.decompress(raw)
    rows = []
    for f in json.loads(raw)["features"]:
        p = f["properties"]
        if p["herd"] != HERD:
            continue
        ts = p["timestamps"]
        ts = json.loads(ts) if isinstance(ts, str) else ts
        for i, (t, (lon, lat)) in enumerate(zip(ts, f["geometry"]["coordinates"])):
            time = dt.datetime.fromtimestamp(t / 1000, dt.timezone.utc)
            if 2016 <= time.year <= 2019:
                rows.append(dict(track_id=p["track_id"], season=p["season"], seq=i, lon=lon, lat=lat, time=time))
    t = pa.Table.from_pylist(rows)
    t = t.append_column("fix_id", pa.array(np.arange(len(t), dtype=np.int64)))
    pq.write_table(t, out)
    return t


def scenes(data: Path, bbox):
    out = data / "scenes.parquet"
    if out.exists():
        return pq.read_table(out)
    client = pystac_client.Client.open(EARTH_SEARCH)
    rows = []
    for year in range(2016, 2020):
        # Earth Search returns 500 for large pages over this range; 100 works.
        search = client.search(collections=["sentinel-2-l2a"], bbox=bbox,
                               datetime=f"{year}-01-01/{year}-12-31", limit=100)
        for it in search.items_as_dicts():
            a, p = it["assets"], it["properties"]
            rows.append(dict(
                id=it["id"], datetime=p["datetime"], mgrs=p.get("grid:code"),
                cloud=p.get("eo:cloud_cover"), epsg=int(p["proj:epsg"]),
                red=a["red"]["href"], nir=a["nir"]["href"], scl=a["scl"]["href"],
                geom_wkb=shapely.geometry.shape(it["geometry"]).wkb))
    # Reprocessed copies share tile and date (S2A_12TXQ_20171231_0_L2A, ..._1_L2A);
    # keep the highest processing number. Drop items whose bands are not COGs
    # (a few 2019 items point to requester-pays JP2s, boettiger-lab/nautilus#13).
    best = {}
    for r in rows:
        if not all(r[k].startswith(COG_PREFIX) for k in ("red", "nir", "scl")):
            continue
        sat, tile, date, n, _ = r["id"].split("_")
        key = (sat, tile, date)
        if key not in best or int(n) > int(best[key]["id"].split("_")[3]):
            best[key] = r
    t = pa.Table.from_pylist(sorted(best.values(), key=lambda r: r["datetime"]))
    pq.write_table(t, out)
    print(f"scenes: {len(rows)} items, {len(t)} after dedup and COG filter")
    return t


def tiles(data: Path, sc):
    out = data / "tiles.parquet"
    if out.exists():
        return {r["mgrs"]: r for r in pq.read_table(out).to_pylist()}
    first = {}
    for r in sc.to_pylist():
        first.setdefault(r["mgrs"], r)
    rows = []
    for mgrs, r in first.items():
        with rasterio.open(r["red"]) as d10, rasterio.open(r["scl"]) as d20:
            rows.append(dict(mgrs=mgrs, epsg=r["epsg"],
                             x0=d10.transform.c, y0=d10.transform.f,
                             w10=d10.width, h10=d10.height, w20=d20.width, h20=d20.height,
                             x0_20=d20.transform.c, y0_20=d20.transform.f))
    pq.write_table(pa.Table.from_pylist(rows), out)
    return {r["mgrs"]: r for r in rows}


def pairs(fx, sc, tl):
    f = fx.to_pylist()
    s = sc.to_pylist()
    pts = shapely.points([r["lon"] for r in f], [r["lat"] for r in f])
    ftime = np.array([r["time"].timestamp() for r in f])
    tree = shapely.STRtree(pts)
    out = []
    for r in s:
        geom = shapely.from_wkb(r["geom_wkb"])
        st = dt.datetime.fromisoformat(r["datetime"].replace("Z", "+00:00")).timestamp()
        idx = tree.query(geom, predicate="contains")
        idx = idx[np.abs(ftime[idx] - st) <= WINDOW_DAYS * 86400]
        if not len(idx):
            continue
        t = tl[r["mgrs"]]
        tr = Transformer.from_crs(4326, r["epsg"], always_xy=True)
        x, y = tr.transform([f[i]["lon"] for i in idx], [f[i]["lat"] for i in idx])
        for i, xi, yi in zip(idx, x, y):
            c10, r10 = int((xi - t["x0"]) // 10), int((t["y0"] - yi) // 10)
            c20, r20 = int((xi - t["x0_20"]) // 20), int((t["y0_20"] - yi) // 20)
            if not (0 <= c10 < t["w10"] and 0 <= r10 < t["h10"]):
                continue
            out.append(dict(fix_id=f[i]["fix_id"], scene_id=r["id"], cloud=r["cloud"],
                            dt_days=(st - ftime[i]) / 86400, x=xi, y=yi, lon=f[i]["lon"], lat=f[i]["lat"],
                            epsg=r["epsg"], red=r["red"], nir=r["nir"], scl=r["scl"],
                            col10=c10, row10=r10, col20=c20, row20=r20))
    return pa.Table.from_pylist(out)


def scale_fixes(fx, scale):
    f = fx.to_pylist()
    if scale == "s3":
        return fx
    spring18 = [r for r in f if r["time"].year == 2018 and r["season"] == "spring"]
    if scale == "s2":
        ids = {r["fix_id"] for r in spring18}
    else:
        # One track: the 2018 spring track whose point count is closest to 100.
        by = {}
        for r in spring18:
            by.setdefault(r["track_id"], []).append(r)
        track = min(by, key=lambda k: abs(len(by[k]) - 100))
        ids = {r["fix_id"] for r in by[track]}
        days = (max(r["time"] for r in by[track]) - min(r["time"] for r in by[track])).days
        print(f"s1 track {track}: {len(ids)} fixes over {days} days")
    return fx.filter(pa.array([i in ids for i in fx.column("fix_id").to_pylist()]))


def main():
    data = Path(sys.argv[1])
    data.mkdir(parents=True, exist_ok=True)
    fx = fixes(data)
    lon, lat = fx.column("lon").to_numpy(), fx.column("lat").to_numpy()
    sc = scenes(data, [lon.min(), lat.min(), lon.max(), lat.max()])
    tl = tiles(data, sc)
    for scale in ("s1", "s2", "s3"):
        sf = scale_fixes(fx, scale)
        p = pairs(sf, sc, tl)
        pq.write_table(p, data / f"pairs_{scale}.parquet")
        nfix = len(set(p.column("fix_id").to_pylist())) if len(p) else 0
        nsc = len(set(p.column("scene_id").to_pylist())) if len(p) else 0
        print(f"{scale}: {len(sf)} fixes, {nfix} with a scene, {len(p)} pairs, {nsc} scenes")


if __name__ == "__main__":
    main()
