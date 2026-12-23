"""Run the point-sampling benchmark for one scale (#644).

Starts the counting proxy, runs each engine in its own process (cold, then
warm), compares every engine's values with the GDAL reference, and computes the
per-fix NDVI answer from the reference.

`cog` has no build for DuckDB 2.0.1 (the community repository's v2.0.1 path
serves a 1.5.5 binary), so the cog engines run under COG_PYTHON, an interpreter
with duckdb 1.5.5.

Usage: python run.py DATA_DIR SCALE OUT_DIR [ENGINE ...]
"""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import duckdb

HERE = Path(__file__).parent
PORT = int(os.environ.get("PROXY_PORT", "18701"))
ALL = ["gdal", "riotiler", "raster_row", "raster_batch", "cog_row", "cog_batch"]
TIMEOUT = int(os.environ.get("ENGINE_TIMEOUT", "3600"))


def main():
    data, scale, out = Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3])
    engines = sys.argv[4:] or ALL
    out.mkdir(parents=True, exist_ok=True)
    pairs = data / f"pairs_{scale}.parquet"
    proxy = subprocess.Popen([sys.executable, str(HERE / "proxy.py"), str(PORT)])
    time.sleep(1)
    try:
        for e in engines:
            py = os.environ.get("COG_PYTHON", sys.executable) if e.startswith("cog") else sys.executable
            try:
                subprocess.run([py, str(HERE / "engines.py"), e, str(pairs), f"http://127.0.0.1:{PORT}", str(out)],
                               timeout=TIMEOUT, check=False)
            except subprocess.TimeoutExpired:
                print(json.dumps(dict(engine=e, error=f"timeout after {TIMEOUT}s")), flush=True)
                (out / f"{e}.json").write_text(json.dumps(dict(engine=e, error=f"timeout after {TIMEOUT}s")))
    finally:
        proxy.terminate()
    summarize(out, scale, pairs)


def summarize(out: Path, scale: str, pairs: Path):
    con = duckdb.connect()
    ref = out / "gdal.parquet"
    rows = []
    for meta_path in sorted(out.glob("*.json")):
        if meta_path.name == "summary.json":
            continue
        meta = json.loads(meta_path.read_text())
        agree = None
        res = out / f"{meta['engine']}.parquet"
        if ref.exists() and res.exists():
            agree = con.sql(f"""
                SELECT count(*) AS pairs,
                       count(*) FILTER (WHERE r.red = e.red AND r.nir = e.nir AND r.scl = e.scl) AS equal
                FROM '{ref}' r LEFT JOIN '{res}' e USING (fix_id, scene_id)""").fetchall()[0]
        for run in meta.get("runs", []):
            rows.append(dict(engine=meta["engine"], phase=run["phase"], seconds=run["seconds"],
                             requests=run["requests"], mib=round(run["bytes"] / 2**20, 1),
                             errors=run["errors"], error=run["error"], peak_rss_mb=meta["peak_rss_mb"],
                             agree=f"{agree[1]}/{agree[0]}" if agree else None))
        if "runs" not in meta:
            rows.append(dict(engine=meta["engine"], error=meta.get("error")))
    (out / "summary.json").write_text(json.dumps(dict(scale=scale, rows=rows), indent=1))
    for r in rows:
        print(r)
    if ref.exists():
        answer(con, out, pairs)


def answer(con, out: Path, pairs: Path):
    """The task's answer from the reference values: per fix, NDVI from the least
    cloudy candidate scene whose pixel is clear, and whether any candidate shows
    snow. Clear excludes SCL 0 no data, 1 saturated, 3 cloud shadow, 8-10 cloud
    and cirrus, and 11 snow."""
    con.sql(f"""
        COPY (
          WITH v AS (SELECT * FROM '{out / "gdal.parquet"}' JOIN (SELECT fix_id, scene_id, cloud FROM '{pairs}')
                     USING (fix_id, scene_id)),
          best AS (
            SELECT fix_id, arg_min((nir - red) / nullif(nir + red, 0)::DOUBLE, cloud) AS ndvi
            FROM v WHERE scl NOT IN (0, 1, 3, 8, 9, 10, 11) GROUP BY fix_id),
          snow AS (SELECT fix_id, bool_or(scl = 11) AS snow FROM v GROUP BY fix_id)
          SELECT * FROM snow LEFT JOIN best USING (fix_id)
        ) TO '{out / "answer.parquet"}'""")
    print(con.sql(f"""SELECT count(*) fixes, count(ndvi) with_ndvi, count(*) FILTER (WHERE snow) snow,
                      round(avg(ndvi), 3) mean_ndvi FROM '{out / "answer.parquet"}'""").fetchall())


if __name__ == "__main__":
    main()
