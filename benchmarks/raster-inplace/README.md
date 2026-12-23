# In-place raster benchmark

This harness compares ways of reading cloud-optimized GeoTIFFs in place, for #644. It
samples Sentinel-2 L2A (red, nir and SCL) on Earth Search at mule deer GPS fixes from the
Red Desert to Hoback herd, and computes zonal statistics over H3 resolution-7 cells that hold
those fixes. Results and conclusions are in the #644 thread; the work continues as a
stand-alone raster MCP server in glen-ops#428.

## Engines

| Engine | Library | Read pattern |
|---|---|---|
| `gdal` | rasterio | Windows grouped by scene; the reference for agreement |
| `riotiler` | rio-tiler | One `Reader.point` or `Reader.feature` call per pair |
| `raster_row`, `raster_batch` | DuckDB `raster` 1.8.1 | `RT_RasterValue` per row, or `RT_RasterValues` per scene |
| `cog_row`, `cog_batch` | DuckDB `cog` 0.3.0 | `RS_Value` per row, or `RS_Values` per scene |
| `cog` (zonal) | DuckDB `cog` 0.3.0 | `RS_BandAsArray` with masking in SQL list lambdas |

`cog` has no build for DuckDB 2.0.1: the community repository's v2.0.1 path serves a 1.5.5
binary. Run the `cog` engines under an interpreter with duckdb 1.5.5 and pass it as
`COG_PYTHON`.

## Method

Every engine reads through `proxy.py`, a local reverse proxy that counts requests and bytes,
so the byte counts are comparable whatever HTTP client an engine uses. Each engine runs in its
own process, cold then warm, with 16-way concurrency (threads for the Python engines,
`threads` for DuckDB). `run.py` compares every engine's values with the `gdal` output and
computes the per-fix NDVI answer.

The scales are:

- `s1`: the 2018 spring track closest to 100 fixes (535 fix-scene pairs);
- `s2`: all of spring 2018 (38,937 pairs);
- `s3`: every fix from 2017 to 2019 (107,328 pairs). Earth Search holds no 2016 scenes.

## Usage

```bash
python prep.py DATA_DIR                              # fixes, scenes, tiles, pairs_s1..s3
COG_PYTHON=/path/to/duckdb-1.5.5/python \
  python run.py DATA_DIR s1 OUT_DIR                  # point sampling, all engines
python zonal.py prep DATA_DIR s1                     # zones and (cell, scene) pairs
python zonal.py run DATA_DIR s1 OUT_DIR gdal riotiler cog
```

`PHASES=cold` skips the warm run, which the `raster` engines need because they download
whole files. `CONCURRENCY`, `PROXY_PORT` and `ENGINE_TIMEOUT` override the defaults. The
inputs need `pystac-client`, `rasterio`, `rio-tiler`, `h3`, `pyproj`, `shapely`, `pyarrow`
and `duckdb`.

## Results

| Task | Engine | Time | Bytes read |
|---|---|---|---|
| Points `s1` | `gdal` | 10.5 s | 0.34 GiB |
| Points `s1` | `cog_batch` | 16.7 s | 0.31 GiB |
| Points `s1` | `raster_batch` | 105 s | 9.2 GiB |
| Points `s2` | `gdal` | 43.5 s | 2.9 GiB |
| Points `s2` | `cog_batch` | 58.9 s | 2.4 GiB |
| Points `s2` | `riotiler` | 494 s | 2.7 GiB |
| Points `s3` | `gdal` | 157 s | 10.9 GiB |
| Points `s3` | `cog_batch` | 196 s | 9.5 GiB |
| Zonal `s2` | `gdal` | 284 s | 19.5 GiB |
| Zonal `s2` | `riotiler` | 294 s | 19.5 GiB |

All engines agree with `gdal` at `s1` and `s2`. At `s3`, `cog_batch` returned every pair but
one. The `cog` zonal engine died without output at `s2`, most likely from memory. The #644 thread gives the full tables.
