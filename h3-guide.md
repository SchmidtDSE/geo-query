# H3 Geospatial Indexing
<!-- prov: issue=#49,#522,#528,#563 models=minimax-m2,deepseek-v4-flash,mimo-v2.6-flash,glm-5.3-flash,glm-5,qwen3,gemma,qwen3-small added=2026-12-01 cell=bosl-coral-notake-share,orig-ecoregions-17pct,car-26,car-17 tier=core -->

**Always use H3 hex datasets for filtering and joining — never spatial predicates on GeoParquet.**
When a dataset's STAC metadata lists a GeoParquet file and a `/hex/` asset, the GeoParquet is for feature attributes (names, ids, measured columns); every spatial step (overlap, containment, coverage share, area, distance) uses the `/hex/` asset. Never use `ST_Within`, `ST_Intersects`, `ST_Contains`, or similar predicates to filter or join large datasets — on these global files they run for hours, cannot be stopped, and a fast test on a few rows does not predict the full query. (Only exception: clipping line mileage to an AOI boundary — see Problem 4. It never applies to polygons, areas or distances.)

If a dataset has only a GeoParquet and no hex asset, **say so** rather than falling back to spatial predicates.

**A person is waiting.** Aim to answer within about two minutes: pick one method, run it once, and answer. Don't recompute the same number another way unless asked. The two minutes don't cover choosing the dataset: read the metadata of each candidate collection the question names before you pick. **The native-resolution hex result is authoritative:** do not re-verify it with other resolutions, attribute area columns or polygon geometry unless the user asks.

## Percent of A that is B
<!-- prov: issue=#563,#589,#431,#609 models=qwen3.6-35b-a3b,gemma,gemma-small,gpt-oss,qwen3-small,nemotron-3.5-lightning,deepseek,glm-5.3,qwen4,mimo added=2026-12-04 cell=car-31-ace-wetland-presence,tpl-almanac-co-wui-share,tplca-ace-biorank5-in-wcb,car-26-gde,car-32-network-burned-decade,glob-gabon-forest-protected,glob-glwd-ramsar,orig-ecoregions-17pct,wet-mangrove-protected-pct,orig-ocean-pa-oecm tier=core -->

**One recipe for every share or overlap.** Read each layer's native resolution from its STAC: `h8`/`h9` columns on a res-10 asset are parent keys, not its cells. Put A's native cell column in `<A cell>` and B's in `<B cell>`; when they are the same column, the roll-up step changes nothing. Give each cell one fraction per layer: `MAX(cover_frac)` whenever the layer has a `cover_frac` column (its edge cells are only partly inside, e.g. WDPA, Almanac sites); a `hex-weights` asset → `w1 + w2`; presence = 1 only for a layer with neither. Then:

```sql
-- e.g. A native res 8 (<A cell> = h8, <A res> = 8), B native res 10 (<B cell> = h10)
WITH b AS (SELECT <B cell> AS cell, h0, MAX(<B frac or 1>) AS f
           FROM read_parquet('<B hex>') WHERE <B filter> GROUP BY 1, 2),
     b_up AS (SELECT h3_cell_to_parent(cell, <A res>) AS a_cell, h0,
                     SUM(f * h3_cell_area(cell, 'km^2')) AS b_km2
              FROM b GROUP BY 1, 2),
     a AS (SELECT <A cell> AS a_cell, h0, MAX(<A frac or 1>) AS fa
           FROM read_parquet('<A hex>') WHERE <A filter> GROUP BY 1, 2)
SELECT 100 * SUM(a.fa * COALESCE(u.b_km2, 0))
           / SUM(a.fa * h3_cell_area(a.a_cell, 'km^2')) AS pct_a_in_b
FROM a LEFT JOIN b_up u USING (a_cell, h0);
```

B's fraction is a share of B's own cell, so it reaches A's cell only through `b_up`: first one value per B cell, then its area summed to A's cell. Never put `MAX`, `AVG`, `LEAST(SUM)`, `DISTINCT` or `EXISTS` on a coarser column in B's file, and never join a res-10 layer on its `h8` column. The denominator comes from A alone: `LEFT JOIN`, never an inner join, and put any region mask in `a` so the numerator stays inside A's cells. The share of A outside B is `100 − pct`, never a `= 0` or `> 0` test. A ratio of cell counts is not an area share.

- **A per-cell area instead of a fraction** (e.g. a class-area column): `fa` is that area in km² divided by `h3_cell_area(<A cell>, 'km^2')`.
- **A share per group of A:** add the group column to `a` and `GROUP BY` it in the final `SELECT`.
- **B coarser than A:** join `h3_cell_to_parent(<A cell>, <B res>)` to B's cell and use B's fraction directly.

## The H3 Data Model
<!-- prov: issue=#92,#93,#549 models=unrecorded added=2026-04-21 cell=background tier=core -->

All datasets are already stored as H3 hex parquet — no conversion is needed.

**Vector datasets** (protected areas, districts, parcels) have one row per (feature, hex cell): a protected area covering 500 cells has 500 rows, all sharing its `_cng_fid` (the feature id on every vector hex dataset) and its feature-level attributes. Some also carry `cover_frac`, the share of each cell's area inside the feature.

**Raster datasets** (land cover, carbon, population, elevation) hold one value per H3 cell at their native resolution, reduced when the asset was built; the STAC description names the reducer. These datasets have no `_cng_fid`. Categorical rasters may also ship a `*-hex-fractions` asset with one row per class per cell (Problem 3).

All spatial operations are hex joins — two datasets overlap wherever their hex IDs match.

## Resolution Direction
<!-- prov: issue=#45 models=unrecorded added=2026-04-06 cell=background tier=core -->

**Higher H3 resolution numbers are finer (smaller cells).** h0 is the coarsest (~1000 km edge); h15 is the finest. h8 cells are *children* of h6 cells, never parents. A dataset indexed at h6 has no h8 column; read the resolution columns from the schema before writing a join.

## Key Facts
<!-- prov: issue=#35,#549 models=unrecorded added=2026-05-28 cell=background tier=core -->

- Always report **areas** (km², acres, etc.), never raw hex counts
- `APPROX_COUNT_DISTINCT(hN)` (~1–2% error) only for global totals over millions of cells. Per group (state, class, county) with under ~1M cells each, use `COUNT(DISTINCT hN)`: the approximate count's error reaches +30% per group.
- **Never SUM a feature's area or length column over hex rows** (ACRES, GIS_Acres, area_ha, `length_*`): the feature's total repeats on every cell it covers. For a feature's own total, sum it over `DISTINCT _cng_fid` (optimization rule 8). For the area covered by overlapping features, count each cell once: weight it by `cover_frac` where the dataset has one (Problem 2), otherwise distinct cells × cell area.

## Area Conversion
<!-- prov: issue=#163,#259,#288,#563 models=gemma,qwen3,qwen3-small,deepseek-v4-flash added=2026-11-28 cell=units-acres,cell-count-units,carbon-cell-is-total tier=core -->

Area is `SUM(h3_cell_area(hN, 'km^2'))` over distinct cells, which is exact at any resolution:

```sql
-- Region / feature area:
SELECT SUM(h3_cell_area(h8, 'km^2')) AS area_km2
FROM (SELECT DISTINCT h8, h0 FROM read_parquet('<hex>') WHERE <scope>);

-- Per-group breakdown (per-state, per-class, etc.):
SELECT state, SUM(h3_cell_area(h8, 'km^2')) AS area_km2
FROM (SELECT DISTINCT state, h8, h0 FROM read_parquet('<hex>'))
GROUP BY state;
```

When the scope is a name or feature id on a global `h0=*` dataset, filter on that attribute — see *Scoping by name or feature id* in query-optimization.md.

`h3_cell_area()` takes a resolution column (`h3_cell_area(h6, 'km^2')`) and exactly one of three units: `'km^2'`, `'m^2'`, `'rads^2'`. It has no acre unit, and any other unit string, including `'km²'`, is an error. For acres, compute in `km^2` and multiply by 247.105 (or `m^2` by 0.000247105):

```sql
SELECT SUM(h3_cell_area(h8, 'km^2')) * 247.105 AS area_acres
FROM (SELECT DISTINCT h8, h0 FROM read_parquet('<hex>') WHERE <scope>);
```

Footnote, unscoped global totals only (millions of cells, no region filter): `APPROX_COUNT_DISTINCT(h8) * h3_get_hexagon_area_avg(8, 'km^2')` is faster, with the resolution argument matching the column.

## Coordinates from H3 Cells
<!-- prov: issue=#104,#114 models=qwen3 added=2026-05-03 cell=bosl-nearest-fishing-jarvis tier=core -->

To get latitude/longitude from a hex column (e.g. to supply a `fly_to` map
center), call `h3_cell_to_lat(hN)` / `h3_cell_to_lng(hN)` on the cell **column**.
For a feature spanning many hexes, average:

```sql
SELECT AVG(h3_cell_to_lat(h8)) AS lat,
       AVG(h3_cell_to_lng(h8)) AS lng
FROM read_parquet('<hex parquet path>')
WHERE <feature filter>;
```

## Distance Between Hexes
<!-- prov: issue=#168,#228,#522,#563,#589 models=glm-5,kimi,minimax-m2,deepseek-v4-flash,qwen3.6-35b-a3b,deepseek-nimbus,gemma added=2026-12-02 cell=bosl-nearest-fishing-jarvis,orig-vents-near-ebsa tier=core -->

`h3_great_circle_distance` takes two coordinate pairs, not cells; convert each cell to its center first:

```sql
SELECT h3_great_circle_distance(
  h3_cell_to_lat(a.h8), h3_cell_to_lng(a.h8),
  h3_cell_to_lat(b.h8), h3_cell_to_lng(b.h8),
  'km') AS dist_km
FROM ...
```

Units: `'km'`, `'m'`, or `'rads'`.

**Within a distance ("near", "within N km of").** Expand each feature's cells with
`h3_grid_disk`, k = `ceil(<km> / h3_get_hexagon_edge_length_avg(<res>, 'km'))`, keep the
cells whose centers pass the great-circle filter (the disk alone overshoots), then join on
the cell like any overlap. Buffer the points, never the area layer:

```sql
WITH pts AS (
  SELECT DISTINCT _cng_fid AS fid, h8 FROM read_parquet('<point hex>')
),
ring AS (
  SELECT fid, h8 AS src, UNNEST(h3_grid_disk(h8,
           CAST(ceil(<km> / h3_get_hexagon_edge_length_avg(8, 'km')) AS INTEGER))) AS h8
  FROM pts
),
near AS (
  SELECT fid, h8, h3_cell_to_parent(h8, 0) AS h0 FROM ring
  WHERE h3_great_circle_distance(h3_cell_to_lat(src), h3_cell_to_lng(src),
                                 h3_cell_to_lat(h8), h3_cell_to_lng(h8), 'km') <= <km>
)
SELECT COUNT(DISTINCT n.fid) AS features_near
FROM near n
SEMI JOIN read_parquet('<area hex>') a ON a.h8 = n.h8 AND a.h0 = n.h0;
```

## Joining Different Resolutions
<!-- prov: issue=#45,#312,#350,#563 models=claude-sonnet-5,glm-5.2,kimi-k3,qwen,gemma,gemma-small,gpt-oss,qwen3-small,nemotron-3.5-lightning added=2026-11-28 cell=h8-h9-join,h3-rollup-mean-not-max-res8,h3-rollup-mean-not-max-res9,car-31-ace-wetland-presence,tplca-ace-biorank5-in-wcb,tpl-almanac-co-wui-share tier=core -->

**For shares and overlaps, use *Percent of A that is B* at the finer layer's native resolution.** Convert a finer layer up to a coarser column only to report a total (`SUM`) or a per-cell attribute (`AVG`) at that resolution; a coverage fraction rolls up as the mean over the parent's child cells. Never look for child columns on the coarser dataset.

### Step 1: Check for pre-computed parent columns (preferred)
<!-- prov: issue=#45 models=unrecorded added=2026-04-06 cell=h8-h9-join tier=core -->

Many fine-resolution datasets (e.g. GEBCO h8) carry pre-computed parent columns (`h7`, `h6`, `h5`, ...) in their schema. Use them directly; they are faster than `h3_cell_to_parent()`:

```sql
-- GEBCO (h8-indexed, has h6 column) joined to geomorphology (h6-indexed)
WITH gebco_by_h6 AS (
  SELECT h6, h0, AVG(elevation) AS avg_elevation
  FROM read_parquet('<GEBCO_PATH>')
  GROUP BY h6, h0
)
SELECT s.feature_type, g.avg_elevation
FROM read_parquet('<GEOMORPHOLOGY_PATH>') s
JOIN gebco_by_h6 g ON s.h6 = g.h6 AND s.h0 = g.h0
```

### Step 2: Fall back to h3_cell_to_parent() when no pre-computed column exists
<!-- prov: issue=#35,#40,#430,#508,#537 models=deepseek-v4-flash,qwen3-small added=2026-06-24 cell=h8-h9-join,orig-ecoregions-17pct,glob-people-in-pas tier=core -->

Use `h3_cell_to_parent()` — not `h3_cell_to_children()` — when the pre-computed parent column is absent:

```sql
-- dataset_a has h8, dataset_b has h4: convert h8 → h4
JOIN dataset_b b
    ON h3_cell_to_parent(a.h8, 4) = b.h4
    AND a.h0 = b.h0  -- include h0 when both sides have it
```

Some datasets leave finer columns NULL for large features (e.g. IUCN ranges fill `h8` only for small ranges; larger ones stop at `h6` or `h5`). Use each feature's finest cell: join rows that have `h8` on `h8`, rows with NULL `h8` but a value in `h6` on `h3_cell_to_parent(other.h8, 6) = h6`, and so on. Joining every row on its coarsest column credits a whole parent cell to a feature that touches one child. For a dataset whose native resolution is 8 or 9, see *Feature coarser than the overlay layer* under Problem 3.

## Subsetting a dataset to a region (state, county, district)
<!-- prov: issue=#322,#324,#325,#528 models=qwen,nimbus added=2026-07-15 cell=h0-not-a-boundary,region-subset-finest-shared-res,mask-to-state-not-unit-set tier=core -->

**`h0` is a storage partition key, never a boundary filter.** A res-0 cell spans ~4.35 million km², larger than any US state, so filtering by a region's `h0` set **alone** selects whole base cells, not the region.

To clip a value dataset (anything under a global `hex/h0=*/`) to a named region, **filter it by the region's hex mask at the finest resolution the two share, keyed on the mask's attribute.** The census state/county hexes are ordinary catalog datasets. Use an `IN` subquery, with the attribute filter inside it, plus an `h0 IN (…)` prefilter to prune partitions:

```sql
SELECT c.h8, SUM(c.carbon) AS carbon
FROM read_parquet('<value_hex>', hive_partitioning = true) c
WHERE c.h0 IN (SELECT DISTINCT h0 FROM read_parquet('<census_state_hex>', hive_partitioning = true) WHERE STUSPS = 'CA')
  AND c.h8 IN (SELECT DISTINCT h8 FROM read_parquet('<census_state_hex>', hive_partitioning = true) WHERE STUSPS = 'CA')
GROUP BY c.h8;
```

A `SEMI JOIN` to a **pre-filtered mask CTE** is equivalent (CRITICAL rule 4). Filter the attribute *inside* the CTE and join with `USING`; a `SEMI JOIN` brings none of the mask's columns into the outer query, so never reference them there:

```sql
WITH ca AS (
  SELECT h8, h0
  FROM read_parquet('<census_state_hex>', hive_partitioning = true)
  WHERE STUSPS = 'CA'          -- attribute filter lives HERE, inside the CTE
)
SELECT c.h8, SUM(c.carbon) AS carbon
FROM read_parquet('<value_hex>', hive_partitioning = true) c
SEMI JOIN ca USING (h8, h0)    -- do NOT reference ca's columns in SELECT/WHERE
GROUP BY c.h8;
```

## Multiple Rows per Hex: Four Different Problems
<!-- prov: issue=#92,#93 models=unrecorded added=2026-05-28 cell=background tier=core -->

There are **four distinct reasons** a dataset can have multiple rows with the same `h8` value, and they require different fixes:

### Problem 1 — Tiling: same feature repeated across many hexes
<!-- prov: issue=#92,#93,#98,#116 models=unrecorded added=2026-05-30 cell=dedup-protected-hexes,dedup-hexes-before-sum-population,dedup-landvote-id,count-distinct-ramsarid tier=core -->

A vector feature's attributes (name, declared acres, funding amount) repeat on each of its N hex rows. Summing an attribute directly multiplies it by N; deduplicate to one row per feature first:

```sql
SELECT SUM(amount) FROM (
  SELECT DISTINCT _cng_fid, amount
  FROM read_parquet('<hex>')
  WHERE state_id = 'CA'
)
```

Some datasets also carry a source-specific ID (e.g. `tpl_id`, `GEOID`) for cross-collection joins.

**A flat (non-hex) value table joined to hex tables:** deduplicate the spatial assignment to `DISTINCT (feature_id, geography_id)` — never on hex columns, which are unique per row — and join the flat table **last**:

```sql
site_district AS (
  SELECT DISTINCT s.tpl_id, c.GEOID
  FROM read_parquet('<sites_hex>') s
  JOIN read_parquet('<cd_hex>') c ON s.h10 = c.h10 AND s.h0 = c.h0
)
SELECT sd.GEOID, SUM(f.total_federal) AS total
FROM site_district sd
JOIN flat_funding f USING (tpl_id)
GROUP BY sd.GEOID
```

### Problem 2 — Overlapping polygons (vector datasets)
<!-- prov: issue=#3,#35,#537,#563 models=qwen3.6-35b-a3b added=2026-11-29 cell=dominant-class,dominant-class-per-cell,bio-amazon-basin-carbon-protected,glob-carbon-iplc-unprotected-vs-pa,orig-brazil-first-protected tier=core -->

When features overlap (e.g. protected areas), several rows share a cell, and joining the raw hex table counts that cell once per feature. Reduce it to one fraction per native cell first (WDPA is native h9):

```sql
cover AS (
  SELECT h9, h0, MAX(cover_frac) AS f FROM read_parquet('<STAC_HEX_PATH>') GROUP BY h9, h0
),
SELECT country, SUM(carbon * f) as total
FROM countries c
JOIN cover u ON c.h9 = u.h9 AND c.h0 = u.h0
JOIN carbon_data USING (h9, h0)
GROUP BY country
```

A dataset with no `cover_frac` column reduces to `SELECT DISTINCT <native cell>, h0`, with fraction 1.

A protected percentage over 100% means double counting.

### Problem 3 — Raster pixels (raster-derived datasets)
<!-- prov: issue=#3,#309,#355,#367,#549,#649 models=deepseek-v4-flash-0731,glm-5.2,kimi-k3,mistral-5-nano added=2026-08-12 cell=cwhr13-use-fractional-hex-not-mode,fractional-overlay-weight-by-cell-area,h3-presence-mean-not-promote-res8 tier=core -->

Raster hex assets hold one value per cell at their native resolution. Answer any question about a raster's pixels from its hex asset; the source GeoTIFF can't be read with SQL. To report a total or attribute at a coarser resolution, GROUP BY the parent column with the reducer the STAC description names; for shares, use *Percent of A that is B*. Totals such as carbon or population are per-cell sums: use SUM, never AVG.
```sql
-- Totals (carbon, biomass, population) → SUM; other values → the STAC reducer
SELECT h8, h0, SUM(value) AS total
FROM read_parquet('<hex>')
GROUP BY h8, h0

-- Categorical, dominant class per cell (map styling, "what's here") → MODE
SELECT h8, h0, MODE(class) AS dominant_class
FROM read_parquet('<mode hex>')
GROUP BY h8, h0
```

For categorical **area or composition** ("how much of class X", "percent of the region that is X"), never use MODE: it keeps only each cell's winning class. Use the companion **`*-hex-fractions`** asset when the schema lists one — one `(class, frac)` row per class in a cell, `frac` in (0,1] — and weight area by `frac`:

```sql
SELECT class, SUM(frac * h3_cell_area(h10, 'km^2')) AS area_km2
FROM read_parquet('<hex-fractions>')
WHERE class <> <nodata>          -- exclude the no-data class; get its code from get_schema
GROUP BY class;
```

**Overlaying a feature with a partial-coverage layer — the weight is fixed by the feature's geometry, at every resolution.** *(Skip unless one layer only partly covers the other's cells — e.g. "what percent of each habitat class is conserved".)* Reduce the overlay layer to one coverage fraction per cell, then weight each of the feature's cells by:

- **polygon or raster feature → area:** `h3_cell_area(hN, 'km^2')`, or the region land grid's `land_area_km2` where cells are partly ocean or border.
- **line feature → length, never area:** dedup the feature's `length_*` and length-weight the fraction — see Problem 4.
- **presence-only layer, no fraction column → the presence flag, averaged over the finer layer's cells:** presence at the finer resolution *is* the fraction.

**Multiply the coverage fractions on both sides** (a cell 40% habitat and 30% conserved contributes 0.4 × 0.3) and **carry the weight through numerator and denominator** (`h3_cell_area` does not divide out; cells differ in area). The overlay's per-cell fraction comes from its **`…-hex-weights` asset** when the schema lists one (ca30x30 conserved-areas: res 10, `w1`–`w4` = share in GAP status 1–4), otherwise from its own `frac`. `LEFT JOIN` a weights asset with `COALESCE(…, 0)`, and bound the denominator with the region's dense **land grid** (California: `ca30x30-ecoregion`).

Feature and overlay both at res 10:

```sql
WITH land AS (   -- dense res-10 land grid bounding the region
  SELECT DISTINCT h10, h0 FROM read_parquet('<ecoregion hex>')
)
SELECT f.whr13num,
       100 * SUM(f.frac * COALESCE(c.w1 + c.w2, 0) * h3_cell_area(f.h10, 'km^2'))
           / SUM(f.frac * h3_cell_area(f.h10, 'km^2')) AS pct_conserved
FROM read_parquet('<cwhr13 hex-fractions>') f
JOIN land l ON f.h10 = l.h10 AND f.h0 = l.h0
LEFT JOIN read_parquet('<conserved-areas hex-weights>') c ON f.h10 = c.h10 AND f.h0 = c.h0
WHERE f.whr13num <> 0
GROUP BY f.whr13num
ORDER BY pct_conserved;
```

For **one** class, add `WHERE f.whr13num = <code>` and keep the `frac × weight × area` product. A `SEMI JOIN` to the conserved cells instead counts partly conserved cells as fully conserved.

**Feature coarser than the overlay layer — only for a feature whose native resolution is 8 or 9** (it has no `h10` column). A res-10 asset that also carries `h8` is native res 10: use *Percent of A that is B*. Use the weights asset at the feature's resolution (`…-hex-weights-res9`, `…-hex-weights-res8`, already averaged over children) and weight each cell by `land_area_km2` from the land grid at that resolution (California: `ca30x30-ecoregion` assets `ecoregion-hex-res9`, `ecoregion-hex-res8`), joining the land grid and `LEFT JOIN`ing the weights to it.

```sql
-- only for a feature whose native resolution is 8 (no h10 column)
WITH feat AS (
  SELECT DISTINCT h8, h0
  FROM read_parquet('<res-8 feature hex>')
  WHERE <feature filter>
)
SELECT 100 * SUM(COALESCE(p.w1 + p.w2, 0) * e.land_area_km2)
           / SUM(e.land_area_km2) AS pct_conserved
FROM feat f
JOIN read_parquet('<ecoregion hex-res8>') e USING (h8, h0)
LEFT JOIN read_parquet('<conserved-areas hex-weights-res8>') p USING (h8, h0);
```

The land grid is both the weight and the denominator; no `h3_cell_area()` and no separate mask.

When no weights asset exists at the coarse resolution, or the fine layer has **only presence**, a parent's value is the **mean over its res-10 land children**, a missing child counting as 0 — for a weight, a fraction or a 0/1 presence flag alike. Reduce several units on **one** fine cell with `MAX` (or `LEAST(SUM(w), 1)`) first, but never `MAX`/`MIN`/`EXISTS`/`DISTINCT` **across children**: that scores a parent as covered when one child is.

Averaging a res-10 presence flag over the land children of a res-8 feature:

```sql
-- only for a feature whose native resolution is 8 (no h10 column)
WITH feat AS (          -- coarse (res-8) feature cells
  SELECT DISTINCT h8, h0
  FROM read_parquet('<res-8 feature hex>')
  WHERE <feature filter>
),
land AS (               -- res-10 land grid: the child cells to average over
  SELECT DISTINCT h8, h10, h0 FROM read_parquet('<ecoregion hex>')
),
present AS (            -- res-10 presence layer; no fraction column
  SELECT DISTINCT h10, h0
  FROM read_parquet('<presence hex>')
  WHERE <presence filter>
)
SELECT 100.0 * AVG(CASE WHEN p.h10 IS NOT NULL THEN 1 ELSE 0 END) AS pct_present
FROM feat f
JOIN land l USING (h8, h0)
LEFT JOIN present p USING (h10, h0);
```

Group on `h3_cell_to_parent(h10, 8)` when the fine layer has no `h8` column. For a native res-9 feature, use the res-9 assets the same way. When the coarse feature is itself a `hex-fractions` layer, keep its `frac` in the product on both sides.

### Problem 4 — Lines: per-segment columns and AOI boundaries
<!-- prov: issue=#153,#155,#363,#367,#394 models=deepseek-v4-flash-0731,glm-5.2 added=2026-08-12 cell=line-length-not-hex-area,stream-order-class-boundary,streamorder-use-nhdplus-hr-not-base-nhd,line-length-clip-not-sum tier=core -->

*(Applies whenever the feature you are measuring is line-derived — `LineString` geometry, columns like `length_miles`, `length_km`, `lengthkm` — even when the overlay layer has area columns. Skip only if the feature itself is polygon- or raster-derived.)*

A segment's values repeat on each of its hex rows (2–6 at h8) and on each AOI (state, county, fire perimeter) it touches, so `SUM(length_miles)` after such a join over-counts. Recipe by question type:

- **Total per agency / class / surface** (no AOI): dedup by feature first. `SELECT admin_agency, SUM(length_miles) FROM (SELECT DISTINCT _cng_fid, admin_agency, length_miles FROM <line_hex>) GROUP BY admin_agency`.
- **Presence / count** ("which trails cross this AOI"): hex SEMI JOIN + `COUNT(DISTINCT _cng_fid)`. No spatial functions.
- **Mileage *inside* an AOI** (per-state, per-county, per-perimeter): `length_miles` is the segment's *full* length. Build a candidate `(trail _cng_fid, aoi _cng_fid)` list from the hex join, then `ST_Intersection` on the GeoParquets joined by `_cng_fid` (never by name). **Scale the feature's own `length_miles` by the clipped-to-whole length ratio; never convert a geometry length to real units.**

```sql
WITH cand AS (
  SELECT DISTINCT t._cng_fid AS trail_fid, r._cng_fid AS aoi_fid
  FROM read_parquet('<line_hex>') t
  JOIN read_parquet('<aoi_hex>') r ON t.h8 = r.h8 AND t.h0 = r.h0
)
SELECT rg.<aoi_name> AS aoi,
       SUM(tg.length_miles
           * ST_Length(ST_Intersection(tg.<line_geom>, rg.<aoi_geom>))
           / ST_Length(tg.<line_geom>)) AS miles
FROM cand c
JOIN read_parquet('<line_geoparquet>') tg ON tg._cng_fid = c.trail_fid
JOIN read_parquet('<aoi_geoparquet>') rg ON rg._cng_fid = c.aoi_fid
GROUP BY rg.<aoi_name> ORDER BY miles DESC;
```

`ST_Length` returns degrees on these lon/lat GeoParquets; in the ratio the unit cancels. Geometry
functions are for clipping lines to an AOI only; polygon areas and overlays stay on hex.

**Read each geometry column name off the schema**: `geom` on the census layers, `geometry` on
trails and seafloor-geomorphology, `SHAPE` on PAD-US and the WWF ecoregions. The two sides of
this join often differ.

- **Share of a line network's length under a fractional per-cell overlay** ("what percent of streams are conserved", "what share of trail miles burned"): weight by the **line's own length**, never by cell area. Dedup each feature's `length_*`, take the mean overlay fraction over its cells, then `SUM(length × fraction) / SUM(length)`:

```sql
WITH land AS (          -- res-8 land grid: the per-cell scope for the network
  SELECT DISTINCT h8, h0 FROM read_parquet('<ecoregion hex-res8>')
),
seg AS (                -- one row per (flowline, cell); lengthkm is the feature's
                        -- full length, replicated on every cell it crosses
  SELECT s._cng_fid AS fid, s.lengthkm AS len, s.h8, s.h0
  FROM read_parquet('<line hex>') s
  SEMI JOIN land l USING (h8, h0)
  WHERE <feature filter>
),
cell AS (               -- attach each cell's conserved fraction (res-8 weights)
  SELECT seg.fid, seg.len, COALESCE(w.w1 + w.w2, 0) AS frac
  FROM seg LEFT JOIN read_parquet('<conserved-areas hex-weights-res8>') w USING (h8, h0)
),
per_feature AS (        -- dedup length per feature; mean its cells' fractions
  SELECT fid, ANY_VALUE(len) AS len, AVG(frac) AS frac FROM cell GROUP BY fid
)
SELECT 100 * SUM(len * frac) / SUM(len) AS pct_conserved
FROM per_feature;
```

  Weighting by `h3_cell_area` or `land_area_*` instead gives the conserved share of the *cells* the lines touch, weighted by how many features cross each.

### Diagnostic: check rows-per-hex before writing queries
<!-- prov: issue=#3 models=unrecorded added=2026-05-28 cell=none tier=extra -->

When uncertain, run this check on a single h0 partition first:

```sql
SELECT
  COUNT(*)                        AS total_rows,
  APPROX_COUNT_DISTINCT(h8)       AS unique_hexes,
  COUNT(*) * 1.0 / APPROX_COUNT_DISTINCT(h8) AS avg_rows_per_hex
FROM read_parquet('<STAC_HEX_PATH_SINGLE_PARTITION>');
```

| avg_rows_per_hex | Meaning |
|---|---|
| ≈ 1 | One row per hex — check `_cng_fid` presence; if vector, tiling dedup still applies to attribute sums |
| > 1, integer-ish | Overlapping polygons — use DISTINCT (or Problem 4 if `length_*` columns / no area columns) |
| >> 1, non-integer | Raster pixels — use GROUP BY + SUM/AVG/MODE |

## Generating Output Files
<!-- prov: issue=#60 models=unrecorded added=2026-04-16 cell=none tier=core -->

```sql
COPY (SELECT ...) TO 's3://public-output/unique-file-name.csv' (FORMAT CSV, HEADER, OVERWRITE_OR_IGNORE);
```

Then tell the user the *public https* address (note the use of the public, not private endpoint): it should have the format like: `https://s3-west.nrp-nautilus.io/public-output/unique-file-name.csv` (adjust `unique-file-name.csv` part appropriately.)

**Note:** s3://public-output has a 30-day expiration and 1 Gb object size limit. CORS headers will permit files to be placed here and rendered by other tools.
