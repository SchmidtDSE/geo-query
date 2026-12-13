# Roadmap

This page describes where the project is heading. Items here are **directions, not
commitments** — the [Quick Start](./quickstart) and [Architecture](./architecture) pages
describe what the server does *today*: DuckDB SQL over Parquet on S3 with H3 spatial
indexing. The roadmap is the bridge from that proven core toward the broader
[vision](./vision).

## Geospatial array data

Today the server queries **tabular** cloud-native data (Parquet) through DuckDB. Gridded
geospatial data such as rasters and climate cubes is often stored as
[Zarr](https://zarr.dev). These data reach the server today by conversion: the
[geo-workflows](https://github.com/SchmidtDSE/geo-workflows) pipelines turn them into H3 hex
GeoParquet, which the server queries like any other table. Querying geospatial Zarr directly,
for example through a DuckDB Zarr reader, is a possible later direction.

Non-geospatial arrays, such as OME-Zarr imaging and AnnData from the life sciences, are
outside this server's scope. A sister project will serve them.

## Hardware-accelerated engines

The server confines agents to **validated cloud-native engines**. DuckDB on CPU is the
engine today. A GPU prototype built on Polars and cuDF,
[`mcp-gpu-data-server`](https://github.com/boettiger-lab/mcp-gpu-data-server), was
benchmarked against this server on the same node and storage. DuckDB was faster on every
query measured, for example 10 s against 120 to 205 s, because it reads only the columns a
query needs while the GPU path downloads whole files. The record is in
[`benchmarks/gpu-vs-cpu.md`](https://github.com/SchmidtDSE/geo-query/blob/main/benchmarks/gpu-vs-cpu.md).
Adding a GPU engine as an optional backend chosen at deploy time is tracked in
[issue #227](https://github.com/SchmidtDSE/geo-query/issues/227).

## Broader domains

The architecture does not depend on the domain. Any data with a tabular structure and an
indexable dimension fits the same pattern. This server stays focused on geospatial data.
Work in the life sciences, with a lab that co-developed image-based spatial
transcriptomics, belongs to a sister project built on the same pattern. As the
[vision](./vision) describes, the aim is a single agentic interface to the cloud-native
stack across scientific domains.

## Smaller, more open models

The server already injects all query guidance at call time, so compact open models can
drive it. We are continuing to tune that guidance so increasingly small, locally-run open
models can perform real analyses reliably — keeping sensitive data on local hardware and
reducing dependence on closed models.

---

Have a use case that needs one of these sooner? Open an
[issue](https://github.com/SchmidtDSE/geo-query/issues) — concrete use cases drive
prioritization.
