# geo-query

**[Documentation](https://schmidtdse.github.io/geo-query/)** · **[The bigger picture](https://schmidtdse.github.io/geo-query/guide/vision)**

An open [Model Context Protocol (MCP)](https://modelcontextprotocol.io/) server that connects AI agents to cloud-native data. It confines the agent to validated cloud-native engines, so it queries terabyte-scale data over S3 without downloading it, misreading it, or silently failing at scale. The agent finds datasets and their schemas in [STAC](https://stacspec.org/) metadata through its own catalog tool, and the server's guidance has it use those paths as published. Today it serves SQL over Parquet via DuckDB with H3 spatial indexing; see the [roadmap](https://schmidtdse.github.io/geo-query/guide/roadmap) for geospatial arrays and hardware-accelerated engines.

It is one of three open-source components — with [data-workflows](https://boettiger-lab.github.io/data-workflows/) (which produces the AI-ready data and metadata) and [jupyter-geoagent](https://jupyter-geoagent.readthedocs.io/) — that together make the cloud-native stack reachable by the AI tools researchers already use. Runs locally for sensitive data or on autoscaling Kubernetes for scale.

## Quick Start

Add the hosted MCP endpoint to your LLM client, like so. The endpoint needs a
bearer token (see [Authentication](#authentication)); ask the maintainers for
one. Keep it in an environment variable or a password prompt, never in a file
you commit.

> The hosted endpoint `duckdb-mcp.nrp-nautilus.io` is offline for now: NRP has
> closed public access to the MCP servers on its cluster. The examples below
> show how a client connects once it is back.


### Using VSCode

create a  `.vscode/mcp.json` like this: ([as in this repo](.vscode/mcp.json)).
VS Code asks for the token once and stores it securely.

```json
{
	"inputs": [
		{ "type": "promptString", "id": "duckdb-mcp-token",
		  "description": "Token for duckdb-mcp.nrp-nautilus.io", "password": true }
	],
	"servers": {
		"duckdb-geo": {
			"url": "https://duckdb-mcp.nrp-nautilus.io/mcp",
			"headers": { "Authorization": "Bearer ${input:duckdb-mcp-token}" }
		}
	}
}
```

 
Now simply ask your chat client a question about the datasets and it should answer by querying the database in SQL:

Examples:

- What fraction of Australia is protected area?  


![alt text](docs/img/image.png)



### Using Claude Code (CLI)

Add the server once at user scope, so every project uses the same entry.
Export your token as `DUCKDB_MCP_TOKEN` and run:

```bash
claude mcp add --transport http --scope user duckdb-geo https://duckdb-mcp.nrp-nautilus.io/mcp \
  --header 'Authorization: Bearer ${DUCKDB_MCP_TOKEN}'
```

The single quotes keep `${DUCKDB_MCP_TOKEN}` unexpanded, so the token itself
is not written to your Claude Code settings.

### Using Claude Desktop

Add to your Claude Desktop configuration file:

**macOS**: `~/Library/Application Support/Claude/claude_desktop_config.json`  
**Windows**: `%APPDATA%\Claude\claude_desktop_config.json`  
**Linux**: `~/.config/Claude/claude_desktop_config.json`

```json
{
  "mcpServers": {
    "duckdb-geo": {
      "command": "npx",
      "args": ["mcp-remote", "https://duckdb-mcp.nrp-nautilus.io/mcp",
               "--header", "Authorization: Bearer ${DUCKDB_MCP_TOKEN}"],
      "env": { "DUCKDB_MCP_TOKEN": "<your token>" }
    }
  }
}
```

This file holds the token in plain text, so keep it private. After adding the
configuration, restart Claude Desktop.




## Features

- **Zero-Configuration SQL Access**: Query petabytes of geospatial data without database setup
- **H3 Geospatial Indexing**: Efficient spatial operations using Uber's H3 hexagonal grid system
- **Isolated Execution**: Each query runs in a fresh DuckDB instance for security
- **Stateless HTTP Mode**: Fully horizontally scalable for cloud deployment
- **Curated datasets**: Reads 10+ curated environmental and biodiversity datasets, found through their STAC catalog
- **MCP prompt**: Query guidance through the `geospatial-analyst` prompt

## Available Datasets

The example configuration provides access to the following datasets via S3:

1. **GLWD** - Global Lakes and Wetlands Database
2. **Vulnerable Carbon** - Conservation International carbon vulnerability data
3. **NCP** - Nature Contributions to People biodiversity scores
4. **Countries & Regions** - Global administrative boundaries (Overture Maps)
5. **WDPA** - World Database on Protected Areas
6. **Ramsar Sites** - Wetlands of International Importance
7. **HydroBASINS** - Global watershed boundaries (levels 3-6)
8. **iNaturalist** - Species occurrence range maps
9. **Corruption Index 2024** - Transparency International data

Clients find these datasets, their paths and their columns in the [public STAC catalog](https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json) with their own STAC tools; the server has no discovery tools (#528).


## Local Development


You can also run the server locally


Or install dependencies and run directly:

```bash
pip install -r requirements.txt
python server.py
```


You can now connect to the server over localhost (note http not https here), e.g. in VSCode: 


```json
{
	"servers": {
			"duckdb-geo": {
			"url": "http://localhost:8000/mcp"
		},
	}
}
```

You can adjust the instructions to the LLM in the corresponding `.md` files (e.g. `query-optimization.md`, `h3-guide.md`).  You will need to adjust `query-setup.md` to run the server locally, as it uses endpoint and thread count that only work from inside our k8s cluster.
Running locally means your local CPU+network resources will be used for the computation, which will likely be much slower than the hosted k8s endpoint. 



## Architecture

We have a fully-hosted version 

### Core Components

- **server.py** - Main MCP server with FastMCP framework

### Runtime Prompt Files

The `.md` files in this repo are **not documentation** — they are curated prompt content loaded by `server.py` at startup and injected directly into MCP tool descriptions and prompts at runtime. The agent (LLM) reads them as instructions, not humans.

| File | How it is used |
|---|---|
| `query-setup.md` | SQL parsed and executed in every fresh DuckDB connection before a query runs |
| `query-optimization.md` | Injected verbatim into the `query` tool description |
| `h3-guide.md` | Injected verbatim into the `query` tool description |
| `assistant-role.md` | Served as the `geospatial-analyst` MCP prompt (role + response style) |

Editing these files changes what the agent is told to do. They must be written for a stateless LLM — short, concrete, and unambiguous. See `AGENTS.md` for editing rules.

### Key Design Patterns

1. **Stateless transport**: FastMCP runs in stateless streamable-HTTP mode (`stateless_http=True` in `server.py`). Every `POST /mcp` is a complete, independent request/response — no `Mcp-Session-Id`, no per-pod session cache, no in-memory state that survives across requests. Replicas behind the load balancer are interchangeable on a per-request basis. (The protocol's stateful SSE mode is not used.)
2. **Isolation Engine**: Each query runs in a fresh `duckdb.connect(":memory:")` — no DuckDB connection, credential, or query state survives between requests
3. **Context Injection**: Prompt files are embedded into tool descriptions so even MCP clients that don't support `prompts/list` receive the guidance
4. **Partition Pruning**: H3 resolution columns (`h0`) enable DuckDB to skip S3 partitions, giving 5–20× speedups on large datasets

## Kubernetes Deployment

Deploy to Kubernetes using the provided manifests:

```bash
kubectl apply -f k8s/mcp-egress-networkpolicy.yaml
kubectl apply -f k8s/deployment.yaml
kubectl apply -f k8s/service.yaml
```

Don't apply `k8s/ingress.yaml` or `k8s/dev-ingress.yaml` while NRP keeps public
access to the MCP servers closed; NRP removed those Ingresses and will say when
they can return.

The egress policy limits the servers to cluster DNS and https to public
addresses, so they read NRP Ceph through its external endpoint
(`S3_DEFAULT_ENDPOINT` in the manifests). Apply it before a Deployment that
reads Ceph that way. NRP also blocks pod traffic between namespaces, so a
server is reachable in-cluster only from its own namespace; see
[Authentication](#authentication).

The deployment:
- Runs multiple replicas for high availability (prod: 6, dev: 2)
- Allocates up to 160 Gi memory / 16 CPU per pod for large queries
- Bakes the application code and dependencies into the image (no runtime clone)
- Runs each `query` call in its own worker process, one at a time per pod. The
  worker is killed at the time limit (`QUERY_TIME_LIMIT`) or when the client
  goes, and its memory returns to the OS when it exits. An idle-routing proxy
  sends each query to a free replica (see #551).
- Includes `/healthz` (liveness) and `/readyz` (readiness) probes for safe
  rollouts.

### Storage check

A pod can be healthy while its network is not. On 2026-12-29 one node dropped packets over about 1.2 KB: health checks passed, and every query and upload sent to its pod hung until the client gave up (#675). With `STORAGE_PROBE` set, each pod reads the objects it names every 30 s, with a request and a reply large enough to need full-size packets. Any HTTP answer counts as reached.

- **`/storagez`** reports the last result: 200, or 503 after three failures in a row (one, for a pod that has never reached storage). One success clears it. The route does no I/O.
- **The proxy** sends requests only to pods that pass `/storagez`. When none does, it uses every pod that passes `/readyz`, so a storage outage does not take the server down. Do not use `/storagez` as a Kubernetes probe: an outage would remove every pod at once.
- **A failing pod** that still gets a query or upload needing the default store checks once more and, if that fails, answers at once with an error that says to try again.

### Node speed on NRP

NRP nodes differ widely in speed, and a pod gets whatever its node has spare: one worldwide query took 134 s on one node and 517 s on another (#669). This is handled in the NRP manifests only, and the server has no part in it. A `node-speed` sidecar (`k8s/node_speed.py`) times the CPU every 2 minutes, and the proxy gives each pod a share of the queries to match. A slow pod still gets a query when no faster one is free. So far only dev runs it.

### Releases and production rollouts

Application code is **baked into the image** (`COPY . /app` in the `Dockerfile`); pods no longer `git clone` at startup. CI (`.github/workflows/docker.yml`) builds on every push to `main` and on `vX.Y.Z` tags:

- **dev** pins the moving `:main` tag (`imagePullPolicy: Always`) and tracks the latest `main`.
- **prod** pins an immutable `vX.Y.Z@sha256:<digest>` (`imagePullPolicy: IfNotPresent`) — every replica is identical by construction.

The convention is **every release tag is a GitHub Release** — when you cut a version, push the tag (CI builds `:vX.Y.Z`), publish a release with notes (`gh release create vX.Y.Z --generate-notes`), then pin prod to that build's digest. The full step-by-step (including reading the digest) lives in [`AGENTS.md` → Rollout workflow](AGENTS.md). The latest GitHub Release is the source of truth for "what should be running in prod."

To confirm prod is on the intended release:

```bash
# Digest the prod manifest pins:
kubectl -n biodiversity get deploy duckdb-mcp \
  -o jsonpath='{.spec.template.spec.containers[0].image}'

# Every running pod should report that same digest:
kubectl -n biodiversity get pods -l app=duckdb-mcp \
  -o custom-columns=NAME:.metadata.name,IMAGE:.status.containerStatuses[0].imageID
```

If every pod's imageID matches the pinned digest, prod is current and consistent.

## MCP Protocol Features

### Tools

- `query(sql, s3_endpoint?, s3_scope?, s3_region?, s3_url_style?)` - Execute DuckDB SQL against S3 parquet files. It also accepts `s3_key` and `s3_secret` from a server-side proxy, but does not offer them to the model (see Private S3 data). The old argument name `sql_query` is still accepted.
- `export_results(sql, format?, title?)` - Save the result of one SELECT as a file the user downloads (CSV, GeoJSON or Parquet) and return its link. See Exports.

Dataset discovery is not part of this server (#528). Clients find datasets, paths and column schemas with their own STAC tools (glen answers `get_schema` and `get_stac_details` in the browser) or from the [public STAC catalog](https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json). `query` and `register_hex_tiles` accept the catalog's published https paths as-is and read them as `s3://`.

### Prompts

- `geospatial-analyst` - Load complete context for geospatial analysis persona

## Query Optimization Tips

1. **Always include h0 in joins** - Enables partition pruning for 5-20x speedup
2. **Compute areas with `SUM(h3_cell_area(h8, 'km^2'))`** - Exact per-cell area over distinct cells (H3 cells are not equal-area)
3. **Filter small tables first** - Create CTEs to reduce join cardinality
4. **Set THREADS=100** - Parallel S3 reads are I/O bound, not CPU bound
5. **Enable object cache** - Reduces redundant S3 requests

See [query-optimization.md](query-optimization.md) for detailed guidance.

## H3 Spatial Operations

All datasets use Uber's [H3 hexagonal grid system](https://h3geo.org) for spatial indexing:

- Resolution 8 (h8): ~0.74 km² per hex (nominal; true cell area varies ~0.55–0.82 km²)
- Resolution 0-4 (h0-h4): Coarser resolutions for global analysis
- Use `h3_cell_to_parent()` to join datasets at different resolutions
- Compute areas with `SUM(h3_cell_area(h8, 'km^2'))` over distinct cells — exact at any resolution. Multiplying a hex count by a nominal per-cell constant is a global-average approximation only, suitable for unscoped global aggregates. See [h3-guide.md](h3-guide.md).

## Testing

```bash
# Run all tests
pytest tests/

# Run specific test file
pytest tests/test_server.py

# Run with coverage
pytest --cov=. tests/
```

## Configuration

### Environment Variables

- `THREADS` - DuckDB thread count (default: 100 for S3 workloads)
- `PORT` - HTTP server port (default: 8000)
- `MCP_AUTH_TOKENS_DIR` - directory of bearer tokens, one file per caller, named for it (see [Authentication](#authentication))
- `MCP_AUTH_TOKEN` - a single bearer token, named `default`; older deployments use this
- `MCP_AUTH_PUBLIC_TILES` - `true` serves `GET /tiles/...` without a token (default: off)
- `MCP_ALLOWED_HOSTS`, `MCP_ALLOWED_ORIGINS` - turn on DNS-rebinding protection for `/mcp`, comma-separated (see [Running on localhost](#running-on-localhost))
- `MCP_MAX_REQUEST_BODY_SIZE` - largest MCP request body accepted, in bytes (default 32 MiB; mcp's own default of 4 MiB rejected glen-charts' uploaded areas)
- `S3_ALLOWED_ENDPOINTS` - extra hosts accepted as the `query` tool's `s3_endpoint`, comma-separated
- `PRIVATE_CALLERS` - comma-separated token names of apps behind a login, whose tiles and exports go to a private store (see [Private apps](#private-apps))
- `TILE_BUCKET_BASE` - where `register_hex_tiles` writes tile pyramids (default: `s3://public-output`)
- `PUBLIC_TILE_BASE` - where tiles of public data go when that is not `TILE_BUCKET_BASE`, for example `s3://public-output` (see [Public tiles outside the private bucket](#public-tiles-outside-the-private-bucket))
- `PUBLIC_UPLOAD_BASE` - where public callers' uploads go when that is not the private tile bucket, for example `s3://public-output/uploads` (see [Uploaded tables](#uploaded-tables))
- `PUBLIC_QUERY_CACHE_BASE` - where public callers' cached results go, for example `s3://public-output/query-cache`, or `off` for none (see [Repeated queries](#repeated-queries)). Needs `TILE_NAME_KEY`
- `STORAGE_PROBE` - one or more objects, comma separated, that each pod reads every 30 s to check that it reaches storage, for example `s3://public-data/stac/catalog.json` (see [Storage check](#storage-check)). Unset turns the check off
- `UPLOAD_TIME_LIMIT` - seconds an upload may take before the server answers 503 (default 180)
- `TILE_VERIFY_SECONDS` - how long a public tile file is served before its ETag is checked again (default 60)
- `TILE_WRITE_KEY_ID`, `TILE_WRITE_SECRET` - a key that writes only the tile bucket, for private replicas (see [Private hex tiles](#private-hex-tiles)); `TILE_WRITE_ENDPOINT` and `TILE_WRITE_USE_SSL` set its endpoint when it is not the default one
- `TILE_BUCKET_PRIVATE` - set to `1` when `TILE_BUCKET_BASE` is a private bucket (see [A private tile bucket](#a-private-tile-bucket))
- `QUERY_CACHE_TTL`, `QUERY_CACHE_SOURCE_TTL`, `QUERY_CACHE_MAX_BYTES`, `QUERY_CACHE_EPOCH` - lifetime of an entry whose source files could not all be listed (default 3600 s, `0` = cache off), lifetime of one whose files were all listed (default 7 days, `0` = no listing), per-entry size cap (default 1 MiB) and invalidation value of the repeated-query cache, on only with a private tile bucket (see [Repeated queries](#repeated-queries))
- `UPLOAD_READ_KEY_ID`, `UPLOAD_READ_SECRET` - a read-only key for the private tile bucket; setting it turns on `PUT /uploads` (see [Uploaded tables](#uploaded-tables)). `UPLOAD_MAX_BYTES` caps one upload (default 100 MB)
- `TILE_NAME_KEY` - a secret mixed into tileset names, so a tile URL cannot be computed from its SQL (see [A private tile bucket](#a-private-tile-bucket))

### DuckDB Settings

Required settings are documented in [query-setup.md](query-setup.md) and automatically injected into query tool descriptions.

## Private Data Access

The server supports private S3 buckets. Query credentials are supplied per call and scoped to that request only. They are never logged, cached, or shared between clients.

### Private STAC catalog

The server reads no STAC catalog (#528). A private catalog is the client's concern: glen reads its app's catalog in the browser, and any STAC client can be pointed at it with its own credentials. Paths taken from it work as-is in `query` and `register_hex_tiles`, which read published https paths as `s3://`.

### Private S3 data

Credentials never come from the model. The model writes every tool argument, so a key it passed would also sit in the conversation sent to the language model. `s3_key` and `s3_secret` are therefore left out of the `query` schema and description the model sees, and the server still accepts them from a proxy between the app and the server. In a private app, a server-side proxy injects the deployment's keys into `tools/call` for SQL that names its private bucket (tpl-internal's `mcp-credential-proxy`), or a private replica reads the bucket with credentials from its own `S3_SOURCES`. Users who bring their own keys to their own bucket can enter them in the browser with [geo-query-wasm](https://github.com/SchmidtDSE/geo-query-wasm), which also keeps them from the model.

The server makes the injected keys a DuckDB secret for that query only, then destroys the connection. A call with keys, as the proxy sends it:

```json
{ "tool": "query", "arguments": {
    "sql": "SELECT * FROM read_parquet('s3://my-private-bucket/data/**') LIMIT 10",
    "s3_key": "YOUR_ACCESS_KEY_ID",
    "s3_secret": "YOUR_SECRET_ACCESS_KEY",
    "s3_endpoint": "minio.example.org"
}}
```

`s3_endpoint` defaults to `s3-west.nrp-nautilus.io` if omitted. SSL is enabled automatically for non-Ceph endpoints.

### Security properties

| Concern | How it is handled |
|---|---|
| Keys reaching the model | `s3_key` and `s3_secret` are not in the schema or description the model sees. The SQL cannot call `duckdb_secrets()` or `which_secret()`, which would show the key ID. Key values are replaced by `[REDACTED]` in results and error text. |
| Credential bleed between clients | Each request uses a separate `duckdb.connect(":memory:")` — DuckDB secrets are connection-scoped and destroyed on close |
| Credentials in server logs | `CREATE SECRET` statements are constructed internally and never written to stderr |
| Credentials in transit | All traffic is TLS-terminated at the ingress |
| Credential persistence | `stateless_http=True` — no session state survives between requests |

### Private hex tiles

On the public servers, hex tiles go to `s3://public-output`, which accepts anonymous writes, and caller SQL may also write there (csv exports). A private replica writes its tiles to a private bucket instead, which needs a key with write access. To keep that key away from caller SQL, give the replica two keys:

- a read-only key in `S3_SOURCES`, used by `query`, by tile serving and by the source side of a tile build;
- a key that can list, read and write only the tile bucket, in `TILE_WRITE_KEY_ID` and `TILE_WRITE_SECRET`, with `TILE_BUCKET_BASE` set to that bucket.

With a write key set, a tile build uses two connections. One runs the caller's SQL with read credentials and aggregates it to the finest resolution. The result streams in Arrow batches to the other, which holds only the write key and never runs caller SQL; it writes that level, builds the coarser ones from the bucket, and writes the metadata and the build's lock and failure markers. Without a write key, builds run on one connection as they always have.

### A private tile bucket

Browsers never read the tile bucket: the server renders every tile and `metadata.json` from the pyramid itself, at `/tiles/…`. So any deployment can keep its tiles in a private bucket with no change to apps or tile URLs (#594). Set:

- `TILE_BUCKET_BASE` to a bucket with no anonymous access, and `TILE_BUCKET_PRIVATE=1`;
- `TILE_WRITE_KEY_ID` and `TILE_WRITE_SECRET` (and `TILE_WRITE_ENDPOINT` if it is not the default endpoint) to a key that can list, read and write that bucket, and nothing else.

The key is held only by connections that never run caller SQL: the build's writer, the build-marker reader and the connection that serves tiles. Callers' `query` and build-source connections cannot read the bucket, so the bucket's contents cannot be listed or read except through `/tiles`. Public tiles keep `Cache-Control: public`.

In this mode a private caller (one with granted sources, below, or listed in `PRIVATE_CALLERS`) and no `TILE_STORES` entry gets a prefix of the bucket, `<TILE_BUCKET_BASE>/private/<caller>/`, served only to its token, so no app needs a bucket or key of its own. The server refuses to start in this mode when the bucket is named `public-*` or no tile key is set, rather than start and fail every tile request.

Tileset names are a hash of the SQL and options, so anyone who can guess the SQL can compute a tile URL. With `TILE_NAME_KEY` set, the hash is keyed with that secret and the URLs cannot be computed. Setting or changing it renames every tileset, so each is rebuilt once.

### Private apps

An app behind a login may read only public data, yet the files made for its users should still stay behind that login (#692). List its token name in `PRIVATE_CALLERS`, for example `PRIVATE_CALLERS=app-a,app-b`. The server then treats it as it does a caller with granted sources, with no source needed:

- `export_results` files go to its private store and `/exports/<caller>/…` links open only with its token;
- its hex tiles are served at `/tiles/hex-<caller>/…`, only with its token;
- `query` refuses `COPY`, `EXPORT` and `ATTACH`, and its cached results are its own.

The store is its `TILE_STORES` entry, or a prefix of the private tile bucket. With neither, `register_hex_tiles` and `export_results` refuse rather than write to a public bucket. Uploads are kept apart by caller whether or not it is listed. Callers not on the list and without grants stay public; the server warns at startup about a listed name that is no loaded token.

**Set up the app's proxy first.** It must add the app's token on `GET /exports/<caller>/` and `GET /tiles/hex-<caller>/`, behind the sign-in, and rewrite both URLs in `/mcp` responses to its own host. Otherwise the app's new hex layers and export links answer 404. Files the app made before it was listed stay where they are.

### Public tiles outside the private bucket

Public data does not need a key or a private bucket. With `PUBLIC_TILE_BASE` set, for example to `s3://public-output`, a caller that is not private and has no private store gets its tiles written there anonymously, on the default S3 endpoint (#685). Callers with private data, the query cache, uploads and private exports stay in `TILE_BUCKET_BASE`; `PUBLIC_UPLOAD_BASE` and `PUBLIC_QUERY_CACHE_BASE` do the same for public callers' uploads and cached results.

Such a bucket may accept writes from anyone and expire its objects, so the server checks a tileset before using it:

- `metadata.json` names every file of the tileset with its ETag. Files are read by name only, so the bucket need not allow listing, and a file someone adds is never read.
- `metadata.json` and the build's lock and failure markers are signed with a key derived from `TILE_NAME_KEY`. Without that key they are unsigned, and the server warns at startup.
- `register_hex_tiles` checks every file with a HEAD request before it reuses a tileset, and rebuilds it if one is missing or changed. A tile request checks the files it reads, at most once per `TILE_VERIFY_SECONDS`, and answers 404 if they do not match.

Tilesets in a private bucket are only checked for missing files, against expiry rules (#680). Tilesets built before files were recorded are rebuilt on their next registration.

### Uploaded tables

An app can store a user's uploaded file once and have later queries read it by path, instead of sending the polygons or cells with every query (#586). This needs a private tile bucket, plus a read-only key for it in `UPLOAD_READ_KEY_ID` and `UPLOAD_READ_SECRET`.

`PUT /uploads` takes a GeoJSON, GeoParquet or parquet file as the request body, with the caller's bearer token (an app's proxy adds it, as for every other route). The server converts the file to parquet and writes it to `s3://<tile bucket>/uploads/<token name>/<sha256 of the file>.parquet`. It answers with the path, the row count and the columns. The same file uploaded again returns the existing path without converting it. Queries read the file with `read_parquet('<path>')`.

When the file has a geometry column, the parquet gains `h0`, `h8` and `h10` columns and is sorted by `h0`, so it joins to the hex datasets with partition pruning. A point keeps its geometry (as WKB) and gets the cells it falls in. A polygon becomes one row per res-10 cell whose centre it contains, with the feature's other columns, a `feature` number and a `part` number, and without its geometry. A part too small to contain a cell centre gets the cell under a point inside it (`ST_PointOnSurface`), never one outside a concave part.

Each caller's `query` connections get the read-only key, scoped to its own prefix, `uploads/<token name>/`. Any other path in the bucket, another caller's uploads or the tiles, uses the default credentials and is refused. Apps that share a token share a prefix, where a file can be found only by someone who already has it, since its name is its hash. An app that needs its uploads kept from other apps gets its own token.

The file is parsed on a connection that holds no key and can read only the upload's temporary directory, with only GDAL's GeoJSON driver allowed. A separate connection, holding only the tile key scoped to `uploads/`, copies the result to the bucket. Uploads sit at the bucket root, not under a deployment's tile prefix, so one lifecycle rule (30 days on `uploads/`) covers every deployment sharing the bucket.

**Public callers elsewhere.** With `PUBLIC_UPLOAD_BASE` set, a public caller (not in `PRIVATE_CALLERS`, no granted source, no `TILE_STORES` entry) has its uploads written there with no key, on the default S3 endpoint, and its queries read them as any public file (#689). Anyone may be able to write to such a bucket, so each upload gets a random 64-character name instead of the file's hash: a name that could be computed from the file could also be overwritten. The same file uploaded twice is stored twice. Anyone who has the path can read the file, so use a bucket that cannot be listed. Private callers' uploads stay in the private bucket, and uploads made before the setting stay readable.

### Exports

`export_results` is the route for files a user downloads (#388). It takes one SELECT, and the server writes the whole result with `COPY` to a name it chooses: a slug of the model's `title` plus 16 random hex characters, so a link cannot be guessed. Public exports go anonymously to `EXPORT_BASE` (default `s3://public-output/exports`), which expires objects after 30 days, and the link uses `EXPORT_PUBLIC_URL` (default `https://s3-west.nrp-nautilus.io/public-output/exports`). The SQL runs in a query worker with the same checks, time limit and slot as `query`.

- `EXPORTS=off` turns the tool off for every caller; `EXPORT_DISABLED_CALLERS` (comma-separated token names) turns it off for some, for an app that wants no download option at all (wyoming). Where the tool can only refuse (exports off, or a caller with private data and no private store), it is also left out of that caller's `tools/list`, so the agent is not offered it. glen apps can also hide the tool with the MCP plugin's `exclude`.
- **Private exports.** A caller listed in `PRIVATE_CALLERS`, with granted private sources or with a private tile store exports into that store, not `public-output`: `s3://<tile bucket>/exports/<app>/<name>` in a private tile bucket (one expiry rule on `exports/` covers every app, as for `uploads/`), or `<base>/exports/<name>` in its own `TILE_STORES` store. The store's key never sits on a connection that runs caller SQL. The query worker writes the SELECT as Parquet to a fresh local directory under `EXPORT_WORK_ROOT` (default `<DUCKDB_TEMP_ROOT>/geo-query-exports`), the only local directory it admits, and a connection holding only the store key, scoped to the export prefix, converts that file into the store. `EXPORT_MAX_BYTES` (default 1 GiB) caps the Parquet file and the written file. `GET /exports/<app>/<name>` serves the file as a download to that app's token only; anyone else gets 404. The link uses the store's `url_base`, like the app's private tile URLs, so the app's proxy rewrites it and adds the token the same way: each private app's nginx needs a `sub_filter` from `<server base>/exports/` to its own host (unless `url_base` is already that host) and a GET-only `location /exports/<app>/` behind its sign-in. The result ends "Only people signed in to this app can open this link. It expires in 30 days."
- `QUERY_WRITES=refuse` makes `query` refuse `COPY`, `EXPORT` and `ATTACH` (checked with DuckDB's parser), so `export_results` is the only way a model writes a file. Default `allow`: models in benchmark runs still write scratch files to `public-output`.
- A caller listed in `PRIVATE_CALLERS`, with granted private sources or with a private tile store is always refused those statements in `query`, whatever `QUERY_WRITES` says: a file in a public bucket would reach people outside the app.
- `register_hex_tiles` and `export_results` accept exactly one SELECT in `sql`, since they place it inside their own statements.
- **Download terms.** The server applies no dataset's download terms and keeps no list of datasets. A dataset's STAC collection is the record of its terms (for example `"glen:download": false`), and the app applies them, to its own download buttons and to `export_results` calls alike. Adding a dataset to the catalog never needs a change here.

### Repeated queries

A report app sends the same opening SQL for every visitor. With a private tile bucket, the server keeps each successful read-only `query` result for an hour, so later identical calls answer at once instead of running again (#618). Entries are small parquet files at `<TILE_BUCKET_BASE>/query-cache/<key>.parquet`, read and written on a connection that holds only the tile key and never runs caller SQL. They are not kept in pod memory, since a repeated request seldom reaches the same replica.

The key is a hash of the SQL, the `s3_endpoint`, `s3_scope`, `s3_region` and `s3_url_style` arguments, the image's `GIT_SHA`, and a fingerprint of the files the SQL reads (below). When the caller is private, or the SQL reads the upload store, the caller's token name is part of the key too, so such a result is served only to that caller.

Only one SELECT, WITH or FROM statement is cached. It must not contain a write or a setting change, a function whose value changes between runs (`random()`, `now()`, sampling), `s3_key` or `s3_secret`, or a path in `s3://public-output`, whose files agents rewrite in place (#571), other than an upload in `PUBLIC_UPLOAD_BASE`. Errors are not cached. A cached result's text is unchanged; its `_meta` carries `geo-query/cache: {"hit": true, "age_seconds": N}`, which the model does not see, and the server log says `cached`.

Before each lookup the server lists the files the SQL names (#620): every `s3://` or `https://` path written as a string literal, after the https-to-s3 rewrite, globs included. Each file's path, size and last-modified time go into the key, so a file rewritten in place, or a new hex partition, gives a new key and the query runs again. The listing uses the caller's read credentials on its own locked-down connection, never runs caller SQL, and reads no file content: one S3 LIST per glob and one HEAD per plain path, about 0.1 s for a 122-file `h0=*` glob.

When every path resolves, the entry lives `QUERY_CACHE_SOURCE_TTL` (seconds, default 7 days; `0` turns the listing off). When any does not, the entry gets the plain `QUERY_CACHE_TTL` (seconds, default 3600; `0` turns the cache off). That happens when a path matches no file, which is also what a path built at run time with `||` or `format()` leaves, or has no last-modified time, or when the listing fails or runs past `QUERY_CACHE_TIMEOUT`, or when the SQL names no path. A `**` glob over a whole bucket can take longer than that, so such a query waits the full timeout on each miss and gets only the plain TTL.

`QUERY_CACHE_MAX_BYTES` caps an entry (default 1 MiB). `QUERY_CACHE_EPOCH` is part of every key: change it to drop every entry at once. Expired entries are overwritten on the next miss; a lifecycle rule on `query-cache/` removes the rest.

**Public callers elsewhere.** With `PUBLIC_QUERY_CACHE_BASE` set to an `s3://` path, public callers' entries are written there with no key, on the default S3 endpoint (#689); `off` gives them no cache. Private callers' entries stay in the private bucket. Since anyone may be able to write there, each entry is signed, and its name is keyed, with keys derived from `TILE_NAME_KEY`. An entry the server did not write, or one changed or copied from another name, counts as missing. Without `TILE_NAME_KEY` public callers get no cache there, and the server warns at startup.

The cache fails open. Its connection gives up on S3 after `QUERY_CACHE_TIMEOUT` seconds (default 2) with no retries. A failure other than a missing entry (an outage, a timeout, refused credentials) turns the cache in that place off on that replica for `QUERY_CACHE_BACKOFF` seconds (default 60), and queries run as if there were no cache. A store outage, such as the weekly rustfs restart, so costs each replica at most one slow lookup a minute.

### Deploying private apps without a separate server

Rather than maintaining a forked server deployment per app, private geo-agent apps can share the public MCP server endpoint, with a server-side proxy adding their credentials to each call. This reduces idle deployments and ensures all apps benefit from server improvements automatically. Like every app, they still need a bearer token for the endpoint, held server-side (see [Authentication](#authentication)).

A shared server can also hold an app's key itself and grant it to that app's token by name (#583). The key then never travels in a request. Add `callers` to the app's `S3_SOURCES` entry, with the names of the tokens that may use it:

```json
{"name": "app_a_private", "callers": ["app-a"],
 "secret": {"endpoint": "s3.example.org", "scope": "s3://app-a-private",
            "key_id": "...", "secret": "..."}}
```

- Keep a private entry out of public manifests: put it in `S3_SOURCES_PRIVATE`, which has the same format, is merged after `S3_SOURCES`, and is meant to be set from a Secret. Its bucket, host and key then appear nowhere in the repository.
- Rather than carry the key, an entry can name the files of the app's own mounted Kubernetes Secret, in place of `key_id` and `secret` (#639):

  ```json
  "secret": {"endpoint": "s3.example.org", "scope": "s3://app-a-private",
             "key_id_file": "/etc/mcp-sources/app-a-s3-read/s3-key",
             "secret_file": "/etc/mcp-sources/app-a-s3-read/s3-secret"}
  ```

  The files are read on every query, so rotating the app's Secret takes effect once the kubelet updates the mounted files, with no restart. They must be under `KEY_FILE_ROOT` (default `/etc/mcp-sources`). Mount each Secret there with `items` naming only its key fields, `optional: true`, and no `subPath`, which the kubelet does not update. If a file is missing or unreadable, a query naming the source is refused with the source's name, and nothing of the source is sent anonymously. `TILE_STORES` entries accept the same two fields.
- The secret goes only on `query` connections authorised by one of those tokens. Other callers' reads of the scope fall back to the default `s3` secret. The `X-Glen-App` header plays no part.
- A granted entry must have a `scope`. An entry whose `callers` is not a list of token names is granted to nobody.
- Hex tiles of a granted caller go to that caller's own private tile store, never to the public tile bucket. Configure one per caller in `TILE_STORES`, a JSON object keyed by token name:

  ```json
  {"app-a": {"base": "s3://app-a-private/tiles", "endpoint": "s3.example.org",
             "key_id": "...", "secret": "...",
             "url_base": "https://app-a.example.org/mcp"}}
  ```

  The key must list, read and write `base`. It is scoped to `base` and held only by connections that never run caller SQL: a build reads the caller's sources on one connection and writes the pyramid on another. `url_base` is where the app's browser fetches tiles, normally the app's own proxy, which adds its token. It defaults to `MCP_PUBLIC_BASE_URL`.
- The tiles are served at `/tiles/hex-<caller>/<hash>/…`, only to requests carrying that caller's token, with `Cache-Control: private`. Anyone else gets the 404 of a tileset that does not exist. With `MCP_AUTH_PUBLIC_TILES` on, a tile request that carries a valid token is still identified, so the owner can read its tiles there too. The owner is part of each pyramid's cache key, so callers never share one.
- A caller with grants but no tile store gets a refusal from `register_hex_tiles`, rather than tiles in the public bucket. In a [private tile bucket](#a-private-tile-bucket), it gets a prefix there instead.
- Deleting the app's token file revokes the grant, because no request then carries that name.

The trade-off: one server process holds every granted key. Caller SQL cannot read the process's environment or other connections' secrets, because every connection is locked down (see [Local file access and DuckDB settings](#local-file-access-and-duckdb-settings)). But a DuckDB escape on a shared server would expose every app's buckets, not just one. Where that matters, run one server per app.

## Security

- **Stateless Design**: No persistent database or user data
- **Query Isolation**: Each request gets a fresh DuckDB instance; client credentials cannot bleed across requests
- **DNS Rebinding Protection**: Disabled for MCP HTTP mode

### Authentication

Every route except `/healthz`, `/readyz`, `/storagez` and `/version` needs `Authorization: Bearer <token>`.
Deployments that set `MCP_AUTH_PUBLIC_TILES=true` also serve `GET /tiles/...` without
a token, since the tile pyramids sit in a public bucket and browsers fetch them
directly. Private replicas leave it off.

Each caller has its own named token, in practice one per Kubernetes namespace of
apps. The server reads every file in `MCP_AUTH_TOKENS_DIR` as a token named after
the file. That is the layout of a Secret mounted as a volume, so on NRP the tokens
live in the `duckdb-mcp-tokens` Secret in `biodiversity`, mounted at
`/etc/mcp-tokens`. The query log shows the caller's name, never the token
(`🔍 Executing [schmidtdse]: …`). Apps that share a key send an `X-Glen-App`
header with their name, which the log adds (`[public/padus]`). The header only
labels the log line; access depends on the key alone, and a value that isn't a
plain app name is logged as `?`. If `MCP_AUTH_TOKENS_DIR` is set but yields no
tokens, the server refuses to start rather than start without auth.

Apps keep their token server-side: their nginx proxies a same-origin `/api/mcp`
to the server and adds the header, so the token never reaches a browser.

To add or revoke a token, edit the Secret, then restart the deployments, because
tokens are read at startup:

```bash
# add: generates the token without printing it
kubectl -n biodiversity get secret duckdb-mcp-tokens -o json \
  | python3 -c 'import sys,json,base64,secrets; s=json.load(sys.stdin); s["data"]["<name>"]=base64.b64encode(secrets.token_urlsafe(32).encode()).decode(); [s["metadata"].pop(k,None) for k in ("resourceVersion","uid","creationTimestamp","managedFields")]; print(json.dumps(s))' \
  | kubectl apply -f -
# revoke
kubectl -n biodiversity patch secret duckdb-mcp-tokens --type=json -p '[{"op":"remove","path":"/data/<name>"}]'
# either way
kubectl -n biodiversity rollout restart deployment/duckdb-mcp deployment/dev-duckdb-mcp
```

Apps reach the server in-cluster, from its own namespace. NRP blocks pod traffic
between namespaces, so an app in another namespace cannot call the `biodiversity`
server's Service; the request times out. Such an app uses a server in its own
namespace, as the `schmidtdse` apps do (next section), or the public endpoint
when there is one. An app that calls the public endpoint keeps its token in a
Secret `duckdb-mcp-auth`, key `MCP_AUTH_TOKEN`, in its own namespace.

### Running on localhost

A server on someone's own machine should check the Host and Origin of each
request. Without the check, a web page can re-point its own hostname at
127.0.0.1 (DNS rebinding), and the browser will then let it call the local
server and read the results. Setting `MCP_ALLOWED_HOSTS` turns the check on for
`/mcp`: a request whose Host is not listed gets 421, and a request from a browser
page whose Origin is not listed gets 403. Clients that send no Origin, such as
scripts and the headless runner, pass. `host:*` matches any port. For a server
behind an nginx on port 8080 that forwards `Host $host`:

```
MCP_ALLOWED_HOSTS=localhost,127.0.0.1
MCP_ALLOWED_ORIGINS=http://localhost:8080,http://127.0.0.1:8080
```

With neither variable set the check is off, as the public deployments need: they
are reached from any origin, under hostnames the ingress picks. Setting only
`MCP_ALLOWED_ORIGINS` stops the server at startup, because with no allowed hosts
every request would be refused.

### The schmidtdse server

The `schmidtdse` namespace runs its own copy of the server
(`k8s/schmidtdse-*.yaml`) with its own tokens. The apps listed in the
`duckdb-mcp-containment` NetworkPolicy reach it in-cluster, at
`http://duckdb-mcp.schmidtdse.svc.cluster.local:8000`. Tiles are not public
there, so browsers fetch them through each app, which adds its token.

Headless callers outside the cluster, such as CI, use
`https://geo-query.nrp-nautilus.io/mcp` with a key of their own in
`duckdb-mcp-tokens` (`k8s/schmidtdse-ingress.yaml`). That route serves only
`/mcp` and `/version`, with no CORS and a per-IP rate limit. It does not serve
`/tiles/`, so `register_hex_tiles` URLs are not usable from it.

Tokens live in the Secret `schmidtdse/duckdb-mcp-tokens`, one key per app,
named for the app. The same Secret is mounted into the server as
`MCP_AUTH_TOKENS_DIR` and referenced by each app's Deployment:

```yaml
- name: MCP_AUTH_TOKEN
  valueFrom:
    secretKeyRef: {name: duckdb-mcp-tokens, key: <app>}
```

The server returns hex tile URLs on its `MCP_PUBLIC_BASE_URL`, which is the
internal address above. Each app's nginx rewrites that prefix to its own host in
`/api/mcp` responses and proxies `/tiles/` to the server:

```nginx
location /api/mcp {
    proxy_pass http://duckdb-mcp.schmidtdse.svc.cluster.local:8000/mcp;
    proxy_http_version 1.1;
    proxy_set_header Host duckdb-mcp.schmidtdse.svc.cluster.local;
    proxy_set_header Connection "";
    proxy_set_header Authorization "Bearer ${MCP_AUTH_TOKEN}";
    # sub_filter cannot read a gzipped body.
    proxy_set_header Accept-Encoding "";
    sub_filter 'http://duckdb-mcp.schmidtdse.svc.cluster.local:8000/tiles/' 'https://$host/tiles/';
    sub_filter_once off;
    sub_filter_types text/event-stream application/json;
    proxy_read_timeout 600s;
    proxy_send_timeout 600s;
    proxy_buffering off;
}

location /tiles/ {
    limit_except GET { deny all; }
    proxy_pass http://duckdb-mcp.schmidtdse.svc.cluster.local:8000/tiles/;
    proxy_http_version 1.1;
    proxy_set_header Host duckdb-mcp.schmidtdse.svc.cluster.local;
    proxy_set_header Connection "";
    proxy_set_header Authorization "Bearer ${MCP_AUTH_TOKEN}";
}
```

- `MCP_PUBLIC_BASE_URL` must stay exactly
  `http://duckdb-mcp.schmidtdse.svc.cluster.local:8000`, since every app's
  `sub_filter` matches it. An empty value gives relative URLs that the rewrite
  misses.
- An app that already serves something else at `/tiles/` can rewrite and proxy a
  narrower prefix. cacao-internal uses `/tiles/hex/`, because its `/tiles/`
  serves private PMTiles.
- Behind oauth2-proxy, `$host` is still the app's public host, since
  oauth2-proxy passes `Host` through.
- To add an app, add its `app` label to the ingress list in
  `k8s/schmidtdse-networkpolicy.yaml` and apply it, add a key for it to
  `duckdb-mcp-tokens` (the add command above, with `-n schmidtdse`), and restart
  `deployment/duckdb-mcp` in `schmidtdse` so the server reads the new token.

The server's egress is limited to cluster DNS and https to public addresses, so
it reads NRP Ceph through the external endpoint `s3-west.nrp-nautilus.io`.

### Local file access and DuckDB settings

Queries can read remote data but not the server's own disk, and cannot change
how DuckDB is configured. Every connection that runs caller SQL (the `query`
tool, and the tile connections behind `register_hex_tiles`) is set up by the
server and then locked with DuckDB's own settings (`dbconfig.lock_down()`):

- `allowed_directories` admits `s3://`, `https://` and the connection's own spill
  directory under `/tmp`, then `enable_external_access=false` turns everything
  else off. Local reads and writes, `glob`, `ATTACH`, `INSTALL` and plain
  `http://` paths are refused. `s3://` paths still reach NRP Ceph's internal
  endpoint over http, because the S3 secret, not the path, picks the endpoint.
- Extension autoload, autoinstall and community extensions are off, so no
  extension code runs beyond what the server loaded.
- `lock_configuration=true` comes last: `SET`, `RESET` and `PRAGMA` all fail,
  so caller SQL can neither undo the lock nor change `memory_limit` or any other
  setting. The server applies every setting itself; SQL needs no setup lines.
- Persistent secrets are off, so DuckDB never opens `~/.duckdb/stored_secrets`.
- The `query` tool's `s3_endpoint` must be a known S3 host (NRP Ceph, the lab
  MinIO, registry sources, AWS S3, or `S3_ALLOWED_ENDPOINTS`), since it decides
  where `s3://` reads go.
- Tile names in `/tiles/...` URLs must be 16-hex content hashes before they
  reach any SQL.

Pods also run with `automountServiceAccountToken: false`, since the server never
calls the Kubernetes API.


## License

BSD-3-Clause License — see [LICENSE](LICENSE).

## Contributing

Contributions welcome! Key areas:
- Additional dataset integrations
- Query optimization patterns
- STAC catalog enhancements
- Documentation improvements

## References

- [Model Context Protocol](https://modelcontextprotocol.io/)
- [DuckDB Documentation](https://duckdb.org/docs/)
- [H3 Geospatial Indexing](https://h3geo.org)
- [FastMCP Framework](https://github.com/jlowin/fastmcp)
- [STAC Specification](https://stacspec.org/)

## Support

For issues and questions:
- GitHub Issues: [SchmidtDSE/geo-query](https://github.com/SchmidtDSE/geo-query)
- Dataset questions: browse the [public STAC catalog](https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json)


