# Private Data Access

The server supports private S3 buckets. Query credentials are supplied per call by the deployment, never by the model, and scoped to that request only. They are never logged, cached, or shared between clients.

## Private STAC catalog

The server reads no STAC catalog (#528). A private catalog is the client's concern: glen reads its app's catalog in the browser, and any STAC client can be pointed at it with its own credentials. Paths taken from it work as-is in `query` and `register_hex_tiles`, which read published https paths as `s3://`.

## Private S3 data

Credentials never come from the model. The model writes every tool argument, so a key it passed would also sit in the conversation sent to the language model. `s3_key` and `s3_secret` are therefore left out of the `query` schema and description the model sees, and the server still accepts them from a proxy between the app and the server. In a private app, a server-side proxy injects the deployment's keys into `tools/call` for SQL that names its private bucket (tpl-internal's `mcp-credential-proxy`), or a private replica reads the bucket with credentials from its own `S3_SOURCES`. Users who bring their own keys to their own bucket can enter them in the browser with [geo-query-wasm](https://github.com/SchmidtDSE/geo-query-wasm), which also keeps them from the model.

A call with keys, as the proxy sends it:

```json
{
  "tool": "query",
  "arguments": {
    "sql_query": "SELECT * FROM read_parquet('s3://my-private-bucket/data/**') LIMIT 10",
    "s3_key": "YOUR_ACCESS_KEY_ID",
    "s3_secret": "YOUR_SECRET_ACCESS_KEY",
    "s3_endpoint": "minio.example.org"
  }
}
```

`s3_endpoint` defaults to `s3-west.nrp-nautilus.io` if omitted.

## Mixing private and public data

Use `s3_scope` when a query reads from both a private and the public S3 endpoint, so DuckDB routes each path to the correct endpoint:

```json
{
  "tool": "query",
  "arguments": {
    "sql_query": "SELECT a.h8, b.value FROM read_parquet('s3://private-wyoming/...') a JOIN read_parquet('s3://public-data/...') b ON a.h8 = b.h8 AND a.h0 = b.h0",
    "s3_key": "YOUR_ACCESS_KEY_ID",
    "s3_secret": "YOUR_SECRET_ACCESS_KEY",
    "s3_endpoint": "minio.example.org",
    "s3_scope": "s3://private-wyoming"
  }
}
```

## Security properties

| Concern | How it is handled |
|---|---|
| Keys reaching the model | `s3_key` and `s3_secret` are not in the schema or description the model sees. The SQL cannot call `duckdb_secrets()` or `which_secret()`, which would show the key ID. Key values are replaced by `[REDACTED]` in results and error text. |
| Credential bleed between clients | Each request uses a separate `duckdb.connect(":memory:")` — secrets are connection-scoped and destroyed on close |
| Credentials in server logs | `CREATE SECRET` statements are constructed internally and never written to stderr |
| Credentials in transit | All traffic is TLS-terminated at the ingress |
| Credential persistence | `stateless_http=True` — no session state survives between requests |

## Deploying private apps without a separate server

Private geo-agent apps can share the public MCP server endpoint, with a server-side proxy adding their credentials to each call. This avoids maintaining a separate server deployment per app while ensuring all apps benefit from server improvements automatically.
