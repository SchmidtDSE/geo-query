# Reading the Server's Logs

Use this page to find the SQL, outcome and timing of the queries one app's chat sent, for example when a user reports a wrong answer or a slow reply.

## Where the logs are

The server writes its log to the pod's stdout only. Nothing is kept in a bucket, so a pod's log is lost when the pod restarts, including on a rollout or an OOM kill. Collect it soon after the chat you are looking into.

| Deployment | Namespace | Pod label | Who uses it |
|---|---|---|---|
| `duckdb-mcp` (prod) | `biodiversity` | `app=duckdb-mcp` | public glen apps, and private apps granted sources on it, such as wyoming |
| `duckdb-mcp` | `schmidtdse` | `app=duckdb-mcp` | DSE apps, including tpl-internal |
| `duckdb-mcp` | `geo-workflows` | `app=duckdb-mcp` | geo-workflows |
| `dev-duckdb-mcp` | `biodiversity` | `app=dev-duckdb-mcp` | dev, which runs `:main` |
| `bench-duckdb-mcp` | `biodiversity` | `app=bench-duckdb-mcp` | glen-benchmark flights |
| app-owned copies such as `wyoming-mcp`, `cacao-mcp`, `wallacea-mcp` | the app's namespace | `app=<name>` | that app only |

Each Deployment runs several replicas behind an idle-routing proxy, so one chat's queries are spread across pods. Read every pod.

## Collecting the log

```bash
ns=biodiversity; app=duckdb-mcp
for pod in $(kubectl -n $ns get pods -l app=$app -o name); do
  kubectl -n $ns logs "$pod" --timestamps --since=24h \
    | grep -E '🔍 Executing|⏱️ Query done|SQL Error|🔪|💥'
done | sort
```

- `--timestamps` adds the time to each line. You need it to match a line to a chat turn, and `sort` then merges the pods into one timeline.
- `🔍 Executing` prints the whole SQL, but `grep` keeps only its first line. To see the full statement, drop the `grep` and read around the timestamp, or use `grep -A 30`.
- After a pod restarted, `kubectl logs --previous` shows the log of the container before the restart. That is where you find a query that was running when the pod was OOM-killed.
- A pod on an unreachable node gives `no route to host`. Such pods are out of rotation, so skip them. Never force-delete them.

## The lines to look for

| Line | Meaning |
|---|---|
| `🔍 Executing [<caller>]: <sql>` | A `query` call started, with the SQL as the model sent it, before https paths are rewritten to `s3://` |
| `⏱️ Query done [<caller>] ok\|error\|time-limit in Ns (waited Ns for a slot)` | The same query finished. `in Ns` is the time on the server. `waited` is the time it queued behind another query on that pod. |
| `SQL Error: …` | The error text returned to the model, which also appears in the chat |
| `🔪 query worker <pid> was OOM-killed [<caller>]` | The kernel killed the query's worker for memory. On NRP an OOM kill usually takes the whole container (#562), so this line is often missing, and the sign is a container restart instead; look in `--previous`. |
| `💥 query worker <pid> ended with exit <code> [<caller>]` | The worker process that ran the query died |
| `[tile-build] hash=<h> …` | A `register_hex_tiles` build, with its start and the time of each phase |

Each replica runs one query at a time, so on a single pod each `🔍` line is followed by its own `⏱️` line.

`<caller>` is the name of the bearer token the request used. That is one token per namespace (`biodiversity`, `schmidtdse`) or per private app (`wyoming`, `glen-benchmark`). Apps that share a token add an `X-Glen-App` header, which the log appends: `[biodiversity/ca-30x30]`. The header only labels the line; access depends on the token alone. A header value that isn't a plain app name is logged as `?`.

So the label tells you which app sent a query, and the timestamp tells you which turn it belongs to.

## Matching a query to its chat turn

The model's side of the chat is logged by open-llm-proxy, the LLM proxy the apps use. Its response records keep each turn's `tool_calls`, with the full SQL the model wrote, and the `origin` (the app's URL) and `session_id`. See [open-llm-proxy's LOGGING.md](https://github.com/boettiger-lab/open-llm-proxy/blob/main/LOGGING.md) for where those logs live and how to sync and query them.

To match the two sides:

1. In the proxy logs, find the session by its app (`origin`) and time, and list its turns with their `tool_calls`.
2. In the server log, filter on the app's label (`[biodiversity/<app>]`) over the same few minutes.
3. Pair each `query` tool call with the `🔍 Executing` line that has the same SQL and comes a few seconds after it. The `⏱️ Query done` line after that gives the outcome and timing.

A `query` call missing from the server log never reached the server: the proxy, nginx or the client refused it, or the model wrote the call in its message text instead of as a tool call. A large `waited` time means the query queued behind another query on that pod, not that it ran slowly.
