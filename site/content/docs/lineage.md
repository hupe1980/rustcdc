+++
title = "OpenLineage integration"
description = "Send OpenLineage events from rustcdc to Marquez, DataHub or OpenMetadata: source tables, destinations, column lineage, dataset naming and configuration."
weight = 66
+++

With `[lineage]` declared, the rustcdc server reports its part of your data's path as
[OpenLineage](https://openlineage.io) run events: every source table it delivered rows from,
every destination those rows reached, and, where it can prove it, which columns arrived exactly
as captured. A lineage backend then draws the hop from your database to Kafka, Iceberg,
Snowflake or Databricks next to the Spark, dbt and Airflow jobs on either side of it.

```toml
[lineage]
job = "orders-cdc"
url = "https://marquez.example.com"
```

## What does rustcdc report? {#what-is-reported}

One OpenLineage **job** per pipeline (`namespace` / `job`), one **run** per process. The run is
started when the pipeline reaches running and ended when it stops:

| Event | When |
|---|---|
| `START` | The pipeline is running |
| `RUNNING` | A new flow or a changed table shape was committed; at most one per `interval_secs` |
| `COMPLETE` | Clean shutdown |
| `FAIL` | Shutdown on an error; the run carries the reason and the error message |

Every event is a complete snapshot of the run's inputs and outputs so far, not a delta, so a
backend that missed one event loses nothing by reading the next. The job says so in its
`jobType` facet: `STREAMING`, emission pattern `EVENT_BASED` / `COMPLETE_SNAPSHOT`.

A flow is reported once a batch carrying it has been **committed**. A row that a transform
filtered out, that was dead-lettered, or that the router dropped as unrouted went nowhere, and
makes no flow.

## Where are lineage events sent? {#where-events-go}

| Configured | Transport |
|---|---|
| `url` | HTTP `POST {url}/api/v1/lineage`, with `api_key` as a bearer token |
| no `url` | Whatever every OpenLineage client reads: `openlineage.yml` (from `OPENLINEAGE_CONFIG`, the working directory or `~/.openlineage/`), the `OPENLINEAGE__…` variables, or `OPENLINEAGE_URL` / `OPENLINEAGE_API_KEY`. With none of them set, events are written to standard error, one JSON line each |

Without `url`, the transports that configuration offers (HTTP, Kafka, file, console, several
at once) are all available, and `OPENLINEAGE_DISABLED=true` turns reporting off without editing
the file.

What was chosen is checked at startup, and the server refuses to start when the transport sends
without TLS to a host that is not loopback (unless `allow_insecure`), or writes to standard output
(a `file` transport at `/dev/stdout`) beside a `stdout` sink, where lineage would interleave with
the change events. `GET /lineage` and the console say where events go and what configured that.

## How do I configure lineage? {#configuration}

```toml
[lineage]
job              = "orders-cdc"                        # required
namespace        = "rustcdc"                           # the job's namespace
url              = "https://marquez.example.com"
api_key          = { env = "OPENLINEAGE_API_KEY" }
interval_secs    = 10                                  # 1–3600
source_namespace = "postgres://db.prod.internal:5432"  # see below
description      = "Orders and customers from the shop database"
owners           = ["team:payments"]
tags             = { tier = "gold", domain = "commerce" }
allow_insecure   = false
```

| Field | Default | |
|---|---|---|
| `job` | — | The job's name in the backend. Required: two pipelines with one name are one job there |
| `namespace` | `"rustcdc"` | The job's namespace |
| `url` | — | The backend's base URL. `https://`, or `http://` to a loopback host |
| `api_key` | — | Bearer token for `url`, as `{ env = "…" }` or another deferred reference; a literal is refused. Refused without `url`, where it would be used for nothing |
| `interval_secs` | `10` | At most one `RUNNING` event per interval. A change waits at most this long to be reported |
| `source_namespace` | from `[source]` | The captured database as the rest of the graph names it, when the configured host is not that name: a proxy, a sidecar, `localhost` |
| `description`, `owners`, `tags` | — | The job's `documentation`, `ownership` and `tags` facets |
| `allow_insecure` | `false` | Permit sending without TLS to a non-loopback host: `http://` in `url`, or a transport from `openlineage.yml` or `OPENLINEAGE_*` that does so. Events name every captured table, its columns and the database host |

## How datasets are named

Names follow the OpenLineage naming conventions, so the table rustcdc reads is the same node a
Spark or dbt job reading it reports, and the topic it writes is the node its consumers report.

| | Namespace | Name |
|---|---|---|
| PostgreSQL | `postgres://{host}:{port}` | `{database}.{schema}.{table}` |
| MySQL, MariaDB | `mysql://{host}:{port}` | `{database}.{table}` |
| SQL Server | `mssql://{host}:{port}` | `{database}.{schema}.{table}` |
| Kafka | `kafka://{first broker}` | the topic, resolved per table exactly as the sink resolves it |
| HTTP | `{scheme}://{host}:{port}` | the URL's path; the query is not part of the name |
| JSONL file | `file` | the path |
| Iceberg, REST catalog | the catalog URI | `{namespace}.{table}`, the table each row lands in, with a `catalog` facet |
| Iceberg, S3 Tables | the table-bucket ARN | `{namespace}.{table}`, the table each row lands in, with a `catalog` facet |
| Snowflake | `snowflake://{account}`, lower-cased | `{database}.{schema}.{pipe}`: rustcdc is configured with the pipe, not its table |
| Databricks | `unitycatalog://{host of unity_catalog_url}` | the table |
| Fan-out | each child sink | |
| stdout | no dataset | |

Routes are followed: a row routed to a named sink is reported against that sink. A transform
that renames the table changes the destination's name, never the source's.

Inputs carry a `schema` facet from the captured table shape: column names and declared types.

## When is column lineage reported? {#column-lineage}

An output gets a `columnLineage` facet, each column a `DIRECT` / `IDENTITY` copy of the
same-named source column, exactly when both hold:

- **Every row of every flow into it arrived with its table shape.** rustcdc removes the shape
  from a row whose transforms renamed, masked, hashed, encrypted or otherwise rewrote a column,
  and narrows it when a transform only removed columns. A surviving shape is the claim that each
  remaining column is the captured one, untouched. One rewritten row ends the claim for that
  flow for the rest of the run.
- **The destination keeps the row's columns by name**: Kafka, HTTP, JSONL files and Iceberg's
  typed tables. Iceberg's event log and a Databricks table hold the change envelope's columns,
  and a Snowpipe maps the record onto its table, so those outputs get dataset lineage only. A row
  the Iceberg sink dead-letters is counted under the table it was meant for.

When the claim cannot be made, no column lineage is sent; nothing is guessed. A projection is
reported as what it kept.

## Can lineage slow the pipeline? {#it-never-holds-the-pipeline}

No. Lineage is read after a batch is committed and never written back. Events are queued and sent
in the background; a backend that is slow, down or refusing costs lineage events, not
throughput, and does not change the health verdict. Events the queue could not hold are
dropped, events the backend refused after retries are failed, and both are counted:

| Metric | |
|---|---|
| `rustcdc_lineage_events_total{outcome="sent\|failed\|dropped"}` | Events by outcome |
| `rustcdc_lineage_flows` | Distinct source-to-destination flows this run reported |
| `rustcdc_lineage_flows_refused_total` | Flows beyond the 10 000 one process tracks |

The families exist only when `[lineage]` is declared. `RUSTCDCLineageEventsLost` in
`monitoring/rustcdc_slo_alerts.yml` warns when `failed` or `dropped` rises: the graph in the
backend is then behind what was delivered, until the next event reaches it.

At shutdown, queued events are given 5 seconds to reach the backend.

## How do I see lineage without a backend? {#see-it-without-a-backend}

`GET /lineage` returns the event last sent and every flow, with the read token:

```bash
curl -s -H "Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN" http://localhost:8080/lineage | jq .
```

```json
{
  "enabled": true,
  "job": { "namespace": "rustcdc", "name": "orders-cdc" },
  "run_id": "0193…",
  "destination": "https://marquez.example.com/api/v1/lineage",
  "configured_by": "code",
  "event": { "eventType": "RUNNING", "…": "…" },
  "flows": [
    {
      "source": { "namespace": "postgres://db:5432", "name": "shop.public.orders" },
      "destination": { "namespace": "kafka://b1:9092", "name": "shop.public.orders" },
      "columns": ["id", "customer_id", "total"],
      "column_lineage": "identity",
      "first_seen_at": "2026-12-03T09:12:44Z",
      "last_seen_at": "2026-12-03T10:40:02Z"
    }
  ],
  "delivery": { "sent": 14, "failed": 0, "dropped": 0 },
  "flows_refused": 0
}
```

`destination` and `configured_by` are for people to read: where events go, without credentials,
and whether `url` (`code`), an `openlineage.yml`, environment variables or the defaults chose it.
`event` is the event exactly as the client sent it, with any tags `openlineage.yml` adds.

`column_lineage` says what was claimed about the flow's columns, and `columns` lists them only
for `identity`:

| `column_lineage` | |
|---|---|
| `identity` | Every row arrived with these columns untouched; the output carries column lineage |
| `rewritten` | A transform rewrote at least one row of the flow |
| `unknown` | At least one row arrived without a table shape to compare against |
| `not_by_name` | The destination does not keep the row's columns by name: Iceberg's event log, Databricks, Snowflake |

Without `[lineage]` the body is `{"enabled": false}`. The [console](@/docs/console.md#lineage) shows the same, with the column
mapping per flow and the event to copy.

## Limits of lineage reporting {#limits}

- **Per process.** A run is a process: a restart is a new run with a new id, and the flows it
  reports are the ones it has delivered since it started.
- **No run before running.** A pipeline that fails during startup reports nothing.
- **Dead-letter outputs are not reported.**
- **No column lineage through a rename or a mask.** Only identity is claimed.
- **Tables, not rows.** A flow says rows of this table reached that destination; it does not
  say which rows or how many.
