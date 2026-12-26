+++
title = "OpenLineage integration"
description = "Show rustcdc pipelines in Marquez, DataHub or OpenMetadata: send OpenLineage events with source tables, destinations and, where provable, columns."
weight = 66

[extra]
seo_title = "OpenLineage for CDC pipelines"
+++

With `[lineage]` declared, the rustcdc server reports as [OpenLineage](https://openlineage.io) run events
which source tables it delivered rows from, which destinations those rows reached, and, where it can prove
it, which columns arrived exactly as captured.

```toml
[lineage]
job = "orders-cdc"
url = "https://marquez.example.com"
```

## What does rustcdc report? {#what-is-reported}

One OpenLineage **job** per pipeline (`namespace` / `job`), one **run** per process:

| Event | When |
|---|---|
| `START` | The pipeline is running |
| `RUNNING` | A new flow or a changed table shape was committed; at most one per `interval_secs` |
| `COMPLETE` | Clean shutdown |
| `FAIL` | Shutdown on an error; the run carries the reason and the error message |

Every event lists all inputs and outputs of the run so far, so a backend that missed one is complete again
after the next.

A flow is reported once a batch carrying it has been **committed**. A row that was filtered out,
dead-lettered by the pipeline or dropped as unrouted makes no flow.

## Where are lineage events sent? {#where-events-go}

| Configured | Transport |
|---|---|
| `url` | HTTP `POST {url}/api/v1/lineage`, with `api_key` as a bearer token |
| no `url` | What the standard OpenLineage client configuration names: `openlineage.yml` (from `OPENLINEAGE_CONFIG`, the working directory or `~/.openlineage/`), the `OPENLINEAGE__…` variables, or `OPENLINEAGE_URL` / `OPENLINEAGE_API_KEY`. This allows HTTP, Kafka, file and console transports. With none of them set, events go to standard error |

Without `url`, `OPENLINEAGE_DISABLED=true` turns reporting off.

The server refuses to start when the transport sends without TLS to a host that is not loopback (unless
`allow_insecure` is set), or writes to standard output beside a `stdout` sink. `GET /lineage` and the console
show where events go and what configured that.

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
| `api_key` | — | Bearer token for `url`, as `{ env = "…" }` or another deferred reference; a literal is refused, and so is a key without `url` |
| `interval_secs` | `10` | At most one `RUNNING` event per interval. A change waits at most this long to be reported |
| `source_namespace` | from `[source]` | The captured database's namespace in the rest of the graph. Set it when the configured host is a proxy or `localhost` |
| `description`, `owners`, `tags` | — | The job's `documentation`, `ownership` and `tags` facets |
| `allow_insecure` | `false` | Permit sending without TLS to a non-loopback host. Events name every captured table, its columns and the database host |

## How datasets are named

Names follow the OpenLineage naming conventions, so other tools that read the same table or topic report the
same node.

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
| Fan-out | each child sink, under the table name the child's own transforms give it | |
| stdout | no dataset | |

A row routed to a named sink is reported against that sink. A transform that renames the table changes the
destination's name, never the source's. Inputs carry a `schema` facet with column names and declared types.

## When is column lineage reported? {#column-lineage}

An output gets a `columnLineage` facet, each column an identity copy of the same-named source column, when all
of these hold:

- **Every row of every flow into it kept its [table shape](@/docs/schema-evolution.md#every-row-carries-its-shape)**,
  so no transform rewrote a column. One rewritten row ends the claim for the rest of the run. Removing
  columns is fine; the remaining ones are reported.
- **The destination keeps the row's columns by name**: Kafka, HTTP, JSONL files and Iceberg's typed tables.
  Iceberg's event log, Databricks and Snowflake get dataset lineage only.
- **No fan-out child in between has transforms of its own.**

Otherwise no column lineage is sent; nothing is guessed.

## Can lineage slow the pipeline? {#it-never-holds-the-pipeline}

No. Events are queued and sent in the background after a batch is committed. A backend that is slow or down
costs lineage events, not throughput, and does not change the health verdict:

| Metric | |
|---|---|
| `rustcdc_lineage_events_total{outcome="sent\|failed\|dropped"}` | `failed`: refused after retries. `dropped`: the queue was full |
| `rustcdc_lineage_flows` | Distinct source-to-destination flows this run reported |
| `rustcdc_lineage_flows_refused_total` | Flows beyond the 10 000 one process tracks |

The metrics exist only when `[lineage]` is declared. The shipped alert `RUSTCDCLineageEventsLost` fires when
`failed` or `dropped` rises; the backend is complete again with the next event it accepts. At shutdown, queued
events get 5 seconds to reach it.

## How do I see lineage without a backend? {#see-it-without-a-backend}

`GET /lineage` returns the event last sent and every flow. The [console](@/docs/console.md#lineage) shows the
same.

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

`configured_by` is `code` when `url` chose the destination, and otherwise names the file, variables or
defaults. `columns` is set only for `identity`:

| `column_lineage` | |
|---|---|
| `identity` | Every row arrived with these columns untouched; the output carries column lineage |
| `rewritten` | A transform rewrote at least one row of the flow |
| `unknown` | At least one row arrived without a table shape to compare against |
| `not_by_name` | The destination does not keep the row's columns by name, or a fan-out child has its own transforms |

Without `[lineage]` the body is `{"enabled": false}`.

## Limits of lineage reporting {#limits}

- A restart is a new run, which reports only the flows it has delivered itself.
- A pipeline that fails during startup reports nothing.
- Dead-letter outputs are not reported. A row that the Iceberg sink dead-letters is counted under the table it
  was meant for.
- A flow says that rows of a table reached a destination, not which rows or how many.
- One process tracks at most 10 000 flows.
