+++
title = "Documentation"
description = "rustcdc documentation: run the CDC server or embed the Rust library, connect PostgreSQL, MySQL, MariaDB or SQL Server, choose a sink and operate it."
sort_by = "weight"
template = "section.html"
page_template = "page.html"
+++

rustcdc captures inserts, updates and deletes from PostgreSQL, MySQL, MariaDB and SQL Server
and delivers them as events. Run the **server** with a TOML file, or embed the **Rust library**
and write the sink yourself. Only the library reads Snowflake.

<figure class="diagram">
<svg viewBox="0 0 760 190" role="img" aria-labelledby="pipeline-title" class="dg-text">
  <title id="pipeline-title">A change flows from the database log through capture, transforms and the commit barrier to a sink, with the checkpoint advancing only after the sink accepts it</title>

  <rect x="8"   y="52" width="128" height="58" rx="8" class="dg-box"/>
  <text x="72"  y="76"  text-anchor="middle" class="dg-label">Database</text>
  <text x="72"  y="94"  text-anchor="middle" class="dg-sub">WAL · binlog · CDC tables</text>

  <rect x="172" y="52" width="118" height="58" rx="8" class="dg-box"/>
  <text x="231" y="76"  text-anchor="middle" class="dg-label">Capture</text>
  <text x="231" y="94"  text-anchor="middle" class="dg-sub">snapshot + stream</text>

  <rect x="326" y="52" width="118" height="58" rx="8" class="dg-box"/>
  <text x="385" y="76"  text-anchor="middle" class="dg-label">Transforms</text>
  <text x="385" y="94"  text-anchor="middle" class="dg-sub">mask · route · WASM</text>

  <rect x="480" y="52" width="128" height="58" rx="8" class="dg-accent"/>
  <text x="544" y="76"  text-anchor="middle" class="dg-label">Commit barrier</text>
  <text x="544" y="94"  text-anchor="middle" class="dg-sub">ordering</text>

  <rect x="644" y="52" width="108" height="58" rx="8" class="dg-box"/>
  <text x="698" y="76"  text-anchor="middle" class="dg-label">Sink</text>
  <text x="698" y="94"  text-anchor="middle" class="dg-sub">Kafka · Iceberg · …</text>

  <path d="M136 81 H172" class="dg-flow" marker-end="url(#dg-arrow)"/>
  <path d="M290 81 H326" class="dg-flow" marker-end="url(#dg-arrow)"/>
  <path d="M444 81 H480" class="dg-flow" marker-end="url(#dg-arrow)"/>
  <path d="M608 81 H644" class="dg-flow" marker-end="url(#dg-arrow)"/>

  <path d="M698 110 V146 H544 V110" class="dg-flow" stroke-dasharray="4 3" marker-end="url(#dg-arrow)"/>
  <text x="621" y="166" text-anchor="middle" class="dg-sub">acknowledged → checkpoint advances</text>

  <defs>
    <marker id="dg-arrow" viewBox="0 0 10 10" refX="9" refY="5"
            markerWidth="6" markerHeight="6" orient="auto-start-reverse">
      <path d="M0 0 L10 5 L0 10 z" fill="currentColor" class="dg-flow" stroke="none"/>
    </marker>
  </defs>
</svg>
<figcaption>The durable position never advances past an event the sink has not accepted.</figcaption>
</figure>

## Start here

| | |
|---|---|
| [Getting started](@/docs/getting-started.md) | Install the server and stream a first change from PostgreSQL |
| [Embedding the library](@/docs/embedding.md) | Build a pipeline inside your own Rust binary |
| [Core concepts](@/docs/concepts.md) | Events, delivery contracts, transforms, state |
| [Architecture](@/docs/architecture.md) | The commit barrier, snapshots and WAL transports |

## Connect a source

| | |
|---|---|
| [PostgreSQL](@/docs/connectors/postgres.md) | Logical replication, slots, TOAST, managed clouds |
| [MySQL / MariaDB](@/docs/connectors/mysql.md) | Binlog, GTID, grants |
| [SQL Server](@/docs/connectors/sqlserver.md) | CDC change tables, capture instances, availability groups |
| [Snowflake](@/docs/snowflake.md) | The `CHANGES` clause (library only) |
| [Supported versions](@/docs/supported-versions.md) | The database and broker releases the suites run against |

## Configure

| | |
|---|---|
| [Server configuration](@/docs/configuration.md) | Every `cdc.toml` key: sources, sinks, state, dead-letter queue, admin API |
| [Library options](@/docs/config-reference.md) | Every option of the crate |
| [Iceberg sink](@/docs/iceberg.md) | Typed tables, outbox events, the dead-letter table |
| [Schema evolution](@/docs/schema-evolution.md) | What happens when a table changes |
| [Debezium-compatible JSON](@/docs/debezium-json.md) | The experimental `debezium_json` codec |
| [Feature flags and scope](@/docs/feature-policy.md) | What is supported and what is left out |

## Build on it

| | |
|---|---|
| [API guide](@/docs/api.md) | Runtime lifecycle, acknowledgement, partial payloads, codecs |
| [Writing a sink](@/docs/adapter-sdk.md) | The `SinkAdapter` trait and its conformance suite |
| [Writing a source](@/docs/source-sdk.md) | The `Source` trait for a database rustcdc does not ship |
| [WASM transforms](@/docs/transforms.md) | Your own logic per event, and testing a configuration with `rustcdc test` |
| [WASM transform SDK](@/docs/wasm-transform-sdk.md) | The guest ABI and its limits |
| [WASM conformance](@/docs/wasm-conformance-contract.md) | What a third-party module must pass |

## Run it

| | |
|---|---|
| [Operations](@/docs/operations.md) | Commands, probes, metrics, replay, Kubernetes |
| [Console](@/docs/console.md) | Health, snapshots and activity in the browser, at `/ui` |
| [Lineage](@/docs/lineage.md) | OpenLineage events for Marquez, DataHub or OpenMetadata |
| [Incident runbook](@/docs/runbook.md) | What to do when the server stalls or stops |
| [Troubleshooting](@/docs/troubleshooting.md) | Errors by symptom |
| [Security](@/docs/security.md) | TLS, secrets, the sandbox |
| [Embedded deployment](@/docs/deployment.md) and [operations](@/docs/embedded-operations.md) | When you own the process |

## Evidence

| | |
|---|---|
| [Performance](@/docs/performance.md) | Measured throughput and latency, PostgreSQL to Kafka |
| [Reliability testing](@/docs/reliability-testing.md) | Fault injection, crash suites, conformance |
| [How defects are prevented](@/docs/engineering.md) | The structural guards in the test suite and their blind spots |
| [Comparison](@/docs/library-parity-matrix.md) | rustcdc beside Debezium, Supabase `etl`, go-mysql and pglogrepl |

## What do the delivery guarantees promise?

- **`at_least_once`** (default): nothing is lost, and after a crash every event since the last
  saved position can arrive again. Write with a stable key so that a repeat changes nothing.
- **`effectively_once`**: a batch and its position commit together, in one Kafka transaction or
  as a position that Snowflake or Iceberg records. It does not hold for every configuration;
  the loader refuses the ones it cannot, and [the limits](@/docs/concepts.md#3-delivery-contracts)
  stand next to the guarantee.
