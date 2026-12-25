+++
title = "rustcdc compared with Debezium, Supabase etl and go-mysql"
description = "How rustcdc compares with Debezium, Supabase etl, go-mysql and pglogrepl: databases, destinations, delivery, snapshots, and where another tool fits better."
weight = 150
+++

Choose rustcdc for PostgreSQL, MySQL, MariaDB or SQL Server when you want a server without a JVM or
a library inside a Rust application. Choose another tool when you need a database or destination
that rustcdc does not have.

Statements about other projects come from their own documentation, read on 25 December 2026:
[Debezium 3.8](https://debezium.io/documentation/reference/stable/),
[Supabase `etl`](https://supabase.github.io/etl/),
[go-mysql](https://github.com/go-mysql-org/go-mysql) and
[pglogrepl](https://github.com/jackc/pglogrepl).

| | rustcdc | Debezium | Supabase `etl` | go-mysql | pglogrepl |
|---|---|---|---|---|---|
| **What it is** | Server and Rust crate | Kafka Connect connectors, a standalone server and an embeddable Java engine | Standalone replicator and Rust library | Go library | Go library |
| **Runs on** | Native binary | JVM | Native binary | Your Go program | Your Go program |
| **Databases** | PostgreSQL, MySQL, MariaDB, SQL Server; Snowflake in the library | These four and Oracle, Db2, MongoDB, Cassandra, CockroachDB, plus incubating ones | PostgreSQL 15–19 | MySQL, MariaDB | PostgreSQL |
| **Destinations** | Kafka, Iceberg, Snowflake, Databricks, HTTP, files, or your own sink | Kafka through Kafka Connect; Debezium Server adds Kinesis, Pub/Sub, Pulsar, NATS, Redis, Iceberg, Databricks and more | ClickHouse, BigQuery, DuckLake, Snowflake, or your own | You write it | You write it |
| **License** | MIT or Apache-2.0 | Apache-2.0 | Apache-2.0 | MIT | MIT |

## Is rustcdc a replacement for Debezium?

For its four databases it can be, if a destination above suits you. Consumers see a difference:
rustcdc has its own event format, and its
[Debezium-compatible JSON](@/docs/debezium-json.md) is experimental and covers PostgreSQL rows only.

| | rustcdc | Debezium |
|---|---|---|
| **Default delivery** | At least once | At least once after a crash |
| **Stronger delivery** | `effectively_once` with transactional Kafka, Iceberg or Snowflake | [Exactly-once](https://debezium.io/documentation/reference/stable/configuration/eos.html) through Kafka Connect 3.3 or later in distributed mode |
| **Incremental snapshot** | Writes nothing to the source, on every connector | Uses a signalling table in the source; a read-only mode exists for PostgreSQL, MySQL and MariaDB |
| **Large unchanged PostgreSQL values** | Named in the event; `reselect_unavailable_columns` reads them | A placeholder; a post-processor can read them |
| **Snapshot control** | Request, pause, resume and stop through the API or console | Signals through a table, Kafka, JMX or a file |

## How does rustcdc compare with Supabase `etl`?

Both are written in Rust and deliver at least once. `etl` reads only PostgreSQL and writes to
analytics databases; rustcdc reads more databases and writes to more kinds of destination, but not to
ClickHouse, BigQuery or DuckLake. `etl` is installed from Git and says it is still before its first
versioned release. rustcdc is on crates.io and is also before 1.0.

## How does it compare with go-mysql and pglogrepl?

They are protocol libraries for Go. They give you the log's events and leave delivery to
you. go-mysql's `canal` package adds an initial dump of the tables.

## Where does another tool fit better?

- **A database rustcdc cannot read**, such as Oracle, Db2, MongoDB or Cassandra: Debezium.
- **A destination it cannot write**, such as Kinesis, Pub/Sub or BigQuery, when you do not want to
  write a sink: Debezium Server or `etl`.
- **Kafka Connect is your platform**, with its connectors and operations: Debezium.
- **Hosted service**: rustcdc has none.
- **A stable API**: rustcdc is before 1.0, and a minor version can contain breaking changes.

## What are rustcdc's own limits?

| Limit | Consequence |
|---|---|
| SQL Server is polled | Latency includes the poll interval and the capture job's delay |
| MySQL and MariaDB timestamps have whole seconds | A lag computed from `source.timestamp` can be up to a second too high |
| MariaDB, and MySQL without GTID mode | An incremental snapshot can deliver an older row last if the row changes while its chunk is read ([why](@/docs/architecture.md#the-low-watermark-is-not-the-whole-bracket)) |
| No SCRAM channel binding on the PostgreSQL log connection | A server that offers only `SCRAM-SHA-256-PLUS` needs `SqlPeek` |
| PostgreSQL prepared transactions | Delivered at `COMMIT PREPARED`, not at `PREPARE` |
| Snowflake source | Polled net changes: a row changed three times in one window gives one event. Tested without a live account ([details](@/docs/snowflake.md#evidence-and-the-gap-in-it)) |
