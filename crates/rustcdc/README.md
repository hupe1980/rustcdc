# rustcdc

[![crates.io](https://img.shields.io/crates/v/rustcdc.svg)](https://crates.io/crates/rustcdc)
[![docs.rs](https://img.shields.io/docsrs/rustcdc)](https://docs.rs/rustcdc)
[![CI](https://github.com/hupe1980/rustcdc/actions/workflows/ci.yml/badge.svg)](https://github.com/hupe1980/rustcdc/actions/workflows/ci.yml)
[![Rust 1.97.0+](https://img.shields.io/badge/rust-1.97.0%2B-orange?logo=rust)](https://www.rust-lang.org)
[![License](https://img.shields.io/crates/l/rustcdc.svg)](#license)

**rustcdc is an embeddable change data capture (CDC) library for Rust.** It reads row changes from
PostgreSQL, MySQL, MariaDB, SQL Server and Snowflake as one event type, on your Tokio runtime. You
write the sink and decide when a batch is done; the library orders delivery and saves the position.

**[Guide](https://hupe1980.github.io/rustcdc/docs/embedding/)** · **[API reference](https://docs.rs/rustcdc)** · **[All documentation](https://hupe1980.github.io/rustcdc/docs/)**

> Want a configured server instead? [`rustcdc-server`](https://github.com/hupe1980/rustcdc/tree/main/crates/rustcdc-server) is a binary
> and container image built from this library.

## Install

```bash
cargo add rustcdc --features postgres
```

PostgreSQL and TLS are on by default. Other connectors are [features](#feature-flags).

## Quick start

```rust
use rustcdc::{
    checkpoint::InMemoryCheckpoint, schema_history::InMemorySchemaHistory,
    PostgresSourceConfig, RuntimeConfig, RuntimeSourceConfig,
};

let source = PostgresSourceConfig {
    host: "localhost".into(),
    port: 5432,
    user: "postgres".into(),
    password: "postgres".into(),
    database: "app".into(),
    replication_slot_name: "rustcdc_slot".into(),
    publication_name: "rustcdc_publication".into(),
    ..PostgresSourceConfig::default()
};

let config = RuntimeConfig::new(
    RuntimeSourceConfig::Postgres(source),
    InMemoryCheckpoint::default(),   // use FileCheckpoint in production
    InMemorySchemaHistory::default(),
);
# let _ = config;
```

If your sink implements `SinkAdapter`, the runtime can run the loop:

```rust,no_run
# use rustcdc::{CdcRuntime, RuntimeConfig, sink::StdoutSink};
# use rustcdc::CancellationToken;
# async fn run(config: RuntimeConfig, shutdown: CancellationToken) -> rustcdc::Result<()> {
let mut runtime = CdcRuntime::new(config)?;
runtime.register_sink(StdoutSink::new());
runtime.start().await?;

runtime.run_to_completion(shutdown).await?;   // poll → send → flush → acknowledge

runtime.stop().await?;
# Ok(())
# }
```

To combine the write with your own transaction, call `poll_event_batch` and `commit_ack` yourself.
Acknowledge only after the destination has stored the batch; earlier loses events on a crash. The
[guide](https://hupe1980.github.io/rustcdc/docs/embedding/) builds that loop from an empty project.

## Read this before writing a sink

Not every event has a complete row. PostgreSQL leaves an unchanged large value out of its log, and
writing such a row as if it were complete puts `NULL` over a value that never changed. `row_writes()`
gives the writes that are correct, in order:

```rust
use rustcdc::RowWrite;
# use rustcdc::{Event, Operation, SourceMetadata, EVENT_ENVELOPE_VERSION};
# struct Sink;
# impl Sink {
#     fn replace(&self, _key: Option<serde_json::Value>, _row: &serde_json::Value) {}
#     fn update_only(&self, _key: serde_json::Value, _columns: &serde_json::Value) {}
#     fn delete(&self, _key: serde_json::Value) {}
#     fn truncate(&self) {}
# }
# fn log_unwritable(_reason: rustcdc::NoRowWrite) {}
# fn example(event: &Event, sink: &Sink) -> rustcdc::Result<()> {
for write in event.row_writes()? {
    match write {
        RowWrite::Replace { key, row } => sink.replace(key, &row),  // complete row
        RowWrite::Merge { key, columns, .. } => sink.update_only(key, columns), // partial: SET only these
        RowWrite::Delete { key } => sink.delete(key),
        RowWrite::Truncate => sink.truncate(),
        RowWrite::None { reason } => log_unwritable(reason),       // DDL, or no addressable row
        _ => {}
    }
}
# Ok(())
# }
```

- **A changed key is two writes**: a delete under the old key, then the new row. When the source
  did not send a value that only the old row has, `row_writes()` is an error instead, because the
  delete would lose it. `REPLICA IDENTITY FULL` prevents that.
- **Values are text.** Every scalar is a JSON string and SQL `NULL` is `null`, so a `bigint` or
  `numeric` keeps all its digits. `event.shape` has the column types.
- **Binary values are encoded**, in a form that depends only on the connector
  ([table](https://hupe1980.github.io/rustcdc/docs/config-reference/#binary-column-encoding-per-connector)).
- **Keys are complete or absent.** A composite key with a missing column gives
  `RowWrite::None`, because a partial key would address other rows.

[Partial payloads in the API guide](https://hupe1980.github.io/rustcdc/docs/api/#partial-payloads-read-this-before-writing-a-sink)

## Delivery guarantees

- Delivery is **at least once**. After a crash, or when an acknowledgement fails, events can arrive
  again. Write by key, or store the position with the data.
- Events keep the order in which the source committed them.
- A batch can end inside a source transaction. `TransactionBoundaryPolicy::PreserveTransactions` ends
  every batch at a transaction's end, except when one transaction is larger than `max_buffer_size`; that
  one is split, with a warning.
- A restart inside a split transaction continues inside it.

## Database settings

`connect()` checks the settings that would otherwise lose or corrupt data, and fails.

| Source | Needs |
|---|---|
| [PostgreSQL](https://hupe1980.github.io/rustcdc/docs/connectors/postgres/) | A publication, a replication slot, and a role with `REPLICATION`. rustcdc does not create the slot unless `create_replication_slot_if_missing = true`, because recreating a lost slot skips changes |
| [MySQL and MariaDB](https://hupe1980.github.io/rustcdc/docs/connectors/mysql/) | `binlog_format=ROW`, `binlog_row_image=FULL`, `binlog_row_metadata=FULL` (not the default), a unique `server_id`. MariaDB also `log_bin_compress=OFF`. A snapshot needs `LOCK TABLES` |
| [SQL Server](https://hupe1980.github.io/rustcdc/docs/connectors/sqlserver/) | CDC enabled on the database and each table, and `SELECT` on the CDC metadata, tables and functions |
| [Snowflake](https://hupe1980.github.io/rustcdc/docs/snowflake/) | Change tracking on the table, and a query client you write |

## What is included

| | |
|---|---|
| **Snapshots** | Blocking, or incremental beside the live stream: resumable, and controlled with pause, resume and stop. The incremental one writes nothing to the source. [Limit on MariaDB, and on MySQL without GTID mode](https://hupe1980.github.io/rustcdc/docs/architecture/#the-low-watermark-is-not-the-whole-bracket) |
| **Checkpoints** | In memory and in a file (atomic, fsynced, one writer), or your own `Checkpoint` |
| **Transforms** | Mask, filter, project, map fields, route, unwrap, outbox, WASM, or your own `Transform` |
| **Codecs** | JSON, Avro, Protobuf, CloudEvents, with Confluent, Apicurio and AWS Glue registries; experimental Debezium-compatible JSON for PostgreSQL rows |
| **Health** | `HealthVerdict` tells a quiet database from a stalled pipeline and names the cause. Prometheus text and OpenTelemetry |
| **Extension** | `register_source` runs the same runtime over [your own source](https://hupe1980.github.io/rustcdc/docs/source-sdk/); [`SinkAdapter`](https://hupe1980.github.io/rustcdc/docs/adapter-sdk/) is the sink contract |

## Feature flags

| Flag | Enables |
|---|---|
| `config-schema` | Schema metadata of the connector settings, for the server's editor schema |
| `postgres` *(default)* | PostgreSQL connector (pulls in `tls`) |
| `tls` *(default)* | TLS for the connectors |
| `mysql` / `mariadb` | MySQL and MariaDB connectors |
| `sqlserver` | SQL Server connector |
| `snowflake` | Snowflake source over the `CHANGES` clause. You supply the query client |
| `wasm` | Sandboxed WASM transforms (wasmtime) |
| `outbox` | Outbox helpers and transforms |
| `encryption` | Field encryption transforms |
| `metrics` | OpenTelemetry metrics and tracing |
| `avro` / `protobuf` | Avro and Protocol Buffers binary encoding |
| `cloudevents` | CloudEvents 1.0 structured JSON encoding |
| `debezium-json` | Experimental Debezium-compatible JSON for PostgreSQL rows |
| `schemreg` | Confluent Schema Registry — Avro, JSON Schema, Protobuf |
| `apicurio` | Apicurio Registry v3 native REST API |
| `glue` | AWS Glue Schema Registry |
| `test-harnesses` | Conformance, fault injection and crash validators, for tests only |

Every connection uses `rustls` with the `aws-lc-rs` provider unless you install another process-wide
default. A private CA or mutual TLS is configured with `TransportConfig`.

## Examples

From a clone of the repository:

```bash
# PostgreSQL → stdout, with a hand-written poll loop
cargo run -p rustcdc --example pg_to_stdout --features postgres -- \
  --host localhost --port 5432 --database testdb --snapshot-tables public.users

# MariaDB → stdout, driven by run_to_completion
cargo run -p rustcdc --example mariadb_to_stdout --features mariadb -- \
  --host localhost --port 3306 --database testdb --snapshot-tables app.users
```

## Performance

`cargo xtask bench -p rustcdc --bench runtime_throughput` runs the whole runtime over a synthetic
source. On an Apple M-series laptop:

| Checkpoint | 64 events per acknowledgement | 1,024 events |
|---|---|---|
| `InMemoryCheckpoint` | ~1.17 M events/s | ~1.33 M events/s |
| `FileCheckpoint` | ~6.5 K events/s | ~90 K events/s |

There is no database in this number. Each file checkpoint waits for the disk, so the batch size decides the
rate. [Method](https://hupe1980.github.io/rustcdc/docs/reliability-testing/#end-to-end-runtime-throughput)

## Status

**Pre-1.0.** A minor version can contain breaking changes; the
[changelog](https://github.com/hupe1980/rustcdc/blob/main/CHANGELOG.md) lists each with its migration.

- Container suites run against [every listed database release](https://hupe1980.github.io/rustcdc/docs/supported-versions/) for PostgreSQL,
  MySQL, MariaDB and SQL Server, including process kills.
- The Snowflake source and the Glue registry are tested without the live service.
- The Rust blocks in this README and the guides are compiled in CI.

The minimum is Rust 1.97.0+. Raising it is a minor-version change.

## License

[MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
