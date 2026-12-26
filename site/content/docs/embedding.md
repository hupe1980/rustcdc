+++
title = "Embed rustcdc in a Rust application"
description = "Stream PostgreSQL changes inside your own Rust application with rustcdc: prepare the database, configure the runtime, apply batches and load existing rows."
weight = 10
+++

To embed rustcdc, add the `rustcdc` crate, build a `RuntimeConfig` from a source, a checkpoint
store and a schema-history store, then poll event batches, apply them to your sink and
acknowledge each batch with `commit_ack`. This page does that against PostgreSQL. MySQL, MariaDB
and SQL Server differ only in the source config and the server settings; see the
[configuration reference](@/docs/config-reference.md).

## Prerequisites

- Rust 1.97 or newer
- A [supported](@/docs/supported-versions.md) PostgreSQL server you can configure, with `wal_level = logical`
- A role with the **`REPLICATION`** attribute (`rds_replication` on RDS) and a **direct**
  connection: a pooler in transaction mode cannot carry a replication stream. If you cannot have
  both, see [`wal_transport`](@/docs/config-reference.md#wal-transport)

A throwaway server for this walkthrough:

```bash
docker run --rm -d --name rustcdc-pg -p 5432:5432 \
  -e POSTGRES_PASSWORD=postgres \
  postgres:19 -c wal_level=logical
```

The container has TLS off, so the code below sets `TransportConfig::plaintext()`.

## 1. Add the dependency

```bash
cargo add rustcdc --features postgres
cargo add tokio --features full
```

## 2. Prepare the source database

CDC on PostgreSQL needs two server-side objects: a **publication** naming the tables to
capture, and a **replication slot** holding the WAL position. Create both before the first
run:

```sql
CREATE TABLE users (id bigserial PRIMARY KEY, email text NOT NULL, name text);

CREATE PUBLICATION rustcdc_publication FOR TABLE users;
SELECT pg_create_logical_replication_slot('rustcdc_slot', 'pgoutput');
```

rustcdc does not create the slot unless you set `create_replication_slot_if_missing = true`. Use that
for the first start only: a slot recreated later starts at the *current* position and skips
everything in between.

> **A slot holds WAL until it is consumed.** A pipeline that stays down long enough fills the
> server's disk. [Monitor what the slot retains](@/docs/embedded-operations.md#postgresql-source-management).

## 3. Configure the runtime

`RuntimeConfig` names the source, where progress is recorded, where schema history lives, and the
runtime options.

```rust
use rustcdc::{
    checkpoint::FileCheckpoint, schema_history::FileSchemaHistory,
    PostgresSourceConfig, RuntimeConfig, RuntimeSourceConfig,
};

# async fn build() -> rustcdc::Result<()> {
let source = PostgresSourceConfig {
    host: "localhost".into(),
    port: 5432,
    user: "postgres".into(),
    password: "postgres".into(),
    database: "postgres".into(),
    replication_slot_name: "rustcdc_slot".into(),
    publication_name: "rustcdc_publication".into(),
    // Only for the container above. The default is TLS, and never falls back to plaintext.
    transport: rustcdc::TransportConfig::plaintext(),
    ..PostgresSourceConfig::default()
};

let config = RuntimeConfig::new(
    RuntimeSourceConfig::Postgres(source),
    FileCheckpoint::new("/var/lib/rustcdc/checkpoints"),
    FileSchemaHistory::new("/var/lib/rustcdc/schema-history.json").await?,
)
.with_max_buffer_size(1_000);
# let _ = config;
# Ok(())
# }
```

`InMemoryCheckpoint` and `InMemorySchemaHistory` lose everything on restart; use them in tests
only.

- **Create the checkpoint directory yourself.** `FileCheckpoint` refuses a missing one, because a
  mistyped path would otherwise look like a first run.
- **Run one process per path.** Both file stores hold an exclusive lease, and a second instance is
  refused.

## 4. Poll, apply, acknowledge

Poll a batch, apply it, make the writes durable, then acknowledge it. The checkpoint moves only
with the acknowledgement.

```rust
use rustcdc::{CdcRuntime, Event, RuntimeConfig};

# fn apply(_event: &Event) -> rustcdc::Result<()> { Ok(()) }
async fn run(config: RuntimeConfig) -> rustcdc::Result<()> {
    let mut runtime = CdcRuntime::new(config)?;
    runtime.start().await?;

    loop {
        let batch = runtime.poll_event_batch().await?;

        for event in batch.events() {
            apply(event)?;                      // your sink
        }
        // flush_sink().await?;                 // make the writes durable FIRST

        runtime.commit_ack(batch.ack_mode()).await?;
    }
}
```

Flush the sink **before** acknowledging: the other way round, a crash in between loses the batch.
Until a batch is acknowledged, the next poll returns it again. An empty batch needs no special case.
Each token can be committed once.

### Or let the runtime drive it

If your sink implements `SinkAdapter`, that loop is one call:

```rust
use rustcdc::{CdcRuntime, RuntimeConfig, sink::StdoutSink};
use rustcdc::CancellationToken;

async fn run(config: RuntimeConfig, shutdown: CancellationToken) -> rustcdc::Result<()> {
    let mut runtime = CdcRuntime::new(config)?;
    runtime.register_sink(StdoutSink::new());
    runtime.start().await?;

    runtime.run_to_completion(shutdown).await?;

    runtime.stop().await?;   // closes the sink too
    Ok(())
}
```

Write the loop yourself when the sink write belongs to a transaction the runtime cannot see.

## 5. Apply events correctly

Not every event carries a complete row, and writing a partial one as if it were complete
overwrites untouched columns with `NULL`. Use `row_writes()` rather than reading
`event.after`:

```rust
use rustcdc::RowWrite;
# use rustcdc::Event;
# struct Sink;
# impl Sink {
#     fn replace(&self, _key: Option<serde_json::Value>, _row: &serde_json::Value) {}
#     fn update_only(&self, _key: serde_json::Value, _cols: &serde_json::Value) {}
#     fn delete(&self, _key: serde_json::Value) {}
#     fn truncate(&self) {}
# }
# fn example(event: &Event, sink: &Sink) -> rustcdc::Result<()> {
for write in event.row_writes()? {
    match write {
        // The source supplied the whole row: replace it.
        RowWrite::Replace { key, row } => sink.replace(key, &row),
        // Partial row: SET only these columns, leave the rest alone.
        RowWrite::Merge { key, columns, .. } => sink.update_only(key, columns),
        RowWrite::Delete { key } => sink.delete(key),
        RowWrite::Truncate => sink.truncate(),
        // DDL, or an event with no addressable row.
        RowWrite::None { .. } => {}
        _ => {}
    }
}
# Ok(())
# }
```

An update that changes the primary key yields two writes: delete the old key, then write the new
row.

See [Partial payloads](@/docs/api.md#partial-payloads-read-this-before-writing-a-sink).

## 6. Backfill existing rows

The steps so far capture changes made *after* the slot was created. To load the rows that already
exist, add an incremental snapshot:

```rust
use rustcdc::source::IncrementalSnapshotConfig;
# use rustcdc::{checkpoint::InMemoryCheckpoint, schema_history::InMemorySchemaHistory,
#     RuntimeConfig, RuntimeSourceConfig};
# let config = RuntimeConfig::new(
#     RuntimeSourceConfig::Disabled,
#     InMemoryCheckpoint::default(),
#     InMemorySchemaHistory::default(),
# );

let config = config.with_incremental_snapshot(
    IncrementalSnapshotConfig::new(vec!["public.users".to_string()]),
);
# let _ = config;
```

It reads each table in chunks while the change stream keeps running, without a long transaction. The
table needs a primary key. A restart continues at the last finished chunk.

`RuntimeConfig::with_snapshot_tables` instead reads the tables in one consistent snapshot before the
stream starts. Set one or the other, never both.

## 7. Check that it is healthy

Ask for the health verdict. `RuntimeState` reports `Running` for a quiet database and for a hung
connection alike.

```rust
# use rustcdc::{CdcRuntime, HealthVerdict};
# async fn example(runtime: &CdcRuntime) {
let snapshot = runtime.admin_snapshot();
if snapshot.health.is_alertable() {
    // `Stalled { cause, reason }`: route on `cause`, show `reason` to people.
    eprintln!("cdc stalled: {:?}", snapshot.health);
}
# }
```

The Prometheus series is `rustcdc_runtime_health{verdict="stalled"}`. See
[health verdict](@/docs/embedded-operations.md#health-verdict-idle-vs-stalled) for alert rules.

## What delivery guarantee does the library give?

**At least once.** After a crash or restart, events since the last checkpoint arrive again. Order is
preserved. Upsert by primary key, or deduplicate in the sink on a
[stable fingerprint](@/docs/api.md#what-replays-after-a-restart). A sink reaches effectively-once only
by storing the source position in the same transaction as the rows; see the
[adapter SDK](@/docs/adapter-sdk.md#how-does-the-effectivelyonce-barrier-protocol-work).

## Which Cargo features do I need?

The default build is `postgres` + `tls`. Everything else is additive:

```bash
cargo build                                # postgres + tls
cargo build --features mysql               # or mariadb, sqlserver
cargo build --features wasm                # WASM transform sandbox (adds wasmtime)
cargo build --no-default-features          # foundation only, no connector
cargo build --all-features
```

Every relational connector enables `tls`. For a private CA use
`TransportConfig::tls_with_ca_cert_path(...)`, for client certificates `TransportConfig::mtls(...)`.
`TransportConfig::tls_insecure_skip_verify()` turns certificate and hostname checks off; use it for local
tests only.

## Where to go next

- [API guide](@/docs/api.md): events, acknowledgement, transforms, schema registries
- [Sink adapter SDK](@/docs/adapter-sdk.md): write and test your own sink
- [Configuration reference](@/docs/config-reference.md): every option
- [Architecture](@/docs/architecture.md): the commit barrier and the checkpoint
- [Deployment](@/docs/deployment.md) and [operations](@/docs/embedded-operations.md): before production
- [Reliability testing](@/docs/reliability-testing.md): replay a captured stream in your test suite
