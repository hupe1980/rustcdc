+++
title = "Embed rustcdc in a Rust application"
description = "Stream PostgreSQL changes inside your own Rust binary with the rustcdc crate: slot and publication, RuntimeConfig, the poll-apply-ack loop, backfill."
weight = 10
+++

To embed rustcdc, add the `rustcdc` crate, build a `RuntimeConfig` from a source, a checkpoint
store and a schema-history store, then poll event batches, apply them to your sink and
acknowledge each batch with `commit_ack`. This page builds that binary against PostgreSQL;
MySQL, MariaDB and SQL Server differ only in the source config and server prerequisites — see
the [configuration reference](@/docs/config-reference.md).

## Prerequisites

- Rust 1.97 or newer
- A [supported](@/docs/supported-versions.md) PostgreSQL server you can configure, with `wal_level = logical`
- A role with the **`REPLICATION`** attribute, and a **direct** connection to the server — the
  default WAL transport runs `START_REPLICATION` and a pooler in transaction-pooling mode cannot
  carry it. `ALTER ROLE <user> REPLICATION;` grants it (`rds_replication` on RDS). If your
  environment cannot provide either, see
  [`wal_transport`](@/docs/config-reference.md#wal-transport) for the SQL-based fallback.
- Docker, if you want to run the connector-backed test suites

A throwaway server for this walkthrough:

```bash
docker run --rm -d --name rustcdc-pg -p 5432:5432 \
  -e POSTGRES_PASSWORD=postgres \
  postgres:19 -c wal_level=logical
```

The `postgres` superuser already has `REPLICATION`. Note this container has TLS off, so the
walkthrough below sets `TransportConfig::plaintext()` explicitly — a TLS transport against a
server without TLS fails rather than downgrading.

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

rustcdc does **not** create the slot unless asked: silently recreating a slot that vanished
restarts capture at the *current* WAL position and loses everything in between, with no error.
Provision it out of band, or set `create_replication_slot_if_missing = true` for first-time
setup only.

> **A slot holds WAL until it is consumed.** If your pipeline stops for long enough, the
> server accumulates WAL and eventually runs out of disk. Monitor slot lag from day one — see
> [the runbook](@/docs/embedded-operations.md).

## 3. Configure the runtime

`RuntimeConfig` binds four things: which source to read, where durable progress is recorded,
where schema history lives, and the runtime options.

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
    // The throwaway container above has TLS off. Against a real server, drop this line and
    // keep the default TLS transport — which means `sslmode=require`, so a server with
    // `ssl = off` fails the connection rather than quietly sending everything in the clear.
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

> **Create the checkpoint directory yourself.** `FileCheckpoint` refuses a directory that does
> not exist: an empty checkpoint means "start from the log head", so a typo in the path would
> silently look like a first run. Call `std::fs::create_dir_all(...)` at startup if you mean it.

Both file-backed stores take an exclusive **owner lease** on their path, so a second writable
instance against the same directory is refused instead of silently interleaving writes. Both
also run every filesystem call — including `fsync` — on a blocking worker, so a commit never
holds one of your executor threads.

## 4. Poll, apply, acknowledge

Poll a batch, apply it, then acknowledge it. The acknowledgement is a separate step so the
durable position never advances past what your sink has committed.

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

`batch.ack_mode()` returns an `AckToken` that `commit_ack` consumes. There is no other way to
advance the checkpoint, so a pipeline that forgets to acknowledge stalls visibly instead of
losing data quietly. An empty batch yields `AckMode::NotRequired` and `commit_ack` is a no-op,
so the loop above is correct as written. Each token may be committed once — a second commit
of the same token is refused rather than advancing the checkpoint over events you never saw.

Order matters: flush the sink **before** acknowledging. Acknowledge first and a crash in the
gap drops every event in the batch.

### Or let the runtime drive it

If your sink implements `SinkAdapter`, that whole loop — in the right order — is one call:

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

Write the loop yourself only when the sink write must be coordinated with something the
runtime cannot see — your own transaction, a two-phase commit, per-branch error handling.

## 5. Apply events correctly

Not every event carries a complete row, and writing a partial one as if it were complete
overwrites untouched columns with `NULL`. Match on `row_write()` rather than reading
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
# fn example(event: &Event, sink: &Sink) {
match event.row_write() {
    // The source supplied the whole row: replace it.
    RowWrite::Replace { key, row } => sink.replace(key, row),
    // Partial row: SET only these columns, leave the rest alone.
    RowWrite::Merge { key, columns, .. } => sink.update_only(key, columns),
    RowWrite::Delete { key } => sink.delete(key),
    RowWrite::Truncate => sink.truncate(),
    // DDL, or an event with no addressable row.
    RowWrite::None { .. } => {}
    _ => {}
}
# }
```

Full treatment, including which fields tell you *why* a payload was partial, is in
[Partial payloads](@/docs/api.md#partial-payloads-read-this-before-writing-a-sink).

## 6. Backfill existing rows

The steps so far capture changes made *after* the slot was created. To also load rows that
already exist, run a snapshot. Prefer the incremental one:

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

This is the DBLog watermark algorithm: it interleaves keyset-paginated chunk reads with the
live replication stream rather than holding one long transaction, so the stream never pauses
and no transaction ID backlog accumulates. Chunk cursors are persisted inside the checkpoint
offset — the same atomic, fsynced, checksummed write as the stream position — so a restart
mid-snapshot resumes at the chunk boundary instead of starting the table over.

`RuntimeConfig::with_snapshot_tables` is the blocking path, for when you want one consistent
read and the stream can wait for it. Set one or the other,
never both.

## 7. Check that it is healthy

`RuntimeState` cannot distinguish a connector streaming from a quiet database from one hung on
a dead socket — both report `Running`. Ask for the health verdict instead:

```rust
# use rustcdc::{CdcRuntime, HealthVerdict};
# async fn example(runtime: &CdcRuntime) {
let snapshot = runtime.admin_snapshot();
if snapshot.health.is_alertable() {
    // `Stalled { reason }` — the reason names both the condition and the remedy.
    eprintln!("cdc stalled: {:?}", snapshot.health);
}
# }
```

The same verdict is exported as `rustcdc_runtime_health{verdict="stalled"}` for Prometheus.
Alert on exactly that; see [health verdict](@/docs/embedded-operations.md#health-verdict-idle-vs-stalled)
for why `Idle` is not an alert condition.

## What delivery guarantee does the library give?

**At-least-once.** After a crash, a restart, or a partial ack window, you will see duplicates.
Ordering is preserved within committed ack prefixes. Deduplicate sink-side on a stable key —
source, table, primary key, source offset — and test that dedup before you rely on it. The
runtime has no exactly-once mode; a sink can only reach effectively-once by making its own
writes and the position atomic (see the [adapter SDK](@/docs/adapter-sdk.md#how-does-the-effectivelyonce-barrier-protocol-work)).

## Which Cargo features do I need?

The default build is `postgres` + `tls`. Everything else is additive:

```bash
cargo build                                # postgres + tls
cargo build --features mysql               # or mariadb, sqlserver
cargo build --features wasm                # WASM transform sandbox (adds wasmtime)
cargo build --no-default-features          # foundation only, no connector
cargo build --all-features
```

Relational connector features enable `tls` transitively. Private-CA and mutual-TLS
deployments need no extra feature — configure `TransportConfig::tls_with_ca_cert_path(...)`
or `TransportConfig::mtls(...)` directly. `TransportConfig::tls_insecure_skip_verify()` exists
for local testing and air-gapped environments where CA distribution is impractical; it
disables certificate *and* hostname verification and does not belong in production.

## Where to go next

- [Architecture](@/docs/architecture.md) — the commit barrier and checkpoint model, and why
  the ack is a separate step
- [API guide](@/docs/api.md) — transforms, codecs, schema registries, custom sinks
- [Configuration reference](@/docs/config-reference.md) — every option and the failure it
  prevents, including the MySQL and SQL Server server-side prerequisites
- [Reliability testing](@/docs/reliability-testing.md) — replay a captured stream inside your
  own test suite
- [Runbook](@/docs/embedded-operations.md) — what to alert on before this goes to production
