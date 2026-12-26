+++
title = "Library configuration reference"
description = "Every option for embedding rustcdc in Rust: runtime options, PostgreSQL, MySQL, MariaDB, SQL Server and Snowflake sources, checkpoints and metrics."
weight = 40

[extra]
seo_title = "Rust CDC library configuration"
+++

This page lists every option for embedding rustcdc as a Rust library. The server's TOML file is
covered by the [server configuration reference](@/docs/configuration.md).

## RuntimeConfig

| Field | Type | Purpose |
|---|---|---|
| `source` | `RuntimeSourceConfig` | The source: `RuntimeSourceConfig::postgres(…)`, `mysql(…)`, `mariadb(…)`, `sqlserver(…)` or `disabled()` |
| `snapshot_tables` | `Vec<String>` | `"schema.table"` names for the **blocking** snapshot, taken when no checkpoint exists. Empty means stream only |
| `incremental_snapshot` | `Option<IncrementalSnapshotConfig>` | Tables for the **non-blocking** snapshot. Setting it together with `snapshot_tables` is a `ConfigError` |
| `checkpoint` | `Box<dyn Checkpoint>` | Position store, see [Checkpoint configuration](#checkpoint-configuration) |
| `schema_history` | `Box<dyn SchemaHistory>` | Schema history store |
| `options` | `RuntimeOptions` | Operational settings, below |

```rust
use rustcdc::{
  checkpoint::InMemoryCheckpoint,
  schema_history::InMemorySchemaHistory,
  PostgresSourceConfig,
  RuntimeConfig,
  RuntimeSourceConfig,
  SecretString,
};

let checkpoint = InMemoryCheckpoint::default();
let schema_history = InMemorySchemaHistory::default();
let source = PostgresSourceConfig {
  host: "localhost".into(),
  port: 5432,
  user: "postgres".into(),
  password: SecretString::from_callback("postgres-password", || {
    std::env::var("CDC_RS_POSTGRES_PASSWORD")
      .map_err(|error| rustcdc::Error::ConfigError(error.to_string()))
  }),
  database: "mydb".into(),
  replication_slot_name: "rustcdc_slot".into(),
  publication_name: "rustcdc_publication".into(),
  conn_timeout_secs: 30,
  ..PostgresSourceConfig::default()
};

let config = RuntimeConfig::new(RuntimeSourceConfig::postgres(source), checkpoint, schema_history)
    .with_snapshot_tables(vec!["public.users".to_string(), "public.orders".to_string()])
    .with_max_buffer_size(50_000)
    .with_max_poll_wait_ms(2_000)
    .with_transform_error_policy(rustcdc::TransformErrorPolicy::Halt);
```

### RuntimeOptions

| Field | Type | Default | Purpose |
|---|---|---|---|
| `observability` | `RuntimeObservability` | no-op | Metrics collector and event tracer |
| `max_buffer_size` | `usize` | 10 000 | Maximum events per batch |
| `max_poll_wait_ms` | `u64` | 5 000 | How long `poll_event_batch` waits before it returns an empty batch |
| `max_event_bytes` | `Option<usize>` | `None` | Maximum serialized bytes per batch. Set it when row sizes vary widely |
| `health_stall_threshold_ms` | `Option<u64>` | `None` | How long the poll loop may be silent before [`HealthVerdict::Stalled`](@/docs/embedded-operations.md#health-verdict-idle-vs-stalled). `None` derives 6 × `max_poll_wait_ms`, at least 30 s |
| `transform_error_policy` | `TransformErrorPolicy` | `Halt` | `Halt` stops on a failing transform. `Skip` drops the event, needs a `dead_letter_handler`, and still halts on a `ConfigError` |
| `validate_events` | `bool` | `true` | Check every event envelope |
| `validation_error_policy` | `ValidationErrorPolicy` | `Halt` | `Halt` stops on an invalid envelope. `Quarantine` passes the event to the `dead_letter_handler`, which it needs, and continues |
| `dead_letter_handler` | `Option<Arc<dyn Fn(Event, Error)>>` | `None` | Receives the events `Skip` and `Quarantine` drop |
| `post_commit_source_confirm_policy` | `PostCommitSourceConfirmPolicy` | `FailFast` | What happens when confirming to the source fails after the checkpoint is durable: `FailFast` returns the error, `Continue` goes on |
| `idempotency` | `Option<IdempotencyOptions>` | on | Duplicate suppression. Turn it off with `with_idempotency_disabled()` |
| `schema_history_retention` | `Option<SchemaHistoryRetention>` | `keep_last(256)` | Schema versions kept per table. The count must be > 0 |
| `connection_retry` | `Option<ConnectionRetryPolicy>` | on | [Retry](#connection-retry) of recoverable source errors. `None` returns them at once |
| `sink_close_timeout_ms` | `Option<u64>` | `None` | Timeout for closing a registered sink at shutdown |
| `transaction_boundary` | `TransactionBoundaryPolicy` | `Split` | Whether a batch may end inside a transaction. See [Transaction boundaries](#transaction-boundaries) |
| `checkpoint_interval` | `Duration` | `ZERO` | How long an acknowledged position may wait before it is written. With `ZERO`, `commit_ack` returns once it is durable. Otherwise a crash replays up to one interval and loses nothing. `stop()` writes it |
| `checkpoint_max_events` | `u64` | 100 000 | Write after this many acknowledged events, whatever the interval |

| Option type | Field | Default |
|---|---|---|
| `IncrementalSnapshotConfig::new(tables)` | `chunk_size` | 5 000 rows |
| | `table_conditions` | none. Raw, trusted SQL row filter per table |
| `IdempotencyOptions` | `capacity` | 100 000 fingerprints. Size it for the replay distance |
| | `ttl_ms` | `None`: evict by capacity only |
| `ConnectionRetryPolicy` | `max_retries` | `Some(5)`. `None` retries forever |
| | `initial_delay_ms` / `max_delay_ms` | 300 / 10 000 |

### `health_stall_threshold_ms` — when to set it

Set it when `max_poll_wait_ms` is large, because the derived value grows with it: a 60 s poll wait
gives a six-minute threshold. Raise it when a slow source makes a working pipeline report a stall.
It must be at least 1 000 (`HEALTH_MIN_CONFIGURABLE_STALL_MS`) and greater than
`max_poll_wait_ms`.

```rust
use rustcdc::RuntimeOptions;

let options = RuntimeOptions::default()
    .with_max_poll_wait_ms(60_000)
    // Report a stall after 90s rather than the six minutes this poll budget derives.
    .with_health_stall_threshold_ms(90_000);
```

### Connection retry

```rust
use rustcdc::{ConnectionRetryPolicy, RuntimeOptions};
# use rustcdc::{checkpoint::InMemoryCheckpoint, schema_history::InMemorySchemaHistory,
#     RuntimeConfig, RuntimeSourceConfig};
# let (source, checkpoint, schema_history) = (
#     RuntimeSourceConfig::Disabled,
#     InMemoryCheckpoint::default(),
#     InMemorySchemaHistory::default(),
# );
// `with_connection_retry` lives on `RuntimeOptions`, not on `RuntimeConfig`.
let config = RuntimeConfig::new(source, checkpoint, schema_history)
    .with_options(RuntimeOptions::new().with_connection_retry(
        ConnectionRetryPolicy::new()
            .with_max_retries(Some(5))    // None retries indefinitely
            .with_initial_delay_ms(300)   // first retry after 300 ms
            .with_max_delay_ms(10_000),   // backoff capped at 10 s
    ));
# let _ = config;
```

| Error | Retried |
|---|---|
| `TimeoutError`, an unclassified `SourceError` | yes |
| `SourceErrorKind::NetworkTransient`, `QuotaExceeded`, `Unknown` | yes |
| `SourceErrorKind::AuthFailed`, `SchemaMismatch`, `SlotNotFound`, `SlotInvalidated` | no |
| `ConfigError`, `ValidationError`, `Unrecoverable` | no |

PostgreSQL errors are classified by SQLSTATE: `28…` or a role without `REPLICATION` is
`AuthFailed`, `42704` is `SlotNotFound`, and `53…` is `QuotaExceeded`.

With `max_retries: None` a dead source never surfaces as an error. Alert on rising
`replication_lag_ms` or a flat `total_events_polled` instead.

## Runtime consumption model

`poll_event_batch()` returns an `EventBatch` with events and an `AckMode`; `commit_ack()`
acknowledges it. Polling again before the acknowledgement delivers the same batch again.

```rust
use rustcdc::{CdcRuntime, Result};

async fn consume_once(runtime: &mut CdcRuntime) -> Result<()> {
  let batch = runtime.poll_event_batch().await?;
  if batch.is_empty() {
    return Ok(());
  }

  runtime.commit_ack(batch.ack_mode()).await?;

  Ok(())
}
```

To acknowledge only a prefix, split the token. The rest is delivered again on the next poll:

```rust
use rustcdc::AckMode;
# use rustcdc::{CdcRuntime, Result};
# async fn example(runtime: &mut CdcRuntime) -> Result<()> {
let batch = runtime.poll_event_batch().await?;
if let AckMode::Required(token) = batch.ack_mode() {
  let accepted = token.accept_prefix(10)?;
  runtime.commit_ack(accepted).await?;
}
# Ok(())
# }
```

`event_batches()` returns the same batches as a stream:

```rust
use futures_util::StreamExt;
# use rustcdc::{CdcRuntime, Result};
# async fn example(runtime: &mut CdcRuntime) -> Result<()> {
let mut batches = runtime.event_batches();
while let Some(batch) = batches.next().await {
  let batch = batch?;
  let _ = batch;
}
# Ok(())
# }
```

### What does `commit_ack` confirm to the source?

`commit_ack` writes the checkpoint first. PostgreSQL then gets its slot position confirmed, and
`PostCommitSourceConfirmPolicy` decides what a failure there does. MySQL, MariaDB and SQL Server
have nothing to confirm: the checkpoint alone is the position. Delivery is at least once for every
connector, so sinks must be idempotent.

## On-demand snapshots

`CdcRuntime::request_incremental_snapshot(tables)` snapshots more tables on a **running** pipeline
without pausing the live stream. It needs no signal table, so it works with a read-only role and on
a replica. The runtime must be built with `with_incremental_snapshot`; otherwise the call returns
`NotImplemented`.

```rust
# use rustcdc::CdcRuntime;
# async fn example(runtime: &mut CdcRuntime) -> rustcdc::Result<()> {
let enqueued = runtime
    .request_incremental_snapshot(vec!["public.orders".to_string()])
    .await?;
# let _ = enqueued;
# Ok(())
# }
```

| Table state | Effect |
|---|---|
| Not tracked | Added and read from the start |
| In progress | Nothing changes, so a retry is safe |
| Complete | Read again from the start, with the new request's filter. The rows are delivered again |

One unknown table fails the whole call before anything changes. Snapshots page by primary key, so a table without one is rejected.

A request can carry a row filter per table, which overrides `table_conditions` for that table:

```rust,no_run
# use rustcdc::CdcRuntime;
use rustcdc::source::SnapshotRequest;
# async fn example(runtime: &mut CdcRuntime) -> rustcdc::Result<()> {
runtime
    .request_incremental_snapshot_filtered(
        SnapshotRequest::new(["public.orders"])
            .with_condition("public.orders", "tenant_id = 42"),
    )
    .await?;
# Ok(())
# }
```

> **Filters are raw, trusted SQL and not a tenancy boundary.** Never build one from user input.

A table resumed from a checkpoint keeps the filter it started with; a WARN says so when the
configured one differs. Request the table again to apply the new filter.

### Pause, resume, stop

```rust
# use rustcdc::CdcRuntime;
# async fn example(runtime: &mut CdcRuntime) -> rustcdc::Result<()> {
let was_paused = runtime.pause_incremental_snapshot().await?;   // idempotent
// …later…
runtime.resume_incremental_snapshot().await?;

// Or abandon it entirely; capture keeps running.
let abandoned_tables = runtime.stop_incremental_snapshot().await?;
# let _ = (was_paused, abandoned_tables);
# Ok(())
# }
```

| Operation | Effect on the backfill |
|---|---|
| `pause_incremental_snapshot` | Stops after the current chunk |
| `resume_incremental_snapshot` | Continues with the next chunk |
| `stop_incremental_snapshot` | Abandons the remaining tables, configured ones included. Request them again to start over |

The live stream continues in all three cases. Pause and resume are idempotent and return the
previous state. A request, a pause or a stop survives a restart once the next checkpoint is written,
at the latest by `stop()`; after a crash before that, repeat it.

### How do I control a running pipeline from another task?

`CdcRuntime::control_handle()` returns a cloneable `RuntimeControl` with the same operations:

```rust
# use rustcdc::{CdcRuntime, CancellationToken};
# async fn example(mut runtime: CdcRuntime, shutdown: CancellationToken) -> rustcdc::Result<()> {
let control = runtime.control_handle();

tokio::spawn(async move {
    // An admin endpoint, a signal handler, a scheduler.
    let _ = control.pause_incremental_snapshot().await;
});

runtime.run_to_completion(shutdown).await?;
# Ok(())
# }
```

The handle answers once the checkpoint holds the change, so `Ok` survives a crash. Commands run
**between** polls: a stalled loop, or a checkpoint store that is down, leaves them waiting. Wrap a call
in `tokio::time::timeout` when the caller has a deadline; repeating it is safe. Stopping the runtime or
reopening the source answers waiting commands with an error. `RuntimeControl::incremental_snapshot_state()` never waits and is at most
one poll old.

## Transaction boundaries

By default (`Split`) a batch can end inside a source transaction, which keeps latency and memory
low. Use `PreserveTransactions` when the sink must apply each transaction atomically:

```rust
use rustcdc::{RuntimeOptions, TransactionBoundaryPolicy};

let options = RuntimeOptions::new()
    .with_transaction_boundary(TransactionBoundaryPolicy::PreserveTransactions);
# let _ = options;
```

The runtime then withholds a transaction until its last event has arrived. Events without
transaction metadata, such as snapshot rows, are never withheld.

*Limit:* a transaction larger than `max_buffer_size` is delivered split, with a WARN naming its id.
Raise `max_buffer_size` above the largest transaction if the guarantee must always hold.

## Connector capabilities

`RuntimeSourceConfig::capabilities()` and `CdcRuntime::source_capabilities()` say what a source
supports:

```rust
use rustcdc::{ConnectorCapabilities, RuntimeSourceConfig};

let source = RuntimeSourceConfig::Disabled;
let caps: ConnectorCapabilities = source.capabilities();
assert!(!caps.snapshot);
assert!(!caps.handoff);
assert!(!caps.ddl_capture);
```

PostgreSQL, MySQL, MariaDB and SQL Server support `snapshot`, `handoff`, `ddl_capture` and
`schema_introspection`. `heartbeat` is true for all but SQL Server, whose polls each open a connection of their
own. Configuring `snapshot_tables` with a source that cannot snapshot is
rejected at construction.

## Table filter patterns

Every connector's `table_include_list` and `table_exclude_list`, and the sink router's
`table_matches`, share one **case-insensitive glob matcher** on `"schema.table"`, or on the bare
table name when the source reports no schema.

| Pattern | Matches |
|---|---|
| `*` | everything |
| `*.*` | any **qualified** `schema.table`, never a bare name |
| `public.*` | every table in `public` |
| `*.audit_log` | `audit_log` in any schema |
| `public.orders` | that table in that schema |
| `public.tmp_*` | every `public` table whose name starts with `tmp_` |
| `audit_?` | `audit_1`, not `audit_10` |

`*` and `?` do not cross the `.`. Blank entries are ignored. The include list wins over the exclude
list.

> **An unqualified pattern matches in every schema.** `table_include_list = ["users"]` captures
> `public.users` **and** `tenant_private.users`; `connect()` logs a WARN for each such entry.

The lists also filter schema-change events, by the real table name, although those events are
published as `<table>__ddl_events`. *Limit:* on a case-sensitive MySQL server, two tables that
differ only in case cannot be told apart.

## PostgreSQL source configuration

| Field | Type | Default | Purpose |
|---|---|---|---|
| `host` | `String` | required | Host name or IP |
| `port` | `u16` | 5432 | |
| `user` | `String` | required | Needs the `REPLICATION` attribute |
| `password` | `SecretString` | required | See [Secrets](#secrets) |
| `auth_mode` | `DatabaseAuthMode` | `Password` | `AwsIamToken` needs TLS. See [IAM authentication](#aws-iam-database-authentication-for-rds-and-aurora) |
| `database` | `String` | required | Database to capture |
| `replication_slot_name` | `String` | required | |
| `publication_name` | `String` | required | |
| `create_replication_slot_if_missing` | `bool` | `false` | Only for first-time provisioning, see below |
| `failover_slot` | `bool` | `false` | Require a failover-enabled slot (PostgreSQL 17+). [Check both endpoints](@/docs/operations.md#doctor-failover) before promotion |
| `table_include_list` | `Vec<String>` | `[]` | [Patterns](#table-filter-patterns) to capture. Empty means every published table |
| `table_exclude_list` | `Vec<String>` | `[]` | [Patterns](#table-filter-patterns) to leave out. Ignored when the include list is not empty |
| `transport` | `TransportConfig` | TLS | See [Transport security](#transport-security) |
| `conn_timeout_secs` | `u64` | 30 | 1–300 |
| `stream_poll_interval_ms` | `u64` | 50 | 1–60 000 |
| `max_events_per_poll` | `usize` | 1 000 | 1–100 000 |
| `slot_idle_advance_interval_ms` | `u64` | 30 000 | Confirm the server's WAL position after this long without events. `0` disables it, and an idle slot then retains WAL until the disk fills |
| `slot_state_sample_interval_ms` | `Option<u64>` | unset | Interval of the slot lag, `wal_status` and [publication coverage](@/docs/connectors/postgres.md#a-publication-that-covers-less) sample. Unset follows `slot_idle_advance_interval_ms`, or 15 s when that is `0`. Must be > 0 |
| `wal_transport` | `WalTransport` | `StreamingReplication` | See [below](#wal-transport) |
| `reselect_unavailable_columns` | `bool` | `false` | See [below](#reselect-unavailable-columns) |
| `capture_logical_messages` | `bool` | `false` | See [below](#capture-logical-messages) |
| `origin` | `PostgresOrigin` | `any` | See [below](#origin) |
| `stream_in_progress_transactions` | `bool` | `true` | Stream large transactions while they run (PostgreSQL 14+, `StreamingReplication` only). Rows are still released only at the commit |
| `stream_buffer_memory_bytes` | `u64` | 67 108 864 | Memory for streamed, uncommitted transactions; past it one spills to disk. Must be > 0 |
| `stream_spill_directory` | `Option<PathBuf>` | system temp dir | Where they spill. Checked writable when the stream opens |
| `transaction_buffer_bytes` | `u64` | 268 435 456 | Events of one transaction held until its COMMIT. Past it they are released early with `total_events: None`; under `SqlPeek` the stream fails instead. Must be > 0. See [Large transactions](@/docs/connectors/postgres.md#large-transactions) |

**Keep `create_replication_slot_if_missing` off in production.** A slot that disappears has lost
its WAL. Recreating it resumes at the current position and silently skips everything in between.
Create the slot yourself:

```sql
SELECT pg_create_logical_replication_slot('rustcdc_slot', 'pgoutput');
```

A [checkpoint older than the slot](@/docs/connectors/postgres.md#offset-lsn) is refused either way.

### `capture_logical_messages`

Captures `pg_logical_emit_message()` output, so an application can write a row and an event in one
transaction without an outbox table:

```sql
BEGIN;
INSERT INTO orders (id, total) VALUES (1, 42.50);
SELECT pg_logical_emit_message(true, 'outbox', '{"kind":"OrderPlaced","id":1}');
COMMIT;
```

```toml
[source]   # rustcdc server; in Rust, the PostgresSourceConfig field
capture_logical_messages = true
```

```json
{
  "op": "message",
  "table": "outbox__messages",
  "schema": null,
  "after": {
    "prefix": "outbox",
    "content": "{\"kind\":\"OrderPlaced\",\"id\":1}",
    "content_encoding": "utf8",
    "transactional": true,
    "lsn": "0/1A2B3C4"
  }
}
```

| Field | Meaning |
|---|---|
| `table` | `<prefix>__messages`. Routes and the include and exclude lists match this name |
| `schema` | Always `null` |
| `content_encoding` | `utf8`, or `base64` when the bytes are not valid UTF-8 |
| `transactional` | `false` for `pg_logical_emit_message(false, …)`, which **survives a rollback** |

### `origin`

`none` captures only changes written on this server and leaves out rows a logical-replication
subscriber applied, which prevents loops between two servers subscribed to each other. It needs
PostgreSQL 16 and is refused at startup on an earlier server. `any` captures every change.

```toml
[source]   # rustcdc server; in Rust, the PostgresSourceConfig field
origin = "none"
```

### `reselect_unavailable_columns`

PostgreSQL does not log an **unchanged** TOASTed value, so an `UPDATE` can arrive without it, named
in `unavailable_columns`. This option reads the value from the source and fills it in:

```toml
[source]   # rustcdc server; in Rust, the PostgresSourceConfig field
reselect_unavailable_columns = true
```

It costs one `SELECT` per affected event. *Limits:* the value is read at that moment, not at the
event's position:

- a later update of that column can attach the newer value to the older event;
- after a later delete the column stays unavailable, never `NULL`;
- it also stays unavailable while the server does not show the event's own transaction to new reads,
  as when its commit waits for a synchronous standby. An older value is never filled in;
- the `before` image is never filled.

### `wal_transport`

| Value | Use it when |
|---|---|
| `StreamingReplication` (default) | Always, if possible. Needs a role with `REPLICATION` (`rds_replication` on RDS) and a direct connection, not a transaction-pooling proxy |
| `SqlPeek` | Neither can be arranged. It produces the same events but is [several times slower](@/docs/reliability-testing.md#measured-performance), and logs a warning |

Both read the same slot, so you can switch between them. See
[WAL transport](@/docs/architecture.md#wal-transport).

Streaming supports SCRAM-SHA-256, MD5 (with a warning) and, over TLS only, cleartext passwords. A
server that offers only `SCRAM-SHA-256-PLUS` needs `SqlPeek`.

### Large transactions

With streaming on, a transaction past the server's `logical_decoding_work_mem` is held by the
connector, in memory and then on disk. Without it (option off, `SqlPeek`, or PostgreSQL 13), the
primary spills it to its own disk and delivers nothing until the commit. Check with:

```sql
SELECT slot_name, spill_txns, spill_bytes, stream_txns, stream_bytes
FROM   pg_stat_replication_slots;   -- PostgreSQL 14+
```

A prepared transaction is decoded at `COMMIT PREPARED`. Details:
[Large transactions](@/docs/connectors/postgres.md#large-transactions).

## Secrets

Connector passwords are `SecretString`: a value, a `SecretProvider` reference or a callback.
Deferred secrets are resolved when the connector validates or connects, and are redacted in `Debug`
and `Display`.

```rust
use rustcdc::{SecretProvider, SecretString};
use std::sync::Arc;

struct VaultProvider;

impl SecretProvider for VaultProvider {
  fn resolve_secret(&self, reference: &str) -> rustcdc::Result<String> {
    Ok(format!("vault://{reference}"))
  }
}

let inline_secret = SecretString::new("postgres");
let provider_secret = SecretString::from_provider(
  "vault",
  "database/postgres/password",
  Arc::new(VaultProvider),
);
let callback_secret = SecretString::from_callback("runtime-refresh", || {
  std::env::var("CDC_RS_ROTATED_PASSWORD")
    .map_err(|error| rustcdc::Error::ConfigError(error.to_string()))
});
```

### AWS IAM database authentication for RDS and Aurora

Supply the token through a callback that calls the AWS SDK, and set `auth_mode = AwsIamToken`,
which refuses a plaintext transport:

```rust,ignore
// The callback runs per connection, so each one gets a token minted moments earlier.
let password = SecretString::from_callback("rds-iam", || {
    Ok(generate_rds_auth_token(&host, port, &user)?)   // your AWS SDK call
});
```

| Connector | When the token is resolved |
|---|---|
| PostgreSQL | For every connection, replication reconnects included |
| MySQL, MariaDB | For every connection; this mode turns connection pooling off |
| SQL Server | No IAM mode. An Azure SQL Entra ID token goes in the password field and is resolved per connection |

An expired token shows only at the next connection.

## Transport security

| Constructor | Behaviour |
|---|---|
| `TransportConfig::tls()` | TLS with the system trust store. The default with the `tls` feature |
| `TransportConfig::tls_with_ca_cert_path(path)` | TLS with your CA bundle |
| `TransportConfig::mtls(…)` | TLS with a client certificate |
| `TransportConfig::tls_insecure_skip_verify()` | TLS without certificate and host name checks. Testing only |
| `TransportConfig::plaintext()` | Credentials and data in clear. Local testing only |

A server that refuses TLS fails the connection; there is no fallback to plaintext. The
PostgreSQL, MySQL and SQL Server configs have `with_tls_transport()` and `with_plaintext_transport()`.

```rust
use rustcdc::TransportConfig;

// Recommended: explicit CA bundle in production.
let transport =
    TransportConfig::tls_with_ca_cert_path(Some("/etc/ssl/certs/company-ca.pem".to_string()));

// Also valid: rely on system trust store.
let transport = TransportConfig::tls();

// Testing/air-gapped fallback only: disable certificate + hostname verification.
let transport = TransportConfig::tls_insecure_skip_verify();

// Plaintext: only for trusted private networks or local integration testing.
// Credentials and event data are transmitted unencrypted.
let transport = TransportConfig::plaintext();
```

## Transforms

### Feature-gated encryption transforms

The `encryption` feature adds `MaskRule::Encrypt` and `MaskRule::Decrypt`:

```rust
use rustcdc::{MaskHashConfig, MaskHashTransform, MaskRule, SecretString};
// `MaskHashConfig::mask_rules` is an `ahash::AHashMap`, re-exported by the crate's
// dependency — `std::collections::HashMap` will not coerce.
use ahash::AHashMap;

let mut encrypt_rules = AHashMap::new();
encrypt_rules.insert(
  "profile.phone".to_string(),
  MaskRule::Encrypt(SecretString::from_callback("field-key", || {
    std::env::var("CDC_RS_FIELD_KEY")
      .map_err(|error| rustcdc::Error::ConfigError(error.to_string()))
  })),
);

let encrypt_transform = MaskHashTransform::new(MaskHashConfig {
  mask_rules: encrypt_rules,
  // Applies to every field not named, so a table with a primary key needs a rule for its
  // key columns: a rule that would destroy the key is refused.
  default_rule: MaskRule::Null,
});

let mut decrypt_rules = AHashMap::new();
decrypt_rules.insert(
  "profile.phone".to_string(),
  MaskRule::Decrypt(SecretString::from_callback("field-key", || {
    std::env::var("CDC_RS_FIELD_KEY")
      .map_err(|error| rustcdc::Error::ConfigError(error.to_string()))
  })),
);

let decrypt_transform = MaskHashTransform::new(MaskHashConfig {
  mask_rules: decrypt_rules,
  default_rule: MaskRule::Null,
});
```

Encrypted fields are strings of the form `enc:v1:<nonce_b64>:<ciphertext_b64>`:

| Property | Value |
|---|---|
| Cipher | AES-256-GCM with a random 12-byte nonce |
| Key derivation | HKDF-SHA-256, 32 bytes, no salt, info `rustcdc-field-encryption` |
| Associated data | `rustcdc/v1\|<table>\|<path>`, where `<table>` is `schema.table` |

A ciphertext moved to another table or field does not decrypt; one swapped between two rows of the
same column does. Encryption is **non-deterministic**, so a replay produces different bytes. Where
a consumer compares or deduplicates on the field, use `HmacSha256`.

A mask rule that would destroy a key column (`Redact`, `Null`, `Truncate`, `Encrypt`) returns
`Error::ConfigError`.

### Field mapping transform

`FieldMappingTransform` copies, renames, sets and removes fields by dotted path:

```rust
use rustcdc::{FieldMappingConfig, FieldMappingTransform};
use serde_json::json;

# fn example() -> rustcdc::Result<()> {
let transform = FieldMappingTransform::new(FieldMappingConfig {
  copy: vec![("user.email".into(), "email".into())],
  rename: vec![("user.name".into(), "user.full_name".into())],
  set_literals: vec![("meta.pipeline".into(), json!("orders"))],
  remove: vec!["legacy_flag".into()],
  strict: true,
})?;
# Ok(())
# }
```

With `strict`, a missing source path in a complete row is an error; key-only `before` images, schema
changes and unavailable columns are not. Renaming a primary-key column to another top-level name
renames it in `Event::primary_key`. `TransformPipeline` refuses a stage that otherwise removes or
changes the key.

## Column type mapping

**Every scalar is a JSON string**, so no precision is lost to a JSON number. Read it with
`value.as_str()` and parse it by the column's type, which every row carries in
[`Event::shape`](@/docs/schema-evolution.md#every-row-carries-its-shape).

| Source type | JSON | Note |
|---|---|---|
| Integers | string | Of any width |
| `DECIMAL`, `NUMERIC`, `MONEY` | string | Exact |
| Floating point | string | The source's shortest exact form |
| Booleans | string | As the source sends them: PostgreSQL `"t"`/`"f"`, MySQL `TINYINT(1)` `"1"`/`"0"` |
| Text | string | |
| Binary | string | Encoded [per connector](#binary-column-encoding-per-connector) |
| JSON, JSONB | string | JSON text, not a nested object |
| `NULL` | `null` | The key is present |
| Value the source did not supply | *key absent* | Listed in `unavailable_columns`; see [partial payloads](@/docs/api.md#partial-payloads-read-this-before-writing-a-sink) |

> A missing key means "no information"; `null` means "the value is NULL". Do not treat them alike.

PostgreSQL sessions pin `DateStyle`, `IntervalStyle`, `TimeZone` (UTC), `bytea_output` and
`extra_float_digits`, so server and role settings do not change the text.

### Binary column encoding, per connector

| Connector | Form | The bytes `DE AD BE EF` |
|---|---|---|
| PostgreSQL | hex with a `\x` prefix | `"\\xdeadbeef"` |
| MySQL / MariaDB | lowercase hex, no prefix | `"deadbeef"` |
| SQL Server | what `FOR JSON PATH` produces for `varbinary` | |

The form never depends on the value, so use one decoder per source.

### MySQL and MariaDB temporal and enumerated types

| Column type | JSON | Note |
|---|---|---|
| `DATE` | `"2026-07-20"` | |
| `DATETIME` | `"2026-07-20T12:34:56"` | No zone. Fractional seconds only when the column declares them |
| `TIMESTAMP` | `"2026-07-20T12:34:56Z"` | UTC |
| `TIME` | `"26:03:04.500000"`, `"-838:59:59"` | A duration, not a clock time |
| `BIT(n)` | `"255"` | Unsigned decimal |
| `ENUM` | the label, `"happy"` | MySQL's invalid value (ordinal 0) is the empty string |
| `SET` | labels, `"read,write"` | |

## MySQL source configuration

| Field | Type | Default | Purpose |
|---|---|---|---|
| `host` | `String` | required | Host name or IP |
| `port` | `u16` | 3306 | |
| `user` | `String` | required | Needs `REPLICATION SLAVE`, `REPLICATION CLIENT`, `SELECT`, and `LOCK TABLES` for snapshots |
| `password` | `SecretString` | required | See [Secrets](#secrets) |
| `auth_mode` | `DatabaseAuthMode` | `Password` | `AwsIamToken` needs TLS |
| `database` | `String` | required | Database to capture |
| `server_id` | `u32` | `0`, which is rejected | Unique id among all replication clients. Two clients with one id disconnect each other |
| `server_flavor` | `ServerFlavor` | `Mysql` | `MariaDb` for MariaDB; `MariaDbSourceConfig` sets it. Rust only: a serialised configuration does not contain it |
| `gtid_mode_enabled` | `bool` | `false` | Resume by GTID set. Needs `gtid_mode = ON`; must be `false` for MariaDB |
| `binlog_format_check` | `bool` | `true` | Check `binlog_format = ROW` before streaming |
| `table_include_list` | `Vec<String>` | `[]` | [Patterns](#table-filter-patterns) to capture |
| `table_exclude_list` | `Vec<String>` | `[]` | [Patterns](#table-filter-patterns) to leave out |
| `transport` | `TransportConfig` | TLS | |
| `conn_timeout_secs` | `u64` | 30 | 1–300 |
| `stream_poll_interval_ms` | `u64` | 50 | 1–60 000 |
| `max_events_per_poll` | `usize` | 1 000 | 1–100 000 |
| `transaction_buffer_bytes` | `u64` | 268 435 456 | Events of one transaction held until its commit. Past it they are released early with `total_events: None`. Must be > 0. See [Large transactions](@/docs/connectors/mysql.md#large-transactions) |

### Required server configuration

`MysqlConnection::connect()` fails when one of these is wrong:

| Variable | Required | MySQL 8 default | Otherwise |
|---|---|---|---|
| `log_bin` | `ON` | `ON` | There is no binlog to read |
| `binlog_format` | `ROW` | `ROW` | Changed rows cannot be identified |
| `binlog_row_metadata` | **`FULL`** | **`MINIMAL`** | Events have no column names and no key |
| `binlog_row_image` | `FULL` | `FULL` | Updates silently miss columns |
| `binlog_row_value_options` | empty | empty | JSON columns arrive as diffs that cannot be applied |

```sql
SET GLOBAL binlog_row_metadata      = FULL;
SET GLOBAL binlog_row_image         = FULL;
SET GLOBAL binlog_row_value_options = '';
```

Persist them in `my.cnf`. Events logged before `binlog_row_metadata` was changed keep the old form.
**MariaDB** also needs `log_bin_compress = OFF`.

### Binlog transaction compression

`binlog_transaction_compression = ON` (MySQL 8.0.20+) works without configuration. All rows of a
compressed transaction share one `source.offset`, the end of its payload event.

### GTID positioning

With `gtid_mode_enabled`, the connector resumes by GTID set instead of file and position. Use it
when the source can fail over, because binlog coordinates are valid on one server only.

The checkpoint holds the full executed set, such as
`3E11FA47-71CA-11E1-9E33-C80AA9429562:1-500`. A seeded checkpoint must also be a set: a single
`uuid:501` makes the server replay transactions 1 to 500.

### Binlog retention and resume safety

If the server has purged transactions the checkpoint has not consumed, resuming stops with an
`Unrecoverable` error naming them. Set `binlog_expire_logs_seconds` longer than your longest
expected downtime.

## MariaDB source configuration

`MariaDbSourceConfig` wraps `MysqlSourceConfig` with the same options. Events report the source type
`mariadb`, and checkpoints use their own file name.

```rust
use rustcdc::{MariaDbSourceConfig, RuntimeSourceConfig};

// `MariaDbSourceConfig` is a newtype over `MysqlSourceConfig` that forces
// `server_flavor = MariaDb`, so it is built with the `with_*` builders rather than
// struct-literal syntax.
let source = MariaDbSourceConfig::default()
    .with_host("localhost")
    .with_port(3306)
    .with_user("cdc_user")
    .with_password("cdc_password") // prefer SecretString::from_callback in production
    .with_database("events");

let runtime_source = RuntimeSourceConfig::mariadb(source);
# let _ = runtime_source;
```

`gtid_mode_enabled` must stay `false`: MariaDB resumes by file and position, and its transaction ids
are not MySQL GTID sets. Verify binlog continuity before switching servers.

## SQL Server source configuration

| Field | Type | Default | Purpose |
|---|---|---|---|
| `host` | `String` | required | Host name or IP |
| `port` | `u16` | 1433 | |
| `user` | `String` | required | See [reader grants](@/docs/connectors/sqlserver.md) |
| `password` | `SecretString` | required | See [Secrets](#secrets) |
| `database` | `String` | required | CDC must be enabled on it |
| `instance_name` | `Option<String>` | `None` | Named instance |
| `cdc_enabled` | `bool` | `true` | Fail to connect when CDC is not enabled on the database |
| `table_include_list` | `Vec<String>` | `[]` | [Patterns](#table-filter-patterns) to capture |
| `table_exclude_list` | `Vec<String>` | `[]` | [Patterns](#table-filter-patterns) to leave out |
| `transport` | `TransportConfig` | TLS | |
| `conn_timeout_secs` | `u64` | 30 | 1–300 |
| `stream_poll_interval_ms` | `u64` | 5 000 | 1–60 000. Bounds the latency, see below |
| `max_events_per_poll` | `usize` | 10 000 | 1–100 000, per **capture instance** |

> **SQL Server CDC is polling-based, not event-driven.** p99 latency is about
> `stream_poll_interval_ms` plus the capture agent's own delay. For latency-sensitive workloads,
> lower the interval to 500–1 000 ms.

With *n* capture instances, one poll can buffer up to *n* × `max_events_per_poll` events. A very low
value costs extra round trips but loses nothing.

SQL Server rejects `TRUNCATE` on CDC-enabled tables.

### Adding a table to a running pipeline

Run `sys.sp_cdc_enable_table` at any time. The connector reads the new capture instance from its
first change and emits a `CREATE_TABLE` schema-change event at the next metadata refresh.

If an instance's cleanup removes changes the connector has not read, the stream stops with an
`Unrecoverable` error naming the instance. See [Troubleshooting](@/docs/troubleshooting.md).

## Snowflake source configuration

`SnowflakeSourceConfig` (feature `snowflake`) reads tables through the `CHANGES` clause; see
[the Snowflake page](@/docs/snowflake.md).

You supply the transport as an `Arc<dyn SnowflakeQueryExecutor>`, such as an HTTPS client or an
existing driver, and register the source instead of using a `RuntimeSourceConfig` variant:

```rust,ignore
// Needs a live Snowflake account and your own executor, so it cannot run as a doctest.
let mut runtime = CdcRuntime::new(config)?;   // RuntimeSourceConfig::Disabled
runtime.register_source(Box::new(SnowflakeSource::new(snowflake_config, executor)?));
```

| Field | Type | Default | Purpose |
|---|---|---|---|
| `database` | `String` | required | Database with the tables |
| `schema` | `String` | required | Schema with the tables |
| `tables` | `Vec<String>` | required | Table names within `schema`, at least one. Each needs `CHANGE_TRACKING = TRUE` |
| `primary_keys` | `HashMap<String, Vec<String>>` | `{}` | Key columns per table. Required for a snapshot, as `NUMBER` or text; without them events carry no key |
| `append_only` | `bool` | `false` | Cheaper, but updates and deletes are silently absent |
| `poll_interval_ms` | `u64` | 30 000 | Width of a window: how often changes are read. Must be > 0. See below |
| `max_events_per_poll` | `usize` | 10 000 | Logs a warning past this; it does not truncate |
| `snapshot_chunk_size` | `usize` | 10 000 | Rows per snapshot chunk |
| `table_include_list` | `Vec<String>` | `[]` | [Patterns](#table-filter-patterns) to capture. Other tables are not queried |
| `table_exclude_list` | `Vec<String>` | `[]` | [Patterns](#table-filter-patterns) to leave out |
| `source_name` | `String` | `"snowflake"` | `Event::source.source_name` |

**Identifiers are used as written.** Snowflake stores an unquoted name in upper case, so a table
created as `orders` is `"ORDERS"` here. The same applies to `primary_keys`.

**Enable change tracking first**, with a retention longer than the longest outage and the whole
snapshot:

```sql
ALTER TABLE analytics.public.orders SET CHANGE_TRACKING = TRUE;
ALTER TABLE analytics.public.orders SET DATA_RETENTION_TIME_IN_DAYS = 7;
```

A read that starts outside the retention fails as data loss; it never restarts from the current
time.

**`poll_interval_ms` sets cost and detail.** Every poll uses a billed warehouse. `CHANGES` reports
the net effect of an interval: a row updated three times yields one event, and a row inserted and
deleted yields none.

*Limits:* no transaction metadata, no source order within an interval, no truncate events and no
schema-change events.

## Checkpoint configuration

| Store | Use it for |
|---|---|
| `InMemoryCheckpoint` | Tests. Lost on restart |
| `FileCheckpoint` | One machine with a persistent disk |
| Your own `Checkpoint` implementation | High availability or central state |

### FileCheckpoint

```rust
use rustcdc::checkpoint::FileCheckpoint;

// Default: 0o600 (owner read/write only — enforced at load time).
let checkpoint = FileCheckpoint::new("/var/rustcdc/checkpoints");
// Stores checkpoint in JSON file; atomically updated via write-rename.
```

The file is `checkpoint_<source_type>.json` in that directory, for example
`checkpoint_postgres.json`. It is replaced atomically. A file that group or others can access (mode
wider than `0o600`) is rejected with a `CheckpointError`.

```json
{
  "checkpoint_format_version": 1,
  "source_type": "postgres",
  "committed_event_count": 12345,
  "offset": {
    "lsn": 281474976711680,
    "slot_name": "rustcdc_postgres_abc123"
  },
  "content_checksum": "9f2b...(SHA-256 over the four fields above)"
}
```

A missing or unknown `checkpoint_format_version`, or a wrong checksum, fails the load, because a
corrupt position would silently skip events. Checkpoints therefore **cannot be edited by hand**. To
seed one for disaster recovery, use the example tool or `FileCheckpoint::restore_from_record`:

```bash
cargo run --example seed_checkpoint --features postgres -- \
  --dir /var/rustcdc/checkpoints \
  --source-type postgres \
  --committed-event-count 0 \
  --offset '{"lsn": 281474976711680, "slot_name": "rustcdc_postgres_new"}'
```

### Custom durable checkpoint backend

Implement the `Checkpoint` trait. A shared store must reject stale writes atomically. Implement
`ensure_active` as a local, non-blocking check to stop polling and confirming after ownership is
lost; a request already in flight can still finish.

## Observability configuration

Nothing is exported by default. With the `metrics` feature, export through OpenTelemetry:

```rust,ignore
// Requires --features metrics. `RuntimeConfig::new(...)` stands in for your own
// source/checkpoint/schema-history arguments.
use rustcdc::{OTelConfig, OTelEventTracer, OTelMetricsCollector, RuntimeConfig, RuntimeObservability};
use std::sync::Arc;

let otel_config = OTelConfig::new(
    "http://otel-collector:4317",  // OTLP gRPC endpoint
    "rustcdc",                        // Service name
    env!("CARGO_PKG_VERSION"),        // Service version
    "production",                    // Environment
);

let metrics = Arc::new(OTelMetricsCollector::with_otlp_exporter(otel_config.clone())?);
let tracer = Arc::new(OTelEventTracer::with_otlp_exporter(otel_config)?);

let config = RuntimeConfig::new(...)
  .with_observability(
    RuntimeObservability::default()
      .with_metrics(metrics)
      .with_tracer(tracer)
  );
```

`runtime.admin_snapshot()`, `admin_snapshot_json()` and `admin_metrics_prometheus()` expose state,
counters and Prometheus text for your own endpoints.

### Runtime admin metrics (`CdcRuntime::admin_metrics_prometheus()`)

| Metric | Type | Description |
|---|---|---|
| `rustcdc_runtime_readiness` | Gauge | 1 when ready |
| `rustcdc_runtime_liveness` | Gauge | 1 when alive, 0 when stopped |
| `rustcdc_runtime_health` | Gauge | One series per `verdict`. **Alert on `{verdict="stalled"} == 1`** |
| `rustcdc_runtime_stall_cause` | Gauge | Present only while stalled. `cause` is `source_position_lost`, `unconfirmed_source_position`, `delivery_failing`, `poll_loop_not_turning` or `consumer_not_acknowledging` |
| `rustcdc_runtime_poll_age_ms` | Gauge | Time since the last poll returned |
| `rustcdc_runtime_delivery_age_ms` | Gauge | Time since the last delivery |
| `rustcdc_runtime_checkpoint_age_ms` | Gauge | Age of the last durable checkpoint |
| `rustcdc_runtime_replication_lag_ms` | Gauge | Estimated source lag |
| `rustcdc_runtime_buffer_depth` | Gauge | Events waiting for delivery |
| `rustcdc_runtime_in_flight_events` | Gauge | Events delivered but not committed |
| `rustcdc_runtime_events_polled_total` | Counter | Events delivered in batches |
| `rustcdc_runtime_events_committed_total` | Counter | Events acknowledged and checkpointed |
| `rustcdc_runtime_events_deduplicated_total` | Counter | Events suppressed as duplicates |
| `rustcdc_runtime_events_skipped_total` | Counter | Events dropped by `TransformErrorPolicy::Skip` or `ValidationErrorPolicy::Quarantine`. **Any increase is data loss** |
| `rustcdc_runtime_idempotency_evictions_total` | Counter | Fingerprints evicted. Steady growth means `IdempotencyOptions::capacity` is too small |
| `rustcdc_runtime_idempotency_unidentifiable_total` | Counter | Events passed without a duplicate check, as for tables without a key |
| `rustcdc_transform_rules_unmatched` | Gauge | One series per transform rule that never matched (`transform`, `kind`, `rule`). Alert on `> 0` after real traffic: an unmatched mask rule can mean a column in clear text |
| `rustcdc_streamed_transactions_open` | Gauge | Streamed transactions waiting for their commit |
| `rustcdc_streamed_transaction_bytes` | Gauge | Bytes they hold, by `store` (`memory`, `disk`) |
| `rustcdc_replication_slot_lag_bytes` | Gauge | WAL the PostgreSQL slot retains. **Page on sustained growth**: the primary's disk fills |
| `rustcdc_replication_slot_wal_status` | Gauge | One series per `status`: `reserved`, `extended`, `unreserved`, `lost`. Page on `unreserved` |
| `rustcdc_replication_slot_safe_wal_size_bytes` | Gauge | WAL left before the slot is lost; negative once `unreserved`, absent without `max_slot_wal_keep_size` |
| `rustcdc_replication_slot_spill_transactions_total` | Counter | Transactions the primary spilled to disk |
| `rustcdc_replication_slot_spill_bytes_total` | Counter | Bytes it spilled |
| `rustcdc_replication_slot_stream_transactions_total` | Counter | Transactions it streamed instead |
| `rustcdc_replication_slot_stream_bytes_total` | Counter | Bytes it streamed |
| `rustcdc_replication_slot_memory_exceeded_total` | Counter | Times decoding exceeded `logical_decoding_work_mem` (PostgreSQL 19+) |
| `rustcdc_runtime_source_capability` | Gauge | One series per `capability` |

### OpenTelemetry exported metrics (`OTelMetricsCollector`)

| Metric | Type | Description |
|---|---|---|
| `rustcdc.runtime.events_polled` | Counter | Events polled |
| `rustcdc.runtime.events_committed` | Counter | Events committed to the checkpoint |
| `rustcdc.runtime.errors` | Counter | Errors |
| `rustcdc.runtime.replication_lag_ms` | Gauge | Estimated lag |
| `rustcdc.runtime.replication_lag_events` | Gauge | Estimated events not yet consumed |
| `rustcdc.replication_slot_lag_bytes` | Gauge | WAL the PostgreSQL slot retains |
| `rustcdc.runtime.event_processing_duration_ms` | Histogram | Event processing time |
| `rustcdc.runtime.checkpoint_commit_duration_ms` | Histogram | Checkpoint commit time |

### Logging

The library logs through [`tracing`](https://docs.rs/tracing) and installs no subscriber. With
`tracing-subscriber`'s `EnvFilter`:

```bash
export RUST_LOG=rustcdc=info,rustcdc::source=debug
```

### Which values should I tune first?

Raise `max_buffer_size` and the source's `max_events_per_poll` for throughput; lower
`max_poll_wait_ms` and the source's `stream_poll_interval_ms` for latency.
[Performance](@/docs/performance.md) has measurements.
