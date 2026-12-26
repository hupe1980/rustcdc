+++
title = "API guide"
description = "The rustcdc Rust API by task: run CdcRuntime, read events and partial rows, acknowledge batches, snapshot tables, transform events and use schema registries."
weight = 30

[extra]
seo_title = "Rust CDC API guide"
+++

The rustcdc library API centres on four types: `RuntimeConfig` builds a runtime, `CdcRuntime`
runs it and hands out events, `RuntimeSourceConfig` selects the connector, and `EventBatch` with
its `AckMode` ties the checkpoint to what your sink has stored. For a first walkthrough see
[Embed rustcdc](@/docs/embedding.md); for every signature see
[docs.rs](https://docs.rs/rustcdc/latest/rustcdc/).

## How do I construct a runtime?

Pass `RuntimeConfig::new` a source, a checkpoint store and a schema-history store, then set options:

```rust
use rustcdc::{
  checkpoint::FileCheckpoint, schema_history::FileSchemaHistory,
  IdempotencyOptions, RuntimeConfig, RuntimeSourceConfig,
};

# async fn example() -> rustcdc::Result<()> {
let config = RuntimeConfig::new(
  RuntimeSourceConfig::Disabled,
  FileCheckpoint::new("/var/lib/rustcdc/checkpoints"),
  FileSchemaHistory::new("/var/lib/rustcdc/schema-history.json").await?,
)
.with_max_buffer_size(10_000)
.with_idempotency(IdempotencyOptions::new(100_000)?)
.with_max_poll_wait_ms(500);
# let _ = config;
# Ok(())
# }
```

`InMemoryCheckpoint` and `InMemorySchemaHistory` lose everything on restart; use them in tests only.

| Option | Default | Effect |
|---|---|---|
| `max_buffer_size` | 10 000 | Events in one batch, and events that may await acknowledgement |
| `max_event_bytes` | none | Serialized size of one batch. A single larger event is delivered alone |
| `max_poll_wait_ms` | 5 000 | Longest wait of one poll |
| `checkpoint_interval` | zero | Minimum time between durable checkpoint writes. Zero writes at every `commit_ack`; more replays more after a crash |
| `checkpoint_max_events` | 100 000 | Writes the checkpoint earlier once this many events are acknowledged |
| `health_stall_threshold_ms` | `max_poll_wait_ms × 6`, at least 30 s | When the health verdict becomes `Stalled`. At least 1 000 and above `max_poll_wait_ms` |
| `connection_retry` | 5 retries | See [retries](#which-errors-does-the-runtime-retry) |
| `transaction_boundary` | `Split` | See [transactions](#how-do-i-keep-a-source-transaction-in-one-batch) |
| idempotency | on | `with_idempotency_disabled()` turns duplicate suppression off |

`ValidationErrorPolicy::Quarantine` and `TransformErrorPolicy::Skip` drop an event and move the
checkpoint past it, so the runtime refuses to start with either unless a dead-letter handler is set.
Every option is in the [configuration reference](@/docs/config-reference.md).

## What is the runtime lifecycle?

Create, start, poll, acknowledge, stop:

```rust
use rustcdc::{CdcRuntime, Result, RuntimeConfig};

async fn run_once(config: RuntimeConfig) -> Result<()> {
  let mut runtime = CdcRuntime::new(config)?;
  runtime.start().await?;

  let batch = runtime.poll_event_batch().await?;
  // Apply the batch and flush the sink here.
  runtime.commit_ack(batch.ack_mode()).await?;

  runtime.stop().await?;
  Ok(())
}
```

| Ending a run | Behaviour |
|---|---|
| `stop()` | Fails while delivered events are unacknowledged |
| `drain_and_stop()` | Polls until the first empty batch, **commits**, stops, and returns the drained events. Apply them: they are not redelivered |
| `force_stop()` | Stops without committing and returns the unacknowledged events. They are redelivered on the next start. Logs a `WARN` |
| Process exit | Unacknowledged events are redelivered on the next start |

## How do I select a source?

`RuntimeSourceConfig` has one variant per connector: `Postgres`, `Mysql`, `MariaDb`, `SqlServer`,
and `Disabled` for tests and for [custom sources](#custom-sources). Snowflake is
[registered as a source](@/docs/snowflake.md). The library reads no environment variables for
source configuration.

`source_capabilities()` reports what the connector supports, and the runtime refuses settings the
connector cannot honour.

## What does an `Event` contain?

`Event` is the same envelope for every connector:

| Field | Content |
|---|---|
| `op` | `Insert`, `Update`, `Delete`, `Read` (snapshot row), `SchemaChange`, `Truncate`, or `Message` (PostgreSQL `pg_logical_emit_message`) |
| `schema`, `table` | The source table |
| `before`, `after` | Row images; see [partial payloads](#partial-payloads-read-this-before-writing-a-sink) |
| `primary_key` | Names of the key columns |
| `shape` | Column names, declared types and nullability; see [Schema evolution](@/docs/schema-evolution.md#every-row-carries-its-shape) |
| `source` | Source name, resumable `offset`, commit timestamp |
| `transaction`, `snapshot` | Metadata, where the source has it |

`Operation` is `#[non_exhaustive]`: match with a wildcard arm. A truncate has neither `before` nor
`after`, and SQL Server does not report truncates.

### Constructing events

`Event` and its metadata types are `#[non_exhaustive]`, so build them through constructors:

```rust
use rustcdc::{Event, Operation, SourceMetadata};
use serde_json::json;

# fn example() -> rustcdc::Result<()> {
let event = Event::builder("users", Operation::Insert)
    .source(SourceMetadata::new("postgres", "0/16B2E48", 1_700_000_000_000))
    .schema("public")
    .after(json!({ "id": "1", "email": "a@example.com" }))
    .primary_key(["id"])
    .ts(1_700_000_000_000)
    .build_validated()?;   // `build()` skips the envelope check
# let _ = event;
# Ok(())
# }
```

### Column values are text, on every connector and every path

**Every scalar column value is a JSON string, and SQL `NULL` is JSON `null`**, in snapshots and in
the stream:

```json
{"id": "42", "amount": "12345678901234.5678", "active": "t", "notes": null}
```

Text is lossless: a JSON number loses the low digits of `numeric(38,4)` and of a `bigint` above
2^53. The form is the source's own, so a PostgreSQL `boolean` is `"t"`. A `json` or `jsonb` column
is a string holding the document.

Parse a value with the declared type in `Event::shape`:

```rust
# use serde_json::Value;
fn as_i64(value: Option<&Value>) -> Option<i64> {
    value.and_then(Value::as_str).and_then(|text| text.parse().ok())
}
# let _ = as_i64(None);
```

### Partial payloads — read this before writing a sink

Some events do not carry a complete row. Writing one as if it were complete puts `NULL` into
columns that never changed. Use `Event::row_writes()` instead of reading `after`. It
returns the writes to make, in order:

```rust
use rustcdc::{Event, RowWrite};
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
        // Complete row: write every column.
        RowWrite::Replace { key, row } => sink.replace(key, &row),
        // Incomplete row: `UPDATE ... SET <columns> WHERE <key>`, never a full upsert.
        RowWrite::Merge { key, columns, .. } => sink.update_only(key, columns),
        RowWrite::Delete { key } => sink.delete(key),
        RowWrite::Truncate => sink.truncate(),
        // DDL, a message, or no usable primary key.
        RowWrite::None { reason } => log_unwritable(reason),
        _ => {}
    }
}
# Ok(())
# }
```

`RowWrite::is_partial()` is `true` for exactly `Merge`: branch on it if your sink cannot express a
partial update.

#### When does the key change?

An update that changes the primary key yields two writes: `Delete` with the old key, then `Replace`
with the new key and the complete row. Apply both in one transaction where the destination has them.

The key counts as changed only when `before` and `after` both hold every key column and one differs.

If a column is unavailable (see below) and `before` does not have it either, `row_writes()` returns
a `ValidationError` that names the column. Only the destination's row under the old key still has
the value, and that row must be deleted. Set `REPLICA IDENTITY FULL` on the table so that updates
carry every value. The error is
[about this record](https://docs.rs/rustcdc/latest/rustcdc/core/enum.Error.html#method.is_record_attributable),
so a dead-letter policy applies to it.

`codec::split_key_change` makes the same decision for a sink that sends encoded events.

#### When is the key missing?

`Event::primary_key_values()`, which also produces message keys, is all-or-nothing: if one key
column is missing from the row image it returns `None`, and `row_writes()` yields
`RowWrite::None { reason: NoRowWrite::MissingPrimaryKey }`. A truncated composite key would address
other rows.

`primary_key` names the table's primary key. On PostgreSQL:

| Replica identity | `primary_key` |
|---|---|
| `DEFAULT` | The primary key |
| `USING INDEX` | The columns of that index |
| `FULL` | The primary key, read from the catalogue when the stream starts |
| `NOTHING`, or no primary key | `None`, logged once per table |

*Limit:* a `FULL` table added to the publication while the stream runs reports no key until the
stream restarts. A warning names it.

#### `unavailable_columns: Vec<String>`

These columns exist but the source did not send their value for `after`. They are absent from
`after`, not `null`. The usual case is PostgreSQL's unchanged TOAST: an `UPDATE` that does not touch
a large out-of-line value (about 2 KB and up) leaves it out of the WAL.

Two cases fill the value in: under `REPLICA IDENTITY FULL` the connector takes it from the old row,
and during an incremental snapshot from
[the chunk's own read](@/docs/architecture.md#a-complete-chunk-row-suppressed-by-an-incomplete-event).
A sink must still handle `RowWrite::Merge`.

#### `before: BeforeImage`

| Variant | Meaning | When |
|---|---|---|
| `Unavailable` | The source sent no pre-image. It does not mean the row was absent | PostgreSQL `UPDATE` under `DEFAULT` identity when the key did not change |
| `KeyOnly { key }` | Key columns only | PostgreSQL `DEFAULT` identity: a key change, and every `DELETE` |
| `Full { row, unavailable_columns }` | The complete prior row | `REPLICA IDENTITY FULL`; always on MySQL, MariaDB and SQL Server |

`row()` returns whatever columns are there and suits resolving a key. `full_row()` returns only a
complete row and suits computing a diff. `Full::unavailable_columns` lists prior values the source
did not send, and is separate from the `after` list because a column can be in one and not the other.

All codecs carry `before`, `before_is_key_only` and `before_unavailable_columns`.

## How do delivery and acknowledgement work?

Delivery is at least once. `poll_event_batch()` returns a batch; apply it, make the writes durable,
then call `commit_ack(batch.ack_mode())`. The checkpoint never passes an event you have not
acknowledged.

- Polling again without acknowledging returns the same batch.
- An empty batch has `AckMode::NotRequired`, and acknowledging it does nothing.
- Each `AckToken` can be committed once. A second commit is refused.
- If the source refuses the position after the checkpoint is durable, `commit_ack` fails by default
  (`PostCommitSourceConfirmPolicy::FailFast`). With
  `RuntimeConfig::with_post_commit_source_confirm_policy(PostCommitSourceConfirmPolicy::Continue)`
  the pipeline goes on and the health verdict reports it.

### Let the runtime drive the loop

If your sink implements `SinkAdapter`, `run_to_completion` polls, sends, flushes and acknowledges in
the right order:

```rust
use rustcdc::{CdcRuntime, RuntimeConfig, sink::StdoutSink};
use rustcdc::CancellationToken;

# async fn example(config: RuntimeConfig, shutdown: CancellationToken) -> rustcdc::Result<()> {
let mut runtime = CdcRuntime::new(config)?;
runtime.register_sink(StdoutSink::new());
runtime.start().await?;

let delivered = runtime.run_to_completion(shutdown).await?;
println!("delivered {delivered} events");

runtime.stop().await?;   // closes the registered sink
# Ok(())
# }
```

It returns when the token is cancelled or on the first error. A failed batch is not acknowledged;
calling `run_to_completion` again redelivers it. Every batch is flushed, so raise
`max_buffer_size` for larger writes.

### Cancelling a poll costs a reconnect

Dropping the `poll_event_batch` future loses nothing, but the next poll closes the source and
reopens it from the durable checkpoint. A `select!` whose other arm keeps winning makes no progress.
Check a shutdown token between polls instead:

```rust,no_run
# use rustcdc::{CancellationToken, CdcRuntime};
# async fn example(runtime: &mut CdcRuntime, shutdown: CancellationToken) -> rustcdc::Result<()> {
while !shutdown.is_cancelled() {
    let batch = runtime.poll_event_batch().await?;
    // …apply and flush…
    runtime.commit_ack(batch.ack_mode()).await?;
}
# Ok(())
# }
```

Always await `commit_ack` to completion: cancelled, it leaves unknown whether the position was
written.

### Committing part of a batch

When the sink accepted only the first `written` events, narrow the token. The rest is redelivered by
the next poll with a new token:

```rust,ignore
// Fragment: `token` and `written` come from your delivery loop.
let accepted = token.accept_prefix(written)?;
runtime.commit_ack(accepted).await?;
```

### Checkpoints that commit with the sink

A `Checkpoint` that writes the position in the sink's own transaction returns `true` from
`awaits_external_commit` until that transaction commits. The runtime then does not confirm the
position to the source. Call `CdcRuntime::confirm_external_commit` after the commit succeeded, and
never after an abort. A store that wraps another must forward `awaits_external_commit` and
`external_commit_succeeded`.

### The checkpoint records a boundary, not the last event's position

`source.offset` identifies the change; the checkpoint stores where a restart continues. The two
differ in the middle of a transaction, because PostgreSQL, MySQL and MariaDB re-send whole
transactions.

| Last acknowledged event | A restart |
|---|---|
| The transaction's last | Continues after its commit |
| An earlier one | Reads the transaction again and drops the events already delivered |

`StreamHandle::resume_offset_for` supplies the position, and `StreamHandle::resume_within` the count
of delivered events, stored in `PostgresOffset` or `MysqlOffset`. SQL Server positions name the last
change delivered, inside a transaction too. A handle that wraps another stream must forward both
methods.

*Limit:* the PostgreSQL and MySQL handles remember the last 100 000 unconfirmed transactions. Beyond
that, an event falls back to its own position.

### Idempotency guard safety

The runtime suppresses redelivered events within one process. It suppresses only events it can
identify: those with transaction metadata, with a resolvable primary key, truncates and schema
changes. Two identical rows of a keyless table are both delivered. `EventIdempotencyGuard` offers the
same check for your own loop:

```rust
use rustcdc::{EventIdempotencyGuard, Result};

async fn process_batch(guard: &mut EventIdempotencyGuard, events: &[rustcdc::Event]) -> Result<usize> {
  let mut applied = 0;
  for event in events {
    if guard.should_process(event)? {
      // Apply the event to the sink here.
      applied += 1;
    }
  }
  Ok(applied)
}
```

| Counter | Growth means |
|---|---|
| `eviction_count()` | The window is smaller than the replay distance, so older duplicates pass. Raise `IdempotencyOptions::capacity` |
| `unidentifiable_passthrough_count()` | Events passed without a check. Expected for keyless tables |

### What replays after a restart?

Every event after the last durable checkpoint, whether or not it was delivered. The guard is in
memory and does not survive a restart. An upsert by primary key absorbs the replay; an append-only
sink must deduplicate itself. `fingerprint_event_stable` gives the same fingerprint in every process:

```rust
use rustcdc::fingerprint_event_stable;
# use rustcdc::{Event, Result};
# async fn sink_has_seen(_fp: &str) -> Result<bool> { Ok(false) }
# async fn sink_write(_event: &Event, _fp: &str) -> Result<()> { Ok(()) }
# async fn example(event: &Event) -> Result<()> {
let fingerprint = fingerprint_event_stable(event)?;
if !sink_has_seen(&fingerprint).await? {
    // Store the row and its fingerprint in one transaction.
    sink_write(event, &fingerprint).await?;
}
# Ok(())
# }
```

## Consuming batches as a stream

`event_batches()` yields non-empty batches, and `event_batches_cancellable(token)` ends when the token
is cancelled. Both borrow the runtime while the stream lives, so `commit_ack` cannot be called inside
the loop. Use `poll_event_batch()` when you need to acknowledge.

```rust
use rustcdc::CancellationToken;
use futures_util::StreamExt;
# use rustcdc::{CdcRuntime, Result};
# async fn example(runtime: &mut CdcRuntime, cancel: CancellationToken) -> Result<()> {
let mut batches = std::pin::pin!(runtime.event_batches_cancellable(cancel));
while let Some(batch) = batches.next().await {
  println!("{} events", batch?.events().len());
}
# Ok(())
# }
```

## How do I snapshot tables while streaming?

Set `RuntimeConfig::with_incremental_snapshot`. It reads each table in primary-key order, chunk by
chunk, while the change stream keeps running. While the pipeline runs:

| Call | Effect |
|---|---|
| `request_incremental_snapshot(tables)` | Adds tables without a restart. Needs no signal table in the source |
| `request_incremental_snapshot_filtered(request)` | The same for a `SnapshotRequest` with a row filter |
| `pause_incremental_snapshot()`, `resume_…` | Survives a restart |
| `stop_incremental_snapshot()` | Discards the cursors; capture continues |
| `control_handle()` | A `RuntimeControl` with these calls for another task |

`incremental_snapshot_state()` reports progress, and `is_complete()` on it tells finished from paused
or stopped. Do not use `SnapshotMetadata::is_last_chunk`: only the blocking snapshot sets it.

```rust
# use rustcdc::CdcRuntime;
# fn example(runtime: &CdcRuntime) {
if let Some(state) = runtime.incremental_snapshot_state() {
    println!(
        "snapshot {}: {} rows, {} table(s) remaining{}",
        state.snapshot_id,
        state.rows_emitted(),
        state.tables_remaining(),
        if state.paused { " (paused)" } else { "" },
    );
}
# }
```

- **Ordering.** A chunk row whose key changed while the chunk was read is suppressed, so the newer
  value wins. Later changes to the row arrive after it.
- **Restart.** The cursor is stored with the stream position. A restart repeats at most one chunk
  (`chunk_size`, 5 000 rows by default) and keeps the row filter it started with.
- **A changed primary key** fails the restart with an error that names the remedy.

See [on-demand snapshots](@/docs/config-reference.md#on-demand-snapshots) for the settings. Without
the runtime, `PostgresConnection`, `MysqlConnection` and `SqlServerConnection` offer
`start_incremental_snapshot(config, resume_from)`.

## How do I keep a source transaction in one batch?

Set `TransactionBoundaryPolicy::PreserveTransactions`. By default (`Split`) a batch may end inside a
transaction, so a sink can briefly hold a state the source never had.

```rust
use rustcdc::{RuntimeOptions, TransactionBoundaryPolicy};

let options = RuntimeOptions::new()
    .with_transaction_boundary(TransactionBoundaryPolicy::PreserveTransactions);
# let _ = options;
```

The runtime then holds back a transaction until it has seen its end, which adds latency. Events
without transaction metadata, such as snapshot rows, are never held back.

*Limit:* a transaction larger than `max_buffer_size` is delivered split, with a warning that names
it. Set `max_buffer_size` above your largest transaction.

## Custom sources

Implement `Source`, pass it to `CdcRuntime::register_source` before `start()`, and configure
`RuntimeSourceConfig::Disabled`. The runtime supplies checkpoints, retries, transforms, health and
metrics. [Writing a source](@/docs/source-sdk.md) has the required methods, the offset rules and a
complete example.

*Limit:* the position of a custom source is not saved while it is quiet, because the checkpoint store
cannot compare positions it does not know. Emit an event from time to time if the source discards old
log.

### Incremental snapshot for a custom source

Implement `IncrementalSnapshotBackend` and return an `IncrementalSnapshotDriver` from your source's
`start_stream`. `RuntimeConfig::with_incremental_snapshot` is refused for a registered source. Five
methods are required:

```rust
use rustcdc::source::{
    ChunkRow, IncrementalSnapshotBackend, IncrementalSnapshotState, SnapshotTable,
};
use rustcdc::{Event, Offset, Result};
use async_trait::async_trait;

# struct MyBackend;
#[async_trait]
impl IncrementalSnapshotBackend for MyBackend {
    /// A totally ordered log position.
    type Position = u64;

    async fn describe_table(&mut self, table_ref: &str) -> Result<Option<SnapshotTable>> {
        # unimplemented!()
        // `None` means there is no such table. A failed query must be an error.
    }

    async fn current_position(&mut self) -> Result<u64> {
        # unimplemented!()
        // The log's current head. Called at least twice per chunk.
    }

    async fn fetch_chunk(
        &mut self,
        table: &SnapshotTable,
        cursor: Option<&[serde_json::Value]>,
        limit: usize,
    ) -> Result<Vec<ChunkRow>> {
        # unimplemented!()
        // Rows after `cursor`, ordered by primary key.
    }

    fn position_of_event(&self, event: &Event) -> Option<u64> {
        # unimplemented!()
        // The log position of a live event.
    }

    fn offset_with_snapshot_state(
        &self,
        inner: &dyn Offset,
        state: IncrementalSnapshotState,
    ) -> Option<Box<dyn Offset>> {
        # unimplemented!()
        // Your offset with the snapshot state in it, so both are checkpointed together.
    }
}
```

| Optional method | Default |
|---|---|
| `describe_shape` | Chunk rows carry no `shape` |
| `chunk_position` | `current_position`. Override it to open a read view and return its log position; `fetch_chunk` then reads in that view |
| `render_position` | How a position appears in a chunk row's offset |
| `event_in_bracket` | Compares positions; see below |

#### Classifying an event against the bracket

`event_in_bracket` decides whether a change happened `Before`, `Inside` or `After` a chunk's read. The
default compares positions. That is wrong when a transaction's log position becomes visible before its
rows do: the chunk then misses the change, and its old row overwrites the new one.

| Connector | Test |
|---|---|
| PostgreSQL | The snapshot's `xmin`, `xmax` and in-progress transactions |
| MySQL with `gtid_mode = ON` | Difference of the executed GTID sets |
| MySQL without GTIDs | Default. *Limit:* a commit in flight during the chunk's read can be classified wrongly |
| MariaDB | Default. The chunk is read in a view whose log position is the low watermark, see `chunk_position` |
| SQL Server | Default. Changes reach the change tables after they are visible |

Take both bounds from the same kind of position.

### Health verdict

`admin_snapshot().health` answers whether the connector makes progress. `RuntimeState::Running` covers
both a quiet database and a hung socket.

```rust
use rustcdc::HealthVerdict;
# use rustcdc::CdcRuntime;
# fn example(runtime: &CdcRuntime) {
match &runtime.admin_snapshot().health {
    HealthVerdict::Healthy | HealthVerdict::Idle => { /* working, or a quiet source */ }
    // Route on `cause`; `reason` is text for people.
    HealthVerdict::Stalled { cause, reason } => eprintln!("cdc stalled ({cause}): {reason}"),
    HealthVerdict::NotRunning => { /* not started, or stopped */ }
    _ => {}
}
# }
```

| `StallCause`, in the order checked | Condition | Who acts |
|---|---|---|
| `SourcePositionLost` | The server invalidated the replication slot | Source: recreate the slot and snapshot again |
| `UnconfirmedSourcePosition` | The checkpoint is durable but the source has not accepted the position | Source: it keeps retaining log |
| `DeliveryFailing` | Reported delivery failures outlast the stall threshold | Destination |
| `PollLoopNotTurning` | No poll returned within the stall threshold | This process, or its source connection |
| `ConsumerNotAcknowledging` | Delivered events stay unacknowledged | Your `commit_ack` loop |

- `is_alertable()` is `true` for exactly `Stalled`.
- `StallCause::owner()` names the side that has to act, and `restart_helps()` is `true` only for
  `PollLoopNotTurning`.
- Call `record_delivery_failure(&error)` on each failed attempt. Otherwise a batch you keep retrying
  is reported as one of the last two causes. The next `commit_ack` clears it.
- `reason` contains live measurements. Compare two verdicts with
  [`change_key()`](https://docs.rs/rustcdc/latest/rustcdc/core/enum.HealthVerdict.html#method.change_key),
  not `==`.

`admin_snapshot_json()` and `admin_metrics_prometheus()` render the same data for your endpoints. See
[alerting rules](@/docs/embedded-operations.md#health-verdict-idle-vs-stalled).

## Which errors does the runtime retry?

A running stream retries recoverable source errors: `TimeoutError`, an unclassified `SourceError`, and
the kinds marked below. While it *reopens* the source it retries everything except a non-recoverable
kind and `Unrecoverable`, configuration errors included, because a secret may resolve on the next
attempt. Checkpoint-store errors are never retried.

| `SourceErrorKind` | Retried |
|---|---|
| `NetworkTransient`, `QuotaExceeded`, `Unknown` | Yes |
| `AuthFailed`, `SchemaMismatch`, `SlotNotFound`, `SlotInvalidated` | No: an operator has to act |

```rust
use rustcdc::{ConnectionRetryPolicy, RuntimeOptions};

let options = RuntimeOptions::new().with_connection_retry(ConnectionRetryPolicy {
    max_retries: Some(5),       // None = retry indefinitely
    initial_delay_ms: 300,
    max_delay_ms: 10_000,
});
# let _ = options;
```

These are the defaults, with exponential backoff. The policy covers an initial snapshot too. When the
budget runs out while reopening, the poll returns `Error::Unrecoverable`; otherwise it returns the
source error, and polling again starts a new budget.

Match on `source_kind()`, not on the text. PostgreSQL errors are classified by SQLSTATE: `28…` is
`AuthFailed`, `42704` `SlotNotFound`, `53…` `QuotaExceeded`.

`Error::kind()` gives the coarse decision for your own loop:

| `ErrorKind` | What to do |
|---|---|
| `Transient` | Retry with backoff |
| `Backpressure` | `enqueue_event` found the buffer full: poll and acknowledge a batch, then enqueue again. Not a failure |
| `Configuration` | Fix the configuration |
| `Terminal` | Stop; a retry gives the same result |

`Error::is_record_attributable()` tells whether one event caused the error, so that a dead-letter
queue can take it.

### What should I log?

Log `error.report()`. `Display` shows only the outermost context:

```rust
use rustcdc::{Error, ErrorKind};

let error = Error::CheckpointError("disk full".into())
    .context("saving the commit barrier")
    .context("acknowledging batch 7");

assert_eq!(error.to_string(), "acknowledging batch 7");
assert_eq!(
    error.report().to_string(),
    "acknowledging batch 7: saving the commit barrier: checkpoint error: disk full",
);

// Context never changes the kind.
let transient = Error::SourceError("connection reset".into()).context("reading the binlog");
assert_eq!(transient.kind(), ErrorKind::Transient);
```

`Error::chain()` iterates the layers, `Error::root_cause()` returns the innermost, and
`render_error_chain` renders the causes of an error from another crate.

## Configuring the built-in transforms

Register a stage with `CdcRuntime::add_transform`. Stages run in the order they were added.

| Transform | Does |
|---|---|
| `FilterProjectionTransform` | Drops events, keeps or removes columns |
| `MaskHashTransform` | Redacts, hashes, truncates or encrypts fields |
| `FieldMappingTransform` | Copies, renames, sets and removes fields |
| `RouteTransform` | Rewrites the destination by table |
| `OutboxTransform` | Turns transactional-outbox rows into domain events |
| `UnwrapTransform` | Flattens nested fields to top-level columns. Place masking before it: paths change |
| `WasmTransform` | Runs a [WebAssembly module](@/docs/wasm-transform-sdk.md) |

### Content-based filtering

```rust
use rustcdc::transform::{
  FilterField, FilterOperator, FilterProjectionConfig, FilterProjectionTransform, FilterRule,
};

# fn example() -> rustcdc::Result<()> {
let transform = FilterProjectionTransform::new(FilterProjectionConfig {
    filters: vec![
        FilterRule::new(FilterField::AfterField("status".into()), FilterOperator::Eq, "active"),
        FilterRule::new(FilterField::AfterField("amount".into()), FilterOperator::Gt, "100"),
    ],
    include_columns: Some(vec!["id".into(), "email".into()]),
    ..FilterProjectionConfig::default()
})?;
# let _ = transform;
# Ok(())
# }
```

- Fields: `Op`, `Table`, `AfterField(path)`, `BeforeField(path)`, with a dotted path into the row.
- Operators: `Eq`, `Ne`, `Contains`, `Regex`, `Lt`, `LtEq`, `Gt`, `GtEq`. The last four compare exact
  decimals, without exponents; a value that is not a number does not match.
- `filter_mode` is `All` by default, or `Any`.
- `include_columns` and `exclude_columns` are mutually exclusive.
- Truncates bypass the filters unless `pass_through_truncate` is `false`.
- `new` refuses an invalid pattern or an empty value.

### Sensitive-data masking (`MaskHashTransform`)

```rust
use rustcdc::{MaskHashConfig, MaskHashTransform, MaskRule};

# fn main() -> rustcdc::Result<()> {
let mut config = MaskHashConfig::default();
config.mask_rules.insert("email".into(), MaskRule::UnsaltedSha256);
config.mask_rules.insert("ssn".into(),   MaskRule::Null);

// Needs the "encryption" feature.
#[cfg(feature = "encryption")]
config.mask_rules.insert("credit_card".into(), MaskRule::Encrypt("my-secret".into()));

let transform = MaskHashTransform::new(config)?;
# let _ = transform;
# Ok(()) }
```

| `MaskRule` | Result | On a key column |
|---|---|---|
| `HmacSha256(secret)` | Keyed hash; the pseudonymisation to use | Allowed |
| `UnsaltedSha256` | Plain hash. **Reversible by lookup** for values that can be enumerated | Allowed |
| `Encrypt(secret)`, `Decrypt(secret)` | AES-256-GCM bound to table and path. No key id, so a new secret means re-encrypting | `Encrypt` refused |
| `Redact(text)`, `Null`, `Truncate(n)` | Fixed text, `null`, the first `n` characters | Refused |
| `Passthrough` | Unchanged; the default for fields without a rule | Allowed |

`HmacSha256`, `Encrypt` and `Decrypt` need the `encryption` feature.

Rules match an exact dotted path. A rule on an object or array masks all of it, and `field.*` matches
each element. **A path that matches nothing leaves the field in clear text without an error**: alert
on [unmatched rules](#unmatched-rules), or use `MaskHashConfig::hash_all()` to hash every field
without a rule.

### Unmatched rules

A mask, filter or route rule that never matched is reported, because nothing else would show it:

```text
rustcdc_transform_rules_unmatched{transform="mask_hash",kind="mask",rule="user.ssn"} 1
```

| `kind` | A rule that never matches means |
|---|---|
| `mask` | A column is shipping in clear text |
| `filter` | Rows meant to be excluded are delivered |
| `route` | Events go to the default destination |

The series exists only for unmatched rules, so `> 0` is the alert. Every rule is unmatched before the
first event: evaluate it after real traffic. `Transform::unmatched_rules()` and
`RuntimeAdminSnapshot::unmatched_transform_rules` hold the same list.

## Writing a transform: `Transform` and `AsyncTransform`

Implement `Transform` for work on the event in memory. Implement `AsyncTransform` for a stage that
awaits, and register it with `add_async_transform`.

```rust
use rustcdc::{Event, Result, Transform};

#[derive(Debug)]
struct TagRows;

impl Transform for TagRows {
    fn apply(&self, event: &mut Event) -> Result<bool> {
        if let Some(serde_json::Value::Object(after)) = &mut event.after {
            after.insert("_pipeline".into(), serde_json::json!("orders"));
        }
        Ok(true) // false drops the event
    }

    fn name(&self) -> &str {
        "tag_rows"
    }
}
```

Override `apply_batch` when a stage can do one lookup for a whole batch.

A transform owes three things:

- **Keep the key columns.** A stage that leaves `primary_key` naming a column the row no longer has is
  refused. Setting `primary_key` to `None` is allowed and makes the event keyless.
- **Keep `unavailable_columns` true.** Rename an entry with its column, and remove it when the column
  is dropped or given a value.
- **Clear `shape` when you change what a value means.** The pipeline narrows or removes it when
  columns change, but cannot see a rewritten value.

## Which schema registries are supported?

Confluent Schema Registry, Apicurio Registry v3 and AWS Glue, each behind a feature:

| Backend | Feature | Wire format | Schema identity |
|---|---|---|---|
| Confluent Schema Registry | `schemreg` | 5-byte header (`0x00` + 4-byte id) | integer |
| Apicurio Registry v3 | `apicurio` | 5-byte header | integer |
| AWS Glue Schema Registry | `glue` | 18-byte header (`0x03` + compression + UUID) | version UUID |

Confluent and Apicurio share the encoders `ConfluentAvroEncoder`, `ConfluentJsonSchemaEncoder` and
`ConfluentProtobufEncoder`. Glue has its own Avro pair. `detect_wire_format` tells the framings apart.
In Avro and Protobuf the row images are UTF-8 JSON in a bytes field, so the
schema does not depend on the table.

### Confluent

```rust,ignore
// Needs a running registry.
use rustcdc::codec::{ConfluentAvroEncoder, SchemaRegistryConfig};
use std::sync::Arc;

let config = SchemaRegistryConfig::new("http://localhost:8081", "cdc-events");
let registry = Arc::new(config.build()?);
let encoder = ConfluentAvroEncoder::new(registry.as_ref(), &config).await?;
```

`url` is the root that serves `/subjects`. `SchemaRegistryConfig::from_env(topic)` reads
`SCHEMA_REGISTRY_URL`, `SCHEMA_REGISTRY_BEARER_TOKEN`, `SCHEMA_REGISTRY_USERNAME` and
`SCHEMA_REGISTRY_PASSWORD`.

### Registry credentials

`with_auth` takes HTTP Basic, a fixed bearer token, or a token that renews:

```rust
use rustcdc::SecretString;
use rustcdc::codec::{
    RegistryToken, RegistryTokenSource, SchemaRegistryAuth, SchemaRegistryConfig,
};
use std::time::Duration;

let renewing = SchemaRegistryAuth::Renewing(
    RegistryTokenSource::new(|| async {
        // Ask your identity provider, and log a failure's cause here.
        Ok(RegistryToken::new(SecretString::new("eyJ…"), Duration::from_secs(300)))
    })
    // Confluent Cloud only:
    .logical_cluster("lsrc-123")
    .identity_pool("pool-abc"),
);

let config = SchemaRegistryConfig::new("https://registry.example.com", "cdc-events")
    .with_ca_certificate_pem(std::fs::read("ca.pem").unwrap_or_default())
    .with_auth(renewing);
# let _ = config;
```

`Renewing` requires `https://`. The callback runs before the first request and again 30 seconds before
a token expires, or halfway through a shorter lifetime. A failed renewal keeps the current token until
it expires. After that, a transient callback error stays transient and any other becomes
`SourceErrorKind::AuthFailed`.

### Apicurio (native v3)

```rust,ignore
// Needs a running registry.
use rustcdc::codec::{ApicurioRegistryConfig, ConfluentAvroEncoder};
use std::sync::Arc;

let apicurio = ApicurioRegistryConfig::new("http://localhost:8080", "cdc-events");
let registry = Arc::new(apicurio.build()?);
let encoder =
    ConfluentAvroEncoder::new(registry.as_ref(), &apicurio.as_schema_registry_config()).await?;
```

- `url` is the server root; the client appends `/apis/registry/v3`. For the Confluent-compatible
  endpoint use `SchemaRegistryConfig` with `http://apicurio:8080/apis/ccompat/v7`.
- Records carry a `contentId`. Set `.with_id_kind(ApicurioIdKind::GlobalId)` for consumers that read
  global ids: a mismatch resolves a different schema instead of failing.
- Use `as_schema_registry_config()` only for the encoder, never to build the client.

### AWS Glue

```rust,ignore
// Needs AWS credentials and a Glue registry.
use rustcdc::codec::{GlueAvroConfig, GlueAvroDecoder, GlueAvroEncoder};
use rustcdc::codec::glue::{AwsGlueSchemaRegistry, CachedGlueSchemaRegistry, GlueCompression};
use std::sync::Arc;

let registry = Arc::new(CachedGlueSchemaRegistry::new(
    AwsGlueSchemaRegistry::builder().registry_name("cdc").build().await?,
));

let config = GlueAvroConfig::new("cdc-events").with_compression(GlueCompression::Zlib);
let encoder = GlueAvroEncoder::new(Arc::clone(&registry), config).await?;

let value = encoder.encode_event(&event)?;
let key = encoder.encode_event_key(&event)?;   // None for a keyless event

let decoded = GlueAvroDecoder::new(registry)?.decode(&value.bytes).await?;
```

Glue identifies a schema by name; the key schema defaults to `{schema_name}-key`.

> **Glue is the one backend with no live-service evidence.** It cannot be self-hosted, so the codec is
> tested against an in-memory fake and the AWS transport is not tested.

### Protobuf

The Confluent framing adds a message-index path after the schema id, which rustcdc derives from the
compiled descriptor. Building rustcdc does not need `protoc`.

```rust,ignore
// Needs a running registry.
use rustcdc::codec::{ConfluentProtobufEncoder, SchemaRegistryConfig};
use std::sync::Arc;

let config = SchemaRegistryConfig::new("http://localhost:8081", "cdc-events");
let encoder = ConfluentProtobufEncoder::new(Arc::new(config.build()?), &config).await?;
let framed = encoder.encode(&event).await?;
let key = encoder.encode_event_key(&event).await?;
```

### What does `auto_register = false` do?

The encoder looks schema ids up instead of registering schemas, and its constructor fails unless each
subject holds exactly the schema it will write. That check matters most for Avro: it carries no field
names, so bytes read under another schema give wrong values, not an error.

### Preflight

`preflight_schema_registry` finds a registry problem at startup rather than on the first event. It
checks that the registry answers and that the subjects hold, or are compatible with, rustcdc's schema:

```rust,ignore
// Needs a running registry.
use rustcdc::codec::{preflight_schema_registry, SchemaRegistryConfig, SchemaType};

let config = SchemaRegistryConfig::new("http://localhost:8081", "cdc-events");
let registry = config.build()?;
preflight_schema_registry(&registry, &config, SchemaType::Avro).await?;
```

Pass the `SchemaType` your codec writes: the subject names differ per format. For Apicurio call
`ApicurioRegistryConfig::preflight(&registry, schema_type)`.

### Retries and error classification

Registry calls retry transport failures, HTTP 429 and HTTP 5xx with jittered backoff and honour
`Retry-After`. Change this with `SchemaRegistryConfig::with_retry_policy`, or pass
`RetryPolicy::none()` when you retry yourself.

| Condition | `ErrorKind` |
|---|---|
| Transport failure, HTTP 429, HTTP 5xx | `Transient` |
| Subject, version or schema not found | `Terminal` |
| Authentication failure | `Terminal` |
| Malformed framing, undecodable payload | `Terminal` |

### Holding several codecs behind one type

`BoxedAsyncCodec` holds any format. Synchronous codecs implement `AsyncCodec` too:

```rust,ignore
// Needs a running registry.
use rustcdc::codec::{AsyncCodec, BoxedAsyncCodec, JsonCodec};

let codecs: Vec<BoxedAsyncCodec> = vec![
    ConfluentProtobufEncoder::new(registry.clone(), &config).await?.boxed_async(),
    ConfluentJsonSchemaEncoder::new(registry.clone(), &config).await?.boxed_async(),
    JsonCodec::default().boxed_async(),
];

for codec in &codecs {
    let out = codec.encode_async(&event).await?;
}
```

`EventEncoder::encode_key` returns `Result<Option<Vec<u8>>>`:

| Outcome | What a keyed sink should do |
|---|---|
| `Ok(Some(bytes))` | Publish with the key |
| `Ok(None)` | Publish without a key: the event has none |
| `Err(..)` | Do not publish. Retry or dead-letter; an unkeyed record would lose its row's ordering |

### Cache warming

A decoder fetches each schema id once. `warm_schema_cache` fetches known ids before traffic starts:

```rust,ignore
// Needs a running registry.
use rustcdc::codec::{SchemaId, warm_schema_cache};

warm_schema_cache(&registry, [SchemaId::new(1), SchemaId::new(2)]).await?;
```

## What does each connector support?

| Capability | PostgreSQL | MySQL | MariaDB | SQL Server |
|---|:---:|:---:|:---:|:---:|
| Resumable snapshot | Yes | Yes | Yes | Yes |
| Change streaming | Yes | Yes | Yes | Yes |
| Resume by GTID set | — | Yes | No | — |
| Resume by binlog file and position | — | Yes | Yes | — |
| Transaction metadata | Yes | Yes | Yes | Yes |
| Schema-change events | Yes | Yes | Yes | Yes |
| Truncate events | Yes | Yes | Yes | No |
| TLS | Yes | Yes | Yes | Yes |

Snowflake is listed on [its own page](@/docs/snowflake.md#what-the-event-stream-cannot-carry).

### How is MariaDB supported?

Through the MySQL connector: build a `MysqlSourceConfig`, wrap it with `MariaDbSourceConfig::new`, and
pass that to `RuntimeSourceConfig::mariadb`. Its checkpoints are kept apart from MySQL's.
`gtid_mode_enabled = true` is refused. MariaDB-specific DDL may be parsed less completely than MySQL's,
and Galera Cluster is not tested. Tested releases are on
[Supported versions](@/docs/supported-versions.md).
