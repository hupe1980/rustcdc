+++
title = "Core concepts"
description = "The ideas behind rustcdc: the change event, at-least-once and effectively-once delivery, transforms, checkpoints, state backends and retry behaviour."
weight = 20

[extra]
seo_title = "CDC concepts: events and delivery guarantees"
+++

A rustcdc pipeline reads **events** from a database, optionally **transforms** them, delivers them
under a **delivery contract**, and saves its position as a **checkpoint** so that a restart
continues where it stopped.

## 1. What does a change event look like? {#1-event-model}

Every insert, update, delete, snapshot row and schema change is one JSON event.

### Event envelope

```json
{
  "before":  { "id": "42", "status": "pending" },
  "after":   { "id": "42", "status": "shipped" },
  "op":      "update",
  "source":  { "source_name": "postgres", "offset": "0/1B2C3D4E", "timestamp": 1784583185586 },
  "ts":      1784583185586,
  "schema":  "public",
  "table":   "orders",
  "primary_key": ["id"],
  "snapshot": null,
  "transaction": { "tx_id": 3084, "total_events": 1, "event_index": 0 },
  "envelope_version": 1,
  "before_is_key_only": false,
  "shape":   { "id": "3f1c…", "schema": "public", "table": "orders", "columns": [], "primary_key": ["id"] }
}
```

Column values are text: every scalar is a JSON string and SQL `NULL` is `null`, so a `bigint` or
`numeric` keeps all its digits. `shape` says how to parse them; its `columns` are left out here.

### Field reference

| Field | Type | Always present | Description |
|---|---|---|---|
| `before` | object \| null | no | Row image before an `update` or `delete`. What it holds [depends on the source](#before-field-availability) |
| `after` | object \| null | no | Row image after an `insert`, `update` or `read` |
| `op` | string | yes | `insert` \| `update` \| `delete` \| `read` \| `schema_change` \| `truncate` \| `message` |
| `source` | object | yes | `source_name`, `offset` (the position in the source's log), `timestamp` (source time, ms since epoch) |
| `ts` | u64 | yes | Event time, milliseconds since epoch |
| `schema` | string \| null | no | Schema (PostgreSQL, SQL Server) or database (MySQL, MariaDB) |
| `table` | string | yes | Source table name |
| `primary_key` | string[] \| null | no | Primary-key column names, when available |
| `snapshot` | object \| null | no | Set on snapshot rows |
| `transaction` | object \| null | no | Transaction metadata (`tx_id`, `total_events`, `event_index`) when the event belongs to a transaction. `total_events` is `null` on events released before the commit, which happens on PostgreSQL, MySQL and MariaDB when a transaction exceeds `transaction_buffer_bytes`. The transaction's last event always carries it |
| `envelope_version` | u16 | yes | Version of this envelope |
| `before_is_key_only` | bool | yes | `true` when `before` holds only key columns, as with PostgreSQL `REPLICA IDENTITY DEFAULT` |
| `unavailable_columns` | string[] | omitted when empty | Columns missing from `after` because the source did not send them. Missing is not `NULL`: [see below](#partial-row-images-unchanged-toast) |
| `before_unavailable_columns` | string[] | omitted when empty | The same for `before`. The two lists can differ |
| `shape` | object \| null | no | The table's columns, types and primary key for this row ([schema evolution](@/docs/schema-evolution.md#every-row-carries-its-shape)) |

### Operation types

| `op` | Source | Description |
|---|---|---|
| `insert` | WAL / binlog | A row was inserted |
| `update` | WAL / binlog | A row was updated |
| `delete` | WAL / binlog | A row was deleted |
| `read` | snapshot | An existing row read by a snapshot. Treat it as an upsert |
| `schema_change` | DDL log, or capture metadata | A table was created, altered, dropped or renamed. Rows do not depend on these events: each carries its `shape` |
| `truncate` | WAL / binlog | A table was truncated. SQL Server rejects `TRUNCATE` on a captured table |
| `message` | WAL | A message written with `pg_logical_emit_message()`. PostgreSQL only, enabled by [`capture_logical_messages`](@/docs/config-reference.md#capture-logical-messages). `table` is `<prefix>__messages` |

### `before` field availability

- **PostgreSQL**: the whole old row with `REPLICA IDENTITY FULL`. The default sends only the key
  columns, and only for deletes and for updates that change the key.
- **MySQL / MariaDB**: the whole old row. `binlog_row_image = FULL` is required.
- **SQL Server**: the whole old row, except an old `text`, `ntext` or `image` value the change table
  does not hold; it is listed in `before_unavailable_columns`.

### Partial row images (unchanged TOAST)

PostgreSQL leaves a large value (roughly over 8 KB) out of its log when an `UPDATE` does not
change it. rustcdc then leaves the column out of the event and names it in `unavailable_columns`
or `before_unavailable_columns`.

> [!WARNING]
> A column that is missing is not `NULL`. A consumer that writes whole rows from `after` would
> erase a value that never changed. Write only the columns that are present:
> `UPDATE … SET <present columns> WHERE <key>`.

- With `REPLICA IDENTITY FULL` the value is in the old row, so rustcdc completes `after` and lists
  nothing.
- `reselect_unavailable_columns` reads the value from the table by key. It is the value at that
  moment, not at the change, and it stays missing when the row is gone by then.
- In Rust, `Event::row_writes()` yields `Replace`, `Merge`, `Delete`, `Truncate` or `None`, so a
  partial row cannot be mistaken for a full one.
- Iceberg's typed tables send a partial row to the dead-letter table. Its event log adds a
  `has_complete_after_image` column.

### Updates that change the primary key

An `UPDATE` that changes a primary-key value is one event: `before` holds the old key and `after`
the new one. The Kafka and HTTP sinks deliver it as a delete of the old key followed by an insert
of the new one, in every format, so a compacted topic does not keep the old row. With
`tombstones_on_delete` a tombstone follows the delete.

The delete removes the only downstream copy of a value the source did not send again. If a column is
unavailable and `before` does not have it either, the event is therefore refused with an error that
names the column, and goes to the [dead-letter queue](@/docs/configuration.md#what-gets-quarantined)
if there is one. Set `REPLICA IDENTITY FULL` on such a table.

Nothing is sent when the new row cannot be encoded or is too large. If the destination takes the
delete and then rejects the new row, the pipeline stops instead of setting the event aside.

The two keys may be on different partitions, so a consumer can see the insert before the delete.
The key counts as changed only when `before` holds every key column: PostgreSQL sends the old key
whenever it changes, and so do MySQL and MariaDB with full row images. Iceberg, Snowflake, stdout
and file sinks record the one update event as it was captured.

## 2. How does an event move through the pipeline? {#2-pipeline-lifecycle}

1. **Capture** reads PostgreSQL through a replication slot, MySQL and MariaDB as a replica of the
   binlog, and SQL Server by polling its CDC tables.
2. **Transform** applies [rules or a WASM module](#4-transform-pipeline) to each event.
3. **Route** matches `schema.table` against `[[pipeline.routes]]`, top to bottom. The first match
   names the sink. Without a match the event goes to `[sink]`.
4. **Sink** delivers the batch.
5. **Checkpoint** saves the position in the [state backend](#5-state-backends), and only then tells
   the source that it may discard its log.

A restart continues from the checkpoint. What can repeat depends on the
[delivery contract](#3-delivery-contracts).

## 3. What does each delivery contract guarantee? {#3-delivery-contracts}

The contract says when the checkpoint moves relative to delivery. Set it at the top of `cdc.toml`:

```toml
delivery_contract = "at_least_once"   # default
```

| | `at_least_once` | `effectively_once` |
|---|---|---|
| Lost events | none | none |
| Repeated events after a crash | every event since the last saved checkpoint | Kafka: none. Snowflake and Iceberg: snapshot rows and schema changes; [see the limits](#what-you-still-need-to-know) |
| Checkpoint | saved after delivery | commits together with the batch |
| Sinks | all | transactional Kafka, Snowflake, Iceberg |

### `at_least_once` (default)

The checkpoint is saved about every second or every 100,000 events. A slow sink, a large batch or
a slow state store can make the interval longer, and a clean shutdown saves it. Write to the
destination by key so that a repeat changes nothing. `checkpoint_interval_ms = 0` saves after
every batch and costs throughput.

### `effectively_once`

A batch and its position commit together, so after a crash the destination holds both or neither.
No contract ever skips an event the destination lacks.
There are two ways:

- **A Kafka transaction.** Set `sink.type = "kafka"`, `sink.delivery_mode = "transactional"`, a
  `sink.transactional_id` that no other pipeline uses, and `state.offset.backend = "kafka_topic"`
  on the sink's own cluster.
- **A position at the destination.** A Snowflake channel's offset token or a marker in each Iceberg
  snapshot records the last committed change by its place in the source's log. After a crash the
  sink skips the replayed changes up to that one. Any state backend works. See [Snowflake](@/docs/configuration.md#snowflake-type-snowflake)
  and [Iceberg](@/docs/configuration.md#apache-iceberg).

The loader refuses a configuration that cannot keep the contract, and names the sink:

- every sink that a route can reach must support it;
- at most one sink may be transactional Kafka, because the checkpoint fits in one transaction;
- a fan-out sink is not allowed, because a transaction cannot span its children.

#### How does a Kafka transaction carry the checkpoint? {#how-it-works}

rustcdc writes the batch's records and the checkpoint record in one transaction and commits once.
A crash before the commit discards both, and the batch is read again from the source.

#### Why does the checkpoint have to live in Kafka? {#why-the-checkpoint-has-to-live-in-kafka}

The source position is not a Kafka consumer offset, so it can only join the transaction as a
record on the same cluster. Any other store would commit separately, and a crash between the two
commits would repeat the batch. If state and sink are on different clusters, use `at_least_once`.

#### Limits {#what-you-still-need-to-know}

- Kafka consumers must read with `isolation.level = read_committed`. Others see aborted records.
- Only a change read from the log has a place in it. After a crash, Snowflake and Iceberg can hold
  a **snapshot row**, a **schema change** or a non-transactional logical message of the last
  unsaved batches twice.
- A place in the log is only compared within one log and one pipeline. If you change the sinks,
  routes, transforms or captured tables, upgrade rustcdc, or fail over to another server right after
  a crash, the last unsaved batches can repeat. After a clean stop nothing repeats.
- SQL Server: a restored database continues its log numbering. rustcdc tells the two apart by the
  recovery fork, which it can read only with permission to see the database's recovery status.
- The contract ends at the destination. What a consumer does with an event is its own concern.

## 4. How do transforms change events? {#4-transform-pipeline}

Transforms change or drop events before they reach the sink. Rules run in order, and every
matching rule applies.

### Native rules

A `[[pipeline.transforms]]` rule has an optional `when` condition and one or more actions.

| Action | Purpose |
|---|---|
| `filter` | Drop events that don't match `include_ops` / `include_tables` / `include_schemas`, or whose operation is in `exclude_ops` |
| `unwrap` | Replace the row with the object in `field` |
| `flatten` | Merge the keys of the object in `field` into the row (with optional `prefix`) |
| `route` | Rewrite the event's routing `schema` and/or `table` |
| `metadata_projection` | Copy source metadata into `after[target_field]` |
| `key_shaping` | Write a deterministic key from `primary_key` or `fingerprint` into `after[target_field]` |
| `mask` | Redact, truncate, SHA-256, keyed HMAC-SHA256, or AES-256-GCM encrypt/decrypt fields by dotted path |
| `field_mapping` | Copy / rename / set / remove fields, optionally `strict` |
| `outbox` | Turn an outbox row into the event it carries |

`unwrap` and `flatten` read a JSON object or the text of one, which is how connectors deliver a
`json`/`jsonb` column. They rewrite `after`, and a full `before` image that has the field. On an
insert, update or snapshot row, a missing field or one that is not an object is a transform error.
So is a `flatten` whose document has a key that is already a column of the row with another value:
set another `prefix`. A number that 64 bits or a double cannot hold becomes a column of text, as a
`NUMERIC` column is.

**Events without a row.** A delete or truncate has no `after`, so `metadata_projection` and
`key_shaping` leave it unchanged, and so do `unwrap` and `flatten` when the field is not there: a
delete whose `before` is key-only passes. Schema changes and logical messages pass too. When the
source could not supply the field (`unavailable_columns`), `flatten` keeps it listed as
unavailable and `unwrap` leaves the row as it is.

**The key survives.** An action that removes a `primary_key` column from the row is a transform
error naming the rule and action, as is a mask that would leave rows indistinguishable.
`unwrap` therefore needs a document that holds the key columns; `flatten` keeps the row's own.
Renaming a key column with `field_mapping` renames the key with it. The check is that the key
columns are present, not that their values are unchanged: a literal `set` on a key column, or a
WASM module that rewrites one, is not detected.

**`when` predicate fields:**

| Field | Type | Example |
|---|---|---|
| `tables` | string[] | `["public.orders", "public.cust*"]` — case-insensitive glob on `schema.table`, as in a route; `orders` matches in any schema |
| `schemas` | string[] | `["public", "billing"]` — whole names, ignoring case |
| `ops` | string[] | `["insert", "update"]` |

An empty `when` matches every event. `rustcdc_transform_rules_unmatched` reports `when`,
`filter` and mask entries that never matched. An operation that is not an [operation type](#operation-types) is refused
at load.

Mask a column and add metadata:

```toml
[[pipeline.transforms]]
name = "redact-email"

  [pipeline.transforms.when]
  tables = ["public.customers"]   # no `ops`: a delete carries the old row, email included

  [[pipeline.transforms.actions]]
  type = "mask"

    [pipeline.transforms.actions.rules]
    email = { type = "redact" }

[[pipeline.transforms]]
name = "add-meta"

  [[pipeline.transforms.actions]]
  type         = "metadata_projection"
  target_field = "_meta"
  fields       = ["schema", "table", "operation", "source_timestamp", "offset"]
```

### WASM transforms

For logic the rules cannot express, such as computed fields, compile a module for
`wasm32-unknown-unknown` from Rust, AssemblyScript or another language:

```toml
[pipeline.transform_runtime]
mode = "wasm"

  [pipeline.transform_runtime.wasm]
  module_path        = "/etc/rustcdc/transform.wasm"
  timeout_ms         = 50
  max_memory_bytes   = 8388608   # 8 MiB
  instance_pool_size = 4
```

It exports `transform(ptr: i32, len: i32) -> i64`, receives the event as JSON and returns a new
event or 0 to drop it. See [WASM transforms](@/docs/transforms.md).

`rustcdc test` checks the rules and routes against example events without a database
([testing transforms](@/docs/transforms.md#5-testing-transforms)). It does not run modules.

### What happens when a transform fails?

```toml
[runtime]
transform_error_policy = "halt"   # halt (default) | dead_letter
```

- `halt` stops the pipeline.
- `dead_letter` records the row's table, source offset and error in `[dlq]` (required),
  without the row, and continues. A rule that is itself wrong, such as a mask that would
  destroy a key column, still stops the pipeline: it fails on every row of the table.

## 5. Where is state stored? {#5-state-backends}

The state backend holds two things:

- **Checkpoint**: the last saved source position, from which a restart resumes.
- **Schema history**: the versions of each captured table's definition.

| Backend | Use it for |
|---|---|
| `local_fs` | One host. The default |
| `kafka_topic` | Several hosts. A compacted topic; required for `effectively_once` with Kafka |
| `postgresql` | Several hosts. One primary, with a lease that fences out a second writer |
| `redis` | Several hosts. One durable primary, with the same lease |

A new Kafka, PostgreSQL or Redis checkpoint needs `rustcdc init-state` once.

`rustcdc migrate-state` copies remote state into a local directory
([procedure](@/docs/operations.md#6-migrate-state)).

## 6. When does rustcdc stop retrying? {#6-circuit-breaker}

A failed poll or delivery that may succeed later is retried with exponential backoff. After too
many failures in a row the circuit breaker opens, waits and tries once more. When that keeps
failing, the pipeline enters the `Error` state and `/livez` returns 503, so an orchestrator can
restart it.

| `[runtime]` key | Default | Meaning |
|---|---|---|
| `recoverable_error_backoff_initial_ms` | `100` | First wait |
| `recoverable_error_backoff_max_ms` | `5000` | Longest wait |
| `recoverable_error_breaker_consecutive_threshold` | `10` | Failures before the breaker opens |
| `recoverable_error_breaker_cooldown_ms` | `30000` | Wait before the next try |
| `recoverable_error_breaker_max_open_cycles` | `3` | Openings before the `Error` state |

A retry sends the same batch again. Under `at_least_once` that can repeat events. Under
`effectively_once` the failed attempt is discarded.

These failures are not retried, because a retry cannot succeed:

- an event larger than `runtime.max_event_bytes`;
- a configuration error;
- a source error that needs an operator, such as a refused login, a dropped or invalidated slot or
  a schema mismatch ([error classification](@/docs/api.md#which-errors-does-the-runtime-retry)).

When several sinks fail in one flush, the most severe failure decides.
