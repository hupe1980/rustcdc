+++
title = "Core concepts"
description = "rustcdc core concepts: the change event envelope, pipeline lifecycle, at-least-once and effectively-once delivery, checkpoints, state backends, circuit breaker."
weight = 20
+++

rustcdc rests on four ideas the rest of the documentation assumes: the **event envelope**
every source produces, the **delivery contract** that says what a crash can and cannot do to
your data, the **checkpoint** that makes restarts resumable, and the **circuit breaker** that
decides when to stop retrying. Each section states the guarantee first and its limits right
after.


## 1. What does a change event look like? {#1-event-model}

Every database change — an `INSERT`, `UPDATE`, `DELETE`, snapshot read, or
schema change — is represented as a single JSON event. Events are ordered within
a pipeline and carry enough information for consumers to reconstruct the full
change history.

### Event envelope

```json
{
  "before":  { "id": 42, "status": "pending" },
  "after":   { "id": 42, "status": "shipped" },
  "op":      "update",
  "source":  { "source_name": "postgres", "offset": "0/1B2C3D4E", "timestamp": 1784583185586 },
  "ts":      1784583185586,
  "schema":  "public",
  "table":   "orders",
  "primary_key": ["id"],
  "snapshot": null,
  "transaction": { "tx_id": 3084, "total_events": 1, "event_index": 0 },
  "envelope_version": 1,
  "before_is_key_only": false
}
```

### Field reference

| Field | Type | Always present | Description |
|---|---|---|---|
| `before` | object \| null | no | Row image **before** the change — present for `update` and `delete` when the source is configured for full replica identity |
| `after` | object \| null | no | Row image **after** the change — present for `insert`, `update`, and `read` |
| `op` | string | yes | `insert` \| `update` \| `delete` \| `read` \| `schema_change` \| `truncate` \| `message` |
| `source` | object | yes | Source identity and durable position: `source_name`, `offset` (WAL LSN / binlog position — used for checkpointing), `timestamp` (source-side ms since epoch) |
| `ts` | u64 | yes | Event timestamp — milliseconds since epoch |
| `schema` | string \| null | no | Source schema (PostgreSQL) or database (MySQL/MSSQL), when the source provides one |
| `table` | string | yes | Source table name |
| `primary_key` | string[] \| null | no | Primary-key column names, when available |
| `snapshot` | object \| null | no | Snapshot metadata present only during an initial table scan |
| `transaction` | object \| null | no | Transaction metadata (`tx_id`, `total_events`, `event_index`) when the event belongs to a transaction. `total_events` is `null` when the source released the event before it knew the size, as PostgreSQL, MySQL and MariaDB do for a transaction larger than `transaction_buffer_bytes`; the events released at the commit, the transaction's last always among them, carry it |
| `envelope_version` | u16 | yes | Canonical envelope version for compatibility checks |
| `before_is_key_only` | bool | yes | `true` when `before` holds only primary-key columns (PostgreSQL `REPLICA IDENTITY DEFAULT`) — `before` is then not a complete row snapshot |
| `unavailable_columns` | string[] | omitted when empty | Columns that exist on the table but are **absent** from `after` because the source could not supply them (PostgreSQL unchanged-TOAST). Absent ≠ `NULL` — see below |
| `before_unavailable_columns` | string[] | omitted when empty | Same, for the `before` image. The two sets are tracked separately and are **not** the same: a TOASTed column that *was* modified is present in `after` but absent from `before` |

### Operation types

| `op` | Source | Description |
|---|---|---|
| `insert` | WAL / binlog | A new row was inserted |
| `update` | WAL / binlog | An existing row was updated |
| `delete` | WAL / binlog | A row was deleted |
| `read` | snapshot | Row captured during initial snapshot; logically equivalent to `insert` for consumers |
| `schema_change` | DDL log, or capture metadata | Captured DDL: `CREATE_TABLE`/`ALTER_TABLE`/`DROP_TABLE` report a change to a table. Rows do not depend on these events: each carries its own `shape`. See [Schema Evolution](@/docs/schema-evolution.md#every-row-carries-its-shape) |
| `truncate` | WAL / binlog / DDL trigger | The table was truncated. PostgreSQL (pgoutput) and MySQL/MariaDB (binlog query event) emit it natively; SQL Server requires `capture_truncate_events = true` |
| `message` | WAL | A logical decoding message the application wrote with `pg_logical_emit_message()` — the table-free transactional outbox. PostgreSQL only, and opt-in via [`capture_logical_messages`](@/docs/config-reference.md#capture-logical-messages). `table` is the synthetic `<prefix>__messages`; `before` is always absent |

### `before` field availability

The `before` field requires full row images at the source:

- **PostgreSQL** — `REPLICA IDENTITY FULL` on the table, or `USING INDEX` for a unique key. The default (`DEFAULT`) only includes primary key columns in `before` (the event then carries `before_is_key_only: true`).
- **MySQL / MariaDB** — `binlog_row_image = FULL` in `my.cnf`.
- **SQL Server** — full before-image is always available because CDC captures both old and new values.

### Partial row images (unchanged TOAST)

PostgreSQL omits large values (roughly > 8 KB: `text`, `bytea`, `jsonb`) from the WAL
record when an `UPDATE` does not modify them. The value cannot be recovered — reading it
back out-of-band would race concurrent writes — so the event ships without those columns
and lists their names in `unavailable_columns` (for `after`) and
`before_unavailable_columns` (for `before`).

> **This is the classic CDC corruption footgun.** An absent column is *not* `NULL`.
> A consumer that upserts full rows from `after` will write `NULL` (or the column
> default) over a value that never changed. Consumers must exclude the listed columns
> from the write — in SQL terms, `UPDATE … SET <present columns> WHERE <key>`, never an
> upsert built from the full column list.
>
> Under `REPLICA IDENTITY FULL` the hole does not reach you. pgoutput still marks the
> unmodified column as unchanged in the new tuple, but the old tuple carries its value, and an
> unmodified column's new value is its old one — so the connector completes `after` from the
> same WAL record and the column is not listed. Under `DEFAULT` and `USING INDEX` there is no
> old value to copy, and the column stays listed.

The two lists are tracked per image and are never merged: a TOASTed column that *was*
modified arrives present in `after` and absent from `before`. Embedders consuming
events in Rust should prefer `Event::row_write()`, which folds the
availability lists and primary key into a single `Replace | Merge | Delete | Truncate |
None` decision so the corrupting write is not expressible.

Within `rustcdc-server`, sinks forward the full envelope (the lists travel with the
event), the Iceberg event log additionally materializes a `has_complete_after_image` column
for cheap data-quality queries and Iceberg's typed tables dead-letter a partial row rather than
write NULL for what the source withheld, and transforms that add or rename payload columns
automatically reconcile the lists (see [Transforms](@/docs/transforms.md)).


## 2. How does an event move through the pipeline? {#2-pipeline-lifecycle}

```
┌─────────────┐    ┌─────────────┐    ┌───────────────┐    ┌──────────┐
│  Source DB  │───▶│   Capture   │───▶│   Transform   │───▶│  Router  │
└─────────────┘    └─────────────┘    └───────────────┘    └────┬─────┘
                                                                  │
                         ┌────────────────────────────────────────┘
                         ▼
                   ┌──────────┐    ┌───────────────────┐
                   │   Sink   │───▶│  State backend    │
                   └──────────┘    │ (checkpoint +     │
                                   │  schema history)  │
                                   └───────────────────┘
```

### 1. Capture

Reads from the source database change stream:

- **PostgreSQL** — connects to a logical replication slot; receives events via the `pgoutput` plugin
- **MySQL / MariaDB** — acts as a replica and reads the binlog
- **SQL Server** — polls the SQL Server CDC change tables

The capture layer translates native change records into the rustcdc event envelope described above.

### 2. Transform

Optional processing applied to each event before delivery. Two modes:

- **Native rules** — declared in TOML, compiled into the binary
- **WASM module** — arbitrary logic compiled to `.wasm`; runs in a bounded sandbox

See the [transform pipeline section](#4-transform-pipeline) for details.

### 3. Router

Matches each event's `(schema, table)` against the `[[pipeline.routes]]` configuration and
selects a named sink. Routes are evaluated top-to-bottom; the first match wins.
If no route matches, the event is delivered to the default sink (`[sink]`).

### 4. Sink

Delivers batches to the target system. The sink:

- Buffers events until `runtime.sink_flush_interval_events` or the sink's own batching knobs (e.g. HTTP `batch_max_delay_ms`) say to flush
- Applies the configured delivery contract (see below)
- Records the source offset in the state backend after successful delivery

### 5. Checkpoint

After a batch is delivered, rustcdc advances the checkpoint in the state backend. On
restart, capture resumes from that checkpoint: no events are missed, and the duplicates are
bounded as the [delivery contract](#3-delivery-contracts) states.


## 3. What does each delivery contract guarantee? {#3-delivery-contracts}

The delivery contract controls exactly **when** the checkpoint advances relative
to sink delivery. Set at the top level of `cdc.toml`:

```toml
delivery_contract = "at_least_once"   # default
```

### `at_least_once` (default)

| Property | Value |
|---|---|
| Checkpoint advances | **after** successful delivery |
| Duplicates after a crash | possible: what was delivered since the last checkpoint write — at most `runtime.checkpoint_interval_ms` (1 s) or `checkpoint_max_events` (100 000) events |
| Data gaps | impossible |
| Compatible sinks | all |

This is the safe default. The checkpoint is written once a second, and the source is only
told a position once it is written, so a crash replays at most the last second of delivered
events and loses none. Idempotent consumers (Kafka deduplication,
upsert sinks) handle this transparently. A clean shutdown writes it first and replays
nothing. Set `checkpoint_interval_ms = 0` to write per batch, at a throughput cost.

### `effectively_once`

| Property | Value |
|---|---|
| Batch atomicity at the sink | **guaranteed** — all of a batch commits, or none |
| Duplicates during steady-state retries | impossible |
| Duplicates after a crash | impossible on PostgreSQL, MySQL and MariaDB, including for a transaction delivered across several batches: the checkpoint inside it records how much was delivered. On SQL Server a transaction delivered in several batches (`transaction_boundary = "split"`, or larger than `max_buffer_size` under either policy) replays from its start, so its batches already committed arrive twice |
| Data gaps | impossible |
| Compatible sinks | Kafka (transactional), Snowflake, or Iceberg |

Two mechanisms reach this contract, and a pipeline may use either.

**A Kafka transaction** — the records and the checkpoint commit together:

- `sink.type = "kafka"` with `sink.delivery_mode = "transactional"`
- a unique `sink.transactional_id` per pipeline
- `state.offset.backend = "kafka_topic"`, on the **same** Kafka cluster as the sink

**A position recorded at the destination** — `sink.type = "snowflake"` (the channel's offset
token) or `sink.type = "iceberg"` (a marker in each snapshot's summary), which need no Kafka at
all and place no requirement on the state backend. Each commit names its last row as "the `n`th
event after durable checkpoint `K`", so after a crash the sink skips exactly the rows the
destination committed past the checkpoint, and nothing after an ordinary restart. See
[the Snowflake sink](@/docs/configuration.md#snowflake-type-snowflake) and
[the Iceberg sink](@/docs/configuration.md#apache-iceberg).

Whichever mechanism you use, the contract is a property of the **whole pipeline**, so the
loader also requires:

- **every routed sink to carry it** — `[sink]` and every `[[sinks]]` entry a
  `[[pipeline.routes]]` rule names. One sink that cannot honour the contract loses the
  guarantee for every event routed to it;
- **at most one transactional Kafka sink.** Two are two transactions, and the checkpoint
  can be written inside at most one of them;
- **no fan-out sink**, even when every child is a transactional Kafka sink — a transaction
  cannot span the children.

The loader rejects any other combination rather than accepting it and degrading, and names
the sink at fault — see
[why the state backend is not optional](#why-the-checkpoint-has-to-live-in-kafka).

#### How does a Kafka transaction carry the checkpoint? {#how-it-works}

Each batch is one Kafka transaction, and the checkpoint is a record *inside* it:

1. begin the transaction
2. deliver the batch's records
3. write the checkpoint record — into the **same** transaction
4. commit

One `commit_transaction` makes the data and its position durable together. A crash before
step 4 discards both, so the batch replays from the previous position; a crash after it keeps
both, so the batch is not replayed. Neither survives without the other.

A delivery failure aborts the transaction, so a `read_committed` consumer never sees a
partial batch.

#### Why the checkpoint has to live in Kafka

The source position is a WAL LSN or a binlog coordinate, not a Kafka consumer offset, so
`sendOffsetsToTransaction` — the mechanism a Kafka-to-Kafka pipeline would use — does not
apply. The only way to make the position atomic with the data is to write it as an
ordinary record in the same transaction, and that requires it to live on the same cluster,
produced by the same producer.

Any other state backend is a second durability domain: a crash between the two commits
would replay the batch. The loader rejects that combination.

> [!NOTE]
> The checkpoint topic must be a compacted topic on the sink's own cluster. If your sink
> cluster and your state cluster differ, use `at_least_once` with Kafka, or an Iceberg or
> Snowflake sink.

#### Limits of a Kafka transaction {#what-you-still-need-to-know}

- **Ordering across a restart.** Exactly-once does not mean the pipeline cannot pause. A
  crash mid-batch replays that batch from the source; the records are produced again under
  a new producer epoch, but the aborted transaction means no consumer ever saw the first
  attempt.
- **Consumers must read `read_committed`.** A `read_uncommitted` consumer sees aborted
  records, and no producer-side guarantee can prevent that.
- **The reconciliation marker still runs.** It is written before delivery and cleared after
  the commit, and a marker surviving a restart tells you the crash landed mid-batch. It is
  purely diagnostic — the transaction, not the marker, is what protects the data.


## 4. How do transforms change events? {#4-transform-pipeline}

Transforms modify events before they reach the sink. Every matching rule is applied, in order.

### Native rules

Declared as `[[pipeline.transforms]]` in TOML. Each rule has an optional
`when` predicate (table / schema / op filter) and one or more `actions`.

**Available actions:**

| Action | Purpose |
|---|---|
| `filter` | Drop events that don't match `include_ops` / `include_tables` / `include_schemas`, or whose operation is in `exclude_ops` |
| `unwrap` | Replace `after` with `after[field]` |
| `flatten` | Merge keys from `after[field]` into `after` (with optional `prefix`) |
| `route` | Rewrite the event's routing `schema` and/or `table` |
| `metadata_projection` | Copy source metadata into `after[target_field]` |
| `key_shaping` | Materialise a deterministic key from `primary_key` or `fingerprint` into `after[target_field]` |
| `mask` | Redact, truncate, SHA-256, keyed HMAC-SHA256, or AES-256-GCM encrypt/decrypt fields by dotted path |
| `field_mapping` | Copy / rename / set / remove fields, optionally `strict` |
| `outbox` | Unwrap the transactional-outbox pattern into the domain event it carries |

**`when` predicate fields:**

| Field | Type | Example |
|---|---|---|
| `tables` | string[] | `["public.orders", "public.cust*"]` (glob) |
| `schemas` | string[] | `["public", "billing"]` |
| `ops` | string[] | `["insert", "update"]` |

An empty `when` block matches every event.

Operation names in `when.ops`, `include_ops` and `exclude_ops` are checked when the
configuration loads. They ignore case, and must be one of the values listed under
[operation types](#operation-types); any other name is a configuration error, not a rule that
never matches.

**Example — redact a column and add metadata:**

```toml
[[pipeline.transforms]]
name = "redact-email"

  [pipeline.transforms.when]
  tables = ["public.customers"]
  ops    = ["insert", "update", "read"]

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

A WebAssembly module expresses what native rules cannot. Any language with a
`wasm32-unknown-unknown` target works: Rust, AssemblyScript, TinyGo and others.

**When to use WASM over native rules:**

| Use case | Native rules | WASM |
|---|---|---|
| Drop / filter events | ✅ | ✅ |
| Redact / rename fields | ✅ | ✅ |
| Keyed pseudonymisation (HMAC) / field encryption (AES-GCM) | ✅ | ✅ |
| Transactional-outbox unwrapping | ✅ | ✅ |
| Arbitrary enrichment logic | ❌ | ✅ |
| External data lookups (in-memory cache) | ❌ | ✅ |
| Complex routing decisions | ❌ | ✅ |

```toml
[pipeline.transform_runtime]
mode = "wasm"

  [pipeline.transform_runtime.wasm]
  module_path        = "/etc/rustcdc/transform.wasm"
  timeout_ms         = 50
  max_memory_bytes   = 8388608   # 8 MiB
  instance_pool_size = 4

  # Optional: cooperative yield (fuel budget before yielding)
  fuel_yield_interval = 10000
```

The module must export:

```
transform(ptr: i32, len: i32) -> i64
```

- Input: JSON event bytes at `ptr`/`len`
- Output: `0` to drop the event, or `(out_ptr << 32) | out_len` to emit a modified event
- See [Writing WASM transforms](@/docs/transforms.md) for the full ABI contract and authoring guide

**Transform error policy:**

```toml
[runtime]
transform_error_policy = "halt"   # halt (default) | dead_letter
```

- `halt` — pipeline stops on transform error (safe default; prevents silent data loss)
- `dead_letter` — records the row's table, source offset and error in `[dlq]` (required),
  without the row, and continues


## 5. Where is state stored? {#5-state-backends}

rustcdc persists two things in the state backend:

| Item | Purpose |
|---|---|
| **Checkpoint** | Last confirmed source offset (WAL LSN / binlog position). Used to resume after a restart. |
| **Schema history** | Historical DDL snapshots. Needed by MySQL/MariaDB to reconstruct event schemas after restarts. |

### Backends at a glance

| Backend | HA | Notes |
|---|---|---|
| `local_fs` | no | Default. Simple files under a configurable directory. |
| `kafka_topic` | yes | Compacted Kafka topic. Suitable for Kubernetes. |
| `postgresql` | yes | Stores state in a dedicated PostgreSQL table. |
| `redis` | yes | Fast; suitable for low-latency pipelines. |

### Migrating between backends

Use `rustcdc migrate-state` to move state without restarting from scratch:

```bash
rustcdc migrate-state \
  --source-backend local_fs \
  --source-dir /var/lib/rustcdc/old \
  --target-dir /var/lib/rustcdc/new \
  --output migration-report.json
```

See the [operations guide](@/docs/operations.md#6-migrate-state) for the full procedure.


## 6. When does rustcdc stop retrying? {#6-circuit-breaker}

When the source database becomes intermittently unavailable, rustcdc enters
exponential backoff and opens a circuit breaker:

```
          ┌────────────┐   consecutive errors ≥ threshold
          │   Closed   │──────────────────────────────────▶│
          │ (running)  │                                    │
          └────────────┘                              ┌─────▼──────┐
               ▲                                      │    Open    │
               │   probe succeeds                     │ (cooldown) │
               │                                      └─────┬──────┘
          ┌────┴────────┐ probe fails (max cycles)          │
          │  Half-open  │◀──────────────────────────────────┘
          │  (probing)  │
          └─────────────┘
                │ max_open_cycles exceeded
                ▼
           Error state → /livez → 503 → Kubernetes restart
```

**Key parameters** (all under `[runtime]`):

| Parameter | Default | Description |
|---|---|---|
| `recoverable_error_breaker_consecutive_threshold` | `10` | Errors before opening |
| `recoverable_error_breaker_cooldown_ms` | `30000` | Cooldown before probing |
| `recoverable_error_breaker_max_open_cycles` | `3` | Open cycles before escalating to Error state |
| `recoverable_error_backoff_initial_ms` | `100` | Initial retry backoff |
| `recoverable_error_backoff_max_ms` | `5000` | Maximum retry backoff |

After `max_open_cycles` open cycles, the pipeline transitions to `Error` state.
`/livez` returns 503, triggering a container restart in Kubernetes.

**These parameters govern both halves of the pipeline.** Source poll failures and sink
delivery failures share one policy and one breaker, so a few-second broker leader election is a
retry, not a process exit and a replay from the last checkpoint.

A sink retry re-delivers the **same batch**. Under `at_least_once` that is duplication,
which the contract permits; under `effectively_once` the aborted transaction discards
the partial batch, so a `read_committed` consumer sees only the successful attempt.

Two classes of failure are deliberately **not** retried:

* **Events over `runtime.max_event_bytes`.** The same event is the same size on every
  attempt, so retrying is a loop that never makes progress and never reaches the events
  behind it.
* **Configuration errors.** Deterministic by nature.
* **Source errors an operator must fix**: a refused login (`AuthFailed`), a dropped slot or
  publication (`SlotNotFound`), an invalidated slot or a schema mismatch. PostgreSQL errors are
  classified by their SQLSTATE; see [error classification](@/docs/api.md#which-errors-does-the-runtime-retry).

A failure from a sink **flush** is classified the same way as one from a send. When
several routed sinks fail one flush, the router reports them together under the most
severe kind among them: a transient broker error is retried, and one terminal failure
makes the whole flush terminal.
