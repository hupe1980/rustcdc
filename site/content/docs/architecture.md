+++
title = "Architecture"
description = "rustcdc architecture: the commit barrier, checkpoint invariants, DBLog incremental snapshots with watermarks, PostgreSQL WAL transports and extension points."
weight = 20
+++

rustcdc is a runtime that reads a source's change log, hands events to a consumer in batches,
and advances the durable checkpoint, and then the source's own position, only after the consumer
acknowledges them. This page covers that ordering, the invariants it rests on, how snapshots hand
off to the stream, and where you can extend it.

## How does an event reach the sink and the checkpoint? {#system-overview}

1. source connector emits snapshot or stream records
2. runtime converts records into canonical `Event` envelopes
3. consumer receives `EventBatch` values
4. consumer acknowledges durable progress through `AckToken`
5. checkpoint backend persists offsets
6. source confirmation advances only after durable checkpoint commit

This ordering is what makes a restart replay rather than lose.

## Where is each part in the code? {#component-map}

- `crates/rustcdc/src/core/`: runtime lifecycle, event model, commit barrier, errors, observability
- `crates/rustcdc/src/source/`: PostgreSQL, MySQL, MariaDB, SQL Server and Snowflake sources
- `crates/rustcdc/src/checkpoint/`: checkpoint traits and concrete persistence backends
- `crates/rustcdc/src/schema_history/`: schema-history abstraction and backends
- `crates/rustcdc/src/transform/`: transform interfaces and transform pipeline logic
- `crates/rustcdc/src/wasm/`: sandboxed WASM transform runtime
- `crates/rustcdc/src/testkit/`: fixtures and conformance harnesses

## What does the runtime guarantee? {#safety-invariants}

`CdcRuntime` owns the source connector, the in-memory delivery buffers, checkpoint commit
coordination, and health and metrics. Its consumer boundary is batch-based and ack-driven, and
these invariants define correctness:

1. no checkpoint advancement without explicit ack
2. no source confirmation beyond checkpointed progress
3. restart begins from persisted checkpoint position
4. unacknowledged deliveries are replayable
5. runtime lifecycle transitions are explicit and validated
6. a durable checkpoint never moves the **stream position** backwards

Invariant 6 is enforced by `FileCheckpoint`, independently of any connector, because the other
five count committed events, and a count keeps rising even when a connector hands over a
position it cannot have reached. `FileCheckpoint::save` compares the connector-native
coordinate with the record it replaces and refuses a regression, naming both positions. How
strictly it can compare depends on the source:

| Source | Compared | Why not more |
|---|---|---|
| MySQL / MariaDB, file+position | binlog file sequence, then position | Every event in a transaction carries the *commit* position, and the binlog is written in commit order, so the sequence is monotonic |
| MySQL / MariaDB, GTID | nothing | Binlog coordinates are server-local; a promoted replica's are routinely lower, and GTID is what actually resumes the stream |
| SQL Server | the commit LSN only | Both cursor encodings (`{lsn}` and `{lsn}:{seqval}:{op}`) occur in one stream — the bare form is a prefix of the other, so comparing whole strings would read a graceful restart as a rewind |
| PostgreSQL | **only a zero LSN** | pgoutput emits changes in *commit* order while each keeps its own WAL position, so two transactions interleaved in the WAL arrive out of LSN order. The checkpoint legitimately moves backwards; resuming from the lower LSN re-reads the later-positioned change, which is the documented at-least-once behaviour. Zero is not a position the stream can reach, so it can only come from a decode defect |
| anything else | nothing | An unrecognised source type is left alone rather than guessed at |

A renamed replication slot is never comparable to the old one, in any source.

## How do snapshots hand off to the stream? {#snapshot-and-stream-handoff}

There are two ways to load rows that already exist when capture starts.

### Blocking snapshot, then handoff

The classic path: read the tables, then start streaming from a watermark captured during the
read.

- the snapshot phase establishes a handoff watermark
- the stream phase starts at or after that boundary
- the runtime resolves the overlap so no committed change is dropped

This protects correctness during long-running snapshots with concurrent writes, but the stream
does not start until the snapshot finishes.

### Incremental snapshot (DBLog watermarks)

The default for anything large. Chunk reads interleave with the live stream, so the stream
never pauses and no long-held transaction accumulates transaction IDs. Per chunk:

1. capture a **low watermark** position before the `SELECT`
2. capture the set of **transactions still in flight** — see
   [the low watermark is not the whole bracket](#the-low-watermark-is-not-the-whole-bracket)
3. read `chunk_size` rows by keyset pagination, outside any transaction
4. capture a **high watermark** position after the `SELECT`
5. keep polling the stream, recording the primary key of every event for that table that the
   `SELECT` could not have seen — its position falls in `(low, high]`, or it belongs to one of
   the in-flight transactions
6. once the stream passes the high watermark, emit snapshot rows **except** those whose key
   was in that override set

Step 6 is what makes the result independent of interleaving. A row modified between the two
watermarks appears in the chunk at its old value and in the stream at its new one; suppressing
the chunk copy means the stream value wins regardless of the order they were produced in.

#### The low watermark is not the whole bracket

The textbook bracket — "log position in `(low, high]`" — is **unsound on every database this
crate supports**, and the failure is silent data corruption rather than an error.

Reaching the log and becoming visible are two separate steps. PostgreSQL writes a
transaction's commit record to WAL, which advances `pg_current_wal_lsn()`, flushes it, and only
*then* clears the transaction from the proc array — which is what makes it visible to new
snapshots. MySQL's ordered commit has the same shape: the binlog position advances at the flush
stage, before the InnoDB engine commit.

So a transaction can sit at commit LSN 500 with a low watermark of 600 and still be invisible
to a chunk `SELECT` that starts in between. The chunk then holds that row's **pre-image**,
while the transaction's own event — at LSN 500, *below* the low watermark — never enters
`(low, high]` and is never suppressed. The chunk row is emitted after the stream event and the
stale value wins. The window is one commit's flush-to-visibility gap, which with
`synchronous_commit = on` is an fsync long; over a multi-hour snapshot of a hot table it is not
a theoretical concern.

Step 2 closes it, and the rule is PostgreSQL's own. A snapshot is `(xmin, xmax, xip)`, and a
transaction is invisible to it exactly when

```text
xid >= xmax  ||  xip.contains(xid)
```

**Both halves are needed.** `xmax` is `latestCompletedXid + 1`, so an in-flight transaction whose
xid is the highest assigned — the common case for one mid-commit — sits at or above `xmax` and is
therefore *absent* from `xip`. Testing `xip` alone would miss exactly these:
`pg_current_snapshot()` reports `733:733:` with 733 in flight.

The fence is read after the low watermark and before the chunk read, so any transaction invisible to
the chunk's snapshot `S` is also invisible to the earlier fence `S₀` — and by the rule above `S₀`
flags it.

The ordering of steps 1–3 is what makes the pair exhaustive, which is why it is a documented
contract rather than an implementation detail. Over-suppression in the other direction — a
transaction the chunk *did* see being flagged — is harmless: the chunk row is dropped and the
stream event carries the same or a newer value.

Per-connector posture:

| Connector | In-flight set | Why |
|---|---|---|
| PostgreSQL | `pg_current_snapshot()` | Applies the engine's own visibility rule, `xid >= xmax \|\| xip.contains(xid)` — **both** halves, since a lone in-flight transaction sits *at* `xmax` and never appears in `xip` |
| SQL Server | not needed | `fn_cdc_get_max_lsn()` reports what the capture job has *already harvested*, so the watermark lags visibility instead of leading it — the safe direction |
| MySQL | **closed, with `gtid_mode = ON`** | No in-flight *transaction id* exists on a common scale, so a different mechanism is used: the executed-GTID set. See [closing the MySQL window](#closing-the-mysql-window-with-gtid-sets) |
| MariaDB | **open** — ordinal bracket on every release | MariaDB has no GTID set updated after the engine commit: `@@gtid_binlog_pos` (12.3's `Gtid_Binlog_Pos` column) advances at the binlog flush, before it. See [MariaDB notes](@/docs/connectors/mysql.md#mariadb-specific-notes) |

For MySQL, enable `gtid_mode` — see below. On MariaDB, or MySQL without it, snapshot from a quiesced replica or scope
the snapshot with `table_conditions` to rows that are not being written.

#### Closing the MySQL window with GTID sets

The in-flight transaction id is one way to identify what a chunk read could not see. It is not the
only one, and MySQL supports a different one — which is what this connector uses.

The binary log status's file-and-position advances at the binlog **flush** stage, before the InnoDB
engine commit that makes rows visible, and that is what opens the race. `Executed_Gtid_Set` is
updated **after** the engine commit, so a GTID present in it belongs to a transaction whose rows
are already visible. The bracket is therefore a set difference:

- low watermark = `Executed_Gtid_Set` before the chunk read;
- high watermark = the set after it;
- **inside** = the event's GTID is in `high` and not in `low`;
- **after** = its GTID is not in `high`, so it committed once the chunk read had finished.

Both bounds come from the set, deliberately. Mixing them — a set-based lower bound with an ordinal
upper bound — is unsound in a way that is easy to reach: an event inside the ordinal high bound but
absent from `high`'s set committed *after* that read, and suppressing it would discard the newer
value.

This is the mechanism Debezium's read-only incremental snapshot uses, and it requires
`gtid_mode = ON`. The set is the last column of `SHOW MASTER STATUS` (`SHOW BINARY LOG STATUS` on
MySQL 8.4 and later), so it costs no extra round trip.

**How the driver accommodates it.** The bracket decision belongs to the backend rather than to the
driver, because only the backend knows whether its watermark is an ordered coordinate or a set —
and `>` cannot express membership in a GTID set, which is only *partially* ordered.
`IncrementalSnapshotBackend::event_in_bracket` returns `Before`, `Inside` or `After`, defaulting to
the ordinal test so PostgreSQL and SQL Server are unchanged and a third-party backend keeps
compiling.

The binlog coordinate is still carried in the watermark and still orders it, but only to answer a
different question: *has the stream caught up to the high watermark yet, so the chunk can be
emitted?* That is safe on the coordinate, because every GTID in a watermark's set was written to
the binlog before that watermark was read — so a stream past the coordinate has decoded them all.
The GTID set takes no part in ordering.

**Without `gtid_mode`** the watermark's set is empty and the ordinal test applies, with the
residual window described above. An event with no GTID while the watermarks *do* have sets — a
non-transactional or synthetic event — also falls back, rather than being treated as absent from
`high` and deferred past the chunk on no evidence.

#### A complete chunk row suppressed by an incomplete event

Suppression would otherwise trade one gap for another. A PostgreSQL unchanged-TOAST `UPDATE`
omits the large column entirely, so its event is a partial payload (`RowWrite::Merge`) — and a
merge into a row the consumer does not have yet, which is the normal case during a first
snapshot, applies nothing. The chunk row that *did* carry the column has just been suppressed,
so nothing would contain it.

Emitting the chunk row anyway is not the answer: placing its pre-image after a newer event
resurrects every *other* column's stale value, which is strictly worse. Instead the **event is
repaired from the chunk's own image of that row**, arriving as a complete `RowWrite::Replace`,
so the suppression costs nothing.

That is sound where reading the column back out of the table is not, and the difference is the
whole reason it is safe:

- The value does not come from a fresh read. It comes from **this chunk's** `SELECT`, at a
  snapshot whose position the driver knows.
- `unavailable_columns` means the `UPDATE` **did not modify** those columns, so their
  post-event value equals their value at the start of the event.
- The only thing that could have changed a column between the chunk snapshot and the event is
  another transaction — and any such transaction is *also* inside the bracket, so its event has
  already passed through and folded its values into the chunk's image. If it modified the
  column it carried it; if it did not, the chunk value still stands.

So the driver knows every write between the read and the event, which is exactly what an
out-of-band read does not. The chunk row doubles as a shadow image for this purpose, updated by
each in-bracket event, so a later event that omits a column an earlier one wrote is filled with
the *new* value rather than the pre-snapshot one.

Only columns the chunk actually read are filled, and only for that key's own row. An event for a
key outside the current chunk passes through untouched — no chunk row is being suppressed for
it, so nothing is lost and nothing may be invented. An event *past* the high watermark is
likewise left alone: the chunk is delivered before it, so the consumer has the row and a merge
is the correct thing to apply. If a column genuinely cannot be filled — a schema change inside
the chunk window naming a column the table no longer has — the driver logs a WARN with the table,
key and columns rather than staying silent.

An event **past** the high watermark is not suppressed: it committed after the `SELECT`, so
the chunk row is its base state, and the chunk must go out **at** the high watermark, ahead of
it. rustcdc reads the log in batches, and one batch can straddle the watermark (an event at LSN
900 and one at 1200 together), so such a batch is split at the first event past the watermark:
head, chunk, tail. Otherwise the chunk's older value would land on top of the newer one.

While the tail is held back the driver reports **no** durable position, because the inner
stream has already consumed events the consumer has not been given; the snapshot rows in
between become non-persistent barrier entries and the held-back events carry the position
forward with their own offsets a moment later.

The keyset cursor is persisted **inside the checkpoint offset**, the same atomic, fsynced,
checksummed record as the stream position, because a chunk cursor means something only next to
the stream position it was captured against. A restart resumes at the chunk boundary rather than
re-reading the table.

The cursor advances only once a chunk has been fully handed to the consumer, never when it is
read, so a restart re-reads at most one chunk and never skips one.

#### A re-snapshot must not look like a replay

A snapshot row's offset is row-derived, so the offset also carries
`IncrementalSnapshotState::generation`; a re-requested table is a new generation and is not
deduplicated as a replay by the idempotency guard. The generation advances on every request and
across a stop — a stop discards the table list, so a later request would otherwise
restart at generation 0 and collide with the run it abandoned. A chunk re-read after a
mid-snapshot reconnect keeps its generation and is still deduplicated, so the guard keeps doing
what it exists for. The generation is persisted, so the offsets stay stable across a restart.

Tables can be added to a running snapshot with
`CdcRuntime::request_incremental_snapshot` — see
[on-demand snapshots](@/docs/config-reference.md#on-demand-snapshots). Because such a table is not
in the static config, the driver also **adopts unfinished tables from the checkpoint** on startup:
the config is the initial set, the checkpoint is the record of work actually in flight, and
without that a runtime request would look honoured and then silently stop at the next restart.

This algorithm is implemented **once**, in `IncrementalSnapshotDriver`. A connector supplies
only the database-specific half through `IncrementalSnapshotBackend`: the position type, the
watermark query, the in-flight transaction set, the chunk read, event position extraction, and
the offset encoding. The three
built-in connectors go through that interface, and so can yours — see
[Incremental snapshot for a custom source](@/docs/api.md#incremental-snapshot-for-a-custom-source).

## How does each source connector work? {#source-specific-notes}

### PostgreSQL

A PostgreSQL stream opens **two** connections, for two different jobs: `tokio-postgres` for
ordinary SQL (slot and publication introspection, snapshot chunk reads, catalog lookups), and
rustcdc's own replication client for the WAL stream. A blocking snapshot adds a third, the
**anchor**, whose exported snapshot every chunk read imports, so the snapshot stays at one point
in time across failed chunks. Both derive their TLS configuration from
the same `TransportConfig`, so they cannot disagree about what they verify or whether they are
encrypted.

#### WAL transport

`WalTransport::StreamingReplication` (the default) runs `START_REPLICATION ... LOGICAL` over the
streaming replication protocol — the mechanism PostgreSQL's own subscribers and `pg_recvlogical`
use. The server pushes WAL as it is written, and progress is reported back with Standby Status
Updates.

- rustcdc implements the wire protocol itself (`source::postgres::wire`): startup, the TLS
  upgrade, SCRAM-SHA-256 / MD5 / cleartext authentication, the `CopyBoth` loop, and feedback.
  `tokio-postgres` exposes no `CopyBoth` or replication-mode API, so the protocol is
  unreachable through it; the published crate that does implement it declares `rustls` without
  `default-features = false`, which would force `aws-lc-rs` on every PostgreSQL-only build that
  a dependent could not opt out of.
- On PostgreSQL 14+ `proto_version '2'` with `streaming 'on'` is negotiated (unless
  `stream_in_progress_transactions = false`), otherwise `proto_version '1'`. The client holds a
  streamed transaction until `Stream Commit` and drops it on `Stream Abort`, so the decoder only
  ever sees committed v1-shaped transactions. v3 two-phase messages are never requested, and
  the decoder rejects them rather than silently mishandling them.
- Framing is **buffered**, and a poll's time budget wraps only the socket fill, never frame
  decoding. Reading fields straight off the socket under a timeout is not cancel-safe: a budget
  expiring between a message's tag and its payload discards bytes that have already left the
  kernel, and every later read is then misaligned — a permanent, silent desynchronisation.
- A poll blocks for the **first** record, then takes only what is already buffered. Waiting the
  full budget once data has arrived would make every record wait for the last one, turning a
  push transport back into a polling one.
- `confirm_lsn` sends its Standby Status Update immediately when the position advances rather
  than deferring to the status interval. `confirmed_flush_lsn` is what releases WAL, and that is
  the one thing a replication slot must not sit on.
- A **heartbeat** sends the status update when one is due and no poll is reading the socket.
  The runtime polls, then waits on the sink; without it a sink stalled past
  `wal_sender_timeout` ends the connection. It reports the durable position only, so the
  commit barrier is untouched, and holds the stream weakly so it ends with it.

`WalTransport::SqlPeek` reads the same slot with `pg_logical_slot_peek_binary_changes` over an
ordinary connection. It needs neither the `REPLICATION` role attribute nor a direct connection,
which makes it the fallback where those cannot be arranged — at a real cost:

- the peek is **non-consuming**: `pg_logical_slot_get_changes_guts` begins reading at the slot's
  `restart_lsn` on every call and only *emits* past `confirmed_flush_lsn`, so each poll re-reads
  from the slot's restart point rather than continuing. A long-running transaction on the source
  pins `restart_lsn` and widens that span, so it is worth watching against `pg_current_wal_lsn()`
  — though how expensive the re-read becomes depends on whether that WAL is still cached, which
  [measured performance](@/docs/reliability-testing.md#measured-performance) does not settle
- delivery latency is bounded by the poll interval rather than pushed by the server. On a
  small backlog with no long-running transaction `SqlPeek` measures a *lower* p50 than
  streaming; its cost is the re-scan, which grows with the gap between `restart_lsn` and
  `confirmed_flush_lsn` that the source's workload sets. See
  [measured performance](@/docs/reliability-testing.md#measured-performance)
- each poll is bounded by a server-side `statement_timeout` so the connection is always returned
  to a ready state, and a poll that exceeds its budget **halves** the decode window rather than
  repeating identical work. A timed-out peek is explicitly *not* reported as an idle slot — the
  opposite is true — so it can never be mistaken for permission to advance the slot
- startup repairs a checkpoint sitting ahead of `confirmed_flush_lsn` with
  `pg_replication_slot_advance`. Streaming replication needs no equivalent, because the resume
  LSN is a `START_REPLICATION` parameter — and attempting it there would fail anyway, since
  PostgreSQL refuses to advance a slot an active walsender holds

The two transports share the decoder, event construction, table filtering and checkpointing;
only the route the bytes take differs, and `SqlPeek` always negotiates `proto_version '1'`.
`tests/postgres_wal_transport_parity_integration.rs` captures one workload through both and
asserts the resulting events, each change's LSN included, are identical, so their checkpoints
are interchangeable. On either transport the slot advances only with durable commit progress,
and startup detects a slot and checkpoint that diverge.

A server error is classified by its SQLSTATE on every connection: `28…` is `AuthFailed`,
`42704` (a dropped slot or publication) `SlotNotFound`, `53…` `QuotaExceeded`, a broken
connection or a server shutting down `NetworkTransient`. The first two are not retried.

### MySQL / MariaDB

- runtime tracks binlog or GTID progress through checkpoint offsets
- resume behavior depends on retained binlog/GTID history
- `binlog_transaction_compression` is read transparently; events unpacked from a
  `Transaction_payload_event` resume at the payload's end position, since they have none of
  their own — see [the config reference](@/docs/config-reference.md#binlog-transaction-compression)
- MariaDB-specific event types (160–164) are handled explicitly rather than skipped: the GTID
  event is decoded, and an encrypted binlog is a hard error rather than an apparently empty one

### SQL Server

- runtime tracks CDC progression via source-specific offset surfaces
- capture correctness depends on SQL Server CDC retention and job health
- one LSN window is read across every capture instance, and the window advances only after the
  whole window has been read — so `max_events_per_poll` truncating one instance costs a retry,
  not a gap
- each capture instance is read from its own capture floor, so enabling CDC on a new table
  while the stream is running is a normal operation rather than a retention error

## How can rustcdc be extended? {#extension-points}

Through typed interfaces:

- `Source` for capture connectors the crate does not ship, driven via `register_source`
- `IncrementalSnapshotBackend` for non-blocking DBLog snapshots on a custom source
- `Checkpoint` for offset persistence backends
- `SchemaHistory` for schema state persistence
- `SinkAdapter` for sink-side delivery adapters; `BoxedSink` for type-erased storage; `FanOutSinkAdapter` for concurrent multi-sink fan-out
- WASM transform ABI for sandboxed transform logic

## Observability

The runtime exposes its state through admin snapshots, Prometheus-style metrics and
structured log fields.

## What delivery does the library guarantee? {#delivery-guarantees}

### At-least-once at the `commit_ack` boundary {#at-least-once-boundary}

The runtime guarantees **at-least-once delivery** between the source connector and the
consumer:

1. Events are polled from the source and buffered in `CommitBarrier`.
2. The consumer calls `runtime.commit_ack(token)` after writing all events in the acknowledged batch to the destination.
3. The runtime persists the checkpoint and then calls `stream.confirm_lsn(...)` when the connector supports source-side confirmation.
4. **Failure window**: if source confirmation fails (network partition, connector restart), the source may replay events already delivered to the consumer.

Consumers **must** tolerate duplicate delivery. Acknowledge only after the destination write
is durable; a later ack widens the replay window, never loses data.

### How can a consumer absorb duplicates? {#idempotent-consumer-design-patterns}


- **Event deduplication table**: maintain a `processed_lsn` / `event_id` set in the destination and skip rows already present.
- **Upsert by primary key**: for row-level CDC, use INSERT … ON CONFLICT DO UPDATE semantics so replaying the same row is idempotent.
- **Outbox pattern**: pair rustcdc with a transactional outbox in the destination; the outbox write and the commit become one transaction.
- **Sequence-gated apply**: checkpoint the last-applied LSN in the destination table; skip events with `lsn ≤ last_applied`.

### Exactly once {#exactly-once-patterns}

The `commit_ack` boundary itself is at-least-once. Exactly-once comes from the destination: a
sink that commits its records and its position together (the server's transactional Kafka,
Snowflake and Iceberg sinks, see [delivery contracts](@/docs/concepts.md#3-delivery-contracts)),
or a consumer that deduplicates by position or upserts by key. Writing to two destinations at
once needs both durable before `commit_ack`; a failure in either leaves the batch to replay.

## Related documentation

- [API guide](@/docs/api.md)
- [Library configuration reference](@/docs/config-reference.md)
- [Schema evolution](@/docs/schema-evolution.md)
- [Reliability testing](@/docs/reliability-testing.md)
- [Embedded pipeline operations](@/docs/embedded-operations.md)
- [Troubleshooting](@/docs/troubleshooting.md)
