+++
title = "Architecture"
description = "How rustcdc orders delivery and checkpoints, how snapshots join the live stream without losing or reverting a row, and how it reads each database's log."
weight = 25

[extra]
seo_title = "CDC architecture: checkpoints and snapshots"
+++

rustcdc reads a database's change log, hands events to a sink in batches, and saves its position
only after the sink has accepted them. Only then does it tell the database that it may discard the
log. This page explains that order, how snapshots join the stream, and where you can extend it.

## How does an event reach the sink and the checkpoint? {#system-overview}

1. A source connector reads a snapshot row or a log record.
2. The runtime turns it into an `Event` and applies the transforms.
3. The sink receives a batch and flushes it.
4. The acknowledgement (`AckToken`) reaches the commit barrier.
5. The checkpoint is saved.
6. The position is confirmed to the source.

A crash between any two steps repeats events. It does not lose them.

## Where is each part in the code? {#component-map}

Under `crates/rustcdc/src/`:

| Directory | Part |
|---|---|
| `core/` | Runtime, events, commit barrier, errors, health |
| `source/` | Connectors and the incremental snapshot driver |
| `checkpoint/`, `schema_history/` | State traits and their file and in-memory stores |
| `transform/`, `outbox/`, `wasm/` | Transforms and the WASM sandbox |
| `codec/`, `sink/`, `pipeline/` | Encodings, the sink trait, table routing |
| `testkit/`, `fault_injection/` | Conformance and fault-injection harnesses |

`crates/rustcdc-server/src/` adds configuration, sinks, state backends and the admin API.

## What does the runtime guarantee? {#safety-invariants}

1. The checkpoint does not move without an acknowledgement.
2. The source is never told of a position past the checkpoint.
3. A restart begins at the saved checkpoint.
4. A batch that was not acknowledged is delivered again.
5. A saved checkpoint does not move the stream position backwards.

`FileCheckpoint` enforces the last rule for any connector and names both positions when it refuses.
What it can compare depends on the source:

| Source | Compared |
|---|---|
| MySQL / MariaDB by file and position | Binlog file number, then position |
| MySQL by GTID | Nothing: coordinates differ between servers, and the GTID set resumes the stream |
| SQL Server | The commit LSN |
| PostgreSQL | Only that the LSN is not zero: transactions arrive in commit order, so an LSN can be lower than the one before |
| Snowflake | The end of the window |
| Any other | Nothing |

A stream whose tables are quiet saves its position at most every 30 seconds, so the log's retention
does not overtake it.

## How do snapshots hand off to the stream? {#snapshot-and-stream-handoff}

### Blocking snapshot, then handoff

The tables are read first. Streaming then starts from a position taken before the read, so a change
made meanwhile is delivered too. Nothing streams until the snapshot is complete.

### Incremental snapshot (DBLog watermarks)

Tables are read in chunks while the stream continues. It writes nothing to the source. For each
chunk the driver:

1. reads the log position, the **low watermark**;
2. notes which transactions are still in flight;
3. reads `chunk_size` rows by primary key;
4. reads the log position again, the **high watermark**;
5. follows the stream up to the high watermark and remembers the key of each change that the read
   could not have seen;
6. delivers the chunk without those keys, before any later change.

The newer value therefore always wins. The cursor is part of the checkpoint and moves after a chunk
has been handed over, so a restart reads at most one chunk again.

#### The low watermark is not the whole bracket

A transaction reaches the log slightly before other sessions can see its rows. A chunk read in that
gap returns the old row, while the change lies *below* the low watermark. Comparing positions
alone would deliver the old value last. Each connector closes the gap differently:

| Connector | How |
|---|---|
| PostgreSQL | Closed. `pg_current_snapshot()` between the watermark and the read says which transactions the read cannot see: `xid >= xmax`, or `xid` in `xip` |
| MySQL with `gtid_mode = ON` | Closed, by [comparing GTID sets](#closing-the-mysql-window-with-gtid-sets) |
| MySQL without GTID mode | **Open** |
| MariaDB | Closed. The chunk is read in a consistent read view, and the low watermark is the binlog position the server opened that view at |
| SQL Server | Not affected: its watermark is what the capture job has already harvested, which lags behind visibility |

Where the gap is open, snapshot from a replica that receives no writes, or limit the snapshot with
`table_conditions` to rows that are not being written. Otherwise a row changed during its chunk's
read can arrive with its older value last.

#### Closing the MySQL window with GTID sets

MySQL adds a transaction to `Executed_Gtid_Set` after its rows are visible. rustcdc reads the set
before and after the chunk. A change whose GTID is in the second set and not in the first overlapped
the read, and its row is left out of the chunk. A change in neither set came later and is delivered
after the chunk. The binlog position only tells when the stream has caught up.

#### A complete chunk row suppressed by an incomplete event

A PostgreSQL `UPDATE` can omit a large column that it did not change. If its row is also left out of
the chunk, nobody would deliver that column. The driver fills the event from the chunk's own copy of
the row, which every overlapping change has updated. A column it cannot fill, because the table's
schema changed meanwhile, stays listed in `unavailable_columns` and is logged.

#### A re-snapshot must not look like a replay

A snapshot row has no log position, so its offset is a digest of the table and the key under a
secret in the checkpoint. The digest does not reveal the key. It includes a generation number that
rises with each requested snapshot, so a row read again on request is not dropped as a duplicate,
while a chunk repeated after a reconnect is.

Tables can be [added while the pipeline runs](@/docs/config-reference.md#on-demand-snapshots). The
checkpoint records them, so they survive a restart.

## How does each source connector work? {#source-specific-notes}

### PostgreSQL

One connection runs ordinary SQL and a second one reads the log. A blocking snapshot holds a third,
whose exported snapshot every chunk uses. All of them use the same `TransportConfig`.

#### WAL transport

`StreamingReplication`, the default, uses `START_REPLICATION … LOGICAL`: the server pushes changes
as they are written. It needs the `REPLICATION` attribute and a direct connection.

- rustcdc implements this protocol itself, because `tokio-postgres` has no replication mode. It
  authenticates with SCRAM-SHA-256, MD5 or, over TLS, a cleartext password, and has no channel
  binding.
- On PostgreSQL 14 and later a large transaction is streamed while it runs. rustcdc holds it back
  until its commit and drops it on a rollback.
- Prepared transactions are decoded at `COMMIT PREPARED`.
- While the sink is slow, a heartbeat keeps the connection open. It reports only the saved position.

`SqlPeek` reads the same slot with ordinary queries, for a role without `REPLICATION` or a connection
through a pooler. Every poll reads the log again from the slot's `restart_lsn`, and latency depends on
the poll interval ([measurements](@/docs/reliability-testing.md#measured-performance)). It does not
stream large transactions.

You can switch between them: `tests/postgres_wal_transport_parity_integration.rs` captures one
workload through both and compares every event and position.

### MySQL / MariaDB

rustcdc connects as a replica and resumes by file and position, or by GTID set on MySQL. Compressed
transactions are read transparently; their rows
[share one position](@/docs/config-reference.md#binlog-transaction-compression). An encrypted MariaDB
binlog event is an error.

### SQL Server

rustcdc polls the CDC change tables of every capture instance over one LSN window and moves on only
when the whole window has been read. A capture instance added while the stream runs is picked up.
Latency includes the capture job's own delay.

## How can rustcdc be extended? {#extension-points}

| Trait | For |
|---|---|
| `Source` | A database rustcdc does not read ([writing a source](@/docs/source-sdk.md)) |
| `IncrementalSnapshotBackend` | [Incremental snapshots](@/docs/api.md#incremental-snapshot-for-a-custom-source) on such a source |
| `SinkAdapter` | A destination ([writing a sink](@/docs/adapter-sdk.md)) |
| `Checkpoint`, `SchemaHistory` | Your own state store |
| `Transform`, `AsyncTransform` | Your own logic in Rust; a [WASM module](@/docs/transforms.md) in any language |

## What delivery does the library guarantee? {#delivery-guarantees}

At least once. Call `commit_ack` only when the destination has stored the batch: too late repeats
events, too early loses them. If confirming the position to the source fails, the source may send
events again.

### How can a consumer absorb duplicates? {#idempotent-consumer-design-patterns}

- **Write by key**: `INSERT … ON CONFLICT DO UPDATE`, so a repeated row changes nothing.
- **Store the position with the data**: save it in the destination's own transaction and compare on
  restart. The server's Snowflake and Iceberg sinks do this, and its transactional Kafka sink
  commits the checkpoint with the records ([delivery contracts](@/docs/concepts.md#3-delivery-contracts)).
- **Keep a table of processed event ids** where neither is possible.

With two destinations, acknowledge only when both have stored the batch.
