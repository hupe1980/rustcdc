+++
title = "PostgreSQL connector"
description = "Capture PostgreSQL changes with rustcdc over logical replication: slot, publication, REPLICA IDENTITY, TOAST, failover, cloud setup, WAL and errors."
weight = 51

[extra]
seo_title = "PostgreSQL CDC with logical replication"
+++

rustcdc captures PostgreSQL changes through logical replication: it reads every committed row change
from a replication slot with the built-in `pgoutput` plugin. It needs a role with `REPLICATION`, a
publication, a slot and, before PostgreSQL 19, `wal_level = logical`. No extension or trigger is
needed.


## 1. Overview

### What is captured

| Change | Captured | Notes |
|---|---|---|
| `INSERT` | yes | Full row |
| `UPDATE` | yes | New row. The old row needs [replica identity](#replica-identity) `FULL` |
| `DELETE` | yes | Key columns only, unless replica identity is `FULL` |
| `TRUNCATE` | yes | |
| Column types | yes | In every row's `shape`; see [declared column types](#declared-column-types) |
| Rows applied by a replication peer | yes | Left out with [`origin = "none"`](@/docs/config-reference.md#origin) (PostgreSQL 16+) |
| Logical decoding messages | opt-in | [`capture_logical_messages`](@/docs/config-reference.md#capture-logical-messages) |
| DDL statements | no | A new or retyped column arrives as a schema event, without the statement |

### Minimum requirements

| Requirement | Value |
|---|---|
| PostgreSQL | 15–19 are tested ([supported versions](@/docs/supported-versions.md)). Older releases are neither refused nor tested |
| `wal_level` | `logical` before PostgreSQL 19; the default `replica` is enough from 19 |
| Privileges | `REPLICATION`, and `SELECT` on the captured tables |


## 2. How the connector works

### Initial snapshot

Existing rows are read only when you name tables in `snapshot_tables`, or with
`rustcdc run --snapshot-table schema.table`. The connector reads each table by primary key at one
point in time, emits a `read` event per row, and then streams from the slot's position.

- A change committed shortly before the snapshot can arrive twice: as a `read` row, and again from
  the stream.
- The snapshot uses one extra connection and holds back vacuum while it runs. If that connection is
  ended, usually by `idle_in_transaction_session_timeout`, the snapshot continues at a later point
  and logs a WARN; more rows can then arrive twice.
- A restart resumes at the last chunk. A checkpoint written in the middle of a snapshot can be read
  only by the same rustcdc version.
- WAL accumulates on the primary until the snapshot has finished.

### Incremental snapshot (non-blocking)

`[incremental_snapshot]` reads tables in chunks while the stream runs. Prefer it for large tables,
because the slot keeps advancing:

```toml
[incremental_snapshot]
tables     = ["public.orders", "public.customers"]
chunk_size = 5000
```

It writes nothing to the source. A row that changes while its chunk is read is delivered from the
stream, not with a stale value. A column added while the snapshot runs is in the chunks read after
it. A restart resumes from the checkpoint. It cannot be combined with `snapshot_tables`.

The next chunk waits while a delivered transaction is not visible to new reads yet, as when its commit
waits for a synchronous standby. *Limit:* after a reconnect the connector no longer knows which
transactions it delivered before, so a chunk can then show a row's old value after its change, until
the row changes again.

### What a snapshot reads

Both kinds of snapshot read what the publication publishes, so a snapshot and the stream show the same
rows and columns:

- **Column list and row filter** of the publication apply. The column list must contain the primary
  key, or the snapshot refuses to start.
- **Generated columns** are read only when the publication publishes them, which needs PostgreSQL 18.
- **A partition** follows its own entry in the publication or that of its partitioned table.
- **A table with inheritance children** gives only its own rows, because the children's changes arrive
  under their own names. Snapshot each child as a table of its own; a WARN names the parent. A
  TimescaleDB hypertable keeps its rows in such children.

A table that is not in the publication is read whole.

### WAL transport — how the stream is read

| `wal_transport` | Mechanism | Use it |
|---|---|---|
| `"streaming_replication"` (default) | The server pushes WAL over a replication connection | Always, unless the next row applies |
| `"sql_peek"` | Polls `pg_logical_slot_peek_binary_changes()` over SQL | When the connection must go through a transaction-pooling proxy, or the server allows only SCRAM with channel binding |

Both need the `REPLICATION` attribute. `sql_peek` is slower: latency depends on
`stream_poll_interval_ms`, and while a long transaction is open on the source every poll reads the WAL
since its start again. A poll reads on from the confirmed position, so confirm each batch: once
`max_events_per_poll` changes are unconfirmed, polls return nothing new. rustcdc logs a warning when
it is selected.

While the sink is slow, the connector reports its checkpointed position every 6 s to keep the
connection open. A `wal_sender_timeout` below 10 s can still end it.

`transport.mode = "tls"` is enforced: against a server with `ssl = off` the connection fails.

### Large transactions

A transaction larger than the server's `logical_decoding_work_mem` (64 MB by default) is streamed to
the connector while it runs, instead of being written to the primary's disk and sent after the commit.
**Nothing reaches the sink before the commit**, and rows that are rolled back are dropped.

| | `stream_in_progress_transactions = false` | `true` (default) |
|---|---|---|
| While a large transaction runs | The primary spills it to its disk | The connector holds it |
| 300 000 updates held open 21 s: last row at Kafka | 8.5 s after the commit | 8.0 s after the commit |
| `pg_stat_replication_slots` | `spill_txns`, `spill_bytes` grow | `stream_txns`, `stream_bytes` grow |

The times are one `cargo xtask pipeline-bench` run each, on 14 November 2026 with rustcdc 0.23.0 on an Apple M4 Pro.

**Before the commit** the connector holds up to `stream_buffer_memory_bytes` (64 MiB) in memory and
moves larger transactions to files in `stream_spill_directory` (the system temporary directory by
default). With a read-only root filesystem, mount a volume there. A full disk stops the pipeline;
nothing is lost.

**After the commit** it holds up to `transaction_buffer_bytes` (256 MiB of estimated serialized size)
of the transaction's events. A larger transaction is released in parts, and its early events have
`total_events: null` (`0` in Avro and Protobuf). Under `sql_peek` such a transaction stops the stream
with an error instead.

A crash in the middle of a transaction does not repeat the events already checkpointed. The exception:
if you changed the table lists, the publication or `capture_logical_messages` meanwhile, the
transaction is replayed as a whole and a WARN says so.

PostgreSQL still spills when `sql_peek` is used, and for transactions whose rows carry large TOASTed
values. To see whether it does:

```text
rate(rustcdc_replication_slot_spill_bytes_total[15m]) > 0
```

An open transaction is shown in `/status` under `source.open_transaction` and in the
[console](@/docs/console.md):

<picture>
  <source srcset="../../../console/streaming-health-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="../../../console/streaming-health-light.webp" alt="A transaction streaming in before its commit: 2.1M changes so far, open for 4 min, 1.3 GB held on disk" width="1280" height="800" loading="lazy">
</picture>

### Offset / LSN

The checkpoint stores a WAL position (LSN) such as `0/1B2C3D4E`. After a restart PostgreSQL sends
every transaction committed after it. The connector refuses to start when:

- the checkpoint is past the end of the server's WAL, because the server was restored to an earlier
  point or is a different one;
- `create_replication_slot_if_missing` had to create a slot although a checkpoint exists.

**Not detected:** a slot that was dropped and recreated by hand or advanced by another client, and a
restored server whose WAL has grown past the checkpoint again. Changes in between are skipped without
an error, so never drop the slot of a stopped pipeline you want to resume.

### Declared column types

Column values are text, and every row carries its table's column types in `shape`; see
[schema evolution](@/docs/schema-evolution.md#every-row-carries-its-shape). Types are written as
PostgreSQL prints them, such as `numeric(12,4)`, and enums, domains and extension types keep their
names. A row written before an `ALTER COLUMN … TYPE` carries its old type.

**Limit:** nullability and the key come from the catalogue at the last read, not from the row's
position in the stream.

### How values are written

The text of a value does not depend on server or role defaults, and is the same in snapshot and stream:

| Type | Format |
|---|---|
| Date | `2024-01-02` |
| `timestamptz` | UTC with offset: `2024-01-02 03:04:05.123456+00` |
| `interval` | PostgreSQL style |
| `bytea` | `\x…` hex |
| `real`, `double precision` | Enough digits to round-trip |

### Logical decoding messages — the table-free outbox

`pg_logical_emit_message()` writes an application event into the WAL inside your transaction, so the
row and the event commit together without an outbox table:

```sql
BEGIN;
INSERT INTO orders (id, total) VALUES (1, 42.50);
SELECT pg_logical_emit_message(true, 'outbox', '{"kind":"OrderPlaced","id":1}');
COMMIT;
```

With [`capture_logical_messages = true`](@/docs/config-reference.md#capture-logical-messages) it arrives
as an `op = "message"` event under the table `<prefix>__messages`, in commit order. The message exists
only in the WAL, so the consumer has to store it.

### Replica identity

`REPLICA IDENTITY` decides how much of the old row `UPDATE` and `DELETE` events contain:

| Setting | `before` of an UPDATE | `before` of a DELETE |
|---|---|---|
| `DEFAULT` | Key columns, only when the key changed or is stored out of line | Key columns |
| `USING INDEX` | Indexed columns, only when one changed | Indexed columns |
| `FULL` | All columns | All columns |
| `NOTHING` | PostgreSQL refuses the `UPDATE` | PostgreSQL refuses the `DELETE` |

```sql
ALTER TABLE public.orders REPLICA IDENTITY FULL;
```

`FULL` increases the WAL volume. A column missing from `before` was not sent; that does not mean it was
`NULL`.

### Unchanged TOAST columns (partial after-images)

When an `UPDATE` does not touch a large value stored out of line (TOAST), PostgreSQL does not send it.
Under `REPLICA IDENTITY FULL` the connector fills it in from the old row. Otherwise the column is
missing from `after` and listed in `unavailable_columns` (`before_unavailable_columns` for `before`).
**It is not `NULL`**: consumers must not write listed columns. See
[partial row images](@/docs/concepts.md#partial-row-images-unchanged-toast).

If the sink cannot handle partial rows, let the connector read the missing values:

```toml
[source.postgres]
reselect_unavailable_columns = true
```

This costs one `SELECT` per affected event and returns the current value, not the value at the time of
the change. See [its limits](@/docs/config-reference.md#reselect-unavailable-columns).


## 3. Setting up PostgreSQL

### Step 1 — enable logical replication

On PostgreSQL 19 and later no change is needed: the server enables logical decoding when the slot is
created. Before 19, set this in `postgresql.conf` and **restart** the server; a reload is not enough:

```ini
wal_level             = logical
max_replication_slots = 4     # one per pipeline
max_wal_senders       = 4     # one per pipeline
```

`SHOW wal_level;` must then return `logical`.

### Step 2 — create a replication user

```sql
CREATE USER cdc_user WITH REPLICATION LOGIN PASSWORD 'changeme';

GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT SELECT ON TABLES TO cdc_user;
```

`ALTER DEFAULT PRIVILEGES` covers only tables created later by the role that runs it. Do not grant
`SUPERUSER`.

### Step 3 — configure `pg_hba.conf`

Name the database. The keyword `replication` matches physical replication only:

```
# TYPE   DATABASE   USER       ADDRESS         METHOD
host     mydb       cdc_user   10.0.0.0/24     scram-sha-256
```

Reload with `SELECT pg_reload_conf();`.

### Step 4 — create the publication

The connector does not create publications. The publication must exist before it starts:

```sql
CREATE PUBLICATION cdc_pub FOR TABLE public.orders, public.customers;

-- or, as superuser:
CREATE PUBLICATION cdc_pub FOR TABLES IN SCHEMA public;   -- PostgreSQL 15+
CREATE PUBLICATION cdc_pub FOR ALL TABLES;
```

For partitioned tables, changes are published under the name of the partition unless the publication
has `publish_via_partition_root = true`. Your include list must use the published names.

### Step 5 — set replica identity (optional but recommended)

Needed for full old rows in updates and deletes. PostgreSQL refuses updates and deletes on a published
table without a primary key until it has a replica identity.

```sql
ALTER TABLE public.orders    REPLICA IDENTITY FULL;
ALTER TABLE public.customers REPLICA IDENTITY FULL;

-- every table in a schema
DO $$
DECLARE r RECORD;
BEGIN
  FOR r IN SELECT tablename FROM pg_tables WHERE schemaname = 'public' LOOP
    EXECUTE format('ALTER TABLE public.%I REPLICA IDENTITY FULL', r.tablename);
  END LOOP;
END $$;
```

### Step 6 — create the slot and validate

Slot names are unique in the whole server. Create the slot in the captured database:

```sql
SELECT pg_create_logical_replication_slot('cdc_slot', 'pgoutput');
-- PostgreSQL 17+, for failover:
-- SELECT pg_create_logical_replication_slot('cdc_slot', 'pgoutput', false, false, true);
```

Then run [`rustcdc doctor pipeline`](@/docs/operations.md#doctor-pipeline). It checks the role, the slot,
and that the include list, the publication and the replica identities fit together. To look at the
publication yourself:

```sql
SELECT schemaname, tablename, attnames, rowfilter
FROM pg_catalog.pg_publication_tables
WHERE pubname = 'cdc_pub'
ORDER BY schemaname, tablename;
```

Snapshots need a primary key on every table and exact table names, not patterns.


## 4. Cloud databases

rustcdc checks at startup that the role has the `REPLICATION` attribute, is a superuser, or on RDS and
Aurora is a member of `rds_replication`.

### Amazon RDS for PostgreSQL

1. Set `rds.logical_replication = 1` in the parameter group and restart.
2. Grant replication: `GRANT rds_replication TO cdc_user;`

### Azure Database for PostgreSQL — Flexible Server

```bash
az postgres flexible-server parameter set \
  --resource-group mygroup --server-name myserver --name wal_level --value logical
az postgres flexible-server restart --resource-group mygroup --name myserver
```

Then, as the administrator: `ALTER ROLE cdc_user WITH REPLICATION;`

### Cloud SQL for PostgreSQL (GCP)

```bash
gcloud sql instances patch myinstance --database-flags cloudsql.logical_decoding=on
```

Then, as a `cloudsqlsuperuser` member: `ALTER USER cdc_user WITH REPLICATION;`

Whether a slot survives a failover depends on the service and its version. Ask your provider, and run
`doctor pipeline` after every failover.


## 5. Supported topologies and HA

### Primary + replicas (streaming replication)

rustcdc captures from the primary; `source.require_primary` rejects a standby by default. To keep the
slot across a failover (PostgreSQL 17+):

1. Create the slot with the failover flag (step 6) and set `failover_slot = true`. Startup then refuses
   a slot without the flag; it never converts one.
2. On the primary, list the standby's physical slot in `synchronized_standby_slots`. Decoding waits for
   every listed slot, so an unavailable standby can stall capture.
3. On the standby, set `primary_slot_name`, `hot_standby_feedback = on`, `sync_replication_slots = on`
   and a database name in `primary_conninfo`. PostgreSQL 17 and 18 also need `wal_level = logical` there.
4. Run the [failover checks](@/docs/operations.md#doctor-failover) against both servers.

Synchronisation is asynchronous. Before promoting, check that the copy on the standby is `synced`, not
temporary, and not behind the checkpoint:

```sql
SELECT slot_name, synced, temporary, invalidation_reason, confirmed_flush_lsn
FROM pg_replication_slots
WHERE failover AND slot_name = 'cdc_slot';
```

Without a failover slot, a failover needs a new slot **and a new snapshot**; see
[lost source](@/docs/runbook.md#9-disaster-recovery).

### Multiple pipelines against the same database

Give each pipeline its own `replication_slot_name`. Two pipelines that take turns on one slot lose
changes. A publication can be shared.


## 6. WAL disk space

A slot makes PostgreSQL retain WAL until the pipeline has confirmed it. **A stopped pipeline can fill the
primary's disk.**

```sql
SELECT slot_name, active, wal_status,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal
FROM pg_replication_slots;
```

- Alert on `rustcdc_replication_slot_lag_bytes`. While the pipeline is stopped it reports nothing, so
  also monitor the server.
- Set `max_slot_wal_keep_size`, for example `10GB`. PostgreSQL then invalidates the slot instead of
  filling the disk, and the pipeline needs a new snapshot.
- Drop the slot of a retired pipeline: `SELECT pg_drop_replication_slot('cdc_slot');`

A quiet database does not retain WAL while the pipeline runs: the connector advances an idle slot every
`slot_idle_advance_interval_ms` (30 s by default).

### An invalidated slot

| Server setting | Invalidates the slot when | `invalidation_reason` (17+) |
|---|---|---|
| `max_slot_wal_keep_size` | It retains more WAL than the limit | `wal_removed` |
| `idle_replication_slot_timeout` (18+) | It was inactive for longer than the timeout | `idle_timeout` |

`RUSTCDCReplicationSlotUnreserved` fires while the slot can still be saved. Once it is lost, the stall
cause is `source_position_lost` and the process waits for an operator; follow the
[runbook](@/docs/runbook.md#slot-invalidated). Under `sql_peek` the slot is inactive between polls, so keep
`idle_replication_slot_timeout` well above the poll interval.

### A publication that covers less

`ALTER PUBLICATION` puts no message into the stream; the changes are simply missing. The connector
compares the publication at every slot sample and stops with `SourceErrorKind::SchemaMismatch` when a
captured table left the publication, an operation is no longer published, or a captured table got a new
or different row filter. Restore the publication and snapshot what was missed, or restart to accept it.

Limits:

- Events are delivered for up to one sample interval after the change.
- A change made while no stream runs is not detected.
- Renaming a column used in a row filter also stops the stream.
- A narrowed column list does not stop it; it arrives as a schema change.


## 7. Configuration reference

```toml
[source]
require_primary = true           # reject startup if connected to a replica (default: true)

[source.postgres]
# Connection
host     = "localhost"                       # required
port     = 5432                              # required
user     = "cdc_user"                        # required
password = { env = "POSTGRES_PASSWORD" }     # required
database = "mydb"                            # required
conn_timeout_secs = 10

# Replication identifiers (both required)
publication_name      = "cdc_pub"       # name of the PostgreSQL publication
replication_slot_name = "cdc_slot"      # name of the replication slot

# Slot lifecycle
create_replication_slot_if_missing = false   # true only for first-time provisioning / ephemeral envs
failover_slot                      = false   # PostgreSQL 17+ required for failover slots
slot_idle_advance_interval_ms      = 30000   # idle slot advance; 0 disables (not recommended)
# slot_state_sample_interval_ms    = 15000   # slot lag/wal_status sample; defaults to the idle-advance cadence

# WAL transport
wal_transport = "streaming_replication"   # streaming_replication | sql_peek

# Large transactions (streaming_replication only)
stream_in_progress_transactions = true    # false asks for pgoutput v1
stream_buffer_memory_bytes      = 67108864
# stream_spill_directory        = "/var/lib/rustcdc/spill"   # defaults to the system temp dir
transaction_buffer_bytes        = 268435456  # one committed transaction's events, until its COMMIT

# Polling
stream_poll_interval_ms = 100
max_events_per_poll     = 1000

# Table filtering ("schema.table" names or globs; include takes precedence)
table_include_list = ["public.orders", "public.customers"]
table_exclude_list = []

# Transport
[source.postgres.transport]
mode = "plaintext"    # plaintext | tls
# For mode = "tls":
# ca_cert_path               = "/etc/ssl/ca.pem"       # custom CA; system store if absent
# client_cert_path           = "/etc/ssl/client.pem"   # mTLS (with client_key_path)
# client_key_path            = "/etc/ssl/client-key.pem"
```

### Field details

| Field | Default | Description |
|---|---|---|
| `host`, `user`, `password`, `database` | required | Connection. `password` is `{ env = "VAR" }` or `{ file = "path" }` |
| `port` | `5432` | Server port |
| `publication_name` | required | Must exist before startup |
| `replication_slot_name` | required | One per pipeline |
| `create_replication_slot_if_missing` | `false` | Create a missing slot. Refused when a checkpoint exists |
| `failover_slot` | `false` | Require a slot with the failover flag (PostgreSQL 17+) |
| `slot_idle_advance_interval_ms` | `30000` | Advance the slot while nothing is captured. `0` disables it and lets WAL accumulate |
| `slot_state_sample_interval_ms` | unset | How often to sample slot lag and `wal_status`. Unset follows the idle advance, or 15 s when that is `0` |
| `wal_transport` | `"streaming_replication"` | See [WAL transport](#wal-transport-how-the-stream-is-read) |
| `stream_in_progress_transactions` | `true` | See [large transactions](#large-transactions) |
| `stream_buffer_memory_bytes` | `67108864` | Memory for uncommitted transactions before they spill to disk |
| `stream_spill_directory` | system temp dir | Must be writable |
| `transaction_buffer_bytes` | `268435456` | Events of one committed transaction held at once |
| `conn_timeout_secs` | `30` | Connection timeout |
| `stream_poll_interval_ms` | `50` | Bounds latency under `sql_peek` only |
| `max_events_per_poll` | `1000` | Events per poll |
| `table_include_list` | empty (all) | Names or [patterns](@/docs/config-reference.md#table-filter-patterns); takes precedence over the exclude list |
| `table_exclude_list` | empty | Ignored when the include list is set |
| `require_primary` | `true` | In `[source]`: refuse a standby |


## 8. Monitoring

| Metric | Meaning |
|---|---|
| `rustcdc_runtime_health{verdict="stalled"}` | 1 when the pipeline makes no progress. `idle` is not a fault |
| `rustcdc_runtime_stall_cause{cause=…}` | Why. `source_position_lost` means the slot was invalidated |
| `rustcdc_replication_slot_lag_bytes` | WAL the slot has not confirmed |
| `rustcdc_replication_slot_wal_status{status=…}` | Page on `unreserved` |
| `rustcdc_replication_slot_safe_wal_size_bytes` | WAL left before the slot is endangered |
| `rustcdc_replication_slot_spill_bytes_total`, `_stream_bytes_total` | Decoding spilled on the primary, or streamed |

Metrics shared by all sources and their alert thresholds are in
[operations](@/docs/operations.md#key-metrics-to-watch).


## 9. Behavior when things go wrong

| Message | Meaning | What to do |
|---|---|---|
| Authentication failure, or `postgres user lacks the REPLICATION attribute` | Stops the pipeline | Fix the password or `pg_hba.conf`, or grant `REPLICATION` |
| `postgres replication slot '…' does not exist` | Stops the pipeline. Someone dropped the slot, or a failover lost it | For a new pipeline, create it. For an existing one follow [slot recreation](@/docs/operations.md#replication-slot-recreation): a new slot alone skips changes |
| `postgres replication slot is active` | Another consumer holds the slot; retried | Stop the other consumer |
| `postgres publication '…' not found` | Stops the pipeline | Create the publication |
| `source.require_primary rejected a read-only or standby endpoint` | `host` points to a standby | Point it to the primary. Only for a standby with its own usable slot, set `require_primary = false` |
| Connection errors, too many connections | Retried | See the [circuit breaker](@/docs/operations.md#8-circuit-breaker-recovery) |

For growing WAL, see [slot growth](@/docs/runbook.md#4-replication-slot-growth-postgresql).
