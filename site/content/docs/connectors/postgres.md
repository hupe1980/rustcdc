+++
title = "PostgreSQL connector"
description = "Capture PostgreSQL changes with rustcdc over logical replication: slot, publication, REPLICA IDENTITY, TOAST, origin filtering, cloud setup and errors."
weight = 51
+++

rustcdc captures PostgreSQL changes through **logical replication**: it reads every committed
row-level change from a replication slot with the built-in `pgoutput` plugin and streams it as an
event to your sink — no triggers, polling or extensions. It needs a role with `REPLICATION`, a
publication, a slot, and (before PostgreSQL 19) `wal_level = logical`.


## 1. Overview

PostgreSQL's **logical decoding** streams committed transactions from the write-ahead log (WAL).
rustcdc attaches to a **replication slot** and decodes them with `pgoutput`, which ships with
PostgreSQL.

### What is captured

| Change type | Captured | Notes |
|---|---|---|
| `INSERT` | yes | Full `after` row image |
| `UPDATE` | yes | `after` always; `before` requires `REPLICA IDENTITY FULL` or `USING INDEX` |
| `DELETE` | yes | `before` requires `REPLICA IDENTITY FULL` or `USING INDEX`; otherwise primary key only |
| `TRUNCATE` | yes | PostgreSQL ≥ 11; `pgoutput` only |
| Column types | yes | Every row carries its table's declared columns in `shape` — see [Declared column types](#declared-column-types) |
| Rows a replication peer applied | yes | Left out with [`origin = "none"`](@/docs/config-reference.md#origin) (PostgreSQL 16+) |
| Logical decoding messages | opt-in | `pg_logical_emit_message()` output — the table-free transactional outbox. Set [`capture_logical_messages`](@/docs/config-reference.md#capture-logical-messages) |
| DDL statements | no | Logical decoding does not expose the statement text. A column added or retyped is reported as a schema event derived from the `RELATION` metadata, not as the `ALTER TABLE` that caused it |

### Minimum requirements

| Requirement | Minimum |
|---|---|
| PostgreSQL | 15–19 are tested ([Supported versions](@/docs/supported-versions.md)); older releases are not refused and not tested |
| `wal_level` | `logical` before PostgreSQL 19; the default `replica` on 19 and later |
| User privilege | `REPLICATION` + `SELECT` on target tables |


## 2. How the connector works

### Initial snapshot

When `snapshot_tables` is configured (top-level in `cdc.toml`, or via
`rustcdc run --snapshot-table schema.table`), the connector performs an initial
snapshot before streaming:

1. Opens a second connection, the **anchor**, whose `REPEATABLE READ` transaction reads the
   current WAL LSN — the snapshot boundary — and exports its snapshot, in one statement
2. Reads each table in `snapshot_tables` by primary-key keyset in a transaction that imports
   that snapshot, emitting one `read` event per row
3. Switches to streaming mode from the boundary LSN (snapshot-to-stream handoff)

**The snapshot is one point in time, failures included.** A chunk that fails part-way rolls its
transaction back; the next one imports the same exported snapshot, so a row written since the
snapshot began is never read by it — it reaches the consumer once, through the stream. This holds
while the anchor lives: it costs one connection for the length of the snapshot, and like any
snapshot it holds back `xmin`, so vacuum cannot reclaim rows changed since it began. If the anchor
cannot be opened or is ended — `idle_in_transaction_session_timeout` is the usual cause, so leave
it unset for the CDC role — the snapshot continues in a new transaction at a later point and logs
a WARN: a row written in between may then arrive both as a snapshot read and as a stream change.

Without `snapshot_tables`, the connector starts streaming immediately from the
slot position — existing rows are not re-read.

**A restart resumes the snapshot** from the checkpoint at each table's keyset cursor, with the
original boundary LSN; the rows still to read are read as they are at the restart.

### Incremental snapshot (non-blocking)

`[incremental_snapshot]` backfills with the **DBLog watermark algorithm** instead
of a blocking scan:

```toml
[incremental_snapshot]
tables     = ["public.orders", "public.customers"]
chunk_size = 5000
```

Streaming starts immediately, and each chunk is a keyset-paginated `SELECT`
bracketed by low/high watermarks read from `pg_current_wal_lsn()` — nothing is
written to the source. Rows the stream also
delivered inside the override window are reconciled by row identity, so a row
changed mid-chunk is not delivered twice with stale content.

Two consequences matter operationally:

* **The replication slot is not held open for the length of a table scan.** A
  blocking snapshot of a large table keeps the slot from advancing, so WAL
  accumulates on the primary for the whole scan.
* **A restart resumes mid-backfill.** Chunk cursors travel inside the connector
  checkpoint offset, in the same atomic, fsynced, checksummed write as the stream
  position — a cursor is only meaningful relative to the position it was captured
  against, and two separately-written records could disagree after a crash.

`snapshot_tables` and `incremental_snapshot.tables` are mutually exclusive; the
loader rejects both, because every listed table would otherwise be read twice and
the duplicate would look like genuine change data downstream.

### Streaming

After the snapshot, the connector streams changes by reading from the replication
slot:

- Each committed transaction's WAL records are decoded by `pgoutput` and
  forwarded to the connector; a large one arrives while it runs (see
  [Large transactions](#large-transactions))
- The connector converts them into the rustcdc event envelope (see
  [event model](@/docs/concepts.md#1-event-model))
- After a batch is delivered to the sink, the connector acknowledges the LSN to
  PostgreSQL, allowing WAL segments to be reclaimed

### WAL transport — how the stream is read

PostgreSQL offers two ways to consume a logical replication slot, and they are not
equivalent. `source.postgres.wal_transport` selects between them.

| Value | Mechanism | When |
|---|---|---|
| `"streaming_replication"` *(default)* | `START_REPLICATION ... LOGICAL` over the streaming replication protocol — what `pg_recvlogical` and PostgreSQL's own subscribers use | Always, unless one of the constraints below applies |
| `"sql_peek"` | `pg_logical_slot_peek_binary_changes()` over an ordinary SQL connection | Fallback for environments that cannot grant a replication connection |

Under `streaming_replication` the server **pushes** WAL as it is written over a
long-lived connection, and progress is reported with Standby Status Updates. Latency
is not bounded by `stream_poll_interval_ms`.

The updates keep flowing while the sink holds the pipeline — a commit retrying, a throttled
warehouse — so a stall longer than the server's `wal_sender_timeout` does not cost the
connection or replay what was already delivered. They report only the position the pipeline
has durably checkpointed. Updates go out every 6 s, so a `wal_sender_timeout` below 10 s
(the default is 60 s) can still end the connection during a long stall.

`sql_peek` is slower by construction, and the cost grows with the workload rather
than staying constant. The peek is non-consuming: PostgreSQL begins decoding at the
slot's `restart_lsn` and only emits past `confirmed_flush_lsn`, so **any long-running
transaction on the source pins `restart_lsn` and every poll re-reads the WAL between
the two**. Delivery latency is also bounded by the poll interval rather than pushed
by the server. Selecting it logs a warning at startup — including from
`validate-config` and `dry-run`, so a config review catches it before a deploy does.

Reach for `sql_peek` only when you cannot fix the environment:

- a managed service that withholds the `REPLICATION` attribute from the application role
- a connection routed through a pooler in transaction-pooling mode, which cannot carry
  a replication stream

```toml
[source.postgres]
wal_transport = "streaming_replication"   # or "sql_peek"
```

> **Out-of-band slot operations need the pipeline stopped.** Under
> `streaming_replication` a walsender holds the slot for the life of the stream, and
> PostgreSQL refuses `pg_replication_slot_advance` or `pg_drop_replication_slot` on an
> active slot. Stop the pipeline first; an operator script that runs alongside a live
> one fails with *"replication slot is active for PID N"*. Under `sql_peek` nothing holds
> the slot between polls.

> **TLS is enforced, not preferred.** A connector configured with
> `transport.mode = "tls"` against a server with `ssl = off` fails to connect instead
> of silently falling back to an unencrypted connection. Either enable TLS on the
> server or set `mode = "plaintext"` explicitly.

### Large transactions

On PostgreSQL 14 and later the connector asks for pgoutput protocol version 2 with
`streaming 'on'`. A transaction that grows past the server's `logical_decoding_work_mem`
(64 MB by default) is then **streamed while it runs**, instead of being spilled to
`pg_replslot/` on the primary's disk and sent as one burst after its commit.

**Nothing is released before the commit.** The connector holds a streamed transaction until
PostgreSQL commits it, drops it if it rolls back, and drops a savepoint's rows on
`ROLLBACK TO SAVEPOINT`. A sink receives exactly what it would receive without streaming, and
the checkpoint never moves for a transaction that has not committed.

| | Without streaming (v1) | With streaming (v2, the default) |
|---|---|---|
| While a 10 M-row `UPDATE` runs | The primary spills it to its own disk | The primary sends it; the connector holds it |
| At its commit | The whole transaction crosses the network | Only the rest crosses |
| 300 000 updates, last row at Kafka ([measured](@/docs/performance.md)) | +8.5 s after the commit | +8.0 s |
| `pg_stat_replication_slots` | `spill_txns`, `spill_bytes` grow | `stream_txns`, `stream_bytes` grow |

**What it costs the primary, without asking the primary.** The connector reads the slot's
`pg_stat_replication_slots` row with every slot sample and reports it as counters
(`rustcdc_replication_slot_{spill,stream}_{transactions,bytes}_total`), under `source.slot.decoding`
in `/status`, and on the console's Health view. On PostgreSQL 19 it adds `mem_exceeded_count` —
how often decoding outgrew `logical_decoding_work_mem` — as
`rustcdc_replication_slot_memory_exceeded_total`; before 19 that counter is absent, not zero. The
values are the server's, cumulative since `pg_stat_reset_replication_slot`.

Spilling is disk I/O on the primary, and with this connector's defaults it should be rare. It is
expected when `stream_in_progress_transactions = false`, under `wal_transport = "sql_peek"` (which
always negotiates v1), and for a transaction PostgreSQL cannot stream yet — one with an incomplete
TOAST or speculative insert. To see whether it is happening now:

```text
rate(rustcdc_replication_slot_spill_bytes_total[15m]) > 0
```

**Where it is held.** In memory up to `stream_buffer_memory_bytes` (64 MiB) across open
transactions; a transaction that would cross that moves to a file in `stream_spill_directory`
(the system temporary directory by default). The operating system deletes a spill file
when it is closed, so a crash leaves nothing behind, and the slot streams the transaction again after a
restart. The directory is checked writable when the stream opens; under a read-only root
filesystem, mount an `emptyDir` and point `stream_spill_directory` at it. A full disk stops the
pipeline with the I/O error; nothing is dropped.

**The committed transaction, in the connector.** Once PostgreSQL has committed a transaction,
the connector decodes it and holds its events until it reads the COMMIT message, which is when
the transaction's size is known: every event then carries it as `total_events`. That is
bounded by `transaction_buffer_bytes` (256 MiB, measured as the events' estimated serialized
size, not their larger size in memory). A transaction that outgrows it is released as it
comes, under every delivery contract and transaction-boundary policy:

- Its events are released with `total_events: null` (`0` in Avro and Protobuf), all but the
  newest. The events still held at the COMMIT message carry the total, and the transaction's
  last event is always among them. The newest event is held even when it alone is larger
  than the limit, so one row bounds the memory, not the limit.
- Under `transaction_boundary = "preserve_transactions"` the runtime withholds such a
  transaction until its last event arrives, and delivers one larger than `max_buffer_size`
  split, with a WARN.
- **`wal_transport = "sql_peek"`** is the exception: a peek returns whole transactions, so
  one cannot be released in parts. The limit applies to a transaction's raw messages as the
  peek is read, and one past it stops the stream with a terminal error naming the limit and
  `streaming_replication`, before the rest of it is fetched.

**A restart inside a transaction resumes inside it.** A transaction is delivered in as many
batches as it takes, and the checkpoint after each of them sits inside it. That checkpoint
records where the stream stood before the transaction's BEGIN and how many of its data events
(rows, truncates, transactional messages) were delivered. A restart decodes the transaction
again from its start and drops exactly that many, so nothing is delivered twice: under
`effectively_once`, a transaction larger than a batch arrives once like any other.

Three guards make the count safe to trust. The first transaction decoded after the restart
must carry the recorded transaction id, or the stream stops with a terminal error naming both.
A count larger than the transaction stops it too. And the count is taken under a capture
filter (`table_include_list`, `table_exclude_list`, `publication_name`,
`capture_logical_messages`): if any of those changed while the transaction was part-way
delivered, the transaction is replayed whole and a WARN says why — duplicates, never a gap.

*Limits:* the release is decided by bytes, so changing `transaction_buffer_bytes` while a
transaction is in flight changes which of its events carry `total_events`, though not their
idempotency fingerprint, which leaves it out. A schema-change event inside a transaction is
emitted only when the session saw the table with another shape first, so a restart may number
the rest of that transaction's events one lower than the first delivery did. And PostgreSQL cannot stream a
transaction while a row's TOASTed value is only partly decoded: a transaction whose rows carry
TOASTed values is mostly spilled on the primary, as under v1.

**What you see meanwhile.** `/status` names the transaction under `source.open_transaction` —
changes so far, bytes, on disk or not, since when — and the [console](@/docs/console.md) says
*Reading a transaction in progress*. `rustcdc_streamed_transactions_open` and
`rustcdc_streamed_transaction_bytes{store="memory"|"disk"}` are the gauges.

<picture>
  <source srcset="../../../console/streaming-health-dark.webp" media="(prefers-color-scheme: dark)">
  <img src="../../../console/streaming-health-light.webp" alt="A transaction streaming in before its commit: 2.1M changes so far, open for 4 min, 1.3 GB held on disk" width="1280" height="800" loading="lazy">
</picture>

**Turning it off.** `stream_in_progress_transactions = false` asks for v1. `sql_peek` always
uses v1: a peek can stop part-way through a stream and the next one starts it over, so a stream
longer than one poll would never reach its commit.

### Offset / LSN

The checkpoint stored by rustcdc is the WAL **Log Sequence Number (LSN)**, for
example `0/1B2C3D4E`. On restart, the connector starts replication from this LSN, and
PostgreSQL sends every transaction that committed after it.

> **Important:** never drop a replication slot while the connector is stopped.
> Doing so discards WAL and the connector cannot resume without a new snapshot.

### Declared column types

Column values are text, so a consumer needs the types to decode them. Every row, in the
snapshot and the stream, carries its table's columns in `shape` — see
[Schema Evolution](@/docs/schema-evolution.md#every-row-carries-its-shape).

Types are `pg_catalog.format_type()`: `numeric(12,4)` keeps its modifier, and enums, domains
and extension types report their own names. A stream row's types come from the type OID and
modifier of its `RELATION` message, resolved once per distinct pair on the connector's SQL
connection, so a row written before an `ALTER COLUMN … TYPE` carries the type it was written
under. Nullability comes from `pg_attribute.attnotnull` and the key from the primary-key
index, read at stream start and again when a table's `RELATION` changes.

No extra privilege — `pg_catalog` is readable by every role.

**Limit.** pgoutput carries neither nullability nor the key, so a stream row's are the
catalogue's at the last read, not necessarily at the row's position.

### How values are written

A value's text follows the session that produced it, so every connection the connector opens,
replication and SQL alike, pins the settings that decide it: `DateStyle = ISO`,
`IntervalStyle = postgres`, `TimeZone = UTC`, `bytea_output = hex` and
`extra_float_digits = 3`. A snapshot row and a stream row of one value read the same whatever the
server or the role defaults to: dates as `2024-01-02`, a `timestamptz` in UTC with its offset
(`2024-01-02 03:04:05.123456+00`), `bytea` as `\x…` hex, and a `double precision` with every digit
it needs to round-trip. A role default or `ALTER DATABASE … SET` does not change them.

### Logical decoding messages — the table-free outbox

`pg_logical_emit_message()` writes an application event straight into the WAL, inside the
writing transaction:

```sql
BEGIN;
INSERT INTO orders (id, total) VALUES (1, 42.50);
SELECT pg_logical_emit_message(true, 'outbox', '{"kind":"OrderPlaced","id":1}');
COMMIT;
```

The row and the event commit together, with no outbox table and no window in which one is
durable and the other is not.

Set [`capture_logical_messages = true`](@/docs/config-reference.md#capture-logical-messages)
and they arrive as `op = "message"` events under the synthetic table `<prefix>__messages`, in
commit order with the rows they accompany.

> **The message lives in the WAL, not in a table.** Nothing to migrate, and nothing to
> prune — it is gone once the slot advances past it. Persisting it is the consumer's job.

### Replica identity

`REPLICA IDENTITY` controls how much of the old row is included in `UPDATE` and
`DELETE` events:

| Setting | `before` for UPDATE | `before` for DELETE | Notes |
|---|---|---|---|
| `DEFAULT` | primary key columns only | primary key columns only | Default for all tables |
| `FULL` | all columns | all columns | Highest fidelity; increases WAL size |
| `USING INDEX` | indexed columns | indexed columns | Compromise: specific unique key |
| `NOTHING` | empty | empty | Avoid unless truly needed |

Change it with:

```sql
ALTER TABLE public.orders REPLICA IDENTITY FULL;
```

### Unchanged TOAST columns (partial after-images)

PostgreSQL stores large values (roughly > 8 KB: `text`, `bytea`, `jsonb`) out of
line ("TOAST"). When an `UPDATE` does not modify such a value, pgoutput sends it as
*unchanged* in the new tuple rather than sending the value — under every `REPLICA IDENTITY`
setting.

**Under `REPLICA IDENTITY FULL` the connector completes the row.** The old tuple carries the
column's value, and an unmodified column's new value is its old one, so `after` is filled from
the same WAL record and the column is not reported. A column the old tuple *also* lacks stays
reported. Under `DEFAULT` and `USING INDEX` there is no old value to use:

Affected column names are listed in the event's `unavailable_columns` (holes in `after`) and
`before_unavailable_columns` (holes in `before`). An absent column is **not**
`NULL` — consumers must exclude listed columns from any write they build from the
payload. See [Core concepts — partial row images](@/docs/concepts.md#partial-row-images-unchanged-toast).

#### Filling the holes: `reselect_unavailable_columns`

If handling partial rows in the sink is impractical, the connector can re-read the missing
values from the source:

```toml
[source.postgres]
reselect_unavailable_columns = true
```

One extra `SELECT` per affected event, keyed on the event's row key; filled columns leave
`unavailable_columns`, so the sink sees a complete row. Off by default: the value is read
*now* rather than at the event's LSN, and a row deleted in the meantime keeps its columns
absent. Cost and limits in full:
[`reselect_unavailable_columns`](@/docs/config-reference.md#reselect-unavailable-columns).


## 3. Setting up PostgreSQL

### Step 1 — enable logical replication

**On PostgreSQL 19 and later, skip this step.** Under the default `wal_level = replica` the
server enables logical decoding itself when rustcdc creates its slot — no configuration change
and no restart (`effective_wal_level` then reads `logical`). Raise `max_replication_slots` and
`max_wal_senders` only if other replication already uses the defaults (10 each).

Before 19, add to `postgresql.conf` (requires a server restart if changing from a lower level):

```ini
# postgresql.conf
wal_level            = logical
max_replication_slots = 4     # one slot per rustcdc pipeline
max_wal_senders      = 4      # one per replication connection
```

Verify:

```sql
SHOW wal_level;       -- must return 'logical'
SELECT pg_reload_conf();
```

> **Note:** `ALTER SYSTEM SET wal_level = logical;` + `SELECT pg_reload_conf();`
> is not sufficient — changing `wal_level` always requires a **server restart**.

### Step 2 — create a replication user

Create a dedicated user with the minimum required privileges:

```sql
-- Create the CDC user
CREATE USER cdc_user WITH REPLICATION LOGIN PASSWORD 'changeme';

-- Grant SELECT on current and future tables in the schema
GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT SELECT ON TABLES TO cdc_user;

```

> **Principle of least privilege:** `REPLICATION` and `SELECT` are the only
> privileges the connector needs. Do not grant `SUPERUSER`.

### Step 3 — configure `pg_hba.conf`

Allow the replication connection from the rustcdc host:

```
# pg_hba.conf
# TYPE   DATABASE    USER       ADDRESS         METHOD
host     replication cdc_user   10.0.0.0/24     scram-sha-256
```

Reload after changes:

```bash
pg_ctl reload
# or
psql -c "SELECT pg_reload_conf();"
```

### Step 4 — create the publication

A **publication** defines which tables are included in the replication stream.
Create it manually for maximum control:

```sql
-- Capture specific tables:
CREATE PUBLICATION cdc_pub FOR TABLE public.orders, public.customers;

-- Or capture all tables in a schema (requires PostgreSQL 15+):
CREATE PUBLICATION cdc_pub FOR TABLES IN SCHEMA public;

-- Or capture all tables in the database:
CREATE PUBLICATION cdc_pub FOR ALL TABLES;
```

> The publication must exist before the connector starts — rustcdc validates it
> at connect time and does not create publications. Creating it manually keeps
> the CDC user at `REPLICATION` + `SELECT` privileges.

### Step 5 — set replica identity (optional but recommended)

For full `before` images on updates and deletes:

```sql
-- Apply to specific tables:
ALTER TABLE public.orders     REPLICA IDENTITY FULL;
ALTER TABLE public.customers  REPLICA IDENTITY FULL;

-- Bulk-apply to all tables in a schema (PostgreSQL 15+, as superuser):
DO $$
DECLARE r RECORD;
BEGIN
  FOR r IN SELECT tablename FROM pg_tables WHERE schemaname = 'public' LOOP
    EXECUTE format('ALTER TABLE public.%I REPLICA IDENTITY FULL', r.tablename);
  END LOOP;
END $$;
```

### Step 6 — validate

Create the replication slot out of band (the production posture — the connector
only creates it when `create_replication_slot_if_missing = true` is explicitly
set):

```sql
SELECT pg_create_logical_replication_slot('cdc_slot', 'pgoutput');
-- PostgreSQL 17+, for HA setups (see failover_slot below):
-- SELECT pg_create_logical_replication_slot('cdc_slot', 'pgoutput', false, false, true);
```

Before capture, use [publication diagnostics](@/docs/operations.md#doctor-publication)
to compare `table_include_list` and `table_exclude_list` with
[expanded publication membership](https://www.postgresql.org/docs/19/view-pg-publication-tables.html).
The check follows the same case-insensitive patterns and include precedence as streaming.
Startup snapshots use exact identifiers. A bare blocking name uses the `public` schema.
Both snapshot modes need a primary key. For `PRIMARY KEY (id) INCLUDE (note)`, only
`id` forms the event key and pagination cursor. PostgreSQL records the key width in
[`indnkeyatts`](https://www.postgresql.org/docs/current/catalog-pg-index.html).

With partitioned tables, check whether PostgreSQL publishes changes using the root or leaf name.

[Replica identity](https://www.postgresql.org/docs/19/logical-replication-publication.html)
is required for published updates and deletes. The check recognizes `FULL`, a usable
primary key under `DEFAULT`, or the designated replica identity index. `NOTHING` cannot
supply an identity, even with a primary key. An insert-only publication can pass without one.

To investigate a review finding locally, inspect the catalog on the source. These fields
can contain sensitive predicates. Avoid copying them into shared logs.

```sql
SELECT schemaname, tablename, attnames, rowfilter
FROM pg_catalog.pg_publication_tables
WHERE pubname = 'cdc_pub'
ORDER BY schemaname, tablename;
```

The diagnostic checks omission of ordinary columns and the presence of a row predicate.
It cannot prove filter equivalence with a snapshot or validate the identity on every
partition of a published root. A name match alone does not establish read access.

At connection time rustcdc checks the same slot binding as
[`doctor pipeline`](@/docs/operations.md#doctor-pipeline). Slot names are cluster-wide.
Select a persistent logical `pgoutput` slot in the connected database. Another consumer
must release it before startup. A synchronized standby slot cannot decode while the
server is still in recovery. A successful check reserves nothing and cannot detect a
slot recreated under the same name.

```sql
SELECT slot_name, database, slot_type, plugin, temporary, active, wal_status
FROM pg_catalog.pg_replication_slots WHERE slot_name = 'cdc_slot';

SELECT pubname, puballtables FROM pg_catalog.pg_publication;

SELECT rolname, rolreplication OR rolsuper AS can_replicate
FROM pg_catalog.pg_roles WHERE rolname = current_user;
```


## 4. Cloud databases

### Amazon RDS for PostgreSQL

1. Set `rds.logical_replication = 1` in the parameter group (triggers a restart).
2. Verify `SHOW wal_level;` returns `logical`.
3. Grant the `rds_replication` role to the CDC user:
   ```sql
   GRANT rds_replication TO cdc_user;
   ```
4. In `cdc.toml`, no special settings are needed beyond normal PostgreSQL config.
   The connector uses `pgoutput`, which is available on all RDS versions ≥ 10.

> **RDS Multi-AZ:** replication slots are available on the primary only. After a
> failover the slot is gone on the new primary — a data-loss event. Re-create the
> slot (`SELECT pg_create_logical_replication_slot('cdc_slot', 'pgoutput');`) and
> re-snapshot to repair the gap. On PostgreSQL 17+ consider failover-enabled
> slots (`failover_slot = true`) with slot synchronization configured.

### Azure Database for PostgreSQL — Flexible Server

1. Enable logical replication via the Azure Portal or CLI:
   ```bash
   az postgres flexible-server parameter set \
     --resource-group mygroup \
     --server-name myserver \
     --name wal_level \
     --value logical
   az postgres flexible-server restart --resource-group mygroup --name myserver
   ```
2. Grant the `azure_pg_admin` role, or use a user with `REPLICATION` privilege
   (available in Flexible Server; not available in Single Server).

### Cloud SQL for PostgreSQL (GCP)

1. Enable the `cloudsql.logical_decoding` flag in Cloud SQL:
   ```bash
   gcloud sql instances patch myinstance --database-flags cloudsql.logical_decoding=on
   ```
   This automatically sets `wal_level = logical`.
2. Create a replication user in the `cloudsqlsuperuser` role:
   ```sql
   CREATE USER cdc_user WITH REPLICATION IN ROLE cloudsqlsuperuser LOGIN PASSWORD 'changeme';
   ```


## 5. Supported topologies and HA

### Standalone primary

The simplest topology. The connector maintains one replication slot on the
primary. No special configuration is needed.

### Primary + replicas (streaming replication)

By default `source.require_primary` rejects a standby. For PostgreSQL 17+,
`failover_slot = true` requires a failover-enabled slot. The connector requests
the flag during provisioning and rejects an ordinary existing slot. It never
converts or replaces that slot.

Configure the intended physical slot in `synchronized_standby_slots` on the primary.
Failover decoding can wait for **every** listed slot. On the standby configure
`primary_slot_name`, `hot_standby_feedback = on`, `sync_replication_slots = on`
and a database name in `primary_conninfo`. PostgreSQL 17–18 also require
`wal_level = logical` locally on the standby. Keep connection credentials private.
Run [failover diagnostics](@/docs/operations.md#doctor-failover) against each endpoint.

Inspect the logical slot on the standby before relying on it.

```sql
-- PostgreSQL 17+. On 19+ also inspect slotsync_skip_reason.
SELECT slot_name, synced, temporary, invalidation_reason, confirmed_flush_lsn
FROM pg_replication_slots
WHERE failover AND slot_name = 'cdc_slot';
```

Look for a synchronized, persistent copy without invalidation or a reported
synchronization skip. Check that the standby has received the WAL already
consumed downstream. A synchronized copy becomes usable only after promotion.
See [PostgreSQL failover checks](https://www.postgresql.org/docs/19/logical-replication-failover.html).

Without a failover slot, if the primary fails:

1. Promote a standby to primary.
2. Re-create the replication slot on PostgreSQL only after arranging a fresh snapshot.
3. Update `source.host` in `cdc.toml` and restart the connector.

> Some managed services (RDS Multi-AZ, Azure HA) replicate slots automatically.
> Verify with your provider before assuming automatic slot failover.

### Multiple pipelines against the same database

Each independent consumer needs its own **unique** `replication_slot_name`.
PostgreSQL refuses a second active consumer. Alternating consumers can advance
the shared slot beyond the other consumer's checkpoint. Publications may be shared
when both consumers need the same selection.

```toml
# Pipeline A
[source.postgres]
replication_slot_name = "cdc_slot_pipeline_a"
publication_name      = "cdc_pub_pipeline_a"

# Pipeline B (separate config file)
[source.postgres]
replication_slot_name = "cdc_slot_pipeline_b"
publication_name      = "cdc_pub_pipeline_b"
```


## 6. WAL disk space

Replication slots cause PostgreSQL to **retain WAL segments** until the slot
consumer has acknowledged them. An idle or stopped connector causes unbounded WAL
growth.

### Monitoring

```sql
SELECT slot_name,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal,
       active,
       confirmed_flush_lsn
FROM pg_replication_slots;
```

Alert when `retained_wal` exceeds a threshold (e.g., 10 GiB).

### Mitigation

1. **Keep the connector running** — the most effective protection. The connector
   also advances the slot periodically while the database is idle
   (`slot_idle_advance_interval_ms`, default 30 s), so a quiet database does not
   pin WAL.
2. **Cap slot WAL retention** (PostgreSQL 13+) in `postgresql.conf`:
   ```ini
   max_slot_wal_keep_size = 10GB
   ```
   When the limit is exceeded, PostgreSQL **invalidates the slot** rather than
   filling the disk. Treat that as a data-loss event: the retained WAL is gone,
   and the pipeline must re-snapshot. Alert well before the cap using the
   `rustcdc_replication_slot_lag_bytes` gauge (see
   `RUSTCDCReplicationSlotLagHigh` in the shipped alert rules).
3. **Drop idle slots** if a pipeline is permanently retired:
   ```sql
   SELECT pg_drop_replication_slot('cdc_slot');
   ```

### An invalidated slot

Two server settings invalidate a slot while the pipeline depends on it:

| Setting | Invalidates when | `invalidation_reason` (17+) |
|---|---|---|
| `max_slot_wal_keep_size` (13+) | the slot retains more WAL than the cap, at the next checkpoint | `wal_removed` |
| `idle_replication_slot_timeout` (18+) | the slot has been inactive longer than the timeout, at the next checkpoint | `idle_timeout` |

The connector samples the slot's `wal_status` and `safe_wal_size` with its lag
(every `slot_idle_advance_interval_ms`, 15 s when idle advance is off, or
`slot_state_sample_interval_ms`). `unreserved` is exported and alerted
(`RUSTCDCReplicationSlotUnreserved`) while the slot can still be saved.

Startup and periodic samples recognize `wal_status = lost`, a recovery conflict
([`conflicting` on PostgreSQL 16+](https://www.postgresql.org/docs/16/view-pg-replication-slots.html))
or a non-null `invalidation_reason` on PostgreSQL 17+. A poll failure with SQLSTATE
`55000` requires this catalog evidence before rustcdc classifies it as
`SourceErrorKind::SlotInvalidated`. The runtime reports
`StallCause::SourcePositionLost` and the server parks for operator recovery.

Limits:

- Under `sql_peek` the slot is active only during each peek, so
  `idle_replication_slot_timeout` can invalidate it between peeks when the timeout
  is shorter than the poll interval plus any backoff. The same classifier names it.
- The sample is one catalogue query on the connection's SQL client, per sample, on
  both transports.

### High-traffic vs. low-traffic databases

If the connector captures a low-traffic database on a server that also hosts a
high-traffic database, the LSN may advance slowly for the monitored database,
causing WAL retention even when the connector is running. Use a heartbeat table
to force regular LSN advancement:

```sql
CREATE TABLE public._cdc_heartbeat (ts timestamptz DEFAULT now());
```

```toml
# cdc.toml
[source]
table_include_list = ["public.orders", "public._cdc_heartbeat"]
```

Periodically insert into the heartbeat table from a cron job or the admin API's
`log_marker` signal.


## 7. Configuration reference

```toml
[source]
require_primary = true           # reject startup if connected to a replica (default: true)

[source.postgres]
# Connection
host     = "localhost"                       # required
port     = 5432                              # required
user     = "cdc_user"                        # required
password = { env = "POSTGRES_PASSWORD" }     # required; never hardcode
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

# Large transactions (PostgreSQL 14+, streaming_replication)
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
# allow_invalid_certificates = false                   # local testing only
```

### Field details

| Field | Default | Description |
|---|---|---|
| `host` / `user` / `password` / `database` | — | Connection parameters; `password` accepts `{ env = "VAR" }` or `{ file = "path" }` |
| `port` | `5432` | Server port |
| `publication_name` | — | Publication name; must exist before startup |
| `replication_slot_name` | — | Replication slot name; provision out of band, or set `create_replication_slot_if_missing = true` |
| `create_replication_slot_if_missing` | `false` | Allow the connector to create a missing slot. Keep `false` in production: a vanished slot is a data-loss event, and recreating it silently resumes from "now" and skips everything in between |
| `failover_slot` | `false` | Require a failover-enabled slot (PostgreSQL 17+). Configure synchronization separately. |
| `slot_idle_advance_interval_ms` | `30000` | Advance the slot when no committed events arrive so PostgreSQL can recycle WAL. `0` disables (not recommended for long-lived streams) |
| `slot_state_sample_interval_ms` | unset | How often to sample the slot's lag and `wal_status`. Unset follows `slot_idle_advance_interval_ms`, or 15 s when that is `0`. Must be greater than zero when set |
| `wal_transport` | `"streaming_replication"` | How the WAL stream is read. `"sql_peek"` is the fallback for a role without `REPLICATION` or a connection that must route through a pooler — see [WAL transport](#wal-transport-how-the-stream-is-read) for the cost |
| `stream_in_progress_transactions` | `true` | Stream large transactions while they run (pgoutput v2, PostgreSQL 14+). Rows are still released at the commit — see [Large transactions](#large-transactions) |
| `stream_buffer_memory_bytes` | `67108864` | Memory for streamed transactions not yet committed; past it a transaction spills to disk |
| `stream_spill_directory` | system temp dir | Where streamed transactions spill; must be writable |
| `transaction_buffer_bytes` | `268435456` | One transaction's events held until its COMMIT message. Past it the events are released early; under `sql_peek` the stream stops instead — see [Large transactions](#large-transactions). Must be > 0 |
| `conn_timeout_secs` | `30` | Connection timeout in seconds |
| `stream_poll_interval_ms` | `50` | Stream poll interval; under `streaming_replication` the server pushes, so this bounds the idle backstop rather than delivery latency |
| `max_events_per_poll` | `1000` | Maximum events yielded per poll cycle |
| `table_include_list` | empty (= all) | `schema.table` names or [globs](@/docs/config-reference.md#table-filter-patterns) to capture; takes precedence over the exclude list |
| `table_exclude_list` | empty | `schema.table` names or [globs](@/docs/config-reference.md#table-filter-patterns) to suppress; ignored when the include list is non-empty |
| `require_primary` | `true` | (`[source]` level) Fail at startup if the server is a replica |


## 8. Monitoring

The admin API (`/metrics`) exposes Prometheus metrics. Key PostgreSQL-specific
metrics:

| Metric | Type | Description |
|---|---|---|
| `rustcdc_runtime_health{verdict=…}` | gauge (one-hot) | Derived health verdict: `healthy` \| `idle` \| `stalled` \| `not_running`. Exactly one series is 1. Alert on `verdict="stalled"` — `idle` is deliberately not alertable (a quiet database is not an incident) |
| `rustcdc_runtime_stall_cause{cause=…}` | gauge | Present only while stalled: `source_position_lost` \| `unconfirmed_source_position` \| `delivery_failing` \| `poll_loop_not_turning` \| `consumer_not_acknowledging`. Route the page on this |
| `rustcdc_replication_slot_wal_status{status=…}` | gauge | The slot's `wal_status`, one-hot. Page on `unreserved` |
| `rustcdc_replication_slot_safe_wal_size_bytes` | gauge | The slot's `safe_wal_size`; negative once `unreserved` |
| `rustcdc_replication_slot_spill_bytes_total`, `_spill_transactions_total` | counter | What decoding spilled to the primary's disk (`spill_bytes`, `spill_txns`). See [Large transactions](#large-transactions) |
| `rustcdc_replication_slot_stream_bytes_total`, `_stream_transactions_total` | counter | What the primary streamed instead (`stream_bytes`, `stream_txns`) |
| `rustcdc_replication_slot_memory_exceeded_total` | counter | Times decoding outgrew `logical_decoding_work_mem` (`mem_exceeded_count`). PostgreSQL 19+ only |
| `rustcdc_runtime_poll_age_ms` | gauge | Milliseconds since the last poll returned, empty batches included — the poll loop's own liveness |
| `rustcdc_runtime_delivery_age_ms` | gauge | Milliseconds since events last arrived. High on its own just means the source is quiet — do not alert on it |
| `rustcdc_replication_slot_lag_bytes` | gauge | Slot WAL lag (`pg_current_wal_lsn - confirmed_flush_lsn`). Unbounded growth risks slot invalidation |
| `rustcdc_dlq_events_total` | counter | Events quarantined to `[dlq]`, by a sink's refusal or a transform failure under `transform_error_policy = "dead_letter"`. **Any increase is recorded data loss** |
| `rustcdc_source_consecutive_poll_errors` | gauge | Replication stream errors since last success; resets on reconnect |
| `rustcdc_runtime_checkpoint_age_ms` | gauge | Age of the last durable checkpoint (milliseconds) |
| `rustcdc_runtime_events_committed_total` | counter | Total events acknowledged and checkpointed |
| `rustcdc_runtime_recoverable_breaker_open_total` | counter | Number of times the circuit breaker has opened |

SLO alert rules are in
[`monitoring/rustcdc_slo_alerts.yml`](https://github.com/hupe1980/rustcdc/blob/main/monitoring/rustcdc_slo_alerts.yml).
`RUSTCDCRuntimeStalled`, `RUSTCDCReplicationSlotLagHigh`,
`RUSTCDCEventsQuarantined`, `RUSTCDCCheckpointAgeHigh`, and
`RUSTCDCReadinessRateLow` are most relevant for PostgreSQL replication health.


## 9. Behavior when things go wrong

A server error is classified by its SQLSTATE. The ones an operator must fix stop the pipeline
instead of being retried: a refused login (`28…`) or a role without `REPLICATION` is
`AuthFailed`; a missing slot or publication (`42704`) is `SlotNotFound`. Too many connections
(`53…`) is `QuotaExceeded`, and a broken connection or a server shutting down is
`NetworkTransient`; those and anything else are retried.

### Login refused, or the role lacks `REPLICATION`

**Symptom:** the pipeline stops at startup with an `AuthFailed` error: the server's
authentication message, or `postgres user lacks the REPLICATION attribute`.

**Resolution:** fix the password or `pg_hba.conf` entry, or run
`ALTER ROLE cdc_user WITH REPLICATION` (`GRANT rds_replication TO cdc_user` on RDS).

### Replication slot missing on restart

**Symptom:** connector fails at startup with an error like
`replication slot "cdc_slot" does not exist`.

**Cause:** the slot was dropped (manually or by a DBA), lost in a failover to a
standby that never had it, or invalidated by `max_slot_wal_keep_size`.

**Treat this as a possible data gap.** Check the endpoint, slot identity, checkpoint
and retained history before changing anything. Recreating the slot at the current WAL
position can skip changes. Reconcile from trusted history or plan a fresh snapshot and
destination reconciliation. A snapshot alone cannot recover deletes during the gap.
For a new failover slot, use the PostgreSQL 17+ provisioning form above.

### WAL lag / disk pressure

**Symptom:** disk usage grows and the gap between `pg_current_wal_lsn()`
and `pg_replication_slots.restart_lsn` increases on the primary.

**Cause:** the connector is stopped or lagging behind.

**Resolution:**
1. Ensure the connector is running.
2. Check consumer throughput: if the sink is slow, increase `batch_max_events`
   or `prepare_parallelism`.
3. If the connector is permanently retired, drop the slot:
   ```sql
   SELECT pg_drop_replication_slot('cdc_slot');
   ```

### `require_primary` rejection

**Symptom:** connector exits immediately with
`source.require_primary rejected a read-only or standby endpoint`.

**Cause:** `source.host` points to a replica, and `require_primary = true` (default).

**Resolution:** update `source.host` to point to the primary, or set
`require_primary = false` if you intentionally want to capture from a replica
with an independently usable logical slot and verified upstream WAL. A synchronized
failover copy cannot decode during recovery.

### `publication` not found

**Symptom:** the pipeline stops with a `SlotNotFound` error,
`postgres publication 'cdc_pub' not found`.

**Resolution:** create it — the connector never creates publications:
```sql
CREATE PUBLICATION cdc_pub FOR TABLE public.orders, public.customers;
```
