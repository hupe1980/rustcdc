+++
title = "Troubleshooting"
description = "Fix rustcdc errors by symptom: refused connections, TLS failures, slot and checkpoint errors, retention loss, lag, missing events and Kafka topics."
weight = 110
+++

Find the error or symptom, then its cause and fix. For a running server, start with the
[runbook](@/docs/runbook.md). Before the first start, `rustcdc doctor pipeline` checks most of what is
listed here; see [diagnose a pipeline](@/docs/operations.md#doctor-pipeline).

1. [Connection issues](#connection-issues)
2. [Checkpoint and recovery issues](#checkpoint-and-recovery-issues)
3. [Performance and throughput issues](#performance-and-throughput-issues)
4. [Data quality issues](#data-quality-issues)
5. [Transform and filter issues](#transform-and-filter-issues)
6. [Kafka topic naming issues](#kafka-topic-naming-issues)
7. [Diagnostics toolkit](#diagnostics-toolkit)

The metrics examples use the server's admin address, `http://localhost:8080/metrics`, which needs
the header `Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN`.

## How do I read a rustcdc error? {#reading-an-error}

Read the whole chain: the outer message says what failed, the innermost one why. The server's log
lines contain the full chain. In your own code:

| Call | Gives |
|---|---|
| `err.report()` | The whole chain, innermost cause last. Log this instead of `err` |
| `err.kind()` | The retry classification, taken from the root cause |
| `err.root_cause()` | The innermost error |


## Connection Issues

### Symptom: "connection refused" or timeout on startup

"Connection refused" means that no address of the host answered. Temporary faults, such as a broken
connection, a restarting server or too many connections, are retried. A refused login, a missing
privilege, slot or publication stops the pipeline, and the message names the fix.

| Cause | Check | Fix |
|---|---|---|
| Network or firewall | `nc -zv <host> <port>` | Allow the address rustcdc connects from |
| Database not running | `pg_isready -h <host>`, or connect with `mysql` or `sqlcmd` | Start it |
| Wrong credentials | Log in with the same account from the same host | Correct the secret |
| PostgreSQL role without `REPLICATION` | `SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user;` | `ALTER ROLE cdc_user WITH REPLICATION;` or the [provider's grant](@/docs/connectors/postgres.md#4-cloud-databases) |
| MySQL privileges | `SHOW GRANTS FOR 'cdc_user'@'%';` | Grant `REPLICATION SLAVE`, `REPLICATION CLIENT`, `SELECT`, and `LOCK TABLES` for snapshots |
| SQL Server privileges | `SELECT HAS_PERMS_BY_NAME('cdc.change_tables', 'OBJECT', 'SELECT');` | Set the [reader grants](@/docs/connectors/sqlserver.md) |

### Symptom: "TLS handshake failed" or certificate validation error

Look at the certificate the server sends:

```bash
openssl s_client -connect <host>:5432 -starttls postgres </dev/null
openssl s_client -connect <host>:3306 -starttls mysql </dev/null
openssl x509 -in /path/to/ca.pem -noout -subject -issuer -dates
```

| Cause | Fix |
|---|---|
| The CA is private or unknown | Set `ca_cert_path` in the transport, or use `TransportConfig::tls_with_ca_cert_path(...)` |
| The certificate is for another host name | Connect with a name in the certificate, or reissue it |
| The certificate has expired | Renew it on the server |
| `refused TLS (the server replied 'N')` | The server has `ssl = off`. Enable it, or choose a plaintext transport on a trusted network |

`TransportConfig::tls_insecure_skip_verify()` disables verification for test environments. The
PostgreSQL connector refuses it and always verifies.


## Checkpoint and Recovery Issues

### Symptom: the checkpoint is refused at start

```text
postgres cannot resume slot '...' from checkpoint 0/...: the server's WAL ends at 0/..., before it.
The server was restored to an earlier point or is a different one. ...
```

Compare the stored position with the server. `rustcdc inspect-checkpoint` prints the first, and in
the file it is `.offset.lsn` as a decimal number:

```sql
SELECT slot_name, active, pg_current_wal_lsn(), confirmed_flush_lsn FROM pg_replication_slots;
```

A slot ahead of the checkpoint is normal, because it also advances while the captured tables are
quiet.

| Cause | Fix |
|---|---|
| Another or a restored server | Clear the checkpoint and take a snapshot |
| Damaged checkpoint file (`integrity check`) | Restore the state from a backup, or clear it and take a snapshot |
| No row for the slot | Follow [replication slot recreation](@/docs/operations.md#replication-slot-recreation). Never use the old checkpoint with a new slot: it skips changes without an error |
| WAL or binlog already purged | See [when the checkpoint and the slot no longer fit](@/docs/embedded-operations.md#when-the-checkpoint-and-the-slot-no-longer-fit) |
| File permissions | The directory must be writable by the process, and the checkpoint file readable only by its owner (`0600`) |

Starting without a checkpoint and without a snapshot loses the changes made since the last delivery.

### Symptom: PostgreSQL replication fails to start

| Message | Cause | Fix |
|---|---|---|
| `lacks the REPLICATION attribute` | The role may not replicate. Both WAL transports need it | `ALTER ROLE <user> WITH REPLICATION` |
| `replication slot is active`, or SQLSTATE `55006` with "active for PID" | Another pipeline, or an old instance, reads the slot | Stop it, or use one slot per pipeline. After a stop the server needs a moment to release the slot |
| `did not enter CopyBoth mode`, or another protocol error | The host is a pooler such as PgBouncer or RDS Proxy | Connect to the database directly, or set `wal_transport` to `sql_peek` |
| `offered no SASL mechanism this client implements` | The server allows only `SCRAM-SHA-256-PLUS` (channel binding) | Set `wal_transport` to `sql_peek`, or allow `SCRAM-SHA-256` |
| `refused TLS (the server replied 'N')` | The server has `ssl = off` | Enable TLS on the server |
| `replication slot '…' does not exist` | rustcdc does not create slots by default | [Create it](@/docs/connectors/postgres.md) |

`pg_replication_slot_advance` and `pg_drop_replication_slot` fail while a pipeline reads the slot.
Stop the pipeline first.

### Symptom: "the stream position moved backwards"

```text
ERROR checkpoint error: refusing checkpoint write for source 'mysql': the stream position
moved backwards (mysql binlog position 42:88371 → 42:0).
```

The checkpoint is intact. rustcdc refused to replace it with an earlier position, the second one in
the message.

| Cause | Fix |
|---|---|
| The source is another server, or was reset or restored from a backup | Clear the checkpoint and take a snapshot |
| MySQL failover without GTID | Clear the checkpoint and take a snapshot, then enable [GTID positioning](@/docs/config-reference.md#gtid-positioning) |
| None of these | Report it as a bug with the message |

What counts as backwards differs per source; see
[safety invariants](@/docs/architecture.md#safety-invariants).

### Symptom: SQL Server reports CDC changes "no longer retained"

```text
ERROR sqlserver CDC cleanup removed changes of 'dbo.shipments' this stream has not read: the
checkpoint is at 0x..., and capture instance 'dbo_shipments' retains changes from 0x... on.
```

The cleanup job purged changes before rustcdc read them. A running stream reports
`CDC change data for capture instance 'dbo_shipments' is no longer retained` instead. Compare the
positions and the retention:

```sql
SELECT ct.capture_instance,
       sys.fn_varbintohexstr(sys.fn_cdc_get_min_lsn(ct.capture_instance)) AS min_lsn,
       sys.fn_varbintohexstr(sys.fn_cdc_get_max_lsn())                   AS max_lsn
FROM   cdc.change_tables ct;

EXEC sys.sp_cdc_help_jobs;   -- retention of the cleanup job, in minutes
```

| Cause | Fix |
|---|---|
| Downtime longer than the retention | Take a snapshot of the affected tables, then raise the retention: `EXEC sys.sp_cdc_change_job @job_type = 'cleanup', @retention = <minutes>` |
| The capture job stopped while cleanup ran | Take a snapshot, start it with `EXEC sys.sp_cdc_start_job @job_type = 'capture'`, and monitor both jobs |
| The capture instance was disabled and enabled again | Take a snapshot of that table; the old position does not apply |

### Symptom: "buffer is full"

```text
commit barrier buffer is full
runtime buffer is full; poll and acknowledge the buffered events before enqueuing more
```

Embedded library only: events were read or enqueued without being acknowledged. Acknowledge each
batch after its durable write. If the sink is slow, raise `max_buffer_size`; if the checkpoint store
is slow, `rustcdc_runtime_checkpoint_age_ms` grows.


## Performance and Throughput Issues

### Symptom: SQL Server high p99 latency (bursty / non-uniform)

SQL Server CDC is polled, so an event waits for the capture job and then for the next poll. The poll
interval is `stream_poll_interval_ms`, 5,000 ms by default. A lower value reduces the wait and adds
queries on the server:

```rust
# #[cfg(feature = "sqlserver")]
# fn example() {
use rustcdc::SqlServerSourceConfig;

let config = SqlServerSourceConfig {
    stream_poll_interval_ms: 500, // default 5000; 500–1000 ms for latency-sensitive
    ..SqlServerSourceConfig::default()
};
# let _ = config;
# }
```

### Symptom: Low event throughput or high latency

A pipeline that has just started catches up from its last position, so lag is high at first and falls.
If it does not fall, find the slow stage:

| Check | Points to |
|---|---|
| `rustcdc_runtime_poll_age_ms` and the database's own load | The source |
| `rustcdc_runtime_transform_latency_seconds_avg` | Transforms |
| `rustcdc_runtime_batch_delivery_latency_seconds` | The sink |
| `rustcdc_runtime_checkpoint_commit_latency_seconds_avg` | The state backend |
| CPU of the rustcdc process | Encoding or transforms; see [prepare parallelism](@/docs/configuration.md#when-prepare-parallelism-actually-helps) |

The last three latencies are exported by the server only. [Performance](@/docs/performance.md) shows
how to measure a setting before changing it.

### Symptom: Snapshot taking too long

Progress is in `/status` under `incremental_snapshot`, and in the metrics
`rustcdc_incremental_snapshot_rows_emitted` and `rustcdc_incremental_snapshot_tables_remaining`.

| Cause | Fix |
|---|---|
| Large table | Limit the rows with `table_conditions` in `[incremental_snapshot]`, or raise the chunk size |
| Slow chunk queries | Chunks page by primary key. Check the plan of `SELECT … WHERE pk > … ORDER BY pk LIMIT …` |
| Slow sink | The snapshot is delivered through the same sink; see the symptom above |
| Paused | `rustcdc_incremental_snapshot_paused` is 1. Send `resume_snapshot` |


## Data Quality Issues

### Symptom: Missing events or duplicate events in output

Duplicates after a restart are allowed under `at_least_once`; see
[duplicate events](@/docs/runbook.md#8-duplicate-events-downstream). For missing events, check:

| Cause | Check |
|---|---|
| The table is not captured | The include and exclude lists, and [the publication](@/docs/operations.md#doctor-publication) on PostgreSQL |
| Quarantined | `rustcdc_dlq_events_total` and [the DLQ](@/docs/runbook.md#5-events-are-being-quarantined) |
| Dropped by an error under `TransformErrorPolicy::Skip` | `rustcdc_runtime_events_skipped_total`. Any value above 0 is lost data |
| Dropped by a filter rule | Not counted. Run the row through [`rustcdc test`](@/docs/transforms.md#5-testing-transforms) |
| Recreated slot with an old checkpoint | [Replication slot recreation](@/docs/operations.md#replication-slot-recreation) |
| Embedded: acknowledged before the write was durable | Call `commit_ack(batch.ack_mode())` only after it |

### Symptom: Events with incorrect data or wrong schema

| Symptom | Cause |
|---|---|
| Updates lack old values or unchanged large columns | The replica identity or row image is partial; see [partial row images](@/docs/concepts.md#partial-row-images-unchanged-toast) |
| New columns are missing after a DDL change | See [schema evolution](@/docs/schema-evolution.md). SQL Server needs [a new capture instance](@/docs/connectors/sqlserver.md#changing-a-captured-table) |
| Values are masked, renamed or typed differently | A transform or type rule applies. `rustcdc test` names the rules |


## Transform and Filter Issues

### Symptom: Transform errors or events filtered unexpectedly

Describe the row in a test file and run [`rustcdc test`](@/docs/transforms.md#5-testing-transforms).
It names the rules that applied and opens no connection.

| Cause | Fix |
|---|---|
| Table or column name does not match | Names are case-sensitive. `RUSTCDCTransformRuleUnmatched` reports rules that never match |
| A rule fails on some rows and stops the pipeline | Fix the rule. To continue without those rows, set `transform_error_policy = "dead_letter"` with a `[dlq]`; they are not delivered |


## Kafka Topic Naming Issues

Settings: [topic naming](@/docs/configuration.md#topic-naming) and
[delete tombstones](@/docs/configuration.md#delete-tombstones).

### Symptom: startup fails naming topics that do not exist

```text
sink preflight: Kafka topic(s) 'cdc.public.customers' not found on brokers 'broker:9092'.
They are the topics sink.kafka.topic = "cdc.${schema}.${table}" renders for the tables
this configuration names; create them, or narrow the template.
```

rustcdc does not create topics, and broker auto-creation does not satisfy this check. Create the
topics, or correct the template prefix. Only tables named in the config are checked; one discovered
later is not.

### Symptom: events dead-letter with "not legal in a Kafka topic name"

```text
topic template "cdc.${schema}.${table}" rendered "cdc.public.my table" for table
"my table", which contains ' ' — not legal in a Kafka topic name ([a-zA-Z0-9._-])
```

Set `[sink.topic_naming] invalid_characters = "replace"`, exclude the table with
`table_exclude_list`, or route it to a sink with a literal topic.

### Symptom: the pipeline halts with "topic naming collision"

```text
topic naming collision: public.my_table and public.my table both render to topic
"cdc.public.my_table" ... because invalid_characters = "replace" rewrote an identifier.
```

Two tables would share one topic, where their keys can clash. Rename or exclude one, route it to its
own `[[sinks]]` entry with a literal topic, or set `invalid_characters = "reject"` to quarantine it.
A template that merges tables on purpose, such as `cdc.${schema}`, is not a collision.

### Symptom: config rejected for `subject_name_strategy`

A topic template cannot be combined with a registry subject derived from the topic. Set
`subject_name_strategy = "record_name"` on the registry.

### Symptom: events dead-letter with "carries no schema"

The template uses `${schema}` and the event has none, usually because it is a schema-change or
heartbeat record. Use a template without `${schema}`, or route those records to a literal topic.

### Symptom: a compacted topic grows without bound

| Cause | Fix |
|---|---|
| `tombstones_on_delete = false` | Set it to `true`; a delete record alone does not remove a key |
| `rustcdc_sink_kafka_unkeyed_deletes_total` rises | The table has no primary key; see below |
| Tombstones are published | Check `cleanup.policy=compact` and `delete.retention.ms` on the topic |

### Symptom: "table has no primary key … cannot be tombstoned"

Without a row key all records of the table share the key `schema.table`, so compaction keeps only the
latest event of the whole table.

| Cause | Fix |
|---|---|
| The table has no primary key | Add one. On PostgreSQL, `REPLICA IDENTITY USING INDEX` also gives a key; `FULL` does not |
| The table is meant to have none | Route it to a topic that is not compacted |


## Diagnostics toolkit {#diagnostics-toolkit}

```bash
# Verdict, stall cause and who owns it
curl -s -H "Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN" http://localhost:8080/status | jq .health

# Is it moving?
curl -s -H "Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN" http://localhost:8080/metrics |
  grep -E "rustcdc_runtime_events_(polled|committed)_total"

# Stored position
rustcdc inspect-checkpoint --config-file /etc/rustcdc/config.toml
```

For more detail use `--log-level debug` and `--log-format json` on the server, or
`RUST_LOG=rustcdc=debug` in an application that embeds the library.
