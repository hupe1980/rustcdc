+++
title = "MySQL / MariaDB connector"
description = "Capture changes from MySQL and MariaDB via the binary log: GTID positioning, row image settings, schema history, required grants and managed cloud databases."
weight = 52
+++

The rustcdc MySQL and MariaDB connector reads row-level changes from the database
binary log (binlog) and streams them as structured events to your configured sink.
It acts as a **replica** — connecting to the server using the MySQL replication
protocol — so it captures changes in real time with no polling, triggers, or
schema modifications required.

MySQL and MariaDB are both supported — the tested releases are on
[Supported versions](@/docs/supported-versions.md). The configuration is identical except for
`type = "mysql"` vs `type = "mariadb"`.


## 1. Overview

MySQL's **binary log** (binlog) records every committed data change. With
`binlog_format = ROW`, the binlog contains full before/after row images for every
`INSERT`, `UPDATE`, and `DELETE`. rustcdc reads this stream by registering as a
replica with a unique `server_id`.

### What is captured

| Change type | Captured | Notes |
|---|---|---|
| `INSERT` | yes | Full `after` row |
| `UPDATE` | yes | `before` + `after` when `binlog_row_image = FULL` |
| `DELETE` | yes | `before` when `binlog_row_image = FULL`; otherwise primary key only |
| DDL changes | yes | Schema history is maintained for correct event decoding after column additions/renames |
| Column types | yes | Every row carries its table's declared columns in `shape` — see [Declared column types](#declared-column-types) |
| `TRUNCATE` | yes | Parsed from the `TRUNCATE TABLE` query event in the binlog and emitted as a `truncate` operation (respects the table include/exclude lists) |

### Minimum requirements

| Requirement | MySQL | MariaDB |
|---|---|---|
| Version | 5.7+ | 10.3+ |
| `binlog_format` | `ROW` | `ROW` |
| `binlog_row_image` | `FULL` | `FULL` |
| User privilege | `REPLICATION SLAVE`, `REPLICATION CLIENT`, `SELECT` | same |


## 2. How the connector works

### Schema history

Unlike PostgreSQL's logical decoding (which carries schema information inline),
the MySQL binlog only contains column positions — not column names or types. The
connector maintains a **schema history** in the state backend, which it uses to
decode binlog events correctly.

On the first run, the connector:

1. Connects to MySQL and reads the current schema for all tables in scope.
2. Records the schema and the current binlog position as the checkpoint.
3. Starts streaming the binlog from that position.

Whenever the connector encounters a DDL event (e.g., `ALTER TABLE`), it updates
the schema history so subsequent events can be decoded correctly.

> **Important:** if you delete the schema history (e.g., by clearing the state
> backend), the connector cannot decode previously captured binlog events
> reliably. Always include the schema history in any backup/migration of the
> state backend.

### Declared column types

Column values are text, so a consumer needs the types to decode them. Every row carries its
table's `shape` — declared types, nullability and key. A stream row carries the
`information_schema` shape only when it agrees with the row's binlog table map (column count,
names, type family, nullability, primary key); a DDL statement for the table triggers a
re-read, and until a table map agrees the rows carry none. A change within one type family
(`varchar(64)` to `varchar(128)`) is not visible in the table map. See
[Schema Evolution](@/docs/schema-evolution.md#every-row-carries-its-shape).

Types come from `information_schema.COLUMNS`, read at stream start for the configured
database and again for a table after DDL names it, on resume, and at the first row of a table
the start read did not cover. `COLUMN_TYPE` is MySQL's own spelling and is already complete —
`decimal(12,4)`, `int unsigned`, `enum('a','b')` — and `IS_NULLABLE` is the real nullability.

### GTID mode

If the MySQL server is configured with GTID (Global Transaction Identifiers), the
connector can use GTIDs instead of binlog file/position offsets. GTIDs make it
significantly easier to resume replication after a failover because the new
primary has the same GTID set regardless of binlog filename.

Enable GTID-based offsets with `gtid_mode_enabled = true` in `[source]` (the
server must have `gtid_mode = ON` / `enforce_gtid_consistency = ON`). With
`gtid_mode_enabled = false` the connector uses binlog file/position offsets.

### Binlog position vs. GTID

| Mode | `source.offset` format | Failover support |
|---|---|---|
| Binlog position | `mysql-bin.000001:1234` | Manual (update host + offset) |
| GTID | `mysql-bin.000001:1234#gtid=3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5` | Automatic (GTID set is server-global) |

A row event's `source.offset` is where its transaction starts: the coordinate a restart reads
the transaction again from. Every event of one transaction carries the same one.
`transaction.tx_id` is derived from the transaction: from its GTID when it has one, else from
the binlog coordinate of its first event. So a replayed transaction keeps its id, and with it
its CloudEvents id and its idempotency fingerprint.


### Large transactions

The connector holds a transaction's events until its XID, which is when its size is known: every
event then carries it as `total_events`. That is bounded by `transaction_buffer_bytes` (256 MiB,
measured as the events' estimated serialized size, not their larger size in memory). Past it,
events are released as they come with `total_events: null`, all but the newest; the events held
at the XID carry the total, and the transaction's last event is always among them.

The runtime delivers a transaction in as many batches as `max_buffer_size` takes. A checkpoint
after one of them resumes from the coordinate *before* the transaction and records how many of
its rows were delivered, so a restart reads the transaction again and drops exactly those: no row
lost, none repeated, under `effectively_once` as under `at_least_once`. The checkpoint also
records the transaction's id, and a restart that finds another transaction there fails rather
than drop rows of it. If `table_include_list` or `table_exclude_list` changed in between, the
transaction is replayed whole and a WARN says why.

*Limits:* MySQL writes a transaction's commit time only at its XID, so an event released before
it carries the time of its BEGIN as `source.timestamp`, and one held to the XID the commit's.
Without GTIDs a transaction's id comes from the binlog coordinate, which is server-local: after a
failover onto another server's binlog, a replayed transaction has another id.

## 3. Setting up MySQL

### Step 1 — configure `my.cnf`

```ini
[mysqld]
# Binlog
log_bin               = mysql-bin
binlog_format         = ROW
binlog_row_image      = FULL
expire_logs_days      = 7          # retain at least as long as max connector downtime

# Server identity (must be unique across all servers in the topology)
server_id             = 1

# GTID (strongly recommended for HA setups)
gtid_mode             = ON
enforce_gtid_consistency = ON

# Optional: reduce replica lag
sync_binlog           = 1
innodb_flush_log_at_trx_commit = 1
```

Restart MySQL after changing `my.cnf`:

```bash
systemctl restart mysqld
```

Verify:

```sql
SHOW VARIABLES LIKE 'binlog_format';      -- must be ROW
SHOW VARIABLES LIKE 'binlog_row_image';   -- must be FULL
SHOW VARIABLES LIKE 'gtid_mode';          -- ON if using GTIDs
SHOW MASTER STATUS;                       -- shows current binlog position
```

### Step 2 — create a replication user

```sql
CREATE USER 'cdc_user'@'%' IDENTIFIED BY 'changeme';

-- Minimum required privileges:
GRANT REPLICATION SLAVE    ON *.* TO 'cdc_user'@'%';
GRANT REPLICATION CLIENT   ON *.* TO 'cdc_user'@'%';
GRANT SELECT               ON mydb.* TO 'cdc_user'@'%';

-- If you want schema history to survive DDL changes on all databases:
GRANT SELECT               ON *.* TO 'cdc_user'@'%';

FLUSH PRIVILEGES;
```

### Step 3 — configure `cdc.toml`

```toml
[source]
type      = "mysql"
host      = "localhost"
port      = 3306
user      = "cdc_user"
password  = { env = "MYSQL_PASSWORD" }
database  = "mydb"

# Must be unique among all replication clients of this server
server_id = 1001

gtid_mode_enabled   = false   # true when the server runs gtid_mode = ON
binlog_format_check = true    # verify binlog_format = ROW at connect time

conn_timeout_secs       = 10
stream_poll_interval_ms = 100
max_events_per_poll     = 1000

# "database.table" names or globs ("mydb.*"), case-insensitive
table_include_list = ["mydb.orders", "mydb.customers"]
table_exclude_list = []

[source.transport]
mode = "plaintext"   # plaintext | tls
```

### Step 4 — run

```bash
export MYSQL_PASSWORD="changeme"
rustcdc run --config cdc.toml
# (only the kafka_topic state backend needs a one-time `rustcdc init-state` first)
```


## 4. Setting up MariaDB

MariaDB is configured identically to MySQL. Use `type = "mariadb"` in `cdc.toml`.

### MariaDB-specific notes

- **GTID:** MariaDB uses a different GTID format (`domain_id-server_id-sequence_nr`).
  rustcdc handles both MySQL and MariaDB GTID formats transparently for **offsets and
  positioning**.
- **Incremental snapshots use the ordinal bracket on every MariaDB release.** On MySQL the
  snapshot bracket is sharpened by `Executed_Gtid_Set`, which the server updates *after* the
  engine commit. MariaDB has no such value: the `Gtid_Binlog_Pos` column 12.3 adds to
  `SHOW MASTER STATUS` is `@@gtid_binlog_pos`, which advances at the binlog flush — before the
  commit, the timing the bracket exists to avoid. So MariaDB uses binlog file-and-position, as
  MySQL does with `gtid_mode = OFF`, with the same residual window: one commit's gap between the
  binlog flush and the engine commit, affecting only a row *both* modified in that gap *and*
  present in the chunk being read. To close it, snapshot from a quiesced replica or narrow the
  snapshot with `incremental_snapshot.table_conditions`.
- **Binlog row annotations:** if `binlog_annotate_row_events = ON`, rustcdc logs
  the SQL statement that triggered each row event in structured log output.
- **TLS:** some MariaDB test/development images do not have SSL capability.
  Use `[source.transport] mode = "plaintext"` in those environments.

```ini
[mysqld]
# my.cnf for MariaDB
log_bin                    = mariadb-bin
binlog_format              = ROW
binlog_row_image           = FULL
server_id                  = 1
gtid_strict_mode           = ON
binlog_annotate_row_events = ON
```

```toml
# cdc.toml
[source]
type      = "mariadb"
host      = "localhost"
port      = 3306
user      = "cdc_user"
password  = { env = "MARIADB_PASSWORD" }
database  = "mydb"
server_id = 1002
gtid_mode_enabled   = true    # MariaDB GTID (domain_id-server_id-sequence_nr)
binlog_format_check = true
conn_timeout_secs       = 10
stream_poll_interval_ms = 100
max_events_per_poll     = 1000
table_include_list = ["mydb.orders"]
table_exclude_list = []

[source.transport]
mode = "plaintext"
```


## 5. Cloud databases

### Amazon RDS for MySQL

1. Enable automated backups (required for binary logging on RDS).
2. Set `binlog_format = ROW` in a custom parameter group.
3. Grant `AmazonRDSReplicationRole` or manually:
   ```sql
   CALL mysql.rds_set_configuration('binlog retention hours', 24);
   GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO 'cdc_user'@'%';
   ```
4. In `cdc.toml`, use the RDS endpoint as `source.host`.

> Enable GTID on RDS MySQL via the parameter
> group (`gtid_mode = ON`, `enforce_gtid_consistency = ON`).

### Amazon Aurora MySQL

Aurora MySQL uses a different binlog implementation. Set:
- `binlog_format = ROW` in the cluster parameter group
- `binlog_row_image = full` (Aurora uses lowercase)

Aurora requires a cluster-level parameter group change, not an instance-level one.

### Cloud SQL for MySQL (GCP)

Enable binary logging in the Cloud SQL instance settings; GTID is available there. Grant
standard replication privileges as shown above.


## 6. Supported topologies

### Standalone server

Single MySQL instance. The connector uses one `server_id` and connects directly.

### Primary + replicas

The connector must connect to the **primary**. Physical replicas share the same
binlog stream but binlog positions may differ. Use GTID mode to simplify failover:

1. Update `source.host` to the new primary's endpoint.
2. Restart the connector. The GTID set in the checkpoint is resolved on the new
   primary automatically.

### Multiple pipelines against the same server

Each pipeline must use a **unique** `server_id`. MySQL does not prevent multiple
replicas from sharing a `server_id`, but doing so causes undefined behaviour and
silent data loss.

```toml
# Pipeline A — server_id 1001
[source]
server_id = 1001

# Pipeline B (separate config) — server_id 1002
[source]
server_id = 1002
```


## 7. Configuration reference

```toml
[source]
type     = "mysql"      # or "mariadb"

# Connection
host     = "localhost"
port     = 3306
user     = "cdc_user"
password = { env = "MYSQL_PASSWORD" }
database = "mydb"
conn_timeout_secs = 10

# Replication identity — must be unique across all replicas of this server
server_id = 1001

# Offsets and safety checks
gtid_mode_enabled   = false     # true when the server runs gtid_mode = ON
binlog_format_check = true      # verify binlog_format = ROW at connect time

# Polling
stream_poll_interval_ms = 100
max_events_per_poll     = 1000
transaction_buffer_bytes = 268435456  # one transaction's events, until its XID

# Table filtering ("database.table" names or globs, case-insensitive;
# include takes precedence)
table_include_list = ["mydb.orders", "mydb.customers"]
table_exclude_list = []

# Transport
[source.transport]
mode = "plaintext"    # plaintext | tls
# For mode = "tls":
# ca_cert_path               = "/etc/ssl/ca.pem"       # custom CA; system store if absent
# client_cert_path           = "/etc/ssl/client.pem"   # mTLS (with client_key_path)
# client_key_path            = "/etc/ssl/client-key.pem"
# allow_invalid_certificates = false                   # local testing only
# allow_invalid_hostnames    = false                   # local testing only
```

**Embedding the library with TLS.** The MySQL driver takes its rustls crypto provider from the
process default. If none is installed at the first TLS connection, the connector installs
`ring`. To use `aws-lc-rs` (for FIPS, say), install it before connecting:
`rustls::crypto::aws_lc_rs::default_provider().install_default()`. The server binary installs
`aws-lc-rs` at startup.

### Field details

| Field | Default | Description |
|---|---|---|
| `type` | — | `"mysql"` or `"mariadb"` |
| `host` / `user` / `password` / `database` | — | Connection parameters; `password` accepts `{ env = "VAR" }` |
| `port` | `3306` | Server port |
| `conn_timeout_secs` | `30` | Connection timeout in seconds |
| `server_id` | — | **Required.** Unique replica server ID. Must not collide with any other replica. |
| `gtid_mode_enabled` | `false` | Use GTID offsets (`true`) or binlog file/position (`false`). Enable wherever failover is possible |
| `binlog_format_check` | `true` | Verify `binlog_format = ROW` at connect time |
| `stream_poll_interval_ms` | `50` | Binlog poll interval |
| `max_events_per_poll` | `1000` | Maximum events yielded per poll cycle |
| `transaction_buffer_bytes` | `268435456` | One transaction's events held until its XID, by estimated serialized size. Past it they are released with `total_events: null`. Must be > 0. See [Large transactions](#large-transactions) |
| `table_include_list` | empty (= all) | `database.table` names or [globs](@/docs/config-reference.md#table-filter-patterns); takes precedence over the exclude list |
| `table_exclude_list` | empty | `database.table` names or [globs](@/docs/config-reference.md#table-filter-patterns) to suppress; ignored when the include list is non-empty |
| `auth_mode` | `password` | `password` or `aws_iam_token` (short-lived IAM auth; requires TLS) |


## 8. Monitoring

| Metric | Type | Description |
|---|---|---|
| `rustcdc_runtime_health{verdict=…}` | gauge (one-hot) | `healthy` \| `idle` \| `stalled` \| `not_running` — alert on `stalled` |
| `rustcdc_runtime_stall_cause{cause=…}` | gauge | Present only while stalled: `unconfirmed_source_position` \| `poll_loop_not_turning` \| `consumer_not_acknowledging`. Route the page on this |
| `rustcdc_runtime_poll_age_ms` | gauge | Milliseconds since the last poll returned, empty batches included — the poll loop's own liveness |
| `rustcdc_runtime_delivery_age_ms` | gauge | Milliseconds since events last arrived. High on its own just means the source is quiet — do not alert on it |
| `rustcdc_source_consecutive_poll_errors` | gauge | Consecutive binlog read errors |
| `rustcdc_runtime_checkpoint_age_ms` | gauge | Age of last durable checkpoint (milliseconds) |
| `rustcdc_runtime_events_committed_total` | counter | Total events acknowledged and checkpointed |


## 9. Behavior when things go wrong

### Binlog not available for stored offset

**Symptom:** connector fails with an error indicating the binlog position is no
longer available (e.g., `Could not find first log file name in binary log index file`).

**Cause:** the binlog was rotated/purged before the connector could consume it.
This happens when `expire_logs_days` is too short or the connector was stopped
for longer than the retention window.

**Resolution:** the stored offset is unrecoverable — the connector must
re-snapshot. Remove the checkpoint state (for `local_fs`: delete the
`checkpoint/` directory under `state.dir`; for `kafka_topic`: re-seed with
`rustcdc init-state --config cdc.toml --force`), then start with
`snapshot_tables` configured so the tables are re-read before streaming.
Increase `binlog_expire_logs_seconds` to be longer than your maximum expected
connector downtime.

### `server_id` conflict

**Symptom:** connector connects successfully but then gets disconnected with
`A slave with the same server_uuid/server_id as this slave has connected to the master`.

**Resolution:** assign a unique `server_id` to each connector instance. The value
must not match the primary server's `server_id` or any replica's `server_id`.

### Schema history corruption

**Symptom:** events for a table decode incorrectly (wrong column names or types)
after an `ALTER TABLE`.

**Cause:** the schema history in the state backend is out of sync with the actual
table schema.

**Resolution:** clear the schema history and re-snapshot. For the `local_fs`
state backend, stop the pipeline and delete the `schema_history` file under
`state.dir`; for `kafka_topic`, re-seed the state topic with
`rustcdc init-state --config-file cdc.toml --force`. Then start with
`snapshot_tables` configured so the affected tables are re-read.
