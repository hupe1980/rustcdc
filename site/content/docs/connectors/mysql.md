+++
title = "MySQL / MariaDB connector"
description = "Capture MySQL and MariaDB changes with rustcdc from the binary log: server settings, grants, GTID or file position, snapshots, cloud setup and errors."
weight = 52

[extra]
seo_title = "MySQL and MariaDB CDC from the binlog"
+++

rustcdc captures MySQL and MariaDB changes by connecting as a replica and reading the binary log. It
needs `binlog_format = ROW`, `binlog_row_image = FULL`, `binlog_row_metadata = FULL`, a unique
`server_id` and a user with replication grants. Triggers and schema changes are not needed.


## 1. Overview

### What is captured

| Change | Captured | Notes |
|---|---|---|
| `INSERT`, `UPDATE`, `DELETE` | yes | Full old and new rows |
| `TRUNCATE` | yes | |
| `CREATE`, `ALTER`, `DROP`, `RENAME TABLE` | yes | See [schema evolution](@/docs/schema-evolution.md) |
| Column types | yes | In every row's `shape`; see [declared column types](#declared-column-types) |
| MyISAM, Aria and MEMORY tables | yes | Each statement is one transaction |
| XA transactions | one-phase only | See [how transactions end](#how-transactions-end) |

### Minimum requirements

| Requirement | MySQL | MariaDB |
|---|---|---|
| Version | 8.4 and 9.7 are tested. 8.0 and earlier fail at startup, because `SHOW BINARY LOG STATUS` is missing | 10.11, 11.4, 11.8 and 12.3 are tested; older ones are not |
| `binlog_format` | `ROW` | `ROW` |
| `binlog_row_image` | `FULL` | `FULL` |
| `binlog_row_metadata` | `FULL` (default `MINIMAL`) | `FULL` (default `NO_LOG`) |
| `log_bin_compress` | | `OFF` |
| Global grants, given directly | `REPLICATION SLAVE`, `REPLICATION CLIENT` | `REPLICATION SLAVE`, `BINLOG MONITOR` |
| Snapshot grants | `SELECT`, `LOCK TABLES` | `SELECT`, `LOCK TABLES` |

Check a server with [`rustcdc doctor pipeline`](@/docs/operations.md#doctor-binlog). Changing a setting
does not repair events already in the binlog.


## 2. How the connector works

### Initial snapshot

Tables named in `snapshot_tables` are read in one consistent view, and the stream starts at the binlog
position of that view. The connector holds `LOCK TABLES … READ` on those tables only while it opens the
view. It waits up to 30 seconds for open transactions on them and then fails the start. A prepared XA
transaction blocks it; list them with `XA RECOVER`.

`[incremental_snapshot]` reads tables in chunks while the stream runs; see
[backfill a table](@/docs/operations.md#6b-backfill-a-table-without-a-restart).

**Limit:** on MySQL without GTID, a row changed in the moment between the binlog write and the engine commit,
while its chunk is read, can arrive with the older value after the newer one. Set `gtid_mode = ON`, or take the
snapshot while there are no writes. MariaDB is not affected.

### Binlog position vs. GTID

| | File and position | GTID |
|---|---|---|
| Setting | `gtid_mode_enabled = false` (default) | `gtid_mode_enabled = true`; the server needs `gtid_mode = ON` |
| `source.offset` | `mysql-bin.000001:1234` | `mysql-bin.000001:1234#gtid=3E11FA47-71CA-11E1-9E33-C80AA9429562:6` |
| After a failover | A position is valid on one server only: new snapshot | Resumes if the new primary still has the missing transactions |
| MariaDB | yes | not supported |

- Tagged GTIDs (`uuid:tag:1-5`) are supported.
- With `gtid_mode_enabled = true`, a checkpoint written without GTIDs is refused.
- By file and position, a single transaction larger than 4 GiB is delivered, but a restart before the next
  binlog rotation is refused. GTID has no such limit.
- While the captured tables are quiet, the position is stored at most every 30 seconds, so old binlogs can
  be purged.

### Declared column types

Column values are text, and every row carries its table's column types, nullability and key in `shape`; see
[schema evolution](@/docs/schema-evolution.md#every-row-carries-its-shape). Types are written as MySQL
prints them, such as `int unsigned` or `enum('a','b')`.

**Limit:** right after a DDL change, rows carry no `shape` until the catalogue matches the binlog. A change
within a type family, such as `varchar(64)` to `varchar(128)`, cannot be seen in the binlog itself.

Keep the schema history and the checkpoint together when you back up or move a pipeline.

### How values are written

Snapshot and stream use the same form:

| Type | Written as |
|---|---|
| `DATE` | `2024-01-02` |
| `DATETIME` | `2024-01-02T03:04:05`, with `.ffffff` only when there is a fraction; no zone |
| `TIMESTAMP` | `2024-01-02T03:04:05Z`, in UTC |
| `TIME` | `838:59:59`: a duration, not wrapped at 24 hours |
| `BIT(n)` | The unsigned number: `BIT(1)` is `0` or `1` |
| `YEAR` | `2024`; the zero year is `0` |
| `FLOAT`, `DOUBLE` | The shortest number that reads back as the same value |
| `JSON` | Compact JSON text (`{"a":1}`) in the key order of the server |
| `BINARY`, `VARBINARY`, `BLOB`, spatial types, `VECTOR` | Lowercase hex; `BINARY(n)` with its padding |
| MariaDB `UUID`, `INET4`, `INET6` | The text the server prints |

Invisible columns are captured like any other.

A column in a character set the connector cannot decode stops the stream with an error naming it. Convert
the column to `utf8mb4` or exclude the table: rows of tables that are not captured are not decoded.

MariaDB with `mysql56_temporal_format = OFF` leaves the precision of `TIME(n)`, `DATETIME(n)` and
`TIMESTAMP(n)` columns out of the binlog. A stream that would capture such a column does not start, or
stops at the first row of a table created later, and the error names it. Set the variable to `ON` and
rebuild the table with `ALTER TABLE … FORCE`.

**Limit:** the binlog does not tell a MariaDB `UUID` or `INET` column from a `BINARY` one, so the connector asks
the catalogue. Rows written before such a column was dropped or renamed arrive as hex.

### Table names

Tables are named as the server stores them. With `lower_case_table_names` set to 1 or 2, names in schema
events and truncates are lower case, as they are on rows.

### How transactions end

| In the binlog | Delivered |
|---|---|
| `COMMIT`, or a DDL statement that commits | The transaction |
| `ROLLBACK` | Nothing |
| `XA COMMIT … ONE PHASE` | The transaction |
| `XA PREPARE` with changes to a captured table | Nothing: the stream stops with an error |
| `XA PREPARE` without such changes | Nothing, and the stream continues |

The stream also stops, instead of skipping changes, at a compressed or encrypted MariaDB binlog event, at an
incident event, which a server writes when its binlog misses changes, and at an event of a type the connector
does not know, unless the server marked it as safe to ignore. Continue with a new snapshot and a new
checkpoint.

**Limit:** a session that sets `binlog_format` to `STATEMENT` or `MIXED` writes its changes as SQL text. They are
not captured, and a WARN says so.

### Large transactions

The connector holds a transaction's events until its commit, up to `transaction_buffer_bytes` (256 MiB of
estimated serialized size). A larger transaction is released in parts: its early events have
`total_events: null`, and their `source.timestamp` is the start of the transaction instead of its commit.

A crash in the middle of a transaction does not repeat the events already checkpointed. If the include or
exclude list changed meanwhile, the transaction is replayed as a whole and a WARN says so.


## 3. Setting up MySQL

### Step 1 — configure `my.cnf`

```ini
[mysqld]
server_id                  = 1          # unique among all servers and replicas
log_bin                    = mysql-bin
binlog_format              = ROW
binlog_row_image           = FULL
binlog_row_metadata        = FULL
binlog_expire_logs_seconds = 604800     # longer than the longest downtime of the pipeline

# recommended when the server has replicas
gtid_mode                  = ON
enforce_gtid_consistency   = ON
```

Restart the server and verify:

```sql
SHOW GLOBAL VARIABLES WHERE Variable_name IN
  ('binlog_format', 'binlog_row_image', 'binlog_row_metadata', 'gtid_mode');
SHOW BINARY LOG STATUS;   -- MariaDB: SHOW MASTER STATUS
```

### Step 2 — create a replication user

```sql
CREATE USER 'cdc_user'@'%' IDENTIFIED BY 'changeme';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'cdc_user'@'%';
GRANT SELECT, LOCK TABLES ON mydb.* TO 'cdc_user'@'%';   -- LOCK TABLES: snapshots only
```

On MariaDB grant `BINLOG MONITOR` instead of `REPLICATION CLIENT`.

### Step 3 — configure `cdc.toml`

```toml
[source]
type      = "mysql"
host      = "localhost"
port      = 3306
user      = "cdc_user"
password  = { env = "MYSQL_PASSWORD" }
database  = "mydb"
server_id = 1001              # unique; not the server's own id
gtid_mode_enabled = false     # true when the server has gtid_mode = ON
table_include_list = ["mydb.orders", "mydb.customers"]

[source.transport]
mode = "plaintext"            # plaintext | tls
```

An empty include list captures every table on the server, not only those of `database`.

### Step 4 — run

```bash
rustcdc doctor pipeline -c cdc.toml
rustcdc run -c cdc.toml
```

Kafka, PostgreSQL and Redis state needs `rustcdc init-state` once before the first run.


## 4. Setting up MariaDB

Use `type = "mariadb"`, the grants above and these server settings:

```ini
[mysqld]
server_id           = 1
log_bin             = mariadb-bin
binlog_format       = ROW
binlog_row_image    = FULL
binlog_row_metadata = FULL
log_bin_compress    = OFF
```

### MariaDB-specific notes

- **Failover:** capture resumes by file and position, which belong to one server. After switching servers,
  take a new snapshot.
- **GTID:** leave `gtid_mode_enabled = false`; startup refuses `true`.
- **Compressed or encrypted binlogs** cannot be read.


## 5. Cloud databases

### Amazon RDS for MySQL

1. Enable automated backups; RDS writes binlogs only then.
2. In the parameter group set `binlog_format = ROW`, `binlog_row_image = FULL`,
   `binlog_row_metadata = FULL` and, for GTID, `gtid_mode = ON` and `enforce_gtid_consistency = ON`.
3. Raise the retention, because RDS otherwise purges binlogs as soon as it can:

   ```sql
   CALL mysql.rds_set_configuration('binlog retention hours', 168);
   ```
4. Create the user as above. `auth_mode = "aws_iam_token"` uses IAM authentication and requires TLS.

### Amazon Aurora MySQL

As for RDS, but set the parameters in the **cluster** parameter group.

### Cloud SQL for MySQL (GCP)

Enable binary logging (point-in-time recovery) for the instance, and set the row image and metadata as
above.


## 6. Supported topologies

### Primary + replicas

Capture from the writable primary. `source.require_primary` (default `true`) refuses a server with global
`read_only` on, but a writable replica passes. Before switching servers, stop the pipeline and check that the
new server has the missing transactions in its binlogs.

### Multiple pipelines against the same server

Give each pipeline its own `server_id`. Two clients with the same id disconnect each other.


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

### Field details

| Field | Default | Description |
|---|---|---|
| `type` | required | `"mysql"` or `"mariadb"` |
| `host`, `user`, `password`, `database` | required | Connection. `password` is `{ env = "VAR" }` or `{ file = "path" }` |
| `port` | `3306` | Server port |
| `auth_mode` | `password` | `password` or `aws_iam_token` (requires TLS) |
| `conn_timeout_secs` | `30` | Connection timeout |
| `server_id` | required | Unique among all servers and replicas |
| `gtid_mode_enabled` | `false` | Resume by MySQL GTID set. MariaDB requires `false` |
| `binlog_format_check` | `true` | Check `binlog_format = ROW` when connecting |
| `stream_poll_interval_ms` | `50` | Poll interval |
| `max_events_per_poll` | `1000` | Events per poll |
| `transaction_buffer_bytes` | `268435456` | See [large transactions](#large-transactions) |
| `table_include_list` | empty (all) | `database.table` names or [patterns](@/docs/config-reference.md#table-filter-patterns); takes precedence over the exclude list |
| `table_exclude_list` | empty | Ignored when the include list is set |

**Embedding the library with TLS:** install a rustls crypto provider before connecting if you do not want the
default, `aws-lc-rs`.


## 8. Monitoring

Alert on `rustcdc_runtime_health{verdict="stalled"}` and route by `rustcdc_runtime_stall_cause`:
`unconfirmed_source_position`, `poll_loop_not_turning`, `consumer_not_acknowledging` or `delivery_failing`.
`rustcdc_source_consecutive_poll_errors` counts binlog read errors. All metrics and thresholds are in
[operations](@/docs/operations.md#key-metrics-to-watch).

There is no metric for binlog retention. Monitor on the server that the binlogs cover your longest downtime.


## 9. Behavior when things go wrong

### Binlog not available for stored offset

**Symptom:** the start fails, for example with
`Could not find first log file name in binary log index file`.

The server purged the binlog before the pipeline read it. The changes in between are lost to the stream:

1. Raise `binlog_expire_logs_seconds` above your longest downtime.
2. Clear the checkpoint: for `local_fs` delete `checkpoint/` under `state.dir`; for `kafka_topic` run
   `rustcdc init-state --config-file cdc.toml --force`.
3. Start with `snapshot_tables` set, and reconcile deletes in the destination.

### The server falls silent

**Symptom:** the stream fails with an error that says nothing arrived for 60 seconds, not even a heartbeat.

An idle server sends a heartbeat every 10 seconds, so the server or the network went away without closing the
connection. The runtime reconnects and resumes at the checkpoint. A single binlog event that needs more than 60
seconds to arrive is reported the same way.

### `server_id` conflict

**Symptom:** the connection is dropped repeatedly with
`A slave with the same server_uuid/server_id as this slave has connected to the master`.

Another replica or pipeline uses the same `server_id`. Give each its own.
