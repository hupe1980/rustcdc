+++
title = "SQL Server connector"
description = "Capture SQL Server changes with rustcdc from CDC change tables: setup, grants, capture instances, retention cleanup, RDS, Always On and common errors."
weight = 53
+++

rustcdc captures SQL Server changes by polling the change tables of the built-in CDC feature. It needs CDC
enabled on the database and on each table, SQL Server Agent running, and a user that can read the CDC
metadata. No plugin is needed.


## 1. Overview

### What is captured

| Change | Captured | Notes |
|---|---|---|
| `INSERT`, `UPDATE`, `DELETE` | yes | Full old and new rows; see [large values](#large-values) |
| Column types | yes | In every row's `shape`; see [declared column types](#declared-column-types) |
| New columns | after a new capture instance | See [changing a captured table](#changing-a-captured-table) |
| Computed columns | no | SQL Server records them as `NULL` |
| `TRUNCATE` | no | SQL Server refuses it on CDC-enabled tables |

### Minimum requirements

| Requirement | Value |
|---|---|
| Version | 2017, 2019, 2022 and 2025 are tested. 2016 is accepted but not tested; earlier versions are refused at startup |
| Edition | One with CDC: Enterprise, Standard or Developer |
| SQL Server Agent | Running; it executes the capture and cleanup jobs |
| Privileges | `SELECT` on the CDC metadata, the source tables and the change tables |
| Capture instance names | ASCII letters, digits and underscores |
| Primary key | On every table you snapshot |


## 2. How the connector works

### Initial snapshot

Tables named in `snapshot_tables` are read in primary-key order, and capture continues from the LSN at which
the scan began. Changes the capture job had not processed by then arrive again from the stream.

For a scan at one point in time, allow snapshot isolation:

```sql
ALTER DATABASE mydb SET ALLOW_SNAPSHOT_ISOLATION ON;
```

Without it the connector logs a warning and reads each page at `READ COMMITTED`, so later rows can be newer
than earlier ones; the stream then brings every row up to date. A key column that is computed or of a CLR type
such as `hierarchyid` is refused.

### Polling

Every `stream_poll_interval_ms` (5000 by default) the connector reads new changes of all capture instances in
commit order. An event's latency is the wait for SQL Server's capture job plus the wait for the next poll. The
checkpoint moves only after the sink has acknowledged the changes.

### Transactions

Changes with the same commit LSN are one transaction across all captured tables. `source.offset` is
`{commit LSN}:{command}:{sequence}:{operation}`. A restart in the middle of a transaction continues after the last
checkpointed change.

Within a transaction, changes arrive in the order SQL Server made them, over all captured tables
(`__$command_id`). An `UPDATE` that changes key values is recorded as a `DELETE` and an `INSERT` per row.

### Declared column types

Column values are text, and every row carries its table's column types, nullability and key in `shape`; see
[schema evolution](@/docs/schema-evolution.md#every-row-carries-its-shape). Lengths, precision and scale are
kept, as in `decimal(12,4)`. Alias types and UDTs report their own name.

### How values are written

A `NULL` is written as `null`, in snapshot and stream. `FLOAT` and `REAL` are written as the shortest number that
reads back as the same value. `source.timestamp` is the commit time in UTC.

**Limit:** SQL Server stores the commit time in local time without a zone. In a zone with daylight saving time,
a change committed before the clocks moved and read afterwards is off by the difference.

### Large values

| Column | `before` of an `UPDATE` | `before` of a `DELETE` |
|---|---|---|
| `varchar(max)`, `nvarchar(max)`, `varbinary(max)`, `xml` | The old value | The old value |
| `text`, `ntext`, `image` | The old value if unchanged, else listed in `before_unavailable_columns` | Listed in `before_unavailable_columns` |

### Changing a captured table

A capture instance keeps the columns it was created with. SQL Server allows two per table, so add a column
without a gap like this:

1. `ALTER TABLE` the source table.
2. Run `sp_cdc_enable_table` with a new `@capture_instance` name, and grant the reader `SELECT` on its change
   table.
3. When events carry the new column, disable the old instance with `sp_cdc_disable_table`.

While both exist, the connector switches from the old to the new one without duplicates. The change arrives as
an `ALTER_TABLE` schema event.

A captured column that was dropped from the source table is reported with `data_type = "unknown"`.


## 3. Setting up SQL Server

### Step 1 — enable SQL Server Agent

```sql
SELECT servicename, status_desc FROM sys.dm_server_services
WHERE servicename LIKE 'SQL Server Agent%';
```

On Windows start the service. On Linux:

```bash
sudo /opt/mssql/bin/mssql-conf set sqlagent.enabled true
sudo systemctl restart mssql-server
```

### Step 2 — enable CDC on the database

```sql
USE mydb;
GO
EXEC sys.sp_cdc_enable_db;
GO
SELECT name, is_cdc_enabled FROM sys.databases WHERE name = 'mydb';
```

### Step 3 — enable CDC on each table

```sql
EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo', @source_name = N'orders', @role_name = NULL;
EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo', @source_name = N'customers', @role_name = NULL;
GO
```

`@role_name = NULL` creates no gating role, so access is controlled by the grants below.

### Step 4 — create a CDC user

```sql
CREATE LOGIN cdc_user WITH PASSWORD = '<provision-from-secret-manager>';
GO
USE mydb;
GO
CREATE USER cdc_user FOR LOGIN cdc_user;

GRANT SELECT ON cdc.change_tables    TO cdc_user;
GRANT SELECT ON cdc.captured_columns TO cdc_user;
GRANT SELECT ON cdc.index_columns    TO cdc_user;

-- for every captured table, and the change table of every capture instance
GRANT SELECT ON dbo.orders TO cdc_user;
GRANT SELECT ON cdc.dbo_orders_CT TO cdc_user;
GRANT SELECT ON dbo.customers TO cdc_user;
GRANT SELECT ON cdc.dbo_customers_CT TO cdc_user;

-- only if the capture instance has a gating role
-- ALTER ROLE cdc_role ADD MEMBER cdc_user;
```

### Step 5 — configure `cdc.toml`

```toml
api_version = "v1"

[source.sqlserver]
host     = "localhost"
port     = 1433
user     = "cdc_user"
password = { env = "MSSQL_PASSWORD" }
database = "mydb"
stream_poll_interval_ms = 500
table_include_list = ["dbo.orders", "dbo.customers"]

[source.sqlserver.transport]
mode = "tls"
# ca_cert_path = "/etc/ssl/ca.pem"   # for a private CA

[sink]
type = "stdout"

[state]
dir = "./state"
```

### Step 6 — run

```bash
rustcdc doctor pipeline -c cdc.toml
rustcdc run -c cdc.toml
```

[`doctor pipeline`](@/docs/operations.md#doctor-sqlserver) checks CDC, grants and capture instances. Kafka,
PostgreSQL and Redis state needs `rustcdc init-state` once before the first run.


## 4. Cloud databases

### Azure SQL Database

**Not supported.** Azure SQL Database reports engine version 12, and the connector requires 13 or later. For
other Azure offerings check `SELECT SERVERPROPERTY('ProductMajorVersion');`. Only SQL authentication is
supported, not Entra ID.

### Amazon RDS for SQL Server

Enable CDC on the database with the RDS procedure, then continue with step 3. AWS manages the Agent:

```sql
EXEC msdb.dbo.rds_cdc_enable_db 'mydb';
```


## 5. Supported topologies

### Always On Availability Groups

Connect to the availability group listener, routed to the writable primary. The change tables move with the
database, but the Agent jobs do not: after a failover
[check the capture and cleanup jobs](https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/replicate-track-change-data-capture-always-on-availability)
on the new primary.

### Multiple pipelines against the same database

Pipelines do not affect each other: each reads the change tables from its own checkpoint. Two pipelines that
capture the same table deliver its events twice.


## 6. Configuration reference

```toml
[source.sqlserver]
# Connection
host     = "localhost"
port     = 1433
user     = "cdc_user"
password = { env = "MSSQL_PASSWORD" }
database = "mydb"
# instance_name = "REPORTING"       # optional — named instances (host\instance)
conn_timeout_secs = 15

# CDC objects
cdc_enabled = true                 # verify CDC is enabled on the database at connect time

# Polling
stream_poll_interval_ms = 500
max_events_per_poll     = 1000
prereq_pool_size        = 4        # metadata connection pool size

# Table filtering ("schema.table" names or globs; include takes precedence)
table_include_list = ["dbo.orders", "dbo.customers"]
table_exclude_list = []

# Transport — SQL Server negotiates TLS by default
[source.sqlserver.transport]
mode = "tls"
# ca_cert_path               = "/etc/ssl/ca.pem"   # custom CA; system store if absent
# allow_invalid_certificates = false               # dev/test only (self-signed certs)
```

### Field details

| Field | Default | Description |
|---|---|---|
| `host`, `user`, `password`, `database` | required | Connection. `password` is `{ env = "VAR" }` or `{ file = "path" }` |
| `port` | `1433` | Server port |
| `instance_name` | none | Named instance (`host\instance`) |
| `conn_timeout_secs` | `30` | Connection timeout |
| `cdc_enabled` | `true` | Check when connecting that CDC is enabled on the database |
| `stream_poll_interval_ms` | `5000` | Time between polls |
| `max_events_per_poll` | `10000` | Rows per poll and capture instance |
| `prereq_pool_size` | `4` | Concurrent metadata connections |
| `table_include_list` | empty (all CDC-enabled) | `schema.table` names or [patterns](@/docs/config-reference.md#table-filter-patterns); takes precedence over the exclude list |
| `table_exclude_list` | empty | Ignored when the include list is set |


## 7. Monitoring

Alert on `rustcdc_runtime_health{verdict="stalled"}` and route by `rustcdc_runtime_stall_cause`:
`unconfirmed_source_position`, `poll_loop_not_turning`, `consumer_not_acknowledging` or `delivery_failing`.
`rustcdc_source_consecutive_poll_errors` counts polling errors. All metrics and thresholds are in
[operations](@/docs/operations.md#key-metrics-to-watch).

A stopped capture job looks like a quiet database (`idle`), so monitor the SQL Server Agent jobs on the server.


## 8. Behavior when things go wrong

### CDC not enabled on table

**Symptom:** no events for a table, or a startup error about a missing capture instance. Enable CDC on the
table as in step 3 and grant access as in step 4.

### CDC cleanup has removed old LSNs

**Symptom:** the connector stops with an error that names a table and says that CDC cleanup removed changes the
stream has not read.

The pipeline was down for longer than the CDC retention (3 days by default), or the capture instance was
disabled and enabled again. The changes in between are lost to the stream:

1. Raise the retention above your longest downtime:

   ```sql
   EXEC sys.sp_cdc_change_job @job_type = N'cleanup', @retention = 14400;   -- minutes; 10 days
   ```
2. Clear the checkpoint: for `local_fs` delete `checkpoint/` under `state.dir`; for `kafka_topic` run
   `rustcdc init-state --config-file cdc.toml --force`.
3. Start with `snapshot_tables` set, and reconcile deletes in the destination.

**Limit:** a pipeline that was first started before SQL Server had captured any change, and was stopped within
about 30 seconds, has no position to check. Changes cleaned up while it is down are missed without this error.

### SQL Server Agent not running

**Symptom:** the source table changes but its change table stays empty. Start the Agent (see
[step 1](#step-1-enable-sql-server-agent)).

### TLS certificate errors in dev environments

SQL Server uses a self-signed certificate by default. Set `ca_cert_path` to your CA, or, for development only:

```toml
[source.sqlserver.transport]
mode = "tls"
allow_invalid_certificates = true
```
