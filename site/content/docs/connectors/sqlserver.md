+++
title = "SQL Server connector"
description = "Capture SQL Server changes with rustcdc from CDC change tables: setup, capture instances, retention cleanup, Azure SQL, RDS and Always On."
weight = 53
+++

rustcdc captures SQL Server changes by polling the change tables of SQL Server's built-in
**CDC feature** and turning each row into a rustcdc event. It needs CDC enabled on the database
and each table, SQL Server Agent running, and a user that can read the `cdc` schema — no plugins
or server extensions. Tested on SQL Server 2017, 2019, 2022 and 2025
([Supported versions](@/docs/supported-versions.md)).


## 1. Overview

SQL Server CDC copies row-level changes from the transaction log into one **change table** per
tracked source table. The connector polls these tables and converts their rows into the
rustcdc event envelope.

### What is captured

| Change type | Captured | Notes |
|---|---|---|
| `INSERT` | yes | Full `after` row |
| `UPDATE` | yes | Full `before` + `after` |
| `DELETE` | yes | Full `before` |
| DDL changes | partial | Column additions captured; column drops may require re-enabling CDC on the table |
| Column types | yes | Every row carries its table's declared columns in `shape` — see [Declared column types](#declared-column-types) |
| `TRUNCATE` | opt-in | SQL Server CDC alone cannot log TRUNCATE. With `capture_truncate_events = true` the connector installs a database-level DDL trigger + shadow table and emits a `truncate` event positioned after all DML at the captured LSN |

### Minimum requirements

| Requirement | Value |
|---|---|
| SQL Server version | 2016 (13.x) or later is accepted; 2017–2025 are tested. Earlier versions are refused at startup |
| Edition | Enterprise, Developer, Standard, Web (not Express) |
| SQL Server Agent | must be running (drives the CDC cleanup and capture jobs) |
| User privilege | `db_datareader` on CDC change tables + `EXECUTE` on CDC system procedures |


## 2. How the connector works

### Change tables

When CDC is enabled on a table, SQL Server creates a corresponding change table
in the `cdc` schema (e.g., `cdc.dbo_orders_CT`). The table has one row for every
captured change, with columns:

| Column | Description |
|---|---|
| `__$start_lsn` | Log Sequence Number of the committed transaction |
| `__$end_lsn` | Always `NULL` (reserved) |
| `__$seqval` | Sequence within a transaction |
| `__$operation` | `1` = delete, `2` = insert, `3` = before-update, `4` = after-update |
| `__$update_mask` | Bitmask of changed columns |
| _all source columns_ | Actual column values |

### Declared column types

Column values are text, so a consumer needs the types to decode them. Every row carries its
table's `shape` — declared types, nullability and key. Stream rows take it from the capture
instance they were read through, so a new capture instance brings a new shape; snapshot rows
take it from the catalogue read at snapshot start. See
[Schema Evolution](@/docs/schema-evolution.md#every-row-carries-its-shape).

Types come from `sys.columns`, reached through the capture instance, so lengths, precision
and scale survive: `decimal(12,4)`, `nvarchar(255)`, `datetime2(3)`. An alias type or UDT
reports its own name. `cdc.captured_columns` alone carries only the base type name, which is
why it is not the source.

No extra privilege beyond the `db_datareader` the connector already needs.

### How values are written

A row carries every captured column. A NULL is written as `null` in the snapshot and in the
stream alike; a missing key would read as a column that was not captured.

### Changing a captured table

A capture instance records the columns it was created with, so a new column needs a new
instance. SQL Server allows two per table; the procedure is:

1. `ALTER TABLE` the source table.
2. `sp_cdc_enable_table` with a new `@capture_instance` name.
3. Once the connector has picked it up, `sp_cdc_disable_table` the old instance.

While both exist, both record every change. The connector reads the older instance up to the
newer one's first LSN and the newer from there, so each change arrives once, carrying the shape
of the instance current when it was written. The table gets an `ALTER_TABLE` schema event, not
a `DROP_TABLE` and `CREATE_TABLE`. Instances with the same first LSN go to the one created
later.

**Limit.** A captured column whose source column has been dropped reports
`data_type = "unknown"` rather than being omitted — omitting it would describe a table the
change rows do not match.

### Polling

The connector periodically polls each change table using
`cdc.fn_cdc_get_all_changes_<capture_instance>()`. On each poll:

1. Reads changes since the last confirmed LSN
2. Converts them into rustcdc events
3. Delivers them to the sink
4. Advances the checkpoint to the highest LSN the sink acknowledged

The polling interval is `stream_poll_interval_ms` (default 5000 ms).

### Initial snapshot

On first run, the connector:

1. Records the current maximum LSN from `sys.fn_cdc_get_max_lsn()`
2. Scans all tracked tables and emits `read` events
3. Sets the checkpoint to the LSN recorded in step 1
4. Begins polling for changes from that LSN


## 3. Setting up SQL Server

### Step 1 — enable SQL Server Agent

SQL Server CDC requires the SQL Server Agent service to run the capture and
cleanup jobs. Start it if not already running:

```sql
-- Check Agent status
SELECT name, status_desc FROM sys.dm_server_services WHERE servicename LIKE 'SQL Server Agent%';
```

On Windows:
```
Services → SQL Server Agent → Start
```

On Linux (SQL Server on Linux):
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

-- Verify:
SELECT name, is_cdc_enabled FROM sys.databases WHERE name = 'mydb';
```

### Step 3 — enable CDC on each table

```sql
USE mydb;
GO

EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo',
    @source_name   = N'orders',
    @role_name     = NULL,           -- NULL = no gating role; restrict via user grants instead
    @supports_net_changes = 1;       -- enables net-changes queries (optional)
GO

-- Repeat for each table:
EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo',
    @source_name   = N'customers',
    @role_name     = NULL;
GO

-- Verify:
SELECT s.name AS schema_name, t.name AS table_name, t.is_tracked_by_cdc
FROM sys.tables t
JOIN sys.schemas s ON t.schema_id = s.schema_id
WHERE t.is_tracked_by_cdc = 1;
```

### Step 4 — create a CDC user

```sql
-- Create login and user
CREATE LOGIN cdc_user WITH PASSWORD = 'changeme';
CREATE USER  cdc_user FOR LOGIN cdc_user;

-- Grant minimum required privileges:

-- Read CDC change tables
ALTER ROLE db_datareader ADD MEMBER cdc_user;

-- Execute CDC table-valued functions
GRANT EXECUTE ON SCHEMA::cdc TO cdc_user;

-- Read system LSN functions
GRANT VIEW DATABASE STATE TO cdc_user;

-- If the connector needs to query sys.columns for schema introspection:
GRANT VIEW DEFINITION ON SCHEMA::dbo TO cdc_user;
```

### Step 5 — configure `cdc.toml`

```toml
[source]
type     = "sqlserver"      # alias: "mssql"
host     = "localhost"
port     = 1433
user     = "cdc_user"
password = { env = "MSSQL_PASSWORD" }
database = "mydb"

cdc_enabled             = true
cdc_schema              = "cdc"
conn_timeout_secs       = 15
stream_poll_interval_ms = 500
max_events_per_poll     = 1000
prereq_pool_size        = 4

# "schema.table" names or globs ("dbo.*"), case-insensitive
table_include_list = ["dbo.orders", "dbo.customers"]
table_exclude_list = []

[source.transport]
mode = "tls"                          # SQL Server negotiates TLS by default
allow_invalid_certificates = true     # dev/test only — self-signed server certs
```

### Step 6 — run

```bash
export MSSQL_PASSWORD="changeme"
rustcdc run --config-file cdc.toml
# (only the kafka_topic state backend needs a one-time `rustcdc init-state` first)
```


## 4. Cloud databases

### Azure SQL Database

Azure SQL Database has CDC available in the General Purpose and Business Critical
tiers. It is not available in the Basic/Standard tiers.

Enable CDC the same way as on-premises:

```sql
EXEC sys.sp_cdc_enable_db;
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders', @role_name = NULL;
```

> **Note:** SQL Server Agent is managed by Azure and is always running. You do
> not need to start it manually.

**Connection string:** use the Azure SQL fully qualified domain name as `host`:
```toml
host = "myserver.database.windows.net"
port = 1433
```

**Authentication:** rustcdc supports SQL authentication (username and password). Azure AD
(Entra ID) authentication is not supported.

### Amazon RDS for SQL Server

CDC is available on RDS SQL Server Enterprise and Standard editions. Enable it via
RDS-specific stored procedures:

```sql
EXEC msdb.dbo.rds_cdc_enable_db 'mydb';
```

Then enable per-table CDC using the standard `sp_cdc_enable_table` procedure.

> **Note:** on RDS, the SQL Server Agent jobs are managed by AWS. You do not need
> to start them manually.


## 5. Supported topologies

### Standalone instance

Standard setup. One connector per database.

### Always On Availability Groups

SQL Server CDC change tables exist on the primary replica only. The connector
must connect to the primary listener endpoint.

After a failover:
1. The new primary already has the CDC change tables (they are replicated as part
   of the AG database).
2. Update `source.host` to the AG listener DNS name (this usually stays constant
   across failovers).
3. Restart the connector. It resumes from the last confirmed LSN.

### Multiple pipelines against the same database

Each pipeline must use distinct `table_include_list` entries or distinct CDC
capture instances. Two connectors polling the same change table with the same LSN
will produce duplicate events.


## 6. Configuration reference

```toml
[source]
type     = "sqlserver"   # or "mssql"

# Connection
host     = "localhost"
port     = 1433
user     = "cdc_user"
password = { env = "MSSQL_PASSWORD" }
database = "mydb"
instance_name = "SQLEXPRESS"       # optional — named instances (host\instance)
conn_timeout_secs = 15

# CDC objects
cdc_enabled = true                 # verify CDC is enabled on the database at connect time
cdc_schema  = "cdc"                # schema where CDC change tables and functions live

# Polling
stream_poll_interval_ms = 500
max_events_per_poll     = 1000
prereq_pool_size        = 4        # metadata connection pool size

# TRUNCATE capture (opt-in): installs a database-level DDL trigger + shadow
# table, because SQL Server CDC alone cannot log TRUNCATE
capture_truncate_events = false

# Table filtering ("schema.table" names or globs; include takes precedence)
table_include_list = ["dbo.orders", "dbo.customers"]
table_exclude_list = []

# Transport — SQL Server negotiates TLS by default
[source.transport]
mode = "tls"
# ca_cert_path               = "/etc/ssl/ca.pem"   # custom CA; system store if absent
# allow_invalid_certificates = false               # dev/test only (self-signed certs)
# allow_invalid_hostnames    = false               # dev/test only
```

### Field details

| Field | Default | Description |
|---|---|---|
| `host` / `user` / `password` / `database` | — | Connection parameters; `password` accepts `{ env = "VAR" }` or `{ file = "path" }` |
| `port` | `1433` | Server port |
| `instance_name` | none | Named SQL Server instance (`host\instance`) |
| `conn_timeout_secs` | `30` | TCP connection timeout in seconds |
| `cdc_enabled` | `true` | Verify database-level CDC is enabled at connect time |
| `cdc_schema` | `"cdc"` | Schema where CDC change tables and functions live |
| `stream_poll_interval_ms` | `5000` | Milliseconds between change table polls |
| `max_events_per_poll` | `10000` | Maximum rows fetched per poll per table |
| `prereq_pool_size` | `4` | Number of concurrent metadata connections |
| `capture_truncate_events` | `false` | Opt-in TRUNCATE capture via DDL trigger + shadow table; the connector reports the `truncate` capability only when enabled |
| `table_include_list` | empty (= all CDC-enabled) | `schema.table` names or [globs](@/docs/config-reference.md#table-filter-patterns); takes precedence over the exclude list |
| `table_exclude_list` | empty | `schema.table` names or [globs](@/docs/config-reference.md#table-filter-patterns) to suppress; ignored when the include list is non-empty |


## 7. Monitoring

| Metric | Type | Description |
|---|---|---|
| `rustcdc_runtime_health{verdict=…}` | gauge (one-hot) | `healthy` \| `idle` \| `stalled` \| `not_running` — alert on `stalled` |
| `rustcdc_runtime_stall_cause{cause=…}` | gauge | Present only while stalled: `unconfirmed_source_position` \| `poll_loop_not_turning` \| `consumer_not_acknowledging`. Route the page on this |
| `rustcdc_runtime_poll_age_ms` | gauge | Milliseconds since the last poll returned, empty batches included — the poll loop's own liveness |
| `rustcdc_runtime_delivery_age_ms` | gauge | Milliseconds since events last arrived. High on its own just means the source is quiet — do not alert on it |
| `rustcdc_source_consecutive_poll_errors` | gauge | CDC polling errors since last success |
| `rustcdc_runtime_checkpoint_age_ms` | gauge | Age of last durable checkpoint (milliseconds) |
| `rustcdc_runtime_events_committed_total` | counter | Total events acknowledged and checkpointed |


## 8. Behavior when things go wrong

### CDC not enabled on table

**Symptom:** connector starts but no events appear for a specific table, or
startup fails with a message about a missing capture instance.

**Resolution:**
```sql
USE mydb;
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders', @role_name = NULL;
```

### CDC cleanup has removed old LSNs

**Symptom:** connector fails or skips events because the stored LSN is older than
the oldest available LSN in the change tables.

**Cause:** the SQL Server CDC cleanup job has purged old change table rows, and
the connector's checkpoint points to a LSN that no longer exists.

**Resolution:** the stored LSN is unrecoverable — re-snapshot. Remove the checkpoint state (for `local_fs`: delete the `checkpoint/`
directory under `state.dir`; for `kafka_topic`: re-seed with
`rustcdc init-state --config-file cdc.toml --force`), then start with
`snapshot_tables` configured so the tables are re-read before streaming.

To prevent this, adjust the CDC retention period:
```sql
EXEC sys.sp_cdc_change_job
    @job_type = N'cleanup',
    @retention = 14400;   -- 14400 minutes = 10 days (default: 4320 = 3 days)
```

### CDC disabled and re-enabled under the same capture instance

**Symptom:** after `sp_cdc_disable_table` and `sp_cdc_enable_table` for a captured table, the
connector stops with the same "no longer retained" error as above.

**Cause:** changes made while CDC was off were never captured, and the new instance's history
starts after the checkpoint. Continuing would hide that gap, so the connector stops.

**Resolution:** change a captured table with a second capture instance instead — see
[Changing a captured table](#changing-a-captured-table). If CDC was already disabled and
re-enabled, re-snapshot as above.

### SQL Server Agent not running

**Symptom:** CDC change tables exist but contain no rows even though the source
table is being modified.

**Cause:** the SQL Server Agent (which runs the CDC capture job) is stopped.

**Resolution:** start SQL Server Agent (see [Step 1](#step-1-enable-sql-server-agent)).

### TLS certificate errors in dev environments

**Symptom:** connection fails with a TLS certificate error in a local or
containerised environment (self-signed server certificate).

**Resolution:** for development only:
```toml
[source.transport]
mode = "tls"
allow_invalid_certificates = true
```

Do not set this in production — provide the CA instead via
`transport.ca_cert_path`.
