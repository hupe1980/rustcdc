+++
title = "Embedded pipeline operations"
description = "Run an application that embeds rustcdc: keep source logs long enough, alert on health verdicts, rotate credentials and recover when changes are lost."
weight = 100
+++

To operate an application that embeds the rustcdc library, keep the source's log for longer than your
longest outage, alert on the runtime's health verdict instead of flat counters, and snapshot again when
the source has discarded what the checkpoint needs. For the `rustcdc` server, see the
[incident runbook](@/docs/runbook.md) and [Operations](@/docs/operations.md).

## What the examples assume {#integration-scaffolding-assumptions}

The library ships no binary, HTTP server or signal handler. Below, `rustcdc` is the name of **your**
systemd service, `http://localhost:9090/metrics` the endpoint it serves, and `/var/rustcdc` its
`FileCheckpoint` directory. [Deployment](@/docs/deployment.md) shows how to serve health and metrics.

## PostgreSQL Source Management

Server settings, the role and the publication are described in
[Setting up PostgreSQL](@/docs/connectors/postgres.md#3-setting-up-postgresql). For an embedded
pipeline:

- **Create the slot yourself**, or set `PostgresSourceConfig::create_replication_slot_if_missing = true`
  for the first start only. A slot that is recreated later starts at the current position.
- **Stop the pipeline before you drop or advance the slot.** A running stream holds it, and PostgreSQL
  answers `SQLSTATE 55006`, *"replication slot is active for PID N"*. The server may take a moment to
  release it.
- **Watch what the slot retains.** An unread slot keeps WAL until the disk is full, and holds back
  vacuum on the catalogue.

```sql
SELECT slot_name, active, active_pid, confirmed_flush_lsn,
       pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS retained_bytes
FROM pg_replication_slots;
```

`max_slot_wal_keep_size` caps the retained WAL. Past the cap the slot is
[invalidated](@/docs/connectors/postgres.md#an-invalidated-slot) and you have to snapshot again.

### When the checkpoint and the slot no longer fit

Starting the stream fails with an `Unrecoverable` error when the checkpoint is past the end of the
server's WAL, or when the connector had to create the slot and it starts after the checkpoint. Typical
causes are a server restored to an earlier point, a promoted standby that was behind, or a dropped slot.

**Changes between the two positions may be missing, and only a new snapshot reads them.** Never move the
checkpoint to the slot's position to clear the error: the pipeline then starts and silently skips every
change in between. [Force a re-snapshot](#forcing-a-re-snapshot) instead.

*Limit:* a slot that somebody else recreated or advanced is not detected. Snapshot again after either.

## MySQL Source Management

Server settings and grants are described in
[Setting up MySQL](@/docs/connectors/mysql.md#3-setting-up-mysql).

### Binlog Retention Strategy

Set `binlog_expire_logs_seconds` above your longest outage and let the server purge. If you purge by
hand, never purge a file the checkpoint still needs: `offset.binlog_file` in
`/var/rustcdc/checkpoint_mysql.json` (`checkpoint_mariadb.json` for MariaDB) names the oldest one. A
restart after its binlogs were purged fails and needs a new snapshot.

### Which position does a restart use?

| Configuration | Checkpoint | Restart |
|---|---|---|
| `gtid_mode_enabled = true` | Has a GTID set | From the GTID set. Works on another server of the same topology |
| `gtid_mode_enabled = true` | Has none | **Refused**: turn the setting off, or snapshot again |
| `gtid_mode_enabled = false`, and MariaDB | Any | From binlog file and position, valid only on the server that wrote them |

## SQL Server Source Management

Enabling CDC, the Agent and the reader's grants are described in
[Setting up SQL Server](@/docs/connectors/sqlserver.md#3-setting-up-sql-server).

The cleanup job deletes change rows after 3 days by default, whether or not they were read. Raise the
retention above your longest outage:

```sql
EXEC sys.sp_cdc_change_job @job_type = N'cleanup', @retention = 14400;   -- minutes: 10 days
```

`SELECT sys.fn_cdc_get_max_lsn();` shows the newest position the capture job has reached. If it stands
still while tables change, check that SQL Server Agent is running.

`stream_poll_interval_ms` and `max_events_per_poll` trade latency against load on the server. Change one
at a time and compare `rustcdc_runtime_replication_lag_ms`. No starting profile has been measured.

## Structured Log Field Schema

The library logs through `tracing`. Connection events carry stable fields:

| `event` | Level | Fields |
|---|---|---|
| `source_connected` | INFO | `source_type` |
| `source_disconnected` | INFO | `source_type` |
| `connection_error` | ERROR | `source_type`, `error` with credentials redacted |

A connection without certificate checks logs a warning under the target
`rustcdc::transport::security`. Everything else in the log is text for people: alert on metrics.
`StructuredLogger` has further methods, for snapshots, streams, checkpoints and transforms, which only your
own code calls.

## Metric Alerting and Monitoring

`admin_metrics_prometheus()` renders the Prometheus text you serve. The `metrics` feature also exports
OpenTelemetry instruments, whose names translate to the same series.

| Only in | Signals |
|---|---|
| Prometheus text | Health verdict and stall cause, liveness, readiness, idempotency counters, skipped events |
| OpenTelemetry | Errors, lag in events, histograms of event processing and checkpoint commits |

*Limit:* the OpenTelemetry instruments for checkpoint offset, snapshot progress, buffer size and filtered
events are never fed by the runtime.

### Recommended Alert Thresholds

The thresholds are starting points, not measured values.

**Page:**

| Metric | Condition | Meaning |
|---|---|---|
| `rustcdc_runtime_health{verdict="stalled"}` | `== 1` for 5 min | Progress has stopped. `rustcdc_runtime_stall_cause` names the owner |
| `rustcdc_runtime_liveness` | `== 0` | The runtime has stopped |
| `rustcdc_replication_slot_lag_bytes` | Growing for 15 min, or above 25 % of the free WAL volume | PostgreSQL retains WAL. A constant value is normal |
| `rustcdc_replication_slot_wal_status{status="unreserved"}` | `== 1` | The slot is lost at the next server checkpoint unless the pipeline catches up |
| `rustcdc_runtime_events_skipped_total` | Any increase | `TransformErrorPolicy::Skip` dropped an event for good. Recover it from the dead-letter handler |

**Ticket:**

| Metric | Condition | Meaning |
|---|---|---|
| `rustcdc_transform_rules_unmatched{kind="mask"}` | Present after real traffic | **A column is shipping in clear text.** Fix the path, or mask before the stage that moves the field |
| `rustcdc_transform_rules_unmatched{kind="route"}` | Present after real traffic | Events go to the default destination |
| `rustcdc_transform_rules_unmatched{kind="filter"}` | Present after real traffic | A filter never matches, usually a typo |
| `rustcdc_runtime_idempotency_evictions_total` | Steady growth | Older duplicates pass. Raise `IdempotencyOptions::capacity` |
| `rustcdc_runtime_idempotency_unidentifiable_total` | Growth on a keyed table | Key columns are missing from the row image |
| `rustcdc_runtime_replication_lag_ms` | High **and** the verdict is `healthy` | The pipeline is behind |

`rustcdc_runtime_replication_lag_ms` is the age of the newest event, so it grows while the source is
quiet. `rustcdc_runtime_checkpoint_age_ms` does too: a quiet pipeline writes its position at most every 30
seconds. Never alert on either alone.

```yaml
groups:
  - name: rustcdc
    rules:
      - alert: CdcStalled
        expr: rustcdc_runtime_health{verdict="stalled"} == 1
        for: 5m
      - alert: CdcStopped
        expr: rustcdc_runtime_liveness == 0
        for: 1m
      - alert: CdcBehind
        expr: >
          rustcdc_runtime_replication_lag_ms > 30000
          and on (job, instance) rustcdc_runtime_health{verdict="healthy"} == 1
        for: 5m
```

### Health verdict: idle vs stalled

`RuntimeAdminSnapshot::health` tells a quiet database from a hung connection, which `state=running` does
not:

| Verdict | Meaning | Alert? |
|---|---|---|
| `Healthy` | Polls return and events arrive | No |
| `Idle` | Polls return and the source has nothing new | No |
| `Stalled { cause, reason }` | Progress has stopped | **Yes** |
| `NotRunning` | Not started, or stopped | Only if unintended |

| `rustcdc_runtime_poll_age_ms` | `rustcdc_runtime_delivery_age_ms` | Verdict |
|---|---|---|
| Low | Low | `Healthy` |
| Low | High | `Idle`: the database is quiet |
| High | Any | `Stalled`, cause `poll_loop_not_turning` |

`rustcdc_runtime_stall_cause{cause="…"}` exists only while stalled. Route on it:

| `cause` | Act on | First step |
|---|---|---|
| `source_position_lost` | Database | The slot was invalidated. [Snapshot again](#forcing-a-re-snapshot); a restart does not help |
| `unconfirmed_source_position` | Database | It did not accept the checkpointed position and keeps retaining log |
| `delivery_failing` | Destination | It refuses the current batch. Needs `record_delivery_failure` in your loop |
| `poll_loop_not_turning` | Your process | A poll hangs or nothing polls. Restart |
| `consumer_not_acknowledging` | Your process | Your loop stopped calling `commit_ack` |

The causes, their conditions and how to compare two verdicts are in the
[API guide](@/docs/api.md#health-verdict).

## Troubleshooting Common Failures

See [Troubleshooting](@/docs/troubleshooting.md) for diagnosis by symptom.

### Checkpoint Owner-Lease Conflict

```text
checkpoint owner lease conflict for '/var/rustcdc': a running process holds it (HOSTNAME:PID)
```

A process is running against this directory: stop it, or give each runtime its own directory. The kernel
releases the lock when the owner exits, so there is nothing to delete after a crash. On a filesystem that
refuses locks, the error says so and names the file to delete once you have confirmed that the owner is
gone.

*Limit:* a filesystem that does not share locks between hosts cannot keep two hosts apart at start. The
displaced one is stopped at its next checkpoint write.

## Secret Rotation

An embedded source resolves a deferred `SecretString` on every connect, so a new value is used at the next
reconnect. A literal one needs a restart.

To rotate without a failed login in between, use two accounts:

1. Create a second account with the same grants. On SQL Server, add it to the CDC role as well.
2. Point your application's secrets at it and restart. Capture resumes from the checkpoint.
3. Check for `source_connected` in the log, then remove the old account.

With a single account, the old password stops working for new connections as soon as you change it. A
running stream keeps its connection until it reconnects.

## Disaster Recovery

### Forcing a re-snapshot

Snapshot again when the source can no longer supply the changes the checkpoint needs. The connector stops
with a non-retryable error that names the cause:

| Source | Cause |
|---|---|
| PostgreSQL | The slot was dropped, invalidated or no longer fits the checkpoint |
| MySQL, MariaDB | The binlogs were purged past the checkpoint |
| SQL Server | CDC cleanup removed changes past the checkpoint |

1. Stop the pipeline and keep a copy of the checkpoint directory.
2. Remove **both** checkpoint files. `<source>` is `postgres`, `mysql`, `mariadb` or `sqlserver`:

   ```bash
   rm -f /var/rustcdc/checkpoint_<source>.json \
         /var/rustcdc/checkpoint_<source>_snapshot.json
   ```

3. PostgreSQL: drop the slot if it still exists, and create it again:

   ```sql
   SELECT pg_drop_replication_slot('rustcdc_slot');
   SELECT pg_create_logical_replication_slot('rustcdc_slot', 'pgoutput');
   ```

4. Start with a snapshot of every captured table. Without one, the pipeline starts at the current position
   and skips the gap.
5. Expect every row again, as `read` events: the destination has to apply them as upserts.
6. Reconcile deletes. A row deleted during the gap is in neither the snapshot nor the stream, so a mirror
   keeps it.

### The source database is unavailable

Nothing has to be done in rustcdc: a running pipeline retries within its `ConnectionRetryPolicy`, and a
restart continues from the checkpoint. Before you restart, check that the slot, binlog or change tables
still reach back to it.

### A checkpoint file is corrupt

The file carries a SHA-256 checksum, and loading a damaged one fails with *"failed its integrity check"*.
Restore it from a backup or with `FileCheckpoint::restore_from_record`, or
[snapshot again](#forcing-a-re-snapshot). A restored older checkpoint replays the events since then, as
long as the source still has them.

### Shutting down

A process that exits without a shutdown call replays its unacknowledged batch on the next start. To avoid
that, call `CdcRuntime::drain_and_stop()` from your signal handler and **apply the events it returns**: the
checkpoint is already past them. `force_stop()` returns them without committing, so they replay.

## Pausing a backfill {#planned-maintenance-schedule}

To take read load off the source during an incremental snapshot, pause the chunk reads and leave capture
running:

```rust
# use rustcdc::CdcRuntime;
# async fn example(runtime: &mut CdcRuntime) -> rustcdc::Result<()> {
runtime.pause_incremental_snapshot().await?;
// Later: continues at the chunk it stopped at.
runtime.resume_incremental_snapshot().await?;
# Ok(())
# }
```

The pause survives a restart, so check `admin_snapshot().incremental_snapshot` for a forgotten one.
`stop_incremental_snapshot()` abandons the snapshot, across restarts too, including tables named in the
configuration. Request the tables again to start over.

From another task, use `control_handle()`. It answers once the checkpoint holds the change.

*Limit:* the calls above become durable with the next checkpoint write, at the latest in `stop()`. After a
crash before that, repeat them.

## Escalation

Report a defect in rustcdc, above all any risk of data loss, as a
[GitHub issue](https://github.com/hupe1980/rustcdc/issues) with the output of `admin_snapshot_json()` and
the log around the first error.
