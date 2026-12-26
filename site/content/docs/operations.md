+++
title = "Running the server in production"
description = "Run the rustcdc server in production: CLI commands, health probes, metrics to alert on, doctor checks, replay, state migration and Kubernetes manifests."
weight = 60

[extra]
seo_title = "Run a CDC server in production"
+++

To run `rustcdc` in production, probe `/livez` and `/readyz`, alert on
`rustcdc_runtime_health` and its stall cause, stop it with `SIGTERM`, and deploy one replica
with `strategy: Recreate`. For incidents, use the [runbook](@/docs/runbook.md).


## 1. CLI reference

```
rustcdc [OPTIONS] <COMMAND>

  -V, --version                  Print the version and exit
  -c, --config-file <FILE>       Path to the TOML config file (default: ./cdc.toml)
      --log-level <LEVEL>        trace | debug | info | warn | error | off [env: RUSTCDC_LOG_LEVEL]
      --log-format <FORMAT>      text | json (default: text) [env: RUSTCDC_LOG_FORMAT]
```

Logs go to stderr. An unknown log level or format is an error.

| Command | What it does |
|---|---|
| `init` | Writes a starter config file |
| `config-schema` | Prints the JSON Schema of the config file, for editors |
| `validate-config` | Loads and validates the config without connecting. `--print-json` prints it redacted |
| `test <FILE>` | Runs example events through transforms and routes, [offline](@/docs/transforms.md#5-testing-transforms) |
| `doctor pipeline` | Checks the source, Kafka topics, JSONL paths and remote offsets ([below](#doctor-pipeline)) |
| `doctor state` | Checks a PostgreSQL or Redis checkpoint without taking its lease ([below](#doctor-state)) |
| `dry-run` | Sends synthetic events to the real sink ([§7](#7-dry-run)) |
| `init-state` | Creates the Kafka, PostgreSQL or Redis checkpoint state. `--force` is Kafka only |
| `run` | Starts the pipeline |
| `status` | Queries a running instance |
| `snapshot` | Backfills tables on a running instance ([§6b](#6b-backfill-a-table-without-a-restart)) |
| `inspect-checkpoint` | Prints the stored checkpoint ([§4](#4-inspect-checkpoint)) |
| `replay` | Delivers events from a JSONL file ([§5](#5-replay-events)) |
| `migrate-state` | Copies remote state into a local directory ([§6](#6-migrate-state)) |
| `webhook-keygen` | Generates a webhook signing key. `--scheme ed25519` (default) or `hmac-sha256` |

Commands exit 0 on success and 1 on failure; invalid command-line syntax exits 2. `test` has its
own codes: 0 all tests pass, 1 mismatch, 2 a file cannot be used, 3 the config needs a
WebAssembly module.

### `rustcdc init`

| Option | Default | |
|---|---|---|
| `--output <FILE>` | `cdc.toml` | Config path |
| `--profile <PROFILE>` | `dev` | `dev` or `prod` |
| `--state-dir <DIR>` | `./state` | State directory in the generated config |
| `--admin-bind <ADDR>` | `127.0.0.1:8080` | Admin address in the generated config |
| `--offline` | | Also writes `rustcdc.schema.json` beside the config, for editors without network access |
| `--force` | | Overwrites an existing config |

### `rustcdc run`

| Option | Default | |
|---|---|---|
| `--state-dir <DIR>` | config value | [env: `RUSTCDC_STATE_DIR`] |
| `--snapshot-table <SCHEMA.TABLE>` | config value | Repeatable. Replaces `snapshot_tables`; conflicts with `[incremental_snapshot]` |

### `rustcdc status` and `rustcdc snapshot`

Both call the admin API of a running instance and do not read the config file.

| Option | Command | |
|---|---|---|
| `--admin-url <URL>` | both | Default `http://127.0.0.1:8080` [env: `RUSTCDC_ADMIN_URL`] |
| `--admin-ca-file`, `--admin-client-cert-file`, `--admin-client-key-file` | both | Custom CA and mTLS client certificate |
| `--admin-read-token-file <FILE>` | `status` | Default: the variable `RUSTCDC_ADMIN_READ_TOKEN` |
| `--require-running` | `status` | Exit 1 unless the state is `Running` |
| `--admin-write-token-file <FILE>` | `snapshot` | Default: the variable `RUSTCDC_ADMIN_WRITE_TOKEN` |
| `--signal-id <ID>`, `--message <TEXT>` | `snapshot` | Correlation id, and a note for the audit trail |

No command takes a token as a value, because `ps` and shell history would show it.

```bash
rustcdc status --require-running --admin-read-token-file /run/secrets/rustcdc-admin-read-token
```

### `rustcdc replay`

| Option | Default | |
|---|---|---|
| `--stdout` | | Print the events instead of delivering them to `[sink]` |
| `--limit <N>` | all | Stop after N events |
| `--skip-before-offset <OFFSET>` | | Skip events before this PostgreSQL position, such as `0/1A2B3C4D` |
| `--max-file-bytes <BYTES>` | none | Reject larger files |
| `--max-line-bytes <BYTES>` | 1048576 | Reject longer lines |


## 2. Health and status

| Endpoint | Token | Returns |
|---|---|---|
| `/healthz` | none | 200 while the HTTP server is up |
| `/livez` | none | 200, or 503 when the process should be restarted |
| `/readyz` | read | 200, or 503 until the source is connected, and while degraded or stalled |
| `/status` | read | State, health verdict, source, slot and snapshot progress as JSON |
| `/config` | read | The running configuration, credentials redacted |
| `/metrics` | read | Prometheus metrics |
| `/openapi.json` | none | OpenAPI 3.1 description of every admin endpoint, for client generators |
| `/ui` | in the page | The [console](@/docs/console.md) |

```bash
curl -H "Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN" http://localhost:8080/status
```

`/readyz` can be opened without a token only on a loopback bind, with
`probe_auth_mode = "allow_unauthenticated_loopback"`.

### What do the probes decide? {#what-the-probes-actually-decide}

`/livez` answers "should this process be restarted?" and `/readyz` answers "should a rollout
proceed?". An idle pipeline passes both: a quiet source is not a fault. `/readyz` answers 503
`initializing` until the source is connected, so a rollout does not go on over a pipeline that
never connected.

| Condition | `/livez` | `/readyz` | Why |
|---|---|---|---|
| Runtime in `Error` | 503 `error` | 503 | |
| Source poll errors for over 5 minutes | 503 `source-degraded-timeout` | 503 `source-degraded` | |
| Stalled: `poll_loop_not_turning` | 503 `poll-loop-stalled` after 120 s | 503 | The process is wedged; a restart is the remedy |
| Stalled: `source_position_lost` | 200 | 503 | PostgreSQL invalidated the slot. A restart cannot recreate it; see the [runbook](@/docs/runbook.md#slot-invalidated) |
| Stalled: `unconfirmed_source_position` | 200 | 503 | A restart fails the same way while the source keeps retaining log |
| Stalled: `consumer_not_acknowledging` | 200 | 503 | The sink is not draining |
| Stalled: `delivery_failing` | 200 | 503 | The sink keeps refusing the held batch, for example because a topic is missing |

A stalled `/readyz` body is `stalled:<cause>`, which `kubectl describe` shows. With
`periodSeconds: 10` and `failureThreshold: 3`, a wedged pod restarts after about three minutes. A
restart drops the in-flight batch and replays from the last checkpoint.

### Which metrics should I alert on? {#key-metrics-to-watch}

Prometheus rules for the conditions below ship in
[`monitoring/rustcdc_slo_alerts.yml`](https://github.com/hupe1980/rustcdc/blob/main/monitoring/rustcdc_slo_alerts.yml).
`rustcdc_runtime_health` and the other metrics of the library carry a `source_type` label; a rule
that does not name it matches every pipeline.

**Alert on these**

| Metric | Condition | Meaning |
|---|---|---|
| `rustcdc_runtime_health{verdict="stalled"}` | == 1 | Running without progress. Exactly one verdict is 1; `idle` is not a fault |
| `rustcdc_runtime_stall_cause{cause=…}` | present | Why it stalled. Exported only while stalled; route pages on it |
| `rustcdc_dlq_events_total` | any increase | Events quarantined to `[dlq]`. The checkpoint moved past them: **undelivered data** |
| `rustcdc_iceberg_dead_letter_rows_total{reason=…}` | any increase | Rows written to the Iceberg [dead-letter table](@/docs/iceberg.md#the-dead-letter-table). Not lost |
| `rustcdc_replication_slot_lag_bytes` | > 1 GiB sustained | PostgreSQL retains WAL for the slot; it can fill the volume or invalidate the slot |
| `rustcdc_replication_slot_wal_status{status="unreserved"}` | == 1 | The slot is lost at the next PostgreSQL checkpoint unless the pipeline catches up |
| `rustcdc_slo_checkpoint_age_seconds` | > 300 s and not `idle` | No checkpoint progress. Absent until the first checkpoint |
| `rustcdc_source_consecutive_poll_errors` | > 0 | The source connection is degraded |
| `rustcdc_runtime_recoverable_breaker_open_total` | increasing | The circuit breaker keeps opening |
| `rustcdc_end_to_end_ack_lag_seconds` | p95 > 30 s | Freshness: source commit to sink durability |
| `rustcdc_slo_readiness_ready_total / rustcdc_slo_readiness_checks_total` | < 0.999 | Readiness probes are failing |
| `rustcdc_admin_signal_worker_alive` | == 0 | Snapshot signals are accepted but not executed. Restart the process |
| `rustcdc_admin_signal_worker_panics_total` | any increase | A signal action panicked and was contained. Report it as a bug |
| `rustcdc_snapshot_requests_refused_total` | any increase | An accepted `execute_snapshot` was later refused; the notification stream has the reason |
| `rustcdc_sink_kafka_unkeyed_deletes_total` | any increase | A delete had no row key, so no tombstone was published |
| `rustcdc_audit_log_drop_total` | > 0 | The audit queue is full and entries were dropped |
| `rustcdc_lineage_events_total{outcome="failed"\|"dropped"}` | any increase | The [lineage](@/docs/lineage.md) graph is behind; the pipeline is unaffected |

**Read these when diagnosing**

| Metric | Meaning |
|---|---|
| `rustcdc_runtime_poll_age_ms` | Time since the last source poll returned. Growth means the poll loop is stuck |
| `rustcdc_runtime_delivery_age_ms` | Time since events last arrived. High on a quiet database; do not alert |
| `rustcdc_runtime_idempotency_evictions_total` | Growth means duplicates older than the dedup window pass through. Raise `runtime.idempotency.capacity` |
| `rustcdc_runtime_idempotency_unidentifiable_total` | Events without transaction metadata or a primary key, which are not deduplicated |
| `rustcdc_replication_slot_safe_wal_size_bytes` | WAL left before the slot is endangered. Absent when `max_slot_wal_keep_size` is unlimited |
| `rustcdc_replication_slot_spill_bytes_total`, `_stream_bytes_total` | Decoding the primary spilled to disk or streamed. See [Large transactions](@/docs/connectors/postgres.md#large-transactions) |
| `rustcdc_replication_slot_memory_exceeded_total` | Decoding outgrew `logical_decoding_work_mem` (PostgreSQL 19+) |
| `rustcdc_streamed_transactions_open`, `rustcdc_streamed_transaction_bytes{store=…}` | PostgreSQL transactions received before their commit, and the memory or disk they hold. A full spill volume stops the pipeline |
| `rustcdc_sink_kafka_tombstones_total` | Tombstones published. Zero is normal without deletes |
| `rustcdc_snapshot_tables_enqueued_total` | Tables accepted for on-demand backfill |
| `rustcdc_sink_*`, `rustcdc_iceberg_*` | The sink's own view of delivery, summed across all routes |

Durations are exported in seconds, except the library's `_ms` gauges. Read freshness as a
percentile, because an average hides a few very late events:

```text
histogram_quantile(
  0.95,
  sum by (le, sink) (rate(rustcdc_end_to_end_ack_lag_seconds_bucket[5m]))
)
```

It also rises while a restarted pipeline catches up. A sustained breach without a restart means
the sink cannot keep up.

After changing a rule, run `cargo xtask alert-rules` (syntax and rule tests) and the server's
`alert_rules` test, which checks that every referenced metric exists.


## 3. Graceful shutdown

On `SIGTERM` or `SIGINT` the server stops reading, flushes the in-flight batch, writes the
checkpoint, releases the owner lease and exits 0. Set `terminationGracePeriodSeconds` above
`runtime.sink_flush_timeout_ms` (default 60 s), for example 90.

After a `SIGKILL`, events delivered since the last checkpoint write are redelivered, and a
replacement may wait up to 60 s for the lease to expire.


## 4. Inspect checkpoint

```bash
rustcdc inspect-checkpoint --config-file cdc.toml
rustcdc inspect-checkpoint --config-file cdc.toml --schema-history
```

It prints `Checkpoint offset: …`, `Checkpoint: no checkpoint saved yet` or
`Checkpoint error: …`, then `Committed event count: N`. `--state-dir` reads a local directory
instead of the configured backend. `--schema-history` works for local state only. Kafka, PostgreSQL
and Redis are read without taking the pipeline's ownership, so a running pipeline is not disturbed.

### Checkpoint integrity

A checkpoint file carries a SHA-256 checksum and must be readable by its owner only (`0600`).
**Never edit one by hand**: the runtime refuses a file whose checksum does not match. To seed a
known position, run this from a checkout of the repository:

```bash
cargo run -p rustcdc --example seed_checkpoint --features postgres -- \
  --dir /var/lib/rustcdc/state/checkpoint \
  --source-type postgres \
  --committed-event-count 0 \
  --offset '{"lsn": 281474976711680, "slot_name": "cdc_slot"}'
```


## 4b. Check a pipeline before starting it

### Diagnose a pipeline {#doctor-pipeline}

`rustcdc doctor pipeline` checks source prerequisites, Kafka topics and JSONL paths without
starting capture. It creates no slot, topic or lease and sends no events. Run it with the
account, network and mounts that `run` will use.

```bash
rustcdc doctor pipeline -c cdc.toml
rustcdc doctor pipeline -c cdc.toml --json
```

It exits 0 only when every reported check passes. Loading the config and the network phase each
have a five-second budget; an endpoint that does not answer leaves the other results intact.
Unavailable evidence is `unknown`; a source, sink or fan-out it cannot check is `unsupported`.

With `--json` the result is an array. Automate on `scope`, `code` and `status`; each entry also
has `observed_at`, `guarantee`, `owner`, `action` and `verify`.

| Check | A pass means | Still to verify |
|---|---|---|
| SQL Server | Version, database CDC, metadata grants, writability policy, selected captures and minimum LSNs | Capture job progress, table and function grants, checkpoint continuity |
| MySQL and MariaDB | Global logging, row fidelity, direct replication grant and readable coordinates | Older binlogs, session overrides, `SELECT` and snapshot `LOCK TABLES` grants, unique server ID |
| PostgreSQL role | Replication privilege or superuser | Table grants and access through the replication protocol |
| Publication | The name exists in this database | Published operations and future changes |
| Slot | Idle, persistent `pgoutput` slot in this database, not invalidated | Checkpoint continuity and retained WAL |
| WAL | The server can decode logically | Slot capacity and lag |
| Tables | Every include pattern matches a published table | Tables created later |
| Replica identity | Selected tables have an identity for published updates and deletes | Sink key and before-image needs |
| Projection | No row filters or omitted ordinary columns | Generated columns and filter intent |
| Startup snapshot | Every named table is selected, published and has a primary key | `SELECT` grants, conditions and checkpoint state |
| Failover | Physical slots or the standby copy are ready ([below](#doctor-failover)) | Position and promotion safety |
| JSONL | A regular file, or a valid new path | Write and rotation rights, free space |
| Kafka | The predicted topics exist | Schema-event, snapshot-only and future topics; transactions |
| Remote offsets | The [checkpoint check](#doctor-state) passes | Write rights and later ownership |

#### Diagnose MySQL and MariaDB {#doctor-binlog}

| Finding | What to do |
|---|---|
| `binlog_primary_required` | `source.require_primary = true` needs global `read_only` off. Writable alone does not prove leadership |
| `binlog_disabled`, `binlog_format_incompatible` | Enable binary logging with `ROW` format. `binlog_format_check = false` skips the format check |
| `binlog_metadata_partial`, `binlog_image_partial` | Set `binlog_row_metadata` and `binlog_row_image` to `FULL`. Events already written stay partial |
| `binlog_json_partial` | Clear `binlog_row_value_options` on MySQL |
| `binlog_events_compressed` | Set `log_bin_compress=OFF` on MariaDB. Events already compressed cannot be read; take a new snapshot |
| `binlog_gtid_disabled` | Set `gtid_mode=ON` on MySQL, or leave `gtid_mode_enabled=false`. MariaDB needs `false` |
| `binlog_replication_unknown` | Grant `REPLICATION SLAVE` globally and directly; a role or schema grant is not enough |
| `binlog_position_unknown`, `binlog_position_missing` | Grant `REPLICATION CLIENT` (MySQL) or `BINLOG MONITOR` (MariaDB) and confirm that a log file exists |
| `binlog_tables_visible` | Passes. Tables this account cannot list are not included |
| `binlog_tables_empty`, `binlog_include_unmatched` | Check include and exclude patterns and table visibility. Views do not count |
| `binlog_tables_unknown`, `binlog_tables_limit` | Check metadata access, or narrow the selection |

If every check is `unknown`, check connectivity, credentials and TLS first. Patterns apply to all
databases on the server, so qualify them.

#### Diagnose SQL Server {#doctor-sqlserver}

Use the login and database of the stream.

| Finding | What to do |
|---|---|
| `sqlserver_metadata_denied`, `sqlserver_catalog_denied` | Check the [reader grants](@/docs/connectors/sqlserver.md): `SELECT` on the three CDC metadata tables, then each table and its gating role |
| `sqlserver_rows_denied` | Grant `SELECT` on `cdc.<capture instance>_CT` for every captured table |
| `sqlserver_instances_empty`, `sqlserver_catalog_unknown` | Check that CDC is enabled on the tables and visible to this login |
| `sqlserver_include_unmatched`, `sqlserver_tables_excluded` | Compare the patterns with the active capture instances |
| `sqlserver_instance_invalid` | Name capture instances with ASCII letters, digits and underscores only |
| `sqlserver_floor_unknown` | Check access to the capture instance and that the capture job has initialised it |

`cdc_enabled = false` skips the startup check, but a database without CDC still cannot stream.

#### Diagnose missing changes {#doctor-publication}

| Finding | What to do |
|---|---|
| `postgres_publication_empty` | The publication has no tables. Check the database and the publication |
| `postgres_tables_excluded` | `table_exclude_list` removes every published table |
| `postgres_include_unmatched` | See `coverage.first_unmatched_include`, a zero-based index into `table_include_list`. Check schema, spelling and partition routing |
| `postgres_identity_missing` | Set a replica identity. A deferrable primary key does not count as the default identity |
| `postgres_projection_review` | A row filter or column list is in effect. Confirm that it is intended |
| `postgres_snapshot_invalid` | Check the identifier; incremental tables need a schema |
| `postgres_snapshot_unpublished` | The table is not in the publication. Check spelling, case and partition routing |
| `postgres_snapshot_excluded` | The stream skips this table, so changes after the snapshot will not arrive |
| `postgres_snapshot_key_missing` | Add a primary key; `REPLICA IDENTITY FULL` is not enough to page through the table |

For snapshot findings, `snapshot_index` is the zero-based position in `snapshot_tables` or
`incremental_snapshot.tables`. The `coverage` object counts tables without naming them:

```bash
rustcdc doctor pipeline -c cdc.toml --json | jq '.[] | select(.scope == "source.tables")'
```

#### Check JSONL paths {#doctor-file}

| Code | What to do |
|---|---|
| `file_jsonl_regular` | Passes. Verify append rights, rotation rights and free space |
| `file_jsonl_missing` | Startup creates the file and its directories. Verify creation rights |
| `file_jsonl_invalid`, `file_jsonl_parent_invalid` | Use a path with a filename whose parents are directories |
| `file_jsonl_not_regular` | Use a regular file, not a directory, device, pipe or symbolic link |
| `file_jsonl_unknown` | Check that the mount is available and can be traversed |

A named file sink also gets a `sink.route` finding with a zero-based `route_index`:
`route_matched`, `route_unmatched` (check rule order and filters) or `route_selection_unknown`
(check source coverage and dynamic transforms).

#### Verify Kafka routes {#doctor-kafka}

The first `sink.topic` finding is the default `[sink]`. Each further one has the zero-based
`route_index` of its `[[pipeline.routes]]` entry. The first matching route takes the row, so a
broad pattern can leave a later route without matches.

```bash
rustcdc doctor pipeline -c cdc.toml --json |
  jq '.[] | select(.scope == "sink.topic") | {route_index, code, topics}'
```

| Code | What to do |
|---|---|
| `kafka_topic_visible` | Passes. Read `topics.write` for the WRITE permission |
| `kafka_topic_not_visible` | Create the topic, or check the cluster and the DESCRIBE permission |
| `kafka_topic_unknown` | Check connectivity and security settings |
| `kafka_write_denied` | Grant WRITE on the topics to the client principal |
| `kafka_topic_render_failed` | Check topic naming rules, length and collisions |
| `kafka_selection_unknown` | A topic template needs a complete source selection. Check source coverage and transforms |
| `kafka_fallback_unused` | Passes. No predicted row uses the default topic |
| `route_unmatched` | Check order, pattern, stream selection and transforms |

`topics.expected`, `topics.missing` and `topics.render_errors` are counts; `topics.missing` is
null when the broker could not answer. `topics.write` is `allowed`, `denied` or `unknown`; a
broker that does not report operations gives `unknown`.

Limits: the check covers up to 4,096 tables and predicts topics from synthetic rows. Outbox and
WebAssembly transforms make the prediction `unknown`. It sends the expected topic names to the
brokers.

#### Verify the slot

| Code | What to do |
|---|---|
| `postgres_slot_compatible` | Passes. Confirm that the checkpoint belongs to this slot; a recreated slot can have the same name |
| `postgres_slot_active` | Another reader holds it. Stop that reader and wait for release |
| `postgres_slot_wrong_database`, `postgres_slot_wrong_plugin`, `postgres_slot_physical`, `postgres_slot_temporary` | Use a persistent `pgoutput` slot in this database; see [slot setup](@/docs/connectors/postgres.md) |
| `postgres_slot_synced_standby` | A standby copy, usable only after promotion |
| `postgres_slot_invalidated` | Follow [slot invalidated](@/docs/runbook.md#slot-invalidated) |
| `postgres_slot_missing` | Fails even when automatic creation is on. For an existing pipeline follow [slot recreation](#replication-slot-recreation) |
| `postgres_slot_unknown` | Check connectivity, TLS and catalog access |

#### Check failover on both endpoints {#doctor-failover}

Run the command against the primary, then with a second config against the intended standby. It
contacts only the configured endpoint and promotes nothing. `source.failover` appears when
`failover_slot = true` or the slot has the failover flag (PostgreSQL 17+).

| Finding | What to do |
|---|---|
| `postgres_failover_unsupported` | Failover slots need PostgreSQL 17 or later |
| `postgres_failover_disabled` | The slot was created without the flag. Plan a migration that keeps its position |
| `postgres_failover_unlisted` | Add the standby's physical slot to `synchronized_standby_slots` on the primary |
| `postgres_failover_physical_unready` | A listed physical slot is missing, inactive, temporary or unhealthy. It can stall decoding |
| `postgres_failover_primary_configured` | Passes on the primary. Check the standby separately |
| `postgres_failover_sync_off` | On the standby, check `sync_replication_slots`, `hot_standby_feedback`, `primary_slot_name` and the database in `primary_conninfo` |
| `postgres_failover_standby_unready` | The copy is missing, temporary, invalidated or not synchronised |
| `postgres_failover_standby_synced` | Passes on the standby. Compare its position with the checkpoint before promoting |
| `postgres_failover_unknown` | Check the slot, connectivity and catalog access |

The command exits nonzero against a standby, because a synchronised copy cannot be decoded before
promotion. [Slot synchronisation is asynchronous](https://www.postgresql.org/docs/current/logical-replication-failover.html):
a pass does not prove that the standby is ahead of the consumer. Fence the old primary before
starting capture on the new one.

### Check remote checkpoint availability {#doctor-state}

Before a handover, check a PostgreSQL or Redis offset store without taking its lease:

```bash
rustcdc doctor state --config-file cdc.toml --json
```

| Code | Status | What to do |
|---|---|---|
| `checkpoint_available` | `pass` | Start one writer |
| `checkpoint_held` | `fail` | Expected while a pipeline runs. Stop it before the handover |
| `checkpoint_missing` | `fail` | Check the namespace. Run `init-state` only for a new pipeline |
| `checkpoint_invalid` | `fail` | Restore trusted state; do not reset progress |
| `configuration_invalid` | `fail` | Run `validate-config` |
| `checkpoint_timeout`, `checkpoint_unverified` | `unknown` | Check latency, credentials, permissions, TLS and durability settings |
| `checkpoint_unsupported` | `unsupported` | Local and Kafka state are not covered |

A pass is a point-in-time observation: another process can take the lease right after it. Write
rights, schema history and the source are not checked. PostgreSQL needs read access to the
namespace row; Redis needs `CONFIG GET` and `EVAL_RO`.

### Remote checkpoint recovery

`inspect-checkpoint` without `--state-dir` reads the PostgreSQL or Redis checkpoint without
taking its lease.

| Message | What to do |
|---|---|
| `ownership_conflict` | Stop the other writer, or wait for its lease to expire |
| `ownership_uncertain` | Restore connectivity, inspect the checkpoint and restart. A timed-out save may have committed; expect replay |
| `ownership_invalid` | Check the namespace, permissions, persistence and TLS. Restore from a backup; never initialise over a missing production checkpoint |


## 5. Replay events

`replay` delivers a JSONL event file to a sink without connecting to the source. The file can come
from a `file_jsonl` or `stdout` sink, or from the `event` field of
[sink-stage DLQ records](@/docs/runbook.md#5-events-are-being-quarantined).

```bash
rustcdc replay events.jsonl --stdout                             # print the events
rustcdc replay events.jsonl --config-file cdc.toml               # to [sink], of any type
rustcdc replay events.jsonl --config-file cdc.toml --limit 1000 \
  --skip-before-offset 0/1A2B3C4D
```

Events are delivered as recorded: transforms and routes are not applied again. Replay does not
move the checkpoint, and it can create duplicates of events that were already delivered.

- Replay may run beside the pipeline. It writes under a name of its own, `<name>-replay-<id>`, in
  place of the Kafka `transactional_id`, the Iceberg `writer_id` or the Snowflake `channel`. Allow
  that prefix where the destination restricts names.
- A `file_jsonl` sink cannot replay the file it writes to. Copy the file first.
- A crash can cut off the last line of a JSONL file. rustcdc leaves it and continues on a new line;
  replay stops at it, so remove it first.
- `--skip-before-offset` compares PostgreSQL positions only. A file with any other offset, such as a
  snapshot row's or a MySQL event's, is refused. Select those events with `jq` instead.


## 6. Migrate state

`migrate-state` copies the state that `[state]` of a configuration names in Kafka, PostgreSQL or
Redis into a local directory. It reads the connection and its security settings from that file. No
tool loads local files into Kafka, PostgreSQL or Redis.

| Option | |
|---|---|
| `--target-dir <DIR>` | Required. The state directory to write |
| `--overwrite` | Replace the state the directory holds. Without it the command refuses |

**Remote state to local files**

1. Stop the pipeline and wait for it to exit. A position copied from a running pipeline is out of
   date at once.
2. Copy the state, with the configuration the pipeline runs with:

   ```bash
   rustcdc migrate-state --config-file cdc.toml --target-dir /var/lib/rustcdc/state
   ```

   It prints the written files with their SHA-256 as JSON. It refuses a directory a running pipeline
   uses, and reads the checkpoint back before it reports success.
3. Set `[state]` to the `local_fs` backend with that directory, and start the pipeline.

Schema history is copied from Kafka only. With schema history in PostgreSQL or Redis, keep that
`[state.schema_history]` section.

**Local files to another directory or host**

Stop the pipeline and copy the whole state directory.

**Local files to a remote backend**

The position cannot be carried over. Back up the state directory, initialise the new backend with
`rustcdc init-state`, and start with a snapshot of the captured tables.


## 6b. Backfill a table without a restart

`rustcdc snapshot` reads existing rows of a table into the live stream while capture continues.
Use it for a table added after the pipeline started, or to rebuild a downstream store.

```bash
rustcdc snapshot public.invoices public.invoice_lines \
  --admin-url https://localhost:8080 --message "backfill for INC-4821"
```

The same over HTTP:

```bash
curl -X POST https://localhost:8080/signals \
  -H "Authorization: Bearer $RUSTCDC_ADMIN_WRITE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"action_type":"execute_snapshot","tables":["public.invoices"]}'
```

The running config needs an `[incremental_snapshot]` section; an empty `tables` list is enough.
The call answers `STARTED` before the work is done. Follow the result, `ABORTED` or a terminal
notification with `tables_enqueued`, on the notification stream:

```bash
curl -N -H "Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN" \
  https://localhost:8080/notifications/stream
```

| Situation | Result |
|---|---|
| Table not tracked | Added and read from the start |
| Table in progress | Nothing changes; retrying is safe |
| Table already complete | Read again from the start |
| Any name unknown or without a primary key | The whole request fails and nothing changes |

| Signal | Effect |
|---|---|
| `pause_snapshot` | Stops reading chunks; the live stream continues. Survives a restart |
| `resume_snapshot` | Continues |
| `stop_snapshot` | Abandons the remaining tables and reports how many |

Each effect is in the checkpoint before the signal is reported as done, so it holds after a crash.
Progress is in `/status` under `incremental_snapshot` and in `rustcdc_incremental_snapshot_*`.


## 7. Dry run

`dry-run` sends synthetic events through the transforms to the **real sink**, without connecting
to the source:

```bash
rustcdc dry-run --config-file cdc.toml --event-count 50
```

It sends inserts into `public.dry_run_events` with the columns `id` and `name` (default 10
events), so it proves that the sink accepts data, not that your tables are routed correctly. Like
[replay](#5-replay-events), it writes under a name of its own, `<name>-dry-run-<id>`. To
check transforms and routes without writing anything, use
[`rustcdc test`](@/docs/transforms.md#5-testing-transforms).


## 8. Circuit-breaker recovery

The [circuit breaker](@/docs/concepts.md#6-circuit-breaker) pauses retries after repeated
recoverable errors and ends the process when they persist. Fix the cause, then restart. For a
source with known short outages, raise the limits:

```toml
[runtime]
recoverable_error_breaker_consecutive_threshold = 30     # default 10
recoverable_error_breaker_cooldown_ms           = 60000  # default 30000
recoverable_error_breaker_max_open_cycles       = 10     # default 3
```


## 9. Performance tuning

Measure before changing a setting. The [pipeline benchmark](@/docs/performance.md#trying-a-setting)
compares settings against Kafka, and [performance](@/docs/performance.md) explains the results.

Commit rate per instance:

```text
rate(rustcdc_runtime_events_committed_total[1m])
```

| Sink | Settings to try first |
|---|---|
| Kafka | [`sink.compression`](@/docs/performance.md#trying-a-setting), `sink.batch_size` |
| HTTP | `sink.batch_max_events`, `sink.pool_max_idle_per_host` |
| Iceberg | `sink.max_pending_events`, `sink.max_pending_bytes`: larger values give fewer, larger Parquet files |
| All | `runtime.max_buffer_size`: a batch is one flush, so larger batches need fewer round trips. `instance_pool_size` for WebAssembly transforms |

If the container runs out of memory, lower `runtime.max_buffer_size`, then `sink.max_pending_bytes` for Iceberg, or
`instance_pool_size` and `max_memory_bytes` for WebAssembly transforms. Event counts do not bound
payload bytes.


## 10. Security hardening

### Credentials

A secret is a reference to an environment variable or a file. File paths are relative to the config
file, and a trailing newline is ignored:

```toml
[source.postgres]
password = { env = "POSTGRES_PASSWORD" }

[sink]
bearer_token = { file = "/run/secrets/ingest_token" }
```

### What `/status` redaction actually covers

Any **read** token can fetch the configuration on `/config`. It is redacted by four rules:

| Rule | Redacts |
|---|---|
| Types | Every credential setting |
| Headers | Every value under a `headers` table; the names stay visible |
| Key names | Any key containing `password`, `passphrase`, `secret`, `token`, `credential`, `api_key`, `access_key`, `authorization`, `private_key` or `key_file`, at any depth and with any separator |
| URL values | In any URL, the userinfo and the values of query parameters with a secret-looking name |

A credential in a URL path, or under a key with a neutral name, is not recognised.

### Transport encryption

`transport.mode = "tls"` applies to every connection to the source, including the one that
samples slot lag. There is no fallback: against a server without TLS the connection fails.
Plaintext must be configured explicitly.

### Audit trail

```toml
[admin]
audit_log_file        = "/var/log/rustcdc/audit.jsonl"
audit_signing_key     = { file = "/run/secrets/rustcdc-audit-signing-key" }
audit_ip_pseudonymise = true    # default: true
audit_ip_salt         = { file = "/run/secrets/rustcdc-audit-ip-salt" }
```

```bash
openssl rand -hex 32 > /run/secrets/rustcdc-audit-signing-key   # Ed25519 seed
openssl rand -hex 16 > /run/secrets/rustcdc-audit-ip-salt
```

Without `audit_ip_salt` a random salt is used, so the same client gets a different pseudonym after
each restart. A key or salt that is missing or malformed fails the start.

### Admin API hardening

```toml
[admin]
bind = "127.0.0.1:8080"          # any other address requires tokens and TLS
rate_limit_rps   = 10            # default 20
rate_limit_burst = 20            # default 40

[admin.tls]
cert_file      = "/etc/rustcdc/tls/server.pem"
key_file       = "/etc/rustcdc/tls/server-key.pem"
client_ca_file = "/etc/rustcdc/tls/ca.pem"   # mTLS: every client needs a certificate
```

Set `trusted_proxy_ips` only when the listener is behind those proxies: it makes the server read
the client address from `X-Forwarded-For`. See
[Admin API](@/docs/configuration.md#7-admin-api-admin).

### Token rotation

The admin tokens are read once, at startup, so a new token takes a restart:

1. Store the new token where `admin.read_token` or `admin.write_token` points.
2. Restart rustcdc. Capture resumes from the checkpoint, and the old token stops working.
3. Give the new token to the clients: Prometheus, the readiness probe, scripts.

Clients get `401` between steps 2 and 3. A `401` at `/readyz` makes Kubernetes mark the pod as not
ready but does not restart it, because `/livez` needs no token.


## 11. Kubernetes deployment

### Minimal Deployment + Service

The kubelet reaches the admin API on the pod address, and a non-loopback bind requires tokens and
TLS. The probes therefore use `scheme: HTTPS`, and `/readyz` sends the read token.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: rustcdc
spec:
  replicas: 1
  # Required. A rolling update starts the new pod first; the old pod's lease blocks it, it
  # never becomes Ready, and the rollout hangs.
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app: rustcdc
  template:
    metadata:
      labels:
        app: rustcdc
    spec:
      terminationGracePeriodSeconds: 90
      containers:
        - name: rustcdc
          image: ghcr.io/hupe1980/rustcdc-server:latest
          args: ["run", "--config-file", "/etc/rustcdc/config.toml"]
          ports:
            - containerPort: 8080
              name: admin
          env:
            - name: POSTGRES_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: rustcdc-secrets
                  key: postgres-password
            - name: RUSTCDC_ADMIN_WRITE_TOKEN
              valueFrom:
                secretKeyRef:
                  name: rustcdc-secrets
                  key: write-token
            - name: RUSTCDC_ADMIN_READ_TOKEN
              valueFrom:
                secretKeyRef:
                  name: rustcdc-secrets
                  key: read-token
          volumeMounts:
            - name: config
              mountPath: /etc/rustcdc
              readOnly: true
            - name: admin-tls
              mountPath: /etc/rustcdc/tls
              readOnly: true
            - name: state
              mountPath: /var/lib/rustcdc/state
          livenessProbe:
            httpGet:
              path: /livez
              port: 8080
              scheme: HTTPS   # kubelet skips certificate verification
            initialDelaySeconds: 15
            periodSeconds: 10
            failureThreshold: 3
          readinessProbe:
            httpGet:
              path: /readyz
              port: 8080
              scheme: HTTPS
              httpHeaders:
                - name: Authorization
                  # Probes cannot read Secrets: let your deploy tooling insert the token.
                  # The image has no shell or curl, so an exec probe is not an option.
                  value: "Bearer <read-token>"
            initialDelaySeconds: 5
            periodSeconds: 5
            failureThreshold: 3
          resources:
            requests:
              cpu:    "250m"
              memory: "256Mi"
            limits:
              cpu:    "1000m"
              memory: "1Gi"
      volumes:
        - name: config
          configMap:
            name: rustcdc-config
        - name: admin-tls
          secret:
            secretName: rustcdc-admin-tls   # tls.crt / tls.key (e.g. cert-manager)
        - name: state
          persistentVolumeClaim:
            claimName: rustcdc-state
---
apiVersion: v1
kind: Service
metadata:
  name: rustcdc
spec:
  selector:
    app: rustcdc
  ports:
    - port: 8080
      name: admin
```

### PersistentVolumeClaim (for `local_fs` state)

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: rustcdc-state
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 5Gi
```

The image runs as uid 65532, so the volume must be writable by it. Without a volume, use the
`postgresql`, `redis` or `kafka_topic` state backend.

### State ownership

Run one writer per pipeline. Every backend refuses a second one:

| Backend | How a second writer is excluded |
|---|---|
| `local_fs` | A file lock plus a renewable lease. Use `ReadWriteOnce` and a filesystem with working locks |
| `redis`, `postgresql` | A token checked on every write. A crashed writer's lease expires after 60 s |
| `kafka_topic` | A producer with the same transactional ID fences the previous one |

The lease protects the checkpoint. It cannot recall requests a previous writer already sent to the
sink. See [single-writer enforcement](@/docs/configuration.md#single-writer-enforcement).

### ConfigMap

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: rustcdc-config
data:
  config.toml: |
    api_version = "v1"

    [source.postgres]
    host        = "postgres.default.svc.cluster.local"
    port        = 5432
    user        = "cdc_user"
    password    = { env = "POSTGRES_PASSWORD" }
    database    = "mydb"
    publication_name      = "cdc_pub"
    replication_slot_name = "cdc_slot"
    # Create the slot yourself (default false).
    create_replication_slot_if_missing = false
    conn_timeout_secs       = 10
    stream_poll_interval_ms = 100
    max_events_per_poll     = 1000
    # An empty list captures every published table, including ones added later.
    table_include_list = ["public.orders", "public.customers"]
    table_exclude_list = []

    [source.postgres.transport]
    mode = "plaintext"

    [sink]
    type    = "kafka"
    brokers = "kafka.default.svc.cluster.local:9092"
    # `topic = "cdc.${schema}.${table}"` for one topic per table; create them first.
    topic   = "cdc.events"

    [state]
    dir = "/var/lib/rustcdc/state"

    [admin]
    # A non-loopback bind requires tokens and TLS.
    bind            = "0.0.0.0:8080"
    read_token  = { env = "RUSTCDC_ADMIN_READ_TOKEN" }
    write_token = { env = "RUSTCDC_ADMIN_WRITE_TOKEN" }

    [admin.tls]
    cert_file = "/etc/rustcdc/tls/tls.crt"
    key_file  = "/etc/rustcdc/tls/tls.key"
```


## 12. Upgrading

1. Read the release notes for state-format changes, and back up the state.
2. Update the image tag in the Deployment and apply it.
3. Confirm that `rustcdc_slo_checkpoint_age_seconds` returns to its usual level.

The old pod stops before the new one starts. Capture pauses for the shutdown and startup time, the
source retains the changes, and the new pod resumes from the checkpoint.

### State format changes

The release notes name any incompatible change and its procedure. No command converts state
between formats. To change the format of a remote checkpoint, stop all writers, back up the state,
and start with a new namespace and a snapshot. See the
[runbook](@/docs/runbook.md#10-upgrade-and-rollback) for rolling back.

### Replication slot recreation

A new slot starts at the database's current position. Changes between the old slot's last
confirmed position and the creation of the new one are in neither, so read the tables again:

1. Stop the writers to the captured tables, or accept that deletes made during the gap are
   not captured: a snapshot reads the rows that exist, and a mirror keeps the deleted ones.
2. Stop the pipeline.
3. Drop the old slot: `SELECT pg_drop_replication_slot('cdc_slot');`
4. Remove the checkpoint. With `local_fs`, move the state directory aside.
5. Create the slot: `SELECT pg_create_logical_replication_slot('cdc_slot', 'pgoutput');`
   (or start once with `create_replication_slot_if_missing = true`, then revert).
6. List the tables in `[incremental_snapshot]` or `snapshot_tables`, and start the pipeline.

**Never keep the old checkpoint with a new slot.** The pipeline would resume from the slot and skip
the gap without an error. For a slot the server invalidated, see the
[runbook](@/docs/runbook.md#slot-invalidated).
