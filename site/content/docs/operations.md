+++
title = "Running the server in production"
description = "Run the rustcdc server in production: CLI commands, liveness and readiness probes, key metrics, replay, state migration, tuning and Kubernetes manifests."
weight = 60
+++

Running the `rustcdc` server in production comes down to probing `/livez` and `/readyz`,
alerting on `rustcdc_runtime_health` and its stall cause, shutting down with `SIGTERM`, and
deploying one replica with `strategy: Recreate`. This page is the reference for each, plus the
CLI, replay, state migration and tuning. Incident procedures are in the
[runbook](@/docs/runbook.md).


## 1. CLI reference

```
rustcdc [OPTIONS] <COMMAND>

Options:
  -V, --version                  Print version and exit
  -c, --config-file <FILE>            Path to TOML config file
      --log-level <LEVEL>        trace|debug|info|warn|error [env: RUSTCDC_LOG_LEVEL]
      --log-format <FORMAT>      text|json [env: RUSTCDC_LOG_FORMAT]

Commands:
  init                 Generate a starter config file
  run                  Start the CDC pipeline
  doctor pipeline      Inspect source prerequisites, Kafka topics, JSONL paths and remote offsets
  doctor state         Check PostgreSQL or Redis offset ownership without a lease
  validate-config      Parse and validate the config without starting
  status               Query status via the admin API
  dry-run              Test sink delivery with synthetic events
  inspect-checkpoint   Show the stored checkpoint and schema history
  replay               Replay events from a JSONL file
  migrate-state        Migrate state between backends
  init-state           Initialize Kafka, PostgreSQL or Redis checkpoint state
  webhook-keygen       Mint a Standard Webhooks signing key for the HTTP sink
  snapshot             Backfill tables on a running instance via the admin API
```

### `rustcdc init`

```
Options:
  --output <FILE>       Output config path (default: cdc.toml)
  --force               Overwrite an existing file
  --profile <PROFILE>   dev | prod (default: dev)
  --state-dir <DIR>     State directory in generated config
  --admin-bind <ADDR>   Admin bind address in generated config
```

### `rustcdc run`

```
Options:
  --state-dir <DIR>                 Override state directory [env: RUSTCDC_STATE_DIR]
  --snapshot-table <SCHEMA.TABLE>   Tables for initial snapshot (repeatable)
  --checkpoint-parity-mode <MODE>   auto | enabled | disabled (default: auto)
```

### `rustcdc status`

```
Options:
  --admin-url <URL>               Admin API base URL (default: http://127.0.0.1:8080)
                                  [env: RUSTCDC_ADMIN_URL]
  --require-running               Exit 1 if not in Running state
  --admin-ca-file <FILE>          Custom CA for TLS
  --admin-client-cert-file <FILE> Client cert for mTLS
  --admin-client-key-file <FILE>  Client key for mTLS
  --admin-read-token-file <FILE>  Read token file [default: env RUSTCDC_ADMIN_READ_TOKEN]
```

### `rustcdc snapshot`

```
rustcdc snapshot <SCHEMA.TABLE>... [OPTIONS]

Options:
  --admin-url <URL>                 Admin API base URL [env: RUSTCDC_ADMIN_URL]
  --signal-id <ID>                  Correlate with an incident or change id
  --message <TEXT>                  Note recorded in the audit trail
  --admin-write-token-file <FILE>   Write token file [default: env RUSTCDC_ADMIN_WRITE_TOKEN]
  --admin-ca-file <FILE>            Custom CA for TLS
  --admin-client-cert-file <FILE>   Client cert for mTLS
  --admin-client-key-file <FILE>    Client key for mTLS
```

No command takes a token as a value: `ps` and shell history would show it. A token file
wins over the variable; a blank one fails the command, naming the file, before any request.

Requires `[incremental_snapshot]` on the running instance. Returns as soon as the signal
is accepted — see [§6b](#6b-backfill-a-table-without-a-restart).

### `rustcdc replay`

```
rustcdc replay <FILE> [OPTIONS]

Options:
  --sink <SINK>              stdout | file_jsonl | http | kafka | iceberg
  --limit <N>                Stop after N events
  --max-file-bytes <BYTES>   Reject replay files larger than this
  --skip-before-offset <O>   Skip events before this WAL LSN or hex u64
  --checkpoint-parity-mode   auto | enabled | disabled
```


## 2. Health and status

### Admin API probes

```bash
# Is the HTTP server alive?
curl http://localhost:8080/healthz   # always 200

# Is the pipeline healthy?
curl http://localhost:8080/livez     # 200 = alive; 503 = restart this pod

# Is the pipeline ready for traffic?
# Unauthenticated only with probe_auth_mode = "allow_unauthenticated_loopback"
# (requires a loopback bind); the default require_read_token needs the bearer header.
curl http://localhost:8080/readyz    # 200 = ready; 503 = initialising, degraded or stalled

# Full status JSON
curl -H "Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN" http://localhost:8080/status

# The configuration this instance is actually running, credentials redacted
curl -H "Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN" http://localhost:8080/config

# Prometheus metrics
curl -H "Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN" http://localhost:8080/metrics

# The API's own contract — unauthenticated, and the right place to start
curl http://localhost:8080/openapi.json
```

The same answers are in the browser at `/ui` — see [Console](@/docs/console.md).

> [!NOTE]
> **Every runtime metric carries a `source_type` label** — `postgres`, `mysql`,
> `sqlserver` and so on — to tell pipelines apart when more than one is scraped into the same
> Prometheus. A rule that names no `source_type`, such as
> `rustcdc_runtime_health{verdict="stalled"} == 1`, matches every pipeline.
>
> These families are rendered by the library, so an embedder and this server export the
> same names with the same labels, because one implementation renders them.

### What do the probes decide? {#what-the-probes-actually-decide}

| Probe | Question | 503 means |
|---|---|---|
| `/healthz` | Is the HTTP server up? | Nothing useful; it is a smoke test |
| `/livez` | Should this process be **restarted**? | `error`, `source-degraded-timeout` or `poll-loop-stalled` |
| `/readyz` | Should this replica take **traffic**, and should a rollout proceed? | `not ready`, `source-degraded` or `stalled:<cause>` |

Both probes read the runtime's health verdict, because **a poll blocked inside the source
produces no error**: a TCP connection that went silent, a database that stopped answering
mid-query. Nothing fails and nothing changes state; only the verdict sees it.

**Liveness restarts on one stall cause only, and the exclusions are deliberate:**

| `StallCause` | `/livez` | `/readyz` | Why |
|---|---|---|---|
| `source_position_lost` | 200 | 503 | PostgreSQL invalidated the replication slot and removed the WAL it held. No restart recreates it; the process parks — alive, not capturing — until an operator re-snapshots (runbook §4) and stops it |
| `poll_loop_not_turning` | **503** after `LIVEZ_STALL_TIMEOUT` (120 s) | 503 | The process is wedged; a restart is the remedy |
| `unconfirmed_source_position` | 200 | 503 | A restart replays from the same checkpoint and fails identically, while the source keeps retaining log — crash-looping makes a full `pg_wal` volume arrive *sooner*. Page, do not reboot |
| `consumer_not_acknowledging` | 200 | 503 | The sink is not draining; restarting thrashes against an already-unhealthy downstream |
| `delivery_failing` | 200 | 503 | The sink refuses the held batch — a missing topic, a revoked ACL. A restart creates neither, and replays the batch |

Readiness fails on every cause: it only takes the pod out of rotation and stops a rollout,
so a broken deploy does not reach every pod. Its body carries the cause
(`stalled:poll_loop_not_turning`), which `kubectl describe` shows.

**An idle pipeline is ready and alive.** A quiet source is not a fault.

`/livez` waits out `LIVEZ_STALL_TIMEOUT` on top of the runtime's own 30 s threshold, so
with the recommended `failureThreshold: 3` / `periodSeconds: 10` a wedged pod restarts at
roughly three minutes. Restarting is destructive — it drops the in-flight batch and
replays from the last checkpoint — so the delay is intentional.

### Control-plane liveness

`/healthz` and `/livez` do not cover the **signal-action worker**, the background task that
executes every `execute_snapshot`, `pause_snapshot`, `resume_snapshot` and `stop_snapshot`. If
it exits, the pipeline keeps capturing and `POST /signals` keeps answering `STARTED` while no
queued action runs. Two metrics make it visible:

| Metric | Meaning |
|---|---|
| `rustcdc_admin_signal_worker_alive` | `0` means the worker is gone. Nothing recovers short of a process restart — alert on it |
| `rustcdc_admin_signal_worker_panics_total` | A signal action panicked and was **recovered**. Not an outage: the worker caught it, released the signal's in-flight guard so it can be retried, and carried on. Treat it as a defect report |

A panicking action unwinds
into the worker's recovery path, which writes the panic message to the audit trail under
`action=signal_action_panicked` with the signal id, increments the counter, and continues.

Both alerts ship in `monitoring/rustcdc_slo_alerts.yml`.

### The OpenAPI document

`GET /openapi.json` serves an OpenAPI 3.1 description of every admin endpoint: the two
token scopes, the signal vocabulary, the request and response shapes, and which status
codes mean what. Point a generator at it and you have a typed client:

```bash
curl -s http://localhost:8080/openapi.json > admin.json
npx @openapitools/openapi-generator-cli generate -i admin.json -g go -o ./client
```

It is unauthenticated: it describes the API's shape, not this instance's state, and carries no
configuration (`/config` does, behind a read token).

The document is **generated from the same crate as the handlers**, and
`tests/architecture.rs` fails the build if the router serves a path the document omits, or
documents one the router does not serve, so a generated client is never missing an
endpoint or calling one that 404s.

### `rustcdc status`

`status` talks to the admin API directly — it does not read the config file. It presents
`RUSTCDC_ADMIN_READ_TOKEN`, the variable the generated config reads, so on the server's host
it needs no flag:

```bash
rustcdc status --admin-url http://127.0.0.1:8080
# Exit code 0 = Running; 1 = not Running (use with --require-running in CI)
rustcdc status --require-running --admin-read-token-file /run/secrets/rustcdc-admin-read-token
```

### Key metrics to watch

| Metric | Alert threshold | Description |
|---|---|---|
| `rustcdc_runtime_health{verdict="stalled"}` | == 1 | Runtime is running but progress stopped. One-hot gauge: exactly one verdict label is 1. `verdict="idle"` is not alertable — a quiet database is not an incident. Logged once at WARN on entry, once at INFO on recovery |
| `rustcdc_runtime_stall_cause{cause=…}` | present | Which signal stalled: `source_position_lost` (the database invalidated the slot), `unconfirmed_source_position` (the database is retaining log), `poll_loop_not_turning` (this process or the source socket), `consumer_not_acknowledging` (the commit path), `delivery_failing` (the sink refuses the held batch). Emitted only while stalled, so presence is the condition — route pages on this rather than fanning one alert out to every team |
| `rustcdc_runtime_poll_age_ms` | see runbook | Milliseconds since `poll_event_batch` last returned, empty batches included. Stays low on an idle source; growth means the loop itself has stopped turning |
| `rustcdc_runtime_delivery_age_ms` | **do not alert** | Milliseconds since events last arrived. High on its own is a quiet database. A diagnostic to read beside the poll age, never a condition |
| `rustcdc_runtime_idempotency_evictions_total` | sustained growth | The dedup window is too small for this deployment's replay distance, so duplicates older than the window stop being suppressed. Raise `runtime.idempotency.capacity` |
| `rustcdc_runtime_idempotency_unidentifiable_total` | growth on a keyed table | Events with neither transaction metadata nor a resolvable primary key are deliberately **not** deduplicated. Expected for keyless tables; unexpected growth means a key is missing from the row image |
| `rustcdc_dlq_events_total` | any increase | Events quarantined to `[dlq]`: refused by a sink, or failed by a transform under `transform_error_policy = "dead_letter"`. The checkpoint advances past them, so **any increase is recorded data loss** |
| `rustcdc_iceberg_dead_letter_rows_total{reason=…}` | any increase | Rows the Iceberg sink wrote to its dead-letter table instead of their typed table, by [reason](@/docs/iceberg.md#the-dead-letter-table). Not lost: each row holds the event. `reason` says what to fix — the source, the table or the JSON Schema |
| `rustcdc_replication_slot_lag_bytes` | > 1 GiB sustained | PostgreSQL slot WAL retention; growth risks slot invalidation (`max_slot_wal_keep_size`) or a full WAL volume |
| `rustcdc_replication_slot_wal_status{status=…}` | `status="unreserved"` == 1 | The slot's `wal_status`, one-hot over `reserved`, `extended`, `unreserved`, `lost`. `unreserved` means the slot is lost at the next checkpoint unless the pipeline catches up — the one alert that fires while the slot can still be saved. `extended` does not page |
| `rustcdc_replication_slot_safe_wal_size_bytes` | — | The slot's `safe_wal_size`: WAL that can still be written before the slot is endangered; negative once `unreserved`. Absent when `max_slot_wal_keep_size` is unlimited |
| `rustcdc_replication_slot_spill_bytes_total` (and `_spill_transactions_total`, `_stream_bytes_total`, `_stream_transactions_total`) | ticket on `rate(…[15m]) > 0` | What decoding for the slot cost the primary, from `pg_stat_replication_slots`: bytes and transactions spilled to its disk, or streamed instead. `/status` carries them under `source.slot.decoding`. Spilling with streaming on is the exception, see [Large transactions](@/docs/connectors/postgres.md#large-transactions) |
| `rustcdc_replication_slot_memory_exceeded_total` | **do not alert** | Times decoding outgrew `logical_decoding_work_mem` (PostgreSQL 19+ `mem_exceeded_count`). Absent before 19 |
| `rustcdc_streamed_transactions_open` | **do not alert** | PostgreSQL transactions being streamed before their commit (pgoutput v2). Their rows are released at the commit; `/status` names the open one under `source.open_transaction`. See [Large transactions](@/docs/connectors/postgres.md#large-transactions) |
| `rustcdc_streamed_transaction_bytes{store=…}` | `store="disk"` near the spill volume's free space | Bytes held for those transactions, `memory` or `disk`. A full spill volume stops the pipeline with the I/O error |
| `rustcdc_sink_kafka_unkeyed_deletes_total` | any increase | A delete arrived with no row key, so no tombstone could be published — on a compacted topic, a key the log will never reclaim. The table has no primary key, and is logged once at WARN. Truncate and schema-change events are excluded |
| `rustcdc_sink_kafka_tombstones_total` | **do not alert** | Tombstones published. Zero is normal for a pipeline with no deletes — read it beside the counter above, never as a condition |
| `rustcdc_slo_checkpoint_age_seconds` | > 300 s | Checkpoint has not advanced — sink or source issue |
| `rustcdc_source_consecutive_poll_errors` | > 0 | Source connection degraded |
| `rustcdc_runtime_recoverable_breaker_open_total` | increasing | Circuit breaker firing repeatedly |
| `rustcdc_slo_readiness_ready_total / rustcdc_slo_readiness_checks_total` | < 0.99 | Readiness probe failures |
| `rustcdc_audit_log_drop_total` | > 0 | Audit log queue saturated |
| `rustcdc_snapshot_requests_refused_total` | any increase | An `execute_snapshot` request never reached the pipeline. The request is asynchronous, so the caller was answered `STARTED` and only the notification stream carries the refusal — without this metric a backfill that never ran looks identical to one that did |
| `rustcdc_snapshot_tables_enqueued_total` | — | Tables accepted for on-demand backfill. Not the request count: one request carries many tables, and a table already in progress is a no-op the runtime does not re-enqueue |
| `rustcdc_end_to_end_ack_lag_seconds` | p95 > 30 s | **Freshness** — source commit to sink durability, the number a data consumer actually experiences. A histogram, so read it with `histogram_quantile`; see below |
| `rustcdc_lineage_events_total{outcome="failed"\|"dropped"}` | any increase | Lineage events the backend refused or the queue could not hold. The pipeline is unaffected; the graph in the lineage backend is behind. Present only with `[lineage]`; see [Lineage](@/docs/lineage.md) |

#### Freshness: read the percentile, not the average

```text
histogram_quantile(
  0.95,
  sum by (le, sink) (rate(rustcdc_end_to_end_ack_lag_seconds_bucket[5m]))
)
```

`rustcdc_end_to_end_ack_lag_seconds_avg` and `_last` are also exported for dashboards, but
neither can express a freshness SLO: 1% of events ten minutes late barely moves the average.
The histogram bounds run from 100 ms to one hour, so the quantile stays meaningful through a
backlog.

A recovering pipeline breaches this legitimately and clears on its own; sustained breach
with no restart behind it means the sink cannot keep up with the source.

SLO alert rules for Prometheus are in
[`monitoring/rustcdc_slo_alerts.yml`](https://github.com/hupe1980/rustcdc/blob/main/monitoring/rustcdc_slo_alerts.yml).


## 3. Graceful shutdown

On `SIGTERM` or `SIGINT`, rustcdc:

1. Stops accepting new events from the source
2. Flushes the current in-flight batch to the sink
3. Advances the checkpoint
4. Releases the owner lease, so a replacement starts immediately instead of waiting
   out the lease TTL
5. Exits with code 0

**Kubernetes `terminationGracePeriodSeconds`** must be at least as long as
`runtime.sink_flush_timeout_ms` (default: 60 s) plus headroom:

```yaml
spec:
  terminationGracePeriodSeconds: 90   # 60s flush + 30s headroom
```

**Do not** send `SIGKILL` before the grace period expires: what was delivered since the last
checkpoint write (up to `checkpoint_interval_ms`) is redelivered on the next start.


## 4. Inspect checkpoint

View the stored checkpoint and (optionally) the schema history without starting
the pipeline:

```bash
# Show current checkpoint offset
rustcdc inspect-checkpoint --config-file cdc.toml

# Include schema history (MySQL / MariaDB only)
rustcdc inspect-checkpoint --config-file cdc.toml --schema-history
```

Example output:

```
Checkpoint
  offset:     0/1B2C3D4E
  at:         2026-06-07T12:00:00Z
  sequence:   4821

Schema history
  entries:    12
  last DDL:   2026-06-05T09:30:00Z
  tables:     public.orders, public.customers
```

### Checkpoint integrity

Checkpoint files carry a `content_checksum` (SHA-256 over the other fields), verified on
every load, and must be owner-only (`chmod 600`). A flipped bit in an LSN would otherwise
parse and resume capture from a wrong position, skipping events silently.

Consequences:

- **Never edit a checkpoint file by hand.** A hand-edited file fails the
  integrity check and the runtime refuses to start.
- `inspect-checkpoint` surfaces integrity failures as
  `Checkpoint error: … integrity check …` instead of printing a value.
- To seed or repair a checkpoint (disaster recovery), use the official restore
  path, which computes the checksum and writes the file `0600` + fsynced —
  from a checkout of the `rustcdc` crate:

  ```bash
  cargo run --example seed_checkpoint --features postgres -- \
    --dir /var/lib/rustcdc/checkpoint \
    --source-type postgres \
    --committed-event-count 0 \
    --offset '{"lsn": 281474976711680, "slot_name": "cdc_slot"}'
  ```

  (Embedders: `FileCheckpoint::restore_from_record`.) `migrate-state` verifies every migrated checkpoint by loading it through the
  runtime's own checksum/permission/offset gates before reporting success.


### Diagnose a pipeline {#doctor-pipeline}

Run this before starting PostgreSQL, MySQL, MariaDB or SQL Server → Kafka or JSONL. Use `validate-config` for offline validation.

```bash
rustcdc doctor pipeline -c cdc.toml
rustcdc doctor pipeline -c cdc.toml --json
```

The command loads configuration and secret references once, then checks independent endpoints concurrently. Configuration and the network phase each have a five-second budget. A stalled endpoint leaves the other results intact. No slot, topic or lease is created. The command starts no producer and sends no events.

| Check | What a pass establishes | What still needs verification |
|---|---|---|
| SQL Server | Version, database CDC, metadata grants, configured writability policy, selected captures and minimum LSNs | Capture job progress, table and function grants, checkpoint continuity |
| MySQL and MariaDB | Global logging, row fidelity, direct replication grant and readable coordinates | Existing binlogs, session overrides, SELECT permissions, server ID uniqueness and replay continuity |
| PostgreSQL role | The current role has replication privileges or is a superuser | Table grants and access through the replication protocol |
| Publication | The name exists in this database | Intended operation set and future changes |
| Slot | Idle, persistent logical `pgoutput` slot in this database, with no observed invalidation or standby synchronization restriction | Checkpoint continuity, retained WAL headroom and future ownership |
| WAL | Primary configuration permits decoding, or a PostgreSQL 19+ standby reports logical upstream WAL | Slot capacity, lag and continuity |
| Tables | At least one relation selected and every include matched a published relation | Intended schema coverage, future tables and snapshot scope |
| Replica identity | Selected relations have identity for published updates and deletes, or neither operation is published | Sink key and before-image requirements |
| Projection | No row predicates or omitted ordinary columns on selected relations | Generated columns, snapshot alignment and filter intent |
| Startup snapshot (when configured) | Every named table is selected, published and has a primary key | SELECT grants, row coverage, partition mapping and checkpoint state |
| Failover (when requested or observed) | Local physical slots or the standby copy satisfy the checks below | Target identity, position and promotion safety |
| JSONL | A regular file or a structurally valid new path | Write and rotation permissions, free space and durability |
| Kafka | Literal or predicted row topics appear in the destination catalog, or no rows use a default template | Schema events, snapshot-only tables, future topics, writes and transactions |
| Remote offsets | The [checkpoint check](#doctor-state) passes for PostgreSQL or Redis | Future ownership and writes |

#### Diagnose MySQL and MariaDB {#doctor-binlog}

Build the server with `--features mysql` for both connectors. Run the check with the capture account. It reads settings, global privileges and binary log status without registering a replica. The output omits account names and coordinates.

| Finding | What to check |
|---|---|
| `binlog_primary_required` | With `source.require_primary = true` the endpoint must have global `read_only` off. A writable endpoint alone cannot prove leadership. |
| `binlog_disabled`, `binlog_format_incompatible` | Enable binary logging and use ROW. Disabling `binlog_format_check` omits this format check. |
| `binlog_metadata_partial`, `binlog_image_partial` | Set both `binlog_row_metadata` and `binlog_row_image` to FULL. Review retained events before resuming. |
| `binlog_json_partial` | Clear MySQL `binlog_row_value_options`. The decoder needs complete JSON values. |
| `binlog_gtid_disabled` | MySQL GTID positioning requires `gtid_mode=ON`. Leave `gtid_mode_enabled=false` for MariaDB. |
| `binlog_replication_unknown` | Verify a direct global `REPLICATION SLAVE` grant. A role, schema grant or status privilege alone cannot satisfy startup. |
| `binlog_position_unknown`, `binlog_position_missing` | Check `REPLICATION CLIENT` on MySQL or `BINLOG MONITOR` on MariaDB and confirm a log file is available. |

If all checks are unknown, check connectivity, credentials and TLS first. Global settings cannot repair older events or establish how every writer session is configured. Verify snapshot access separately.

When routes or a topic template require table names, the same connection streams
`information_schema.TABLES` once. The check applies the stream filters to visible base
tables and MariaDB system-versioned tables across **all databases**. A default database
does not restrict replication. Use qualified include patterns to limit what reaches Kafka.

| Finding | Action |
|---|---|
| `binlog_tables_visible` | Verify hidden and future tables separately. Replication can include tables this reader cannot list. |
| `binlog_tables_empty`, `binlog_include_unmatched` | Check exclusions, include patterns and account visibility. A view cannot establish a base-table route. |
| `binlog_tables_unknown`, `binlog_tables_limit` | Check metadata access and selection size. The probe discards incomplete results. |

#### Diagnose SQL Server {#doctor-sqlserver}

Run the check with the same database and login as the stream. Start with `source.version`
and `source.cdc`. A disabled database cannot stream even if `cdc_enabled=false` skips
the startup check. When primary routing is required, `source.topology` checks updateability.

| Finding | Action |
|---|---|
| `sqlserver_metadata_denied`, `sqlserver_catalog_denied` | Check [reader grants](@/docs/connectors/sqlserver.md). Grant SELECT on the three CDC metadata tables. Check each source table, function and gating role separately. |
| `sqlserver_instances_empty`, `sqlserver_catalog_unknown` | Verify capture setup and metadata visibility. A failed or incomplete scan cannot establish an empty selection. |
| `sqlserver_include_unmatched`, `sqlserver_tables_excluded` | Compare include and exclude patterns with active captures. Overlapping capture generations count once for routing. |
| `sqlserver_floor_unknown` | Verify access and initialization for each capture instance. A zero minimum LSN cannot establish a readable floor. |

The probe reads metadata without starting capture. Check job progress and retained LSNs
against the durable cursor before resuming.

#### Diagnose missing changes {#doctor-publication}

The `source.tables` finding includes a `coverage` object when the scan completes. It summarizes current stream selection. No relation names or filter expressions appear in either output.

| Finding | What to check |
|---|---|
| `postgres_publication_empty` | PostgreSQL reports no tables for this publication. Verify the database and publication definition. |
| `postgres_tables_excluded` | The exclude list removes all published relations. |
| `postgres_include_unmatched` | Start at `coverage.first_unmatched_include`. Index `2` means the third entry of `table_include_list`. Check schema, spelling and partition routing. |
| `postgres_identity_missing` | Inspect replica identity on selected tables. A deferrable primary key cannot serve as default identity. |
| `postgres_projection_review` | Compare row predicates and column lists with the intended snapshot and consumer contract. Keep intentional restrictions in place. |
| `postgres_snapshot_invalid` | Check identifier syntax. Use an exact name and qualify incremental tables with a schema. |
| `postgres_snapshot_unpublished` | Check spelling, case, schema and the publication's partition routing. |
| `postgres_snapshot_excluded` | The stream skips this published table. Confirm whether a standalone backfill is intended. |
| `postgres_snapshot_key_missing` | Use a primary key for pagination. Replica identity FULL alone is insufficient. |

`source.snapshot` appears only for explicit startup tables. On mismatch, `snapshot_index`
locates the first entry in `snapshot_tables` or `incremental_snapshot.tables`, starting at
zero. Fix that entry and rerun. A mismatch makes doctor exit nonzero. An intentional
snapshot outside the stream remains possible, but later changes may never arrive.

`postgres_snapshot_covered` checks table names and keys only. Review snapshot conditions
against publication filters separately. Extra stream tables, checkpoint work and future
signal requests are outside this check. A missing publication yields `postgres_snapshot_skipped`.
An incomplete catalog scan yields `postgres_snapshot_unknown`.

For example, select the summary without relying on array positions.

```bash
rustcdc doctor pipeline -c cdc.toml --json | jq '.[] | select(.scope == "source.tables")'
```

This pipeline displays the summary. Use the exit status of `rustcdc` itself for automation.
An unmatched include can coexist with a missing identity on another relation. The counts
`published`, `selected`, `missing_identity`, `row_filters` and `column_lists` count relations.
Overlapping selectors count a relation once. A glob matching one relation does not prove
every intended table is published.

Missing publications or an empty selection leave dependent checks `skipped`. Unavailable catalog evidence and projection restrictions report `unknown`. An interrupted scan returns no partial counts. These checks do not change what startup permits.

#### Check JSONL paths {#doctor-file}

Run `doctor pipeline` with the service account, working directory and mounts used by
`run`. It reads metadata without opening the destination or creating files, directories
or archives. Check each `sink.file` finding. Paths and operating system errors are omitted.

| Code | Operator action |
|---|---|
| `file_jsonl_regular` | Verify append access, rotation rights and free space. |
| `file_jsonl_missing` | Startup creates missing parent directories and the active file. Verify creation rights. |
| `file_jsonl_invalid`, `file_jsonl_parent_invalid` | Specify a filename and check that each parent is a directory. |
| `file_jsonl_not_regular` | Choose a regular file. A directory, device, pipe or symbolic link at the destination is rejected. |
| `file_jsonl_unknown` | Verify mount availability and traversal permissions. A blocked filesystem operation can delay process shutdown. |

A named file destination also gets a `sink.route` finding with its zero-based `route_index`.
`route_matched` means synthetic rows reached the route. For `route_unmatched` check rule order
and filters. For `route_selection_unknown` check source coverage and dynamic transforms.
A route fault leaves the path result visible.

#### Verify Kafka routes {#doctor-kafka}

Read every `sink.topic` finding. The first describes the default `[sink]`.
For the rest, `route_index` identifies the entry in `[[pipeline.routes]]`, starting
at zero. The first matching route owns the row. A broad pattern can leave a later
route with no matches even though the source selection contains its tables.

```bash
rustcdc doctor pipeline -c cdc.toml --json |
  jq '.[] | select(.scope == "sink.topic") | {route_index, code, topics}'
```

| Code | What to check |
|---|---|
| `route_unmatched` | Check order, pattern, stream selection and transforms. A route reserved for a future table also fails this check. |
| `kafka_topic_render_failed` | Check naming policy, length and collisions. Other successfully rendered targets can still be missing. |
| `kafka_topic_not_visible` | Verify the cluster, topic, Describe permissions and metadata propagation. |
| `kafka_topic_unknown` | Check connectivity and security settings. A null missing count means topic visibility could not be established. |
| `kafka_selection_unknown` | Check source coverage, selection size and transform requirements. A template needs a complete, nonempty source selection. |
| `kafka_fallback_unused` | No predicted rows reached the default template. This passes without proving broker access. |
| `kafka_topic_visible` | The predicted names are visible. Inspect `topics.write` for this destination. |
| `kafka_write_denied` | The broker omitted WRITE from at least one reported operation set. Check the client principal and topic ACLs. |

When present, `topics.expected` counts distinct names rendered successfully,
`topics.missing` counts Krafka unknown-topic results (null on authorization or transport errors), and
`topics.render_errors` counts failed table resolutions. A literal default topic
can be checked even when the source is unavailable.

Doctor asks for the configured principal's operations through DescribeTopicPartitions
or a named Metadata request, including on Redpanda. It disables automatic topic creation
and sends no records. Read `topics.write` separately from visibility.

| `topics.write` | Evidence | Next step |
|---|---|---|
| `allowed` | Every expected topic reports WRITE. | Verify transactional IDs, idempotent production and delivery separately. |
| `denied` | At least one reported set lacks WRITE. This fails the check even if other grants are unknown. | Check the principal's grants on the topics for this route. |
| `unknown` | A permission set or description is missing, or a name could not be rendered, with no confirmed denial. | Check the other findings and verify WRITE with the broker administrator. |

A broker can return a visible topic without reporting its operations. That produces
`kafka_topic_visible` with `topics.write = "unknown"`. If the broker denies the
description itself, `topics.missing` is null. Check DESCRIBE before creating a topic.

The check uses up to 4,096 distinct selected tables. Larger selections give unknown route coverage.
Insert, update and delete probes use synthetic rows. A failed transform, an outbox
or a Wasm module leaves route prediction unknown. Check actual payloads, schema
changes, truncates and snapshot-only rows separately. A pass cannot guarantee
future routing or delivery.

The probe sends expected topic names to each configured Kafka destination. Rendered
names can disclose database, schema and table names to that broker. Neither output format prints them.
Named lookups disable automatic topic creation. Use a [broker supported by Krafka](@/docs/supported-versions.md).
Up to four destinations run concurrently under the network deadline.

#### Verify the slot

For `source.slot`, route on the following codes. The check observes the slot without acquiring or advancing it.

| Code | Operator action |
|---|---|
| `postgres_slot_compatible` | Compare the checkpoint with the intended slot history. A replacement can reuse the same name. |
| `postgres_slot_active` | Identify the reader. During a planned handover, stop it cleanly and wait for release. SQL peek can appear idle between polls. |
| `postgres_slot_wrong_database`, `postgres_slot_wrong_plugin`, `postgres_slot_physical`, `postgres_slot_temporary` | Check the database and [slot setup](@/docs/connectors/postgres.md). Preserve unrelated slots. |
| `postgres_slot_synced_standby` | Verify routing and promotion before using a synchronized standby copy. |
| `postgres_slot_invalidated` | Reconcile the gap from trusted history or plan a fresh snapshot. A snapshot cannot replay deletions from the gap. |
| `postgres_slot_unknown` | Verify connectivity, TLS and catalog access. |
| `postgres_slot_missing` | Verify the cluster and slot name before provisioning. |

**A missing slot fails even with automatic creation enabled.** For a new pipeline, verify provisioning separately. For an existing pipeline, reconcile durable progress before restart. Creating a replacement at the current WAL position can skip changes.

JSON returns an array in the order above. Each row has `scope`, `code`, `status`, `observed_at`, `guarantee`, `owner`, `action` and `verify`. Route on code and status. For example, `postgres_publication_missing` calls for checking the database and publication, while `kafka_topic_unknown` calls for checking connectivity and Describe access. Invalid configuration produces one finding and stops the probes.

Exit zero requires every reported check to pass. Other sources, other sinks and fan-out report `unsupported`. Unavailable evidence reports `unknown`. Only PostgreSQL and Redis offset stores add a state row. Startup must still enforce all delivery and recovery checks.

#### Check failover on both endpoints {#doctor-failover}

Run `rustcdc doctor pipeline` first against the primary, then with a separate
configuration pointing to the intended standby and the same logical slot. The
command only contacts configured endpoints. It never follows `primary_conninfo`
or promotes a server.

`source.failover` appears when `failover_slot = true` or the observed logical slot
has the flag. On PostgreSQL 17+ the flag makes a slot eligible for synchronization.
Startup rejects an ordinary slot when the configuration requires failover.
The remaining topology checks are diagnostic.

| Finding | Operator action |
|---|---|
| `postgres_failover_unsupported` | Failover slots require PostgreSQL 17 or later. |
| `postgres_failover_disabled` | Preserve the existing slot and reconcile its progress before planning a migration. |
| `postgres_failover_unlisted` | Check `synchronized_standby_slots` on the primary. Confirm the intended standby uses a listed physical slot. |
| `postgres_failover_physical_unready` | Check every listed slot. Missing, inactive, temporary or unhealthy physical slots can stall decoding. |
| `postgres_failover_primary_configured` | The listed physical slots are active, persistent and retaining WAL. Verify the intended standby independently. |
| `postgres_failover_sync_off` | Verify `sync_replication_slots`, `hot_standby_feedback` and `primary_slot_name`. Check the database in the replication connection locally. |
| `postgres_failover_standby_unready` | Check for a missing, temporary, invalidated or unsynchronized copy and review synchronization skips. |
| `postgres_failover_standby_synced` | The local copy passed the sync checks. Compare progress with the consumer before promotion. |
| `postgres_failover_unknown` | Check slot binding, connectivity and catalog access. |

**Expect a nonzero result on a standby before promotion.** A synchronized copy
cannot decode there. `postgres_primary_required` also reports an endpoint in
recovery when `source.require_primary` is enabled. Disabling that guard cannot
make the copy usable. PostgreSQL 15 cannot decode on a standby. Versions 16–18
require local `wal_level = logical`. Even then `postgres_standby_wal_unknown`
requires upstream verification. On 19+ the check
uses [effective_wal_level](https://www.postgresql.org/docs/19/runtime-config-preset.html)
to distinguish compatible and incompatible upstream WAL.

[Slot synchronization is asynchronous](https://www.postgresql.org/docs/19/logical-replication-failover.html).
Neither result establishes that the intended standby is ahead of the consumer.
Verify the slot, retained WAL, durable checkpoint and destination progress
together. Fence the old writer before starting capture on a promoted server.

### Check remote checkpoint availability {#doctor-state}

Before a handover, check the PostgreSQL or Redis **offset store** without acquiring a lease.

```bash
rustcdc doctor state --config-file cdc.toml
rustcdc doctor state --config-file cdc.toml --json
```

The check validates configuration and secret references locally. It contacts only the configured offset store, applies the same connection checks as startup, and uses the store's clock. It neither creates state nor starts capture, sends test records or exports telemetry. The remote check has a five-second budget within a ten-second overall diagnostic budget.

**A pass is a point-in-time observation.** The namespace exists, the checkpoint is readable or explicitly empty, and no active lease was observed. Another process can acquire it immediately. Only startup can establish ownership. Write rights, source and destination readiness, schema history and compatibility with the chosen source remain unverified.

| Code | Status | Next action |
|---|---|---|
| `checkpoint_available` | `pass` | Start one writer when ready. |
| `checkpoint_held` | `fail` | Check the current writer. This is expected during capture. Stop it before handover. |
| `checkpoint_missing` | `fail` | Verify namespace and visibility. Recover lost progress. Use `init-state` only for a new pipeline. |
| `checkpoint_invalid` | `fail` | Verify the record and recover trusted state. Avoid resetting progress. |
| `configuration_invalid` | `fail` | Use `validate-config` locally to inspect settings and secret references. |
| `checkpoint_timeout` or `checkpoint_unverified` | `unknown` | Check latency, credentials, permissions, TLS and durability settings. |
| `checkpoint_unsupported` | `unsupported` | Local files and Kafka topics have different ownership mechanisms. |

Automation should read `code` and `status` from the single JSON object on stdout. Exit 0 means pass, 1 means any other reported result and 2 means invalid CLI syntax. Each report includes `scope` (`state.offset`), UTC `observed_at`, `owner` (the repair role), `guarantee` (the condition checked), `action` and `verify`. Output omits hostnames, offsets, lease tokens, configuration paths and raw errors. PostgreSQL requires read access to the namespace row. Redis requires `CONFIG GET`, `EVAL_RO` and the read operations in the checkpoint script.

### Remote checkpoint recovery

Run `rustcdc inspect-checkpoint --config-file cdc.toml` without `--state-dir` to read
the PostgreSQL or Redis checkpoint without acquiring it. An explicit directory selects
a local file. A local file cannot restore remote ownership.

| Message | What to do |
|---|---|
| `ownership_conflict` | Stop the competing writer or wait for its grant to expire. Keep one replica. |
| `ownership_uncertain` | Restore connectivity, inspect committed progress and restart. A timed-out save might have committed. Expect replay. |
| `ownership_invalid` | Verify the namespace, permissions, persistence and TLS. Recover missing state from a coordinated backup. Never initialize over a missing production checkpoint. |

**Changing formats.** Stop all writers and revoke old access. Back up the checkpoint,
schema history and source position together. There is no import from the earlier
remote format. Start a fresh capture with a new namespace and a coordinated snapshot
or replay that includes the full required history. Reconcile the destination before
switching consumers. If that history is unavailable, stop the cutover. Rollback also
requires stopping all writers and reconciling progress. Never point an old binary at
a live pipeline. `init-state --force` is Kafka-only.

## 5. Replay events

If you have captured a JSONL event file (from a `file_jsonl` sink, a DLQ's sink-stage
records, or a previous `stdout` run), you can deliver it to a sink without connecting to the
source database. The events are delivered **as recorded**: every one of those files already
holds events after the transforms, so replay does not run them again.

```bash
# Replay to stdout
rustcdc replay events.jsonl --config-file cdc.toml

# Replay to the sink defined in cdc.toml
rustcdc replay events.jsonl --config-file cdc.toml --sink http

# Replay only the first 1000 events
rustcdc replay events.jsonl --config-file cdc.toml --limit 1000

# Skip events before a specific WAL LSN
rustcdc replay events.jsonl --config-file cdc.toml \
  --skip-before-offset 0/1A2B3C4D

# Reject large files (safety guard)
rustcdc replay events.jsonl --config-file cdc.toml \
  --max-file-bytes 104857600   # 100 MiB
```

Replay does not advance the checkpoint of a running pipeline. It is safe to run
while the pipeline is stopped.


## 6. Migrate state

Move the checkpoint and schema history between backends without losing position:

```bash
rustcdc migrate-state \
  --source-backend local_fs \
  --source-dir /var/lib/rustcdc/old-state \
  --target-dir /var/lib/rustcdc/new-state \
  --output migration-report.json
```

`migrate-state` writes **file-backed state** (`--target-dir`); it reads from
`local_fs` or, with `--source-backend kafka --kafka-brokers … --kafka-topic …`,
drains a Kafka state topic into files. Migrated checkpoints are re-materialized
through the official restore path (checksum computed, `0600`, fsynced) and
verified by loading them through the runtime's own integrity gates.

**Procedure: Kafka-topic state → local files (e.g. decommissioning Kafka state):**

1. Stop the pipeline (`SIGTERM`; wait for clean exit).
2. `rustcdc migrate-state --source-backend kafka --kafka-brokers broker:9092 \
      --kafka-topic cdc-state --target-dir /var/lib/rustcdc/state --output report.json`
3. Update `cdc.toml` to the `local_fs` state backend pointing at the target dir.
4. Start the pipeline. It resumes from the migrated checkpoint.

**Procedure: local files → Kafka-topic state:**

1. Stop the pipeline.
2. Update `cdc.toml` to the `kafka_topic` state backend and run
   `rustcdc init-state --config-file cdc.toml` to seed the topic.
3. Start the pipeline — on first start with seeded Kafka state it restores from
   the topic and continues from the checkpoint it finds there.
4. Verify with `rustcdc inspect-checkpoint --config-file cdc.toml` and the
   Prometheus metrics.


## 6b. Backfill a table without a restart

A table added to the publication after the pipeline started has no history
downstream. `execute_snapshot` reads it into the live stream — no restart, and the
stream is never paused:

```bash
rustcdc snapshot public.invoices --admin-url https://localhost:8080
```

It presents `RUSTCDC_ADMIN_WRITE_TOKEN`, or the file `--admin-write-token-file` names.
`rustcdc snapshot` takes the same `--admin-*` TLS flags as `rustcdc status`,
validates the table names before sending, and prints the `signal_id` to follow. Several
tables in one request are applied atomically — one bad name fails the whole call rather
than half-applying it:

```bash
rustcdc snapshot public.invoices public.invoice_lines \
  --message "backfill for INC-4821" --signal-id INC-4821
```

The equivalent HTTP call, if you would rather not shell out to the binary:

```bash
curl -X POST https://localhost:8080/signals \
  -H "Authorization: Bearer $RUSTCDC_ADMIN_WRITE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"action_type":"execute_snapshot","tables":["public.invoices"]}'
```

Requires `[incremental_snapshot]` in the config; an empty `tables` list is enough,
and is what `rustcdc init --profile prod` writes. Without it the signal is refused
with a terminal state of `ABORTED` naming the missing section — it does not silently
report success.

The call answers `STARTED` immediately. Watch the outcome:

```bash
curl -N -H "Authorization: Bearer $RUSTCDC_ADMIN_READ_TOKEN" \
  https://localhost:8080/notifications/stream
```

The terminal notification carries `tables_enqueued` — the number of tables the
runtime took. Expect a delay of up to `runtime.max_poll_wait_ms`: requests are serviced
between polls, so no poll is cancelled mid-transform.

| Situation | Result |
|---|---|
| Table not tracked | Added, read from the start |
| Table in progress | No-op — retrying a request is safe |
| Table already complete | Rewound and read again |
| Any name unknown or without a primary key | The **whole request** fails; nothing is mutated |

Requests are durable: an enqueued table reaches the checkpoint with the next commit
and resumes after a restart.

A backfill in flight can be steered without stopping the pipeline:

| Signal | Effect |
|---|---|
| `pause_snapshot` | Suspends chunk reading. The live stream keeps flowing. Reports whether it changed anything, so a redundant call is distinguishable |
| `resume_snapshot` | Resumes chunk reading, same reporting |
| `stop_snapshot` | Abandons the remaining tables, reporting how many it dropped |

The pause flag is part of the snapshot state carried in the checkpoint, so a paused
backfill stays paused across a restart. Progress is visible throughout under
`.incremental_snapshot` on `/status` and as `rustcdc_incremental_snapshot_*` on `/metrics`.

Use it also to rebuild a downstream store, or to re-run history through a corrected
transform.


## 6c. Running the integration suites

Capture is verified end to end against a real PostgreSQL **and a real MySQL**. Each suite
manages its own container, so a local run and CI are the same command against the same
fixture:

```bash
RUSTCDC_INTEGRATION=1 cargo test -p rustcdc-server --all-features --test integration_postgres -- --test-threads=1
RUSTCDC_INTEGRATION=1 cargo test -p rustcdc-server --all-features --test integration_mysql    -- --test-threads=1
```

`--test-threads=1` is required: each suite binds a fixed host port and container name.

Requires a working Docker daemon. Without `RUSTCDC_INTEGRATION=1` every test returns
immediately and reports `ok`, so check the duration.
`tests/architecture.rs::every_integration_suite_is_run_by_ci` fails if a
`tests/integration_*.rs` suite is not named in the CI workflow.

What it covers:

| Test | Property |
|---|---|
| `insert_update_and_delete_are_captured_in_order` | Commit order and full before-images, across **both** `wal_transport` values |
| `the_resume_position_does_not_lose_events` | Rows committed while the pipeline is down are captured after a restart, in order, and none is replayed |
| `a_tls_transport_refuses_a_server_without_tls` | `mode = "tls"` fails against `ssl = off` rather than silently downgrading |
| `a_replica_identity_full_table_reports_only_its_real_primary_key` | The key is the table's key, not every column — the Kafka message key is derived from it |
| `an_on_demand_snapshot_backfills_rows_the_stream_could_never_deliver` | `execute_snapshot` reaches a live runtime and produces rows |
| `a_startup_backfill_reads_only_the_rows_its_filter_selects` | `table_conditions` is actually applied |

And for MySQL:

| Test | Property |
|---|---|
| `insert_update_and_delete_are_captured_in_order` | Commit order, and a `DELETE` carrying a usable before-image |
| `the_primary_key_is_the_declared_key_not_every_column` | `binlog_row_metadata=FULL` sends every column; the key must not widen to match |
| `the_resume_position_does_not_lose_events` | MySQL has no server-side slot, so this exercises **this project's** checkpoint rather than the server's bookkeeping |
| `a_clean_restart_redelivers_nothing` | Exact zero replay across a clean restart |
| `capture_works_without_gtid` | The file+position resume path, for servers with GTID off |

> **MySQL needs two binlog settings, not one.** `binlog_row_image=FULL` decides which
> *columns* are logged; `binlog_row_metadata=FULL` decides whether column names and
> primary-key flags travel with them. MySQL 8 defaults the latter to `MINIMAL` and MariaDB
> to `NO_LOG`, under which events carry positional placeholders (`@0`, `@1`, …) and no
> primary key — so the connector refuses to start rather than emit that. The error names
> the setting and the fix.

The resume tests assert **no gaps and no replay**, both exactly. PostgreSQL logical
decoding filters at *transaction* granularity, so resuming from a change's own LSN would
replay its whole transaction; `StreamHandle::resume_offset_for` gives the position after
the commit record instead, for a transaction's last event. Its earlier events resume from
before its BEGIN, so a crash part-way through a large transaction replays it rather than
skipping its rest. After a crash the contract is at-least-once.

If a run is interrupted, clean up with
`docker rm -f rustcdc-integration-postgres rustcdc-integration-mysql`.


## 7. Dry run

Test the full transform + sink pipeline with synthetic events, without connecting
to the source database:

```bash
rustcdc dry-run --config-file cdc.toml --event-count 50
```

Synthetic events cover all `op` types (`insert`, `update`, `delete`, `read`) and
use the schema of the first table in `table_include_list`. Use this to:

- Verify sink connectivity before go-live
- Test WASM transforms without a live database
- Benchmark throughput


## 8. Circuit-breaker recovery

When the source becomes intermittently unavailable, rustcdc opens the circuit
breaker and enters exponential backoff. See
[concepts → circuit breaker](@/docs/concepts.md#6-circuit-breaker) for the state diagram.

### Manual recovery

If the pipeline is stuck in Error state:

1. Resolve the underlying issue (network, database, credentials).
2. Restart the pipeline:
   ```bash
   # Kubernetes
   kubectl rollout restart deployment/rustcdc

   # Docker
   docker restart rustcdc

   # Systemd
   systemctl restart rustcdc
   ```

### Tuning the breaker

For a source with frequent short-lived outages (e.g., cloud DB maintenance
windows), relax the thresholds to avoid unnecessary restarts:

```toml
[runtime]
recoverable_error_breaker_consecutive_threshold = 30     # default 10
recoverable_error_breaker_cooldown_ms           = 60000  # default 30000
recoverable_error_breaker_max_open_cycles       = 10     # default 3
```


## 9. Performance tuning

### Measured baselines

Throughput is measured, not asserted. `benches/throughput.rs` drives the real batch path;
`benches/BASELINES.md` carries the numbers and what they mean.

```bash
cargo xtask bench -p rustcdc-server --bench throughput -- --save-baseline main
# …change something…
cargo xtask bench -p rustcdc-server --bench throughput -- --baseline main
```

Compare results on the same machine. The full batch benchmark includes a durable file
write. Use the [pipeline benchmark](@/docs/performance.md#trying-a-setting) for Kafka.
Check [what preparation covers](@/docs/configuration.md#when-prepare-parallelism-actually-helps)
before adding concurrency.

### Events per second

Use this PromQL query for the average runtime commit rate per instance over one minute.

```text
rate(rustcdc_runtime_events_committed_total[1m])
```

For end-to-end throughput, count distinct source IDs at the consumer. Routing, filtering,
tombstones and replay can make the record count differ from the runtime commit count.
Check source lag alongside the rate. `rustcdc_slo_checkpoint_age_seconds` measures file
age and can grow while the source is idle.

### HTTP batching

```toml
[runtime]
max_buffer_size            = 5000
sink_flush_interval_events = 500
prepare_parallelism        = 16

[sink]
type                   = "http"
batch_max_events       = 1000
batch_max_delay_ms     = 50
pool_max_idle_per_host = 32
tcp_keepalive_secs     = 30
```

### Kafka batching

```toml
[runtime]
sink_flush_interval_events = 1000

[sink]
type                = "kafka"
brokers             = "broker1:9092,broker2:9092,broker3:9092"
topic               = "cdc.events"
delivery_mode       = "at_least_once_idempotent"
max_pipelined_sends = 512
```

Treat these values as a [benchmark experiment](@/docs/performance.md#when-does-a-wider-send-window-help).
A sink waits for its oldest confirmation when its window fills. A flush drains every
outstanding confirmation. The delivery queue limits prepared events waiting for the
sink and can refill while the producer has records in flight.

A larger window can help the producer batch records for the same partition.
`pipelining_outperforms_one_round_trip_per_record` checks this against an in-process
broker. Measure consumer latency before adding `linger_ms`. Track memory separately
because event and record counts do not bound payload bytes.

### Iceberg (batch-oriented)

Iceberg is optimised for large batches. Flush less frequently for bigger,
more efficient Parquet files:

```toml
[sink]
type               = "iceberg"
max_pending_events = 500000
max_pending_bytes  = 536870912   # 512 MiB
```

### Memory pressure

If the container OOMs:

1. Reduce `max_buffer_size` and `sink_flush_interval_events` to flush more often.
2. If using Iceberg, reduce `max_pending_bytes`.
3. If using WASM transforms, reduce `instance_pool_size` or `max_memory_bytes`.


## 10. Security hardening

### Credentials

A secret is a reference to an environment variable or a file (read relative to the config file, without its trailing newline — a mounted Kubernetes or Docker secret):

```toml
password    = { env = "POSTGRES_PASSWORD" }
bearer_token = { file = "/run/secrets/ingest_token" }
```

Credentials backed by `SecretString` are never emitted in logs, config snapshots
(`/status`), or support bundles.

### What `/status` redaction actually covers

The configuration snapshot on `/config` is readable by any **read**-scoped token, so
redaction is a boundary, not a courtesy. Three independent rules apply, deliberately — a secret that
slips past one is usually caught by another:

| Rule | Catches |
|---|---|
| **Named paths** | An enumerated list (`source.password`, `state.backend.postgres.url`, …) redacted whole, because a credential is not always in the userinfo |
| **Key names** | Any key containing `password`, `secret`, `token`, `credential`, `api_key`, `authorization`, `private_key`, `key_file` — at any depth. Separators are normalised, so `x-api-key` and `client.secret` match the same tokens as `api_key` |
| **URL values** | Any string that parses as `scheme://…`, under *any* key: userinfo is replaced, and query parameters whose **name** looks secret (`?api_key=`, `?token=`) have their values replaced |

The URL rule is value-driven on purpose: a field such as `sink.http.url` is named like
nothing sensitive and is on no list. The loader also rejects userinfo in that field
outright, which leaves the query string as the only way a credential can reach it — hence
the second half of the rule.

A property test in `tests/fuzz_properties.rs` generates key and parameter names rather
than listing them, so a spelling no enumerated test thought of is still covered.

### Control-plane panic guard

Every admin handler runs behind a panic guard: a panic becomes a logged `500` rather than a
bare connection reset. The panic payload is logged but never returned, because it can carry
file paths and internal state.

### Transport encryption

`transport.mode = "tls"` is enforced on **every** connection the server opens to the
source, including the replication-slot lag sampler behind
`rustcdc_replication_slot_lag_bytes`.

The sampler builds its TLS client from the same `ca_cert_path` / `client_cert_path` /
`client_key_path` as the capture connection, and a transport it cannot honour fails the
sample rather than downgrading it.

There is no `sslmode=prefer`: a TLS transport against a server with `ssl = off` fails to
connect. Plaintext must be configured explicitly.

### Metric units

Every duration and latency family is exported in **seconds**, per the Prometheus
base-unit convention, and captured at microsecond resolution.

Per-event work takes microseconds, so millisecond truncation would put every sample in one
bucket.

The exception is `rustcdc_runtime_checkpoint_age_ms`, a millisecond gauge rendered by the
library; alert on `rustcdc_slo_checkpoint_age_seconds`, as the shipped rules do.

### Alert rules

`monitoring/rustcdc_slo_alerts.yml` is validated two ways, and both matter:

* `promtool check rules` — PromQL **syntax**.
* `tests/alert_rules.rs` — that every metric a rule references is one the server
  actually **emits**.

promtool cannot know which metrics exist, and a rule on a metric that is never emitted stays
silent while looking configured. If you add a rule, run
`cargo test -p rustcdc-server --test alert_rules`.

### Audit trail

Configure Ed25519 signing and GDPR-compliant IP pseudonymisation:

```toml
[admin]
audit_log_file        = "/var/log/rustcdc/audit.jsonl"
audit_signing_key     = { file = "/run/secrets/rustcdc-audit-signing-key" }
audit_ip_pseudonymise = true    # default: true
audit_ip_salt         = { file = "/run/secrets/rustcdc-audit-ip-salt" }
```

Generate an Ed25519 signing key:

```bash
# 32 bytes, 64 hex characters
openssl rand -hex 32 > /run/secrets/rustcdc-audit-signing-key
```

For forensic IP correlation across sessions, set a stable salt:

```bash
# 16 bytes, 32 hex characters
openssl rand -hex 16 > /run/secrets/rustcdc-audit-ip-salt
```

When `audit_ip_salt` is unset, a random salt is generated at startup —
pseudonyms are not correlatable across restarts.

A key or salt that does not decode fails the load, naming the key: an audit trail that
silently stops being signed is what the signature exists to rule out. A reference to a
variable that is unset or a file that is missing fails the load the same way.

### Admin API hardening

```toml
[admin]
# Bind to localhost only (default); expose externally via ingress/proxy
bind = "127.0.0.1:8080"
# Rate limits for /metrics (defaults 20 rps, burst 40)
metrics_rate_limit_rps   = 10
metrics_rate_limit_burst = 20

# TLS between ingress and rustcdc
[admin.tls]
cert_file = "/etc/rustcdc/tls/server.pem"
key_file  = "/etc/rustcdc/tls/server-key.pem"
# mTLS: require a client certificate signed by this CA
client_ca_file      = "/etc/rustcdc/tls/ca.pem"
require_client_cert = true
```

**Only name a proxy in `trusted_proxy_ips` if the admin listener is genuinely behind it.**
That list is what enables `X-Forwarded-For` parsing; while it is empty (the default) no
request header can influence the rate-limit key at all. When it is populated, the header is
read right to left past known proxies — see
[Admin API](@/docs/configuration.md#7-admin-api-admin) in the configuration reference for
why the direction matters.

### Sink delivery metrics

The `rustcdc_sink_*` and `rustcdc_iceberg_*` families report the transport's own view of
delivery — HTTP status classes, batch-size and retry-delay histograms, pending bytes,
Iceberg orphaned files and dead-lettered rows, Kafka OAUTHBEARER token health. They are
sampled once per batch from the sink bindings directly, not through the routing layer. With `[[pipeline.routes]]` configured they are the **sum across every route**, so a
per-sink breakdown needs one process per sink.

Five of these back shipped alert rules — `CDCIcebergOrphanedFiles`, `CDCIcebergDeadLetterRows`,
`RUSTCDCHttpBatchOldestEventAgeHigh`, `RUSTCDCKafkaOAuthTokenFetchFailing` and
`RUSTCDCKafkaOAuthTokenNearExpiry` — so a dashboard showing them flat at zero under real
traffic is a bug report, not a healthy pipeline.

### Token rotation

Use the token manifest for zero-downtime token rotation:

```toml
[admin]
token_manifest_file                    = "/etc/rustcdc/tokens.json"
token_manifest_trusted_public_keys_hex = ["<ed25519-pubkey-hex>"]
token_manifest_refresh_ms              = 30000       # poll interval
token_manifest_max_staleness_ms        = 120000      # fail closed after 2 min stale
```


## 11. Kubernetes deployment

### Minimal Deployment + Service

The admin API must be reachable by the kubelet (pod IP, not loopback), and the
server only allows a non-loopback bind with **tokens + TLS** — so the ConfigMap
below binds `0.0.0.0:8080` with `[admin.tls]`, the probes use `scheme: HTTPS`,
and `/readyz` sends the read token (`/livez` needs no auth). Mount the TLS
key pair from a Secret (e.g. cert-manager).

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: rustcdc
spec:
  replicas: 1
  # `Recreate`, not the default `RollingUpdate`. With replicas: 1 a rolling update starts
  # the new pod before stopping the old one (maxSurge 1, maxUnavailable 0): two instances
  # against one pipeline's state. The owner lease refuses the second, which never becomes
  # Ready, and the rollout deadlocks. `Recreate` stops the old pod first; capture pauses for
  # terminationGracePeriodSeconds plus startup, and the source retains the changes.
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
                  # /readyz requires the read token (probe_auth_mode default).
                  # Kubelet probes cannot read Secrets into headers — either
                  # template this value in via your deploy tooling, or use an
                  # exec probe with curl reading $RUSTCDC_ADMIN_READ_TOKEN.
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

> For production, prefer `kafka_topic` or `postgres` state backends over
> `local_fs` so the state survives pod rescheduling without a PVC.
>
> **Whichever you choose, `strategy: Recreate` above is mandatory.** *Every* backend
> holds an owner lease that refuses a second concurrent writer, and a rolling update would
> make the new pod fail its lease acquisition and crash-loop until the old pod exits —
> which, with `maxUnavailable: 0`, it never does.

### State ownership

Use one writer per pipeline and `strategy: Recreate`. A checkpoint grant cannot
cancel calls already sent to a destination or protect independent schema history.

| Backend | What excludes a competing checkpoint writer |
|---|---|
| `local_fs` | An advisory lock in a shared lock domain and a renewable lease. Use `ReadWriteOnce` and verify filesystem lock semantics. |
| `redis`, `postgresql` | The primary checks a fresh token and expiry inside each mutation. A crashed writer's grant expires after 60 seconds by store time. |
| `kafka_topic` | A producer initialized with the same transactional ID fences the previous producer at the broker. |

Keep ownership records intact. Follow [remote checkpoint recovery](#remote-checkpoint-recovery)
after a partition. See [single-writer enforcement](@/docs/configuration.md#single-writer-enforcement)
for storage assumptions.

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
    # Production posture: the slot is provisioned out of band (default false).
    create_replication_slot_if_missing = false
    conn_timeout_secs       = 10
    stream_poll_interval_ms = 100
    max_events_per_poll     = 1000
    # Name the tables. An EMPTY include list does not mean "capture nothing" — it means
    # capture EVERY table in the database, including ones added later, and every column
    # in them. Enumerate what you intend to publish.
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
    # Non-loopback bind so the kubelet and Service can reach the admin API.
    # This requires tokens + TLS (enforced at config load).
    bind            = "0.0.0.0:8080"
    read_token  = { env = "RUSTCDC_ADMIN_READ_TOKEN" }
    write_token = { env = "RUSTCDC_ADMIN_WRITE_TOKEN" }
    notification_log_file = "/var/lib/rustcdc/state/admin-notifications.jsonl"

    [admin.tls]
    cert_file = "/etc/rustcdc/tls/tls.crt"
    key_file  = "/etc/rustcdc/tls/tls.key"
```


## 12. Upgrading

### Patch / minor version upgrades

1. Update the image tag in the Deployment.
2. `kubectl rollout restart deployment/rustcdc` (triggers graceful shutdown).
3. The connector resumes from the last checkpoint automatically.

With `strategy: Recreate` (required; see the manifest above) the old pod is fully terminated before the new one starts. Capture pauses for roughly
`terminationGracePeriodSeconds` plus startup time; the source retains the changes and
the new pod resumes from the checkpoint. Watch `rustcdc_slo_checkpoint_age_seconds`
return to baseline to confirm the resume.

### State format changes

The release notes name any incompatible state-format change. For one:

1. Run `rustcdc migrate-state` with the old binary to export state.
2. Update the binary.
3. Import state with the new binary.

### Replication slot recreation

If the release notes call for a fresh replication slot:

1. Stop the pipeline.
2. Drop the existing slot: `SELECT pg_drop_replication_slot('cdc_slot');`
3. Re-create it: `SELECT pg_create_logical_replication_slot('cdc_slot', 'pgoutput');`
   (or start once with `create_replication_slot_if_missing = true`, then revert).
4. Start the pipeline. A full snapshot will run.
