+++
title = "Runbook"
description = "Incident procedures for a rustcdc pipeline: stalls, slot growth, quarantined events, lease conflicts, failing sinks, disaster recovery and rollback."
weight = 70
+++

When a rustcdc pipeline misbehaves, start with §1: `/status` names the health verdict, the cause
and who owns it. Each later section starts from a symptom and says where a step loses data.

> [!WARNING]
> Never edit a checkpoint file by hand. The runtime refuses a file whose checksum does not match,
> and a wrong position that did parse would skip events without an error.


## 1. First response: is it the process or the data? {#1-first-response}

```bash
# Should it be restarted? 200 = no. 503 = error, source-degraded-timeout or poll-loop-stalled
curl -sk https://<host>:8080/livez

# What is wrong, and who owns it?
curl -sk -H "Authorization: Bearer $READ_TOKEN" https://<host>:8080/status | jq '{state, health}'
```

`health` holds `verdict`, `stall_cause`, `stalled_for_seconds`, `owner` and `restart_helps`.

| Verdict | Meaning | Alert |
|---|---|---|
| `healthy` | Progressing | |
| `idle` | Connected, no changes in the source | No |
| `stalled` | Running without progress | Yes |
| `not_running` | Not started, stopping or stopped | Only if it should be running |

Recoverable source errors do not change the verdict. Watch
`rustcdc_source_consecutive_poll_errors` and see [§7](#7-circuit-breaker-keeps-opening).

While stalled, the cause says where to look. It is also in
`rustcdc_runtime_stall_cause{cause=…}`:

| Cause | Meaning | Go to |
|---|---|---|
| `source_position_lost` | PostgreSQL invalidated the replication slot. The process waits without capturing | [Slot invalidated](#slot-invalidated) |
| `unconfirmed_source_position` | The source does not accept the confirmed position and keeps retaining log | The database; [§4](#4-replication-slot-growth-postgresql) |
| `poll_loop_not_turning` | The source poll has stopped returning | This process, or its connection to the source. `/livez` fails after 120 s |
| `consumer_not_acknowledging` | Events were read but are not acknowledged | The sink; [§3](#3-checkpoint-is-not-advancing) |
| `delivery_failing` | The sink keeps refusing the held batch | The destination; [§3](#3-checkpoint-is-not-advancing) |

The server logs one WARN, `runtime health degraded to stalled`, when a stall begins or changes
cause, and one INFO on recovery.

If the process has exited, read its last log line: `CDC pipeline terminated with error` has a
`reason` such as `batch_delivery_error`, `checkpoint_barrier_commit_error` or `runtime_poll_error`.


## 2. Why will the pipeline not start? {#2-pipeline-will-not-start}

### `another rustcdc process is already running against state directory`

Another process on this host holds the state directory. `<state-dir>/.cdc-server.lock` contains its
PID. The lock disappears with its holder, so there is no stale lock to remove.

### `<backend> state is already owned by '<host:pid:nonce>'`

Another instance holds the owner lease of the `local_fs`, `redis` or `postgresql` state. The usual
cause is a Kubernetes Deployment without `strategy: Recreate`, which starts the new pod before
stopping the old one; see [Kubernetes deployment](@/docs/operations.md#11-kubernetes-deployment).

The lease of a crashed owner expires after 60 s. Do not delete it unless you have confirmed that
the other process is gone.

### `failed to initialize the kafka state producer's transactional state`

The broker is unreachable, or another instance uses the same `transactional.id`. Check the
connection to `brokers` first, then look for a second instance.

### `429 Too Many Requests` from the admin API

Rate limits apply per client address and endpoint (default 20 requests per second, burst 40) and
before authentication, so a `429` says nothing about the token. A `429` at a low request rate
means that very many different client addresses are calling.

### `… is a secret and must not be written into the config file`

Reference the secret instead: `password = { env = "POSTGRES_PASSWORD" }` or
`password = { file = "/run/secrets/postgres_password" }`.

### `… was removed: write …`

The message contains the replacement, for example `read_token = { env = "X" }`.

### `registry.oidc: no token: …` or `schema registry token renewal failed`

The identity provider refused the request or could not be reached. The message names the token
endpoint and the OAuth error: `invalid_client` means a wrong `client_id` or secret, or a provider
that needs `client_auth = "post"`; `invalid_scope` means that the scope is not granted. At startup
the start fails. Later it is a warning until the current token expires.

### `no AWS region` or `Failed to load AWS credentials` (Kafka, `aws_msk_iam`)

Set `sink.security.sasl.region` or `AWS_REGION`, and check the role of the process: the EKS service
account, ECS task role or instance profile.

### `password authentication failed` or `lacks the REPLICATION attribute` (PostgreSQL)

These stop the pipeline instead of retrying, as do a missing publication or slot. The message names
the fix: correct the credential, run `ALTER ROLE … WITH REPLICATION`, or create the object.

### `unrecognised configuration key(s): ...`

A typo, or a key in the wrong table. The message has the full path. Unknown keys are refused because
a misspelled `table_include_list` would capture every table.

### `postgres at '<host>' refused TLS (the server replied 'N')`

The transport requires TLS and the server has `ssl = off`. Enable TLS on the server, or accept
credentials and data in the clear:

```toml
[source.postgres.transport]
mode = "plaintext"
```

### `replication slot "<slot>" is active for PID <n>`

Something else reads the slot, or you ran `pg_replication_slot_advance` or
`pg_drop_replication_slot` while the pipeline was running. One pipeline per slot; stop it before
changing the slot.


## 3. Why is the checkpoint not advancing? {#3-checkpoint-is-not-advancing}

**Symptom:** `RUSTCDCCheckpointAgeHigh` fires and `rustcdc_slo_checkpoint_age_seconds` climbs.

Either nothing changes in the source, the sink does not acknowledge, or the source connection
fails. Check in this order:

1. **Verdict `idle`:** no changes to capture. Confirm with a write to a captured table.
2. **Cause `delivery_failing`:** the stall reason quotes the destination's last error, and the WARN
   line `recoverable sink delivery error` names the table. Fix the destination; a restart sends the
   same batch again.
3. **Cause `consumer_not_acknowledging`:** check whether `rustcdc_sink_send_ops_total` moves and
   how long `rustcdc_runtime_batch_delivery_latency_seconds` takes. The checkpoint never passes
   unacknowledged events.
4. **`rustcdc_source_consecutive_poll_errors` > 0:** the source connection fails; see §7.

`rustcdc inspect-checkpoint --config-file /etc/rustcdc/config.toml` prints the stored position. If it
advances while downstream is behind, look at the consumer.

### `refusing checkpoint write ... the stream position moved backwards`

The pipeline stopped because the new position is behind the stored one.

| Cause | What to do |
|---|---|
| The source was repointed, rebuilt or restored from a backup | The stored position describes another log. Clear the checkpoint and take a snapshot ([§9](#9-disaster-recovery)) |
| MySQL or MariaDB failover without GTID | Binlog coordinates belong to one server. Clear the checkpoint and take a snapshot. For MySQL, enable `gtid_mode_enabled` so that the next failover can resume |
| Neither | Report it as a bug with both positions from the message |


## 4. Replication slot growth (PostgreSQL)

**Symptom:** `rustcdc_replication_slot_lag_bytes` grows steadily. **This can stop the source
database**: the slot retains WAL until the volume is full.

```sql
SELECT slot_name, active, wal_status,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained
FROM pg_replication_slots;
```

| Finding | What to do |
|---|---|
| `active = false` while the pipeline runs | It is not connected. Go to [§2](#2-pipeline-will-not-start) |
| `active = true` and `retained` grows | It is connected but not confirming, usually because the sink is stalled. Go to [§3](#3-checkpoint-is-not-advancing) |
| `wal_status = unreserved` | The slot is lost at the next PostgreSQL checkpoint. Unblock the pipeline, or raise `max_slot_wal_keep_size` to gain time |
| The pipeline is decommissioned | `SELECT pg_drop_replication_slot('cdc_slot');` This discards every change since the last confirmed position |

Set `max_slot_wal_keep_size` so that PostgreSQL invalidates a slot that falls too far behind instead
of filling the volume. An invalidated slot needs a new snapshot.

### Slot invalidated

**Symptom:** stall cause `source_position_lost`. `/readyz` answers `stalled:source_position_lost`,
`/livez` stays 200, and one ERROR names the slot and, on PostgreSQL 17+, the `invalidation_reason`.

PostgreSQL removed WAL the pipeline had not read. The process waits instead of exiting, and never
takes a new snapshot by itself.

1. Stop the process with `SIGTERM`.
2. Drop and recreate the slot:

   ```sql
   SELECT pg_drop_replication_slot('cdc_slot');
   SELECT pg_create_logical_replication_slot('cdc_slot', 'pgoutput');
   ```
3. Clear the checkpoint, and start with a snapshot of the captured tables. With the old checkpoint
   the pipeline would skip the gap without an error.
4. Reconcile deletes. A snapshot does not contain rows deleted during the gap, so a mirror keeps
   them: truncate and reload it, or compare by key.


## 5. Why are events being quarantined? {#5-events-are-being-quarantined}

**Symptom:** `RUSTCDCEventsQuarantined` fires and `rustcdc_dlq_events_total` increases.

Each one is an event that **was not delivered**, although the checkpoint moved past it. Find the
reasons:

```bash
jq -r '[.stage, .error] | @tsv' /var/lib/rustcdc/dlq.jsonl | sort | uniq -c | sort -rn
tail -n 50 /var/lib/rustcdc/dlq.jsonl | jq -r '[.ts_ms, .stage, .table, .source_offset, .error] | @tsv'
```

With the `kafka` target the record key is the source table, and the headers
`__rustcdc.dlq.source.table`, `__rustcdc.dlq.source.offset`, `__rustcdc.dlq.stage`,
`__rustcdc.dlq.sink` and `__rustcdc.dlq.exception.message` hold the rest:

```bash
kafka-console-consumer --bootstrap-server kafka:9092 --topic cdc.dlq \
  --from-beginning --property print.headers=true --property print.key=true
```

| Error | Fix |
|---|---|
| Mentions `max_event_bytes` | Raise `runtime.max_event_bytes` to just below the broker's `max.message.bytes`, or drop the large column with a transform |
| Mentions the codec or schema | Check the subject's compatibility mode and that the registry is reachable |
| `"stage": "transform"` | Fix the rule named in the error |

**Deliver them after the fix.** A sink-stage record holds the event, which `replay` delivers as
recorded:

```bash
jq -c 'select(.stage == "sink") | .event' /var/lib/rustcdc/dlq.jsonl > replay.jsonl
rustcdc replay replay.jsonl --config-file /etc/rustcdc/config.toml
```

A transform-stage record holds no row, because the row was not masked yet. Backfill the table with
`rustcdc snapshot <schema.table>`.

Replay does not move the checkpoint and can create duplicates. Truncate the DLQ only after you have
confirmed the delivery.

`CDCIcebergDeadLetterRows` is a different alert: those rows are stored in the Iceberg
[dead-letter table](@/docs/iceberg.md#the-dead-letter-table) and are not lost.


## 6. What to do when the sink is failing {#6-sink-is-failing}

**Symptom:** delivery errors in the log; the pipeline retries or exits.

| Failure | What the server does |
|---|---|
| Temporary: broker unreachable, timeout, missing Kafka topic | Retries the batch with backoff, then the circuit breaker applies ([§7](#7-circuit-breaker-keeps-opening)) |
| One event: too large, or cannot be encoded | Quarantines it when `[dlq]` is configured ([§5](#5-events-are-being-quarantined)); otherwise stops |
| The sink itself: refused credentials, missing permission, invalid configuration | Stops. These never go to the DLQ |

Test the sink without the source; this writes synthetic events to it:

```bash
rustcdc dry-run --config-file /etc/rustcdc/config.toml --event-count 10
```

If it succeeds, the sink is reachable and the problem is in the data or in a permission for a
particular topic or table.

While the pipeline waits for the sink, it keeps the PostgreSQL replication connection alive with a
status message every 6 s. A `wal_sender_timeout` below 10 s can still end it.

### `Kafka acknowledged a record … which an earlier record already has`

Redpanda 26.2.6 can acknowledge a batch and not write it. It happens after the producer changed its
epoch, for example because a request was refused for its size. rustcdc sees that the offset went back
and repeats the batch, so no row is lost, and rows written before can repeat.

- Set `sink.batch_size` below the topic's `max.message.bytes`, which avoids the refused request.
- If the message does not stop, the topic was recreated or lost records. Restart the server; to fill the
  topic again, take a snapshot.


## 7. Why does the circuit breaker keep opening? {#7-circuit-breaker-keeps-opening}

**Symptom:** `rustcdc_runtime_recoverable_breaker_open_consecutive` rises.

The source or sink fails repeatedly with recoverable errors. The log has the error; fix that
dependency. The process exits when the breaker has opened
`recoverable_error_breaker_max_open_cycles` times in a row. The health verdict can stay `healthy`
meanwhile.

Raise the limits only for a dependency known to be slow to recover, such as during a failover. See
[tuning the breaker](@/docs/operations.md#8-circuit-breaker-recovery).


## 8. Why are there duplicate events downstream? {#8-duplicate-events-downstream}

`at_least_once` allows duplicates after a restart or a retry, so consumers must be idempotent.
Under `effectively_once` a batch and its checkpoint commit in one Kafka transaction. See
[delivery contracts](@/docs/concepts.md#3-delivery-contracts).

| Check | Why |
|---|---|
| Does the consumer use `isolation.level=read_committed`? | Otherwise it also reads records of aborted transactions. This is the usual cause under `effectively_once` |
| Did two instances run at once? | Look for lease errors ([§2](#2-pipeline-will-not-start)) around the burst |
| Did the checkpoint move back? | Compare `inspect-checkpoint` with the position in your logs, for example after a restored backup |


## 9. How do I recover from lost state or a lost source? {#9-disaster-recovery}

### Lost state directory, source intact

Without a checkpoint the pipeline **does not read what it missed**. In order of preference:

1. **Restore a backup** of the state. Check that the source still retains the log from that
   position, and expect replay.
2. **Take a snapshot.** It recovers current rows, but not intermediate changes or deletes, so
   reconcile the destination:

   ```bash
   rustcdc run --config-file /etc/rustcdc/config.toml --snapshot-table public.orders
   ```
3. **Accept the gap,** and record which changes are missing.

### Corrupt checkpoint

`Checkpoint error: … integrity check …` means that the file is damaged. Restore it from a backup or
take a snapshot, as above.

### Lost source (database rebuilt / failed over)

A replication slot does not survive a rebuild. It survives a failover only when it was
synchronised to the new primary; check with
[`rustcdc doctor pipeline`](@/docs/operations.md#doctor-failover). If it is gone:

1. Stop the pipeline.
2. Recreate the publication and the slot on the new primary.
3. Clear the checkpoint; its position belongs to the old server.
4. Start with a snapshot.


## 10. How do I upgrade and roll back? {#10-upgrade-and-rollback}

### Upgrade

Follow [Upgrading](@/docs/operations.md#12-upgrading), and **back up the state first** when the
release notes mention state. A newer build reads older state; the
`state_compatibility` test checks this against stored files, for upgrades only.

### Rollback

Deploy the previous image tag. This is safe only if the state format did not change: an older build
can refuse newer state or ignore fields in it. If it changed:

1. Stop the pipeline.
2. Restore the state from the backup taken before the upgrade.
3. Deploy the old image.

There is no tool that converts state to an older format.

### Config change

```bash
rustcdc validate-config --config-file cdc.toml --print-json
```

This connects to nothing, but it resolves every secret reference, so it needs the variables and files
of the target environment. For transforms and routes, run
[`rustcdc test`](@/docs/transforms.md#5-testing-transforms) in the pull request; it needs no secrets.


## 11. Credential rotation

| Credential | How to rotate |
|---|---|
| Source password | Update the variable or file, then restart. Capture resumes from the checkpoint |
| Admin tokens | [Restart with the new value](@/docs/operations.md#token-rotation) |
| `admin.audit_signing_key` | Verify and archive exported audit trails first: the new key does not verify old signatures |
| `mask_hash` key | Every pseudonym changes, so new values no longer join to old ones. Treat it as a data-model change |
