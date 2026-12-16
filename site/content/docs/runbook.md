+++
title = "Runbook"
description = "Incident procedures for a rustcdc pipeline: stalls, slot growth, quarantined events, lease conflicts, failing sinks, disaster recovery and rollback."
weight = 70
+++

When a rustcdc pipeline misbehaves, start with §1: `/livez`, `/status` and three metrics tell
you whether the process or the data is the problem and who owns it. Each later entry names the
**symptom** you see, what it means, and what to do; where a step loses data, the step says so.

> **One rule above all others.** Never hand-edit a checkpoint file. It carries a
> `content_checksum` and the runtime refuses to start on a mismatch — by design. A
> checkpoint that parses but is wrong resumes capture from the wrong position and skips
> events with no error anywhere.


## 1. First response: is it the process or the data? {#1-first-response}

```bash
# 1. Is it alive and does it think it is healthy?
curl -sk https://<host>:8080/livez        # 200 = running, 503 = Error/degraded

# 2. What does it think is wrong? (needs the read token)
curl -sk -H "Authorization: Bearer $READ_TOKEN" https://<host>:8080/status | jq '{
  state, last_terminal_reason_code, checkpoint_age_seconds, slo
}'

# 3. What do the numbers say?
curl -sk -H "Authorization: Bearer $READ_TOKEN" https://<host>:8080/metrics \
  | grep -E 'rustcdc_(runtime_health|slo_checkpoint_age_seconds|dlq_events_total|source_consecutive_poll_errors)'
```

`rustcdc_runtime_health` is a one-hot gauge — exactly one `verdict` label is `1`:

| Verdict | Meaning | Alertable |
|---|---|---|
| `healthy` | Progressing | — |
| `idle` | Connected, no changes upstream | **No.** A quiet database is not an incident |
| `stalled` | Running but not progressing | **Yes.** Go to §3 |
| `not_running` | Not started, stopping or stopped | Only if it should be running |

There is no `degraded` verdict. Accumulating recoverable errors show up as
`rustcdc_source_consecutive_poll_errors` and
`rustcdc_runtime_recoverable_breaker_open_consecutive` instead; see §7.

`idle` is reachable at any point in a run, not only before the first event: a pipeline that
delivered a million rows this morning and has been quiet since lunch reports `idle`.

While the verdict is `stalled`, a second gauge says **which** signal fired. Route alerts on it:
the causes have different owners.

| `rustcdc_runtime_stall_cause{cause=…}` | What it means | Where to look |
|---|---|---|
| `source_position_lost` | PostgreSQL invalidated the replication slot; the process is parked, not capturing | The database — §4, *Slot invalidated* |
| `unconfirmed_source_position` | A checkpointed position could not be confirmed to the source, which keeps replaying *and* retaining its log | The database. This ends in a full `pg_wal` volume, not a stopped pipeline |
| `poll_loop_not_turning` | `poll_event_batch` has stopped returning | This process, or the socket to the source |
| `consumer_not_acknowledging` | Events delivered, never acknowledged, no recent commit | The sink and the commit path — §3 |
| `delivery_failing` | The sink keeps refusing the batch the pipeline holds; the stall reason carries its last error | The destination — §3 |

The series is absent when healthy, so presence is the condition.

Two ages feed the verdict; together they separate a quiet database from a dead one:

| `rustcdc_runtime_poll_age_ms` | `rustcdc_runtime_delivery_age_ms` | Verdict |
|---|---|---|
| low | low | `healthy` |
| low | high | `idle` — normal. **Never page on delivery age alone** |
| high | any | `stalled`, cause `poll_loop_not_turning` |

The server logs **one** WARN on entry to a stall — `runtime health degraded to stalled`,
carrying `cause=` and the measurements — and one INFO on recovery. A stall that changes
cause logs again, because that is a different problem with a different owner.

After a crash, `last_terminal_reason_code` in `/status` names the subsystem that ended the run (`batch_delivery_error`,
`checkpoint_barrier_commit_error`, `runtime_poll_error`, …) without needing logs.


## 2. Why will the pipeline not start? {#2-pipeline-will-not-start}

### `another rustcdc process is already running against state directory`

A second rustcdc process on this host holds the state directory's advisory lock: it really
is running. The lock is released when its holder exits, however it exits, so there is no
stale lock to remove; `<state-dir>/.cdc-server.lock` records the holder's PID for
reference.

```bash
cat <state-dir>/.cdc-server.lock   # the PID of the process holding it
```

### `<backend> state is already owned by '<host:pid:nonce>'`

Owner lease for the `local_fs`, `redis` and `postgresql` state backends. Another instance
holds it. For `local_fs` that instance is either running (it holds the directory's lock), or
its lock is somewhere this process cannot check (another kernel, another mount of the volume,
a filesystem that refused locks), and its lease blocks a successor until it expires (60 s). A
crashed owner on the same kernel and device is replaced at once and never produces this error.

**The usual cause is a Kubernetes rolling update.** A `Deployment` without
`strategy: Recreate` starts the new pod before stopping the old one, so both claim the state.
Fix the Deployment — see [operations.md §11](@/docs/operations.md#11-kubernetes-deployment).

If the previous owner is gone, the lease expires by itself after **60 s**. Delete the lease key
only after confirming the other process is dead.

### `failed to initialize the kafka state producer's transactional state`

The Kafka state backend fences by producer epoch. This means another instance took the
`transactional.id`, or the broker is unreachable. Same cause and same fix as above; check
broker connectivity first with the same `brokers` value from the config.

### `429 Too Many Requests` from the admin API

Rate limiting runs **before** authentication, so a `429` says nothing about your
credentials. Buckets are per client IP (or per `X-Forwarded-For` client behind a trusted
proxy), default 20 rps with a burst of 40 per endpoint.

A new client gets the full burst. A `429` at low request rates means the limiter is tracking
very many distinct client keys and admitting new ones with a single token, so an
address-rotating client cannot multiply its allowance. That is an attack signature, not a
misconfiguration.

### `… is a secret and must not be written into the config file`

A literal value in a secret-typed key is refused; the message names the key. Reference it
instead: `password = { env = "POSTGRES_PASSWORD" }`, or a mounted secret file,
`password = { file = "/run/secrets/postgres_password" }`.

### `… was removed: write …`

A key that used to take a variable's *name* (`read_token_env`, `password_env`, …). Write the
key without `_env` as a secret reference to the same variable: `read_token_env = "X"` becomes
`read_token = { env = "X" }`. `username_env` is the exception: `username` is not a secret,
so write the name itself, `username = "svc-cdc"`.

### `registry.oidc: no token: …` or `schema registry token renewal failed`

The identity provider refused or could not be reached. The message names the token endpoint and
carries the provider's OAuth error code (`invalid_client`: wrong `client_id` or secret, or a
provider that wants `client_auth = "post"`; `invalid_scope`: the scope is not granted to the
client). At startup it fails the start; in
flight it is logged at `warn` while the current token is still valid, and a registry request
fails once it has expired.

### `no AWS region` or `Failed to load AWS credentials` (Kafka, `aws_msk_iam`)

The AWS SDK found no region or no credential at the first broker connection. Set
`sink.security.sasl.region`, `AWS_REGION` or a region in the AWS profile; for credentials, check the role the process runs as: the EKS service account's
web identity, the ECS task role or the instance profile. The next connection asks again.

### `password authentication failed` or `lacks the REPLICATION attribute` (PostgreSQL)

A refused login, a role without `REPLICATION`, and a missing publication or slot are
classified by SQLSTATE and stop the pipeline instead of retrying; the message names the fix.
Correct the credential, `ALTER ROLE … WITH REPLICATION`, or create the publication or slot,
then start again.

### `unrecognised configuration key(s): ...`

A typo, or a key under the wrong table; the message names the full path. Unknown keys are
refused because a misspelled `table_include_lst` would leave the include list empty and
capture **every table in the database**. A key with a wrong value fails with its path first:
`source.origin: unknown variant …`.

### `postgres at '<host>' refused TLS (the server replied 'N')`

The connector is configured with `transport.mode = "tls"` and the server has
`ssl = off`. The connection fails rather than silently downgrading to plaintext.

Enable TLS on the server, or state the trade-off explicitly:

```toml
[source.postgres.transport]
mode = "plaintext"   # credentials and change data in the clear
```

### `replication slot "<slot>" is active for PID <n>`

An out-of-band `pg_replication_slot_advance` or `pg_drop_replication_slot` was run
against a slot a live pipeline holds. Under the default
`wal_transport = "streaming_replication"` a walsender holds the slot for the life of
the stream, and PostgreSQL refuses both operations on an active slot.

Stop the pipeline first, run the operation, then start it again. Under `sql_peek` nothing
holds the slot between polls, so a script written for that transport is the usual source.


## 3. Why is the checkpoint not advancing? {#3-checkpoint-is-not-advancing}

**Symptom:** `rustcdc_slo_checkpoint_age_seconds` climbing;
`rustcdc_runtime_health{verdict="stalled"} 1`.

Work down this list, ordered by how often each is the cause.

0. **Which cause?** `rustcdc_runtime_stall_cause` names it directly, and they go to
   different places. Everything below is the `consumer_not_acknowledging` and
   `delivery_failing` path. For `delivery_failing`, read the stall reason first: it quotes the
   destination's last error, and the WARN line `recoverable sink delivery error` names the
   table whose send failed. Do not restart — a restart replays the batch into the same refusal.
1. **Is anything happening upstream?** `verdict="idle"` means no changes to capture, and is
   not a fault. Confirm with a write to a captured table.
2. **Is the sink accepting?** Check `rustcdc_sink_send_ops_total` for movement and
   `rustcdc_runtime_batch_delivery_latency_seconds` for a p99 blowout. A sink that has
   stopped acknowledging stalls the pipeline by design — the checkpoint must not
   advance past undelivered data.
3. **Is the source connection degraded?** `rustcdc_source_consecutive_poll_errors > 0`.
4. **Is the breaker open?** `rustcdc_runtime_recoverable_breaker_open_consecutive > 0`
   → §7.

```bash
# What position is actually stored?
rustcdc inspect-checkpoint --config-file /etc/rustcdc/config.toml
```

If the checkpoint is advancing but downstream is behind, the pipeline is fine and the
consumer is the problem — check lag on the sink side, not here.

### `refusing checkpoint write ... the stream position moved backwards`

The connector offered a resume position **behind** the one already stored while the
committed-event count kept rising: progress reported at a position before data the sink has
already committed. The write is refused and the pipeline halts.

Three causes, in order of likelihood:

1. **The source was repointed or rebuilt.** A different server, a restored backup, or
   a `pg_resetwal`. The stored position describes a log that no longer exists. Clear
   the checkpoint directory and re-snapshot — see §9.
2. **A failover on MySQL/MariaDB without GTID.** Binlog file+position is server-local
   and a promoted replica's coordinates are routinely lower. Enable
   `gtid_mode_enabled`: with a GTID set the coordinates are not compared at all,
   because the GTID is what resumes the stream.
3. **A connector defect.** If neither of the above applies, the message names both
   positions — report it with that pair.

On PostgreSQL only a zero LSN trips the guard: LSNs go backwards routinely under concurrent
writers, because pgoutput emits in *commit* order while each change keeps its own WAL position.


## 4. Replication slot growth (PostgreSQL)

**Symptom:** `rustcdc_replication_slot_lag_bytes` growing steadily.

This failure takes the **source database** down: an unconsumed slot pins WAL, the disk fills,
and PostgreSQL stops accepting writes.

```sql
SELECT slot_name, active, restart_lsn,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained
FROM pg_replication_slots;
```

- **`active = false` and the pipeline is running** → it is not connected. Go to §2.
- **`active = true` and `retained` still growing** → the pipeline is connected but not
  confirming. Go to §3; the cause is almost always a stalled sink.
- **The pipeline is decommissioned** → drop the slot. Nothing else releases the WAL:

  ```sql
  SELECT pg_drop_replication_slot('cdc_slot');
  ```

  Dropping the slot **discards every change since the last confirmed position**. If the
  pipeline will return, it will need a fresh snapshot.

Set `max_slot_wal_keep_size` on the server so PostgreSQL invalidates a runaway slot rather
than exhausting the volume. An invalidated slot needs a re-snapshot; a full WAL volume stops
the database.

**`rustcdc_replication_slot_wal_status{status="unreserved"}` is 1** → the slot is past
`max_slot_wal_keep_size` and is lost at the next checkpoint. Unblock the pipeline now
(§3, §6), or raise `max_slot_wal_keep_size` to buy time.

### Slot invalidated

**Symptom:** stall cause `source_position_lost`; `/readyz` answers
`stalled:source_position_lost`, `/livez` stays 200; the log has one ERROR naming the slot
and the server's `invalidation_reason` (PostgreSQL 17+: `wal_removed`, `idle_timeout`).

PostgreSQL removed the WAL between the last confirmed position and the invalidation. The
process parks instead of exiting, because a restart replays into the same refusal. It never
re-snapshots on its own.

1. Drop and recreate the slot: `SELECT pg_drop_replication_slot('cdc_slot');` then
   `SELECT pg_create_logical_replication_slot('cdc_slot', 'pgoutput');`
2. Stop the process (SIGTERM), clear the state directory, and start with a snapshot of the
   captured tables.
3. **A re-snapshot does not replay rows deleted during the gap.** A mirror keeps them until
   it is reconciled against the source — truncate and reload it, or diff by key.


## 5. Why are events being quarantined? {#5-events-are-being-quarantined}

**Symptom:** `rustcdc_dlq_events_total` increasing;
`RUSTCDCEventsQuarantined` firing.

**Every one of these is an event that was not delivered and whose checkpoint advanced
anyway.** It is recorded data loss. Treat it as a data incident, not a warning.

```bash
# What was dropped and why?
tail -n 50 /var/lib/rustcdc/dlq.jsonl | jq -r '[.ts_ms, .stage, .table, .source_offset, .error] | @tsv'

# Which stages and causes dominate?
jq -r '[.stage, .error] | @tsv' /var/lib/rustcdc/dlq.jsonl | sort | uniq -c | sort -rn
```

With the `kafka` target the record headers answer the same questions: the record key is the source table, and
`__rustcdc.dlq.source.table`, `__rustcdc.dlq.source.offset`, `__rustcdc.dlq.stage`,
`__rustcdc.dlq.sink` and `__rustcdc.dlq.exception.message` carry the rest:

```bash
kafka-console-consumer --bootstrap-server kafka:9092 --topic cdc.dlq \
  --from-beginning --property print.headers=true --property print.key=true
```

Common causes and their fixes:

| Error contains | Cause | Fix |
|---|---|---|
| `max_event_bytes` | Encoded payload over the limit | Raise `runtime.max_event_bytes` to just under the broker's `max.message.bytes`, or exclude the offending column with a transform |
| `codec` / `schema` | Registry rejected the schema | Reconcile the subject's compatibility mode; check the registry is reachable |
| `"stage": "transform"` | A rule failed on the row, under `transform_error_policy = "dead_letter"` | Fix the rule named in the error; the record holds no row, so re-read it from the source (below) |

**Replaying after the fix.** A sink-stage record holds the event as the sink was sent it,
which is what `replay` consumes; replay delivers it as recorded, without running the
transforms again:

```bash
jq -c 'select(.stage == "sink") | .event' /var/lib/rustcdc/dlq.jsonl > /tmp/replay.jsonl
rustcdc replay /tmp/replay.jsonl --config-file /etc/rustcdc/config.toml --sink kafka
```

A transform-stage record holds no row, because the row before the transforms is the row
before masking. After fixing the rule, backfill the table with `rustcdc snapshot
<schema.table>`, or re-read the rows by the offsets in the records.

**Iceberg dead-letter rows are not this.** `rustcdc_iceberg_dead_letter_rows_total{reason}` and
`CDCIcebergDeadLetterRows` count rows the Iceberg sink could not type and wrote to its
[dead-letter table](@/docs/iceberg.md#the-dead-letter-table) with the event intact. Nothing is
lost; fix what `reason` names (the source, the table or the JSON Schema) and re-write the rows
from `event_json`.

Replay delivers to the configured sink and does **not** move the checkpoint. Under
`at_least_once` a replayed event that had partially succeeded may duplicate; that is
within contract. Truncate the DLQ only after you have confirmed the replay landed.


## 6. What to do when the sink is failing {#6-sink-is-failing}

**Symptom:** batch delivery errors in the log; the pipeline retries and may terminate.

Recoverable sink failures are retried under `[runtime]`'s backoff and circuit-breaker
policy — the *same* policy the source uses. A terminal exit means either the breaker
escalated (§7) or the failure was classified non-recoverable.

Non-recoverable means the same attempt will fail identically: an oversized event, a
config error. Those go to the DLQ if `[dlq]` is configured (§5) and halt the pipeline if
it is not.

A stalled sink does not cost the PostgreSQL replication connection: while the pipeline waits
on the sink, a heartbeat sends the walsender the durably checkpointed position every 6 s. A
`wal_sender_timeout` below 10 s can still end the connection during a long stall.

```bash
# Is it the sink or the network?
rustcdc dry-run --config-file /etc/rustcdc/config.toml --event-count 10
```

`dry-run` pushes synthetic events through the real sink. If it succeeds, the sink is
reachable and the problem is data-shaped, not connectivity.

With several routed sinks, a flush that fails on more than one takes the most severe
classification among them: one terminal failure makes the flush terminal.


## 7. Why does the circuit breaker keep opening? {#7-circuit-breaker-keeps-opening}

**Symptom:** `rustcdc_runtime_recoverable_breaker_open_consecutive` rising, and
`rustcdc_source_consecutive_poll_errors` above zero. The health verdict does **not**
change for this — it has no `degraded` state, and a pipeline whose poll loop is still
turning and still committing reads as `healthy` while the breaker cycles underneath.
These two counters are the signal.

The breaker turns an endless retry loop into a loud failure. Repeated opening means the
dependency is unhealthy; the fix is upstream, not in these settings.

Widen the policy only when the dependency is *known* to be slow-but-recovering (a
failover in progress, say):

```toml
[runtime]
recoverable_error_breaker_consecutive_threshold = 30     # was 10
recoverable_error_breaker_cooldown_ms           = 60000  # was 30000
recoverable_error_breaker_max_open_cycles       = 10     # was 3
```

Widening it while the dependency is actually down just delays the page.


## 8. Why are there duplicate events downstream? {#8-duplicate-events-downstream}

Expected under `at_least_once` — that is the contract. Consumers must be idempotent.

**Not** expected under `effectively_once`. The batch's records and its checkpoint commit
in one Kafka transaction, so a crash discards both or keeps both; there is no window that
replays a committed batch. See [delivery contracts](@/docs/concepts.md#3-delivery-contracts).
If you are seeing duplicates under that contract, check first:

1. Is the consumer reading `read_committed`? A `read_uncommitted` consumer sees records
   from aborted transactions. This is the most common cause.
2. Is the duplicate actually a *retry* of an aborted batch? Compare the producer epoch in
   the record headers; an aborted attempt and its replay are distinct transactions and only
   the second is committed.

For either contract, a duplicate burst that is **not** explained by a restart is
different. Check:

1. Did two instances run concurrently? Look for lease-conflict errors around the burst
   (§2). This is the signature of a rolling update without `strategy: Recreate`.
2. Did the checkpoint move backwards? Compare `inspect-checkpoint` against the last
   known position from your logs.


## 9. How do I recover from lost state or a lost source? {#9-disaster-recovery}

### Lost state directory, source intact

The pipeline resumes from the *live head* if there is no checkpoint, which **silently
skips everything since the last durable position**. That is almost never what you want.

Deliberate choice, in order of preference:

1. **Restore the state directory from backup.** Fastest and loses nothing after the
   backup point. Take state backups.
2. **Re-snapshot.** Correct and complete; costs a full table read and duplicates
   everything the sink already has. Consumers must be idempotent.
   ```bash
   # Remove state, then start with snapshot_tables configured.
   rustcdc run --config-file /etc/rustcdc/config.toml --snapshot-table public.orders
   ```
3. **Accept the gap.** Only with an explicit, written decision about which window of
   changes is being abandoned.

### Corrupt checkpoint

```
Checkpoint error: … integrity check …
```

The checksum caught a damaged file. Do not edit it. Restore from backup, or re-snapshot as above.

### Lost source (database rebuilt / failed over)

A logical replication slot does **not** survive a rebuild, and on most managed platforms
does not survive a failover either. After either, the old checkpoint refers to a position
that no longer exists.

1. Stop the pipeline.
2. Recreate the publication and slot on the new primary.
3. Clear the state directory — the old LSN is meaningless against a new timeline.
4. Start with a snapshot.


## 10. How do I upgrade and roll back? {#10-upgrade-and-rollback}

### Upgrade

1. Read the release notes for state-format changes.
2. Update the image tag.
3. `kubectl rollout restart deployment/rustcdc`.

**What CI checks.** `tests/state_compatibility.rs` holds frozen state
artefacts — a real checkpoint file with its `content_checksum`, snapshot state in the shape
a previous release wrote, every version of the Kafka state-topic record, the `local_fs`
owner lease, and the processed-signal ledger — and asserts this build reads all of them
with the right *values*, not merely that they parse. A release that could not resume an
existing pipeline fails the build rather than the deploy.

That covers the forward direction only. It cannot cover rollback, because the old binary is
not present to test against; see below.

With `strategy: Recreate` (**required** — see
[operations.md §11](@/docs/operations.md#11-kubernetes-deployment)) the old pod stops before
the new one starts. Capture pauses for `terminationGracePeriodSeconds` plus startup;
the source retains the changes.

Confirm success: `rustcdc_slo_checkpoint_age_seconds` returns to baseline and
`rustcdc_runtime_health{verdict="healthy"}` is `1`.

### Rollback

Roll the image tag back and restart. Safe **as long as the state format did not
change** — checkpoints are forward-compatible within a format version, not backward.

A new build reading old state fills absent fields with documented defaults, and CI proves
it does. An *old* build reading new state sees fields it was never taught and either ignores
them, losing what they recorded, or refuses the file. For example, an old build that cannot
see snapshot state's `stopped` field restarts a deliberately stopped backfill from row zero.

If the release notes flagged a state-format change, rolling back requires the state as
it was *before* the upgrade:

1. Stop the pipeline.
2. Restore the state directory from the pre-upgrade backup.
3. Deploy the old image.

**Take a state backup immediately before any upgrade whose notes mention state.** There
is no downgrade path for state written by a newer format, and no tool that reconstructs
it.

### Config change

`validate-config` parses and validates without starting — use it in CI:

```bash
rustcdc validate-config --config-file cdc.toml --print-json
```

It resolves environment variables and prints the redacted result, so it also confirms
your secret references actually resolve in the target environment.


## 11. Credential rotation

### Source password

The password is a reference to a variable or file, so rotation is a restart, not a config
change:

1. Update the secret.
2. Restart the pod. Capture pauses for the restart and resumes from the checkpoint.

### Admin tokens

Static tokens (`admin.read_token` / `write_token`) are read at load, so a rotated
variable or file takes effect on restart. For
rotation without downtime use a signed token manifest
(`admin.token_manifest_file`), which is reloaded in place and supports overlapping
validity and revocation.

### Audit signing key

Rotating `admin.audit_signing_key` invalidates signatures on audit trails **already
exported** — verify and archive before rotating. A malformed new key fails the start
rather than producing unsigned exports.

### Masking HMAC key

Rotating a `mask_hash` key changes every pseudonym it produces, so values emitted before the
rotation do not join to values emitted after it. Treat it as a
data-model change, not a credential rotation.
