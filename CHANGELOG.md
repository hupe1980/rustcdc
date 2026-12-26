# Changelog

All notable changes to this project are documented here.

The project is pre-1.0. Minor version bumps may contain breaking changes; each one lists
what breaks and what to do about it.

## 0.30.0

A release about the destination holding what the source holds: after a run, a restart, a replay, a
snapshot or a changed key. Delivery to Kafka now costs one round trip per batch, and
23 settings are gone.

### Before you upgrade

1. Check your profile with `rustcdc validate-config -c cdc.toml`. Removed settings are errors, and so
   is an unknown `RUSTCDC_` variable.
2. Follow the step for your source:
   - **MySQL and MariaDB**: take a new snapshot of tables with a composite key whose columns are not
     in table order, and of tables with a `BINARY` key.
   - **SQL Server**: grant `SELECT` on the change tables, `cdc.<capture instance>_CT`.
     `rustcdc doctor pipeline` reports a missing grant as `sqlserver_rows_denied`. Start from a fresh
     checkpoint.
   - **PostgreSQL**: a publication column list must include the primary key before a snapshot.
   - **Snowflake source**: start from a fresh checkpoint.
3. Follow the step for your sink:
   - **Iceberg**: set a new `writer_id`. **Snowflake**: set a new `channel`. The stored position has
     another format.
   - **Kafka**: `replay` and `dry-run` write as `<name>-replay-<id>` and `<name>-dry-run-<id>`. Under
     `effectively_once`, allow those prefixes in the ACLs for transactional ids.
4. Replace the signed token manifest with `read_token` and `write_token`. The write token no longer
   reads.
5. Install the shipped alert rules again.

### Breaking changes: configuration

- **Delivery**: a batch is transformed and sent in order, then flushed once. The settings that split it
  are gone: `runtime.sink_flush_interval_events`, `runtime.sink_delivery_queue_capacity`,
  `runtime.prepare_parallelism`, `sink.linger_ms` and `sink.max_pipelined_sends` for Kafka,
  `sink.batch_max_delay_ms` for HTTP and Snowflake, and `sink.flush_interval_ms` for Zerobus.
  `runtime.max_buffer_size` is the size of a batch. WebAssembly transforms run `instance_pool_size`
  events at once.
- **Kafka** `batch_size` is 1,000,000 bytes by default, below the broker's default limit of 1,048,588,
  and `compression` is `lz4`. Set `compression = "none"` for a consumer that cannot read LZ4.
- **Admin API**: one rate limit, `admin.rate_limit_rps` and `admin.rate_limit_burst`, replaces one per
  endpoint. `client_ca_file` alone turns on mutual TLS. The signal file is gone; use `POST /signals`,
  the Kafka signal topic or the signal table.
- **SQL Server** `prereq_pool_size` is gone; it limited one connection.
- **MySQL and MariaDB** `server_flavor` is gone; `type` says which one it is.
- **Transforms**: `flatten` and `unwrap` stop when a field would overwrite a column that has another
  value; set `prefix`. Two tables that a `${schema}_${table}` pattern would merge are refused.
- **Commands** read `./cdc.toml` when no file is given and log to standard error. `init` keeps its state
  in `./state`. `migrate-state` takes `--config-file`, `--target-dir` and `--overwrite`; the parity mode
  and its metrics are gone. `replay --sink` is gone: replay writes to the configured sink, or prints
  with `--stdout`.

### Breaking changes: events

- **SQL Server** offsets are `{lsn}:{command}:{seqval}:{operation}`, the order in which the changes were
  made. A window without a change sends no heartbeat.
- **MySQL and MariaDB**: spatial and `VECTOR` values are hexadecimal text, and MariaDB `UUID` and `INET`
  values their usual text. A `BINARY` value keeps its padding.
- **Debezium format**: a PostgreSQL `oid` is a number, and vector types are refused.
- **DDL events** keep the case of names as written.
- **Snowflake source** keys of a snapshot are `NUMBER` or text.

### Breaking changes: the pipeline stops instead of guessing

- MariaDB: a captured `TIME(n)`, `DATETIME(n)` or `TIMESTAMP(n)` column in the format of MariaDB 5.3. Set
  `mysql56_temporal_format = ON` and rebuild the table.
- A changed key whose old or new row lacks a column value, because the source did not send it, is
  refused by sinks that keep one row per key.
- MySQL: an unknown binlog event or a partial row image.
- Iceberg: a table that was rolled back behind the checkpoint.
- `mask` rules on text that is not the JSON their path expects.
- `replay` refuses offsets that cannot be compared.

### Breaking changes: metrics and alerts

- Removed: `rustcdc_data_duplicates_total`, `rustcdc_data_duplicate_rate`,
  `rustcdc_data_reorders_total`, `rustcdc_data_reorder_rate` and the alert
  `RUSTCDCDataCorrectnessDegradation`. They reported interleaved PostgreSQL transactions as reordered
  and paid for a second fingerprint of every row. `rustcdc_runtime_events_deduplicated_total` counts
  what was suppressed.
- Removed: `rustcdc_sink_dlq_total`, `rustcdc_sink_resume_boundary_mismatches_total` with its alert,
  `rustcdc_runtime_state_kafka_bootstrap_seeded_total`, the reconciliation metrics and alerts, and 36
  admin metrics that repeated `/status` or counted configuration.
- `/status` has no `auth` section, `notification_log` is `notification_channels`, and
  `snapshot_requests.accepted_total` is gone. `/notifications/cloudevents` is `/notifications/stream`.

### Breaking changes: library

- **Sinks**: `Event::row_writes()` replaces `row_write()`. It yields one or two writes, because a changed
  key is a delete and an insert, and fails when a row is incomplete. `RowWrite::Replace.row` is a `Cow`.
  `SinkAdapter::reshapes_events` is new; `flush_tick_interval` is gone.
- **Sources**: `StreamHandle::confirms_at_once` and `offset_with_snapshot_progress` are new. A handle that
  runs an incremental snapshot implements the second, or a pause is not durable while the source is idle.
  `TransactionMetadata` carries a `log_order`, and `SqlServerCaptureStatus::Observed` has `rows_readable`.
- **Snapshots**: `SnapshotValidator`, `SnapshotProgress`, `SnapshotCheckpointHelper`,
  `SnapshotProgressTracker` and their types are gone.
- **DDL**: `parse_ddl_statement` and `parse_ddl_statements` replace the extractor per engine.
- **Codecs**: `codec::split_key_change` returns `Result<Option<_>>`. `cached_subject_count`,
  `invalidate_subject`, `ConfluentAvroDecoder::with_reader_schema` and `send_json_bytes` are gone.
- **Runtime**: `RuntimeControl` answers a request, a pause, a resume or a stop once the checkpoint holds
  it. `CommitBarrier` and `BarrierState` are gone. `SnowflakeOffset::new` takes the end and the
  length of its window. `SqlServerSourceConfig` loses `prereq_pool_size`.

### Editor schema

- Removed: `AdminConfig.metrics_rate_limit_burst`, `AdminConfig.metrics_rate_limit_rps`,
  `AdminConfig.readyz_rate_limit_burst`, `AdminConfig.readyz_rate_limit_rps`,
  `AdminConfig.signal_ingress_file`, `AdminConfig.status_rate_limit_burst`,
  `AdminConfig.status_rate_limit_rps`, `AdminConfig.token_manifest_file`,
  `AdminConfig.token_manifest_max_staleness_ms`, `AdminConfig.token_manifest_refresh_ms`,
  `AdminConfig.token_manifest_trusted_public_keys_hex`,
  `AdminConfig.token_manifest_trusted_public_keys_hex[]`, `AdminTlsConfig.require_client_cert`,
  `FanChildConfig[type=http].batch_max_delay_ms`, `FanChildConfig[type=kafka].linger_ms`,
  `FanChildConfig[type=kafka].max_pipelined_sends`,
  `FanChildConfig[type=snowflake].batch_max_delay_ms`,
  `FanChildConfig[type=zerobus].flush_interval_ms`, `HttpSinkConfig.batch_max_delay_ms`,
  `KafkaSinkConfig.linger_ms`, `KafkaSinkConfig.max_pipelined_sends`,
  `MariaDbSourceConfig.server_flavor`, `MysqlSourceConfig.server_flavor`,
  `NamedSinkConfig[type=http].batch_max_delay_ms`, `NamedSinkConfig[type=kafka].linger_ms`,
  `NamedSinkConfig[type=kafka].max_pipelined_sends`,
  `NamedSinkConfig[type=snowflake].batch_max_delay_ms`,
  `NamedSinkConfig[type=zerobus].flush_interval_ms`,
  `RuntimeTuningConfig.correctness_dedup_window_size`, `RuntimeTuningConfig.prepare_parallelism`,
  `RuntimeTuningConfig.sink_delivery_queue_capacity`,
  `RuntimeTuningConfig.sink_flush_interval_events`, `ServerFlavor`,
  `SinkConfig[type=http].batch_max_delay_ms`, `SinkConfig[type=kafka].linger_ms`,
  `SinkConfig[type=kafka].max_pipelined_sends`, `SinkConfig[type=snowflake].batch_max_delay_ms`,
  `SinkConfig[type=zerobus].flush_interval_ms`, `SourceConfig.mariadb.server_flavor`,
  `SourceConfig.mssql.prereq_pool_size`, `SourceConfig.mysql.server_flavor`,
  `SourceConfig.sqlserver.prereq_pool_size`, `SourceConfig[type=mariadb].server_flavor`,
  `SourceConfig[type=mysql].server_flavor` and `SourceConfig[type=sqlserver].prereq_pool_size`.
- Another type for the same valid files: `KafkaCompression`.

### Performance

- **Kafka**: a batch costs one round trip, and its bytes are compressed. Median of four alternating runs
  against 0.29.0, 200,000 rows of 1.2 KB from PostgreSQL to one partition, both with default settings:

  | Broker | Contract | 0.29.0 | 0.30.0 | |
  |---|---|---:|---:|---:|
  | 3 ms away | `at_least_once` | 9,435 rows/s | 49,981 | 5.3× |
  | 3 ms away | `effectively_once` | 7,170 | 24,135 | 3.4× |
  | Same machine | `at_least_once` | 39,658 | 44,197 | 1.1× |
  | Same machine | `effectively_once` | 11,720 | 37,870 | 3.2× |

  The broker stores a fifth of the bytes. [Conditions](site/content/docs/performance.md#results)
- **MySQL**: a lone change arrives after 8 to 17 ms instead of 55 ms (median), because a read returns as
  soon as the server has nothing more.
- **PostgreSQL and MySQL**: everything that has arrived is read as one batch, up to 4 MiB.

### Fixed: the destination differed from the source

- **Every source**
  - An update that changes the primary key left the old row in place, in every sink that keeps one row
    per key.
  - An incremental snapshot could overwrite a newer row, deliver two changes in the wrong order, and
    ignored a schema change while it ran.
- **PostgreSQL**: snapshots read the columns and rows the publication sends, and no longer the rows of
  inheritance children. An empty composite value and a large value in a key are kept. A value that could
  not be read again is absent instead of older. `wal_transport = "sql_peek"` no longer repeats changes.
- **MySQL and MariaDB**: the order of composite key columns, the digits of decimals inside JSON,
  negative `TIME`, zero dates, dates after 2038, invisible columns and `FLOAT` keys. A `TIME` in the old
  format lost its sign and hours above 255.
- **SQL Server**: changes of one transaction arrived in an order that could end in another table, and
  floats lost digits.
- **Snowflake source**: a restart inside a window read it with other bounds.
- **Fan-out**: when one destination rejected every row of a batch, the rows another one still held were
  lost at a crash.
- **Kafka sink on Redpanda**: Redpanda 26.2.6 can acknowledge a batch and not write it, after an earlier
  request failed. Those rows were lost. The batch is now repeated, for dead letters and notifications too.
- **Transforms**: numbers inside documents were rounded to a double, a hash turned `NULL` into a value,
  and a mask path did not reach into JSON text.

### Fixed: restart and recovery

- An Iceberg or Snowflake sink skips exactly the rows it has. It used to count, which lost or repeated
  rows when the replay differed.
- State in Kafka: a restart, and a takeover by another instance, lose nothing.
- A Kafka topic whose `max.message.bytes` is far below `batch_size` no longer stops the pipeline. The
  batch is split until it fits, inside a transaction too.
- A Kafka transaction that the broker asks to abort is repeated. It used to stop the pipeline.
- `execute_snapshot`, `pause_snapshot`, `resume_snapshot` and `stop_snapshot` survive a crash and a
  reconnect from the moment they are reported as done. Pausing a snapshot on an idle PostgreSQL no longer
  stops the pipeline.
- A dead-letter topic that refuses a row for its size receives the record without the row, as SQS does. It
  used to stop the pipeline at every start. SQS accepts records that hold U+FFFE or U+FFFF.
- A MySQL server rebuilt under the same `server_id` is another server. Its positions are no longer compared
  with those a sink stored.
- SQL Server changes captured before an upgrade added `__$command_id` no longer stop the stream.
- `wal_transport = "sql_peek"` passes a stretch of the log without captured changes at once. It used to
  wait 30 seconds per window.
- A `Retry-After` of any size from an HTTP receiver is handled.
- A fan-out retries when one destination is down and another one rejects the row.
- A short outage of the state store no longer ends the pipeline. Redis reconnects, and a failed start
  releases its lease.
- A stop interrupts the wait before a retry. An abort that failed is tried again.
- JSON Lines files and the dead-letter file continue with a whole line after a crash.
- The Zerobus sink reopens a dropped stream.
- A FIFO dead-letter queue in SQS dropped records that share a source offset, such as snapshot rows.
  Rows up to the queue's own limit are kept, no longer 256 KiB at most. Grant
  `sqs:GetQueueAttributes`.
- A dead MySQL connection is noticed.

### Fixed: what the operator is told

- A signal from Kafka is settled by its outcome, and `stop_snapshot` ends `STOPPED`.
- `/readyz` answers 503 until the source is connected.
- A row that Kafka refuses even alone is named with its table and offset.
- `/signals` answers 401 before it reads the body, and 503 with `Retry-After` when it is busy.
- An unreachable dead-letter target fails before the source is touched. The dead letters of a fan-out
  hold no row.

### Evidence

The gate, the doctests and `cargo deny` pass. The container suites ran on this branch for PostgreSQL,
MySQL, MariaDB, SQL Server, Redis, Apache Kafka and Redpanda. Snowflake was tested against a fake only.
Each of these fails without its fix:

- **Changed keys and order**: `a_key_change_removes_the_old_row` and, on SQL Server,
  `an_update_that_shifts_keys_ends_in_the_table`.
- **Snapshots**: `a_chunk_never_follows_a_change_it_could_not_see`,
  `a_snapshot_reads_what_the_publication_publishes` and
  `a_reselect_never_attaches_a_value_older_than_the_event`.
- **Restart**: `a_pipeline_with_kafka_state_resumes_after_a_stop_and_after_a_kill`.
- **Control**: `a_control_operation_is_answered_once_the_checkpoint_holds_it`.
- **Old formats**: `mariadb_old_temporal_columns_are_read_or_refused` and
  `changes_from_before_the_command_id_are_read_and_resumed`, on real servers.
- **Kafka**: `a_topic_with_a_small_message_limit_receives_the_batch_in_parts`, under both contracts, and
  `an_acknowledgement_at_an_earlier_offset_is_not_a_delivery`.
- **Batches**: `one_read_of_a_backlog_stops_at_the_message_and_the_byte_limit`.

## 0.29.0

A release about lost and doubtful data: every path between the source and the destination was
audited. `rustcdc test` is new: it checks where a row goes and what is masked, without a secret
or a connection.

### Before you upgrade

1. Finish or stop a blocking snapshot. Its checkpoint is not readable by this version.
2. Check your profile with `rustcdc validate-config -c cdc.toml`.
3. Follow the step for your source:
   - **PostgreSQL**: keep the checkpoint and the slot. A checkpoint past the end of the server's
     WAL, or older than a slot that had to be created, is now refused. Then
     [take a new snapshot](https://hupe1980.github.io/rustcdc/docs/embedded-operations/#when-the-checkpoint-and-the-slot-no-longer-fit).
     A slot that somebody else re-created is still not detected.
   - **MySQL and MariaDB**: delete `handoff_overlap_drain_budget_ms`, and grant `LOCK TABLES` if
     you take snapshots. On MariaDB, set `log_bin_compress = OFF`.
   - **SQL Server**: start from a fresh checkpoint.
   - **Snowflake source**: start from a fresh checkpoint.
4. Clear the deduplication store, or accept repeated events across one replay window: the
   fingerprints contain the schema now, and the ids of snapshot rows change once.
5. Install the shipped alert rules again.

### Breaking changes: configuration and routing

- **Table patterns** in `when.tables`, `filter.include_tables`, mask rules and the outbox match
  like `[[pipeline.routes]]`: case-insensitive globs on `schema.table`, where a name without a
  schema matches in every schema. A pattern that never matched before can match now.
  `rustcdc test` shows where a row goes.
- **Masks** that would destroy a key are refused. Use `hmac_sha256`, which keeps equal keys equal.
  `unwrap` must keep the key columns. `truncate` now also shortens numbers, objects and arrays, as
  their JSON text; it used to pass them in clear.
- **A configuration error halts** the pipeline under every `transform_error_policy`, because it
  fails for every row of the table.
- **Fail at load** instead of at the first event: `transactional` inside a fan-out, and invalid
  dead-letter, Snowflake and Zerobus settings.
- **Kafka SCRAM** is `scram_sha_256` or `scram_sha_512` only.
- **`RUSTCDC_` variables** for text settings are taken exactly as written.
- **Commands**: `validate-config --print-json` writes its verdict to standard error. Profiles from
  `init` read `POSTGRES_PASSWORD`.

### Breaking changes: events

- **Key-changing updates** reach a keyed sink as a delete of the old key and an insert of the new
  one in every format, not only in Debezium's.
- **CloudEvents**: `id` ends in the operation when the event belongs to a transaction, and `source`
  is percent-encoded.
- **Key-only `before` images** hold the identity columns alone. Columns the source did not send
  were `null` and are now absent.
- **Snapshot rows** carry a digest in `source.offset` instead of the key's value. Do not parse it.
- **DDL events**: a renamed table is a `RENAME_TABLE` event. A statement that names several tables
  is one event per table.
- **SQL Server**: changes with one commit LSN are one transaction, so `tx_id`, `event_index`,
  `total_events` and the offsets of schema events change. Computed columns are no longer captured,
  because they always arrived as `null`; drop them downstream. A snapshot refuses a key made of
  computed or CLR columns.
- **Snowflake source**: an event's offset is `{from}-{to}:{index}/{count}`.

### Breaking changes: the pipeline stops instead of guessing

- **PostgreSQL**: `SchemaMismatch` when the publication stops sending a captured table or an
  operation, or gains a row filter. Restore it and snapshot what was missed, or restart to accept
  it.
- **MySQL and MariaDB**: a two-phase XA transaction on a captured table, text in a character set
  the connector cannot decode, MariaDB with `log_bin_compress = ON`, and `gtid_mode_enabled` with a
  checkpoint that holds no GTID set.
- **HTTP sink**: any 3xx and every 4xx except 413, 422 and 429 halts. Redirects are not followed.
  413 and 422 isolate the event that was refused, and 429 is retried after `Retry-After`.
- **Snowflake sink**: a row the service rejects. Correct the table and set a new `channel`.
- **Iceberg sink** refuses decimals above 15 digits that arrive as JSON numbers, because their
  digits are already gone. Replayed files carry their own writer name.

### Breaking changes: admin API and alerts

- `signal_id` and `correlation_id` take up to 256 bytes without control characters, and a signal
  body up to 1 MiB. The checkpoint-age gauge is absent until the first checkpoint.
- The alerts `ShutdownCompletionErrors` and `RateLimiterContentionHigh` are removed, and `AuthAbuse`
  is `RUSTCDCAdminRateLimited`. The conditions for checkpoint age, latency, restart recovery,
  reconciliation, orphaned files, duplicates and a control plane that is down changed.

### Breaking changes: library

- **Sources**: a custom `Source` reports `source_type` for its checkpoint. Its snapshot handle
  returns `stream_start`, without which a pipeline that stops before the first change starts at the
  then-current position. `StreamHandle::requeue_events` is removed: cancelling a poll drops what was
  read ahead and reads it again.
- **Sinks**: a sink wrapper forwards `begin_batch` and `end_batch`. Code that retries a batch itself
  calls them. `HttpSinkConfig.verify_tls` is removed; it could only be `true`.
- **Stores**: a store whose save can still be revoked returns `true` from `awaits_external_commit`;
  report the commit with `confirm_external_commit`. The file-mode options of `FileCheckpoint` and
  `SchemaValidator` are removed.
- **Checkpoints**: `MysqlOffset.binlog_pos` is a `u64`. `validate_checkpoint_progress` accepts a
  later stream position at an unchanged event count, for the sources whose positions it can compare.
- **Snapshots**: `IncrementalSnapshotBackend::describe_table` returns
  `Result<Option<SnapshotTable>>`: `None` for no such table, `Err` for a failed query.
  `IncrementalSnapshotTableState` gains `reference` and `offset_key`.
- **WebAssembly**: `memory_limit_mb` is replaced by `max_memory_bytes` and `max_event_bytes`.
  `WasmTransform::new` is synchronous, `transform` and `shutdown` take `&self`, and `with_module` is
  removed.
- **Metrics**: `OTelMetricsCollector` loses `record_events_filtered`, `record_checkpoint_offset`,
  `record_buffer_size` and `record_snapshot_progress`, which the runtime never called.
- **Tests**: the `deterministic_replay` harness and the fixture runner and `ConformanceSuite` of
  `testkit` are removed. They could not find a defect in a connector. Use `testkit::verify_source`
  and `AdapterConformanceSuite`.

### Editor schema

- Removed: `MysqlSourceConfig.handoff_overlap_drain_budget_ms`,
  `MariaDbSourceConfig.handoff_overlap_drain_budget_ms`,
  `SourceConfig.mysql.handoff_overlap_drain_budget_ms`,
  `SourceConfig.mariadb.handoff_overlap_drain_budget_ms`,
  `SourceConfig[type=mysql].handoff_overlap_drain_budget_ms`,
  `SourceConfig[type=mariadb].handoff_overlap_drain_budget_ms`,
  `SinkConfig[type=http].verify_tls`, `NamedSinkConfig[type=http].verify_tls` and
  `FanChildConfig[type=http].verify_tls`.
- Another type for the same valid files: `KafkaSaslMechanism`, `PostgresStateConfig.url`,
  `RedisStateConfig.url`, `IcebergSinkConfig.json_schemas.*`,
  `SinkConfig[type=iceberg].json_schemas.*`, `NamedSinkConfig[type=iceberg].json_schemas.*`,
  `FanChildConfig[type=iceberg].json_schemas.*` and `IcebergRestCatalogConfig.properties.*`.

### Added

- `rustcdc test <FILE> -c cdc.toml` runs example events through the configured transforms and
  routes and compares what each destination would receive. Exit codes tell a mismatch, an unusable
  file and an unsupported configuration apart. It reads no secret, opens no connection and never
  prints a row's value. See
  [Testing transforms](https://hupe1980.github.io/rustcdc/docs/transforms/#5-testing-transforms).
- PostgreSQL accepts a role that is a member of `rds_replication` in place of the `REPLICATION`
  attribute.
- A custom source that only streams implements four methods, and `testkit::verify_source` checks it
  through the interruptions a pipeline meets. See
  [Writing a source](https://hupe1980.github.io/rustcdc/docs/source-sdk/).
- `ca_cert_file` on the HTTP sink trusts a receiver behind a private CA.
- `max_event_bytes` limits what one event may hand to a WebAssembly module, apart from the module's
  memory.
- `rustcdc doctor` reports MariaDB `log_bin_compress = ON` as `binlog_events_compressed`.
- Startup reports `when` and `filter` patterns that never matched, beside mask rules.

### Fixed: changes that were lost

- **Every source**
  - The position from which streaming starts is saved before the first event. Rows written after an
    idle first run, or after a snapshot of empty tables, were skipped by the next start.
  - A batch whose transform, validation or poll failed, or whose poll was cancelled, is delivered by
    a later poll. An unacknowledged batch is delivered again after `stop` and `start` of the same
    runtime.
  - A reconnect during a snapshot resumes it, a reconnect after one continues the stream, and
    polling after the retry budget ran out connects again instead of returning nothing.
  - A crash between two parts of a snapshot chunk loses neither.
  - A stream whose tables are quiet, or whose changes are all filtered out, makes its position
    durable at most every 30 seconds. Before, a purged binlog or CDC cleanup made the next start
    fail, and a PostgreSQL slot kept its WAL.
  - Two tables of the same name in different schemas no longer share a deduplication fingerprint.
  - A schema-history file is read after its lease is taken, not before.
- **Kafka and Iceberg**
  - With `effectively_once`, the source is told that a change is safe only after the Kafka
    transaction that holds its checkpoint has committed.
  - An Iceberg append is one compare-and-swap that carries its position. A retried commit no longer
    renumbers what it resumes.
- **PostgreSQL**
  - Incremental snapshots: a change that arrived while a chunk was read is delivered before the next
    chunk, so an old row no longer follows a newer one. Keys of several columns, keys from
    `USING INDEX`, updates that change the key and a `TRUNCATE` during a chunk are matched correctly.
    A failed catalog query no longer drops the table, and a table's row filter survives a restart.
  - Blocking snapshots hand over at the slot's position, read before the snapshot, so a transaction
    committing at that moment is in one of the two.
  - With `WalTransport::SqlPeek`, the slot is moved while idle only to a position read before the
    peek.
- **MySQL and MariaDB**
  - After a failover with `gtid_mode_enabled`, the stream asked the new server to start at the old
    server's binlog file, which was refused or skipped transactions. The request now carries the GTID
    set alone.
  - A transaction that ends in a `COMMIT` or `ROLLBACK` statement, or in one-phase XA, was not
    recognised as ended, so changes to non-transactional tables did not arrive.
  - A row committed while a snapshot opened could be in neither the snapshot nor the stream. The
    handoff's deduplication could drop a real change; it is gone.
  - Resuming a blocking snapshot no longer fails when the number of rows changed.
  - A stream resumes past the tagged GTIDs of MySQL 8.4. A transaction above 4 GiB no longer wraps
    the binlog position.
- **SQL Server**
  - Resuming a blocking snapshot read only the first rows of a table and skipped its end.
  - The retention check covers every capture instance, not only the oldest, and schema events are no
    longer cut off by `max_events_per_poll`.
- **Snowflake source**: a restart resumes at a window's bound and an interrupted snapshot resumes
  from its checkpoint.

### Fixed: values and verdicts

- A masked key no longer appears in a snapshot event's source offset.
- A column the source did not send stays marked as such when a rule copies or renames it.
- A batch made of whole transactions ends at a transaction boundary.
- `ConsumerNotAcknowledging` counts from the later of the last commit and the last delivery, so a
  quiet source is not reported.
- A WebAssembly guest that trapped is not used again.
- With `auto_register = false`, the Protobuf encoder no longer tries to register its schemas.
- `validate-config` applies every producer check the Kafka client makes, without a broker.
- PostgreSQL: slot lag and state are sampled on a busy stream too. A row above 512 MB no longer
  stops the stream; the limit is the server's own 1 GB. Transaction ids are compared across their
  wraparound. A server that does not prove itself at the end of a SCRAM login is refused.
- MySQL and MariaDB: text is decoded by its column's character set, and snapshot pages compare keys
  as their own type, so text, binary and date keys are read completely.
- SQL Server: an unchanged `(max)` value is reported as unavailable instead of `null`, commit times
  are UTC, and a column whose name contains a dot keeps its value.
- MySQL and SQL Server DDL is recognised however the statement is spelled.
- The Snowflake source honours `poll_interval_ms`.

### Dependencies and performance

- `wasmtime` 51.0.2 fixes three published advisories. `krafka` is 0.41,
  `rustlineage` 0.3 and `tokio-postgres` 0.7.19.
- A WebAssembly transform call takes 7 to 17 % less time than in 0.28.0 (`cdc_perf`, best of four
  alternating runs on one machine).

## 0.28.0

Check your profile with `rustcdc validate-config -c cdc.toml`, then run
`rustcdc doctor pipeline -c cdc.toml --json` against the target services.

### Breaking changes and upgrade steps

- **PostgreSQL and Redis checkpoints** verify ownership on each mutation. Stop old
  writers and [plan a fresh snapshot or replay](https://hupe1980.github.io/rustcdc/docs/operations/#remote-checkpoint-recovery).
  Initialize new namespaces with `init-state`. Old blobs and mirrors cannot be imported.
  PostgreSQL requires verified TLS. Redis requires a durable single primary and
  `EVAL_RO` for inspection.
- **Configuration** requires driver settings and filters inside the selected source
  table. Remove inner `type` and `source.kind`, and set `require_primary` once.
  Use `[[pipeline.transforms]]`, `[pipeline.transform_runtime]` and per-sink codecs
  instead of root transforms and `[format]`. Give each named sink a unique nonblank
  name and its own route binding.
- **Capture** enforces `source.require_primary`. MySQL and MariaDB require full row
  images and metadata, a direct global `REPLICATION SLAVE` grant and readable binlog
  coordinates. Set `gtid_mode_enabled = false` for MariaDB and verify its own file
  and position before resuming.
- **PostgreSQL** rejects incompatible or busy slots, including ordinary slots when
  `failover_slot = true`. Preserve slot progress before migrating. Remove
  `[incremental_snapshot]` for blocking snapshots, including `--snapshot-table`.
  Reconcile skipped bootstraps and review keys and in-flight snapshots for covering
  primary keys. Event keys and cursors exclude `INCLUDE` columns.
- **PostgreSQL API** changes `PostgresPrerequisites::slot` to
  `Option<PostgresSlotStatus>`. Pass a table slice to `prerequisites_with_timeout`
  or `&[]` to skip table checks. Replace `postgres_slot_visible` with
  `postgres_slot_compatible` in automation.
- **SQL Server** needs SELECT on CDC metadata, captured tables and change functions.
  Remove `cdc_schema` and `capture_truncate_events` from profiles and Rust initializers.
  Review any leftover `cdc.rustcdc_truncate_events` manually.
- **Kafka** targets 256 KiB per partition with zero linger. Set `batch_size = 16384`
  to keep the smaller memory target. The maximum is 32 MiB. A permanent broker
  rejection after enqueue halts the batch even with dead lettering enabled.
- **JSONL** requires a regular file. Final symlinks and special files are rejected.
  Reopen after an interrupted flush. Rotation avoids archive name collisions.
- **Benchmarking** replaces raw TOML overrides with
  [numeric settings](https://hupe1980.github.io/rustcdc/docs/performance/#trying-a-setting).

### Diagnostics and performance

- `doctor pipeline` checks source prerequisites, PostgreSQL publication coverage,
  snapshot keys, failover readiness, offsets and sink destinations. Kafka checks send
  rendered names to the broker with auto-creation disabled. Review every `sink.topic`
  finding by `route_index`. Missing permissions data leaves write access unknown.
- `doctor state` inspects PostgreSQL and Redis checkpoints without taking ownership.
- Starter profiles link to a versioned editor schema. Use `init --offline` for a local
  copy or `config-schema` for stdout. Starter generation escapes TOML and refuses symlinks.
- Kafka uses Krafka 0.40.0 and collects ordered acknowledgements without rescanning
  the window. Cancelled flushes retain the first failure.
- `scripts/sustained-load.sh` checks PostgreSQL-to-Kafka throughput, replay and broker
  pauses. Stage timings retain fractional microseconds. Benchmark cards include
  partition counts and numeric overrides.

## 0.27.0

A schema registry that takes OAuth bearer tokens gets them from the identity provider itself,
on Confluent and Apicurio, with Confluent Cloud's routing headers. Every secret in the
configuration is a reference: the keys that named an environment variable are gone, and the
rule now follows the field's type rather than a list. krafka is 0.37.0 and schemreg 0.12.0;
Kafka and the registry share one OIDC client, and Glue takes `auto_register = false`.

### Added: registry credentials that renew

`[registries.<name>.oidc]` (or `[sink.codec.registry.oidc]`) takes a token endpoint, a client id
and a client secret, and the server performs the OAuth 2 `client_credentials` exchange. The
first token is obtained at startup, so a refused client fails the start with the token endpoint
and the provider's OAuth error code, never the secret or the response body. After that a token
is requested when the registry is next consulted near the current one's expiry: Protobuf and
JSON Schema subjects resolve at the first event, which can arrive long after a pasted token
expired. `logical_cluster` and `identity_pool` are sent as Confluent Cloud's routing headers.
`ca_cert_file` trusts a private CA for the registry and the token endpoint.

- A renewal that fails while the current token is valid is logged at `warn` with its cause, and
  the current token keeps being used. Once it has expired, an identity provider that times out,
  cannot be reached or answers 408, 429 or 5xx is retried as transient; a refusal halts as an
  authentication failure.
- The registry URL and the token endpoint must be `https://` on every host; redirects are not
  followed.
- The Iceberg REST catalog's exchange shares the request form and response reading with the
  rest of the server instead of parsing token responses itself.
- Library: `SchemaRegistryAuth::Renewing(RegistryTokenSource)` takes a callback returning a
  `RegistryToken` and keeps serving the current token through a callback that fails or stalls
  until that token expires; the callback's `ErrorKind` decides whether a failure after expiry is
  retried. `with_ca_certificate_pem` adds a root on both registry configs.
- A preflight against a registry that refuses the credential says so, instead of "not
  reachable".

- *Evidence*: `tests/registry_oidc.rs` runs an HTTPS identity provider issuing 2-second tokens
  and a registry that refuses expired ones, through `config::load` and `codec::build`.
  `a_confluent_registry_renews_the_token_for_the_first_event` (both routing headers) and
  `an_apicurio_registry_renews_the_token_for_the_first_event` fail when the startup token is
  served after expiry; `a_refused_registry_credential_fails_startup_without_the_secret` fails
  without the startup exchange; `a_library_client_renews_across_five_lifetimes` (32 concurrent
  requests every 250 ms, no refusal, at most two token requests per lifetime) fails with 1 ms
  lifetimes. `a_token_endpoint_that_never_answers_fails_startup_after_its_timeout` fails
  without the exchange's timeout; `a_library_token_callback_that_never_returns_fails_as_transient`
  pins the callback's bound. `a_refused_renewal_serves_the_current_token_until_it_expires` and
  `a_stalled_renewal_serves_the_current_token_until_it_expires` failed against schemreg 0.10,
  which dropped a token with time left on the first failed renewal.
  `token_errors_keep_the_callbacks_classification` (planted: every failure permanent) and
  `an_unreachable_identity_provider_is_transient_and_a_refusal_is_not` (planted: every exchange
  failure an auth failure).

### Added: Glue without write permission

`auto_register = false` on the `glue_avro` codec looks both schemas up and never writes, so a role
with `glue:GetSchemaByDefinition` alone works; a schema with no matching version fails the start
naming it. It was refused at load before, because the Glue client could not look up without
registering. Library: `GlueAvroConfig::with_auto_register(false)`.

- *Evidence*: `without_auto_register_the_schemas_are_looked_up_and_never_written` (planted: the
  setting ignored, so the encoder registers); `glue_accepts_auto_register_false`.

### Changed: every secret is a reference

A plain string in any secret-typed field is refused at load, naming the key: the loader compares
the file with the parsed configuration and refuses a string wherever the parsed field is a
`SecretString`. The previous per-field list missed ten of the twenty such fields: the Kafka
SASL password, token and OIDC client secret, the Snowflake private key, passphrase and token, the
Zerobus client secret and the state-backend password among them. A state-backend URL without a
password and a non-secret Iceberg catalog property may still be literal. A secret under
`[state.backend]` is named as written, once, not as the two stores it is copied into.

- *Evidence*: `every_secret_field_refuses_a_literal_and_loads_from_a_file` (fourteen fields,
  Snowflake, Zerobus and the Redis state password among them, each refused as a literal and
  loaded from `{ file }`), `a_state_url_without_a_password_may_be_literal`; both fail with the
  rule off. `validate_config_prints_no_secret_set_from_a_file` runs `validate-config
  --print-json` with nine secrets from files and fails when both redaction layers are off.

### Changed: admin tokens and audit keys are secret references

`admin.read_token`, `write_token`, `audit_signing_key` and `audit_ip_salt` take
`{ env = "VAR" }` or `{ file = "path" }`, so a mounted Kubernetes secret works for them. A token
that resolves empty fails the load. A signing key that is not 64 hex characters, or a salt that
is not 32, fails the load instead of starting with unsigned exports or a random salt. The
configured tokens' ids in the audit trail are `read-config` and `write-config`, and `/status`
and the `rustcdc_admin_auth_*` metrics label their source `config`. `rustcdc init` writes the
variable names the docs use, `RUSTCDC_ADMIN_READ_TOKEN` and `RUSTCDC_ADMIN_WRITE_TOKEN`.

- *Evidence*: `an_empty_admin_token_is_refused`, `an_undecodable_audit_signing_key_fails_the_load`,
  `an_audit_salt_that_is_not_16_bytes_fails_the_load`, `a_removed_env_name_key_names_its_replacement`,
  each planted; `redacts_a_real_app_config` now carries the admin secrets and a registry client
  secret and a state-backend URL with a password. Redaction keeps no list of paths any more:
  every secret is caught by its type, its name or the URL rule, and the list it replaced named
  fields that no longer exist (planted: URL userinfo left in place).

### Changed: the admin client takes no token on the command line

`rustcdc status` and `rustcdc snapshot` read the read and write tokens from
`RUSTCDC_ADMIN_READ_TOKEN` and `RUSTCDC_ADMIN_WRITE_TOKEN`, the variables the server's generated
config reads, so on the server's host they need no flag. `--admin-read-token-file` and
`--admin-write-token-file` take a mounted secret and win over the variable. A blank or
unreadable token fails the command naming its source, before any request. `--admin-read-token`
and `--admin-write-token`, which put the token in `ps` and shell history, are removed with their
`-env` forms.

- *Evidence*: `tests/admin_client.rs` runs the binary against a mock admin API:
  `status_presents_the_read_token_from_the_environment`,
  `snapshot_prefers_the_token_file_over_the_environment`, `a_token_on_the_command_line_is_refused`
  (all four old flags, no request sent), `a_blank_token_file_fails_before_any_request`.

### Fixed: the registry's Basic password printed in `Debug`

`SchemaRegistryAuth::Basic` held its password as a `String`, so a debug print of a registry
config showed it. It is a `SecretString`.

- *Evidence*: `basic_auth_debug_redacts_the_password` (failed before the change).

### Changed: krafka 0.37.0, schemreg 0.12.0

Kafka `zstd` decompression runs on `zrip` instead of `ruzstd`. schemreg's token provider carries
the new registry credentials and keeps serving a valid token through a failed renewal; krafka's
does the same for Kafka.

- **One OIDC client.** The registry's token exchange is krafka's, the one Kafka OAUTHBEARER
  uses; the server's own HTTP exchange is gone. It is `https://` only, never follows a redirect,
  bounds the response, and reports a refusal by its OAuth error code alone.
- **`client_auth`.** `[oidc]` and `[sink.security.sasl.oidc]` take `client_auth = "basic"`
  (default, HTTP Basic, which every provider must accept) or `"post"` (the secret in the form).
- **Reserved form parameters are refused at load.** `form_parameters` cannot set `grant_type`,
  `client_id`, `client_secret`, `client_assertion`, `client_assertion_type`, `assertion` or
  `scope`; the error names the key and the setting to use instead. The loader asks krafka's
  client which keys it sets, so the two cannot disagree.
- **Token lifetime.** Kafka and registry tokens read `expires_in` as a number or a string of
  digits, else the token's JWT `exp`, else five minutes, as the Iceberg catalog already did.
- **Data-contract rules are refused.** A registry schema carrying Confluent data-contract rules
  (field encryption, migration, domain rules) stops the encoder naming the rules, since rustcdc
  cannot apply them. Each subject's registered version is read once to check.
- **The Kafka signal consumer** joins its group with KIP-848 on Kafka 4.0+ and the classic
  protocol before (krafka's new `GroupProtocol::Auto`).
- schemreg 0.12 moves to jsonschema 0.66 while rustlineage 0.2 stays on 0.64, so the server
  builds both; `deny.toml` allows the five duplicated crates and names the cause.
- **MSK IAM uses krafka's credential chain**, which every connection shares. It adds SSO and
  `credential_process`, renews a minute before expiry and every five minutes when undated, and
  resolves the region from the AWS configuration when `region` is unset.

- *Evidence*: `client_auth_post_sends_the_secret_in_the_form` and the Confluent test, which
  asserts Basic, against a mock identity provider (planted: `client_auth` ignored);
  `a_reserved_oidc_form_parameter_is_refused`, now with `assertion` and an ordinary key that
  loads (planted: the krafka query answering "not reserved"); `a_schema_with_data_contract_rules_is_refused`
  against a mock registry serving an `ENCRYPT` rule (planted: the encoders set to ignore rules).

### Breaking

- Registry `username_env`, `password_env`, `token_env` and admin `read_token_env`,
  `write_token_env`, `audit_signing_key_env`, `audit_ip_salt_env` are removed; the load fails
  naming the replacement.
- A literal in any secret-typed field fails the load, including the Kafka SASL, Snowflake,
  Zerobus and state-backend credentials that 0.26 accepted.
- An `[oidc]` token endpoint must be `https://`, on loopback too.
- Kafka OAUTHBEARER sends the client secret with HTTP Basic by default, as the registry does; a
  provider that accepts it only in the form needs `client_auth = "post"`.
- A reserved key in `form_parameters` fails the load.
- A registry schema with data-contract rules fails the encoder; `auto_register = true` also needs
  read access to the subject.
- An audit signing key or salt that does not decode fails the load; the salt must be exactly
  32 hex characters (0.26 took the first 32 of a longer value).
- Audit records name the configured admin tokens `read-config` / `write-config`, not
  `read-env` / `write-env`; `/status` and the `rustcdc_admin_auth_*` metrics label the token
  source `config`, not `env`.
- `rustcdc status` / `snapshot`: `--admin-read-token`, `--admin-write-token` and their `-env`
  forms are removed.
- Library: `SchemaRegistryAuth::Basic.password` is a `SecretString`; `SchemaRegistryAuth` gains
  `Renewing`; `SchemaRegistryConfig` and `ApicurioRegistryConfig` gain `ca_certificates_pem`.
- Library: the re-exported `SchemaRegError` (schemreg 0.12) has `Token(TokenError)` in place of
  `TokenUnavailable` and `TokenTimeout`; match `Token(e)` and ask `e.is_timeout()` /
  `e.is_retryable()`. A direct implementor of schemreg's `DynGlueSchemaRegistryClient` adds
  `lookup_schema`. `PayloadEncoder` and `PayloadDecoder` are no longer re-exported (schemreg
  0.12 removed them).

### Migrating

| 0.26 | 0.27 |
|---|---|
| `username_env = "SR_KEY"` | `username = "the key"` |
| `password_env = "SR_SECRET"` | `password = { env = "SR_SECRET" }` |
| `token_env = "SR_TOKEN"` | `token = { env = "SR_TOKEN" }`, or `[oidc]` to have it renewed |
| `read_token_env = "X"` | `read_token = { env = "X" }` |
| `write_token_env = "X"` | `write_token = { env = "X" }` |
| `audit_signing_key_env = "X"` | `audit_signing_key = { env = "X" }` |
| `audit_ip_salt_env = "X"` | `audit_ip_salt = { env = "X" }`, exactly 32 hex characters |
| `password = "literal"` anywhere | `password = { env = "VAR" }` or `{ file = "path" }` |
| `rustcdc status --admin-read-token-env X` | `RUSTCDC_ADMIN_READ_TOKEN="$X" rustcdc status`, or `--admin-read-token-file` |
| `rustcdc snapshot … --admin-write-token T` | export `RUSTCDC_ADMIN_WRITE_TOKEN`, or `--admin-write-token-file` |
| a provider that refuses HTTP Basic | `client_auth = "post"` in its `oidc` table |

An audit-trail consumer that matched `read-env` / `write-env` matches `read-config` /
`write-config`. A library caller building `SchemaRegistryAuth::Basic` wraps the password in
`SecretString::new`.

## 0.26.0

The Iceberg sink writes one typed table per captured table, types outbox events by a JSON
Schema, and sends every row it cannot type to a dead-letter table. Snapshot and stream write
each value the same way on every source, independent of session settings. PostgreSQL keeps its
replication connection through a stalled sink, stops on errors an operator must fix instead of
retrying them, and gains `origin = "none"`. A configuration error names its key, a secret can
be a mounted file, and MSK IAM renews its credentials. No crate contains `unsafe`; wasmtime is
51 with core modules only; the repository has a security policy.

### Changed: the Iceberg sink writes typed tables

The event-log table's default mode stored no row data. `layout = "table_per_source"`, now the
default, writes each captured table to its own table, named by `table` (default
`${schema}_${table}`, sanitised to `[A-Za-z0-9_]`) and created on first use.

- Columns are mapped from the source's declared type per dialect; a type with no Iceberg
  equivalent is a `string` holding the source's text. The Iceberg guide's mapping table is
  held to the code by a test.
- Each row carries `_cdc_op`, `_cdc_ts`, `_cdc_source_ts`, `_cdc_source_offset`,
  `_cdc_source_table` and `_cdc_key_only`. Primary-key columns are required and are the
  identifier fields.
- A new source column is added as optional before the row that carries it. Nothing is retyped,
  renamed or dropped. A schema-change event moves the resume position and writes no row.
- `layout = "event_log"` keeps the single log table, named by the literal `table`, and always
  stores `event_json`.
- Every table a flush writes is committed with the writer's marker and replay is filtered per
  table, so a crash between two tables' commits neither repeats nor loses either.

- *Evidence*: `postgres_types_land_typed`, `mysql_and_sqlserver_types_land_typed`,
  `the_type_table_in_the_docs_is_the_mapping` (planted: a docs row changed),
  `a_new_source_column_is_added_as_optional`, `a_crash_between_two_tables_commits_delivers_the_rest`,
  `the_event_log_always_holds_the_event`, `a_schema_change_is_not_a_row_and_is_not_dead_lettered`
  (both failed before the change).

### Added: outbox events typed by JSON Schema

`[sink.json_schemas]` maps an event type (the table name after the outbox transform) to a JSON
Schema, usually `{ file = "order_placed.json" }`. Properties become columns: `integer`,
`number`, `boolean`, `string`, `date-time` / `date` / `time`, `format: "decimal"` with
`multipleOf` as the scale, `contentEncoding: "base64"`; `required` makes a column required.
Validation keywords are accepted, not enforced. `$ref` and other unsupported keywords are
refused at load, naming key and property; nothing is fetched. An event with neither a row shape
nor a schema creates no table.

- *Evidence*: `outbox_payload_is_typed_by_its_json_schema`,
  `a_json_schema_with_an_unsupported_keyword_is_refused`,
  `an_event_type_without_a_schema_creates_no_table`; the container test
  `outbox_events_land_once_across_a_crash` (PostgreSQL outbox → server → REST catalog, killed
  between commit and checkpoint, each order once and typed; planted: a resume filter that admits
  everything).

### Added: the Iceberg dead-letter table

A row that cannot be written typed goes to `dead_letter_table` (default `dead_letters`) with a
reason from a closed set — `no_shape`, `no_row`, `unavailable_columns`, `value_mismatch`,
`missing_required`, `unknown_field`, `column_conflict` — a detail naming the column, the source
table, operation, position, and the event after transforms. A value is written only if it
converts exactly; a withheld column (unchanged TOAST) is dead-lettered, not written as null.
`rustcdc_iceberg_dead_letter_rows_total{reason}` counts them; `CDCIcebergDeadLetterRows` fires
on any.

- *Evidence*: `a_bad_value_is_dead_lettered_and_counted`,
  `a_withheld_column_is_dead_lettered_not_written_null`,
  `a_retyped_column_is_dead_lettered_column_conflict`,
  `a_key_only_row_without_a_required_column_is_dead_lettered`,
  `the_reasons_in_the_docs_are_the_closed_set`,
  `iceberg_dead_letter_rows_reach_the_prometheus_output_by_reason`.

### Fixed: PostgreSQL value text followed the session's settings

`DateStyle`, `TimeZone` and `bytea_output` changed how dates, timestamps and `bytea` were
written. Every connection, replication and SQL, pins `DateStyle`, `IntervalStyle`, `TimeZone`,
`bytea_output` and `extra_float_digits`.

- *Evidence*: `the_startup_packet_pins_the_session_value_formats`; the
  `postgres_value_representation_integration` container suite.

### Fixed: MySQL and MariaDB values read differently from snapshot and binlog

- `TIMESTAMP` is an instant written with `Z` (the snapshot session is pinned to UTC);
  `DATETIME` has no zone.
- `TIME` is a duration of up to 838 hours, not wrapped at 24.
- `BIT(n)` is its unsigned value.
- JSON is the compact form from both paths.
- The incremental snapshot renders rows by the stream's typed rule.

- *Evidence*: `a_binlog_timestamp_reads_as_the_snapshot_does`, `a_time_beyond_a_day_keeps_its_hours`,
  `a_bit_column_is_its_unsigned_value_whatever_its_bytes`, `json_text_reads_as_the_binlogs_compact_form`,
  `without_column_metadata_a_datetime_is_written_as_one`; the `mysql_type_fidelity_integration`
  container suite.

### Fixed: a SQL Server snapshot dropped its null columns

`FOR JSON` omits null columns unless told otherwise, and an absent column means "not captured".
Both queries include nulls.

- *Evidence*: `a_snapshot_row_keeps_its_null_columns`; the `sqlserver_snapshot_integration`
  container suite.

### Fixed: a stalled sink cost the PostgreSQL replication connection

Only a poll sent the Standby Status Update, so a sink that held the pipeline longer than
`wal_sender_timeout` got the connection closed and everything since the last confirmed position
replayed. A heartbeat sends the update while nobody reads, reporting only the durably
checkpointed position. It runs every 6 s, so a `wal_sender_timeout` below 10 s can still end
the connection during a long stall.

- *Evidence*: `a_stalled_sink_keeps_the_replication_connection` (container: a batch held 30 s at
  `wal_sender_timeout = 10s`; failed before the fix; planted: the heartbeat never started),
  `a_shared_stream_sends_feedback_while_nobody_reads_it`.

### Fixed: a PostgreSQL error an operator must fix was retried forever

No PostgreSQL path produced the documented `AuthFailed` or `SlotNotFound`. Server errors are
classified by SQLSTATE on every connection and on a running stream: `28…` `AuthFailed`, `42704`
(dropped slot or publication) `SlotNotFound`, `53…` `QuotaExceeded`, a broken connection or
shutdown `NetworkTransient`. At startup a missing publication is `SlotNotFound` and a role
without `REPLICATION` is `AuthFailed`, each naming the fix. Anything else is retried.

- *Evidence*: `a_refused_password_is_an_auth_failure_not_a_retry` (container; planted: the
  connect error left unclassified), `an_error_on_a_running_stream_is_classified_by_its_sqlstate`,
  `a_server_error_is_classified_by_its_sqlstate`.

### Added: `origin = "none"` for PostgreSQL

`[source] origin = "none"` leaves out rows a logical-replication subscriber applied, so a
bidirectional setup does not echo changes back. Both WAL transports pass it to the slot.
Requires PostgreSQL 16; refused at startup on an earlier server, naming its version.

- *Evidence*: `origin_none_leaves_out_rows_a_replication_peer_applied` (container, both
  transports; planted: the option dropped from the SQL transport),
  `the_peek_sends_the_same_plugin_options_as_start_replication`,
  `origin_none_is_refused_before_postgres_16`.

### Changed: a configuration error names its key

serde reported every error inside the `type`-tagged `[source]` table at `source`. Every
deserialization error leads with the key's path: `source.origin: unknown variant …`.

- *Evidence*: `postgres_origin_round_trips_and_defaults_to_any` (planted: the path inside
  `[source]` dropped).

### Fixed: MSK IAM credentials never renewed

The Kafka sink read the `AWS_*` key variables once at start, so instance profiles, task roles
and web identity did not work and temporary credentials lapsed. Credentials come from the AWS
SDK's default chain, renewed five minutes before they expire; the region from `sasl.region` or
the SDK's region chain.

- *Evidence*: `msk_credentials_are_renewed_before_they_expire` (planted: a cache that ignores
  expiry), `msk_credentials_carry_the_session_token_and_region`,
  `a_missing_msk_credential_names_the_setting_and_is_asked_again`.

### Added: secrets from files

`{ file = "path" }` is accepted wherever `{ env = "VAR" }` is, relative to the config file and
without its trailing newline, so a Kubernetes or Docker secret mount works directly. An
unreadable file fails the load naming file and field.

- *Evidence*: `file_referenced_secrets_load_relative_to_the_config_file` (planted: the newline
  kept), `rejects_an_unreadable_secret_file`.

### Fixed: every deferred secret was logged as inline plaintext

`SecretString`'s deserializer warned for every secret, including resolved `{ env }` references.
The warning is gone; the loader's check of the raw document is the policy.

- *Evidence*: `deserializing_a_secret_logs_nothing` (planted: the old warning).

### Changed: no `unsafe` anywhere

Every library and binary root carries `#![forbid(unsafe_code)]` and the workspace lint is
`forbid`. Tests take their environment from `.cargo/config.toml` instead of
`std::env::set_var`.

- *Evidence*: `no_workspace_crate_uses_unsafe_and_every_root_forbids_it` (planted: an `unsafe`
  block in a crash worker; `forbid` removed from a crate root).

### Changed: wasmtime 51, core modules only

wasmtime 51.0.1 is built without the component model, GC, threads and stack switching, which a
transform never uses and which carried most of its 2026 advisories. `serde_json` is 1.0.157.

### Added: a security policy

`SECURITY.md` names the private reporting channel, what to include, what is supported and what
is in scope.

### Fixed: a release evicted main's CI caches

`release.yml` wrote its image cache under the tag, where no later run reads it, evicting the
caches pull requests restore. The release reads main's image cache and writes none; release and
nightly Rust caches save on main only. A SQL Server container that crashes during its own
startup is replaced once. The fuzz smoke builds without AddressSanitizer: instrumenting
wasmtime's compiler ran a 16 GB runner out of memory, and every crate here forbids `unsafe`.

- *Evidence*: `every_workflow_writes_caches_on_main_only` (failed on the three writers);
  `the_cache_check_fires_on_a_write_off_main` plants both shapes.

### Added: `cargo xtask notes`

A gate step that checks the maintainers' local design notes against the tree: crate versions,
tested versions, container tags, and no printed test counts. Without the notes, as in CI, it
reports a skip.

- *Evidence*: unit tests per check, each planted against a false claim;
  `a_tag_that_looks_like_an_option_is_searched_for_not_obeyed` (failed before the fix).

### Breaking

- Iceberg: the default layout is `table_per_source`; `schema_mode` and `table_name` are removed
  (rejected as unknown keys). The event-log table is named by `table`, and its `event_json` is
  required.
- Iceberg: `table_per_source` refuses `runtime.row_shape = "id"`; `event_log` refuses a
  templated `table`.
- PostgreSQL, MySQL, MariaDB and SQL Server values change form where the session or capture
  path decided it: dates and timestamps, MySQL `TIME`, `BIT` and JSON, SQL Server snapshot
  nulls.
- MSK IAM reads credentials through the AWS SDK chain, not the three key variables directly.
- PostgreSQL: a refused login, a role without `REPLICATION`, and a missing publication or slot
  are classified errors the runtime does not retry. An embedder matching on
  `Error::SourceError` for them matches `source_kind()` instead.
- `PostgresSourceConfig` gains `origin`; struct literals use `..Default::default()`.
- A configuration deserialization error reads `<key path>: <problem>` instead of
  `failed to deserialize migrated configuration: <problem>`.

### Migrating

- An Iceberg sink that relied on the event log sets `layout = "event_log"` and
  `table = "<the old table_name>"`, drops `schema_mode`, and points at a new table, because
  `event_json` is now required.
- A consumer that parsed a server-local timestamp, an escaped `bytea`, a wrapped MySQL `TIME` or
  a textual `BIT` reads the new forms (each connector's "How values are written").
- MSK deployments using the three `AWS_*` variables or `AWS_REGION` keep working.

## 0.25.0

A MySQL or MariaDB transaction larger than memory is captured with bounded memory, as on
PostgreSQL, and a replayed MySQL transaction keeps its id. The Iceberg sink is exactly once,
flushes more than once without destroying data, renews its catalog token, and writes a table the
way the table says. Each fan-out child can shape its own copy of an event, a failing transform
can be dead-lettered, and outbox events are keyed by their aggregate.

### Changed: a large MySQL or MariaDB transaction is bounded in memory (#35)

The decoder held a binlog transaction's events until its XID, however large. Past
`transaction_buffer_bytes` (256 MiB, `[source.mysql]` and `[source.mariadb]`) they are now
released as they come with `total_events: null`, all but the newest; the events held at the XID
carry the total. A checkpoint inside the transaction resumes before it and records how much was
delivered, as on PostgreSQL.

- Every row event of a transaction carries its start coordinate as `source.offset`: the commit's
  is not known before the XID. An event released early carries its BEGIN's timestamp.
- With GTIDs, an event's `source.offset` ends in its transaction's own GTID, which the
  incremental snapshot's watermark bracket tests; a resume inside the transaction starts from
  the executed set before it.
- *Evidence*: `a_transaction_past_the_buffer_is_released_before_its_xid` (planted: offsets
  rewritten to the commit, early releases dropped).
  `mysql_split_transaction_integration` adds MySQL and MariaDB with a 4 KiB buffer: the first
  batch of a 300-row transaction arrives without a total, and after a stop every row arrives once
  under the first session's `tx_id`. With the configured limit ignored it fails; with a
  per-session id the restart stops at the resume guard.

### Fixed: a replayed MySQL transaction got another `tx_id`

`transaction.tx_id` was a counter of the session, starting at 1 on every connect. A restart gave
a replayed transaction another id, and with it another CloudEvents `id`, dedup-transform key and
Iceberg `fingerprint_hex`, so consumers deduplicating on them received it twice; two transactions in
two sessions could share one. It is now derived from the transaction: its GTID, else the binlog
coordinate of its first event. A checkpoint inside a transaction records it, and a restart that
finds another transaction there stops instead of dropping that transaction's rows.

- *Limit*: without GTIDs the id is server-local; after a failover onto another server's binlog a
  replayed transaction has another id.
- *Evidence*: `the_same_transaction_gets_the_same_id_in_two_sessions`,
  `a_resume_into_another_transaction_fails` (planted: a per-session id, the guard passed `None`).

### Fixed: a MySQL checkpoint named only the last transaction's GTID

With `gtid_mode = ON`, each commit replaced the stream's executed set with that transaction's
single GTID, so the checkpoint claimed the server had sent only that one. A restart asked for
everything before it again, or failed once those transactions were purged. The checkpoint
keeps the executed set.

- *Evidence*: `a_commit_keeps_the_executed_set_and_events_carry_their_gtid` (planted: the
  set replaced at the XID; each event's offset carrying the set instead of its GTID, which
  `mysql_gtid_watermark_integration` also catches against MySQL).

### Changed: the stable fingerprint leaves out `total_events`

Whether an event carries `total_events` depends on the source's buffer, not on the event, so a
replay under another `transaction_buffer_bytes` changed its fingerprint.
`fingerprint_event_stable` and the in-process guard now identify an event in a transaction by its
id and index. Events outside a transaction keep their digest.

- *Evidence*: `a_fingerprint_does_not_depend_on_total_events` (planted).

### Fixed: an Iceberg sink's second flush overwrote its first

Each flush numbered its data files from zero under one prefix per sink, so the second flush
wrote over the file the first snapshot referenced; the commit was then refused ("already
referenced") and the cleanup deleted that path, the committed file. Every flush now has its own
prefix.

- *Evidence*: `a_second_flush_keeps_the_first_flushs_rows` (planted: one prefix per sink). The
  sink's tests run in the gate against an in-process catalog.

### Fixed: the Iceberg sink stopped once its catalog token expired

With `credential`, iceberg-rust exchanges once and keeps the token for the catalog's lifetime.
The sink now renews it when a fifth of its lifetime is left (`expires_in`, else the JWT `exp`),
at `oauth2_server_uri` (default `<uri>/v1/oauth/tokens`) with `oauth2_scope` (default `catalog`).

- *Evidence*: `a_credential_token_is_renewed_before_it_expires` against a catalog issuing
  one-second tokens (planted: never renew); `a_refused_credential_is_reported_without_the_secret`.

### Fixed: S3 Tables, and any cloud warehouse, got a table on the server's disk

The sink created its table at the canonicalised local `table_path`. S3 Tables refuses any
location from the writer, so the sink could not create its table there at all; a REST catalog
placed it under `file://`. The catalog now places it, and `table_path` is gone.

### Changed: the Iceberg sink writes the table the way the table says

- Data files follow the table's `write.parquet.*` and `write.target-file-size-bytes`, and its
  default partition spec, one partition's file closed before the next opens.
  `table_properties` sets properties on a table the sink creates.
- At start and before every commit the sink refuses a table whose schema is not the event log's,
  or that sets `encryption.key-id` (on a format version 2 table iceberg-rust would write
  plaintext), and deletes the files a refused commit wrote. `rustcdc_iceberg_orphaned_data_files_total`
  counts only files it could not delete.
- `event_ts` and `source_ts` are `timestamptz`, so the log can be partitioned by `day(event_ts)`.
- Snapshot expiry skips a table with `gc.enabled = false`, quietly, instead of failing every
  interval.
- *Evidence*: `the_tables_write_properties_reach_the_data_files`,
  `a_partitioned_table_gets_one_file_per_partition`, `a_schema_changed_after_open_is_refused_before_the_commit`,
  `an_encrypted_table_is_refused`, `expiry_leaves_a_table_with_gc_disabled_alone_and_says_nothing`
  (each planted); `a_v3_table_records_row_lineage` pins iceberg-rust's row lineage.

### Changed: Iceberg storage follows the table's location

The sink read and wrote its files through the backend named in `[sink.storage]`, whatever the
catalog put the table on; an S3-compatible endpoint could be set only in the process
environment, and `type = "adls"` failed to start at all. The backend is now chosen by the scheme of
the table's location (`s3://`, `gs://`, `abfss://`, `file://`), and
`[sink.catalog.rest.properties]` passes catalog and file IO properties through (`s3.endpoint`,
`s3.path-style-access`, `header.*`, …). A credential among them must be `{ env = "VAR" }`; a
property that a field already sets is refused. `warehouse` is optional, for a catalog with a
default.

- *Evidence*: the new `integration_iceberg` suite runs the sink against rustberg, a REST catalog
  with authentication on, and RustFS, an S3-compatible store: create, append across runs, a
  day-partitioned table, a refused table and a refused key, read back with a table scan (planted:
  properties ignored, the schema check removed). CI runs it.
  `iceberg_catalog_properties_take_an_endpoint_and_refuse_a_literal_secret` and
  `every_credential_file_io_property_must_be_deferred` (each planted) pin the loader rule against
  every credential key iceberg defines.

### Added: exactly once into Iceberg

Each commit's snapshot summary carries `rustcdc.writer`, `rustcdc.position` (the batch's last
event as "the `n`th after durable checkpoint `K`", the position the Snowflake sink already used)
and `rustcdc.commit`. On start the sink walks back to its writer's newest snapshot and skips the
replayed events it covers, so a crash between the commit and the checkpoint write leaves each row
once, and `delivery_contract = "effectively_once"` accepts an Iceberg sink. `writer_id` defaults
to the source's slot or `server_id` plus the sink's path, so other writers' snapshots are passed
over; a second sink committing under the same id is refused rather than left to skip the
other's rows. A marker naming a newer checkpoint than the one resumed from stops delivery.

- *Limit*: the replay must reproduce the events after the checkpoint, and a writer's newest
  snapshot expired by other writers before a restart makes that resume at least once.

- *Evidence*: `a_restart_after_an_unrecorded_checkpoint_appends_nothing_twice`,
  `another_writers_marker_is_ignored`, `a_marker_from_a_newer_checkpoint_stops_delivery`,
  `a_writer_id_shared_with_another_sink_is_refused`, `the_writer_id_names_the_slot_and_the_path`
  and `effectively_once_accepts_an_iceberg_sink`, against an in-process catalog (planted: no
  marker written, the filter not armed, the writer not compared, the shared id not detected, the
  slot left out, the loader's mechanism removed).

### Fixed: an Iceberg commit with an unknown outcome deleted its data files

A REST catalog answers 500, 502 and 504 with "the commit state is unknown". The sink treated
that as a refusal and deleted the data files it had written; when the commit had landed, the
table referenced files that no longer existed and every scan of it failed. Only a definite
refusal deletes the files now. Any other failure keeps them and fails the flush as transient,
and before the retried batch is buffered the sink reads the table: a landed commit's rows are
skipped, and a commit that did not land has its files counted as orphaned. Before each retry
attempt the sink also checks whether the previous one landed, so a retryable error after the
catalog applied the commit no longer appends the batch twice.

- *Evidence*: reproduced: the scan failed with `Failed to open file … No such file or
  directory`. `a_commit_whose_outcome_is_unknown_keeps_its_files_and_counts_once` drives a
  catalog that applies the commit and answers 500 (planted: the files deleted; the table not
  re-read), and `a_definite_refusal_deletes_the_files` (planted: the files kept).

### Added: each fan-out child shapes its own copy

`[[sink.sinks.transforms]]` give a `type = "fan_out"` child a transform chain of its own, run
after `[[pipeline.transforms]]` on that child's copy: Iceberg keeps the change log as captured
while Kafka gets the domain events an outbox carries, under one checkpoint. A filter in a child's
chain drops the event for that child only. Every child's chain runs before any child is sent the
event, so a chain that fails leaves it in no sink. Startup preflight and lineage follow each
child's chain; lineage claims no column lineage through one. The library's
`FanOutSinkAdapter::from_children` takes `FanOutChild::new(sink).with_transform(t)`.

- *Evidence*: `fan_out_children_take_their_own_transform_chain` runs the configuration guide's
  example through `build_router` and the batch loop into two file sinks (planted: the child's
  chain ignored). The library's `a_failing_child_transform_delivers_to_no_child` (planted: one
  child sent before the chains ran). `a_child_preflights_only_the_tables_its_chain_lets_through`
  against a fake broker, `lineage_names_a_child_output_through_its_chain`, and
  `child_chain_unmatched_rules_are_reported_with_the_child` (each planted).

### Fixed: `transform_error_policy = "skip"` could not start

The server handed `skip` to the library runtime, which refuses it without a dead-letter handler,
and told the operator to call `RuntimeOptions::with_dead_letter_handler`. It could not have
worked anyway: `[[pipeline.transforms]]` run in the server's batch loop, which halted on any
failure. The policy is now `halt` or `dead_letter`, applied by that loop to the pipeline's rules
and every child chain. `dead_letter` needs `[dlq]` and writes the row's table, source offset and
error **without the row**: before the transforms is before masking. A DLQ record carries `stage`
(`sink` or `transform`), also as the Kafka header `__rustcdc.dlq.stage`.

A per-row failure of `unwrap`, `flatten`, the after-object check or the envelope validation after
the rules was a configuration error; it is a transform error. The DLQ guide listed that last one
as quarantined, which it was not. The `RUSTCDCEventsSkippedDataLoss` alert watched a counter the
server cannot increase and is removed; `RUSTCDCEventsQuarantined` covers transform failures.

- *Evidence*: reproduced against PostgreSQL 17 with the release binary.
  `dead_letter_quarantines_a_failing_rule_and_continues`,
  `a_failing_child_chain_is_dead_lettered_without_its_row`, `halt_stops_on_a_failing_rule`,
  `dead_letter_requires_a_dlq`, `a_missing_unwrap_field_is_a_transform_error` and
  `a_dead_lettered_transform_failure_is_counted_with_the_sinks` (planted: the policy ignored, the
  row written to the DLQ, the loader rule removed, the old error kind, the count left out of
  `rustcdc_dlq_events_total`).

### Fixed: outbox events had no key

The outbox unwrap put the aggregate id's *value* into `primary_key`, which names key columns, so
a sink looking that column up in the payload found nothing and published every domain event
unkeyed: no per-aggregate ordering. `primary_key` is now `["aggregate_id"]`, and the payload
carries `aggregate_id`, added when the application did not write it. A `text` payload holding a
JSON object is parsed; any other payload is a transform error.

- *Evidence*: `the_aggregate_id_is_the_record_key` asserts the key `JsonEncoder` derives, for an
  empty, a populated and a text payload; it failed before the change.

### Fixed: `rustcdc replay` transformed recorded events again

Replay ran `[[pipeline.transforms]]` over files that already went through them, the DLQ and a
`file_jsonl` sink's output alike: an HMAC'd column was hashed again, a strict rename failed. It
delivers events as recorded. Its help text named a `--replay-output` flag that does not exist.

- *Evidence*: `replay_does_not_transform_again` (planted: the configuration's rules applied).

### Fixed: a sink preflighted topics its transforms never send to

A Kafka sink demanded a topic for every configured table, including one `[[pipeline.transforms]]`
filter out or route elsewhere, and failed startup over a topic nothing writes to. A sink now
preflights the tables its transforms let through, under the names they give; a Debezium-JSON
Kafka child of a fan-out no longer demands schema-event topics its codec never writes.

- *Evidence*: `pipeline_filter_narrows_preflight_tables` against a fake broker (planted: the rules
  skipped), `the_pipelines_rules_narrow_and_rename_the_preflight_tables`.

### Changed: the library negotiates TLS with `aws-lc-rs`

rustls 0.23.48 deprecates its `ring` provider, which has no post-quantum key exchange. The
library's connections, and the MySQL driver's process default, use `aws-lc-rs`, as the server
and the SQL Server driver already did; a build no longer links two providers for rustls.

### Removed: Iceberg flush-lock contention

`flush` takes the sink exclusively, so its lock was never contended; the wait was measured in
microseconds and reported as milliseconds, logging a contention warning on almost every flush.
The lock and `rustcdc_sink_iceberg_flush_lock_contention_{events_total,ms_total,ms_max}` are
removed.

### Breaking

- Iceberg: `table_path`, `parquet_compression` and `parquet_row_group_rows` are removed (the
  loader names them as unknown keys); `event_ts_ms` / `source_ts_ms` (long, ms) are now
  `event_ts` / `source_ts` (timestamptz). The sink refuses a table created by an earlier version.
- Iceberg: `[sink.storage]` is removed; storage follows the table's location, and an endpoint or
  key goes in `[sink.catalog.rest.properties]`.
- `[sink] type = "fan"` is now `type = "fan_out"`, the name its errors and metrics already used.
- `runtime.transform_error_policy = "skip"` is removed; `"dead_letter"` needs `[dlq]`.
- DLQ records gain `stage`; `sink` is the sink the event was bound for.
- Outbox events: `primary_key` is `["aggregate_id"]` and the payload carries `aggregate_id`; a
  payload that is not a JSON object, or text holding one, is a transform error.
- `rustcdc replay` no longer applies the configuration's transforms.
- Alert rule `RUSTCDCEventsSkippedDataLoss` is removed; `RUSTCDCResumeBoundaryMismatch` is new.
- `rustcdc_sink_snowflake_rows_skipped_on_resume_total` and
  `rustcdc_sink_snowflake_resume_boundary_mismatches_total` are now
  `rustcdc_sink_rows_skipped_on_resume_total` and
  `rustcdc_sink_resume_boundary_mismatches_total`, reported by the Snowflake and Iceberg sinks.
- The Iceberg sink reports `effectively_once`, writes `rustcdc.*` snapshot-summary properties,
  and an Iceberg commit with an unknown outcome is a transient error the runtime retries.
- `MysqlSourceConfig` gains `transaction_buffer_bytes`; struct literals use `..Default::default()`.
- MySQL and MariaDB row events: `source.offset` is the transaction's start coordinate, not its
  commit coordinate; `tx_id` values change.
- `fingerprint_event_stable` changes for every event inside a transaction, on every source.
- The library's `tls` feature builds `aws-lc-rs` instead of `ring`, which needs a C compiler and
  CMake on some targets.

### Migrating

- `transform_error_policy = "skip"` becomes `"dead_letter"` with `[dlq] enabled = true`.
- Dashboards and alerts on the two `rustcdc_sink_snowflake_*resume*` metrics use the new names.
- Two pipelines writing one Iceberg table from one SQL Server database each set `writer_id`.
- A consumer of outbox domain events that rejects unknown fields accepts `aggregate_id`.
- A dedup store keyed on the stable fingerprint, the CloudEvents id or the Iceberg `fingerprint_hex`
  column treats in-flight transactions as new once after the upgrade: drain the pipeline first,
  or accept one duplicate delivery of them.
- Consumers that read a MySQL event's `source.offset` as its commit position read the
  checkpoint (`/status`) instead.
- Iceberg: point the sink at a new table (`table_name`); `long` cannot be promoted to
  `timestamptz`, so the old table stays as history. Move `parquet_compression` to
  `table_properties."write.parquet.compression-codec"`.

## 0.24.0

A transaction larger than a batch arrives once and loses nothing across a restart, on PostgreSQL,
MySQL and MariaDB; a PostgreSQL transaction larger than memory is captured with bounded memory.
The server reports its pipelines to OpenLineage backends, with column lineage where it can prove it.
**Upgrade now if you capture MySQL or MariaDB, or write to Snowflake**: 0.23 can lose rows on a
restart in both.

### Fixed: MySQL and MariaDB lost the rest of a transaction split across batches

Batches are cut at `max_buffer_size` (10 000 by default), whatever the transaction. Every event of
a binlog transaction carried the coordinate after its commit, so the checkpoint after its first
batch skipped the rest of it on a restart. Every event but a transaction's last now resumes from
before the transaction (its coordinate, and the GTID set before its GTID).

- *Evidence*: `mysql_split_transaction_integration` commits 300 rows, acknowledges 100, restarts:
  **200 rows never arrived** on 0.23.2, on MySQL and MariaDB; now each arrives once. Planted with
  the fix removed, the same 200 are missing.

### Fixed: a Snowflake sink dropped new rows after a restart

On reopen the sink skipped replayed events until one's `source.offset` matched Snowflake's
committed token, for up to 1 000 000 events. After an ordinary restart that event is never
replayed, so new rows were skipped; and `source.offset` is not unique, so a crash replay could
append committed rows again. The token is now `<checkpoint>:<n>:<digest>`, the `n`th event after
a durable checkpoint: a token naming an older checkpoint skips nothing, the same one skips exactly
`n`, a newer one stops delivery naming both.

- *Limit*: it relies on the replay reproducing the events after the checkpoint. SQL Server replays
  a split transaction whole (duplicates, counted); a non-deterministic transform can make rows
  arrive twice or not at all.
- *Evidence*: against the Snowpipe Streaming fake, an ordinary restart delivered **0 of 2** new
  rows on 0.23.2, and rows sharing an offset were appended twice; `snowflake_contract` now pins
  both, and five plants each fail a test. No live Snowflake account was used.

### Changed: a restart inside a transaction resumes inside it (#49)

A checkpoint inside a transaction records how many of its data events were delivered
(`checkpoint::TransactionResume`). A restart reads the transaction again and drops exactly those,
so a split transaction arrives once, under `effectively_once` too. SQL Server still replays it
whole.

- Schema-change events are not counted: PostgreSQL emits one inside a transaction only when the
  session saw another shape first.
- A wrong xid (PostgreSQL) or a count past the transaction's end stops the stream with a terminal
  error. A changed capture filter replays the transaction whole, with a WARN.
- *Evidence*: a round trip at every cut point delivers each row once. The PostgreSQL crash worker,
  killed after acknowledging 256 of 3 000 rows, is followed by exactly the other 2 744 in all
  three variants; with `resume_within` planted out, 3 000 arrive. Each guard is planted.

### Changed: a large PostgreSQL transaction is bounded in memory (#35, adopting #48)

The decoder held a transaction's events until its COMMIT message, and one larger than memory got
the process OOM-killed on every restart. `transaction_buffer_bytes` (default 256 MiB of estimated
serialized size) now bounds it: past it, events are released as they come with
`total_events: null` (`0` in Avro and Protobuf), and the last one carries the total. Under
`sql_peek`, which reads whole transactions, the stream stops at the limit with an error naming it.
Thanks to @vu2jpr for the measurement and for #48.

- *Evidence*: a 3 000-row transaction against a 16 KiB buffer is delivered under
  `preserve_transactions` and stops cleanly under `sql_peek` (container suite).

### Added: PostgreSQL 19, with no server restart

The full suites run on PostgreSQL 19.0; 15–18 stay tested. On 19 the default
`wal_level = replica` is enough: the server enables logical decoding when the connector creates
its slot, so the guides drop the `wal_level` step and its restart.

- *Evidence*: `postgres_default_wal_level_integration` captures from a stock `postgres:19` on
  both WAL transports, and fails its precondition when `wal_level=logical` is planted.

### Added: what decoding costs the primary, and the slot before it stalls

Each slot sample also reads the slot's `pg_stat_replication_slots` row: what decoding spilled to
the primary's disk or streamed instead, as `rustcdc_replication_slot_{spill,stream}_{transactions,bytes}_total`,
and on PostgreSQL 19 how often it outgrew `logical_decoding_work_mem`
(`rustcdc_replication_slot_memory_exceeded_total`; absent before 19, not zero). `/status` gains
`source.slot` with these and the slot's `wal_status` and headroom, and the console's Health view
shows them, with the fix when the primary spills. No new privilege is needed. PostgreSQL 19's
slot-sync skip columns mean nothing on the primary, so rustcdc does not report them; the guide
names the query to run on the standby.

- Library: `SlotDecodingStats`, `RuntimeAdminSnapshot::replication_slot_decoding`.
- *Evidence*: `postgres_slot_decoding_counters` spills a 20 000-row transaction on PostgreSQL 15
  and 19, and fails when the stats row is not read; a malformed or missing row costs the counters,
  never the `wal_status` sample (`a_malformed_stats_row_leaves_only_its_counter_unread`); the
  unauthenticated `/status` probe now carries a sampled slot.

### Added: an experimental `debezium_json` codec (#38)

`[sink.codec] type = "debezium_json"` (library: `DebeziumJsonCodec`, feature `debezium-json`)
writes Debezium 3.6's PostgreSQL change-event JSON, typed from each row's shape, so consumers
written against Debezium need no change. Outside the 1.0 promise, since it tracks another
project's format. Thanks to @vu2jpr for the proposal.

- Keyless rows and truncates get a null key, a primary-key change becomes delete + tombstone +
  create, schema changes are not sent: the format's rules, stated by the codec
  (`Codec::delivery`).
- Rejected at load: a non-PostgreSQL source, `row_shape = "id"`, WASM transforms, transforms
  other than filter and route, and `decimal_handling_mode` other than `string` or `double`. A value
  it does not reproduce fails the event instead of going out as text.
- *Evidence*: `tests/debezium_json_corpus.rs` matches a corpus recorded from Debezium Server
  3.6.0.Final record for record; each of about 40 mappings, planted wrong, fails it.

### Added: OpenLineage

`[lineage]` with a `job` name reports the pipeline to Marquez, DataHub, OpenMetadata or any
OpenLineage backend: one run per process, with every source table it delivered rows from and every
destination they reached, named by the OpenLineage conventions so the graph joins the jobs on
either side. Column lineage, as direct identities, is sent only where every row of every flow into
an output arrived with its table shape and the destination keeps columns by name (Kafka, HTTP,
files); rustcdc does not guess a mapping. Events are sent in the background after commit: a slow or
dead backend costs lineage events, counted in `rustcdc_lineage_events_total`, never a batch. A
`FAIL` event carries the error with credentials removed. Without `url` the transport comes from
`openlineage.yml` or `OPENLINEAGE_*`, and the server refuses to start when that sends without TLS to
a remote host, or into the standard output a `stdout` sink writes. `GET /lineage` and a fifth
console place, **Lineage** (⌘5), show where events go, the flows, the column claim per flow and the
event exactly as sent.

- Library: `TableRouter::target_for` returns a `RouteTarget`, the typed answer to which sink an
  event goes to; `route_for`, `matched_pattern_for` and `send` all ask it.
- *Evidence*: `column_lineage_only_where_the_shape_survived` (a mask and a column removal through
  the real transform chain); `lineage_backend_that_never_answers_does_not_hold_a_batch`;
  `dead_lettered_and_filtered_events_make_no_flow`;
  `lineage_requires_the_read_token_and_serves_a_valid_event` (the served event passes
  OpenLineage validation); `the_served_event_is_the_prepared_one`;
  `a_plaintext_transport_from_the_environment_is_refused_unless_allowed`;
  `a_transport_writing_to_stdout_is_refused_beside_a_stdout_sink`; `fail_reports_the_scrubbed_error`.

### Fixed: the HTTP sink refused `[::1]`, and named sinks' URL errors

- The HTTP sink accepts plaintext to `http://[::1]`, as it always did to `127.0.0.1`. The HTTP
  sink, Snowflake, Zerobus and OTLP now share one loopback check instead of three. A scheme-less Zerobus endpoint such as
  `localhost:50051` no longer passes as loopback and reached the client with TLS off; write
  `http://localhost:50051`.
- A plaintext URL in a named HTTP sink is reported as `sinks.<name>.http.url`, not as the default
  sink's `sink.http.url`, and with one `invalid configuration:` prefix instead of two.
- The library enables serde_json's `float_roundtrip` itself. It had it only when another
  dependency of the build did, so whether a float parsed to the nearest double depended on which
  other crates were linked.
- *Evidence*: `an_ipv6_loopback_http_sink_url_is_accepted_like_the_ipv4_one`,
  `a_named_http_sink_url_error_names_the_named_sink`, `a_zerobus_endpoint_is_loopback_only_as_a_url`,
  `the_library_enables_float_roundtrip_itself`.

### Changed: schemreg 0.8, and the Apicurio settings rustcdc dropped

- A registry answering 5xx or 429 with a Confluent JSON error body is now transient and retried;
  the body's `error_code` hid the HTTP status, so such an outage failed the event.
- Apicurio records carry the schema's `contentId`, as Apicurio 3's serializers write it.
  `registry.apicurio_id_kind = "global_id"` (library: `ApicurioRegistryConfig::with_id_kind`)
  keeps global ids for consumers that read them; it is refused with `flavor = "confluent"`, where
  the registry decides.
- With `flavor = "apicurio"`, `references` and `pool_max_idle_per_host` were silently dropped;
  references now register as artifact references, and the pool size applies.
- One jsonschema in the tree, so four `cargo deny` exceptions are gone.
- *Evidence*: `apicurio_registry_config_is_carried_through_verbatim` (failed on `pool_max_idle_per_host`
  before the fix), `apicurio_id_kind_only_with_the_apicurio_flavor`,
  `a_server_error_with_an_error_body_is_transient`.

### Security: dependency advisories

- **wasmtime 50.0.3** fixes RUSTSEC-2026-0566 to -0573, among them a WASM guest able to abort the
  process that holds the replication connection.
- **url**, **libz-sys** and **parquet** fix RUSTSEC-2026-0592, -0544 and -0595;
  **curve25519-dalek 5.1**, through **ed25519-dalek 3**, fixes RUSTSEC-2026-0620.
- **chrono** (unmaintained, RUSTSEC-2026-0543) is no longer used by the server; it remains only
  under the Iceberg sink's Arrow and Parquet. **rsa 0.9** (RUSTSEC-2023-0071) remains under
  opendal's request signing and the Snowflake JWT, neither of which decrypts.

### Changed: jiff replaces chrono in the server

Admin API timestamps, the audit chain and the token-manifest signing payload are byte-identical,
so manifests signed by earlier releases still verify. `not_before` and `expires_at` now refuse
more than nine fraction digits and read a leap second `:60` as `:59`.

- *Evidence*: `admin_timestamps_keep_their_wire_format` drives the real handlers; it caught
  `/status` emitting `.12Z` instead of `.120Z` before release.

### Changed: dependencies and the local gate

- krafka 0.33 (share-group admin; nothing rustcdc uses changed); pin-project-lite and sha2 off
  yanked versions.
- opentelemetry 0.33, tracing-opentelemetry 0.34, protox 0.10 (one duplicate crate fewer),
  testcontainers 0.28. Majors that would duplicate a crate, or that `iceberg` 0.11 pins, stay.
- `cargo xtask gate` adds `lib-subset`, `lib-mysql` and `doc`: #48 passed the gate and failed 25
  CI jobs on exactly those errors. `every_library_container_suite_is_run_by_ci` fails when no
  workflow or script runs a library container suite, since such a suite skips and reports `ok`.

### Breaking

- `PostgresOffset` and `MysqlOffset` gain a public field, `transaction`; struct literals add
  `transaction: None`, or use `::new`. `PostgresSourceConfig` gains `transaction_buffer_bytes`.
- `StreamHandle` gains `resume_within` and `replication_slot_decoding` (both defaulted); a handle
  that wraps another must forward them.
- `Codec` and `AsyncCodec` gain a defaulted `delivery()`; `BuiltSink::send_encoded` and
  `KafkaSink::send_encoded` take `Option<Bytes>` keys.
- A scheme-less `sink.zerobus.endpoint` is refused; give it a scheme.
- `ConfluentProtobufDecoder::decode` is synchronous; drop the `.await`. It makes no registry call.
- `ApicurioRegistryConfig` gains `id_kind`; `ApicurioIdKind` is new.
- `sink.snowflake.resume_scan_max_events` is removed;
  `rustcdc_sink_snowflake_resume_scan_exhausted_total` is now
  `rustcdc_sink_snowflake_resume_boundary_mismatches_total`.

### Upgrading

- A checkpoint written by 0.23 has no in-transaction position and resumes as before.
- A Snowflake channel holding a 0.23 token fails preflight, naming `sink.snowflake.channel`: use a
  new channel, or drop the old one.
- Under `sql_peek`, a transaction over 256 MiB of events now stops the stream instead of growing
  memory: raise `transaction_buffer_bytes`, or use `streaming_replication`.
- MySQL and MariaDB still hold an open transaction in memory until its XID.
- With `flavor = "apicurio"`, records now carry content ids where 0.23 wrote global ids. Consumers
  that resolve global ids need `registry.apicurio_id_kind = "global_id"`; Apicurio 3's own
  deserializers read content ids by default.

## 0.23.2

A crashed owner of a state directory is replaced at once, and a running one is refused, in the
server's `local_fs` store and in the library's `FileCheckpoint` and `FileSchemaHistory` alike: an
advisory lock decides, not a process probe. Upgrade if you run the server on `local_fs`, the
default, or embed the file stores.

### Fixed: `local_fs` ownership (#36)

- **A second process is refused**, by an advisory lock the owner holds for its lifetime. The
  check it replaces ran `kill`, which the distroless image does not ship, so in the image a second
  instance on the same state directory was not reliably refused, and two instances interleave one
  pipeline's checkpoints.
- **A crashed owner is replaced at once** on the same host, whatever its PID: a container
  restarted after a crash (PID 1 before and after) no longer waits out the 60-second lease.
- **An idle owner keeps its lease**: it is renewed on a timer, not only when a checkpoint is
  written, so a second instance cannot take over a quiet pipeline after 60 s.
- Off the lock's reach (another kernel, another mount of a network volume, a filesystem that
  refuses locks) the lease decides, as before. See
  [Configuration](site/content/docs/configuration.md).
- *Evidence*: a restarted owner with its predecessor's own PID is taken over at once; a running
  owner whose lease is backdated past its TTL is still refused; a second process with no `kill`
  binary is refused; an idle owner renews across three heartbeats. Each failed on 0.23.1. Thanks
  to @vu2jpr (#47).

### Fixed: the library's file stores recover from a crash in a container

`FileCheckpoint` and `FileSchemaHistory` (and so the server's `local_fs`, which uses them) took
an owner lease that recorded `HOSTNAME:PID` and judged it with `ps`. A crashed owner in a
replaced container, with another hostname, was refused on every later start until someone
deleted the lease file; with no `ps` on the path, as in the image, so was a crashed owner on the
same host with another PID.

- The owner now holds an advisory lock beside the lease for its lifetime. Held: a running owner,
  refused. Free: the owner is gone, and is taken over whatever host or PID it named.
- The check before every durable write still fences a displaced owner, which is what keeps two
  hosts apart on a filesystem that does not share locks.
- On a filesystem that refuses locks, a lease naming another owner is refused with the file to
  delete.
- The library no longer contains `unsafe`, and now forbids it: the Windows process probe is gone.
- *Evidence*: a lease left by another container (`old-container-hostname:1`) failed to be taken
  over on 0.23.1 and is now, in the library and in a server `local_fs` directory
  (`a_replaced_containers_checkpoint_lease_is_taken_over`); a running owner holding the lock is
  still refused; dropping the lease releases its lock. The PostgreSQL process-crash suite (7) and
  the server's PostgreSQL suite (9) pass against containers. Planted, each fails a test: a held lock treated as free, and a lock not kept
  after acquiring.

### Upgrading

- **The first restart after upgrading may wait up to 60 s once** on `local_fs`: a lease written by
  0.23.1 records no lock, so it is judged by its TTL.
- **A file-store lease from another host is no longer refused for good**: if nothing holds its
  lock, it is taken over, with a warning naming it. Keep one directory per runtime instance, as
  before; on a shared filesystem without lock support, the write fence is what stops the older owner.
- The `another cdc-server process (PID N) is already running` error is now
  `another rustcdc process is already running against state directory`; there is no stale lock
  file to remove any more. See the [runbook](site/content/docs/runbook.md).

### Changed: faster CI, one local gate, and a release check

- **`rustcdc-server` no longer recompiles on every build** when the console is not built (CI, a
  fresh clone) or in a git worktree: its build script watched a path that did not exist, which
  cargo treats as always changed.
- **`cargo xtask gate`** runs what CI fails a pull request on, minus Docker, and ends with one line
  per step. It runs the server's whole test command, so a test target outside `--lib`, such as the
  file-size budgets, fails locally too.
- **`cargo xtask release-ready`** says whether a commit can be tagged: CI on main passed and
  uploaded the release evidence. It prints the tag command when it can, and why not when it can't.
  The release's verify step runs the same script.
- **CI:** only `main` writes caches, so a pull request's no longer evict the ones every run reads;
  the release evidence runs on main only, where the release reads it; the fuzz job is cached.
- **SQL Server suites** start once SQL Server has finished starting ("Recovery is complete"), not
  when it first listens. A server that crashes during startup, as it does now and then on a shared
  runner, fails the suite at startup with its log, not later as a refused connection.
- *Evidence*: a fresh worktree without the console built the server twice, recompiling it each
  time, and now builds nothing the second time; with the `ui/dist` half reverted it recompiles
  again. A test file planted over its line budget fails `cargo xtask gate` at `server`. With the wait
  pointed at a line SQL Server never logs, a suite fails at startup instead of running. `release-ready` was
  run against a released, a passed, a failed and an unmerged commit, and with GitHub refusing and
  unreachable.

## 0.23.1

A crash part-way through a PostgreSQL transaction larger than one batch lost the rest of it. Every
release since 0.15.0 is affected, under default settings; upgrade.

### Fixed: a crash inside a large PostgreSQL transaction loses no rows (#43)

Every event of a transaction resumed from the transaction's end, so once its first batch was
acknowledged, the checkpoint and the slot's `confirmed_flush_lsn` were past rows still in memory.
A crash before they were delivered skipped them: 76 000 of 80 000 rows in the report.

- Only a transaction's last event resumes from its end. Every earlier one resumes from where the
  stream stood at its BEGIN, so a crash part-way through replays the whole transaction.
- Without a checkpoint that position is the slot's `confirmed_flush_lsn`, not the WAL head, so a
  transaction the slot already held is replayed too.
- The incremental-snapshot driver forwards the position, so the same events checkpoint the same
  way with and without `[incremental_snapshot]`.
- *Limit:* past the last 100 000 unconfirmed transactions an event falls back to its own change
  position.
- *What it costs:* a crash inside such a transaction now replays the part already delivered.
  Under `effectively_once` those rows arrive twice; [Concepts](site/content/docs/concepts.md#effectively-once)
  states it.
- *Evidence*: a crash worker acknowledges the first 256-event batch of a 3 000-row transaction
  and is killed; the restart delivers every row, with and without a checkpoint
  (`runtime_postgres_process_kill_after_the_first_batch_of_a_large_transaction_loses_no_row`,
  `…_of_a_backlogged_transaction_without_a_checkpoint_loses_no_row`). Before the fix none of the
  3 000 arrived. Unit and container tests pin the resume position for both transports, after a
  standalone message, and for a schema event. Thanks to @vu2jpr (#44).

## 0.23.0

The checkpoint is written once a second instead of per batch, which streams about a fifth more rows
per second; a crash replays at most that second, and loses nothing. The initial snapshot is
measured, and three costs that bought nothing are gone.

### Changed: the checkpoint is written once a second

Under `at_least_once` the server wrote the checkpoint, and confirmed the position to PostgreSQL,
after every batch: a durable write — on macOS an `F_FULLFSYNC` — in the path of every batch. Every
comparable tool writes it on a cadence instead (Debezium every 60 s).

- **`[runtime] checkpoint_interval_ms`** (1000) and **`checkpoint_max_events`** (100 000): the
  position is written when either is reached, on shutdown, and before a reconnect resumes. `0`
  writes per batch.
- **What a crash costs:** the rows delivered since the last write are delivered again — at most
  one interval. PostgreSQL is told a position only once it is written, so nothing is lost, and a
  clean shutdown replays nothing.
- **`effectively_once` is unchanged**: the checkpoint is part of each Kafka transaction. The
  loader refuses a non-zero `checkpoint_interval_ms` there.
- **Library:** `RuntimeOptions::with_checkpoint_interval` and `with_checkpoint_max_events`. The
  default stays per batch, so `commit_ack` still returns with the position durable unless you
  opt in.
- **Measured** (`cargo xtask pipeline-bench`, two alternating runs each, one machine):
  `at_least_once` 25 500–26 300 → 31 400–31 900 rows/s, p99 7.1–7.4 → 5.8–5.9 s; the snapshot to
  Kafka 27 300–28 700 → 33 000–34 000 rows/s. CPU per row did not change: the gain is waiting on
  the drive. Not yet measured on Linux, where `fsync` is cheaper. See
  [Performance](site/content/docs/performance.md).
- *Evidence*: runtime tests fail when the position is written per commit under an interval, when
  the source is confirmed before the write, when an idle poll, `stop`, `force_stop` or either
  reconnect path (straight after the error, or on a later poll after a failed connect) does not
  write it, and when a failed write drops it. A PostgreSQL worker that acknowledges a
  batch under a one-hour interval and is killed leaves nothing durable, and the restart replays the
  batch (`runtime_postgres_process_kill_replays_a_batch_acknowledged_within_the_interval`). The
  loader tests fail when `effectively_once` defaults to an interval or accepts one.

### Added: the initial snapshot is measured

`pipeline-bench` reads a 1 000 000-row table three ways and reports rows/s and rustcdc's CPU per
row: PostgreSQL alone (`COPY`), rustcdc to a file, rustcdc to Kafka. PostgreSQL scans about
950 000 rows/s, so a single reader is not the limit; rustcdc's work per row is.
`PIPELINE_BENCH_SNAPSHOT_ROWS` sets the size; `--smoke` skips it.

### Changed: less work per event

From the snapshot's profile, CPU per row to Kafka 23.4 → 17.9 µs:

- The correctness sample fingerprints in process instead of hashing with SHA-256.
- krafka 0.32 opens its per-record producer span at `debug`, so the default `info` log layer no
  longer builds and formats one per record: about a quarter of busy CPU.
- An empty transform pipeline is skipped, and a sink send arms its timeout only when it has to
  wait.

### Changed: krafka 0.31.1 → 0.32.0

The per-record producer span moves to `debug`, a record costs two allocations fewer, and dropping
a producer that holds no records no longer warns. Snapshot to Kafka, CPU per row 18.3 → 17.5 µs
(`cargo xtask pipeline-bench`, one machine).

### Upgrading

- **A crash of the server under `at_least_once` now replays up to one second** of delivered rows,
  where it replayed one batch. `[runtime] checkpoint_interval_ms = 0` restores per-batch writes.
- **`effectively_once` refuses `checkpoint_interval_ms` above 0** at load.
- The library's default is unchanged.

### Docs

- [Large transactions](site/content/docs/connectors/postgres.md#large-transactions) states that
  PostgreSQL cannot stream a transaction whose rows carry TOASTed values; it spills on the primary.
- The [Performance](site/content/docs/performance.md) card is measured on 0.23.0.

## 0.22.0

Large PostgreSQL transactions stream while they run instead of spilling on the primary; a
PostgreSQL snapshot stays at one point in time through a failed chunk; MariaDB 12.3 incremental
snapshots work again; CI runs `effectively_once` end to end. **Breaking** for code that builds
`PostgresSourceConfig` with a struct literal; see below.

### Added: large PostgreSQL transactions stream while they run

On PostgreSQL 14+ the connector negotiates pgoutput v2 with `streaming 'on'`. A transaction past
`logical_decoding_work_mem` is sent while it runs instead of being spilled to the **primary's**
disk until its commit. rustcdc holds it — in memory up to `stream_buffer_memory_bytes`, then in
a spill file the OS deletes on close — and releases it at the commit, so a sink receives exactly what it
received before. A rollback drops it; `ROLLBACK TO SAVEPOINT` drops that savepoint's rows. Debezium,
Materialize, PeerDB, Supabase etl and Sequin all negotiate v1.

- **Measured** (`cargo xtask pipeline-bench`, 300 000 updates held open 21 s, one machine): the
  primary spilled 108 MB to its own disk under v1 and **0 MB** under v2, and the last row reached
  Kafka **10.4 s** after the commit instead of 13.1 s. See [Performance](site/content/docs/performance.md).
- **Default on.** `stream_in_progress_transactions = false` asks for v1. `sql_peek` always uses
  v1: a peek can stop part-way through a stream and restart it on the next poll.
- **Visible.** `/status` gains `source.open_transaction`, the console says *Reading a transaction
  in progress — 2.1M changes so far*, and `rustcdc_streamed_transactions_open` and
  `rustcdc_streamed_transaction_bytes{store}` are gauges. In the library:
  `StreamHandle::streamed_transactions()` and `RuntimeAdminSnapshot::streamed_transactions`.
- **Fails closed.** An unwritable `stream_spill_directory` stops the stream from opening; a full
  disk stops the pipeline. A crash leaves no file behind, and the slot streams the transaction
  again.
- See [Large transactions](site/content/docs/connectors/postgres.md#large-transactions).
- *Evidence*: the assembler's unit tests fail on a release at Stream Stop and on an ignored
  savepoint abort. `postgres_streaming_integration` captures one workload — a savepoint rolled back
  mid-stream, then a streamed transaction that aborts — through v2 and through `sql_peek`'s v1 and
  requires the same events field by field, with the slots' statistics showing v2 streamed and v1
  spilled; it fails with the savepoint abort planted out. Every supported PostgreSQL release
  streams (`postgres_version_matrix`), and a crash mid-stream loses no committed row.

### Fixed: incremental snapshots failed on MariaDB 12.3

MariaDB 12.3 adds a fifth column to `SHOW MASTER STATUS`, `Gtid_Binlog_Pos`, where MySQL reports
`Executed_Gtid_Set`. The connector read the watermark by position, so on 12.3 — once the server had
written anything — it tried to parse MariaDB's GTID position (`0-1-3`) as a MySQL GTID set, and
every incremental snapshot failed at its first watermark with *could not parse Executed_Gtid_Set*.
Nothing wrong was written; nothing was snapshotted. The connector now reads `Executed_Gtid_Set` by
name. MariaDB, which has no such value, uses the ordinal bracket on every release — the new column
advances at the binlog flush, before the engine commit, so it cannot sharpen the bracket.
[MySQL and MariaDB](site/content/docs/connectors/mysql.md) states the limit per engine.

- *Evidence*: `mariadb_incremental_snapshot_reads_every_row_after_a_write` failed on the previous
  tree with that error and passes; no suite ran a MariaDB incremental snapshot before it. MySQL 8.4 and 9.7
  were checked live to name the column `Executed_Gtid_Set` in `SHOW BINARY LOG STATUS`; the MySQL
  GTID watermark and snapshot suites pass unchanged.

### Fixed: a PostgreSQL snapshot read a later point in time after a failed chunk

A chunk that failed part-way rolled back the snapshot's transaction, and the next chunk opened a new
one at a later point, so a row written between the failure and the reopen was read by the snapshot
and delivered again by the stream. The snapshot now exports its point in time from a second
connection that does nothing else, and every reader transaction — the first and any reopened —
imports it. If that connection cannot open or is ended (`idle_in_transaction_session_timeout`), the
snapshot continues as before and logs a WARN saying what that costs. The connector page also
said an interrupted snapshot restarts from the beginning; it resumes at each table's cursor.

- *Evidence*: the failed-chunk test inserts a row between the failure and the reopen; it was read
  on the previous tree and is not now, and it is read again with the reopen's import planted out.

### Fixed: a wrong PostgreSQL password was reported as "connection refused"

When the host resolves to more than one address — `localhost` on current macOS resolves to
`127.0.0.1` and `::1` — `tokio-postgres` tries each and reports the last error, so the server's
refusal of the password (`28P01`) on the first was replaced by a refused connection on the second,
and an operator debugged the network instead of the credentials. The connector now tries the
addresses itself and reports the first server's answer. `check_is_primary` opens its connection
through the same code, so it now rejects `allow_invalid_certificates` like the connection does
instead of ignoring it.

- *Evidence*: a unit test against a scripted server refusing the password on `127.0.0.1` with
  nothing on `::1` gets `28P01`, and a connect error with the last-error behaviour planted back;
  `postgres_connect_errors_carry_the_servers_sqlstate`, failing on a dual-stack host before, passes.

### Added: CI runs the pipeline end to end under both contracts

`cargo xtask pipeline-bench --smoke` runs PostgreSQL → the `rustcdc` binary → Apache Kafka under
`at_least_once` and `effectively_once` and fails when a row never arrives or, under
`effectively_once`, reaches the `read_committed` consumer twice — the bench's consumer now counts
duplicates, which it could not see before. CI runs it on every pull request. It is the only job
that composes the source, the delivery contract and a transactional sink.

- *Evidence*: the smoke run fails with the 0.21 single-sink router defect planted back ("5000 of
  5000 rows never reached the broker") and with a planted second send of each record ("5000 rows
  reached the read_committed consumer more than once"); it passes in about two minutes locally.

### Changed: the documentation site

- **Console, Performance and Supported versions are in the docs menu.** They shipped unreachable
  from it; the policy gate now fails when a page is missing from the menu or a menu entry has no
  page.
- **Screenshots open full size** on click, in the theme the page is showing, and follow the site's
  theme toggle rather than only the operating system's.
- The README shows the console.

### Breaking and upgrading

- **`PostgresSourceConfig` has three new public fields.** A struct literal needs
  `..PostgresSourceConfig::default()`; `RuntimeAdminSnapshot` has one more field.
- **Streaming is on by default** on PostgreSQL 14+ over the streaming transport. Its spill
  directory, the system temporary directory unless `stream_spill_directory` says otherwise, must be
  writable or the stream does not open; under a read-only root filesystem mount an `emptyDir` there,
  or set `stream_in_progress_transactions = false`.
- **A snapshot holds one more connection** while it runs. Leave `idle_in_transaction_session_timeout`
  unset for the CDC role, or the snapshot falls back to a later point after a failed chunk.
- **`check_is_primary` rejects `allow_invalid_certificates`**, as connecting already did.

### Evidence

Library 1 291 and server 596 unit tests, the gate, the doc tests and every PostgreSQL, MariaDB
(12.3 and 10.11) and MySQL container suite pass; each fix above names the test that fails without it.

## 0.21.0

An operator console, a pipeline five times faster on large transactions, `effectively_once` working
with a single Kafka sink, and a test matrix that follows the vendor support windows. No breaking
API changes; see *Upgrading* for the three things that behave differently.

### Added: an operator console at `/ui`

`rustcdc run` serves a console on the admin listener. **Health** says in one sentence whether the
pipeline is working and, when it is not, who can fix it (the source, the destination or rustcdc),
what to do and whether a restart helps; the browser tab is the status light. **Snapshots** starts,
pauses, resumes and stops incremental snapshots, with an optional SQL row filter per table, and
follows each signal to its real outcome. **Activity** is the live notification stream and audit
trail; **Shapes** looks up a row shape by id. Every action shows its `curl` and carries its own
`signal_id`, so a retry cannot run it twice. It is a client of the admin API with the existing
tokens, kept in the tab's session storage. See [Console](site/content/docs/console.md).

- **`/status` says who can fix a stall**: `health.owner` (`source`, `destination`, `rustcdc`) and
  `health.restart_helps`, from `StallCause::owner()` and `StallCause::restart_helps()` in the
  library, which `/livez` decides through too.
- **Admin API responses carry `Content-Security-Policy: default-src 'none'`**; the console has its
  own.
- **The OpenAPI document describes `health`, and its `Notification` schema matches what
  `/notifications` sends.** It described fields the server never sent.
- `cargo xtask console` builds the bundle (Node 24), `cargo xtask console-dev` serves it with live
  reload. Release builds and the image refuse to build without it.

### Fixed: `effectively_once` with one Kafka sink halted on its first batch

Since 0.15.0, a single transactional Kafka sink with no `[[routes]]` never opened a Kafka
transaction: the table router reported a checkpoint barrier only when it had a route, and a
one-sink configuration has only a default. The pipeline stopped on its first record with
`illegal state: cannot send in transaction state Ready`. Nothing was published and the checkpoint
did not move, so nothing was lost or duplicated. The router now counts its default sink.

### Changed: the PostgreSQL stream reads on through an open transaction

The stream slept `stream_poll_interval_ms` after every poll that returned rows of a transaction
not yet committed, a sleep meant only for an idle slot. Every transaction larger than one poll
paid it once per poll. On the same machine with default settings, the pipeline goes from
**4 300 to 23 800 rows/s**, and the first row of a 100 000-row `UPDATE` reaches Kafka **0.8 s**
after its commit instead of 21.9 s.

### Added: `cargo xtask pipeline-bench`

Measures rows per second and latency from a real PostgreSQL, through the release binary built as
the image builds it, to a real Apache Kafka, under both delivery contracts, and when one large
transaction's rows arrive relative to its commit. It fails when any row never arrives.
[Performance](site/content/docs/performance.md) publishes the card.

- `benches/throughput.rs` is now `runtime_throughput` and joins the 5 % benchmark gate, with
  `runtime_end_to_end/in_memory_checkpoint` as a critical benchmark. The gate fails when a gated
  bench has no critical benchmark, which is how a planted +735 % slowdown had passed it.

### Changed: the tested database matrix follows the vendor support windows

Container suites run against every vendor-supported release, the full suites on the newest:
PostgreSQL 15, 16, 17, **18**; MySQL 8.4, **9.7** (LTS); MariaDB 10.11, 11.4, 11.8, **12.3** (LTS);
SQL Server 2017, 2019, 2022, **2025**. PostgreSQL 12 and 14, MySQL 8.0 and MariaDB 10.5 and 10.6,
all past vendor end of life, are no longer tested. No connector change was needed.

- `crates/rustcdc/tests/support/matrix.txt` names the versions for every suite, the CI pre-pull
  and the workflows. `RUSTCDC_TEST_POSTGRES=17-alpine` (and the same per engine) runs a suite
  against another release.
- `cargo xtask support-window` compares the matrix with the vendor windows and names what to add,
  drop or promote; it fails closed when it cannot check.
- [Supported versions](site/content/docs/supported-versions.md) is the one page for versions. The
  policy gate holds it, and the examples, to the matrix.

### Changed: krafka 0.29 → 0.31.1

Consumer-group fixes and a faster producer for small records. End to end, `cargo xtask pipeline-bench`
measures no difference: the producer is not where the pipeline spends its time.

### Upgrading

- **The console is on by default** on the admin listener. It can do what the admin API's tokens
  allow and nothing more; `[admin.ui] enabled = false` turns it off.
- **The demo runs PostgreSQL 18**, whose image keeps its data in `/var/lib/postgresql`; the demo's
  volume moves there. Recreate an existing demo volume.
- **`effectively_once` with a `kafka_topic` state backend does not start on Redpanda**, which does
  not report `min.insync.replicas`. It never could; [Configuration](site/content/docs/configuration.md)
  now says so.

### Evidence

Library 1 273 and server 594 unit tests. Each fix has a test that fails without it:
`a_router_with_only_a_default_sink_carries_its_barrier`, and
`a_transaction_spanning_polls_is_read_without_the_idle_sleep`, which takes the full poll interval
without the fix. `cargo xtask pipeline-bench` runs the release binary under `effectively_once`
against Apache Kafka and fails on the router defect and on a planted missing row; the router defect
shipped because the sink's barrier and the delivery contracts were each tested alone, never
composed. The benchmark gate fails 3 of 3 runs on a planted slowdown and passes without it.

The console's tests run axe on every place and sheet, check contrast from the tokens, click
budgets, keyboard reachability, idempotent retry and honest completion; Rust tests hold its
wording, runbook anchors and the OpenAPI schema to the library. Each was planted.

Every relational container suite and the server's PostgreSQL, MySQL and Kafka suites ran on the
new matrix. `support_window` unit tests fail against each rule planted out; the policy gate fails
on a planted version literal in a suite and in the workflow, a release missing from the page, and
an old PostgreSQL in an example and in the demo.

## 0.20.1

A fix for SQL Server's documented way to change a captured table.

### Fixed: a second SQL Server capture instance duplicated or stopped the stream

SQL Server changes a captured table through a second capture instance under a new name; both
record every change until the first is disabled. The connector polled both as separate tables,
so every change in that period arrived twice, the second time with the other instance's shape.
Disabling the old instance also emitted `DROP_TABLE` for a table that still existed. And when
the new instance's first LSN was not yet established at discovery, the connector kept a zero
floor for it, queried below its real start, and stopped with a false "no longer retained"
error.

The older instance now serves a table up to the newer one's first LSN and the newer one from
there: each change once, with the shape of the instance current when it was written. The table
gets `ALTER_TABLE` instead of `DROP_TABLE` and `CREATE_TABLE`. A floor that was not established
is adopted once SQL Server reports it, and an error 313 below a floor established since the last
refresh is not read as a purge. See
[Changing a captured table](site/content/docs/connectors/sqlserver.md#changing-a-captured-table).

### Evidence

`sqlserver_capture_instance_switch_is_exactly_once_and_reaches_the_row_shape` runs the procedure
on SQL Server 2022. It fails with the successor bound removed (ids `1, 2, 2, 3, 3, 4`), with
zero floors kept (rows read from the old instance), and with `DROP_TABLE` restored. The
error-313 verdict and the successor order, including equal floors, have unit tests that fail
against their planted defects. CI now runs clippy for each connector alone.

## 0.20.0

Every row now carries its table's shape. Fixes for the PostgreSQL snapshot (one of them a
data-loss path), a health verdict for a failing destination and for a lost replication slot,
current dependencies with one TLS stack in every build, and Homebrew. **Breaking**: see below.

### Added: every row carries its table's shape (#27)

Column values are text, so a consumer needs the declared types to parse them. 0.18 announced them
in a separate event, which can reach a consumer after the rows it describes. Every row event now
carries `shape` — schema, table, columns (name, declared type, nullability) and primary key — and
its `id`, a digest of exactly those fields. A row decodes on its own: no second event, no topic
ordering, no registry. The `READ_SCHEMA` announcement events are gone; the runtime records each new
shape in schema history from the rows. Builds on #28 by vu2jpr.

- **Current, within stated limits.** PostgreSQL takes declared types from the `RELATION` message
  (`format_type(oid, typmod)`), so rows after `ALTER COLUMN … TYPE` carry the new type — 0.18 and
  0.19 announced the type read at stream start. MySQL and MariaDB stamp the catalogue's shape only
  when it agrees with the row's binlog table map (names, type family, nullability, key) and re-read
  it after DDL and on resume; until it agrees, rows carry no shape. *Limits:* PostgreSQL
  nullability and key are the catalogue's at its last read; a MySQL/MariaDB change within one type
  family (`varchar(64)` to `varchar(128)`) is invisible to the table map; an incremental chunk
  does not see a type change between its describe and its read. See
  [schema evolution](site/content/docs/schema-evolution.md#every-row-carries-its-shape).
- **Everywhere it is known:** snapshot, incremental snapshot and stream rows on PostgreSQL, MySQL,
  MariaDB and SQL Server. No shape: the Snowflake source, truncate events, an offline snapshot.
- **Transforms keep it honest.** A projection narrows the shape; a rename, mask, unwrap, outbox or
  WASM stage removes it.
- **Compact mode:** `runtime.row_shape = "id"` delivers the id alone, resolvable at
  `GET /schemas/{id}` for every shape the server has delivered since it started. Kafka records
  carry the id in the `__rustcdc.row_shape` header; CloudEvents set
  `dataschema = urn:rustcdc:row-shape:<id>`. JSON, Avro and Protobuf carry the shape.

### Fixed: a PostgreSQL snapshot lost rows when a read failed part-way through a chunk

A chunk can span tables. When the read for the second table failed after the first table's last
rows were in the chunk, the chunk was discarded with the error after that table's progress had
moved past them — rows never delivered and never read again. They are now delivered, and the
failure surfaces on the next read.

### Fixed: PostgreSQL snapshots (#24, #25, #26)

- **Retry after a failed read (#26).** A failed statement aborted the snapshot's
  `REPEATABLE READ` transaction and every retry failed with `25P02`. The next read now opens a
  fresh one, keeping the original watermark: the snapshot continues from a new read point, and
  changes in between arrive through the stream.
- **More than 50 columns (#24).** The row was built with one `json_build_object` call, two
  arguments per column, and PostgreSQL caps a call at 100. It is `json_object(text[], text[])`
  now, on the initial snapshot, the incremental snapshot and `reselect_unavailable_columns`.
- **The server's error (#25).** Every PostgreSQL client error carries the SQLSTATE and message,
  and the detail and hint when sent — `42501: permission denied for table orders`, not `db error`.

### Changed: unmodified TOAST under `REPLICA IDENTITY FULL` is completed (#22)

An unmodified column's new value is its old value, and under `FULL` the old tuple carries it, so
`after` is completed from the same WAL record instead of listing the column as unavailable.

### Added: health verdicts that route to the right owner (#21)

- **`delivery_failing`.** A sink that kept refusing a batch read as `idle`, and the runtime's own
  verdict for a held batch was `poll_loop_not_turning` — which `/livez` restarts on, replaying into
  the same refusal. `StallCause::DeliveryFailing` names it with the destination's last error;
  embedders report failures with `CdcRuntime::record_delivery_failure`. SIGTERM interrupts a sink
  retry backoff, and a send timeout names its table.
- **`source_position_lost`.** A slot PostgreSQL invalidates (`max_slot_wal_keep_size`, 18's
  `idle_replication_slot_timeout`) is `SourceErrorKind::SlotInvalidated`, decided by SQLSTATE and
  the slot's row in `pg_replication_slots`, never by message text. The server parks — alive,
  `/livez` 200, `/readyz` 503 — and never re-snapshots on its own: a re-snapshot cannot replay rows
  deleted in the gap. `rustcdc_replication_slot_wal_status` and
  `rustcdc_replication_slot_safe_wal_size_bytes` warn while the slot is still `unreserved`.
- Both causes keep `/livez` green and have alert rules; a test holds the rules to every cause.
- A reconnect returns a non-recoverable source error at once instead of spending its retry budget.

### Fixed

- **Empty Kafka transactions.** A route that received no record in a batch still committed an
  empty transaction, which the broker refuses. The transaction now opens on its first record.
- **A built-in connector held as `dyn Source` never connected.** `Source::connect` and
  `Source::close` default to no-ops and the three built-in connectors did not override them.
- **MySQL TLS panicked in a build linking two rustls providers** (`mysql` with `glue` or
  `sqlserver`): the driver reads only the process default, which rustls cannot pick between
  `ring` and `aws-lc-rs`. The connector installs `ring` when no default is installed; an
  embedder that wants `aws-lc-rs` installs it before connecting.

### Changed: dependencies and packaging

`iceberg` **0.11**, `opendal` **0.58**, `krafka` **0.29**, `schemreg` **0.7**, `wasmtime` **50**,
`tiberius` **0.13**, `axum-server` **0.9**; `zip` removed. **MSRV 1.97.0**, set by `wasmtime` 50.

- **One TLS stack in every build.** `tiberius` 0.13 is on `rustls` 0.23, removing the second stack
  `sqlserver` linked and its four advisories. Six suppressions left `deny.toml`; three remain, none
  on an untrusted-TLS path. SQL Server 2025 joins 2019 and 2022 in the tested matrix.
- **No suite pulls a `latest` image.** The brokers and SQL Server (which floated as `2022-latest`)
  are pinned, and the policy gate fails on a `latest` tag.
- **Homebrew:** `brew install hupe1980/tap/rustcdc` (macOS Apple Silicon, Linux x86_64 and arm64,
  static musl). Each release attaches the binaries and `checksums.txt`.

### Breaking

1. **MSRV 1.97.0.**
2. **`READ_SCHEMA` events are gone**, with `DDL_TYPE_READ_SCHEMA` and
   `CapturedDdl::is_observation`. PostgreSQL emits a schema event only when a relation changes.
   `CapturedDdl::history_identity` is now always position-derived; it was content-derived for
   observations.
3. **`Event` gained `shape`** in every envelope: `EVENT_JSON_SCHEMA` (closed by
   `additionalProperties: false`, so a pinned copy rejects it), Avro, and Protobuf (field 16;
   `ProtoEvent` gained `pub shape`, so its struct literals stop compiling).
4. **`SnapshotTable` gained `shape`**, and `PostgresSourceConfig` gained
   `slot_state_sample_interval_ms`: struct literals without `..Default::default()` stop compiling.
5. **Under `REPLICA IDENTITY FULL`, an unchanged-TOAST update is a full-row write:**
   `row_write()` returns `Replace` where it returned `Merge`.
6. **New stall causes.** A held, failing batch is `delivery_failing` and a lost slot is
   `source_position_lost`; both were `poll_loop_not_turning`, and the server parks on a lost slot
   instead of exiting.

### Migrating

- Read column types from each row's `shape`. A consumer that waited for `READ_SCHEMA` can stop;
  DDL still arrives as `op = "schema_change"` on `<table>__ddl_events`, and a templated Kafka sink
  still needs those topics.
- Take the new JSON Schema if you validate against a pinned copy.
- Under `FULL`, a consumer that merged `before` into `after` for TOAST columns can stop.
- Route `rustcdc_runtime_stall_cause{cause="delivery_failing"}` to the destination's owner and
  `source_position_lost` and `rustcdc_replication_slot_wal_status{status="unreserved"}` to the
  database team; the shipped alert rules do.

### Evidence

`1 262` library and `592` server unit tests and the doctests, green, with `clippy -D warnings`,
`cargo deny` and the policy gate. Container suites: PostgreSQL 16 (snapshot, incremental snapshot,
stream, handoff, type fidelity, reselect, restart, process crash), connection on 12, 14 and 15,
slot invalidation on 18; MySQL, MariaDB, SQL Server 2019/2022/2025 and the server's Kafka and
PostgreSQL suites. Every new test was run against its defect planted back and failed.

## 0.19.0

A fix for the release before it. 0.18.0 announces every table before its first row; on a Kafka
sink with a topic template, those announcements go to topics preflight never checked.

### Fixed: schema-event topics were not preflighted

Schema events carry the synthetic table name `<table>__ddl_events`, so a topic template renders
them to a topic of their own: `cdc.${schema}.${table}` sends the announcement for `public.orders`
to `cdc.public.orders__ddl_events`. Preflight checked only the data topics. When a schema-event
topic was missing, the batch holding the event never reached the broker, every table behind it
waited out the delivery timeout, and the pipeline exited with `no leader for …__ddl_events-0`.
Because 0.18.0 announces every table, any templated deployment without those topics stalled on
its first change.

Preflight now adds each known table's schema-event table to the set it checks. Whether those
events are published at all is decided by running the pipeline's own compiled transform rules
against a real announcement, so a pipeline that filters them out with
`exclude_ops = ["schema_change"]` is not asked for the topic, and a rule that renames them
moves the topic that gets checked. The split across sinks uses the existing router-matcher
assignment: a route for `public.orders` does not claim `public.orders__ddl_events`, and one
for `public.orders*` does.

Under `transform_runtime.mode = "wasm"` these topics are **not** checked. The module cannot be
run at startup and may drop or rename schema events, so demanding topics from a prediction that
cannot see it would fail startup over topics that are never written.

### Added: `DDL_TYPE_READ_SCHEMA`

The `READ_SCHEMA` DDL type is public and re-exported from the crate root. A caller that has to
build the announcement a connector would emit — a sink checking its topics at startup, for
instance — now uses the library's value instead of restating the string.

### Migrating

Nothing to do, unless you run a Kafka sink with a topic template *and* a WASM transform runtime
that keeps schema events. Preflight cannot predict those topics, so create them yourself, under
whatever name your module gives them.

Everyone else gets the opposite change: startup now fails fast and names the missing
schema-event topic, where before it stalled until the delivery timeout.

### Evidence

`1 206` library and `578` server unit tests, green, with `cargo deny`, `clippy -D warnings`
and the policy gate clean.

The seven new server tests are the preflight prediction: a pipeline that drops schema events,
a `route` action that renames them, a rule that unwraps `result_schema`, the router split
between an exact route and a prefix one, WASM mode, and PostgreSQL/SQL Server/MySQL-style
table names. Each has a planted defect it catches.

## 0.18.0

One change, and it closes the other half of a contract the project has had since 0.11.0.

Column values are text on every connector and every capture path — deliberately, because a
JSON number is an IEEE-754 double downstream and one representation is what lets a snapshot
row and a stream row agree character for character. The published guidance is to read with
`value.as_str()` and parse. **Parsing requires knowing what to parse it as, and the stream
did not say.**

It is a **breaking** release: a new event appears on every stream, and two connectors change
the identity of their snapshot rows. See *Breaking* and *Migrating*.

### Added: every table is announced before its first row

Given `{"id": "9", "flag": "f", "tags": "{alpha,beta}", "amount": "12345.6789"}` a consumer
could not tell whether `"9"` was a `bigint` or a `text` holding a digit, whether `"f"` was a
`boolean` or a `char(1)`, whether `"{alpha,beta}"` was a `text[]` to parse or a string that
happens to contain braces, or what precision to give the target column for `"12345.6789"`.

The pipeline knew all of it and never said so. PostgreSQL emitted a schema event only when a
relation *changed*, so the first sighting — which is exactly when pgoutput sends `RELATION`,
immediately before a table's first row — emitted nothing; a table that never underwent DDL
had no type information anywhere in the stream. MySQL's schema events came only from DDL
parsed out of the binlog, so a table created before capture started had none. SQL Server
seeded its capture metadata at stream start, so its first refresh compared a full set against
a full set and emitted nothing. No connector emitted anything at all on the snapshot path.

Now **every connector announces each table's declared columns before that table's first row**,
in the snapshot and in the stream:

```json
{
  "ddl_type": "READ_SCHEMA",
  "schema": "public",
  "table": "orders",
  "result_schema": {
    "primary_keys": ["id"],
    "columns": [
      { "name": "id",     "data_type": "bigint",        "nullable": false, "constraints": ["primary_key"] },
      { "name": "amount", "data_type": "numeric(12,4)", "nullable": false, "constraints": [] }
    ]
  }
}
```

`READ_SCHEMA` is a distinct `ddl_type` on purpose. Nothing was created and nothing changed;
reusing `CREATE_TABLE` would tell every consumer that every table was new on every restart.

### Fixed: the declared type was incomplete on all three connectors

`data_type` is now read from the catalogue, in the source's own syntax, complete:

| Connector | Was | Now |
|---|---|---|
| PostgreSQL | a 60-entry built-in OID map, `pg_type_oid:<N>` for everything else | `pg_catalog.format_type(atttypid, atttypmod)` — the function `\d` uses |
| MySQL / MariaDB | the text of the DDL statement, when one had been captured | `information_schema.COLUMNS.COLUMN_TYPE` |
| SQL Server | the literal string `"sqlserver_captured"` | `sys.columns` joined through `cdc.change_tables.source_object_id` |

The PostgreSQL type modifier was **decoded from the wire and never read**. One consequence was
worse than a missing suffix: because the modifier is part of the relation's identity, an
`ALTER COLUMN amount TYPE numeric(14,4)` did fire a schema-change event — whose payload was
byte-identical to the previous one, because both rendered as `numeric`. An event announcing a
change it could not describe.

### Fixed: `nullable` was inferred from the primary key

It was `!is_primary_key` on PostgreSQL and SQL Server. Neither pgoutput nor the CDC capture
tables carry nullability, so the flag was an invention: every `NOT NULL` non-key column was
published as nullable, and a nullable key could not be expressed. A consumer building a target
schema from that accepts rows the source would have rejected. It is now read from
`attnotnull`, `IS_NULLABLE` and `sys.columns.is_nullable`.

### Fixed: MySQL snapshot rows disagreed with MySQL stream rows about their own identity

Snapshot events carried `schema: None` and the *configured* table string, so one physical
table was `"app.users"` during the snapshot and `"users"` with `schema: Some("app")` during
streaming — a router configured for one silently received nothing from the other phase.
PostgreSQL fixed this in its own snapshot path previously; MySQL kept the mismatch. Both
halves are now carried separately, in both phases.

### Changed: schema history de-duplicates an unchanged observation

`record_ddl` is idempotent on `ddl_id`, and the runtime now chooses that identity by kind: a
captured statement is keyed by its source log position as before, an observation by a digest
of the schema it carries.

Without the split, a pipeline that restarts twice a day would append two schema versions per
table per day recording nothing having happened. With it, a re-announcement of an unchanged
table resolves to the version already stored — while an observation of a table that *did*
change while the pipeline was down still records, which is the case a restart must not lose.

A captured statement is deliberately *not* content-keyed: a table altered from shape A to B
and back to A has three entries in its history, and the third is not the first.

### Added: logical decoding messages — the table-free transactional outbox

`pg_logical_emit_message()` writes an application-chosen `(prefix, content)` pair straight
into the WAL, inside the writing transaction:

```sql
BEGIN;
INSERT INTO orders (id, total) VALUES (1, 42.50);
SELECT pg_logical_emit_message(true, 'outbox', '{"kind":"OrderPlaced","id":1}');
COMMIT;
```

The row and the event commit together, with **no outbox table** to create, index, poll or
vacuum and no window in which one is durable and the other is not — which is the property
an outbox table exists to provide. For a service that already owns the transaction this is
strictly the better shape than the table-based `outbox` transform, and it is the shape the
embeddable wedge is aimed at.

Previously pgoutput message type `M` fell through to `PgOutputMessage::Unknown` and
`messages 'true'` was never requested, so the server did not send them at all.

```toml
[source]
type                     = "postgres"
capture_logical_messages = true    # opt-in; default false
```

Events arrive as `op = "message"` under the synthetic table `<prefix>__messages` — the
prefix is the only routing key a message has, so putting it in the table name is what lets
a route select by prefix with an ordinary glob, exactly as `<table>__ddl_events` does. The
include/exclude lists match against that name. `schema` is `null`: inventing `public` would
let a route for `public.*` collect messages nobody asked for.

`content_encoding` says how to read `content` — `utf8` when the bytes are valid UTF-8, the
common case since the content is usually JSON, and `base64` otherwise. The log declares no
encoding, so a consumer decodes on the field rather than on a guess.

A **non-transactional** message (`pg_logical_emit_message(false, …)`) is written to the log
immediately and is captured even if the surrounding transaction later aborts. It carries
`transactional: false` and is released as decoded rather than held for a commit that may
never come.

### Added: `Operation::Message`

A first-class operation, across all four definitions — the Rust enum, `event.proto`
(`MESSAGE = 7`), `event.avsc` (`MESSAGE`) and `EVENT_JSON_SCHEMA` (`"message"`) — which the
schema-contract gate diffs against each other. Debezium models logical decoding messages as
an operation too; the alternative, a fabricated row on a fabricated table, would make every
row-consuming sink handle something that is not a row.

`row_write()` returns `RowWrite::None` with the existing `NoRowWrite::SchemaChange` reason
rather than a new one, so a sink's existing match arm stays correct instead of every sink
author learning a variant.

### Changed: MSRV is now 1.95.0

`wasmtime` 48 requires it, and the MSRV promise covers the server with every feature — a
floor that only held for the default build is not the one the published image needs. The AWS
SDK, which set the previous floor, is now the next constraint at 1.94.1.

### Changed: dependencies

`wasmtime` 47 → **48** and `krafka` 0.22 → **0.24**.

`opendal` 0.57 → 0.59 and `apache-avro` 0.21 → 0.22 were **tried and reverted**, and the
measurement is recorded rather than the intention: `iceberg-rust` 0.10.1 — the newest —
requires `opendal ^0.57` and `apache-avro ^0.21`, so bumping either resolves both majors
into the graph. `cargo deny` then fails with duplicates, and for opendal the two quick-xml
advisories the bump was meant to clear still fire, because the vulnerable crate is still
reached through Iceberg. One upstream release gates all three moves.

### Breaking

1. **A new event appears on every stream.** Each table now produces one `SchemaChange` event
   with `ddl_type = "READ_SCHEMA"` before its first row, in every run. A consumer that
   assumed the first event for a table was a row will now see a schema event first.
2. **MySQL snapshot event identity changed.** `schema` is now populated and `table` is the
   bare name. A consumer keyed on the old joined string, or a router pattern written against
   it, must be updated.
3. **SQL Server column types changed value.** `data_type` was the constant
   `"sqlserver_captured"`; it is now the real declared type. Anything matching on the old
   literal breaks.
4. **`nullable` changed meaning** from "is not the primary key" to "the catalogue says this
   column accepts NULL". Values will differ for every `NOT NULL` non-key column.
5. **PostgreSQL unknown types** report `"unknown"` rather than `pg_type_oid:<N>`. The OID
   identified nothing portable — enum, domain and extension OIDs are installation-specific —
   and one spelling for "the type could not be read" lets a consumer branch on it across every
   connector.
6. **`Operation` gained a variant.** An exhaustive `match` over it no longer compiles, and a
   consumer decoding the Avro or Protobuf enum must accept `MESSAGE` / `7`. Only PostgreSQL
   emits it, and only with `capture_logical_messages = true`.
7. **MSRV raised to 1.95.0** from 1.94.1.

### Migrating

- **Filter schema events if you do not want them.** They have always been distinguishable:
  `op == "schema_change"`, and a `<table>__ddl_events` table name. A `filter` transform with
  `exclude_ops = ["schema_change"]` drops them.
- **Use them if you decode typed columns.** Read `result_schema.columns[].data_type` when the
  announcement arrives and keep it; it is the type to parse each subsequent row's text values
  as.
- **MySQL routers:** change a pattern of `app.users` matched against the joined name to one
  matched against `schema = "app"`, `table = "users"` — the same shape every other connector
  already used.
- **No state migration is required.** Schema history entries written by 0.17 remain readable;
  the identity change affects only which new entries are appended.

### Evidence

`1 204` library and `571` server unit tests, green, with `cargo deny`, `clippy -D warnings`
and the policy gate clean.

New unit coverage: the first-sight announcement on all three connectors; catalogue-backed
types and nullability; the SQL Server type reassembly, including the `(max)` sentinel that
must not be unit-converted; the schema-history identity split; the logical-message decoder,
both release paths, the base64 fallback, prefix filtering and two malformed-length frames;
the `messages 'true'` negotiation on and off; and the config key round-tripping *and
remaining optional*.

Container-verified against PostgreSQL 12–16, MySQL, MariaDB and SQL Server 2019/2022. The
declared-type announcement and the outbox each have their own live PostgreSQL test.

## 0.17.0

Three changes, all of the same shape: a rule the documentation stated and the code did not
enforce. `exclude_ops` gives the filter action the complement it was missing, operation names
are now checked instead of silently matching nothing, and the source settings the
configuration reference documents as optional are finally optional.

It is a **breaking** release for one narrow case — a configuration carrying a misspelt
operation name. See *Breaking* and *Migrating* below.

### Added: `exclude_ops` on the filter action

The filter action could only *keep* operations, through `include_ops`. Skipping a few — the
`truncate` events that are Debezium's most common `skipped.operations` entry — meant listing
every operation to keep, and an operation added to rustcdc later would then be dropped by a
configuration nobody had changed. That is an allow-list behaving as a deny-list, which is the
wrong default for a schema that grows.

`exclude_ops` is the complement: an event whose operation it lists is dropped, everything else
passes.

```toml
[[pipeline.transforms]]
name = "skip-truncates"

  [[pipeline.transforms.actions]]
  type        = "filter"
  exclude_ops = ["truncate"]
```

It is **mutually exclusive with `include_ops`**, rejected at load when both are set. Together
they are either redundant or contradictory, and a reader cannot tell which one the author meant
to win.

The allow-list and the deny-list now share one matcher (`lists_value`), so they cannot drift
apart on how a candidate matches — `matches_values` is that matcher plus the "empty means
everything" rule an allow-list needs, which a deny-list must not have.

### Fixed: operation names were never checked

Matching is by name, so a name that parses as no operation matched no event — and each of the
three fields that take one failed differently and silently:

* in `include_ops`, nothing matched, so **every** event was dropped;
* in a `when` block, nothing matched, so the rule was **silently disabled**;
* in `exclude_ops` it would have dropped nothing.

`when.ops`, `include_ops` and `exclude_ops` are now validated when the rule is validated at
load, through rustcdc's own `Operation` parser rather than a second list — so the accepted set
cannot drift from the library's. Matching ignores case, so validation does too. The error names
the rule and the field.

The server's `op_name()` restated `Operation::to_str()` with an `"unknown"` arm that the
library's exhaustive match does not need; it is deleted in favour of `to_str()`. An operation
added to the library used to render as `"unknown"` in projected metadata and match nothing in a
`when` block.

### Fixed: the documented source defaults were not defaults

The configuration reference documents defaults for `conn_timeout_secs` (30),
`stream_poll_interval_ms` and `max_events_per_poll` on all three sources, for `transport`
(TLS), for the table include/exclude lists, for `gtid_mode_enabled` and `binlog_format_check`
on MySQL, and for `cdc_enabled`, `cdc_schema` and `prereq_pool_size` on SQL Server. The
library's `Default` impls agreed with every one of those values — but the fields carried no
serde `default`, so a configuration that omitted any of them failed to load with `missing
field`. One field per attempt, so the way to find the list was to hit it eleven times.

Each field now takes its serde `default` from a `const fn` on the library config, following the
existing `default_slot_idle_advance_interval_ms` pattern, and the `Default` impls call the same
functions. One value per setting, in one place. The server's `SqlServerProfileConfig`
references the library's functions rather than restating the numbers, so the profile and the
library cannot disagree about a documented default.

`port` is included: 5432, 3306 and 1433 come from the library, as the reference says.

**MySQL's `server_id` stays required.** Its default of `0` is a deliberate tripwire that
`validate()` rejects — two connectors sharing a server ID lose events with no recoverable
signal, so there is no safe value to supply on the author's behalf.

The connector tables now show these defaults, and `gtid_mode_enabled`, `binlog_format_check`
and `cdc_enabled` are no longer marked required.

### Fixed: the `NamedSinkConfig` doc example could not load

The example used `brokers = ["localhost:9092"]` and `topic_prefix = "app"`. `KafkaSinkConfig`
takes `brokers` as a string and has no `topic_prefix` field, so the example copied into a
configuration failed at load with `invalid type: sequence, expected a string`. The replacement
uses the fields the struct actually has, a topic template, and the `[[pipeline.routes]]` entry
that makes a named sink reachable — checked by loading it with `rustcdc validate-config`.

### Fixed: two documentation blocks described the wrong item

`parse_gtid_set` carried no documentation, and `binlog_read_timeout` opened with two
paragraphs about parsing a GTID set — an item boundary lost between the two, so the block
rendered against the wrong function. It is back on the function it describes.

`FixtureMetadata::message_count` documented itself as "previously named `message_count`",
which is the name it has. It now says what the field counts: messages, not the events
replaying them produces — an aborted transaction discards its buffered events, so a correct
fixture can replay to fewer events than it carries messages.

### Changed: the source-config guard compares whole structs

`every_configuration_setting_is_read_by_something` counts a field as read when something names
it. The new loader tests asserted field by field, so reading `.table_include_list` and friends
made the SQL Server profile's same-named fields look consumed — and the guard could no longer
see a dead mapping in `to_runtime_config`. A test suite that defeats the guard covering it is
worse than no test, because both look green.

Each loaded config is now compared against an expected struct built from `Default`, so no field
name is read and **every** field is pinned, including ones added later. A new SQL Server test
sets every profile field away from its default and spells out the expected runtime config in
full, so a mapping that drops a field and substitutes its default fails.

### Changed: rustls 0.23.44 → 0.23.45 (RUSTSEC-2026-0285)

rustls accepted TLS 1.3 handshake messages sent at the wrong encryption level when they
followed a key-changing message in the same record — a plaintext `EncryptedExtensions` packed
into the `ServerHello` record, for example — where RFC 8446 §5.1 requires an
`unexpected_message` alert. The transcript stays authenticated, so this is not a handshake
forgery; the effect is that a peer could send handshake messages in plaintext that should have
been encrypted, without rustls refusing the connection. It is the same bug as Go's
CVE-2025-61730.

This is the TLS stack every source and sink connection uses, so the lockfile bump is the fix.
The rest of the lockfile moved with a routine `cargo update`; the rustls 0.21 copy under
`tiberius` is unaffected and unchanged.

### Breaking

* **A misspelt operation name now fails at load.** `when.ops`, `filter.include_ops` and
  `filter.exclude_ops` are checked against rustcdc's `Operation` parser. A configuration
  carrying `"deletes"` or `"upsert"` loaded before and now fails, naming the rule and the
  field. It was never doing what it looked like — in `include_ops` it dropped every event, in
  a `when` block it disabled the rule — so this converts a silent misconfiguration into a
  startup error.
* **`TransformActionConfig::Filter` gained `exclude_ops`.** `rustcdc-server` is
  `publish = false`, so this is internal; struct literals that do not use
  `..Default::default()` need the field, which defaults to empty — the previous behaviour.

Nothing in the `rustcdc` library's public API changed incompatibly. The new serde `default`
attributes only widen what deserializes, and the `default_*` constructors are additive.

### Migrating

Load your configuration once with `rustcdc validate-config` before upgrading the running
process. If it passes, there is nothing to do.

If it names a rule and an operation field, the name is not one rustcdc recognises. The accepted
set is the [operation types](https://hupe1980.github.io/rustcdc/docs/concepts/#operation-types)
table — `insert`, `update`, `delete`, `read`, `schema_change`, `truncate`, in any case. Fix the
spelling, and check what the rule was supposed to be doing: if the typo was in `include_ops`,
that rule has been dropping every event it matched.

To replace an `include_ops` list written only to skip an operation:

```toml
# Before — every operation to keep, listed
include_ops = ["insert", "update", "delete", "read", "schema_change"]

# After — the one to drop
exclude_ops = ["truncate"]
```

The two cannot be combined; set one or the other.

## 0.16.0

The Kafka sink grows the three things a compacted, topic-per-table deployment needs —
per-event topic templates, delete tombstones and provenance headers — and the HTTP sink
signs its requests to Standard Webhooks. Several audit findings came out of building them,
all the same shape: a rule enforced in one place and skipped in another.

It is a **breaking** release. See *Breaking* and *Migrating* below.

### Added: Kafka topic templates — one sink, one topic per table

`sink.kafka.topic` accepts `${schema}` and `${table}`, resolved per event:

```toml
topic = "cdc.${schema}.${table}"
```

That is the layout Debezium produces from `topic.prefix`, and what most Kafka CDC consumers
expect. Expressing it before took one `[[sinks]]` block and one `[[pipeline.routes]]` entry
**per table** — plus a producer each — and `validate_route_references` requires each named
sink to be claimed by exactly one route, so the pairs could not be collapsed. A new table
meant a config change and a restart. It is now a single `[sink]` with no routes, and
`[[pipeline.routes]]` goes back to being an override for the unusual cases. A literal topic
behaves exactly as before.

**One parser, three call sites.** Config validation, preflight and the hot path must agree
about a topic name, and they run at three different times; a rule enforced in only one is a
name that passes startup and is rejected by the broker mid-stream. `crate::topic` holds the
parser, the renderer and the character policy.

**`${op}` is deliberately not a placeholder.** Splitting a table's inserts, updates and
deletes across topics destroys per-key ordering — a consumer replaying them sees a delete
before the insert it follows. Refused at parse with that reason, because a warning would be
read after the topics existed.

**Identifiers Kafka cannot spell.** `[sink.topic_naming] invalid_characters` chooses between
`reject` (default — the event dead-letters, or halts when no `[dlq]` is configured) and
`replace`, as Debezium does. `reject` is the default because a topic name is a published
interface.

`replace` carries the hazard that is the reason it is a choice: `my table` and `my_table`
both render to `my_table`, interleaving two change streams under keys unique only per table.
**That is detected rather than allowed** — the second table to reach an already-claimed name
halts, naming both. Merges the template itself expresses (a literal topic, or
`topic = "cdc.${schema}"`) are not collisions.

**`${schema}` against an event with no schema** is an error, not an empty segment: dropping
it would produce `cdc..orders`, a legal Kafka name that looks deliberate.

**Preflight still fails at startup, for the tables knowable then.** A template has no finite
topic set, so preflight renders it against `snapshot_tables`,
`incremental_snapshot.tables` and the *concrete* entries of `table_include_list` — that list
takes globs, so `public.*` is excluded rather than rendered into `cdc.public.*`. Each sink
gets only the tables its own routes send it, first match wins, so a named sink does not fail
startup demanding a topic for a table routed elsewhere. A named table that cannot be rendered
is a startup warning, not a failure. Topics are **not** auto-created.

**Schema registry.** A registry-backed codec derives its subject from the topic name and is
built once at startup, so a templated topic with `subject_name_strategy = "topic_name"` (the
Confluent default) or `"topic_record_name"` is rejected at load — every schema would
otherwise register under the literal `cdc.${schema}.${table}-value`. Use `record_name`, which
a topic-per-table layout wants anyway.

### Added: Standard Webhooks request signing for the HTTP sink

`[sink.http.signing]` signs every outgoing request to the
[Standard Webhooks](https://www.standardwebhooks.com/) specification — the one behind
Zapier, Twilio, Lob, Mux, ngrok, Supabase, Svix and Kong — so a receiver that already
verifies webhooks from any of those verifies these with the same library.

```toml
[sink.signing]
scheme        = "ed25519"                              # ed25519 | hmac_sha256
key           = { env = "WEBHOOK_SIGNING_KEY" }        # whsk_… | whsec_…
previous_keys = [{ env = "WEBHOOK_SIGNING_KEY_OLD" }]  # optional, for rotation
```

`bearer_token` proves the sender holds a secret. It does not prove the body is unaltered,
and it is replayable by anyone who captures a request or reads a proxy log. A per-request
signature over `{id}.{timestamp}.{payload}` does both. **ed25519 (`v1a`) is recommended over
HMAC (`v1`)**, as the specification recommends: the receiver holds only the public half, so
a compromised receiver cannot forge events back — verifying and forging are the same
capability with a shared secret.

**Two properties are the whole contract, and getting either backwards fails quietly.**

`webhook-id` is **stable across retries**, because it is the receiver's deduplication key
and at-least-once delivery *will* redeliver. It reuses the sink's existing content-derived
idempotency key, which already had exactly that property, and is sent as `Idempotency-Key`
too so the two cannot drift.

`webhook-timestamp` is **regenerated per attempt**, and each attempt is therefore signed
afresh. The timestamp is inside the signature and receivers reject one outside their
tolerance — five minutes is the usual recommendation — so a signature frozen at the first
attempt would have every retry past that rejected as a replay, while this sink's retry
budget runs to minutes. The specification says the same: *"every time an attempt is retried
the timestamp of the attempt is updated."*

**Key rotation is zero-downtime.** `webhook-signature` is a space-delimited list and every
configured key signs every request, so a receiver holding either the old or the new key
finds one it can verify.

**Two limits, stated rather than glossed.** This is *signature*-compatible, not
*payload*-compatible: the spec recommends a `{type, timestamp, data}` body and this sink
sends whatever `sink.http.codec` produces, because the codec is the operator's choice and a
CDC envelope is not an application event. And the sink batches, while the spec is written
for one event per request — so the batch is the message, and `webhook-id` identifies the
batch rather than an individual row change.

Correctness is pinned by the specification's **published test vector**, not by a round-trip
against our own verifier: a round-trip would pass just as well with the delimiter, the
base64 alphabet or the key decoding all wrong.

A key carrying the wrong scheme's prefix is refused at load — an ed25519 private key is a
perfectly valid HMAC secret, so the mistake would otherwise sign happily and produce
requests no receiver on earth could verify. A `whpk_` public key gets its own message. And
`signing.key` must be a deferred `{ env = … }` reference, the rule `bearer_token` already
followed; it matters more here, because a leaked signing key lets anyone forge events *as
this pipeline*.

### Added: `rustcdc webhook-keygen`, and the public key is no longer unreachable

Two gaps in the signing support above, both of the same kind — *what can an operator not
find out that they need?*

**Minting a key.** The encoding is the part that goes wrong, and every way of getting it
wrong fails late: `openssl genpkey` emits PEM, most libraries export the 64-byte expanded
ed25519 keypair rather than the 32-byte seed, and `head -c 32 /dev/urandom | base64` yields
a secret with no prefix — which is *accepted*, so the mistake stays invisible until a
receiver cannot verify. `parse_key` has a specific error for each of those, which is the
wrong end of the problem; `webhook-keygen` is the right end. Key material comes from
rustls's CSPRNG, already installed process-wide — no `rand` dependency was added, keeping
the project's one-secure-random-source rule.

**Reading the public key back.** `sink.http.signing.key` holds the *private* seed, so an
operator who chose ed25519 had no way to obtain the `whpk_…` half the receiver needs —
not from the config, not from the CLI, not from a running instance. `webhook-keygen` prints
it, and the HTTP sink now logs it at startup, so it is recoverable from any running
pipeline. It is not a secret; publishing it is the point.

### Added: CDC provenance headers on every Kafka record

Every record the Kafka sink publishes now carries `__rustcdc.op`,
`__rustcdc.source.schema`, `__rustcdc.source.table`, `__rustcdc.source.name`,
`__rustcdc.source.offset` and `__rustcdc.source.ts_ms`, controlled by `sink.kafka.record_headers`
(`cdc`, the default, or `none`).

Named `record_headers` rather than `headers` because `sink.http.headers` already means a map
of user-supplied *request* headers that may carry credentials, and both sink configs flatten
into `sink.*` — a shared name would put two unrelated meanings at one config path, and
`redaction.rs` keys a rule on exactly that path.

The body carries all of it too, so these are not new information — they are what makes it
*reachable*. Filtering a topic for one table's deletes, triaging a backlog with
`kafka-console-consumer`, or computing lag from the source commit time each meant
deserialising every payload. The field set is the one the CloudEvents codec already
publishes as `cdcop`/`cdctable`/`cdcschema`/`cdcsource`/`cdcoffset`, and the `__rustcdc.*`
namespace matches the dead-letter headers, so the deployment sees one vocabulary rather than
three.

**Tombstones carry them too, and that is why the default is on.** A tombstone has a key and
a null value, so without headers nothing on the record names the table it came from, the
operation that produced it, or the log position it corresponds to. On a topic-per-table
layout the topic name recovers the table; on a single topic — the default — nothing does.
Debezium tombstones have exactly this problem, and the feature added in this same release
would have inherited it.

An absent schema is **omitted** rather than sent as a null or empty value: a null header
value is a third state on the wire nobody asked for, and an empty one is indistinguishable
from a schema genuinely named `""`. Source-supplied identifiers truncate at 512 bytes — far
above any database's identifier limit — because the alternative is the broker rejecting the
whole record over a diagnostic field.

This also closed an inconsistency: the Kafka *dead-letter* target has published triage
headers since it was written, with the rationale spelled out in its own module. The data
path published none.

### Added: delete tombstones

A delete is now followed by a **tombstone** — the same key with Kafka's null value —
controlled by `sink.kafka.tombstones_on_delete` (default `true`, matching Debezium's
`tombstones.on.delete`).

Before this, a delete emitted one record carrying the before-image and nothing ever removed
the key. On a `cleanup.policy=compact` topic every row ever deleted stayed in the log
forever, and a consumer rebuilding state saw the delete but never saw the key disappear.

**A tombstone is a statement about a row key**, so it is emitted only when the codec produced
one — `output.key.is_some()`, a single condition rather than a list of operations. That
excludes the three cases where a tombstone would destroy data rather than prune it:
`op = "truncate"` and `op = "schema_change"`, both keyed by the qualified table name, where
a tombstone would compact away the marker itself; and a table with **no primary key**, where
every event shares the `schema.table` key. Testing `event.op` and `primary_key_values()`
separately would reach the same answer today and drift the moment a codec derives keys some
other way.

The third case is worth more than a suppression: such a table cannot be consumed from a
compacted topic *at all*. The sink logs that once per table and counts it in
**`rustcdc_sink_kafka_unkeyed_deletes_total`**, which is the alertable signal — every
increment is a key a compacted topic will never reclaim.
`rustcdc_sink_kafka_tombstones_total` counts the successful ones and is deliberately *not*
alertable alone, because zero is normal for a pipeline with no deletes.
`RUSTCDCKafkaDeleteCannotBeTombstoned` ships with the rules.

**Ordering, durability and transactions are settled by placement.** The tombstone carries
the delete's key and therefore its partition, and enters the same send window immediately
after, so it cannot overtake the delete. That window means the batch's flush covers both and
the checkpoint cannot advance past a delete whose tombstone is missing; emitting from inside
`SinkBinding::send_event` also puts it on the same side of
`runtime.sink_flush_interval_events`. Under `effectively_once` the pair lands in one producer
transaction because the barrier opens it around the whole batch. And a tombstone cannot fail
`runtime.max_event_bytes` when its delete did not.

One case needs explicit handling, and exists only because the tombstone is the *second*
record. `classify_krafka_error` maps `MessageTooLarge`, `InvalidRecord`, `Serialization` and
`Compression` to `SinkPoisonRecord`, which is dead-letterable — right for a record, wrong
here, because by then the delete is already in the send window. Quarantining would advance
the checkpoint past a delete that reaches the topic with nothing behind it, invisible to
every counter. A terminal tombstone failure is therefore escalated to `Unrecoverable` and
halts; retriable failures pass through untouched.

Kafka only: a null value in a JSONL file or an Iceberg table is a malformed row, not a
deletion marker.

### Fixed: a comment claimed the Kafka sink awaited every acknowledgement

`linger_is_not_charged_per_record_at_the_default` carried a doc comment asserting that the
sink "awaits each record's broker confirmation before returning from `send_encoded`" and
that "a batch never accumulates across calls". That was true before `send_encoded` began
pipelining into `SendWindow`, and `KafkaSinkConfig::linger_ms` has documented the change
ever since — *"That advice no longer applies."* This comment did not, and a design proposal
for the feature above built its durability argument on it before the contradiction was
caught. Corrected, with the history kept so the next reader does not have to rediscover it.

### Moved to the library: "is this failure the record's fault?"

`rustcdc::core::Error::is_record_attributable()` is new, and `rustcdc-server`'s
`AppError::is_dead_letterable` now delegates to it instead of spelling the rule a second
time as `matches!(err, ValidationError(_))`.

This is a crate-boundary fix. `ARCHITECTURE.md` says everything that decides correctness
lives in the library, and this decides whether it is sound to advance the durable position
past an event that was never delivered — the one decision in a CDC pipeline that destroys
data silently when it is wrong. The library offered embedders `Error::kind()`, which returns
`ErrorKind::Terminal` for *both* halves of the distinction: "this row is malformed" and
"your credentials are wrong" are equally permanent and want opposite handling. An embedder
writing their own quarantine path had no way to tell them apart, and the library's own
documentation warns that conflating them is how a dead-letter queue becomes the data loss it
exists to prevent.

It is a **second axis**, not a new `ErrorKind` variant: `kind()` answers "should I retry?",
and every terminal error gives the same answer there. Splitting `Terminal` in two would put
two questions in one enum.

The move widened the rule slightly and narrowed it once, both deliberately.
`SerializationError` is now attributable — serialising an event is a pure function of the
event, and one unserialisable row should not halt a pipeline. `TransformError` is **not**,
which was the closest call: a transform can fail because this row holds a value it cannot
handle, or because the rule itself is broken and every following event will fail the same
way. Nothing in the error distinguishes them, an ambiguous failure must not be quarantined,
and `pipeline.transform_error_policy` is where that choice already belongs.

### Removed: `impl SinkAdapter for KafkaSink`

Found while adding tombstones, and dead: nothing ever built a `BoxedSink` from a bare
`KafkaSink`, because the router holds `SinkBinding`s. Had anyone reached for it, its `send`
was wrong three times over — it serialised the event as JSON directly, ignoring the sink's
configured codec; it passed an **empty** message key, which Kafka partitioners hash like any
other key, pinning every event of every table to one `murmur2("")` partition, the exact
defect `SinkBinding::send_event`'s key fallback exists to prevent; and it published no
tombstone after a delete.

A correct Kafka send needs the codec, and the codec lives in `SinkBinding`. The impl that
suggested otherwise is gone rather than repaired, so reaching for it is now a compile error
instead of three silent wrongs. The other sinks' `SinkAdapter` impls are unaffected.

### Changed: the Kafka sink's tests moved to `sink/kafka_tests.rs`

`sink/kafka.rs` passed the per-file line budget `tests/architecture.rs` enforces. Same split
`config/loader_tests.rs` made, same `#[path]` wiring, so `super::` still reaches the sink's
private items and nothing had to be widened to be testable.

### Fixed: sink validation ran only for the default `[sink]`

`KafkaSinkConfig::validate`, `IcebergSinkConfig::validate` and the HTTP sink's rules were
reached only through `config.sink`. A named `[[sinks]]` entry or a fan-out child skipped all
of them, so `ack_timeout_ms = 0`, an out-of-range compression level, `verify_tls = false` or
a plaintext `http://` endpoint was rejected in one position and accepted in another — failing
later at sink construction, after the source had connected. Every sink is validated now, and
the error names the block it came from (`sinks.warehouse.kafka.topic`, `sink.sinks[1].http.url`).

### Fixed: every other Kafka topic was checked only for emptiness

`dlq.topic`, `state.backend.kafka_topic.topic` and both admin Kafka topics accepted any
non-blank string, so a name the broker would reject — a space, a `#`, 300 characters, `..` —
loaded cleanly and failed on first use. For the DLQ that is the worst moment: the
dead-letter path runs during an incident. All four now use the same rules as
`sink.kafka.topic`.

### Fixed: `docker/Dockerfile.example` pinned a Rust below the MSRV

`FROM rust:1.92-bookworm`, against a workspace `rust-version` of `1.94.1` — so the example
could not build the crate it demonstrates. CI derives its own toolchain from the manifest and
the main `Dockerfile` tracks it by hand, but nothing compared the two, so this drifted
silently. The gate now asserts every Rust pin in every Dockerfile equals `rust-version`.

### Fixed: a non-ASCII column name panicked the DDL parser

`ALTER TABLE public.kunden ADD COLUMN kundennummerü VARCHAR(10)` panicked the poll loop.

DDL arrives *from the database* — a MySQL binlog query event, a PostgreSQL event trigger — so
the statement is whatever an operator actually ran, and accented or dotless-i identifiers are
ordinary in German, Turkish, Nordic and Spanish schemas. Three sites took a byte offset from an
uppercased copy of the statement and used it to index the statement itself:

* `strip_optional_keyword` split at `"IF NOT EXISTS".len()` without checking the index was a
  character boundary. `kundennummer` is 12 bytes, so `ü` occupies 12..14 and byte 13 is inside
  it;
* `RENAME COLUMN` searched for `" TO "` in an uppercased copy. `ı` is two bytes and folds to a
  one-byte `I`, so every offset past it was one byte short — landing inside the character;
* `extract_primary_keys` located `PRIMARY KEY` the same way, so a key list following such an
  identifier was read from the wrong offset.

The first two panic; the third returns the wrong columns, which is quieter and worse. All
three now search the original case-insensitively (`find_ascii_ci`, `strip_prefix_ascii_ci`)
and split with `split_at_checked`. Four regression tests, each verified against its planted
defect.

### Fixed: the idempotency fingerprint was 64 bits, and a match is irreversible

`fingerprint_event_transient` returned a `u64`, and `EventIdempotencyGuard` keyed its window
on it. A match there does two things that cannot be undone: the event is dropped and the
checkpoint advances past it. So a hash collision is not a degraded answer — it is the exact
silent data loss the guard exists to prevent, delivered by the guard.

Expected collisions run at about `n · w / 2^64` for `n` events and a window of `w`. At the
default window of 100 000 that is small — but the window is the knob operators are told to
raise when evictions climb, so the exposure grows with careful tuning.

The fingerprint is now **128 bits**, which puts the term out of reach and lets the window be
sized for replay distance alone. Both halves come from independently-seeded `AHasher`s fed by
a **single** traversal, so the JSON walk still happens once. The test pins the *entropy*, not
the type: the regression worth catching is a `u128` filled only in its low half.

### Added: `reselect_unavailable_columns` for PostgreSQL

PostgreSQL never writes an **unchanged** out-of-line (TOASTed) value to the WAL, so an
`UPDATE` that does not touch such a column emits an event without it. rustcdc has always
reported that precisely — the column is named in `unavailable_columns` and absent rather
than `NULL` — which is correct and leaves every consumer handling partial rows.

```toml
[source.postgres]
reselect_unavailable_columns = true
```

One extra `SELECT` per affected event, keyed on the event's own row key, filling the
after-image and removing the filled columns from `unavailable_columns`. Events without
holes are untouched, and the per-table catalog lookup happens once per stream.

**The recovered values go through the same projection as the snapshot path**, so they are
byte-identical to what pgoutput would have sent. This is not incidental: an ordinary
`::text` cast renders a `boolean` as `true` where the WAL carries `t`, so a sink comparing a
reselected row against a streamed one would see a difference that is not there.

**Off by default**, because the value is read *now* rather than at the event's LSN. The
window is narrow — PostgreSQL withholds the value precisely *because* the statement did not
modify it, so only a later transaction can falsify it — but it is not closed.

Two behaviours are deliberate and tested against a live server: a row deleted before the
reselect runs leaves the columns **absent** rather than `NULL`, and `before` holes are never
filled, since reading the row now cannot recover what a column held beforehand. A reselect
that cannot run never fails the pipeline.

### Fixed: `effectively_once` was decided by `[sink]` alone

The same shape as the entry above, on the rule where it costs the most. `validate_delivery_contract`
read `config.sink` and nothing else, so three configurations loaded cleanly and delivered
at-least-once under the stronger contract's name:

* **A routed `[[sinks]]` entry that cannot honour it.** `delivery_contract = "effectively_once"`
  with a transactional Kafka `[sink]` and a `file_jsonl` named sink behind a
  `[[pipeline.routes]]` rule. Every event routed to that sink lost the guarantee; nothing
  reported it at startup or afterwards.
* **Two transactional Kafka sinks.** One transaction cannot span two producers, and
  `BuiltRouter::transaction_handle` already declines to pick — it is `None` when a second
  exists. A `None` handle builds a *separate* producer for the checkpoint, which then commits
  outside either transaction: precisely the window the contract exists to close. The
  binding's own doc comment said the loader rejected this. It did not.
* **Fan-out**, even with every child a transactional Kafka sink. The children are erased to
  `BoxedSink`, so no child's producer is reachable and no transaction spans them. The
  capability test asked whether *all* children were capable and answered yes;
  `BuiltSink::transaction_handle` returned `None` regardless. That comment, too, claimed a
  rejection that was not implemented.

All three are rejected at load now, naming the offending sink the way the operator wrote it
(`sinks.audit`, not "the file sink") and naming the setting that would fix it.

### Fixed: the documented Snowflake exception could not be configured

`delivery_contract = "effectively_once"` with a Snowflake sink — the configuration the sink's
own documentation describes, reaching exactly-once through the channel offset token with no
Kafka anywhere — failed at load with *"missing idempotent delivery and transactional
checkpoint barrier coupling"*, naming a capability that sink has.

The cause was the model rather than a missing arm. The contract was tested by asking two
yes/no questions — idempotent delivery? transactional barrier? — and requiring both. A Kafka
sink in **idempotent** mode and a Snowflake sink answer that pair identically, yes and no,
yet one reaches the contract and the other does not. No combination of the two flags
separates them.

The question that has an answer is *which mechanism*: a Kafka transaction, or a
destination-side offset token. Only the first constrains the state backend, so the
`kafka_topic` requirement now hangs off the mechanism instead of off the contract, and a
pure-Snowflake pipeline is no longer asked for a Kafka cluster it does not use.

### Fixed: nothing checked `/metrics` for a duplicate metric family

The body is seven independently-built blocks concatenated — the library's runtime renderer,
the recoverable-error and sink renderers, the SLO block, the auth block, the audit counter
and snapshot progress. Prometheus and OpenMetrics both allow exactly one `# HELP`/`# TYPE`
per family, and `PrometheusTextEncoder` tracks that — but only within one encoder instance,
and three of those blocks never touch the encoder; they `push_str` their headers directly.

So the invariant that spans the document had no guard, and its failure mode is not subtle:
a strict parser rejects the **whole** scrape, so every metric disappears at once. The blocks
are disjoint today and a test now keeps them that way, asserting against the real assembled
body rather than a reconstruction of it — the handler and the test call the same
`AdminState::metrics_exposition`.

### Fixed: a topic-resolver fast path that was documented but never written

`TopicResolver`'s doc described "a single-entry fast path … two string comparisons and an
`Arc` clone, with no hashing and no allocation", and the method directly beneath it described
the opposite — "a cached hit costs one hash". There was no fast path. It exists now, because
the access pattern the comment described is the real one: a transaction touches one table
many times before it touches another.

### Fixed: three documentation links pointed at a site that does not exist

`https://hupe1980.github.io/rustcdc-server/docs/…` in two production doc comments and one
test. The site is served from `/rustcdc`. The `EffectivelyOnce` doc comment they sat in was
also still describing the **superseded** ordering — "the transaction commits before the
checkpoint, so a crash in between replays the batch" — which is the window the current design
removed by writing the checkpoint inside the transaction.

### Changed: the policy gate checks `concepts/` when it is present

The architecture notes are gitignored, so they are absent in CI and nothing had ever
validated them. They had rotted accordingly: three references to a `site/content/library/`
directory that does not exist under that name, in the notes that define the rule about
documentation rotting. The markdown link check now covers them when the directory is there,
skipping the "target is gitignored" test that is normal for a local-only tree.

### Breaking

* **`sink.kafka.topic` is parsed, not taken literally.** A topic containing `${` must now be a
  valid template. Existing literal topics are unaffected — `${` is not legal in a Kafka topic
  name, so no working configuration can contain one.
* **A literal `topic` is now validated at load**: length (Kafka's 249-character limit), the
  reserved names `.` and `..`, and the legal character class `[a-zA-Z0-9._-]`. A topic the
  broker would have rejected on first send is rejected at startup instead.
* **Named `[[sinks]]` and fan-out children are validated** — Kafka, Iceberg and HTTP alike —
  so a configuration that loaded and then failed at sink construction now fails at load. The
  failure is the same one, reported earlier and with a path that names the sink.
* **`dlq.topic`, the Kafka state topic and both admin Kafka topics are validated as Kafka topic
  names.** A name the broker would have rejected now fails at load.
* **`sink::build_binding` takes a `SinkBuildContext`** instead of a bare `max_event_bytes`.
  `build_binding(&cfg, 1 << 20)` becomes `build_binding(&cfg, &SinkBuildContext::new(1 << 20))`.
* **`KafkaSink::send_encoded` takes `(&Event, &str topic, key, value)`.** The topic is a
  per-event value once it is a template, and the event supplies the record headers; there is
  deliberately no header-free variant. `BuiltSink::send_encoded` takes the `&Event` alongside
  the bytes and resolves the topic itself.
* **Every Kafka record carries `__rustcdc.*` headers** (~90–140 bytes), tombstones included.
  Set `record_headers = "none"` to restore the old shape.
* **Deletes now produce two Kafka records.** A consumer counting records per delete, or a
  non-compacted topic sized on one record per event, sees the difference. Set
  `tombstones_on_delete = false` to restore the old shape.
* **`KafkaSink::build_send` takes `Option<Bytes>`**, where `None` is a tombstone.
  `Some(Bytes::new())` remains a zero-length value, which compaction preserves — the two are
  not interchangeable.
* **`delivery_contract = "effectively_once"` is checked against every routed sink**, allows at
  most one transactional Kafka sink, and rejects fan-out. A configuration doing any of those
  loaded before and delivered at-least-once; it now fails at load, naming the sink. If you
  relied on the old behaviour you were not getting the contract — `at_least_once` is the
  honest spelling of what was actually happening.
* **`delivery_contract = "effectively_once"` with a Snowflake sink now loads.** It was
  rejected before, which was the defect; no configuration breaks, but a previously impossible
  one becomes valid.
* **`DeliveryContract::is_satisfied_by` takes `(SinkDeliveryGuarantee, bool)`** instead of two
  booleans, and `requires_idempotent_delivery` / `requires_transactional_checkpoint_barrier`
  are gone. The pair could not distinguish an idempotent Kafka producer from a Snowflake
  channel. `rustcdc-server` is `publish = false`, so this is internal.
* **`fingerprint_event_transient` returns `u128`** instead of `u64`. Callers that stored or
  compared the value need the wider type; it was never stable across restarts, so nothing
  persisted can be affected. `fingerprint_event_stable` is unchanged.
* **`PostgresSourceConfig` gained `reselect_unavailable_columns`.** Struct literals that do
  not use `..Default::default()` need the field; it defaults to `false`, which is the
  previous behaviour.

### Migrating

Most new rejections need no action: they are names or settings the broker or the sink would
have refused anyway, moved from first use to startup. If one fires, the message names the
field and the block.

**One class is different and worth reading before you upgrade.** The `effectively_once`
rules reject configurations that previously *ran* — a routed sink that cannot carry the
contract, a second transactional Kafka sink, a fan-out sink. Nothing downstream refused
those; they ran and delivered at-least-once while reporting the stronger contract. So the
upgrade turns a silent guarantee failure into a startup error, and the fix is a decision
rather than a typo:

* if the guarantee is what you need, route through a single transactional Kafka sink (or a
  Snowflake sink) and keep `effectively_once`;
* if the extra destinations matter more, set `delivery_contract = "at_least_once"`, which
  is what the pipeline was already delivering.

To adopt topic-per-table, replace the per-table `[[sinks]]` / `[[pipeline.routes]]` pairs with
one sink:

```toml
# Before — one pair per table, repeated
[[sinks]]
name    = "t_subject"
type    = "kafka"
brokers = "broker:9092"
topic   = "cdc.public.subject"

[[pipeline.routes]]
table_pattern = "*subject"
sink          = "t_subject"

# After — one sink, every table
[sink]
type    = "kafka"
brokers = "broker:9092"
topic   = "cdc.${schema}.${table}"
```

The topics must already exist; preflight will name the missing ones at startup. If the sink uses
a registry-backed codec, set `subject_name_strategy = "record_name"` on its registry.

## 0.15.0

Two changes, and one of them is a repository move.

`rustcdc-server` is now a workspace member of this repository rather than a separate project.
The library and the binary already could only be released together and tested against each
other; keeping them apart meant two CI configurations, two `deny.toml` policies, two
documentation sites and a cross-reference between them that could only ever be a bare URL. A
single-crate fix now lands in one pull request instead of two plus a version bump.

The other change fixes a health verdict that reported the opposite of what was happening.

It is a **breaking** release. See *Migrating* below.

### Fixed: an idle source was reported as stalled

`HealthVerdict::Stalled` is the one alertable verdict, and any pipeline that delivered at least
one event and then went quiet for 30 seconds reported it — with the reason
*"the poll loop is blocked, not idle"*, which was precisely backwards.

`last_poll_at_ms` was written in `deliver_buffered_batch`, **after** its early return on an
empty batch, so it recorded "the last poll that produced events" while its own documentation,
the runbook and the stall check all read it as "the last poll". On an idle source every poll
legitimately returns empty, so the field froze at the last event while the loop kept turning on
schedule.

It is now stamped by `poll_event_batch` on **every** return — empty batches and errors included
— which is what makes it a liveness signal for the loop rather than a traffic counter. A source
that fails fast in a retry loop is a pipeline in trouble, but it is not a blocked poll loop, and
saying so sent an operator to the wrong place.

A second field, `last_delivery_at_ms`, carries what the old one actually measured. It is
recorded on the local clock at delivery rather than taken from the source's own timestamp, which
is subject to clock skew and absent on sources that do not stamp events.

### Fixed: `Idle` was unreachable after the first event

The fall-through was `Some(_) if total_events_polled > 0 => Healthy`, with no notion of recency,
and neither field resets within a run. One delivered event therefore pinned the verdict to
`Healthy` for the life of the process, so `Idle` was reachable only by a pipeline that had never
delivered anything — the state it is least useful for. It now compares `last_delivery_at_ms`
against the same threshold the stall check uses, so a pipeline that delivered a million rows
this morning and has been quiet since lunch reports `Idle`, which is the distinction the verdict
exists to make.

### Fixed: a runtime nobody polls reported `Idle`

With `last_poll_at_ms` at `None` the poll-loop check did not run at all, so a runtime that was
started and then never polled — a wedged supervisor, a task that panicked before its loop —
reported `Idle` indefinitely. It now falls back to `started_at_ms`.

### Fixed: one stalled pipeline logged ten warnings a second, forever

`rustcdc-server` logs the health verdict only when it changes. `Stalled` carried a `reason`
string with the elapsed milliseconds inside it, so `PartialEq` on the whole verdict was never
true twice in a row for one continuous stall: the guard never matched, and every health tick
emitted a fresh WARN — at the poll rate, indefinitely, with `previous="stalled"` in the line,
the code believing it was reporting a transition into a state it was already in. Observed in the
field at roughly ten a second on a healthy pipeline.

The volatile detail is now split out of the enum. `Stalled` carries a `StallCause` — a stable,
`Copy`, low-cardinality discriminant — beside the prose, and `HealthVerdict::change_key()` is
the identity a change-detecting caller compares. A stall logs once on entry and once on
recovery; a stall that changes *cause* logs again, because that is a different problem with a
different owner.

### Changed: an ordinary multi-crate workspace

The root `Cargo.toml` is now a **virtual manifest** and every crate lives under `crates/`:

```
crates/rustcdc          the library, published to crates.io
crates/rustcdc-server   the server binary and container image (publish = false)
crates/xtask            crash-worker binaries the process-crash suites spawn
```

The library used to be the workspace root *and* a package, which is legal and was a
mistake. `cargo package` collects everything beneath the package root that git does not
ignore — for a workspace root that is the entire repository, so the published `.crate`
carried the server, its fuzz corpus, the demo stack and the CI scripts, held back only by
a hand-maintained `exclude` list that had to grow with every new top-level directory. A
crate in `crates/` collects its own directory and nothing else, and the exclude list is
gone.

Shared metadata moved to `[workspace.package]`, so the version, edition, MSRV and licence
are declared once and inherited. `xtask` was still on edition 2021 with an MSRV of 1.80
and now follows the workspace like everything else.

### Added: `[workspace.dependencies]`

Shared dependencies are declared once at the root. The members had drifted — the library
on `base64 0.23` and `criterion 0.8`, the server on `0.22` and `0.7` — so one workspace
resolved two copies of each, and `deny.toml` had been told to tolerate the duplicate
rather than fix it. A member still narrows with `default-features = false` and adds the
features it needs; it cannot pick its own version.

The internal dependency now carries a version alongside its path
(`rustcdc = { path = "crates/rustcdc", version = "0.15.0" }`), which is what
`cargo publish` requires and what stopped `cargo deny` reporting it as a wildcard — the
bans check was failing outright.

### Fixed: the published crate would have shipped without its licence texts

Found by the new packaging job, on the commit that moved the crate. `license = "MIT OR
Apache-2.0"` is an SPDX expression, not a grant, and `cargo package` cannot collect a file
from above the crate directory — so the move silently left both texts behind while the
metadata went on naming them. Every published crate now carries its own copies, and the
policy gate fails if they differ from the repository's.

### Fixed: two Prometheus renderers, three ways apart

The library and the server each rendered the runtime metric families from a
`RuntimeAdminSnapshot`. Two implementations of one surface, and they had drifted in every
direction available to them:

- **The same signal under two names.** The replication slot lag was
  `rustcdc_replication_slot_lag_bytes` in the library and
  `rustcdc_runtime_replication_slot_lag_bytes` in the server — and
  `monitoring/rustcdc_slo_alerts.yml` referenced **both**, so whichever binary you scraped,
  one of the two rules could never fire. That is the signal whose unbounded growth ends in
  a full `pg_wal` volume on the primary.
- **Two families the server never emitted.**
  `rustcdc_runtime_idempotency_evictions_total` and
  `rustcdc_runtime_idempotency_unidentifiable_total` existed only in the library, while the
  configuration reference told server operators to watch the first.
- **Different label sets.** Every library family carries `source_type`; the server's
  carried none, so a dashboard or rule written against one did not port to the other.

The server's renderer is **deleted**. `rustcdc::core::write_runtime_metrics_prometheus` is
now the only one, so the two cannot disagree — a structural fix rather than a test
asserting that two implementations agree.

Server metrics therefore gain a `source_type` label and the two missing families. PromQL
label matchers select a subset, so existing rules such as
`rustcdc_runtime_health{verdict="stalled"} == 1` keep working unchanged.

### Fixed: the alert-rule guard could pass by reading its own tombstone

`every_alert_rule_references_a_metric_the_server_emits` answered "does this name appear in
a source tree", which is weaker than it looks: a name in a comment, in dead code, or in a
test assertion counts. The regression assertion pinning the *removal* of the divergent
metric spelling put that spelling straight back into the scanned corpus — so an alert rule
referencing the dead name resolved against the assertion forbidding it, and the check
passed.

The runtime families are now taken from **rendered output** — a fully populated snapshot
driven through the real renderer — and the source scan that still covers the sink, DLQ and
admin families skips comments and inline test modules. Two unit tests pin the scanner
itself, because getting that wrong in the other direction silently under-reports what the
server emits: an early attempt cut every file at its first `#[cfg(test)]`, which in
`admin/mod.rs` is a test-only helper 1 500 lines above the admin metrics.

### Changed: the landing page covers both artefacts

The documentation site presented only the server. The hero, every call to action and the
structured data named `rustcdc-server`, so a reader arriving for the crate found no
mention of it — no `cargo add`, no link to the library guide, nothing in the JSON-LD for
anything that reads it. The landing page now opens with the choice between the two
surfaces, each with the one command that starts it, and the two documentation sections
cross-link so a reader who landed in the wrong half can cross over.

### Fixed: documentation describing a defect that had been fixed

The API guide still said `auto_register = false` was "silently ignored" by the JSON Schema
and Protobuf encoders and that the later `register_schema` call "cannot be prevented".
Both stopped being true with schemreg 0.5, which this release adopts: the encoders resolve
through `SchemaResolution::LookupOnly` and write nothing. The page now documents the
supported read-only producer configuration instead of the workaround it replaced.

Also corrected: the library runbook's "rustcdc ships no binary", which was accurate for
the crate and misleading for the repository — `rustcdc-server` is exactly the wrapper that
note tells embedders to build. Stale source paths (`src/…` → `crates/rustcdc/src/…`) and
two GitHub links broken by the move are fixed throughout.

### Changed: `xtask` is a task runner again

`crates/xtask` held four crash-worker binaries the process-crash suites spawn, no
dispatcher and no alias — `cargo xtask` did not work at all. The name promised a
build-automation entry point that did not exist and sent anyone looking for one to the
wrong place.

It is now `crates/crash-workers`, which is what it is, and `crates/xtask` is a real task
runner reached through `cargo xtask`. It lists every gate with a line on what it is for,
runs from any directory, and has no dependencies — an automation entry point you reach for
when the build is already broken should not need one.

Checks whose correctness depended on shell-tool dialects move into it. `profile-check` is
the first, and it exists because the awk version was a GNU-only construct that BSD awk
rejected outright: on macOS the program aborted, `|| true` swallowed the failure, and the
gate reported success having read nothing. It is now compiled, and carries the tests the
shell version could not — including one that plants the exact violation it missed.

The rest of `scripts/` stays shell, which is what it is good at, and CI keeps invoking it
directly: routing eight image pre-pulls through a `cargo build` would buy nothing.

### Changed: one CI workflow, and a release ordered by reversibility

There were three workflows and no ordering between them. `ci.yml` tested the library,
`server-ci.yml` tested the server, and `publish-container.yml` pushed the container image
on a tag **with no dependency on any test job at all** — a tag shipped an image whether or
not anything had passed. The two publish workflows then raced on the same tag.

None of it was fixable from three files: **`needs:` cannot name a job in another
workflow.** So `ci.yml`'s crates.io publish could not wait for the server's tests, and
nothing could order the image against the crate. A path-filtered per-crate workflow is
also the wrong shape for branch protection: GitHub leaves a required check pending
forever when its workflow is skipped, so a pull request that touches only one crate would
block on a check that is never coming.

Now:

- **`ci.yml`** validates the whole workspace — the library's matrix, the server's
  (prefixed `server-`), and a new `container-smoke` job that builds the Dockerfile on
  every pull request. Nothing built the image outside a release before, so a broken
  Dockerfile was discovered on the tag.
- **`required-checks-passed`** is the single job branch protection should require. It
  carries `if: always()`, because GitHub reads a *skipped* required check as success.
- **`release.yml`** owns the tag: `verify` → container build → container publish →
  crates.io → GitHub release.

**The release order is by reversibility, and it is the opposite of the obvious one.** A
crates.io version is permanent — it can never be overwritten, the code cannot be deleted,
and `cargo yank` does not delete it either, it only stops new resolution while the number
stays spent. A GHCR package version can be deleted and restored for 30 days. So the image
ships first and the crate last, when everything that could still fail already has not. If
crates.io fails, delete the image and retry the same tag; the reverse order spends a
version number on a mechanical error. This is the ordering `uv` and `ruff` use for the
same dual-artefact problem.

### Added: crates.io trusted publishing

The release holds no long-lived registry token. It exchanges the workflow's OIDC identity
for a short-lived, publish-scoped one via `rust-lang/crates-io-auth-action`, revoked when
the job ends. A trusted-publisher configuration is scoped to the workflow *filename*,
which is the concrete reason the release lives in `release.yml` rather than in `ci.yml`:
pointing it at the test workflow would let any action in the matrix mint a publish token.
The trusted-publisher configuration must name `release.yml` and the `crates-io` environment; the workflow header says so.

### Added: `cargo package` runs on every pull request

`cargo package` is not `cargo build`: it collects the files the `.crate` will contain and
then builds *from that copy*. It is the only thing that catches a crate which compiles in
the repository and not from the registry — a file outside the package root, an
`include_str!` reaching for something `exclude` removed, a `build.rs` input nobody
packaged. Running it only at release time meant discovering that on the tag, with the
version already burned; it now fails the pull request that broke it, and warns before the
`.crate` approaches the crates.io 10 MiB limit.

### Fixed: the release job could publish the wrong version

`cargo publish` had no `-p`, which a virtual workspace root cannot resolve at all, no
`--locked`, and no check that the tag agreed with the manifest — so a `v0.16.0` tag on a
tree declaring `0.15.0` would have published `0.15.0` under it. A crates.io version can
never be reused, not even after a yank. The tag and the manifest are now compared before
the registry token is touched.

### Fixed: a wedged pipeline was never restarted

`/livez` and `/readyz` did not consult the health verdict at all. Both of their conditions
were driven by *errors* — a terminal `InstanceState`, or accumulated poll errors — and **a
poll blocked inside the source produces none.** A TCP connection that was accepted and then
went silent, a database that stopped answering mid-query, a future that never completes:
nothing fails, nothing changes state, `source_consecutive_errors` stays at zero, and
`/livez` answered `200 alive` for the life of the process. The pipeline was dead and every
signal Kubernetes had said it was fine.

That is precisely the failure the health verdict exists to detect — it measures the absence
of progress rather than the presence of failure — and nothing was acting on it.

| `StallCause` | `/livez` | `/readyz` |
|---|---|---|
| `poll_loop_not_turning` | **503** after 120 s | 503 |
| `unconfirmed_source_position` | 200 | 503 |
| `consumer_not_acknowledging` | 200 | 503 |

**The exclusions are the point, and they are why `StallCause` is a stable enum rather than
prose.** Restarting on `unconfirmed_source_position` replays from the same checkpoint and
fails identically while the source keeps retaining log — a crash-loop there makes a full
`pg_wal` volume arrive *sooner*. `consumer_not_acknowledging` means the sink is not
draining, where a restart thrashes against an already-unhealthy downstream. Readiness
excludes no cause because it costs nothing: it takes the pod out of rotation rather than
destroying in-flight work, and a stalled replica reporting itself ready is how a broken
deploy reaches every pod. Its body names the cause (`stalled:poll_loop_not_turning`), which
is what `kubectl describe` surfaces.

An **idle** pipeline is ready and alive. A quiet source is the most common reason for a
pipeline to be producing nothing, and treating it as a fault would take every healthy
deployment out of rotation the moment its database went quiet.

### Added: `/status` reports the verdict

The runbook opens by telling an operator to `curl /status`, and the verdict was not in it —
it was reachable only by scraping `/metrics` and grepping a one-hot gauge, for the single
field that says whether the pipeline is working. `/status` now carries
`health.verdict`, `health.stall_cause` and `health.stalled_for_seconds`, the last being
what decides whether `/livez` is about to restart the pod.

### Added: `health_stall_threshold_ms`

The stall threshold was derived as `max_poll_wait_ms × 6` with a 30-second floor, which
scales *up* with the poll budget and has no ceiling. At `max_poll_wait_ms = 60_000` it is
six minutes — a pipeline could be wedged for six minutes before anything said so, and
nothing could shorten the window.

`RuntimeOptions::health_stall_threshold_ms` (TOML: `runtime.health_stall_threshold_ms`)
states the detection window directly. Unset, the derived default is unchanged.

Two values are rejected at construction and at config load, both guarding the same failure
from opposite ends — reporting a healthy pipeline as stalled: below
`HEALTH_MIN_CONFIGURABLE_STALL_MS` (1 000 ms), where the verdict measures the health-check
interval rather than the pipeline; and at or below `max_poll_wait_ms`, where a merely slow
poll reads as a stall.

### Fixed: the runbook documented a verdict that cannot exist

The server runbook listed a fourth verdict, `degraded`. There has never been one — the
enum has four variants and the gauge has four series — so an operator alerting on
`rustcdc_runtime_health{verdict="degraded"}` would have waited forever. Accumulating
recoverable errors surface as `rustcdc_source_consecutive_poll_errors` and
`rustcdc_runtime_recoverable_breaker_open_consecutive`, and the runbook now says so.

### Added: the signals behind the verdict are observable

The verdict was derived from timestamps nothing exported, so an operator could see *that* it
flipped but never *why*.

| Metric | What it says |
|---|---|
| `rustcdc_runtime_poll_age_ms` | Milliseconds since a poll returned, empty batches included — the poll loop's own liveness |
| `rustcdc_runtime_delivery_age_ms` | Milliseconds since events last arrived. High on its own is a quiet database; **do not alert on it** |
| `rustcdc_runtime_stall_cause{cause=…}` | Which of the three signals fired. Emitted only while stalled, so presence is the condition |

`rustcdc_runtime_health` is unchanged and still one-hot over four fixed series, so
`rustcdc_runtime_health{verdict="stalled"} == 1` remains a complete alert rule. The cause is
what lets it *route*: an unconfirmed source position is a disk-fill risk on the database, a
non-turning poll loop is a process problem, and a consumer that stopped acknowledging is the
embedder's. `monitoring/rustcdc_slo_alerts.yml` now has one rule per cause.

### Fixed: `RuntimeAdminSnapshot` could not deserialise an older snapshot

The type is `#[non_exhaustive]` and documents that fields may be added in minor releases, but
its `Deserialize` did not keep that promise: serde requires a field unless told otherwise,
`Option` included, so every field ever added broke every stored, proxied or replayed snapshot
with a missing-field error. Every additive field now carries `#[serde(default)]`. The identity
fields — `state`, `capabilities`, `health` — are deliberately still required: a snapshot that
cannot say what state the runtime was in is the wrong document, not a document with a gap.

### Changed: schemreg 0.4 → 0.6

Two breaking hops, taken together. The upgrade is worth it for one correctness fix alone.

**Apicurio v3 no longer fabricates schema IDs.** Registry v3 removed the response headers
its v2 client read identifiers from, and the old client fell back to a schema ID of
**`0`** — a valid-looking identifier a producer then stamped on every record. `Schema::id`
is now `Option<SchemaId>`, and rustcdc refuses to encode rather than invent one: Confluent
wire format v0 carries a four-byte id and nothing else, and Avro binary is positional and
untagged, so a consumer resolving a wrong id gets shifted fields and plausible values
rather than an error.

**`auto_register = false` now actually works on the JSON Schema and Protobuf encoders.**
rustcdc's own comment described the gap: schemreg had no lookup-only mode, its resolution
path was `register_schema` unconditionally, and the setting was *silently ignored* by
both. rustcdc worked around it by asserting the subjects existed at construction, which
restored the identity check but could not stop the later registration call. Both encoders
are now built with `SchemaResolution::LookupOnly`, so nothing is registered and the
encoder needs only `Subject:Read` — a read-only producer principal is a supported
configuration rather than something the setting appeared to offer. The identity check
stays, because it is stronger than lookup: it asserts the stored schema is byte-identical
to the one rustcdc will write.

**Confluent wire format v1 decodes.** `decode_wire_format` reports a `SchemaKey`, so a
payload framed with the 16-byte schema GUID that Confluent Platform 8 introduced resolves
through `get_schema_by_key` alongside the classic 4-byte id. Nothing in the configuration
changes; a stream framed by a CP8 serialiser simply decodes.

Breaking, for anyone using these directly:

- `SchemaEncoder` / `SchemaDecoder` are re-exported as `PayloadEncoder` / `PayloadDecoder`.
  They frame already-serialised bytes; the old names implied they serialised a value.
- `ConfluentProtobufEncoder::message_indexes` returns `&[u32]`. A position within a
  descriptor is never negative, and the signed type let the encoder emit a frame its own
  decoder rejected.

### Changed: one workspace, one toolchain, one policy

* **Edition 2024** for both members, with the MSRV at **1.94.1** (the server's floor, set by the
  AWS SDK). `#[no_mangle]` in the WASM guest sample is now `#[unsafe(no_mangle)]`, which is the
  2024 spelling; a guest crate on edition 2021 still writes the old form.
* **One `deny.toml`.** The two policies checked two different graphs against two different
  allowlists — a crate banned for the server was merely warned about for the library, and the
  `all-features = true` that makes the library's optional subtrees visible at all was absent
  from the server's.
* **`cargo fmt --all` and `cargo clippy --workspace`** in CI. Neither had covered both trees.
* **Zola 0.23.** Zola 0.23 removed shortcodes entirely and made every content file a
  Tera template rendered before the markdown parser, with no protection for fenced code
  blocks — so any sample containing `{{` failed the build with a template error in a file
  containing no template (getzola/zola#3263, closed upstream as intended). The site sets
  `skip_content_templating = ["**/*.md"]`, which turns that pass off for all content, and
  the one former shortcode's value is now a literal checked against the manifest by
  `crates/rustcdc-server/tests/architecture.rs` — a stronger guarantee than an indirection that only
  moved where the number was written.
* **The Cargo-profile gate actually runs.** `scripts/ci-policy-gate.sh` used gawk's
  three-argument `match()`, which is a syntax error on BSD awk: on macOS the whole awk
  program aborted, `|| true` swallowed it, and the check printed "passed" having examined
  nothing. It was silently vacuous for every developer on a Mac. Rewritten in POSIX awk,
  and it now scans every member's manifest rather than only the workspace root.
* **One documentation site.** `/docs/` is the server, `/library/` is the crate. The library's
  pages moved from `site/content/docs/` to `site/content/docs/`; they are still embedded into
  rustdoc by `include_str!`, so every Rust block on them is still compiled by
  `cargo test --doc`.
* **`cargo package` excludes the rest of the repository.** The workspace root package would
  otherwise collect the server, its fuzz corpus, the demo stack and the CI scripts into the
  published `.crate`.
* The container image is still published as `ghcr.io/hupe1980/rustcdc-server`. Every existing
  `docker pull` and Kubernetes manifest keeps working.

### Migrating

**`HealthVerdict::Stalled` gained a field.**

```rust,ignore
// Before
HealthVerdict::Stalled { reason } => log::warn!("stalled: {reason}"),

// After
HealthVerdict::Stalled { cause, reason } => log::warn!("stalled ({cause}): {reason}"),
```

**Replace verdict equality in change detection.** If you compared `HealthVerdict` values to
decide whether to log, alert or annotate, compare `change_key()` instead — equality on the
verdict includes prose that moves on every evaluation:

```rust,ignore
// Before: never equal twice for one ongoing stall
if last.as_ref() == Some(&snapshot.health) { return; }

// After
if last == Some(snapshot.health.change_key()) { return; }
```

**`last_poll_at_ms` changed meaning.** It is now "the last poll that returned" rather than "the
last poll that produced events". If you were using it as a proxy for traffic, switch to
`last_delivery_at_ms`, which is the old behaviour under its accurate name.

**Build commands take a package.** `cargo build` builds both members; `cargo build -p rustcdc`
and `cargo build -p rustcdc-server` address one. The server's own commands run from the
repository root, not from `server/`.

## 0.14.0

A bug report against 0.12.0 found that **any UPDATE to a table with PostgreSQL's factory
`REPLICA IDENTITY DEFAULT` that does not change the primary key terminated the pipeline** — and
that restarting replayed the same WAL record and terminated again. That is the most common shape
of UPDATE on the most common table configuration, so a stock PostgreSQL database stopped the
connector on its first write. This release fixes it, and closes the two gaps that let it happen.

It is a **breaking** release: the `Event` pre-image fields are replaced by one typed field. See
*Migrating* below.

### Fixed: an UPDATE with no before-image halted the pipeline

Under `REPLICA IDENTITY DEFAULT`, pgoutput sends neither an `O` nor a `K` old tuple when the
statement changes no key column, so there is genuinely no before-image. The PostgreSQL source
built `before: None` for exactly that case and was right to. `Event::validate` then rejected the
same event with *"update events must include before"*, and `CdcRuntime::poll` propagated it as a
fatal error.

Because a replication slot cannot advance past a record that was never accepted, the failure was
unrecoverable: restarting replayed it, `ALTER TABLE … REPLICA IDENTITY FULL` does not apply
retroactively, and the only exit that made progress was dropping the slot — losing every change
in between.

Two halves of the crate had disagreed about whether a pre-image was optional. `Event::validate`
required one on UPDATE; `Event::has_full_before` and its tests already treated its absence as a
legitimate state. The validator's rule was written for the `FULL` case and never revisited. An
absent pre-image is now valid on UPDATE — as it is in Debezium, which emits `"before": null`
here. DELETE still requires one.

### Breaking: the pre-image is one type, not three fields

`Event::before: Option<Value>`, `Event::before_is_key_only: bool` and
`Event::before_unavailable_columns: Vec<String>` are replaced by a single
`Event::before: BeforeImage`:

```rust
pub enum BeforeImage {
    Unavailable,                                              // no pre-image at all
    KeyOnly { key: Value },                                   // primary-key columns only
    Full { row: Value, unavailable_columns: Vec<String> },    // the whole prior row
}
```

The old triple could express states no source can produce, and two of them needed runtime
validation rules to reject: a key-only image with no row, and a key-only image carrying TOAST
holes. Neither can be constructed now — the rules are gone because the states are. The third
combination, `before: None` with `before_is_key_only: false`, was ambiguous between *"no
pre-image"* and *"not populated yet"*, and it was that ambiguity the validator was guarding
against when it rejected the legitimate case.

`unavailable_columns` hangs off `Full` alone, which is where it was always meaningful: a
key-only image omits non-key columns by design, not by TOAST, and the two kinds of absence must
never be conflated.

**The wire format is unchanged.** JSON, Avro, Protobuf and CloudEvents still carry `before`,
`before_is_key_only` and `before_unavailable_columns` exactly as before, in the same field order,
so existing consumers, stored streams and replay goldens are unaffected. Nesting the row under a
variant tag would have broken every JSON path over the stream to express something the Rust type
system now enforces on this side of the boundary. Every decoder reassembles the pre-image through
one shared constructor, `BeforeImage::from_wire_parts`, so a self-contradictory envelope is
refused identically whichever codec carried it — previously each codec accepted it and left the
contradiction for a later validation pass.

#### Migrating

| Before | Now |
|---|---|
| `event.before.as_ref()` | `event.before.row()` |
| `event.before.is_some()` | `event.before.is_present()` |
| `event.before.is_none()` | `event.before.is_unavailable()` |
| `event.before_is_key_only` | `event.before.is_key_only()` |
| `event.before_unavailable_columns` | `event.before.unavailable_columns()` |
| `event.before = Some(row)` | `event.before = BeforeImage::full(row)` |
| `.before(row).before_is_key_only(true)` | `.before_key_only(key)` |
| `.before(row).before_unavailable_columns(cols)` | `.before_image(BeforeImage::full_with_holes(row, cols))` |

`has_full_before()` is unchanged and is still the right predicate when only a complete row will
do. Reach for `row()` when any prior values will do — resolving a key, say — and `full_row()`
when a partial image must yield nothing rather than a row with holes in it.

### Added: validation failures can reach the dead-letter queue

The dead-letter handler covered transform errors only. Envelope validation runs upstream of it,
so a permanently-invalid event could reach no handler *and* could not be skipped — the source
position never advances past an event that was never accepted, so a restart replayed it and
halted again. The DLQ was configured, and the pipeline still stopped.

`ValidationErrorPolicy::Quarantine` routes such an event to the dead-letter handler and advances
past it, turning an unrecoverable halt into one quarantined row. It requires a
`dead_letter_handler` — the same rule `TransformErrorPolicy::Skip` follows, because the
checkpoint advances past the event and it is never replayed. The default stays `Halt`: an invalid
envelope is usually a connector bug worth stopping for, and quarantining by default would turn
one into silent data loss.

### Fixed: the test suite could not have caught this

Every PostgreSQL integration test that drives a `Runtime` forced `REPLICA IDENTITY FULL` in its
fixture, so `old_tuple` was always `Some`. The one test covering `DEFAULT` identity drove the
`Source` directly and drained the stream, never constructing a `Runtime` — so
`validate_or_error` was never reached — and guarded its before-image assertion behind
`if let Some(before)`, which the failing case skips. It passed vacuously.

`postgres_replica_identity_default_runtime_integration` now drives a `CdcRuntime` against a
`REPLICA IDENTITY DEFAULT` table and updates a non-key column. It reproduces the original halt
when the fix is reverted.

## 0.13.0

Five further audit passes over the tree released as 0.12.0 — the third through seventh of this
review — plus a new connector and the last open evidence condition closed.

Nothing here was in 0.12.0. These entries lived under that heading while the work was in
progress and were moved when the version was cut, because 0.12.0 had already been published:
a changelog section describing features its release does not contain is worse than no section.

It is a **breaking** release in three ways: `FanOutSinkAdapter::new` returns `Result<Self>`
instead of panicking on an empty child list; table patterns now fold ASCII case in the sink
router as well as in the connector filters, so a pattern that previously matched nothing may now
match; and schema-change events are subject to `table_include_list` / `table_exclude_list`, so a
pipeline relying on receiving DDL for tables it excluded will stop receiving it. Each is
described below.

**The `snowflake` feature is new**, and adds no dependencies.

One condition remains open on a 1.0 release, and it is not a correctness defect: with the
`sqlserver` feature enabled, `tiberius 0.12.3` pins `tokio-rustls 0.24`, pulling in a second,
older rustls that carries three advisories. It is not fixable from this crate and needs either a
`tiberius` release on rustls 0.23 or a native TDS client. `tiberius` has published nothing since
July 2024, so this was re-checked and remains open.

The other condition — no end-to-end throughput measurement — is **closed**, by
`cargo bench --bench throughput`.

### A seventh pass

Ran the part of the container matrix the previous pass had named as unrun. Everything passed —
checkpoint durability and PostgreSQL process-crash recovery over the orphaned-temp-file pruning
added earlier in this release, MariaDB 10.5 and 10.6 end to end through the refactored
connection path, and the data-loss and crash-recovery model suites.

A genuine Docker Hub flake during the MariaDB run then exposed the finding.

#### Fixed: the release-evidence gate counted a skipped suite as a passing suite

An image-pull failure is correctly classified as CI infrastructure rather than a code
regression and recorded as `STATUS: SKIP`. It also set `passed=1`, which kept the label out of
`failed_labels` — the only thing the exit check consults.

So a Docker Hub rate-limit during a release run could skip every container suite, and the
script would still print *"Full integration matrix completed successfully"* and exit 0. The
evidence artifact then certified a matrix in which nothing ran. A narrower exposure came from
the same classifier grepping the whole log, so a suite that ran, genuinely failed, and happened
to contain "failed to pull" anywhere in its output was reclassified from FAIL to a pass.

Fixed in two halves, which belong together — failing on a skip without mitigating the transient
would only trade a false green for a flaky red:

- **Coverage is no longer overstated.** Skips are tracked separately, listed by name in the
  report under a heading saying they produced no evidence, and fail the run.
  `ALLOW_IMAGE_PULL_SKIPS=1` accepts a partial matrix for local iteration and the report
  records that such a run is not release evidence.
- **The transient is mitigated.** The release-gate job had no image pre-pull at all: 38
  container suites fetching every image on demand from rate-limited Docker Hub, while
  `scripts/ci-pull-relational-images.sh` warms them from a public mirror and the policy gate
  keeps that script's list in step with the matrices. The drift check was guarding a script the
  most exposed job never called. Both pre-pull steps are now wired into it.

`reliability-testing.md` documents what the evidence artifact does and does not claim.

### A sixth pass

Docker was available, so this pass validated against live servers rather than reading more
code — every connector change made earlier in this release had been made blind. All of it
holds: MySQL 8.0 and 8.1 through the refactored connection path under streaming and snapshot
load, PostgreSQL 16 stream/handoff/restart through the DDL-filter change, and SQL Server
through the capture-instance filter, including the schema-change-on-metadata-refresh test that
covers exactly the path that changed.

Looking for evidence turned up the one finding.

#### Fixed: forty of forty-one golden fixtures recorded an incomplete envelope

Found by asking what `UPDATE_GOLDENS=1` does on a clean tree. It should do nothing; it rewrote
every golden.

The content was not wrong — one added field per event, 102 events. The goldens predated
`before_is_key_only` and did not record it, and because `Event`'s fields carry
`#[serde(default)]` each golden loaded with it defaulted to `false`, which happened to be
correct for those fixtures. So the suite was not pinning the field; it was agreeing with
itself. The one golden where the value is meaningful — `postgres_unchanged_toast_v1`, where it
is `true` — had been regenerated at some point and did record it, which is why nothing ever
failed. A future envelope field whose default is wrong for the existing corpus would have been
silently mis-recorded by forty goldens reporting success.

Three changes:

- The loader compares each golden's recorded keys against what the event actually serializes
  and fails with "golden is stale, regenerate". Fields with `skip_serializing_if` are
  legitimately absent when empty, so the check is per event rather than against a fixed list.
  Adding an envelope field now forces a conscious regeneration.
- Envelope validation moved **above** the `UPDATE_GOLDENS` branch. Re-blessing previously wrote
  the file and returned without validating anything — a run reporting `ok` having checked
  nothing, at the moment a contributor is most likely to be wrong.
- All forty goldens regenerated; the diff is exactly the missing field.

The mechanism was also undocumented — `UPDATE_GOLDENS` appeared only in the test source, not in
the docs, `CONTRIBUTING.md`, CI or the scripts. `reliability-testing.md` now covers how goldens
are produced, when regenerating is legitimate ("not the way to make a failing test pass"), and
that the golden diff is the entire review surface for the suite.

### A fifth pass

Two findings. Both are shapes earlier passes named, found by re-running the class rather than
by reading new ground — which is the useful result: the classes generalise.

#### Fixed: `SnapshotMetadata::is_last_chunk` promised something the incremental snapshot never delivers

The field was documented as *"whether this chunk is the final one in the snapshot"*, without
qualification. All three **bulk** snapshot paths set it. The **incremental** (DBLog) driver
hardcodes `false` and never sets it — so a consumer that materialises a snapshot into a staging
table and swaps it in on the last chunk works against a bulk snapshot and waits forever against
an incremental one.

Corrected in the documentation rather than the code, because setting the flag would be worse
than leaving it unset. An incremental snapshot interleaves with the live stream, can be paused,
resumed and stopped, and `request_incremental_snapshot` can add a table to one already running:
flagging the chunk that drains the currently-known set is a claim the next request falsifies,
and a consumer swapping on it would swap **early** and then keep receiving rows.

`SnapshotMetadata::is_last_chunk` now states which path sets it and which does not, and names
what to use instead — `IncrementalSnapshotState::is_complete()`, which survives a restart and
tells "finished" apart from "paused" and "stopped". The API guide says the same where a reader
looking for completion will be. A test pins the decision so changing it later is deliberate.

#### Fixed: a Snowflake snapshot of an unconfigured table reported success and did nothing

`start_snapshot(tables)` filtered the requested names against the configured-and-selectable set
and used whatever survived; a name that survived nothing produced an empty snapshot that
completed immediately and reported success. A typo — or a name in the wrong case, which
Snowflake makes easy by folding unquoted identifiers to upper — looked like an instant,
successful backfill of zero rows. Requesting an *excluded* table was equally silent, quietly
turning an explicit request into an exemption from the include/exclude lists.

Now refused, naming both the tables that cannot be satisfied and the ones that can.

### A fourth pass

Five findings. Three are one shape: a concept implemented more than once, where the copies
drifted. The second audit closed a silent-corruption bug of exactly that shape; this pass went
looking for the class rather than the instance.

#### Fixed: table patterns folded case in the connector filter but not in the sink router

**Breaking in behaviour.** The documentation said the two used one semantics. They shared the
matcher but not the case rule: `table_is_allowed` lowered both sides before calling
`glob::table_matches`, and the sink router called the identical function on unlowered input.

Every supported server folds identifiers and they disagree about which way — PostgreSQL to
lower, Snowflake to upper, MySQL depending on the host filesystem. So
`table_include_list = ["PUBLIC.ORDERS"]` with `.route("public.orders", sink)` passed the filter
and matched **no route**; `drop_unrouted` defaults to `true`, so those events were dropped with
no error, no warning and no counter.

Case folding now lives in the matcher, so there is one answer instead of two. ASCII folding,
which is what every supported server's identifier rules are defined in terms of. The literal
fast path (`!pattern.contains(['*','?'])`) needed the same treatment as the wildcard loop, or
`public.orders` and `public.*` would have disagreed about the same table.

The fix **removes** allocations: `table_is_allowed` was building four `String`s per call to
lower its inputs, and comparing in place with `eq_ignore_ascii_case` needs none.

Consequence worth knowing: on a case-sensitive MySQL (`lower_case_table_names = 0`), two tables
differing only in case cannot be told apart by a pattern. That was already true of the include
and exclude lists; it is now also true of routing.

#### Fixed: the Snowflake connector stamped events with the decode time

`Event::source.timestamp` was `now_millis()` at mapping time — and that field is what the
`rustcdc_replication_lag_ms` metric, and therefore the runbook's "capture has fallen behind"
alert, measures against `now()`. The metric read ~0 forever: a pipeline a full poll interval
behind, or stalled outright, reported itself perfectly current.

It is now the window's upper bound. `CHANGES` carries no per-row commit time, but a change
reported in `(from, to]` provably happened at or before `to` — the tightest honest bound, and
exactly the offset being committed.

#### Fixed: the Snowflake snapshot never marked its final chunk

`SnapshotMetadata::is_last_chunk` was hardcoded `false`, so a consumer that materialises a
snapshot into a staging table and swaps it in on the last chunk waited for an event that could
not arrive.

#### Changed: one implementation each for two duplicated predicates

`event_is_identifiable` in the idempotency guard walked the key columns itself, making three
implementations of "does this event have a key" — the shape of a silent-corruption bug an
earlier pass had already fixed. It now delegates to `Event::has_resolvable_key`.

The CloudEvents `subject` joined `schema` and `table` by hand, so `Some("")` produced a subject
beginning with a dot where `Event::qualified_table_name` — which every other consumer of that
pair uses — treats an empty schema as absent. It now delegates too.

### A third pass

A further audit after the two above, against the 0.12.0 working set. Six defects, one new
connector, and the last open evidence condition closed. As before, every fix carries a
regression test **confirmed to fail with the fix reverted, by reverting it**.

The pattern this time is narrower and more uncomfortable: four of the six were in code written
to *prevent* a failure. A guard that fired on the wrong events, a guard whose documented remedy
tripped the guard, a filter that governed row events but not the schema events beside them, and
a marker the connectors maintain scrupulously that the transforms then invalidated. A safety
mechanism that is wrong in the safe direction still costs an operator a stalled pipeline; one
that is wrong in the other direction costs more than that.

#### Fixed: a keyless table in the batch failed every poll, permanently

`TransformPipeline::apply_batch` refuses a stage that detaches an event from its declared
primary key — the accident that emits a record unkeyed and stops log compaction from collapsing
a row's history. The check asked the wrong question. It captured whether **any** event in the
batch had a resolvable key, then looked for **any** event that now lacked one. Those are two
different events.

So a batch mixing a keyed table with a keyless one — a table with no primary key, or one with
`REPLICA IDENTITY NOTHING`, both of which this crate supports and warns about but does not
refuse — failed on every poll, for any pipeline with a transform configured, forever. The
per-event `had_key` vector the code computed for this was built, used only for its emptiness,
and discarded.

The guard is now evaluated per **table** — key columns are a property of the table, so "this
table's events resolved a key before the stage and do not after it" is the right granularity —
and recomputed per stage, so the error names the stage that actually did it rather than
inheriting a judgement from before the first one.

Both halves are pinned: `a_batch_mixing_keyed_and_keyless_tables_is_not_a_key_destruction` and
`a_batch_stage_that_detaches_a_declared_key_still_fails`. Narrowing a guard must not disarm it.

The same fix removed an allocation from the hottest path in the crate. Both the old check and
the new one ask a yes/no question, and `primary_key_values()` answered it by cloning every key
value into a fresh `serde_json::Map` — twice per event per stage. `Event::has_resolvable_key()`
is the same predicate with two lookups and no allocation; `Event::declares_key()` is its
companion. Both are public, because a sink writing its own guard needs them too.

#### Fixed: the guard's documented remedy tripped the guard

The error above ended with *"or clear `Event::primary_key` deliberately if the events are
genuinely keyless"*. Following that advice produced the identical error, because "no key
columns declared" and "key columns declared whose values are gone" were the same condition to
the check.

They are now distinguished, which is the distinction that was wanted all along: a stage that
sets `Event::primary_key = None` has made a deliberate, visible choice and is allowed; a stage
that leaves `primary_key` naming columns the payload no longer carries has detached the two by
accident and is refused.

#### Fixed: schema-change events bypassed the table include/exclude lists

Every row event passes through `table_include_list` / `table_exclude_list`. Schema-change events
did not, on any of the three relational connectors — they are built directly from connector
metadata, and that path never consulted the lists.

An operator who allow-listed one table therefore still received `ALTER TABLE` / `CREATE TABLE` /
`DROP_TABLE` events for every other table the publication, binlog or `cdc.change_tables`
carried, **including their full column lists**. An exclusion is an instruction about what may
leave the database, so this is an operator-intent violation with a metadata-egress edge to it,
not only noise.

It was also unfixable downstream: a schema-change event is published under a synthetic
`<table>__ddl_events` name, so no sink-side matcher on the real table name can see it. The
filter has to be applied at the source, and now is:

- **PostgreSQL** — a changed pgoutput `RELATION` message. The relation *cache* still tracks every
  table, because the decoder needs it to attribute any row it later sees; only the event is
  filtered.
- **MySQL / MariaDB** — a captured DDL statement. The binlog position still advances for a
  filtered statement, or the checkpoint would replay it forever.
- **SQL Server** — capture-instance metadata, filtered at load. An excluded instance is not
  polled at all now, which also stops billing a change-table query for a table nobody asked
  for. `connect()`'s "no capture instances" error grew a branch that names the filters, because
  with filtering at load the likeliest cause of an empty set is a pattern that matches nothing.

#### Fixed: transforms invalidated `unavailable_columns`

`Event::unavailable_columns` names columns the *source* could not supply — a PostgreSQL
unchanged-TOAST value — and a sink reads it as "leave this column alone". The connectors
maintain it carefully; the two column-manipulating transforms then rewrote the payload and left
it stale.

A `rename` moved `body` to `content` and left the marker on `body`: the renamed column now looks
merely absent, which is exactly the overwrite the marker exists to prevent. A `set` or `copy`
into an unavailable column produced an event that both carries a column and declares it
unavailable — a contradiction `Event::validate` rejects, and whose dangerous reading (trust the
payload) is the one a sink takes. A projection that dropped the column left the marker naming
something the sink can no longer see.

`FieldMappingTransform` and `FilterProjectionTransform` now keep both lists in step: a rename
carries the marker to the new name, a removal or projection drops it, and giving the column a
value clears it. Nested paths are untouched — `user.email` addresses a field inside a column's
value and cannot change whether the *column* was supplied. A custom transform that adds or
renames top-level columns owes the same bookkeeping, and the trait documentation now says so.

#### Fixed: `FanOutSinkAdapter::new` panicked on caller data

**Breaking.** It returns `Result<Self>` now. A child list is routinely assembled from
configuration, and an empty one is a misconfiguration to report — not a reason to abort the
embedder's process. The failure it catches is real: a fan-out with no children accepts every
event, delivers none, and reports success.

#### Fixed: crash-orphaned checkpoint temp files were never cleaned up

Every durable checkpoint write is fsync-then-rename through a nanosecond-stamped temp file. A
crash in that window leaves the temp file behind forever. Nothing was *incorrect* — `load`
requires a `.json` suffix and ignored them — but the directory an operator inspects when a
pipeline is misbehaving accumulated one dead file per crash, indefinitely.

They are now discarded once, immediately after the owner lease is acquired: only a previous
process can have orphaned one, and a `read_dir` on the commit path would put a directory scan in
the hot loop.

#### Fixed: six operator-facing error messages had collapsed line continuations

Six multi-line string literals had lost their `\` continuations, so the source indentation
became fourteen to twenty-two literal spaces in the middle of a sentence. All six are messages
an operator reads under pressure: the PostgreSQL replication connect timeout, three checkpoint
rewind refusals, and both incremental-snapshot control errors. Also one duplicated Markdown
heading (`## Benchmark evidence## Benchmark evidence`) on the reliability-testing page.

#### Fixed: MySQL could not refresh a short-lived credential (AWS RDS IAM)

AWS RDS IAM database authentication already worked — `auth_mode = AwsIamToken` plus a
`SecretString` callback that mints the token, with no AWS SDK dependency on this crate. On
PostgreSQL it works indefinitely: the connection configuration, and therefore the secret, is
resolved for every connection including each replication reconnect.

On MySQL it stopped working after about fifteen minutes. `mysql_async::Opts` is immutable and
the driver exposes no per-connection credential hook, so a pool authenticates every connection
it ever opens with the password resolved when the pool was built. The token is only checked
when a connection is *established*, so nothing looked wrong until the pool next opened one —
after a server-side `wait_timeout`, a transient error, or a demand spike — at which point it
read as an intermittent credentials problem rather than a design constraint.

`MysqlConnections` replaces the bare pool and makes the trade explicit. Pooled by default,
exactly as before; **per-connection when `auth_mode = AwsIamToken`**, opening a freshly
authenticated connection per request with the secret re-resolved each time. `connect()` logs
an INFO naming the mode.

The switch keys on `auth_mode` rather than on whether the secret is deferred: a fixed password
fetched from Vault is deferred and never expires, and dropping the pool for it would trade
throughput for nothing. Giving up pooling is affordable on this path specifically — a CDC
connector is one long-lived binlog connection, a handful of metadata queries at startup, one
query per snapshot chunk (10 000 rows by default), and one heartbeat per interval, not a
high-QPS request/response workload.

`SecretString::is_deferred()` is new and public: the distinction between a credential fetched
on demand and one held inline is one an embedder needs too.

#### Added: an end-to-end throughput benchmark, closing the last evidence condition

`cargo bench --bench throughput` drives the whole runtime — source poll, idempotency guard,
transform pipeline, sink, ack token, commit barrier, durable checkpoint write — over a
synthetic source, and reports events per second. No `required-features`: the point is a number
for the default build.

Database I/O is excluded deliberately. The figure is what the library costs *on top of* whatever
the server and sink cost; a connector-inclusive number measured against a container on a laptop
would be a property of the laptop.

The result is more useful than a single number. On an Apple M-series laptop the runtime's CPU
ceiling is ~1.33 M events/s with an in-memory checkpoint, and ~90 K events/s with
`FileCheckpoint` at 1024 events per acknowledgement — falling to ~6.5 K at 64. A durable commit
is two `fsync`s, so **batch size, not event rate, is the throughput knob** once the checkpoint
is on disk: 13× between those two batch sizes, on the same runtime. The tuning lever is
`max_buffer_size` and how often the driver calls `commit_ack`.

#### Added: a Snowflake source, over `CHANGES` rather than Streams

New feature `snowflake`, which adds **no dependencies**.

Snowflake exposes two change-tracking mechanisms and only one of them is safe for an external
reader. A *stream* advances its offset only when consumed inside a **DML transaction**: the
reader must write to the source account to make progress, and that write commits *before*
rustcdc's checkpoint is durable. A crash in between loses the changes permanently — gone from
the stream, never in the checkpoint. That is at-most-once, silently, which is the opposite of
what this crate guarantees. (Snowflake documents a sharper edge still: in some autocommit
scenarios the offset advances even when the surrounding transaction rolls back.)

The `CHANGES` clause has no server-side cursor at all. The caller supplies both ends of the
interval, so the durable position lives in the checkpoint with every other connector's, the
source is never written to, and a crash replays the window.

**The transport is a trait you implement.** Snowflake speaks neither the PostgreSQL nor the
MySQL wire protocol; reaching it needs HTTPS plus JWT, OAuth or workload identity federation —
a dependency tree the default build does not carry, and one that could never be tested in CI,
because there is no self-hostable Snowflake. `SnowflakeQueryExecutor` runs a statement and hands
back text. A side effect worth naming: because the crate holds no credential type, **every**
Snowflake authentication method works, including ones that do not exist yet — which matters
while Snowflake is retiring single-factor passwords for service users.

What the crate does own is the part that is both testable and easy to get wrong:

- Statement construction and identifier quoting. Snowflake folds unquoted identifiers to upper
  case, and the time markers are rendered from `u64` so the one interpolation point an
  attacker-influenced value could reach cannot carry a quote.
- Window arithmetic. The upper bound comes from the **server's** clock — a client running
  milliseconds fast would ask for a window ending in the future and skip what lands in the gap
  — and the offset is epoch **nanoseconds as an integer**, not a rendered timestamp, because one
  instant has many spellings and none of them order lexicographically across a DST boundary. The
  checkpoint's rewind guard needs a total order, and now has one for this source too.
- Collapsing Snowflake's update representation. An update arrives as two rows, a `DELETE` and an
  `INSERT` sharing a `METADATA$ROW_ID`, in no particular order. Passed through verbatim they
  delete and re-insert the row — downstream a momentary absence, and on a compacted log a
  tombstone that can outlive the re-insert.
- A time-travel-consistent initial load. `AT(TIMESTAMP => T)` pins every keyset-paginated chunk
  to one table version and the stream opens its first window at the same `T`, so the two phases
  meet exactly: **no overlap window and no watermark bracket**, which every other connector here
  needs because a chunk `SELECT` and a log position refer to different moments.
- Retention-failure classification. A window whose start has fallen outside time travel fails
  the query; that is data loss and terminal, and restarting from the current time would hide it.

The limits are enumerated rather than glossed: `CHANGES` reports the net effect of a window, so
intermediate row versions collapse; there is no transaction id, so `Event::transaction` is
always `None`; there is no source order within a window (events are sorted by
`METADATA$ROW_ID` so a re-read is byte-identical); no `TRUNCATE`; no DDL capture. And every poll
runs queries on a warehouse that bills by the second, so the poll interval is a cost dial as
much as a latency one.

35 unit tests through a scripted transport. **What no test here establishes** is that a live
Snowflake agrees with the statements — it has no self-hostable implementation, so unlike every
other connector this one has no container behind it. That is stated in the module docs, on the
documentation page, in the README status section, and in the parity matrix. `feature-policy.md`
records the four terms on which the exception was granted, so the next connector to a
service that cannot be run locally is judged against them rather than against this precedent.

## 0.12.0

A second correctness pass over the whole tree, plus round-2 feedback from the `rustcdc-server`
maintainers against the released 0.11.0. Thirty-four findings, all closed here, and the shape of them differs from last time:
none was visible by reading a function in isolation, and half required reasoning about what a
database actually guarantees rather than about what this code says.

Four were silent-corruption class, one was a server-triggered denial of service, and one was an
operator action that quietly undid itself on the next deploy. Two are flaws in the DBLog
incremental snapshot as commonly implemented rather than in the code implementing it — the
watermark bracket ignoring commit visibility, and the override window discarding
unchanged-TOAST columns it could have recovered. Both are present in every read-only watermark
CDC implementation available to check, Debezium's included.

Every fix carries a regression test that was **confirmed to fail with the fix reverted**, by
reverting it, rather than asserted to.

It is a **breaking** release in six ways: a truncated composite primary key no longer resolves
to a key at all; a PostgreSQL table with `REPLICA IDENTITY FULL` and no primary key now reports no
key rather than an all-columns one; `table_include_list` / `table_exclude_list` entries are glob
patterns rather than exact strings; `EventEncoder::encode_key` returns `Result<Option<_>>`;
`StreamHandle::request_snapshot_tables` takes a `SnapshotRequest`; and the replay fixture format
renames `expected_event_count` to `message_count`. `IncrementalSnapshotBackend` gains a method and
`IncrementalSnapshotState` two fields, but both are defaulted so existing implementations compile
and existing checkpoints load unchanged — though accepting the backend default is a correctness
decision, and the trait says so. Each has its own entry below with the migration.

Two conditions remain open on a 1.0 release, neither a correctness defect. There is no
end-to-end throughput measurement — the benchmarks in `benches/` measure encode and transform
stages in isolation, and no published figure should be read as a pipeline number. And with the
`sqlserver` feature enabled, `tiberius 0.12.3` pins `tokio-rustls 0.24`, pulling in a second,
older rustls that carries three advisories; it is not fixable from this crate and needs either a
`tiberius` release on rustls 0.23 or a native TDS client.

Four of the fifteen came from `rustcdc-server`'s round-2 report (B-4, F-8, F-9, F-10). Every
claim in it was verified against the source before acting; all four held, and B-4's mechanism
was diagnosed exactly right. One consequence of B-4 was worse than reported — see its entry.

### Fixed: PostgreSQL reported the whole row as the primary key under `REPLICA IDENTITY FULL`

pgoutput's `RELATION` message flags each column as part of the **replica identity**, and this crate
read that flag as "part of the primary key". Under `REPLICA IDENTITY FULL` PostgreSQL sets it on
every column — its own source says so: *"REPLICA IDENTITY FULL means all columns are sent as part
of key."* So every streamed event from a `FULL` table claimed a primary key consisting of the
entire row.

Three consequences, in increasing order of how quietly they break things:

1. The key changed whenever **any** column changed. A log-compacted topic could never collapse a
   row's history, and one row's versions hashed to different partitions — so per-key ordering, the
   property partitioning exists to provide, did not hold.
2. It disagreed with the snapshot phase, which reads the real key from the catalog. The same row
   was keyed one way while being snapshotted and another way while being streamed, which defeats
   the handoff's deduplication and the idempotency digest.
3. Combined with the all-or-nothing key rule introduced in this release, an unchanged-TOAST update
   produced **no write at all**: one of the "key" columns was the unavailable TOAST value, so the
   key was partial and correctly refused. A 40 kB column that never changed took the whole update
   down with it.

The same flag also drove the schema-change event, so a `FULL` table was published as one whose
every column was a non-nullable primary key. That description reaches schema history and the
registry codecs, where it becomes an Avro record with no optional fields — and a later NULL in any
column then fails to encode.

`primary_key` now means the table's primary key. It is read from the catalog once per stream start
for `FULL` relations, matching what the snapshot path already used. `DEFAULT` and `INDEX` are
unchanged: there the flags already name a genuine row key.

**Breaking.** A `FULL` table **without** a primary key now reports `primary_key: None` and its
events carry no key, where previously they carried an all-columns key. There is no key to report in
that case, and the previous value could not address a row across versions. Match on the
before-image — `FULL` provides a complete one — or add a primary key. The condition is logged once
per table, as `NOTHING` and keyless `DEFAULT` already were.

A table added to the publication *after* the stream started is not in the catalog snapshot, so a
`FULL` table added mid-stream reports no key until the stream restarts. The warning names it.

Found by a live PostgreSQL run of the pre-existing unchanged-TOAST test, not by reading the code:
the defect was invisible at the call site, because the flag's name matched the meaning we assumed.

### Fixed: MySQL's incremental-snapshot commit-visibility window, via GTID sets

The `rustcdc-server` maintainers asked why this needed our own wire protocol, as PostgreSQL's WAL
stream did. It does not — and answering that properly showed the gap was never a MySQL limitation
at all, only a limitation of how this crate bracketed a chunk read. An earlier entry in this
release called it a database limitation; that was wrong and is corrected here.

`SHOW MASTER STATUS`'s file-and-position advances at the binlog **flush** stage, before the InnoDB
engine commit that makes rows visible. So a transaction can sit *below* the low watermark and still
have been invisible to the chunk `SELECT` — the chunk holds its pre-image, the ordinal test finds
nothing to suppress, and the stale value is emitted over the newer one.

`Executed_Gtid_Set` is updated **after** the engine commit, so a GTID present in it belongs to a
transaction whose rows are already visible. The bracket becomes a set difference: inside iff the
event's GTID is in `high` and not in `low`, after iff it is not in `high`. This is the mechanism
Debezium's read-only incremental snapshot uses, and it requires `gtid_mode = ON`. The set is the
last column of `SHOW MASTER STATUS`, so it costs no extra round trip.

**Both bounds come from the set, deliberately.** Mixing a set-based lower bound with an ordinal
upper bound is unsound and easy to reach: an event inside the ordinal high bound but absent from
`high`'s set committed *after* that read, so suppressing it would discard the newer value. Two
tests assert exactly this pair of divergences from the ordinal test — one where ordinal says
`Before` and membership says `Inside`, one where ordinal says `Inside` and membership says `After`.

**New on the trait, defaulted:**

```rust
fn event_in_bracket(&self, event, position, low, high) -> BracketPosition
```

The bracket decision belongs to the backend, because only it knows whether its watermark is an
ordered coordinate or a set — and `>` cannot express membership in a GTID set, which is only
*partially* ordered. The default is the ordinal test the driver used to inline, so SQL Server is
unchanged and a third-party backend keeps compiling; PostgreSQL overrides it with its transaction
snapshot (see the entry below). `BracketPosition` is exported.

The binlog coordinate still orders the watermark, but only to answer a different question: has the
stream caught up to the high watermark, so the chunk can be emitted? That is safe on the
coordinate, since every GTID in a watermark's set was written to the binlog before that watermark
was read. The set takes no part in ordering, and a test pins that.

**Two documented fallbacks**, both to the ordinal test rather than a guess: `gtid_mode = OFF`,
where there is no set to use; and an event with no GTID while the watermarks do have sets — a
non-transactional or synthetic event, which must not be read as "absent from `high`" and deferred
past the chunk on no evidence.

A malformed `Executed_Gtid_Set` is an error, not an empty set. Silently shrinking a watermark is
the failure this mechanism exists to prevent: a shrunken low watermark suppresses chunk rows it
should not, and a shrunken high watermark fails to suppress rows it must.

**Still needs a live server to confirm end to end.** The GTID logic, the bracket, the fallbacks and
the ordering property are covered by 20 unit tests; what no test here can establish is that a real
MySQL's `Executed_Gtid_Set` and its binlog GTIDs line up as expected. That belongs in the
container-backed matrix.

### Fixed: the OpenTelemetry and Prometheus metric names were two disjoint namespaces

Every runbook alert threshold silently never fired for anyone on the OTel path.

The crate exposes metrics two ways — its own `/metrics` text exposition, and OpenTelemetry under
the `metrics` feature — and they named overlapping quantities differently. OTel emitted
`rustcdc.replication_lag_ms`, `rustcdc.buffer_size`, `rustcdc.checkpoint.committed_count`; the text
exposition emitted `rustcdc_runtime_replication_lag_ms`, `rustcdc_runtime_buffer_depth`,
`rustcdc_runtime_events_committed_total`. The runbook documents **only** the latter.

So an operator enabling `metrics`, exporting through a collector to Prometheus, and copying the
runbook's thresholds got alerts matching nothing. An alert that silently does not fire is worse
than no alert: it looks like coverage.

Every OTel instrument is now named so that the standard OTel → Prometheus translation — dots to
underscores, `_total` appended to monotonic counters — produces exactly the documented series
name. Nothing documented changed name, so existing alerts keep working; the undocumented namespace
was the one that moved.

Units stay in the metric name rather than declared via `with_unit`, because a declared unit makes
the exporter append a unit suffix and break that correspondence — and unit-in-name is the
Prometheus convention regardless. The reasoning is recorded at the instrument definitions, where
the next person to add one will see it.

Two caveats worth stating rather than leaving to be discovered. The two surfaces still expose
**different quantities**, not merely different names: the text exposition has health, liveness,
readiness, and the idempotency and skip counters; OTel has lag-in-events, checkpoint offset,
snapshot progress and the duration histograms. And `rustcdc.runtime.events_filtered` has no
runtime caller — it is an embedder-facing hook on `OTelMetricsCollector`, not something the
pipeline feeds, so it reads zero unless you call it.

### Fixed: SQL Server's LSN read point crept forward on a quiet database

`fn_cdc_get_max_lsn()` reports what the capture job has harvested, so it stands still while nothing
changes. The window was clamped to stay non-inverted — after reading `[S, M]` the next window became
`[M+1, M+1]` — and the next advance incremented from that clamped end. Every empty poll therefore
pushed the read point one minimal LSN step above the harvested maximum, indefinitely, and a change
committed later was captured only if its LSN was still above wherever the point had crept to.

**Two attempts; the first was worse than the bug.** Parking one step past the maximum and stopping
means that when the maximum later moves, the advance increments from the parked *end* and skips the
parked LSN — one that was never readable while the window sat there. That was caught by a test
written for the attempt and withdrawn rather than shipped.

The rule now is that `lsn_end` never exceeds the harvested maximum, so an **empty window is
represented** (`lsn_start > lsn_end`) rather than clamped, and the lower bound moves only when
something was consumed. An empty window whose maximum later jumps reopens from its original
`start`, so nothing between them is skipped. The per-instance fetch short-circuits on an empty
window rather than issuing a round trip per capture instance for a range that cannot contain
anything.

Six unit tests on the pure `next_window`, including the exact skip that broke the first attempt, and
validated against a live SQL Server 2022 through `sqlserver_stream_integration`,
`sqlserver_window_truncation_integration` and `sqlserver_snapshot_integration`.

`sqlserver_idle_window_integration` validates it behaviourally: poll repeatedly against a
**standing** harvested maximum, then write, and require the change to arrive. Its idle phase
deliberately withholds `sys.sp_cdc_scan`, which the other SQL Server suites call on empty polls —
forcing a scan there would keep the maximum advancing and mask the exact condition the creep needs.
A first version of the test omitted that reasoning, reported zero events, and looked like a
connector fault.

### Changed: `EventEncoder::encode_key` distinguishes "no key" from "encoding failed"

**Breaking**: the signature is now `Result<Option<Vec<u8>>>` rather than `Option<Vec<u8>>`.
A call site becomes `encoder.encode_key(&event)?`; there is one non-default implementor in the
crate.

A bare `Option` conflated two outcomes that must not be:

| Outcome | Meaning |
|---|---|
| `Ok(None)` | The event genuinely has no key — TRUNCATE, SCHEMA_CHANGE, no declared primary key, or a payload missing a key column |
| `Err(..)` | Encoding **failed**, for an event that does have a key |

Collapsing the second into the first is a silent correctness failure, not a lost error message. A
keyed sink reads `None` as "unkeyed" and publishes the record without a key: partition routing
becomes round-robin, **ordering for that row is lost**, log compaction stops collapsing it — and
the record still arrives, so nothing looks wrong.

`ConfluentAvroEncoder::encode_key` made that outcome reachable, swallowing both of its failure
paths with `.ok()` while its own documentation said it "always returns `Some(bytes)`". Neither path
is reachable today — the key schema is fixed and single-field, and `serde_json` cannot fail on a
`Map<String, Value>` — which is precisely why swallowing them was cheap to write and would have
stayed invisible if either ever became reachable. `EncoderCodec` was propagating the same `Option`
into `CodecOutput { key: None, .. }`, so a failure would have reached a sink as "this event has no
key".

The crate already refuses this from the other direction: a transform that destroys an event's key
is rejected with an error naming the stage rather than emitting the record unkeyed. Letting an
encoder cause the same thing quietly was the inconsistency.

Covered by `a_keyless_event_is_ok_none_and_never_an_error`, which pins every legitimate `Ok(None)`
case including the truncated-composite-key one, and
`the_combined_codec_propagates_a_key_failure_rather_than_reporting_no_key`.

### Fixed: the CloudEvents encoder dropped `before_unavailable_columns`

Found by asking the same question of the codecs that F21 asked of the fixtures: the schemas
declare these fields, but does every encoder actually write them?

Avro and Protobuf do, and both decoders read them back. The **CloudEvents** encoder wrote
`before_is_key_only` and `unavailable_columns` and not `before_unavailable_columns` — omitted when
the field was added to the envelope, with nothing to notice.

The consequence is narrow and sharp: a CloudEvents consumer had a **weaker contract than a JSON,
Avro or Protobuf consumer of the same stream**, and could not tell a before-image column absent
*because it was TOASTed* from one that was genuinely `NULL`. That is precisely the distinction the
field exists to make, and the one a row diff or a compensating write depends on — the crate's own
documentation says "do not read its absence as 'was NULL'", which a CloudEvents consumer had no
way to honour.

The three fields are now written by one loop rather than three independent branches, so a fourth
cannot be forgotten the same way.

Two tests: one asserting both unavailable-column lists appear with their values, and
`no_envelope_field_is_silently_dropped`, which checks the whole envelope as a **set** rather than
field by field — because the failure mode is a field added to `Event` and not to this encoder,
which is exactly what happened. Both fail with the fix reverted.

`ts` and `source.timestamp` are equal on every connector path, so CloudEvents carrying only `time`
loses nothing today. Recorded here because they are separate fields with separate contracts, and
the equality is a property of the connectors rather than a guarantee of the envelope.

### Fixed: a truncated replay fixture loaded and replayed silently

**Breaking** (fixture format): `FixtureMetadata::expected_event_count` is now `message_count`,
and all 41 fixtures are migrated.

The field was documented "Expected event count for validation" and was checked in exactly one
place — `Fixture::new` — which the loading path never calls. Fixtures are read with
`from_path` → `from_json`, and `Fixture::validate` did not look at it at all. So every fixture on
disk carried an unverified number that a reader could reasonably trust.

The failure that matters is a fixture losing a message to an edit. Replay produces fewer events,
the golden is re-recorded to match, and whatever scenario the missing messages covered quietly
stops being covered — the same shape as the three findings below, where a green harness meant less
than it looked.

The name was also wrong in a way that mattered. It said *event* count and was compared against
`messages.len()`, and those genuinely differ: an aborted transaction discards its buffered events,
so replay can legitimately produce fewer events than messages. Renaming it to `message_count`
makes it mean what it checks, so the check can now live in `validate` without ambiguity.

`Fixture::new` also stopped panicking. It used `assert_eq!` on caller-supplied data inside a
library; every other constructor in the crate returns a `Result`, and a fixture builder is exactly
the caller that wants to report a problem rather than abort. It now runs the full `validate` and
returns `Result<Fixture, String>`.

**Making the constructor validate immediately found three tests that depended on it not doing
so** — two deliberately built invalid fixtures to exercise `validate` (now constructed directly,
which is what they meant), and a serialization round-trip whose `Insert` payload was
`{"table":..,"columns":[..]}`: a shape no message type accepts. That test had been round-tripping
an invalid fixture since it was written.

Covered by `a_miscounted_fixture_is_refused_on_the_path_that_actually_loads_files`, which goes
through `from_json` and `ReplaySession::new` rather than the constructor, plus assertions that the
constructor and `validate` agree. Dropping a message from a real fixture on disk now fails by
name, reporting `declares message_count 5 but carries 4 messages`.

### Fixed: the replay fixture format could not express an incomplete payload

The other half of the diff finding below, and the half that actually mattered.

Extending `semantic_diff` to compare `unavailable_columns` and `before_unavailable_columns` made
the comparison correct. It did not make it *effective*: `ReplaySession::create_data_event`
hardcoded those two fields — and `before_is_key_only`, which the diff had always compared — to
their empty defaults, and `parse_data_payload` never read them. The fixture format could not
express an incomplete payload at all.

So both sides of every comparison were structurally always equal, and the fields had the
appearance of replay coverage with none of the substance. A regression that stopped reporting an
unchanged-TOAST column — making a sink write `NULL` over live data — still could not have been
caught by any golden. The diff's field list and the fixture format had simply never been
reconciled.

The replay engine now reads all three from the fixture payload, rejecting a wrong shape rather
than ignoring it: a silently-dropped `unavailable_columns` would produce a golden asserting the
opposite of what its author wrote, which is worse than no fixture. Absent means "complete
payload", so every fixture written before this is unaffected.

New fixture `postgres_unchanged_toast_v1` exercises the contract end to end, and deliberately
carries both cases in one file:

- an `UPDATE` whose TOASTed `body` was **not** modified — absent from `after`, named in
  `unavailable_columns`, with a key-only before-image under `REPLICA IDENTITY DEFAULT`;
- an `UPDATE` whose `body` **was** modified — present in `after`, absent from `before`, named in
  `before_unavailable_columns`.

The second is why the two lists are tracked separately and must never be merged: merging them
would mark a column that genuinely changed as unwritable and silently drop the update. Reverting
the engine fix now fails that fixture by name, reporting
`unavailable_columns changed from ["body"] to []`.

### Added: every replayed event is validated, not just compared

Matching a recorded golden is not the same as being correct. A golden recorded once from a
malformed envelope would be defended by the suite forever — the comparison would pass precisely
because both sides share the malformation.

`assert_matches_golden` now runs `Event::validate()` on every replayed event before comparing.
That covers the partial-payload rules specifically: a column may not be both listed as unavailable
and present in the payload, and a key-only before-image may not also carry unavailable columns.
All 41 fixtures pass, so no existing golden was pinning a contract violation — which is worth
knowing rather than assuming.

### Fixed: the deterministic-replay diff was blind to the fields that matter most

`semantic_diff` is the **sole** comparison the golden-fixture suite performs — 40 fixtures across
three connectors, and the evidence behind the crate's deterministic-replay claim. It compared
`op`, `table`, `schema`, `source.source_name`, `before`, `after` and `before_is_key_only`.

It did **not** compare `primary_key`, `unavailable_columns`, `before_unavailable_columns`,
`envelope_version`, `source.offset`, `transaction`, or `snapshot`. Every one of those is a
deterministic function of the replayed input, and every one is a field whose regression this
release's own findings show matters:

- a change to `unavailable_columns` makes a sink write `NULL` over live data;
- a change to `primary_key` stops the event resolving a key at all, since
  `primary_key_values` is all-or-nothing over that list;
- a change to `source.offset` costs a guaranteed duplicate — or a gap — on every restart.

Any of those could have landed with all 40 goldens green. The harness reported success on
precisely the regressions it exists to catch.

All seven are now compared, and the two fields that legitimately vary per run — `ts` /
`source.timestamp`, and `snapshot_id`, which embeds the millisecond the snapshot began — are
documented as excluded with the reason, rather than being absent by omission. `snapshot` is
compared on its chunk position only, for that reason.

**All 40 recorded goldens pass unchanged under the stricter comparison**, which is what shows the
additions describe real behaviour rather than tightening arbitrarily.

Two tests keep the list honest in both directions:
`every_deterministic_field_is_actually_compared` mutates each compared field and asserts a diff
appears — it fails with the additions reverted, naming the field the fixtures would be blind to —
and `per_run_varying_fields_stay_ignored` asserts the excluded ones stay excluded, so nobody
"fixes" the suite into failing on wall-clock noise.

### Changed: the fingerprint documentation named the wrong ordering property

`fingerprint_event_stable` and `hash_json_value` both documented their determinism as
`serde_json::Map` "preserving insertion order". It does not: `preserve_order` is deliberately not
enabled, so `Map` is a `BTreeMap` and keys serialise **sorted**.

The conclusion held — sorted is deterministic, and better than insertion order here, because
insertion order would make a persisted digest depend on a connector's column ordering and two
capture paths for one row would hash apart. But the stated reason was wrong, and it is
load-bearing: a reader checking whether the digest is safe to persist was checking the wrong
property, and enabling `preserve_order` anywhere in the dependency graph would silently change
every stable fingerprint.

Both comments now name the property actually relied on. Two tests pin it:
`a_fingerprint_does_not_depend_on_column_insertion_order`, and one asserting the digest for a
fixed event against a literal — consumers persist these in dedup stores, so the value may only
move as a documented breaking change.

### Fixed: a MySQL binary column's representation depended on its value

`MysqlValue::Bytes` carries almost everything MySQL sends as a string — `VARCHAR`, `TEXT`,
`JSON`, `DECIMAL`, and also `VARBINARY` and `BLOB` — and the connector decided how to render it
from the **bytes**: text when they were valid UTF-8, hex when they were not.

That is not a representation a consumer can decode. A `BLOB` holding `hello` arrived as
`"hello"`; the same column holding `0xDEADBEEF` arrived as `"deadbeef"`, with nothing in the
event saying which happened. A consumer that hex-decodes corrupts the first row (or fails, if the
text is not all hex digits); one that reads text corrupts the second, silently. And a `VARCHAR`
containing the literal text `deadbeef` is indistinguishable from a `VARBINARY` holding those four
bytes.

The configuration reference promised binary columns were "hex-encoded", which was true only for
values that happened not to be valid UTF-8. The type-fidelity test used `X'DEADBEEF'` and
`X'0001FF'` — both invalid UTF-8 — so it passed through the hex branch and never exercised the
other one.

The column's **charset** now decides: collation `63` is MySQL's `binary`, and a character-typed
column carrying it is a binary column. The column *type* cannot tell you — `BLOB` and `TEXT`
share `MYSQL_TYPE_BLOB`, `VARBINARY` and `VARCHAR` share `MYSQL_TYPE_VAR_STRING`, `BINARY` and
`CHAR` share `MYSQL_TYPE_STRING` — which is why only the charset works.

No index arithmetic was written for this: `mysql_common` already resolves each binlog column's
charset from the table-map's `DEFAULT_CHARSET`/`COLUMN_CHARSET` metadata using the same
character-column indexing its own value parser uses, and exposes it as
`Column::character_set()`. The result-set path gets the collation id from the column-definition
packet. Getting that indexing wrong would hex-encode real text, which is worse than the bug, so
it matters that it is the library's and already exercised by its own parsing.

A charset of `0` — metadata absent — keeps the previous byte-derived behaviour rather than
reclassifying every string column as binary. `binlog_row_metadata = FULL` is already required for
column names and key flags, so present is the normal case.

The integration fixture gains `ascii_bytes VARBINARY(16)` holding `X'68656C6C6F'` — valid UTF-8 in
a binary column, the case that was never covered — and the `VARBINARY` assertion is now exact
equality with `"deadbeef"` rather than "hex or base64", which accepted anything.

Covered by `a_binary_column_is_hex_encoded_whatever_its_bytes_happen_to_be` and
`the_charset_and_not_the_type_decides`, both confirmed to fail with the charset check disabled,
plus `non_character_columns_are_never_hex_encoded` — hex-encoding a `DECIMAL` or `JSON` value
would be unrecoverable garbage, and both arrive as `Bytes`.

### Fixed: the column type mapping table still described pre-0.11 JSON numbers

Documentation, and it contradicted both the implementation and the README.

0.11.0 made every column value text. The configuration reference's mapping table was not updated
with it, and still listed integers and floating point as JSON `number` and booleans as
`boolean or number`. An integrator reading it would build a consumer expecting `after.id` to be a
JSON number and find a quoted string — the exact confusion the text contract exists to prevent.

The table now says what happens, with the rule stated once rather than implied per row, and a
note that it described numbers before 0.11.0 so a reader upgrading knows what changed.

The binary row also claimed a single "hex-encoded" form for all three connectors, which was never
true: PostgreSQL emits its own `\x`-prefixed hex, MySQL bare lowercase hex, and SQL Server
whatever `FOR JSON PATH` produces for `varbinary`. There is now a per-connector table. SQL
Server's exact form is deferred to its integration test rather than asserted here, because it is
`FOR JSON PATH`'s behaviour rather than something this crate chooses.

**Nothing pinned the text contract in a test.** `postgres_value_representation_integration` asserted
that the snapshot and stream paths *agree* on each column's JSON type — which two paths both
emitting numbers would satisfy. It now also asserts every scalar is a string, on both paths.

### Fixed: a deliberate re-snapshot was silently dropped by the idempotency guard

Found while adding the on-demand row filter below, which makes re-snapshotting a table a
first-class operation and so made this reachable in a way it had not been.

A snapshot `Read` event's offset identifies the **row**, not a log position — it has no log
position — so re-reading an unchanged row produced a byte-identical event. The runtime's
idempotency guard is **on by default**, and it correctly classified that event as a replay and
dropped it.

So an operator who re-requested a snapshot got `enqueued: 1` back and **no rows**. The component
whose entire purpose is protecting delivery discarded the delivery that was asked for, with
nothing logged. Same failure for a re-snapshot with a narrower filter, which is the shape the new
`SnapshotRequest` makes easy to ask for.

Neither half was wrong on its own, which is why it survived: the guard's fingerprint deliberately
covers content and position rather than wall-clock time, and the snapshot offset is deliberately
row-derived and stable across restarts. What was missing is that nothing recorded *which snapshot
attempt* produced a row.

`IncrementalSnapshotState` gains `generation: u32`, included in the synthetic offset. It advances
on every request and across a stop — a stop discards the table list, so a later request would
otherwise restart at generation 0 and collide with the run it abandoned. A chunk re-read after a
mid-snapshot reconnect stays in its generation and is still deduplicated, so the guard keeps doing
its job. Persisted, so the offsets remain stable across a restart as documented.

`#[serde(default)]`, so existing checkpoints load as generation 0.

The guard's own documentation now carries this, because the dependency runs the opposite way from
how it looks: the guard knows nothing about snapshots, and the driver is responsible for making
distinct reads distinguishable. `a_re_snapshotted_row_survives_the_idempotency_guard` drives the
real driver twice through the real guard and fails if either half regresses;
`a_replay_within_one_generation_is_still_suppressed` pins the behaviour that must **not** change.

### Fixed: `table_conditions` was silently ignored for on-demand snapshots

**Reported by the `rustcdc-server` maintainers (B-4), reproduced against a live PostgreSQL, and
confirmed here.** Their diagnosis was exactly right, including the mechanism.

The row filter was applied at two of the three places a table gets resolved — the startup
tables and the tables adopted from a checkpoint — and **not** at `enqueue_tables`, which
services `StreamHandle::request_snapshot_tables` and therefore every on-demand request. The
driver did not retain the config at all: it was a by-value parameter to `new`, dropped once the
startup tables were resolved, so honouring the filter there was *structurally impossible*.

An operator scoping a backfill to one tenant and firing the request got the entire table.
Nothing reported it; the only symptom is volume, indistinguishable from "that table is big".

**One thing the report understated.** The two paths did not merely disagree about whether to
filter — they disagreed with each other. A runtime-requested table ran unfiltered, and then a
restart adopted it from the checkpoint **with** the filter applied. The rows delivered for that
table therefore corresponded to no single predicate, and where the split fell depended on when
the process happened to restart. That is worse than being unfiltered throughout, because the
result is not reproducible.

Fixed by resolving the condition in **one** function, `describe_with_condition`, called from all
three sites, with the configured conditions retained on the driver for the lifetime of the
snapshot. `describe_table` still leaves `condition` unset, so a backend cannot get it wrong
either.

Also fixed on the same path: re-requesting a **finished** table rewound it but kept its old
spec, so a new request ran under the *previous* request's filter. It now adopts the freshly
resolved spec.

Consumers that guarded against this by rejecting `table_conditions` keys absent from `tables`
can drop the guard.

Covered by `a_runtime_requested_table_gets_the_configured_condition`,
`the_runtime_and_restart_paths_resolve_the_same_condition`,
`re_requesting_a_finished_table_adopts_the_new_condition` — all confirmed to fail with the fix
reverted.

### Added: an on-demand snapshot request carries its own row filter

**Requested as F-8**, and the clean fix for B-4 above.

The filter is a property of the *request*, not the deployment. "Backfill tenant 42's orders" is
a one-off, and routing it through static configuration means editing a config file and
restarting the process to run something that was meant to be a signal. Debezium's
`execute-snapshot` carries `data-collections` and `additional-conditions` together for the same
reason, so a consumer exposing that shape over an API now has somewhere to put the condition.

New `SnapshotRequest`, and the request path takes it:

```rust
use rustcdc::source::SnapshotRequest;

runtime
    .request_incremental_snapshot_filtered(
        SnapshotRequest::new(["public.orders"]).with_condition("public.orders", "tenant_id = 42"),
    )
    .await?;
```

`RuntimeControl::request_incremental_snapshot_filtered` is the same operation from a `&self`
handle, which is the shape an admin endpoint actually has.

A request condition **overrides** the configured one for the same table; a table with no
override keeps its configured filter, so static configuration stays meaningful. Same trust note
as the config field: raw SQL, trusted input, not a tenancy boundary.

**Breaking:** `StreamHandle::request_snapshot_tables` now takes `SnapshotRequest` instead of
`Vec<String>`. `SnapshotRequest: From<Vec<S>>`, so a call site passing a vector needs `.into()`.
`CdcRuntime::request_incremental_snapshot` and `RuntimeControl::request_incremental_snapshot`
keep their signatures and delegate with an empty condition map.

### Added: `IncrementalSnapshotState` reports the effective row filter

**Requested as F-9**, and it is the cheapest possible defence against B-4 recurring.

`IncrementalSnapshotTableState` gains `condition: Option<String>`, holding the filter actually
in effect after merging the request over the configuration. Without it, an operator looking at
`orders: 3,000,000 rows emitted` has no way to tell a filter that applied from one that was
silently ignored — which is precisely the question B-4 makes people ask, and it was
unanswerable from outside.

`#[serde(default)]` and `skip_serializing_if`, so existing checkpoints load unchanged and
unfiltered tables add nothing to the record.

### Changed: the rewind guard no longer refuses a custom source's opaque offset

**Reported as F-10.** Filed as documentation; it was slightly more than that.

`StoredCheckpointRecord::from_offset` did `serde_json::from_slice(&offset.encode()?)`, so it
returned `SerializationError` for any `Offset` whose encoding is not JSON. The rewind guard was
made public *for* third-party checkpoint backends, and this made it unavailable to exactly those
backends — at runtime, with an error naming nothing useful.

The refusal also bought nothing. `stream_position_regression` reads named fields and only knows
the source types this crate ships; for anything else it declines to guess and returns `None`. So
the position comparison the JSON was needed for would have been skipped either way.

A non-JSON offset from a source type the guard does not compare now records `null` and keeps the
committed-event-count check, which is the half that does apply. For a **built-in** source type a
non-JSON encoding is a defect rather than a design choice, and still fails — with an error that
names the source type and says why the encoding matters.

New `checkpoint::compares_stream_position(source_type)` makes the distinction inspectable rather
than something to infer, and `Offset::encode`'s documentation now states what a JSON encoding
does and does not buy: not the shipped comparison, but the ability to write your own on top of
the decoded record.

Covered by `a_custom_sources_non_json_offset_still_yields_a_usable_record`,
`a_built_in_sources_non_json_offset_is_refused_with_a_named_reason`, and
`the_advertised_scope_matches_what_the_guard_actually_compares`, which pins the advertised scope
against the match arms so the two cannot drift.

### Fixed: `stop_incremental_snapshot` was silently undone by the next restart

**Breaking** (state format; `#[serde(default)]`, so old checkpoints load unchanged).

A stop cleared the per-table cursors, and the driver seeds one entry per **configured** table
on startup — so a configured table with no persisted entry looked exactly like a table that had
not started yet. The next deploy re-ran the whole backfill from row zero.

That is the opposite of what the call is for. An operator stops a multi-hour snapshot to take
load off a production primary; the load comes back on the next restart, larger, because it
starts over. And the driver's own log line claimed the opposite would happen: *"the next
checkpoint clears the persisted state, so a restart will not resume it"* — true only for tables
requested at runtime, which are the ones absence *does* correctly describe.

`IncrementalSnapshotState` gains an explicit `stopped: bool`. Absence of entries and
abandonment are now different things: a stopped snapshot seeds no configured tables and stays
stopped until `request_incremental_snapshot` asks for them again, which clears the flag — the
flag must not become a one-way latch, or a re-request would vanish on the next restart for the
same reason.

`#[serde(default)]`, so a checkpoint written before the field existed loads as "not stopped",
which is the previous behaviour and the right reading of a state written by a build with no way
to express a stop.

The remaining durability note is unchanged and deliberate: the flag becomes durable with the
next checkpoint write, and a crash before it resumes a snapshot that can simply be stopped
again. Forcing a synchronous checkpoint would let an operator action rewrite the stream
position, which is the worse trade.

Covered by `a_stopped_snapshot_stays_stopped_across_a_restart` (fails with the fix reverted),
`requesting_a_table_clears_the_stopped_flag`, `a_state_without_the_flag_is_not_read_as_stopped`.

### Fixed: an unbounded SCRAM iteration count was a server-triggered CPU denial of service

The SCRAM-SHA-256 iteration count is chosen by the **server** and is the loop bound of a PBKDF2
derivation the **client** then performs. PostgreSQL's `scram_iterations` accepts anything up to
`INT_MAX`, and neither RFC 5802 nor libpq imposes a ceiling, so an `i=4294967295` — from a
misconfiguration or a hostile server — asked this client for roughly four billion HMAC-SHA256
rounds. That is minutes to hours of pure CPU per connection attempt, free for the server to
trigger and indistinguishable on the wire from a slow handshake.

Two changes:

- **A cap.** Counts above 1,000,000 are refused with an error naming the server setting to
  change. That is ~250× PostgreSQL's default of 4096 and past any deliberate hardening (OWASP's
  PBKDF2-SHA256 guidance is 600k), so a legitimate server never reaches it while the worst case
  stays under about a second.
- **Off the caller's executor.** The derivation now runs on `spawn_blocking`. It is CPU work of
  remote-chosen duration, and this crate runs inside the embedder's Tokio runtime — deriving
  inline stalls a worker thread for the whole derivation, and on a current-thread runtime stalls
  every other task in the process. The same reasoning already puts `FileCheckpoint`'s `fsync` on
  a blocking worker. A handshake happens once per connection, so the spawn costs nothing
  measurable.

`ScramExchange::client_final` is therefore `async` now. It is `pub(super)`, so this is not a
public API change.

Covered by `an_absurd_iteration_count_is_refused_before_the_derivation_runs` and
`an_iteration_count_at_the_cap_is_still_honoured`; the RFC 7677 vectors still pass unchanged.

### Fixed: the in-flight transaction query could error instead of working

Follow-up to the watermark fix below, found while hardening code that has no local test server.
The id reduction was written as `pg_snapshot_xip(...)::text::bigint` and masked in Rust —
but that cast **errors** once an `xid8` exceeds `i64::MAX`, which would turn a
wraparound-epoch database into a hard failure of every chunk read rather than a working
snapshot. The reduction now happens in SQL via `numeric`, which cannot overflow, and the modulo
guarantees the result fits `bigint` before it is read.

### Added: a live test for the one thing that could silently break the watermark fix

The watermark bracket rests on the in-flight transaction ids being on the **same scale** as the
`tx_id` the connector reports. They are different types at source — `pg_snapshot_xip` yields
epoch-extended `xid8`, pgoutput's `BEGIN` carries a bare 32-bit `xid` — so the connector strips
the epoch.

If that reduction is ever wrong, nothing fails loudly: the set simply never matches, the bracket
degrades to the position-only test it replaced, and the race returns with every driver-level
test still green, because those use a fake backend that defines both scales itself. Only a live
server can check the two real ones line up.

`tests/postgres_snapshot_visibility_integration.rs` does it deterministically, without racing an
fsync: open a transaction and leave it uncommitted, assert the backend's own query reports its
id on the reduced scale, then commit and assert the delivered event's `transaction.tx_id` is
that same number. The last step is the half a unit test cannot fake — it is pgoutput's own
value. Wired into the CI matrix and the evidence script.

### Fixed: a truncated composite primary key produced a write that addressed the whole tenant

**Breaking.** `Event::primary_key_values()` used to build a key from whichever declared key
columns happened to be present in the row image, returning `None` only when *none* of them
were. For a single-column key that is the same thing. For a composite key it is not:

```text
primary_key = ["tenant_id", "id"]
after       = { "tenant_id": 7, "name": "…" }     // `id` absent
before      → Some({ "tenant_id": 7 })            // looks like a valid key
```

Nothing downstream could tell that apart from a real key. `RowWrite::Delete { key }` carried it
into `DELETE FROM t WHERE tenant_id = 7`, which removes **every row of that tenant**; an upsert
collapsed the tenant onto one row; as a message key it merged distinct rows into a single
log-compaction group. All silent, and none of it recoverable from the event stream — the
delivered events never described those rows.

`primary_key_values()` is now all-or-nothing: any missing key column yields `None`, so the event
routes to `RowWrite::None { reason: NoRowWrite::MissingPrimaryKey }` and a sink has to handle it
explicitly. A visible gap beats an invisible over-write.

The transform-pipeline guard that rejects a stage for destroying the message key got stronger
for free: a projection or rename that drops *one* column of a composite key now trips it, where
before it silently emitted the partial key.

**Migration:** a sink that matched `RowWrite::Delete`/`Replace` and ignored `RowWrite::None` now
sees `None` for events it previously "handled" with a wrong key. That is the bug surfacing, not
a new one — but log or alert on `NoRowWrite::MissingPrimaryKey` rather than dropping it, because
it means the source is not supplying the full key (on PostgreSQL, usually a `REPLICA IDENTITY`
that does not cover it).

### Fixed: a custom source's `resume_offset_for` was discarded

`StreamHandle::resume_offset_for` is documented as the hook a connector uses to say "an
event's own offset is not where a restart resumes", and as what "the runtime uses for both the
durable checkpoint and the source-side confirmation". It was only ever consulted on the
PostgreSQL path. `build_checkpoint_offset`'s generic branch — the one every custom `impl Source`
takes — read `event.source.offset` directly.

So a third-party connector whose log filters at transaction granularity, which is the exact
situation the override exists for, implemented it correctly and then took the guaranteed
duplicate-per-restart the PostgreSQL connector was fixed for. Nothing surfaced it: the override
was called by no one, the checkpoint looked plausible, and the duplicates arrived one deploy
later.

Every branch now routes through it, so the built-in connectors and a registered custom source
get identical treatment. The default still returns `None` and falls back to the event's own
offset, so MySQL and SQL Server — whose offsets are already exclusive boundaries — are
unchanged. Covered by `a_custom_sources_resume_position_reaches_the_checkpoint`, which fails
with the fix reverted.

This also repaired `cargo clippy --lib --no-default-features -D warnings`, which had been
failing on `resume_offset_for` as dead code: with no connector features enabled, nothing called
it. CI lints `--all-features` only, so the foundation-only profile the README documents did not
pass its own lint gate.

### Fixed: the incremental-snapshot watermark bracket ignored commit visibility

The DBLog override window suppressed a chunk row when a live event for the same key landed in
`(low, high]`. That test assumes anything at or below the low watermark is already visible to
the chunk `SELECT`, and **on every supported database it is not**: reaching the log and becoming
visible are separate steps. PostgreSQL advances `pg_current_wal_lsn()` when it writes the commit
record, flushes it, and only then clears the transaction from the proc array. MySQL's binlog
position advances at the flush stage, before the InnoDB engine commit.

A transaction caught in that gap sits *below* the low watermark and is still invisible to the
chunk read. The chunk therefore held its **pre-image**, the position test did not suppress it,
and the chunk row was emitted after the newer stream event — resurrecting the stale value. The
window is one commit's flush-to-visibility gap, an fsync long under `synchronous_commit = on`;
over a multi-hour snapshot of a hot table it is not theoretical.

The fix makes bracket membership a **visibility** question rather than an ordering one, and gives
it to the backend, which is the only party that knows what evidence its engine offers:

```rust
fn event_in_bracket(&self, event, position, low, high) -> BracketPosition   // default: ordinal
```

The driver observes the low watermark **before** the chunk read and the high one **after** it, so
each carries the visibility evidence taken at the right moment. An earlier attempt instead had the
backend return a set of in-flight transaction *ids*; it was withdrawn, because MySQL has no id on a
scale a binlog event shares, and because a per-engine visibility test is what the question actually
needs.

Per connector:

- **PostgreSQL** overrides it from `pg_current_snapshot()`, captured alongside the LSN in one
  round trip, and asks whether the event's `xid` was invisible to the low watermark's snapshot:
  `xid >= xmax || xip.contains(xid)`. Both halves are required — the first shipped version of this
  fix used only the `xip` list, and a live server showed the mid-commit case reports the in-flight
  xid *equal to* `xmax` with `xip` empty, so the very case the fix existed for slipped through.
  Closed, and validated against a live PostgreSQL rather than argued.
- **SQL Server** needs nothing. `fn_cdc_get_max_lsn()` reports what the capture job has already
  harvested, so its watermark *lags* visibility instead of leading it — the safe direction, at
  the cost of harmless over-suppression.
- **MySQL / MariaDB: closed, by a different mechanism.** No in-flight *transaction id* is
  available on a scale a binlog event shares — but the executed-GTID set closes the same gap
  without needing one, and this release adopts it. See the entry above.

`event_in_bracket` has a default so third-party backends still compile, but accepting the
default is a correctness decision — the trait documentation says so, and says which way to go when
your database offers no visibility evidence beyond a log position.

Regression tests drive the real state machine and fail with the fix reverted:
`a_transaction_below_the_low_watermark_but_still_invisible_is_suppressed`,
`an_unrelated_transaction_below_the_low_watermark_suppresses_nothing`,
`the_high_watermark_still_bounds_the_in_flight_set`.

### Fixed: the override window lost unchanged-TOAST columns it could have recovered

Suppressing a *complete* chunk row in favour of an *incomplete* stream event traded one gap for
another. A PostgreSQL unchanged-TOAST `UPDATE` omits the large column, so its event is a
`RowWrite::Merge` — and a merge into a row the consumer does not have yet, the normal case during
a first snapshot, applies nothing. The chunk row that carried the column had just been dropped,
so no delivery contained it. Silent, and narrow enough to survive a staging soak: it needs a row
whose value crosses the ~8 KB TOAST threshold, updated without touching that column, inside the
watermark bracket of the chunk containing it.

Emitting the chunk row anyway is not the fix — placing its pre-image after a newer event
resurrects every *other* column's stale value, which is worse. Instead the **event is now
repaired from the chunk's own image of that row** and delivered as a complete
`RowWrite::Replace`, so the suppression costs nothing.

`Event::unavailable_columns` says such a value is unrecoverable because reading it back
out-of-band races concurrent writes. That objection does not apply here, and the reason is the
whole argument:

- The value is not a fresh read. It is **this chunk's** `SELECT`, at a snapshot whose position
  the driver knows.
- `unavailable_columns` means the `UPDATE` did not modify those columns, so their post-event
  value equals their value at the start of the event.
- Anything that could have changed a column in between is another transaction committing after
  the chunk snapshot — therefore also inside the bracket, therefore already folded into the
  chunk's image. If it modified the column it carried it; if not, the chunk value stands.

The driver knows every write between the read and the event. That is exactly what an out-of-band
read does not, and it is why this is a repair rather than a guess. The chunk row doubles as the
shadow image, updated by each in-bracket event, so a later event omitting a column an earlier one
wrote is filled with the *new* value.

Deliberately bounded. Only columns the chunk actually read, only for that key's own row. An event
for a key outside the current chunk passes through untouched — nothing is being suppressed for it,
so nothing is lost and nothing may be invented. An event past the high watermark is left alone
too: the chunk is delivered first, so the consumer has the row and the merge is correct. A column
that genuinely cannot be filled — a schema change inside the chunk window — is logged at WARN with
the table, key and columns rather than passing silently.

The `Event::unavailable_columns` and API-guide notes now carry the exception, so the
documentation no longer contradicts the behaviour.

Six tests, three of which fail with the repair reverted:
`an_omitted_toast_column_is_filled_from_the_chunks_own_image`,
`a_later_event_is_filled_from_an_earlier_events_value_not_the_chunks`,
`a_partial_before_image_is_filled_from_the_pre_event_state`,
`a_repaired_event_still_validates`, `an_event_for_a_key_outside_the_chunk_is_left_alone`,
`an_event_past_the_high_watermark_is_not_repaired`.

### Fixed: filter thresholds compared through `f64`

The crate emits column values as text specifically because a JSON number is an IEEE-754 double
by the time most consumers see it. `FilterProjectionTransform`'s ordering operators then parsed
both sides back into `f64`, reintroducing that loss at the point where it decides whether a row
is kept:

```text
9007199254740993 > 9007199254740992   // f64: false. Both round to the same double.
```

A threshold filter on a snowflake id or a `numeric(38,4)` amount silently dropped or kept the
wrong rows. `Lt`/`LtEq`/`Gt`/`GtEq` now compare exact decimals — sign, then integer digits by
length and lexicographically, then fraction digits — with no mantissa ceiling and no new
dependency.

**Behaviour change:** exponent notation (`1e3`) is no longer accepted and evaluates to `false`,
as any non-numeric operand already did. Normalising `1e3` against `1000` needs machinery this
does not have, and a rule that quietly mis-orders is worse than one that visibly matches
nothing. Write the expanded form.

### Changed: table include/exclude lists take glob patterns

**Breaking.** `table_include_list` and `table_exclude_list` matched **exact strings only**, while
the sink router's `table_matches` matched globs, and nothing documented the difference. So
`table_exclude_list = ["public.tmp_*"]` excluded nothing at all — indistinguishable from a set of
tables that never changed — and on the include side an allowlist matching nothing is
indistinguishable from an idle database. Debezium's equivalents take regexes, so operators
arrive expecting patterns to work.

There is now one matcher, shared by routing and connector filtering, with the pattern table
documented in the [configuration reference](site/content/docs/config-reference.md). `*` and `?`
work inside a segment and do not cross the `.`; blank entries are ignored rather than treated as
catch-alls.

Two related fixes came with it:

- **An unqualified entry is schema-agnostic**, so `table_include_list = ["users"]` captures
  `public.users` *and* `tenant_private.users`. That was already true and undocumented, and on an
  allowlist it is a widening of the thing the list exists to bound. It stays — MySQL callers name
  tables bare — but `connect()` now logs a WARN naming each unqualified include entry. The public
  `table_matches` doc table also claimed a bare pattern matched "bare-table only", which
  contradicted both the code and its own test; it now describes what happens.
- **The glob matcher no longer backtracks exponentially.** The recursive form ("consume nothing,
  else consume one byte, recurse both ways") does not return in useful time on
  `a*a*a*a*a*b` against a run of `a`s. Patterns come from operator config rather than untrusted
  input, so this was a latency cliff rather than a vulnerability — but a config typo should not
  be able to hang a pipeline. Replaced with greedy matching and a single backtrack point.

**Migration:** if a list carried a literal `*` as a no-op placeholder, it is now a catch-all.
Audit both lists before upgrading. Entries without `*` or `?` behave exactly as before.

### Fixed: container-backed tests ran out of stack on Linux, and two CI jobs ran the wrong suites

Three of the container suites — `postgres_incremental_snapshot_reconnect_integration`,
`postgres_handoff_integration` and `postgres_snapshot_integration` — passed with under 15% stack
headroom: measured against the built binaries, all three overflow at 1.75 MiB and pass at 2 MiB,
which is exactly what libtest gives a test thread. A debug build's un-inlined poll chain
(testcontainers' Docker API futures, `tokio-postgres`, the snapshot driver) costs that much, and
x86_64 Linux frames are slightly larger than aarch64 ones — enough that CI aborted the whole binary
with `fatal runtime error: stack overflow`. Because that is a SIGABRT rather than a test failure, the
suite reported no result and the log looked like a crash in the connector.

The threshold is identical before and after this release's changes (measured at both commits), so
this was a standing cliff rather than a regression. A new `.cargo/config.toml` sets
`RUST_MIN_STACK = "16777216"` for the whole repository — centrally, because the shape is shared by
every container suite, and a per-test workaround would leave the next one for CI to find. An
unbounded recursion still fails, since it exhausts 16 MiB as readily as 2 MiB.

Separately, two CI steps passed `--test <one_suite> --examples --tests`. `--tests` selects *every*
test target, so those jobs ran the entire integration suite under one suite's name — and two of this
round's failures were consequently reported against the wrong connector. Both tests build their own
example with `cargo build --example ...` before spawning it, so the flags were never needed. Each
job now runs exactly the suite it is named for.

This affects contributors and CI only; no library behaviour changes.

### Fixed: the policy gate passed local-only markdown links, and no document mentioned `cargo fmt`

Two gaps in the checks themselves, both found by CI rejecting a tree that had passed every local
gate.

The markdown link check tested `-e path` — existence on the author's disk. A **gitignored** target
resolves there and nowhere else, so a link to a local-only file looked correct locally and broke for
CI and every reader. That is how a link to a local audit note reached a released changelog. The gate
now also rejects any link whose target `git check-ignore` matches.

Separately, no file in the repository mentioned `cargo fmt`, though CI fails the build on
`cargo fmt --check`. Formatting is invisible to the compiler and to every test, so a tree that
builds clean and passes 1,103 tests can still be rejected — as one was, on `tests/` files. The
contributing guide now lists `cargo fmt --all` and `scripts/ci-policy-gate.sh` as the local
equivalents of CI's `quality` and `policy-gate` jobs, since a checklist that omits a gate CI
enforces is worse than no checklist.

## 0.11.0

A correctness release. Six blockers found and closed — four distinct failure modes: silent
loss of events the caller never saw, guaranteed duplication on every restart, stale rows
written over newer values, and two states a pipeline could not recover from without
hand-editing files. Every one carries a regression test that fails without its fix, most of
them against a live database.

It is also a **breaking** release for anyone reading column values: they are now text on every
connector and every capture path. See the entry below for why, and for the one-line migration.

Four conditions remain open on a 1.0 release, none of them a correctness gate: there is no
end-to-end throughput measurement (stated as an evidence gap rather than inferred from the
microbenchmarks); the `sqlserver` feature's advisory set needs re-checking on each `tiberius`
release; `stop_incremental_snapshot` is durable only from the next checkpoint write; and
`core/runtime.rs` remains large enough to be worth splitting further.

Some of these came from the `rustcdc-server` maintainers reporting against 0.10.0. Every
report was checked against the source before acting on it; one had a diagnosis that was right
about the symptom and wrong about the mechanism, and its suggested fix would not have worked.

### Fixed: a clean restart re-delivered the last transaction, every time

Reproduced against PostgreSQL 16 and now covered by
`tests/postgres_restart_resume_integration.rs`: start, insert one row, idle, shut down
cleanly, restart with **no new writes** — and the row arrives again.

The report diagnosed `START_REPLICATION` as inclusive and suggested resuming from
`checkpoint_lsn + 1`. The symptom was right and the mechanism was not, which matters because
the suggested fix does not work. PostgreSQL logical decoding filters at **transaction**
granularity (`SnapBuildXactNeedsSkip`: skip iff the transaction's *commit record* LSN is
below the requested start). A change's own LSN always precedes its transaction's commit
record, so resuming from `X` — or from `X + 1` — still satisfies `commit_lsn >= start` and
replays the entire transaction, not just the record at `X`.

Under `SqlPeek` it was not a bounded duplicate at all. The peek is non-consuming and has no
client-side position filter, so the transaction was re-emitted on **every poll**: the
reproduction saw 20 copies in 20 polls. The report measured "the whole last batch", which
undercounted it.

The only position that skips the transaction is the one *after* its commit record, which
pgoutput reports as the COMMIT message's `end_lsn`. New on the trait:

```rust
fn resume_offset_for(&self, event: &Event) -> Option<String>
```

`StreamHandle::resume_offset_for` translates a delivered event into the position a restart
must resume from once it is committed. The runtime uses it for **both** the durable
checkpoint and the source-side confirmation, so replication-slot retention and restart
duplicates are fixed together. The default returns `None`, meaning "the event's own offset is
already a boundary" — which is correct for MySQL (binlog `log_pos` is the *next* event's
position) and SQL Server (the window query already calls `sys.fn_cdc_increment_lsn`), and
both were verified rather than assumed.

The PostgreSQL checkpoint offset is now a transaction boundary, which also makes it
monotonic — the previous non-monotonicity that `stream_position_regression` had to tolerate
was a consequence of storing per-change LSNs.

### Fixed: `poll_event_batch` was raced inside `select!` by the crate's own APIs

The report is correct that the future is not cancel-safe: between the source handing over a
batch and the runtime staging it, the events exist only inside the future, which awaits the
durable schema-history write and the transform pipeline first. Dropping it there discards
events that have left the source's buffer, and events added by `enqueue_event` have no source
to replay from at all.

It is now documented under a `# Cancel safety` heading — and, more to the point, **the crate
was doing exactly this itself**. `event_batches_cancellable` raced the token against the poll
in a `select!`, and `run_to_completion` (added earlier in this cycle) copied the pattern. Both
now check the token *between* polls, so cancellation costs up to `max_poll_wait_ms` — the
budget a poll already returns within — instead of silently dropping a batch.

### Fixed: `flush_all` / `close_all` flattened every sink error to Terminal

`TableRouter::send` passes a sink's error through untouched, so a broker connection reset is
`ErrorKind::Transient` and retried. The flush and close paths collapsed everything into
`StateError`, i.e. `Terminal`. The same failure was therefore retried or fatal depending on
*where* it surfaced — decided by batch boundaries rather than by anything an operator
controls.

New `Error::Aggregate { kind, detail }` reports several failures under the most severe kind
present, with `Error::kind()` returning it so `match error.kind()` keeps working. Severity is
ordered by `ErrorKind::severity()` — `Transient` < `Backpressure` < `Configuration` <
`Terminal`, the order of how much a caller must change before retrying — exposed as a method
rather than an `Ord` impl so the ranking cannot drift with declaration order.

`Error` is `#[non_exhaustive]`, so the new variant is additive.

### Fixed: the `SqlPeek` rustdoc named a reason that is not one

It listed `TransportConfig::RustlsConfig` among the reasons to fall back to `SqlPeek`,
"whose pre-built verifier the streaming client cannot consume". The streaming client builds
its own connector and uses an injected config as-is. The bullet was pushing embedders toward
the transport whose cost grows with the source's longest-running transaction, for no reason.

### New: `CdcRuntime::incremental_snapshot_state()`

```rust
pub fn incremental_snapshot_state(&self) -> Option<IncrementalSnapshotState>
```

Live per-table progress — snapshot id, keyset cursor, completion flag, row and chunk counters
— read from the driver rather than from a persisted checkpoint. Also on
`RuntimeAdminSnapshot::incremental_snapshot`, so anything already rendering that struct gets
it for free.

`&self` is the point: an embedder's event loop holds `&mut CdcRuntime` for its lifetime, so
`&mut` would force the answer through a channel. Before this, an operator who triggered
`request_incremental_snapshot` could learn how many tables were accepted and nothing after
that, which for a multi-hour backfill was the whole operational experience.

### New: the checkpoint rewind guard is public

`stream_position_regression` is now `pub`, and `validate_checkpoint_progress` applies it plus
the event-count rules in the same order `FileCheckpoint::save` does — over a new
`StoredCheckpointRecord`. `FileCheckpoint` now calls the shared helper rather than its own
copy, so the two cannot drift.

The documentation says to call it **before** the durable write. That is the mistake the
report describes making: a mirror-then-validate ordering let a rewound position reach the
authoritative store and reported the error afterwards.

### Fixed: replication-slot lag was only sampled while the pipeline was idle

`last_slot_lag_bytes` was assigned only inside the idle-advance branch, which is gated on the
slot being caught up *and* on `slot_idle_advance_interval_ms > 0`. So the metric refreshed
only when lag was uninteresting, went stale exactly while the pipeline was behind, and was
never sampled at all when idle advance was disabled.

New `measure_slot_lag` on the provider is read-only — a `pg_current_wal_lsn() -
confirmed_flush_lsn` read for `SqlPeek`, and free for streaming replication, which already
receives the server's write position on every keepalive. It is sampled on a timer regardless
of the caught-up state; `idle_advance` keeps its guard, because that one jumps the slot to
the current WAL position and would discard an unconsumed backlog.

`replication_slot_lag_bytes()` now returns `None` until the first *measurement* rather than
until the first idle advance.

### New: `rustcdc::rustls_client_config`

The `TransportConfig` → `rustls::ClientConfig` mapping moved from `source::postgres::query`
into `core`, gated on `tls` alone, and is public. An embedder opening one extra connection to
the same source — a lag sampler, a schema probe, an operator tool — no longer reimplements
which root store is used when `ca_cert_path` is absent, the refusal of
`allow_invalid_certificates`, or requiring `client_cert_path` and `client_key_path` together.

It also installs the crypto provider explicitly. `rustls::ClientConfig::builder()` **panics**
rather than erroring when no process-wide provider is installed, which happens as soon as a
dependency graph links more than one — and on a background task that panic takes out a
worker thread. That trap is now behind the export instead of ahead of every embedder.

### New: snapshot pause / resume / stop

```rust
runtime.pause_incremental_snapshot().await?;    // idempotent, returns the previous state
runtime.resume_incremental_snapshot().await?;
runtime.stop_incremental_snapshot().await?;     // returns tables abandoned
```

The live change stream is untouched in every case: only chunk reading is affected, so a
backfill loading a production primary during business hours can be held until the evening
without stopping capture. Before this the only answer was stopping the pipeline and clearing
the checkpoint, which also stopped capture.

Three decisions worth stating, because they are the ones that make it usable rather than
merely present:

* **Pause takes effect at a chunk boundary.** A chunk already read is merged and delivered
  first. Stopping mid-chunk would either discard a read the source has already paid for, or
  strand a merged chunk whose cursor can never be promoted — and the cursor is what makes the
  snapshot resumable at all.
* **The paused flag is durable.** It rides in `IncrementalSnapshotState` next to the chunk
  cursors, so the same atomic checkpoint record carries both. Without that, a pause taken to
  protect a primary would silently lift on the next deploy — the opposite of what was asked
  for. The field is `#[serde(default)]`, so an older checkpoint loads as "not paused".
* **Stop drops undelivered *snapshot* rows but keeps held-back *log* events.** The snapshot
  rows are reads the operator has just asked to stop producing; the log events belong to the
  live stream and discarding them would lose change data.

Stop is deliberately not durable in the same way: the persisted state is cleared by the next
checkpoint write, so a crash in that window resumes the snapshot. Forcing a synchronous
checkpoint from a control path would let an operator action rewrite the stream position, which
is a worse trade than a rare resume of something that can simply be stopped again.

`StreamHandle` gains `set_snapshot_paused` and `stop_snapshot`, both defaulting to
`NotImplemented` so a handle that drives no snapshot says so rather than silently accepting.

### New: `CdcRuntime::control_handle()` — control operations from another task

```rust
let control = runtime.control_handle();     // cloneable, `&self`
tokio::spawn(async move {
    control.pause_incremental_snapshot().await
});
runtime.run_to_completion(shutdown).await?;
```

An event loop holds `&mut CdcRuntime` for its whole lifetime, so every control operation was
otherwise unreachable from an admin endpoint without the embedder hand-building an
mpsc/oneshot bridge and a drain point. `RuntimeControl` is that bridge, written once in the
place that owns the invariants — and the next control operation lands for free.

Reads and writes are handled differently on purpose:

* **Commands** go through the queue and are applied between polls. Not as a `select!` arm —
  `poll_event_batch` is not cancel-safe, so racing it would drop events. Latency is therefore
  bounded by the poll interval, and a loop that has stopped turning leaves a command waiting;
  wrap in `tokio::time::timeout` if the caller has an SLO. Dropping the runtime resolves
  outstanding commands with an error rather than hanging, and `is_connected()` reports it.
* **Progress** is read from a snapshot the runtime republishes every poll, so
  `RuntimeControl::incremental_snapshot_state()` is a plain non-blocking `fn` that cannot be
  starved by a busy pipeline or hang behind a stalled one. It is stale by at most one poll,
  which is the right trade for a number an operator refreshes in a dashboard.

`IncrementalSnapshotState` also gains `rows_emitted()` and `tables_remaining()`, so the common
progress readout is one call rather than a fold.

### Fixed: MariaDB wrote a corrupted binlog file name into the checkpoint

Found by writing the restart-resume suite the docs' claims had never been measured against.
Against MariaDB 10.6 the ROTATE event's name field arrives as
`mysql-bin.000002\x57\x07\x03\x52` — the four CRC32 bytes appended raw, two of them
printable ASCII. The server appends the checksum to the *fake* rotate it sends before the
FORMAT_DESCRIPTION_EVENT, which is before the reader has been told which checksum algorithm
is in force. MySQL does not; only MariaDB showed the damage.

Two failures followed from that one string, and neither was loud:

* **File+position resume failed outright.** The server answers *"Could not find first log file
  name in binary log index file"* and the stream never starts. GTID positioning still worked,
  which is what kept this hidden.
* **The checkpoint rewind guard silently switched itself off.** `binlog_coordinate` parses the
  sequence suffix with `"000002WR".parse::<u64>()`; the `None` that produces reads as "not
  comparable", so a genuinely regressed MariaDB coordinate would have been written without
  objection.

Truncating at the first byte that looks wrong is not enough — `0x57` is `W`. The suffix after
the final `.` must be digits, and that is now enforced; a name that cannot be made valid is an
error rather than a guess written into a durable checkpoint.

Covered live on MySQL 8.0 and MariaDB 10.6 by `tests/mysql_restart_resume_integration.rs`,
which also confirms what the docs previously only asserted: both engines already resume
exclusively, so `resume_offset_for` keeps its default there.

### New: per-table snapshot row filters

```rust
IncrementalSnapshotConfig::new(vec!["public.orders".into()])
    .with_table_condition("public.orders", "created_at >= '2026-01-01'")
```

Debezium's `additional-condition`, on all three connectors: backfill one tenant or one time
range instead of the whole table. It bounds the **chunk reads only** — the live stream keeps
carrying every change to the table, because a filter that reached the stream would quietly
become a capture filter and drop change data.

The expression is parenthesised into the keyset seek, which is load-bearing:
`a > b AND x = 1 OR y = 2` binds as `(a > b AND x = 1) OR y = 2`, returning rows *before* the
cursor so every chunk re-reads them and the snapshot never advances. It is raw SQL and trusted
input, at the same level as the connection string.

### Fixed: sixteen integration suites were never run by CI

The workflow drift guard asserted that *named* suites appeared in the workflow — an allow-list,
silent about suites nobody added. A test that never runs is indistinguishable from one that
does not exist, while still looking like evidence in a review.

Among the uncovered: `custom_source_end_to_end` (the crate's headline extension-point claim),
`logging_structured` (the documented log schema), `crash_recovery_model`, `postgres_query_integration`,
and both example smoke tests. All are now in the matrix and all pass.

The guard is now complete-by-construction: every `tests/*.rs` must appear in the workflow, in a
script CI runs, or in an explicit helper-module list with a reason.

### Fixed: neither OpenTelemetry example could connect to a normal server

Surfaced the moment the example smoke tests were added to CI — the first thing gating them
did was fail.

`sqlserver_to_otel` and `postgres_to_otel` hardcoded `TransportConfig::tls()` with no way to
override it, while every other setting was already env-driven. SQL Server presents a
**self-signed** certificate out of the box and the TLS stack `tiberius` pins rejects it
outright — `invalid peer certificate: Other(UnsupportedCertVersion)`, because that
certificate is X.509 v1 and the verifier requires v3. That is every default install and every
test container, so the example could not be run against one at all. The PostgreSQL example
had the same gap latent: a TLS transport implies `sslmode=require`, which a server with
`ssl = off` refuses.

Both now take `CDC_RS_PLAINTEXT` / `--plaintext`, matching `pg_to_stdout`. The default stays
TLS, so the examples still demonstrate the secure setting.

### Fixed: CI pre-pulled images no test uses, and missed two it does

The pre-pull exists to fetch from a mirror rather than from rate-limited Docker Hub. It warmed
`mysql:8.1` and `mariadb:10.11`, which no test instantiates, while `mysql:8.4` and
`mariadb:10.5` — which the matrices do use — were fetched at run time from exactly the
registry the script was written to avoid. Fixed, and guarded by a check that fails when the
list and the matrices drift.

The README's version claim was corrected to match: PostgreSQL 12/14/15/16, MySQL 8.0/8.4,
MariaDB 10.5/10.6.

### Breaking: column values are now text on every connector and every capture path

**The contract:** every scalar column value is a JSON string; SQL `NULL` is JSON `null`; a
`json`-typed column keeps its structure.

```json
{"id": "42", "amount": "12345678901234.5678", "active": "t", "notes": null}
```

Uncovered while adding the snapshot-filter test. The same column arrived as `{"id": 1}` from a
PostgreSQL incremental snapshot (`row_to_json`, typed) and `{"id": "1"}` from the live stream
(pgoutput text). A sink reaching for `as_i64()` read one and silently saw `None` for the other.
MySQL emitted JSON numbers from both paths; SQL Server parsed its `FOR JSON PATH` payload
straight into `Value`, which routes a `DECIMAL(38,4)` through `f64`.

Nothing asserted cross-path consistency, so nothing objected — each per-path type-fidelity
suite checked its own path and agreed with itself.

**Why text and not typed JSON.** A JSON number is an IEEE-754 double by the time most
consumers see it: `numeric(38,4)` loses its low digits and `bigint` above 2^53 is corrupted
outright, silently and in the value rather than the type. Text carries both exactly.

**Getting to text is two conversions, and only one of them matches.** `row_to_json` then
`json_each_text` fixes the type but not the value — a `boolean` becomes JSON `true`, whose
text is `"true"`. Nor does `::text`: PostgreSQL's `bool`→`text` *cast* also yields `true`.
pgoutput emits `t`, because it calls the type's **output function**, and `format('%s', …)` is
what invokes that same function. The snapshot now builds its payload column by column with
`format`, guarded by a `CASE` so SQL NULL stays NULL rather than collapsing to the empty
string that `format` would produce. Snapshot and stream now agree character for character.

MySQL's two near-identical value converters — one in the query path, one copied into the
incremental snapshot — were deduplicated onto a single one that renders numerics as text.
SQL Server decodes through `serde_json::value::RawValue`, which preserves each value's
original token text.

**This fixed a live precision bug.** SQL Server's `DECIMAL(20,6)` and `NUMERIC(10,4)`
assertions were written as `starts_with` prefixes because the decoder was quietly rounding
them. They are exact equalities now.

**Migration:** read values with `value.as_str()` and parse. `serde_json`'s `raw_value` feature
is now enabled.

### Fixed: five documentation pages were never compiled, and four had rotted

`markdown_doctests` covered the README and five pages; `deployment.md`, `runbook.md`,
`troubleshooting.md`, `reliability-testing.md` and `wasm-transform-sdk.md` were outside it —
including the two pages an operator copies from under pressure.

They were outside it because rustdoc compiles an *unannotated* ` ``` ` block as Rust, and
those pages are full of log output, SQL and shell. Fourteen bare fences are now annotated
(which also fixes their syntax highlighting on the site), and wiring the pages in immediately
surfaced four broken samples:

* `deployment.md` had a `match runtime.poll_event_batch()` fragment that referenced an
  undeclared `ErrorKind` and returned from a non-`Result` scope, and an axum handler with an
  **unterminated raw string** — `r#"…")` instead of `r#"…"#)`.
* `troubleshooting.md`'s SQL Server latency-tuning snippet used `SqlServerSourceConfig`
  without importing it.
* `wasm-transform-sdk.md`'s pooling example referenced an undefined `config` and used `?` in a
  non-`Result` scope.

All four now compile. The axum one stays `ignore` with a stated reason (axum is not a
dependency), but its raw-string bug is fixed either way.

The `admin_snapshot()` JSON sample in `deployment.md` also gained the new
`incremental_snapshot` field, so it matches what the runtime actually emits.

### Other

- `RuntimeSource`'s connector variants are boxed. Inline, the MySQL variant put 632 bytes into
  every `CdcRuntime` regardless of which connector was configured — and into every future
  holding one across an await, which is the cost this crate already boxes futures to avoid.

---

Also in this cycle: a correctness pass over the parts that only fail after a crash. Five
defects, three of them silent data loss and one a **permanent pipeline wedge**, plus the DX
gap that made everyone hand-write the one loop where getting the order wrong loses data.

### Fixed: an incremental-snapshot batch straddling the high watermark resurrected stale rows

The DBLog override window suppresses a chunk row whose key was modified *between* the two
watermarks. An event **past** the high watermark is correctly not suppressed — it committed
after the `SELECT` finished, so the chunk row is still needed as the row's base state — but
the algorithm then requires the chunk to be emitted **at** the high watermark, ahead of that
event. DBLog gets this for free by emitting the buffered chunk the moment it reads the
high-watermark marker out of the log.

rustcdc reads the log in batches, and one batch routinely straddles the high watermark: an
event at LSN 900 (inside the window) and one at 1200 (past it) arrive together. The whole
batch was returned and the chunk followed, so the consumer applied the 1200 value and then
the chunk's older value on top — the exact stale-row resurrection the override window exists
to prevent, moved one step later.

A straddling batch is now split at the first event past the high watermark: head, then chunk,
then tail. While the tail is held back the driver reports no durable position, so the
held-back events cannot be marked consumed before they are delivered.

### Fixed: an ack token could be committed twice, skipping events the caller never saw

`AckToken` is `Clone` and `EventBatch::ack_mode()` mints a fresh copy on every call, so
nothing stopped a second `commit_ack` with the same token. It matched the delivery id, saw a
shorter remaining prefix, and advanced the checkpoint over the **next** N events — which the
caller had never been handed. Ordinary double-ack, silent permanent loss.

Tokens now carry an epoch that the accepting commit spends. A replayed token is refused with
an error naming the cause.

**Breaking:** `AckToken::split_at(n) -> (Self, Option<Self>)` is replaced by
`AckToken::accept_prefix(n) -> Self`. The remainder token was a loaded gun — acknowledging it
claimed events the caller had just declined to process — and both callers in this repository
discarded it. The uncommitted tail is redelivered by the next poll with a fresh token, which
is now the only way to get one.

### Fixed: a replayed DDL wedged the pipeline permanently

Delivery is at-least-once, so a crash between recording a schema change and committing the
checkpoint replays the DDL on restart. Re-applying an `AlterTableDiff` to a schema that
already has its columns — `ADD COLUMN` on a column that now exists — returned `SchemaError`,
failed the poll, and failed identically on **every** subsequent restart from the same
checkpoint. The pipeline never started again, and the only exit was hand-editing state.

`SchemaHistory::record_ddl` now takes a `ddl_id` and is idempotent on it; the runtime passes
the source log position. A recognised replay returns the version already assigned and writes
nothing.

A history that genuinely cannot accept a statement — an `ALTER TABLE` diff for a table an
`InMemorySchemaHistory` no longer remembers after a restart — is now logged at ERROR with the
remedy instead of failing the poll. A gap in an auxiliary index does not justify a dead
pipeline; the event itself is self-describing and still reaches the consumer. A store that is
*broken* rather than inconsistent still fails the poll.

**Breaking:** `record_ddl(ddl)` → `record_ddl(ddl_id, ddl)`. Pass `""` to opt out of replay
suppression.

### Fixed: `fsync` ran on the caller's executor thread

`FileCheckpoint` and `FileSchemaHistory` did every filesystem call — `open`, `write_all`,
`sync_all`, `rename`, and the parent-directory `fsync` — inline in an `async fn`. `fsync` is
unbounded on a contended or networked filesystem, and this crate runs inside the caller's
Tokio runtime: a commit held one of their worker threads, stalling every other task scheduled
on it, and wedging a current-thread runtime outright. The file sink already got this right.

Both now run their filesystem work on `spawn_blocking`.

**Breaking:** `FileCheckpoint::checkpoint_dir` and `::file_mode` are no longer public fields.
Use `checkpoint_dir()`, `file_mode()` and `with_file_mode(mode)`.

### Fixed: `force_stop` returned drained events out of delivery order

Injected events came first, though `poll_event_batch` reaches that queue **last**. An embedder
applying the returned events in order wrote the older value of a row after the newer one. They
are now returned in the order they would have been delivered.

### Fixed: a table rewound behind the snapshot cursor was never read

`request_incremental_snapshot` on an already-finished table that sits *before* the one being
read rewound it, and then the forward-only scan skipped it: the driver parked reporting the
snapshot complete with a table it never touched.

### Fixed: a corrupt pgoutput `TRUNCATE` frame could abort the process

The relation count is a `u32` read off the wire and was used directly as a `Vec` capacity, so
a desynchronised frame asked for a 16 GB allocation instead of producing the decode error the
next read would have raised. It is now bounded by what the frame can actually contain.

### New: `CdcRuntime::run_to_completion` — the delivery loop, in the library

```rust
runtime.register_sink(StdoutSink::new());
runtime.start().await?;
let delivered = runtime.run_to_completion(shutdown).await?;
runtime.stop().await?;
```

`poll → send → flush → acknowledge`, until the token is cancelled. The value of having it here
is the *order*: acknowledging before the flush advances the durable checkpoint past events the
sink never accepted, and a crash in that gap loses them with no error anywhere. One line to get
wrong, failing months later as rows that are simply missing.

This also makes `register_sink` honest. It previously did nothing but close the sink at
shutdown, while its name promised delivery — and the sink had moved into the runtime, so it
could not be used for delivery either.

`poll_event_batch` + `commit_ack` remain fully supported, and are still the right choice when
the write must be coordinated with something the runtime cannot see.

### Other

- `CancellationToken` is re-exported at the crate root. Embedders no longer add `tokio-util`
  themselves and keep its version in step with this crate's — a mismatched copy compiles and
  then cancels nothing, because the two token types are unrelated.
- `examples/mariadb_to_stdout` now demonstrates the runtime-driven loop; `examples/pg_to_stdout`
  stays on the manual one, so both shapes are compiled.
- `start()` resets the per-run counters through one function instead of three drifted copies.
  `total_events_skipped` was reset by none of them, and the `Disabled` source path set no
  `started_at_ms`, so `uptime_ms` stayed at zero for every embedder testing a custom source.

## 0.10.0

A correctness release, plus the one architectural gap the previous release documented rather
than closed.

Six defects, three of them **silent data loss** and one a **security downgrade**, found by
auditing the resume coordinate of each connector against what the source actually guarantees
about it. Every one has a regression test that fails without its fix, most of them against a
live server.

### New: on-demand snapshots — `CdcRuntime::request_incremental_snapshot`

Snapshot additional tables on a **running** pipeline, without a restart:

```rust
runtime.request_incremental_snapshot(vec!["public.orders".to_string()]).await?;
```

This is the equivalent of Debezium's `execute-snapshot` signal, and it needs none of the
machinery: no signal table in the source, so it works against a read-only role and a read replica.
Use it to backfill a table just added to the publication, rebuild a downstream store, or re-run
history through a corrected transform. The live stream is never paused — new tables are chunked
into it exactly like the configured ones, under the same watermark suppression.

A table not tracked is added and read from the start; one already in progress is a **no-op**, so
retrying a request is safe; one already complete is rewound and read again. Every name is resolved
against the catalog before anything is mutated, so a typo fails the whole call rather than
half-applying it.

Requests are **durable**. Because a requested table is not in `with_incremental_snapshot`'s static
list, the driver now also adopts *unfinished* tables from the checkpoint on startup: the config is
the initial set, the checkpoint is the record of work in flight. Without that the request would
look honoured and then silently stop at the next restart. Finished tables are deliberately not
adopted, so a completed snapshot is never repeated.

Pause, resume and stop are not implemented; a snapshot runs to completion or is abandoned by
clearing the checkpoint. New: `StreamHandle::request_snapshot_tables` (default returns
`NotImplemented`).

### `with_incremental_snapshot` never worked through `CdcRuntime`

The first commit containing an incremental-snapshot row failed with
`StateError("snapshot events are pending commit but snapshot handle is unavailable")`.

`start()` deliberately leaves `self.snapshot` as `None` for an incremental snapshot, because the
driver *is* the stream — there is no separate handle. But the commit path demanded one whenever a
pending row carried snapshot metadata, so the very first acknowledgement failed. The feature was
usable only by driving the `StreamHandle` directly, which is exactly what its tests did, so a
green suite reported a working feature that no `CdcRuntime` embedder could use.

The commit path now distinguishes the two kinds of snapshot. A **bulk** snapshot persists progress
through connector-native state and still requires its handle — a missing one with rows pending is
a real state error. An **incremental** snapshot needs no write here at all: its chunk cursors ride
inside the stream's own offset, which the commit barrier already writes in the same atomic record
as the stream position.

### An incremental snapshot silently stopped after a reconnect

The reconnect path rebuilt the stream with `start_stream`, ignoring
`RuntimeConfig::incremental_snapshot`. Since an incremental snapshot is delivered by a driver that
*wraps* the log stream, that dropped the driver and did two damaging things at once, neither
visible:

1. The snapshot **stopped progressing** — no further chunk was read, so it never completed.
2. A plain stream reports no snapshot state, so every checkpoint written afterwards **erased the
   progress record**. A later restart found no snapshot in flight at all, and the un-read tables
   were neither resumed nor reported missing.

Any transient network error during a snapshot reached this path, and a snapshot of a large table is
a long window.

*Measured with the fix reverted:* killing the walsender 25 rows into a 400-row snapshot left it
stuck at 25 forever. `tests/postgres_incremental_snapshot_reconnect_integration.rs` provokes the
disconnect the way production does — `pg_terminate_backend` on the walsender — and asserts the
snapshot still completes with no duplicates.

Boxing was required alongside the fix: inlining `start_incremental_snapshot` into
`poll_event_batch`'s already-large future pushed it past the default 2 MiB thread stack and
aborted with a stack overflow. Both branches of the resume helper are `Box::pin`ned.

### PostgreSQL now uses the streaming replication protocol

`WalTransport::StreamingReplication` is the new default: `START_REPLICATION ... LOGICAL` over
the streaming replication protocol, the mechanism PostgreSQL's own subscribers and
`pg_recvlogical` use. The server pushes WAL as it is written and progress is reported with
Standby Status Updates.

The previous transport, `pg_logical_slot_peek_binary_changes`, is **non-consuming**: PostgreSQL
begins decoding at the slot's `restart_lsn` and only *emits* past `confirmed_flush_lsn`, so any
long-running transaction on the source pinned `restart_lsn` and every poll re-read the WAL gap
between the two. Latency was also bounded by the poll interval rather than pushed. It remains
available as `WalTransport::SqlPeek`, because it needs neither the `REPLICATION` role attribute
nor a direct connection — the fallback for a managed service that withholds one or a connection
that must route through a pooler. Selecting it logs a warning naming the trade-off.

**rustcdc implements the wire protocol itself** (`source::postgres::wire`, ~900 lines): startup,
TLS upgrade, SCRAM-SHA-256 / MD5 / cleartext authentication, the `CopyBoth` loop, and feedback.
`tokio-postgres` exposes no `CopyBoth` or replication-mode API, so the protocol is unreachable
through it; the published crate that does implement it declares `rustls` without
`default-features = false`, which would force rustls's `aws-lc-rs` provider across the whole
build next to the `ring` backend this crate standardises on — and Cargo unifies features, so a
dependent cannot opt out. One crypto backend was worth more than the saved lines.

Two things caught while building it, both worth knowing if you are implementing this yourself:

- **Framing has to be buffered.** A poll has a time budget, so the read must be cancellable, and
  reading a message field by field under a timeout is not cancel-safe: a budget expiring between
  a message's tag and its payload discards bytes that have already left the kernel, and every
  later read is misaligned. The timeout now wraps only the socket fill; decoding consumes only
  complete frames.
- **A poll must block for the first record, then stop.** Waiting the full budget once data has
  arrived makes every record wait for the last one. Against a live server that was the
  difference between a 4-second and a 94-second parity run.

New: `WalTransport`, `PostgresSourceConfig::wal_transport`. `tests/postgres_wal_transport_parity_integration.rs`
captures one workload through both transports and asserts the resulting events — LSNs included —
are identical, so their checkpoints stay interchangeable, and covers SCRAM-SHA-256, MD5 and
checkpoint resume against live servers.

### Breaking: `TransportConfig::Tls` now actually requires TLS on PostgreSQL

`tokio-postgres` defaults to `sslmode=prefer`, which **silently falls back to an unencrypted
connection** when the server refuses the SSL request, and rustcdc never overrode it. A connector
configured for TLS against a server with `ssl = off` therefore sent credentials and change data
in the clear, with no error and no warning — detectable only with a packet capture. Every
PostgreSQL integration suite in this repository was running that way, which is how invisible it
was.

`sslmode=require` is now set on both connections whenever the transport is TLS, and the
replication transport enforces the same rule in its own handshake.

**What breaks:** a deployment pointing a TLS-configured connector at a server without TLS now
fails to connect instead of quietly downgrading. Either enable TLS on the server or state
`TransportConfig::plaintext()` explicitly.

### PostgreSQL: connect could hang forever on a server that went silent

`ReplicationStream::connect` wrapped only the TCP connect in `conn_timeout_secs`. Everything
after it waits on a server reply — the TLS handshake, each authentication round trip,
`ReadyForQuery`, `CopyBothResponse` — so a server that accepted the connection and then stopped
responding hung startup indefinitely, with no diagnostic. A firewall dropping the session
mid-handshake, a server accepting into a backlog it never services, and a TCP proxy pointed at a
dead backend all produce exactly that shape, and an indefinite hang is indistinguishable from a
slow database.

The timeout now covers the whole setup sequence, and the error names the likely causes. Found by
writing the test for it: `wire::tests::a_connect_timeout_is_reported_against_the_configured_budget`.

### Reconnect: the dead stream is now dropped before the backoff, not after

For a source that holds a server-side resource for the life of its stream — a PostgreSQL
replication slot is held by its walsender until the socket closes — the backoff window is
exactly the time the server needs to release it. Closing *after* sleeping made every reconnect
race the server's own cleanup and get refused with *"replication slot is active for PID N"*,
burning an attempt each time. Ordinary retry eventually succeeded, so this cost recovery time
rather than correctness.

### An in-process fake replication server

`source::postgres::wire::tests` drives the real client against a scripted server over loopback,
covering what neither the byte-level unit tests nor the container suites can:

- **The TLS path end to end** — SSLRequest, the rustls handshake, and reading WAL back through
  the TLS socket. The container suites run with `ssl = off`, because provisioning a server
  certificate with the ownership PostgreSQL demands inside a throwaway image is awkward; a fake
  server presents one in-process instead.
- **Cancel safety under a split frame.** The server writes a message's tag and length, waits,
  then writes the payload, while the client's poll budget expires in between. Provoking that
  against a real server means winning a race.
- **Protocol failures a healthy server will not produce on demand** — an `ErrorResponse` instead
  of `CopyBothResponse`, a server declining the TLS upgrade, a cleartext password request over an
  unencrypted connection (refused), and a silent server (the hang above).

Ten tests, no Docker, 0.4 s. `rcgen` is a new **dev**-dependency for the certificate, pinned to
`ring` with default features off so it cannot drag in a second crypto backend.

### Breaking: an out-of-band slot operation needs the pipeline stopped first

Under streaming replication a walsender holds the replication slot for the life of the stream,
and PostgreSQL refuses `pg_replication_slot_advance` or `pg_drop_replication_slot` on an active
slot. `CdcRuntime::stop()` releases it; an operator script that advances or drops a slot must
run after that, not alongside a live pipeline. This did not apply to the SQL-peek transport,
where nothing held the slot persistently.

### MySQL: transaction compression corrupted the resume position

`binlog_transaction_compression = ON` (MySQL 8.0.20+) writes each transaction as one zstd
`Transaction_payload_event`. The driver decompresses it transparently and yields the inner
`BEGIN` / `TABLE_MAP` / rows / `XID` events — whose headers carry **`log_pos = 0`**, because
they were never written to the file individually and have no position of their own. MySQL's own
rule is that the resume coordinate for anything inside a compressed transaction is the *end
position of the payload event*.

Taking the zero at face value made every commit inside a compressed transaction checkpoint at
`<file>:0`. The server rejects a dump request below position 4 outright, so a restart after any
compressed transaction **could not resume at all** — and the checkpoint's monotonicity guard did
not object, because the committed-event count still advanced. GTID-positioned streams were
shielded by their GTID set; the default file+position configuration was not.

Verified against MySQL 8.0 with compression enabled: before the fix the captured offset is
`mysql-bin.000003:0`, after it every event carries the payload's end position and a stream
resumed from one picks up the changes that follow. `tests/mysql_binlog_compression_integration.rs`.

### Incremental snapshot: a mid-chunk restart skipped the chunk

The DBLog driver advanced its keyset cursor when a chunk was **read**, not when it was
delivered. That cursor is embedded in the checkpoint record on *every* commit — including
commits of the live stream events that flow past while the chunk sits in its collect phase — so
the cursor became durable before its rows existed anywhere. A restart resumed *after* them: up
to `chunk_size` rows missing from the snapshot, permanently, with no error and no counter to
notice it by.

The cursor and its row counters are now promoted together, once the chunk's emit queue drains.
A restart re-reads at most one chunk, which is the at-least-once behaviour the pipeline already
documents.

### SQL Server: a truncated window across two capture instances dropped rows

Every capture instance in an LSN window is queried with its own `TOP (max_events_per_poll)`, so
instances truncate at different positions and the only safe stopping point is the minimum
last-row position among them. That "truncation cursor" was a local variable, applied only if the
buffer happened to drain in the same poll. With two or more capture instances a window routinely
yields more events than one poll returns — so it did not drain there, the cursor was discarded,
and the deferred window advance stepped straight over the unread remainder.

Measured against SQL Server 2022 with two capture instances and `max_events_per_poll = 5`:
**55 of 60 rows silently lost.** The cursor is now parked on the stream and applied at the drain
point, which is also the only place it can be applied without making a position durable ahead of
buffered rows. `tests/sqlserver_window_truncation_integration.rs`.

### SQL Server: adding a table to CDC was reported as purged retention

Capture instances do not all begin at the same LSN. An instance enabled after the stream started
— or simply enabled second — has a floor *later* than the current window, and asking
`cdc.fn_cdc_get_all_changes_*` below that floor makes SQL Server raise error 313, the same error
it raises when the cleanup job has purged changes. The connector read that as data loss and
stopped with `Unrecoverable`, telling the operator to re-snapshot and restart from a fresh
checkpoint. **`sys.sp_cdc_enable_table` on a running pipeline took the pipeline down with a
false data-loss alarm.**

Each capture instance now carries its own capture floor and is read from
`max(window_start, floor)`, skipping windows that end before it. The floor is deliberately *not*
refreshed for an instance the stream already knows: if cleanup advances a known instance's floor
past an unread window, that is real data loss and must still surface. Genuine retention loss is
reported exactly as before.

### Breaking: a checkpoint may no longer rewind the stream position

`FileCheckpoint::save` now compares the connector-native coordinate against the record it is
replacing and **refuses a regression**, naming both positions. The five existing safety
invariants are all expressed in terms of the committed-event *count*, and a count keeps rising
while a connector offers a position it cannot have reached — which is worse than forgetting
progress, because the counters report health while the recorded resume point sits before data the
sink has already committed. The MySQL defect above had exactly this shape and nothing objected.

The guard is only as strict as each source allows, because "the position went backwards" is not
universally a defect:

- **MySQL/MariaDB file+position** — compared by binlog sequence then position, since every event
  in a transaction carries the commit position and the binlog is written in commit order. A
  rollover past `binlog.999999` is ordered numerically, not as text, so it is not a regression.
- **MySQL/MariaDB with GTID** — not compared at all. Binlog coordinates are server-local and a
  promoted replica's are routinely lower; the GTID set is what resumes the stream.
- **SQL Server** — the commit LSN only. Both cursor encodings occur in one stream (`{lsn}` from
  per-event checkpoints, `{lsn}:{seqval}:{op}` from an orderly shutdown) and the bare form is a
  *prefix* of the other, so comparing whole strings would read the first commit after a graceful
  restart as a rewind.
- **PostgreSQL** — only a zero LSN. pgoutput emits changes in *commit* order while each keeps its
  own WAL position, so two transactions interleaved in the WAL arrive out of LSN order and the
  checkpoint legitimately moves backwards. A general comparison here would have wedged every
  pipeline with concurrent writers.
- **Anything else** — left alone rather than guessed at.

**What breaks:** a deployment that was silently writing rewound positions now fails loudly at
`save`. That is the intended outcome, but it is a new error where there was none.
[Troubleshooting](site/content/docs/troubleshooting.md) covers how to tell a migration or
failover apart from a defect.

## 0.9.0

Breaking release, driven almost entirely by downstream feedback from rustcdc-server's 0.7 →
0.8 upgrade. Themes: **the WASM feature actually works**, **the schema-registry surface stops
lying about what it carries**, and **a silent misconfiguration becomes an alert**.

### Every WASM module with a data segment failed to load

**This was a critical defect: the `wasm` transform feature was unusable for any real module.**

```
ConfigError("failed to instantiate WASM module for ABI probe: wasm trap: interrupt")
```

wasmtime evaluates the store's epoch deadline while initialising a module's `data` segments.
A fresh `Store` starts at deadline `0`, which equals the engine's starting epoch, so the check
tripped immediately. `WasmRuntime` armed the deadline *after* `linker.instantiate(..)` at two
sites — the ABI probe and every instance-pool slot — so **every module carrying a data segment
was rejected**. Rust, AssemblyScript and TinyGo all emit one for string literals and rodata,
which is every module a real toolchain produces.

It shipped because the entire WAT fixture suite happened to be data-segment-free: a fully
green conformance run while no real module could load. There are now three regression
fixtures with a `data` segment — a unit test, a multi-slot pool test, and
`fixtures/wasm/data_segment.wat` in the conformance contract — because a one-line fixture
covers the whole class.

The load-time epoch ticker now also covers pool instantiation, not just the probe, so a module
whose `start` function never returns is interrupted rather than hanging construction.

### `AsyncCodec`: one type for every registry format

`Codec` and `EventEncoder` are synchronous. `ConfluentJsonSchemaEncoder` and
`ConfluentProtobufEncoder` resolve subjects lazily — correctly, since `RecordName` and
`TopicRecordName` exist to give each type its own subject — so their `encode` is `async` and
fitted neither trait. A sink holding "some codec" could not hold all three Confluent formats,
and every embedder wrote the same three-variant dispatch enum by hand.

`AsyncCodec` + `BoxedAsyncCodec`, with a blanket `impl<T: Codec> AsyncCodec for T`, is that
enum once, in the library. The method is `encode_async`, **not** `encode`: a trait
blanket-implemented over another must not reuse its method names, or `codec.encode(..)`
becomes an `E0034` ambiguity on every synchronous codec with both traits in scope.

### `ConfluentProtobufEncoder` has a key encoder

`ConfluentAvroEncoder` had `encode_key`, `ConfluentJsonSchemaEncoder` had `encode_event_key`,
and the Protobuf encoder had **no key path at all** — so a fan-out mixing codecs silently
paired a registry-framed value with `ProtobufEncoder`'s unframed compact-JSON key, with
nothing in the API signalling the mismatch.

New `KEY_PROTO_SCHEMA` (`proto/event_key.proto`, its own file so the key subject's registered
IDL contains exactly the message it uses) and `ConfluentProtobufEncoder::encode_event_key`.
Keyless events produce a message with the `key` field absent — not empty — matching the
`{"key": null}` the JSON Schema encoder emits and Debezium's behaviour.

### `preflight_schema_registry` checked the wrong schemas

It always checked the **Avro** schemas under Avro record names, whatever codec the pipeline
used. A JSON Schema or Protobuf deployment with `auto_register = false` therefore failed
preflight against a perfectly correct registry, and one with `auto_register = true` ran an
Avro compatibility check against a JSON subject.

It now takes a `SchemaType` and checks that format's schemas under the subject names that
format actually uses — Protobuf derives them from the message's fully-qualified name
(`rustcdc.Event`), not the Avro record name. Schema-identity comparison is per format too:
Avro canonical form, structural JSON, and comment-stripped `.proto` source.

It is also generic over the client (and `?Sized`), and `ApicurioRegistryConfig::preflight` is
a direct entry point — an Apicurio deployment silently got no startup check while a Confluent
one did.

### `ConfluentJsonSchemaEncoder` never set a record name

So `SubjectNameStrategy::RecordName` and `TopicRecordName` failed at **encode** time with
"RecordName strategy requires a record name" — a config error that surfaced only once traffic
was flowing, and only for the two strategies that exist to give each record type its own
subject. Fixed to `io.rustcdc.Event` / `io.rustcdc.EventKey`, matching each schema's `$id` and
the record names the Avro encoder uses.

### `ApicurioRegistryConfig::as_schema_registry_config` silently dropped five fields

`auth`, `request_timeout_ms`, `connect_timeout_ms`, `max_cache_entries` and `retry_policy` all
vanished. A caller who set a retry policy got the `SchemaRegistryConfig::new` default with no
indication their setting had been discarded — from a method whose documented purpose was
keeping the two consistent.

Every field now carries over, and the conversion destructures `self` **exhaustively**, so
adding a field without deciding how it maps is a compile error rather than a setting that
quietly stops taking effect. `pool_max_idle_per_host` and `references` were added to
`ApicurioRegistryConfig` to close the gap; `normalize_schemas` has no Apicurio v3 equivalent
and the method says so.

### `warm_schema_cache` works behind `dyn` erasure

It required the concrete `CachedSchemaRegistry<C>`, so erasure to
`Arc<dyn DynSchemaRegistryClient>` made it uncallable — and erasure is exactly what a
multi-registry deployment needs, since the encoders are generic over the client and every
variant would otherwise exist twice. Warming is most valuable in precisely those deployments,
so the two features could not be used together.

It now takes any `SchemaRegistryClient + ?Sized`, warming through the same cache-populating
path `CachedSchemaRegistry` uses internally.

### An unmatched transform rule is now a metric, not a log line

Masking, filtering and routing all match by pattern against a permissive default, so a typo or
a renamed column disables a rule *silently*. A mask rule that never fires means a column is
shipping in **clear text**; a route rule that never fires means events are going to the
default destination. Nothing errors.

`MaskHashTransform` had a hit counter and an accessor for this. It is now uniform:

* `Transform::unmatched_rules() -> Vec<UnmatchedRule>` and `warn_on_unmatched_rules()` are on
  the trait (default: empty), so `FilterProjectionTransform` and `RouteTransform` report too,
  as does any stage an embedder writes.
* `RuntimeAdminSnapshot::unmatched_transform_rules` aggregates the whole pipeline.
* **`rustcdc_transform_rules_unmatched`** is emitted per unmatched rule, labelled
  `transform`/`kind`/`rule` — and *only* when one is unmatched, so its absence is the healthy
  state and `> 0` is a complete alert rule. Rule identifiers are Prometheus-escaped: a quote in
  an operator-written path would otherwise take the whole scrape endpoint down.
* Each `UnmatchedRule` carries the **consequence**, because that is what makes the alert
  actionable and it differs per transform.

Filter rules count evaluations separately from matches: `FilterMode::All` short-circuits, so a
rule an earlier one prevented from running has not failed to match, and reporting it would be a
false positive that trains operators to ignore the signal.

### `MaskRule::Truncate(0)` is rejected at construction

It produces an empty string, which downstream cannot distinguish from a genuinely empty column
— so the masking is *invisible*, not merely useless, and it is almost always a typo for
`Redact` or `Null`. `Redact("")` has the same defect, and an empty rule path can never match.
All three are now rejected by the new `MaskHashConfig::validate()`, matching what
`FilterProjectionConfig` and `RouteConfig` already did.

### `auto_register = false` was silently ignored by two of the three encoders

`SchemaRegistryConfig::auto_register = false` means *"require the schemas to already exist"* —
the setting a careful operator picks in a managed Kafka environment. `ConfluentAvroEncoder`
honoured it, because it resolves both subjects itself at construction. The JSON Schema and
Protobuf encoders delegate subject resolution to `schemreg`, whose resolution path **is**
`register_schema` with no lookup-only mode — so both **ignored the setting entirely**. An
operator who set it got schemas registered anyway, and none of the schema-identity checking
that setting exists to buy (the C5 Critical from the 0.8 audit).

Found by auditing the same class the Apicurio conversion belonged to: a configured field that
reaches the code and does nothing.

Both encoders now verify at construction that the subjects exist and carry exactly the schema
rustcdc will write, which makes `new` `async` on both — matching `ConfluentAvroEncoder`. With
`auto_register = true` construction still performs no I/O. The one thing that cannot be
prevented is the later `register_schema` call itself; because the content is verified identical
first, a Confluent-compatible registry answers it with the existing id rather than a new
version. That limit is stated on the API rather than glossed.

`ConfluentJsonSchemaEncoder` was also dropping `config.references`, which the Avro and Protobuf
encoders both passed.

### AWS Glue is a backend now, not a promise

The `glue` feature described itself as *"the AWS Glue Schema Registry as a backend"* and
shipped **type re-exports only** — no `Event` encoder, no decoder. An embedder got none of what
every other registry backend does for them and had to write the Avro conversion, the
registration and the 18-byte framing by hand.

New `GlueAvroEncoder`, `GlueAvroDecoder` and `GlueAvroConfig`. The payload is the same
`AVRO_SCHEMA` envelope the Confluent encoder writes, so a consumer that already decodes
rustcdc's Avro events needs only the framing changed. The decoder resolves the **writer**
schema by the header's version UUID and uses it for resolution, so a message written under an
older compatible schema decodes correctly rather than being read positionally against the
current one. `GlueAvroConfig` deliberately has no `auto_register = false`: `schemreg`'s Glue
client has no lookup-by-name API, so the setting could only have been accepted and ignored —
which is the defect above.

Glue remains the one backend with no live-service evidence, because it has no self-hostable
implementation. Everything rustcdc owns — Avro conversion, framing, compression byte, schema
identity, error classification, round trip, key union branch — is covered against an in-memory
fake. That is stated in the feature docs and the API guide rather than implied away.

### Crate-root re-export parity, enforced

Five public items were reachable only as `rustcdc::codec::X` while their direct counterparts
were `rustcdc::X`: `ConfluentProtobufEncoder`/`Decoder`, `AvroDecoder`, `avro_value_to_event`,
and `OutboxTransform`/`OutboxResult`. Nothing was broken — it just cost a docs search per item
and made the surface look arbitrary.

0.8 added a module→parent gate for exactly this class; it now extends one level further, to
crate-root parity — and running it across **every** module found more of the same: the three
concrete `DdlExtractor` implementations sat below the trait, and `IncrementalSnapshotBackend`
— the custom-source extension point the audit calls a differentiator — sat below the
`IncrementalSnapshotConfig` and connector handles that were already at the root.

The rule is now **all-or-nothing per module** and configures itself: if `lib.rs` re-exports
anything from a module, it must re-export everything that module re-exports. Modules kept
namespaced by design (`checkpoint`, `testkit`, `fault_injection`, `deterministic_replay`,
`schema_history`) have no crate-root surface to be inconsistent with and are skipped; adding a
single item from one of them opts it in, which is the intended tripwire.

### Both registry `build()` methods are drift-proofed too

`SchemaRegistryConfig::build` and `ApicurioRegistryConfig::build` now destructure `self`
exhaustively, with the encoder-side fields bound to `_` and a reason. Neither was dropping a
field, but both had the same latent shape as the conversion that was — a new transport option
would have compiled and silently done nothing.

### `sqlserver` brings a second, older TLS stack — and now says so

Everything else in the crate is on `rustls 0.23`. `tiberius 0.12.3` hard-pins
`tokio-rustls 0.24`, so enabling `sqlserver` links `rustls 0.21` / `rustls-webpki 0.101.7`,
carrying RUSTSEC-2026-0098, -0099 and -0104 plus the unmaintained `rustls-pemfile 1.0`. The
per-advisory reachability analysis was already in `site/content/docs/security.md` and
`deny.toml` — but nothing in the README feature table, the Cargo feature list or the connector's
own rustdoc said the feature changed the TLS stack, so a reader choosing features never saw it.
All three now do.

### Breaking changes

| Was | Now | Why |
|---|---|---|
| `preflight_schema_registry(registry, config)` | `preflight_schema_registry(registry, config, schema_type)` | It checked Avro schemas for every codec |
| `MaskHashTransform::new(config) -> Self` | `-> Result<Self>` | `Truncate(0)` and `Redact("")` are now rejected |
| `MaskHashTransform::unmatched_rules() -> Vec<&str>` | `unmatched_rule_paths()`; the trait method returns `Vec<UnmatchedRule>` | The trait method is uniform across stages |
| `warm_schema_cache(&CachedSchemaRegistry<C>, ..)` | `warm_schema_cache(&impl SchemaRegistryClient + ?Sized, ..)` | Unusable behind `dyn` erasure |
| `RuntimeAdminSnapshot` gained `unmatched_transform_rules` | — | `#[non_exhaustive]`; use `..` in patterns |
| `ConfluentProtobufEncoder::new` now requires `C: Clone` | — | The key encoder needs its own registry handle |
| `ConfluentJsonSchemaEncoder::new` / `without_validation` are sync | `async` | They now enforce `auto_register = false` |
| `ConfluentProtobufEncoder::new` is sync | `async` | Same |

### The doc build only ever ran with every feature on

CI built documentation once, with `--all-features`. That configuration is structurally
**blind to a link from an ungated doc comment into a feature-gated item**: with every gate
on, every such link resolves. Turn a gate off — as any downstream crate does when it runs
`cargo doc` on its own dependency set — and the link is broken.

Twelve were, and had been for some time: `TransportConfig::RustlsConfig` (`tls`),
`SqlServerSourceConfig::capture_truncate_events` (`sqlserver`), `MaskRule::HmacSha256` and
`MaskRule::Encrypt` (`encryption`), and five more this release added in the `AsyncCodec` docs
pointing at the `schemreg` encoders. All now name the gated item as plain code rather than
claiming a link target that may not exist, with a note saying why.

CI gained a second lane, `cargo doc --no-default-features --no-deps` under `-D warnings`. The
two extremes are complementary: an ungated item cannot link to a gated one without one of them
failing. The workflow-drift guard requires both, anchored on the `run:` line rather than the
step name — an unanchored pattern is satisfied by the label alone and would still match after
the command underneath it changed.

The build is verified clean across eight feature combinations, not just the two CI runs.

### Docs

`api.md` gained an "AWS Glue" section, an "Unmatched rules" section and a "Holding several codecs behind one type"
section; the Protobuf, preflight, cache-warming and Apicurio sections were rewritten against
the new surfaces. `config-reference.md` and `runbook.md` document
`rustcdc_transform_rules_unmatched`, the latter with per-`kind` remediation. The
`IdempotencyOptions` rustdoc now shows the `?`-per-step form with a `compile_fail` example of
the chain that does not work.

## 0.8.0

Breaking release. Themes: **restart correctness**, **evidence that can fail**, a **full
dependency refresh**, and **documentation that cannot rot**.

### One incremental snapshot, not three

The DBLog watermark algorithm was copied once per connector — 2,771 lines across three files
implementing the same state machine, the same override window and the same `StreamHandle`
contract, differing only in the position type and the SQL dialect. The copies drifted: the
C1 resume-from-cursor fix had to be applied three times because the same missing feature
existed three times, and the cursor-arity check that guards a changed primary key existed in
only two of them.

It is now one implementation, `IncrementalSnapshotDriver`, plus a six-method
`IncrementalSnapshotBackend` per connector. Connector-specific code dropped to 263 / 348 / 422
lines.

Three consequences worth stating:

* **A custom source can have incremental snapshots.** The API guide previously said it could
  not — "the DBLog watermark algorithm needs connector-native watermark queries that the
  `Source` trait does not expose". The backend trait *is* that surface, it is public, and it is
  not gated behind any connector feature. The built-in connectors take no private path.
* **Row identity is now derived identically on both sides of the override window.** Chunk rows
  and stream events both fingerprint from the row payload through one function, so they agree
  by construction. Previously each connector derived the two sides independently — PostgreSQL
  compared text-cast cursor values against JSON payload values, and the two agreeing was a
  property of careful construction rather than of the code.
* **The cursor-arity check runs for every connector**, hoisted out of the two that had it.
* `BinlogPos` and `CdcLsn` implement `Ord` explicitly rather than deriving it. A derived `Ord`
  on `(String, u32)` compares `binlog.000010` as *less than* `binlog.000009`, which would make
  the override window compare backwards at every file rollover.

Verified against PostgreSQL 16, MySQL 8.0, MariaDB 10.5/10.6 and SQL Server 2022, including
the mid-snapshot restart test that fails against the pre-fix behaviour.

### `Event` is `#[non_exhaustive]`, with a builder

`Event`, `SourceMetadata`, `SnapshotMetadata` and `TransactionMetadata` are now
`#[non_exhaustive]`. Adding a field to the envelope was previously a breaking change for every
construction site — it broke this crate's own published adapter SDK example in 0.7.0.

Downstream code builds them through `Event::builder(table, op)` and `SourceMetadata::new(..)`.
The builder sets `envelope_version`, which is not a compile error to get wrong by hand but
makes the event fail validation at the far end of the pipeline. `build_validated()` enforces
the envelope contract where the event is produced rather than where it is consumed.

**Migration:** replace `Event { .. }` with the builder. Struct literals still work inside this
crate; they stop compiling in yours.

### Type fidelity: two silent-corruption defects found and fixed

MySQL and SQL Server had no type-fidelity coverage — every integration schema was `BIGINT` +
`VARCHAR`. That is the same gap that let the original SQL Server null-substitution defect
survive. Adding the suites immediately found two more, both of the worst shape: a *plausible
wrong value* delivered as authentic.

* **`ENUM` was delivered as its ordinal.** A row holding `'happy'` arrived as `1`. That is a
  valid-looking integer that means something different the moment the enum's declaration order
  changes. The labels are in the binlog table-map's optional metadata, which
  `binlog_row_metadata=FULL` already supplies; the connector now resolves them.
* **`SET` was delivered as an unreadable control character.** The binlog carries a
  little-endian bitmask in raw bytes; reading those bytes as text yields control characters
  that are *valid UTF-8*, so the wrong reading failed silently rather than erroring. It now
  expands to comma-joined labels.
* **`DATE` gained a midnight time**, reported as `2026-07-20T00:00:00.000000`. `mysql_common`
  collapses `DATE`, `DATETIME` and `TIMESTAMP` into one value variant, so the column type is
  the only thing that separates them — truncating whenever the time is zero would instead
  strip the time from a `DATETIME` that genuinely falls at midnight. The connector now consults
  the column type. (The first attempt at this fix changed nothing: MySQL writes
  `MYSQL_TYPE_NEWDATE` in the binlog and reserves `MYSQL_TYPE_DATE` for the wire protocol.)

The full mapping is documented under the column type mapping section in the configuration reference, and
the SQL Server suite asserts non-null on every `NOT NULL` column specifically to catch a
regression of the original null-substitution shape.

### Fixed: the PostgreSQL stream could stop delivering permanently under load

`pg_logical_slot_peek_binary_changes` is **non-consuming** — it re-decodes the entire
un-acked backlog on every call. When a peek exceeded its `statement_timeout`, the connector
retried with the *same* window, which meant repeating the identical decode that had just
failed. On a saturated server that never succeeds: the pipeline stops delivering
permanently while the changes sit unread in the WAL.

This is what CI was reporting as *"no new events for 90s at 1994/2000 committed; the writer
committed all 2000 rows, so the events exist and the pipeline stopped delivering them"* — a
livelock, not a slow machine. It reproduced only under load, which is why three CI runs saw
it and no local run did.

The peek window is now adaptive: a timeout halves it (floor 1), so every retry asks the
server for strictly less work than the attempt that just failed and the sequence converges
on a window that decodes — forward progress is guaranteed rather than hoped for. A
successful poll doubles it back toward `max_events_per_poll`, so a transient spike does not
permanently cap throughput. The shrink logs a WARN naming both windows.

The existing `slot_is_caught_up` guard already stopped a timed-out poll from being mistaken
for an idle slot (which would have advanced the slot past the backlog and *lost* it). That
guard was correct and remains; it prevented data loss but not the livelock.

### Latency evidence fails on a stall, not on a slow machine

All three latency suites used a fixed total budget — "collect 2,000 events within 180 s". A
CI runner hit that wall at **1,995 of 2,000**: the pipeline was still delivering, and the
test reported a timeout. The same run takes 5.5 s locally, so the budget was calibrated for a
machine roughly 30× faster than a loaded runner.

A latency test that cannot distinguish *slow machine* from *stuck pipeline* provides no
evidence either way. The deadline is now progress-based (`ProgressDeadline`): it fails when
no new events arrive for a sustained window — the same signal the runtime's own
`HealthVerdict` treats as alertable, and one that does not depend on machine speed. A
generous absolute backstop remains so a pathological trickle cannot hang CI, and its message
distinguishes the two cases.

**That immediately paid off, and corrected the first diagnosis.** The next run reported *"no
new events for 90s at 1996/2000"* — 90 seconds of zero progress is not a slow machine, so the
initial reading ("healthy, just slow") was wrong. The suites now also publish writer progress
(`WriterStatus`), because the writer task's `Result` is only observable *after* the loop, and
a stalled loop never gets there: a writer that dies at row 1996 is indistinguishable from a
stalled pipeline. A dead writer now fails the run at once with its own error, and a stall
names which side stopped — *"the writer had only committed 1996/2000 rows, so the missing
events were never produced"* versus *"the writer committed all 2000 rows, so the pipeline
stopped delivering them"*. Six unit tests cover progress, stall, backstop, writer failure and
both attributions.

### CI failures fixed

Three unrelated CI failures, all real:

* **The four process-kill suites tripped the checkpoint owner lease.** Each opened a
  `FileCheckpoint::new(dir)` purely to *read* the checkpoint after killing the worker, then
  built a runtime against the same directory — two writer instances, one lease. The C4 fix
  that added the lease was correct; only one of the seven call sites had been converted to
  `FileCheckpoint::read_only`. All four suites (PostgreSQL, MySQL, MariaDB, SQL Server) now
  use the read-only handle for inspection.
* **Nightly renamed `AtomicUsize::fetch_update` to `try_update`.** CI lints nightly with
  `-D warnings`, so the deprecation broke the build; naming either method directly breaks
  one toolchain or the other. Replaced with an explicit `compare_exchange_weak` loop, which
  is stable on both.
* **MSRV raised from 1.92 to 1.94.** `sqlx` 0.9 (a dev-dependency) requires 1.94, and
  Cargo's resolver considers dev-dependencies, so the MSRV job failed. The library itself
  still compiles on 1.92, so this could have been papered over by excluding dev-deps from
  the resolve — but that leaves two MSRV numbers to keep straight and a special tool in CI
  to explain. One number, verified on exactly the toolchain it names, is worth the bump.

  **Migration:** requires Rust 1.94 or newer.

### `SqlServerOffset` accepts pre-0.8 checkpoints

`SqlServerOffset::from_bytes` did a strict struct parse, so a checkpoint written by 0.7.x —
where the cursor was a bare JSON string — failed to load with a serde type error, leaving an
operator to guess whether capture had lost its position. It now accepts both forms, which
also makes the checkpoint loader agree with `sqlserver_cursor_from_offset_bytes`, which
already did.

### Errors an operator can actually read

* **`Error::report()` and `Error::chain()`.** `Display` on a contextual error shows only the
  outermost layer — that is the `thiserror` convention, and `{:#}` is identical because
  `thiserror` does not implement alternate-flag chaining. So `tracing::error!("{e}")` printed
  *"acknowledging batch 7"* and nothing about the disk being full: **adding context actively
  hid the cause**. `report()` renders the whole chain on one line, `chain()` iterates it
  outermost-first, and the crate's own eight error-logging sites now use `report()`. The doc
  comment that claimed `{:#}`-style chain printers work has been corrected, and a test pins
  the real behaviour.
* **`render_error_chain` for foreign errors.** `tokio_postgres::Error` displays as *"error
  connecting to server"* whether the socket was refused, DNS failed, or the handshake timed
  out — the real cause sits behind `source()`. Connector code that formatted it with
  `{error}` threw that away. Connection failures now read
  `postgres tls connection failed: error connecting to server: Connection refused (os error 61)`.
  A cause a library has already folded into its own `Display` is not repeated —
  `mysql_async` does that, and naive joining printed it twice.

The previously recommended bulk `.context(..)` migration was **withdrawn** after measuring:
the remaining sites already name both the operation and the cause, and wrapping them would
add a layer without adding information.

### The custom-source extension point, driven end to end for the first time

`register_source` is the crate's headline claim for third-party connectors. It had never
been driven through the runtime by a test. Doing so found four defects, three of them in
promises the docs already made.

* **A custom source's offset did not round-trip.** The runtime persisted
  `serde_json::to_vec(&event.source.offset)`, so a connector whose offset was `42` was
  handed back `"42"` — quotes included — on restart. The `Source` docs say the offset is
  persisted *verbatim*, and `Offset::encode` requires that "whatever `encode` produces has
  to be decodable back into a resumable position by the connector that wrote it". Now
  persisted as raw bytes.
* **`ConnectorCapabilities` could not be constructed outside this crate.** It is
  `#[non_exhaustive]` with no `Default` and no builder, so `..none()` was rejected too —
  the only reachable value was `none()` itself, making `Source::capabilities` impossible to
  override honestly. **New:** `const with_*` builders for every capability, plus `Default`.
* **`HandoffResult` had no `Default`**, despite being the required return of a method every
  custom source must implement. Added.
* **`PreserveTransactions` did not deliver the guarantee it documents.** The trim consulted
  only the queue *behind* the cut, so an empty queue was read as "there is no rest" rather
  than "I have not seen the rest yet". A transaction spread across two source polls — the
  normal case for a streaming connector, not the exception — was delivered split anyway.
  The runtime now withholds a trailing transaction until it has positive proof the
  transaction ended: either the event declares its own position
  (`event_index + 1 == total_events`), or a later event belongs to a different transaction.

  Fixing that exposed a **wedge**: the runtime drains its queued events before polling the
  source, so withholding a whole batch meant the rest of the transaction could never
  arrive — the same events were re-cut and re-withheld forever. The poll path now falls
  through to the source when everything was withheld. `max_buffer_size` remains the escape
  hatch for a transaction that genuinely cannot fit, and it still ships split with a WARN.

### Two unreachable public types, and a gate so it cannot recur

`ConfluentProtobufEncoder` and `ConfluentProtobufDecoder` were public in
`codec::schema_registry` but never re-exported from `codec`, so nothing outside the crate
could name them — the codec with no live test coverage was also the one nobody could
import. `AVRO_SCHEMA` was in the same state, while the module docs told readers to register
it with their registry.

The policy gate now checks that every public item in a codec or driver module is named by
its parent, negative-tested in both directions.

### Live registry coverage — three defects in codecs that had never spoken to a registry

The audit named this the largest single evidence gap: the Apicurio backend, the Confluent
Protobuf codec and the registry helpers compiled and were unit-tested where the logic was
local, but none had ever talked to a real registry. A suite against Apicurio Registry 3 —
which serves both its native v3 API and a Confluent-compatible one, so one container covers
both client paths — found three defects on the first run.

* **`ConfluentAvroDecoder` had never successfully decoded an event.** `before` and `after`
  are deliberately Avro `bytes` holding UTF-8 JSON, which keeps the Avro schema stable
  regardless of table structure — and `apache_avro::from_value::<Event>` cannot reverse
  that. Every decode failed with *"invalid type: byte array, expected any valid JSON
  value"*. There was no working Avro → `Event` path at all: `AvroEncoder` had no
  counterpart, and the encoder's tests decoded to a raw Avro value and inspected individual
  fields rather than reconstructing an event. **New:** `AvroDecoder` and
  `avro_value_to_event`, hand-written to mirror the encoder, with round-trip tests covering
  every operation, both availability lists, snapshot and transaction metadata, and the
  `None`-vs-`Some(null)` distinction. An unknown operation symbol is rejected rather than
  defaulted — defaulting to `Insert` would turn a foreign message into a row creation a sink
  would apply.
* **`EVENT_JSON_SCHEMA` rejected every INSERT and every DELETE.** The row payload was
  `oneOf: [{"type": "null"}, {}]`, and the empty schema matches `null` too — so `null` was
  valid under *both* branches and `oneOf` rejected it. The JSON Schema codec could not
  encode a normal event.
* **…and every partial-payload event.** `unavailable_columns` and
  `before_unavailable_columns` are `skip_serializing_if = "Vec::is_empty"`, so they appear
  only on partial payloads — and the schema declared `additionalProperties: false` without
  listing them. Exactly the events whose correct handling this crate emphasises most were
  the ones it would have rejected. Both fixed, with tests validating real events against the
  published schema through the same validator the encoder uses.

Also clarified: `SchemaRegistryConfig::url` is the API root that serves `/subjects`, while
`ApicurioRegistryConfig::url` is the server root and the client appends `/apis/registry/v3`
itself. Passing the full path to the latter produced a doubled URL and a 404 — the doc
comment said only "registry base URL".

**AWS Glue remains untested against a live service.** Its framing and identity are
unit-tested, but there is no self-hostable implementation to point a container at, so the
absence of live coverage is stated in `site/content/docs/api.md` rather than left for a reader
to infer from a green suite.

### Evidence labelling

* `tests/crash_simulation_integration.rs` is now `tests/crash_recovery_model.rs`. It drives an
  in-memory validator; nothing is killed and no database is involved. The old name read as
  though it were one of the four real process-kill suites, which the audit flagged as
  misleading evidence. Its module docs now say what it does and point at the real ones.
* The stale local `BENCHMARK_REPORT.md` was deleted. It carried three "do not cite this"
  warnings, was pinned to a dirty tree at an old commit, and is gitignored — a generated
  artifact whose stale copy was the only problem.

### Measurement fixed, and it immediately found a real defect

The latency gate measured the wrong thing. It inserted every row *before* the measurement
loop started, so `poll_latency` timed draining an already-populated in-process `VecDeque`
and `commit_latency` timed one fsync — microbenchmarks of the runtime's own bookkeeping
against a pipeline that was never under load. The p95 ≤ 500 ms threshold sat two to four
orders of magnitude above a `VecDeque` drain, so **the gate could not fail for performance
reasons.**

It now measures **capture latency**: wall-clock time from the writer committing a row to
the event reaching the consumer, with writes running concurrently with polling, measured
against a single clock (the writer and reader are the same process, so container/host drift
cannot contaminate it).

Turning it on immediately exposed a genuine MySQL connector defect. Batch assembly was
bounded only by `max_events_per_poll`, with a per-event read timeout and **no wall-clock
limit** — so under a writer that kept producing, the loop never broke early and accumulated
until it hit the cap. The first event of a 1,000-event batch waited for the other 999,
which is exactly what the caller's `max_poll_wait_ms` was supposed to bound and did not:

| MySQL 8, 2,000 rows | before | after |
|---|---:|---:|
| capture p50 | 431 ms | **55 ms** |
| capture p95 | 1,559 ms | **99 ms** |
| capture p99 | 1,970 ms | **117 ms** |
| sustained throughput | 135 ev/s | **375 ev/s** |

PostgreSQL, unaffected by the same bug, measures p50 12 ms / p95 18 ms / p99 19 ms.

The gate now also refuses to pass on a run it could not measure: it requires a minimum
sample count and zero unmeasured events, where the previous assertion was `batches > 0`.

### Breaking changes

#### Incremental snapshot progress is persisted (was: re-read everything on every restart)

The DBLog incremental snapshot tracked its per-table keyset cursor in memory only.
`save_position` persisted the stream offset and dropped the cursor, so **every restart
re-read every configured table from row zero** — a duplicate flood proportional to the whole
dataset rather than to the crash window, repeating until a snapshot happened to finish inside
a single process lifetime. The module documentation claimed each chunk was "independently
resumable after a crash".

Chunk cursors now travel inside the connector checkpoint offset, so they become durable in
the same atomic, fsynced, checksummed write as the stream position — a cursor is only
meaningful relative to the position it was captured against, and two separately-written
records could disagree after a crash between them. Fixed on all three connectors.

**Breaking:** `PostgresOffset` and `MysqlOffset` gain an `incremental_snapshot` field, so
struct-literal construction needs `..Default::default()` or the new `PostgresOffset::new` /
`MysqlOffset::new` constructors. SQL Server offsets move from a bare JSON string to a typed
`SqlServerOffset { cursor, incremental_snapshot }`; existing SQL Server checkpoint files are
not readable and must be re-seeded (see `examples/seed_checkpoint.rs`).

`StreamHandle` gains `position_offset()` and `incremental_snapshot_state()`, both defaulted.

#### `commit_ack` no longer wedges the runtime on a checkpoint-store failure

Acceptance and the durable write were two steps. If the write failed, the acceptance marks
stayed applied, so the natural retry failed with *"acceptance notification exceeds pending
records"* **forever**, `add_event` refused because the barrier stayed `Flushing`, and
`stop()` refused because events were pending. The only exit was `force_stop()`, which
discards them. One transient disk-full was enough.

`CommitBarrier::accept_and_commit` is now one transactional operation that restores the exact
pre-call state on failure, so retrying the identical `commit_ack` is correct.

#### The idempotency guard no longer drops rows it cannot identify

The fingerprint is content-derived, so two genuinely distinct rows that are byte-identical
hash identically. `INSERT INTO pings VALUES ('ok'), ('ok')` on a keyless table, on a
connector with no intra-transaction sequencing, produced two events sharing one source
offset — and the guard dropped the second. The checkpoint then advanced past it: permanent,
silent, unrecoverable data loss, in the component whose job is to protect delivery.

The guard now suppresses only events it can identify (transaction metadata, or a primary key
whose columns are actually present in the row image). Everything else passes through and is
counted. Passing a duplicate through is at-least-once — the documented contract. Dropping a
distinct row is not recoverable by anyone.

**Breaking:** deployments relying on the guard to deduplicate keyless tables will now see
those duplicates. Add a primary key, or deduplicate in the sink on a key you control.

#### One writable `FileCheckpoint` / `FileSchemaHistory` per directory, enforced

A second instance on the same path in the same process wrote the same `HOSTNAME:PID`, so the
on-disk decision table classified it as a *re-entrant* acquire and let it through. Both then
held independent in-memory state and rewrote the whole file, silently destroying each other's
records.

A second **writable** instance is now refused. Reading is not dangerous and is not
restricted: `FileCheckpoint::read_only(dir)` takes no lease and can inspect a directory a
runtime owns — a readiness endpoint, an operator tool, a test assertion — while refusing to
write.

Durable writes are additionally **fenced**: the lease file is re-read before every write and
the write is refused if the token is no longer ours. Acquiring a lease once is not holding
it — an operator can delete the sentinel file, and a peer that saw this process as dead can
take it over.

#### `Transform` is synchronous; `AsyncTransform` is the escape hatch

Every transform this crate ships — masking, filtering, projection, field mapping, routing,
unwrapping, outbox — is pure CPU work over an in-memory event. The trait was nonetheless
`async`, so `#[async_trait]` boxed a future for each of them on **every event**: O(events ×
stages) heap allocations on the hottest path in the library, to await something that never
yields.

`Transform::apply` is now `fn`. A stage that genuinely must await — WASM, a network
enrichment lookup — implements the new `AsyncTransform` instead, registered via
`CdcRuntime::add_async_transform`. `TransformPipeline` holds both and pays the boxing cost
only where it is needed.

Both traits gain `apply_batch`, and `TransformPipeline::apply_batch` runs a whole delivery
through each stage in turn rather than each event through the whole pipeline. The runtime
uses it under the default `Halt` policy. `Skip` keeps the per-event path, because it needs
to attribute the failure to a specific event for the dead-letter handler.

**Measured honestly:** on a two-stage pipeline of trivial transforms over 1,000 events, the
batch path is ~7% faster (233 µs vs 249 µs, overlapping confidence intervals). That is a
smaller number than the allocation analysis suggests, because JSON manipulation inside each
stage dominates. The structural wins are the ones that matter:

* no boxed future per event per stage;
* `apply_batch` gives a stage a place to amortise per-batch setup;
* the WASM stage now takes its instance lock **once per batch** instead of once per event —
  that mutex serialises every caller for the duration of guest execution, so re-taking it
  per event multiplied contention by the batch size for no benefit.

The benchmark comparing the two paths was also made symmetric: both variants now build
their events outside the timed region. The previous one built inside it, which is exactly
the confound that makes a performance number unciteable.

**Breaking:** `impl Transform` blocks drop `#[async_trait]` and `async fn apply` becomes
`fn apply`. Async stages move to `AsyncTransform` + `add_async_transform`.

#### Schema registry: the registered schema must be the schema you write

With `auto_register = false` — the safer-looking setting, and the one a careful operator
picks in a managed Kafka environment — `ConfluentAvroEncoder` took the registry's schema
**id** and then encoded the payload with rustcdc's own hardcoded schema. If the two
differed, every message was stamped with an id that resolved to a different schema.

**Avro binary carries no field names or types.** It is positional and untagged, so the
mismatch does not fail to decode — it silently yields shifted fields and plausible-looking
wrong values, arbitrarily far downstream. That is the exact failure class this project
exists to prevent, in the configuration an operator chooses *because* it looks safer.

The encoder now verifies the registered schema matches what it will write, comparing Avro
**parsing canonical form** so formatting and JSON field-order differences are accepted while
structural ones are a hard error naming the remedy.

**Breaking:** a deployment whose registry subject carries a schema other than rustcdc's now
fails at construction instead of silently emitting undecodable messages.

#### Schema registry: errors carry the right retryability

Every registry and codec failure previously became `Error::SourceError`, which classifies as
`ErrorKind::Transient` — documented as "safe to retry with backoff". So:

* a **malformed Confluent header** was retryable, though those exact bytes can never decode;
* an Avro or JSON **deserialisation failure** was retryable, for the same reason;
* a **404 schema-not-found** was retryable and indistinguishable from a **503**.

Classification now defers to `schemreg`'s own `is_retryable()` / `is_not_found()`: transport
failures, 429 and 5xx are `Transient`; not-found, auth, and every framing or deserialisation
failure are `Terminal`.

#### Error model: causes preserved, exhausted retries are not "retryable"

* `Error::source_error(kind, msg)` now **stores** the `SourceErrorKind` instead of formatting
  it into the message, and `Error::source_kind()` reads it back. The documented promise —
  "drive retry policy without parsing free-form error strings" — was previously unachievable
  by construction. `AuthFailed`, `SchemaMismatch` and `SlotNotFound` classify as
  `ErrorKind::Terminal`; retrying them only delays the operator page.
* New `Error::Context { context, source }` with `Error::context(..)`, `root_cause()`, and a
  real `#[source]` chain — the first in the crate. `kind()` delegates to the root cause, so
  adding context can never change a retry decision.
* `TransformPipeline` no longer re-wraps every failure as `TransformError`. That laundered a
  `ConfigError` raised inside a transform from `ErrorKind::Configuration` to `Terminal`.
* *"connection retries exhausted"* and *"stream restart retries exhausted"* were
  `SourceError` → `Transient`, so an embedder following the crate's own guidance retried a
  failure whose entire meaning is that retrying is over. Both are now `Unrecoverable`.

#### `#[non_exhaustive]` placement inverted

Added to `RuntimeSourceConfig`, `AckMode`, `SinkDeliveryGuarantee` and `DatabaseAuthMode`.
Removed from `ConnectionRetryPolicy` and `IdempotencyOptions`, small value-like config
structs where the attribute broke three documented examples for no benefit.

#### Other API changes

* `MariaDbSourceConfig::with_user` / `with_database` take `impl Into<String>`; new
  `with_password`.
* `StreamHandle::next_events` implementations must treat the timeout as a bound on **batch
  assembly**, not only on waiting for the first event.

### Added

* **`TransactionBoundaryPolicy`.** Batches are cut on `max_buffer_size`, `max_event_bytes`
  and free barrier capacity, none of which know anything about transactions — so a batch
  could end mid-transaction and a sink would commit rows 1–3 of five, holding a state that
  never existed in the source. `PreserveTransactions` trims the trailing partial transaction
  and delivers it with the next batch. A transaction larger than `max_buffer_size` is still
  delivered split, with a WARN, because a permanent silent stall would be worse. Default
  stays `Split`.
* **Custom sources are first-class.** `Source::connect` and `Source::close` are trait methods
  (defaulted), and `CdcRuntime::register_source` drives the runtime from any `impl Source`.
  Previously connection setup dispatched through a closed enum of the shipped connectors, so
  a third-party `impl Source` could not be started at all — in a library whose premise is
  embeddability.
* **Apicurio Registry v3** (`apicurio` feature) and **AWS Glue Schema Registry** (`glue`
  feature) as schema-registry backends. Apicurio implements `SchemaRegistryClient`, so it
  drops into the existing encoders unchanged; Glue uses its own 18-byte framing and UUID
  schema identity, so it is a distinct path. `detect_wire_format` picks between them.
* **Confluent Protobuf codec** (`ConfluentProtobufEncoder` / `ConfluentProtobufDecoder`),
  completing the three-format Confluent story alongside Avro and JSON Schema. Confluent
  Protobuf does not use the plain 5-byte header — it carries a **message-index path**
  locating the message inside its `.proto` file, and an index that happens to be wrong
  produces a header a Confluent deserialiser misreads *without erroring*. rustcdc derives
  it from the compiled descriptor rather than hardcoding it; a test asserts the derived
  value is `[3]`, which is what `Event`'s position in `proto/event.proto` requires and not
  the obvious `[0]` guess.

  The descriptor is compiled at build time by [`protox`], a **pure-Rust** protobuf
  compiler, so building rustcdc still does not require `protoc` on the machine.

  `ProtoEvent::into_event` is new — the protobuf path previously encoded only. It rejects
  `OPERATION_UNSPECIFIED` rather than defaulting it: protobuf's zero value is
  indistinguishable from an absent field, so defaulting to `Insert` would turn a truncated
  or foreign message into a fabricated row creation.
* **Schema references** (`SchemaRegistryConfig::with_references`), for a deployment that
  registers rustcdc's schema in a subject namespace where types are shared rather than
  inlined. Without them, registration against such a subject fails to resolve.
* **`warm_schema_cache`**, to pre-resolve schema ids so a consumer restarting against a
  backlog does not turn its first message per id into a synchronous registry round-trip —
  the moment throughput matters most and the registry is most likely to rate-limit. Schema
  ids are immutable, so a warmed entry is valid for the process lifetime.
* The object-safe `SchemaEncoder` / `SchemaDecoder` / `DynSchemaRegistryClient` /
  `AnySchemaCache` traits are re-exported, for embedders that need `Arc<dyn …>`.
* **`preflight_schema_registry`.** Schema resolution is on the encode path, so a registry
  problem surfaced as a failed event mid-pipeline rather than as a startup failure. This
  checks reachability, then either that the subjects carry rustcdc's schema
  (`auto_register = false`) or that rustcdc's schema is compatible with what is registered
  (`auto_register = true`) — so an incompatible auto-registration fails with a clear message
  instead of an opaque HTTP 409 on the first event. Optional endpoints a registry does not
  implement are skipped, not treated as failures.
* **Registry retry policy**, on by default: jittered exponential back-off honouring
  `Retry-After`. Schema resolution is on the encode path, so a single 503 previously failed
  the event and took the pipeline down for something that clears itself in seconds. Only
  transient conditions retry; not-found, auth and invalid-schema fail immediately.
* **MariaDB-specific binlog events are decoded.** `mysql_common`'s `EventType` enum stops
  below MariaDB's 160–164 range, so `read_data()` returned `Ok(None)` and those events
  vanished. `GTID_EVENT` (162) is now decoded, so MariaDB checkpoints carry a real GTID
  instead of a binlog file and position — which is server-local and resumes somewhere
  unrelated after a failover. `START_ENCRYPTION_EVENT` (164) is now a hard error: every
  following event is ciphertext this connector cannot decode, so continuing would silently
  drop all changes from that point on.
* **Masking reports when it is doing nothing.** Rules match by exact dotted path, so a typo
  or a renamed column disables one silently and the field flows through in clear text. Every
  rule now carries a hit counter; `MaskHashTransform::unmatched_rules()` names rules that
  have never fired.
* New metrics: `rustcdc_runtime_idempotency_evictions_total`,
  `rustcdc_runtime_idempotency_unidentifiable_total`.
* `SourceMetadata::timestamp` now documents its **per-connector resolution**. MySQL and
  MariaDB read it from the binlog common header, which stores whole seconds — so lag derived
  from it over-reports by up to 1,000 ms (measured median ~480 ms). PostgreSQL and SQL Server
  are exact. Surfaced by the new latency harness, which reports the skew explicitly.

### Dependencies

Full refresh; 21 crates upgraded.

* `schemreg` 0.3 → **0.4** (Protobuf codec, Apicurio, Glue, retry policy, wire-format detection)
* `opentelemetry` / `_sdk` / `-otlp` 0.27 → **0.32** (runtime type parameter gone,
  `Resource` is builder-constructed, `SdkTracerProvider` replaces `TracerProvider`;
  `shutdown()` now flushes a retained provider because
  `global::shutdown_tracer_provider()` no longer exists)
* `wasmtime` 44 → **47**, `wasmparser` 0.246 → **0.255**
* `mysql_async` 0.36 → **0.37**, `mysql_common` 0.35 → **0.37** (kept aligned; a mismatched
  pair produces two incompatible `Sid`/`Value` types in one graph)
* RustCrypto: `sha2` 0.10 → **0.11**, `aes-gcm` 0.10 → **0.11**, `hkdf`/`hmac` 0.12 → **0.13**.
  Digests no longer implement `LowerHex`, so hex encoding is explicit — the stable
  fingerprint's output shape is unchanged, which matters because a change there would
  silently invalidate every persisted dedup record downstream. The AES-GCM nonce now uses
  `Generate::try_generate`, the fallible path: the infallible one panics if the OS entropy
  source fails, and a predictable or repeated nonce under the same key is a key-recovery
  weakness, not a quality problem.
* `prost` 0.13 → **0.14**, `apache-avro` 0.17 → **0.21**, `base64` 0.22 → **0.23**,
  `tokio-postgres-rustls` 0.13 → **0.14**
* Dev: `sqlx` 0.8 → **0.9**, `testcontainers` 0.25 → **0.27**, `criterion` 0.7 → **0.8**

**`rustls-pemfile` removed.** It has been unmaintained since August 2025
(RUSTSEC-2025-0134); PEM parsing moved to `rustls_pki_types::pem::PemObject`, which is the
same implementation its final release wrapped. mTLS key parsing also no longer uses the
deprecated panicking `Nonce::from_slice`.

The `testcontainers` and `sqlx` upgrades resolved **six** previously-ignored advisories
(RUSTSEC-2026-0066/0112/0113/0145, RUSTSEC-2025-0134 via testcontainers, RUSTSEC-2023-0071
RSA Marvin via sqlx-mysql). Those ignores are deleted rather than commented out: `cargo deny`
warns on an ignore that matches nothing, and leaving them would train the reader to ignore
that warning — which is how a genuinely stale exception survives.

### Documentation

* **`docs/` is now `site/` — a Zola static site**, published to GitHub Pages by
  `.github/workflows/pages.yml` and built + link-checked on every PR by the `docs-site`
  CI job. The fifteen guides moved to `site/content/docs/` with TOML front matter and
  kebab-case names, behind a landing page and a task-oriented sidebar (Start / Build /
  Extend / Operate / Verify). SEO scaffolding is per-page rather than site-wide: page-first
  `<title>`, per-page description, canonical URL, Open Graph and Twitter cards, a
  `SoftwareSourceCode` / `TechArticle` JSON-LD graph, sitemap, Atom feed and a client-side
  search index. No webfonts, no external requests, light/dark theme with a pre-paint script.
  The two index pages (`docs/README.md`, `docs/documentation.md`) were hand-maintained
  cross-reference maps that the sidebar now generates; they are deleted rather than ported.
* Cross-document links use Zola's checked `@/docs/*.md` form, so `zola check` resolves every
  one of them and the policy gate fails on a miss. That immediately caught a broken anchor
  (`#health-verdict--idle-vs-stalled`) that plain Markdown had carried silently.
* **New policy gate: config-docs coverage.** Every public field of `RuntimeConfig`,
  `RuntimeOptions` and the three connector configs must appear in the configuration
  reference. The reference used to carry hand-copied `pub struct` dumps, which had drifted:
  **eleven fields existed in code and were documented nowhere** — `table_include_list` and
  `table_exclude_list` on all three connectors, `slot_idle_advance_interval_ms`,
  `server_flavor`, `handoff_overlap_drain_budget_ms`, `capture_truncate_events`, and
  `incremental_snapshot`. The dumps are now field tables with types, defaults and the
  failure each option prevents, and the gate fails if either side moves without the other.
* Corrected two documented defaults that were simply wrong: `max_buffer_size` is 10 000
  (documented as 1 000) and `max_poll_wait_ms` is 5 000 (documented as 100).
* `TransactionBoundaryPolicy` gained a section in the configuration reference. It was a
  headline correctness option reachable only from the API guide.
* **Getting started was rewritten.** It was a contributor setup page — `cargo check`
  invocations and a feature list — while the README pointed at it for the runtime loop it
  never contained. It is now an actual walkthrough: provision the slot, configure the
  runtime, run the poll/apply/ack loop, handle partial rows, backfill, and alert on health.
* **The README was restructured.** License sat in the middle of the file, Quick Start came
  after it, and the documentation map pointed at ten paths that no longer exist. It now
  leads with what the crate is, why it exists, install, and a compiling quick start, and
  defers reference material to the site. Stale counts fixed (797 → 812 unit tests, 84 → 92
  doctests).
* **`#![deny(missing_docs)]`**, gated in CI. The backfill covered **416 items**; roughly a
  fifth were places where the behaviour needed explaining rather than the signature restated.
* Every Rust block in `README.md` and `site/content/docs/{api,config-reference,
  getting-started,adapter-sdk,schema-evolution}.md` is compiled and run by
  `cargo test --doc --all-features`, gated in CI.
  Turning it on immediately failed **36 of 96 samples** — `FilterProjectionConfig::filter`
  (the field is `filters: Vec<_>`), `rustcdc::idempotency::…` (not a module),
  `with_connection_retry` on the wrong type, an `Event` literal missing two fields,
  `MariaDbSourceConfig` built as a struct literal when it is a newtype. All fixed.
* Schema registries are documented in the API guide for the first time.
* Corrected: the claim that mask rules on container fields "are currently not applied" (they
  are), the AES-GCM key-rotation note, `MaskRule::Hash` references (no such variant), the
  `systemctl stop rustcdc # Flushes pending events` comment (it does not — flushing is a
  property of your wrapper calling `drain_and_stop`), the lease-conflict procedure (`ps -p`
  against a `HOSTNAME:PID` string errored out), and the "start fresh" procedures that deleted
  only `checkpoint_<src>.json` and left the snapshot checkpoint behind.

### Fixed

* `event_batches()` busy-spun with no yield when the source returned empty synchronously — an
  async fn that never awaits, which starves its tokio worker and can wedge a single-threaded
  runtime.
* SQL Server stream resume against the typed offset. Caught by running the Docker suite,
  which is the verification this release was explicitly gated on.
* Untagged Markdown code fences in the published docs were compiled as Rust by rustdoc.

## 0.7.0

Breaking release. The theme is closing paths where a wrong result could be produced
**silently** — no error, no log line, just data that is quietly incorrect.

### Breaking changes

#### `Event::unavailable_columns` split per image

`unavailable_columns` now describes the **`after`** image only. A new
`before_unavailable_columns` field describes `before`.

The two sets are not the same, and the previous single merged list was wrong: a TOASTed
column that *was* modified arrives present in `after` and absent from `before`. Merging
marked it unavailable, so a correct sink would skip writing a value that genuinely changed.

**Migration:** if you read `unavailable_columns` when applying the after-image, no change is
needed — the semantics are now what you already assumed. If you used it while consuming the
before-image, read `before_unavailable_columns` instead.

#### Checkpoint files carry an integrity checksum

Checkpoint files now include a `content_checksum` (SHA-256 over the other fields), verified
on every load. This closes a silent-corruption path: a flipped bit in an LSN or binlog
position does not fail to parse — it resumes capture from a *wrong* position, skipping
events with no error raised anywhere.

**Migration:** checkpoint files can no longer be written or edited by hand. Use
`FileCheckpoint::restore_from_record`, or the new `examples/seed_checkpoint.rs`:

```bash
cargo run --example seed_checkpoint --features postgres -- \
  --dir /var/rustcdc/checkpoints \
  --source-type postgres \
  --committed-event-count 0 \
  --offset '{"lsn": 281474976711680, "slot_name": "your_slot"}'
```

#### Envelope validation is stricter

`Event::validate()` now rejects:

- a column listed in an availability list that is also present in the corresponding payload
  (a contradiction, where the dangerous reading — trust the payload — is the one a sink takes)
- `before_unavailable_columns` set together with `before_is_key_only`
- either availability list set on `TRUNCATE` / `SCHEMA_CHANGE`, which carry no row payload

#### Wire schemas gained fields

`schemas/event.avsc` and `proto/event.proto` both carry `unavailable_columns` and
`before_unavailable_columns`. The Avro schema previously carried **neither**, so Avro
consumers had no way to know a payload was partial. Both fields have defaults, so existing
readers continue to decode.

`schemas/event.avsc` is now the single source of truth, embedded via `include_str!` — the
file and the encoder can no longer drift apart.

### Added

- **`Event::row_write()`** returns a `RowWrite` — the one write that is correct for an event:
  `Replace` (complete row), `Merge` (partial; carries *only* the columns the source actually
  supplied), `Delete`, `Truncate`, or `None { reason }`. Prefer it over reading `after`
  directly: the classic CDC corruption — upserting a full row from a partial payload and
  writing `NULL` over values that never changed — is not expressible through it.
  `RowWrite::is_partial()` lets sinks that cannot express a partial update branch explicitly.
- **`RuntimeAdminSnapshot::health`** is a `HealthVerdict`
  (`Healthy | Idle | Stalled { reason } | NotRunning`). `RuntimeState` alone could not
  distinguish a connector streaming from a quiet database from one hung on a dead socket —
  both reported `Running` with flat counters. `Stalled` names both the condition and the
  remedy; `is_alertable()` is true for exactly that variant. Exposed as
  `rustcdc_runtime_health{verdict="…"}` with exactly one gauge active, so an alert rule is
  unambiguous. Alongside it, `rustcdc_runtime_events_skipped_total` — any non-zero value
  means events were dropped rather than delivered.
- **`Event::has_complete_after_image()`**.
- **`RuntimeOptions::new()`**. `RuntimeOptions` is `#[non_exhaustive]`, so external callers
  previously had no constructor at all, despite the README documenting this one.
- **`examples/seed_checkpoint.rs`** for disaster recovery.

### Fixed

- PostgreSQL `UPDATE` events merged before- and after-image TOAST holes into a single list,
  causing a correct sink to skip writing columns that genuinely changed.
- PostgreSQL `DELETE` events reported before-image holes in the after-image list, on events
  where `after` is `None`.
- `docs/api.md` claimed `REPLICA IDENTITY FULL` avoids unchanged-TOAST. It does not —
  replica identity governs the old tuple only, and the after-image omits unmodified TOASTed
  values under every setting. Now verified against a real server in
  `tests/postgres_type_fidelity_integration.rs`.
- `examples/pg_to_stdout.rs` was never updated for the replication-slot guard, so the
  documented first-run command failed against an empty database. It now provisions its own
  slot by default, with `--no-create-slot` for the production posture.
