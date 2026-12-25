//! PostgreSQL source configuration, connection lifecycle, and validation helpers.

use pg_error::PgError;
use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use tokio::{sync::Mutex, task::JoinHandle};
use tokio_postgres::{Client, Connection, Socket};

use serde::{Deserialize, Serialize};

use crate::{
    checkpoint::PostgresOffset,
    core::{Error, Event, Offset, Result, SecretString, StructuredLogger, TransportConfig},
    source::{
        ConnectorCapabilities, DatabaseAuthMode, HandoffResult, IncrementalSnapshotConfig,
        SnapshotHandle, SnapshotOffsetKey, Source, StreamHandle, helpers::now_millis,
    },
};

mod config;
mod decoder;
mod handoff;
pub mod incremental_snapshot;
mod parser;
mod pg_error;
mod publication;
mod query;
mod relation_catalog;
mod reselect;
mod snapshot_chunk;
mod snapshot_finalize;
mod snapshot_start;
mod state;
mod stream_assembly;
mod stream_messages;
mod stream_start;
mod streaming;
mod validation;
mod wire;

// Import decoder types used directly in this module.
use self::decoder::{PgOutputMessageProvider, PgRelation};

use self::handoff::postgres_handoff_result;
#[cfg(test)]
use self::handoff::postgres_handoff_stream_watermark_gap;
pub use self::incremental_snapshot::IncrementalSnapshotHandle;
pub use self::publication::{PostgresPublicationCoverage, SnapshotIssue};
use self::snapshot_chunk::next_postgres_snapshot_chunk;
use self::snapshot_finalize::{checkpoint_postgres_snapshot, finish_postgres_snapshot};
use self::snapshot_start::{
    start_postgres_snapshot_from_checkpoint, start_postgres_snapshot_internal,
};
use self::state::{
    ConnectionState, PostgresHandoff, PostgresStream, SnapshotCheckpointState, StreamState,
    TableSnapshotState,
};
use self::stream_start::start_postgres_stream;
use self::validation::validate_connected_postgres_client;

const HEARTBEAT_SECS: u64 = 60;
const DEFAULT_SNAPSHOT_CHUNK_SIZE: usize = 5_000;
const STREAM_POLL_INTERVAL_MS: u64 = 50;
const MAX_EVENTS_PER_POLL: usize = 1_000;

/// Maximum time a single `poll_xlog_data` SQL query may run when `timeout_ms == 0`.
/// Prevents indefinite blocking on the "single-shot, return immediately" code-path.
const DEFAULT_POLL_BACKSTOP_MS: u64 = 30_000;
/// Defensive cap on remembered `(tx_id, end_lsn)` pairs.
///
/// The queue drains as `confirm_lsn` advances, so in a healthy pipeline it holds only the
/// transactions currently in flight. The cap bounds it if a consumer stops acknowledging
/// entirely; past it the oldest entries are dropped and those events fall back to their own
/// change LSN, which costs a replay of their transaction rather than losing anything.
const MAX_TRACKED_TX_ENDS: usize = 100_000;

/// A transaction released to the consumer and not yet confirmed: where its events resume.
#[derive(Debug)]
struct TxBoundary {
    xid: u64,
    /// The last committed end read before its BEGIN: every event but its last resumes here.
    start_lsn: u64,
    /// The pgoutput COMMIT's end position: its last event resumes here.
    end_lsn: u64,
    layout: crate::source::transaction::TransactionLayout,
}
/// Slot-lag sampling cadence when idle advance is disabled.
const DEFAULT_SLOT_LAG_SAMPLE_INTERVAL_MS: u64 = 15_000;
/// Live pgoutput stream over a logical replication slot.
///
/// Obtain via `PostgresConnection::start_stream`.
pub struct PostgresStreamHandle {
    source_name: String,
    stream: PostgresStream,
    provider: Box<dyn PgOutputMessageProvider>,
    relation_map: HashMap<u32, PgRelation>,
    /// Per relation, the shape its rows carry, rebuilt on each changed `RELATION` message;
    /// see [`Event::shape`](crate::Event::shape).
    relation_shapes: HashMap<u32, std::sync::Arc<crate::RowShape>>,
    /// Resolves what a `RELATION` message does not carry. `None` only in unit tests, which
    /// then describe types from the wire OID alone.
    relation_catalog: Option<Box<dyn relation_catalog::RelationCatalog>>,
    /// What the publication covered at the last sample; `None` before the first.
    publication_coverage: Option<relation_catalog::PublicationCoverage>,
    /// `format_type(oid, typmod)` per pair already resolved, so a type is asked for once.
    type_names: HashMap<(u32, i32), String>,
    /// Real primary key of each published table, by `(schema, table)`, read from the catalog
    /// at stream start and again for a table whose `RELATION` changes.
    ///
    /// Needed because pgoutput's per-column key flag means "part of the replica identity", and
    /// under `REPLICA IDENTITY FULL` PostgreSQL sets it on every column. See
    /// [`query_publication_primary_keys`](super::postgres::query::query_publication_primary_keys)
    /// for what reading the flag as a primary key breaks.
    catalog_primary_keys: HashMap<(String, String), Vec<String>>,
    /// Columns of every published table, read from the catalog at stream start and again for
    /// a table whose `RELATION` changes. Only their nullability is used: pgoutput carries
    /// none, while the declared type comes from the `RELATION` itself.
    catalog_columns: crate::source::schema_catalog::CatalogSchemas,
    /// Relations already warned about for an unusable REPLICA IDENTITY.
    ///
    /// pgoutput re-sends RELATION on every poll, so without this the warning would
    /// repeat for every poll cycle of every affected table.
    warned_replica_identity: std::collections::HashSet<u32>,
    /// pgoutput message tags already warned about, so the warning fires once per tag
    /// rather than once per message.
    warned_unknown_messages: std::collections::HashSet<u8>,
    current_xid: Option<u32>,
    current_commit_ts: u64,
    /// The open transaction's events not yet released.
    tx_buffer: crate::source::transaction::TransactionBuffer,
    /// The last committed end read before the open transaction's BEGIN: where a restart
    /// resumes from while that transaction has not been delivered whole.
    current_tx_start: u64,
    /// The highest position a checkpoint of this stream can already hold: where the stream
    /// started, then raised by every COMMIT end and every standalone event's own offset.
    ///
    /// A BEGIN copies it into `current_tx_start`. It is never past the commit record of a
    /// transaction not yet delivered — the stream starts before them, and a transaction is
    /// released only after its commit record — so resuming from it replays such a
    /// transaction, and since it only rises, no resume position falls behind an earlier one.
    resume_floor: u64,
    /// `resume_floor` as it stood when events were last handed to the caller: everything before
    /// it has been returned, so this is the position a checkpoint of the stream may hold.
    returned_position: u64,
    /// A poll ended while it was decoding, by an error or by being cancelled. What it had
    /// decoded is gone, and polling on would step over it.
    interrupted: bool,
    /// Boundaries of transactions released to the consumer but not yet confirmed.
    ///
    /// `end_lsn` is the pgoutput COMMIT message's end position — the LSN **after** the
    /// commit record — and only the transaction's last event may resume from it.
    /// `start_lsn` is the last committed end read before the transaction's BEGIN, where every
    /// other event of it resumes from. See [`PostgresStreamHandle::resume_offset_for`].
    ///
    /// Bounded by the in-flight window: entries are dropped as `confirm_lsn` moves past
    /// them, and defensively capped at [`MAX_TRACKED_TX_ENDS`].
    committed_tx_ends: std::collections::VecDeque<TxBoundary>,
    /// The checkpoint's in-transaction position, applied to the first transaction decoded.
    pending_resume: Option<crate::checkpoint::TransactionResume>,
    /// Fingerprint of what this stream captures; see
    /// [`TransactionResume::filter`](crate::checkpoint::TransactionResume::filter).
    capture_filter: String,
    events_polled: u64,
    max_events_per_poll: usize,
    /// Changes requested from the next peek.
    ///
    /// Starts at `max_events_per_poll` and shrinks when a peek exceeds its budget.
    /// `pg_logical_slot_peek_binary_changes` is **non-consuming**: it re-decodes the whole
    /// un-acked backlog on every call, so retrying a window the server could not decode
    /// repeats identical work and times out again. Without shrinking, a saturated server
    /// stops the pipeline permanently — the events stay in the WAL and are never surfaced.
    peek_window: usize,
    stream_poll_interval_ms: u64,
    /// Milliseconds between idle WAL advances (0 = disabled).
    slot_idle_advance_interval_ms: u64,
    /// Tracks when `idle_advance` was last called to gate the advance interval.
    last_idle_advance_at: Option<std::time::Instant>,
    /// When the slot was last sampled (lag and state), to gate the sampling interval.
    last_slot_sample_at: Option<std::time::Instant>,
    /// When slot lag was last *measured*; `None` means not measured on this transport.
    last_slot_lag_at: Option<std::time::Instant>,
    /// Overrides the sampling cadence. See
    /// [`PostgresSourceConfig::slot_state_sample_interval_ms`].
    slot_state_sample_interval_ms: Option<u64>,
    /// The slot's state at the last sample.
    last_slot_state: Option<parser::SlotState>,
    /// Most recently observed WAL lag in bytes from the last `idle_advance` call.
    ///
    /// `0` before the first idle advance is executed.
    /// Exposed via `replication_slot_lag_bytes()` and forwarded to the metrics
    /// collector as `rustcdc_replication_slot_lag_bytes`.
    last_slot_lag_bytes: u64,
    table_include_list: Vec<String>,
    table_exclude_list: Vec<String>,
    /// Ordinary SQL client used to re-read unchanged TOASTed values, when
    /// [`PostgresSourceConfig::reselect_unavailable_columns`] is on.
    ///
    /// `None` when the feature is off, so the client is not held — and under
    /// [`WalTransport::SqlPeek`] the same client is owned by the provider, so the
    /// `Arc` is shared rather than a second connection.
    reselect_client: Option<Arc<Client>>,
    /// Column types per table, for building the reselect predicate. Populated lazily.
    reselect_column_types: reselect::ColumnTypeCache,
}

impl PostgresStreamHandle {
    /// Whether enough time has passed to re-measure slot lag.
    ///
    /// Reuses `slot_idle_advance_interval_ms` as the cadence when it is configured, and
    /// falls back to a fixed interval when idle advance is disabled — a deployment that
    /// turns off idle advance still needs the lag metric, and gating the measurement on the
    /// advance is what made it stale in the first place.
    fn slot_lag_sample_due(&self) -> bool {
        let interval_ms = match self.slot_state_sample_interval_ms {
            Some(interval_ms) => interval_ms,
            None if self.slot_idle_advance_interval_ms > 0 => self.slot_idle_advance_interval_ms,
            None => DEFAULT_SLOT_LAG_SAMPLE_INTERVAL_MS,
        };
        let threshold = std::time::Duration::from_millis(interval_ms);
        self.last_slot_sample_at
            .map(|at| at.elapsed() >= threshold)
            .unwrap_or(true)
    }

    /// Sample the slot's lag and state and the publication's coverage, on a timer.
    ///
    /// Not only while the slot is caught up: lag is the early warning for losing the slot, so it
    /// has to be current when the pipeline is behind. A `lost` slot is raised here as well as
    /// from a failed read, for a pipeline whose reads keep succeeding.
    async fn sample_slot_if_due(&mut self) -> Result<()> {
        if !self.slot_lag_sample_due() {
            return Ok(());
        }
        let now = std::time::Instant::now();
        self.last_slot_sample_at = Some(now);
        if let Some(lag_bytes) = self.provider.measure_slot_lag().await? {
            self.last_slot_lag_bytes = lag_bytes;
            self.last_slot_lag_at = Some(now);
        }
        if let Some(state) = self.provider.sample_slot_state().await? {
            let lost = parser::classify_slot_failure(&self.stream.slot_name, None, Some(&state));
            self.last_slot_state = Some(state);
            if let Some(error) = lost {
                return Err(error);
            }
        }
        self.check_publication_coverage().await
    }

    /// Fail when the publication stopped sending something this stream captures.
    ///
    /// pgoutput says nothing about it: the changes are simply absent from then on.
    async fn check_publication_coverage(&mut self) -> Result<()> {
        let Some(catalog) = &self.relation_catalog else {
            return Ok(());
        };
        let publication = &self.stream.publication_name;
        let known = self
            .publication_coverage
            .as_ref()
            .map_or(&[][..], |coverage| &coverage.tables);
        let mut now = catalog.publication_coverage(publication, known).await?;
        if let Some(loss) = self
            .publication_coverage
            .as_ref()
            .and_then(|before| before.lost_in(&now))
        {
            return Err(Error::source_error(
                crate::core::SourceErrorKind::SchemaMismatch,
                format!(
                    "postgres publication '{publication}' covers less than when this stream \
                     started: {loss}. Changes made since are not in the stream. Restore the \
                     publication and re-snapshot what was missed, or restart to accept it"
                ),
            ));
        }
        now.tables.retain(|table| {
            table.published
                && crate::source::table_is_allowed(
                    Some(&table.schema),
                    &table.name,
                    &self.table_include_list,
                    &self.table_exclude_list,
                )
        });
        self.publication_coverage = Some(now);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn new(
        source_name: String,
        stream: PostgresStream,
        provider: Box<dyn PgOutputMessageProvider>,
        max_events_per_poll: usize,
        stream_poll_interval_ms: u64,
        slot_idle_advance_interval_ms: u64,
        table_include_list: Vec<String>,
        table_exclude_list: Vec<String>,
        catalog_primary_keys: HashMap<(String, String), Vec<String>>,
        catalog_columns: crate::source::schema_catalog::CatalogSchemas,
        reselect_client: Option<Arc<Client>>,
    ) -> Self {
        let resume_floor = stream.lsn_position;
        Self {
            source_name,
            stream,
            provider,
            relation_map: HashMap::new(),
            relation_shapes: HashMap::new(),
            relation_catalog: None,
            publication_coverage: None,
            type_names: HashMap::new(),
            catalog_primary_keys,
            catalog_columns,
            warned_replica_identity: std::collections::HashSet::new(),
            warned_unknown_messages: std::collections::HashSet::new(),
            current_xid: None,
            current_commit_ts: 0,
            tx_buffer: crate::source::transaction::TransactionBuffer::new(
                PostgresSourceConfig::default_transaction_buffer_bytes(),
            ),
            current_tx_start: 0,
            resume_floor,
            returned_position: resume_floor,
            interrupted: false,
            committed_tx_ends: std::collections::VecDeque::new(),
            pending_resume: None,
            capture_filter: String::new(),
            events_polled: 0,
            max_events_per_poll: max_events_per_poll.max(1),
            peek_window: max_events_per_poll.max(1),
            stream_poll_interval_ms: stream_poll_interval_ms.max(1),
            slot_idle_advance_interval_ms,
            last_idle_advance_at: None,
            last_slot_sample_at: None,
            last_slot_lag_at: None,
            slot_state_sample_interval_ms: None,
            last_slot_state: None,
            last_slot_lag_bytes: 0,
            table_include_list,
            table_exclude_list,
            reselect_client,
            reselect_column_types: reselect::ColumnTypeCache::new(),
        }
    }

    fn with_transaction_buffer(mut self, limit_bytes: u64) -> Self {
        self.tx_buffer = crate::source::transaction::TransactionBuffer::new(limit_bytes);
        self
    }

    /// Resume inside a transaction: the checkpoint's position, and the filter this stream
    /// captures under.
    fn with_resume_within(
        mut self,
        resume: Option<crate::checkpoint::TransactionResume>,
        capture_filter: String,
    ) -> Self {
        self.pending_resume = resume;
        self.capture_filter = capture_filter;
        self
    }

    fn tx_boundary(&self, xid: u64) -> Option<&TxBoundary> {
        self.committed_tx_ends
            .iter()
            .rev()
            .find(|boundary| boundary.xid == xid)
    }

    fn with_slot_state_sample_interval_ms(mut self, interval_ms: Option<u64>) -> Self {
        self.slot_state_sample_interval_ms = interval_ms;
        self
    }

    fn with_relation_catalog(
        mut self,
        catalog: Box<dyn relation_catalog::RelationCatalog>,
    ) -> Self {
        self.relation_catalog = Some(catalog);
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
/// Per-table progress within a bulk snapshot.
pub struct TableSnapshot {
    /// Table in `"schema.table"` form.
    pub table: String,
    /// Row count observed when the snapshot began.
    ///
    /// A planner estimate on some connectors, so treat it as a progress denominator, not
    /// as a correctness check.
    pub total_rows: u64,
    /// Rows emitted so far.
    pub rows_processed: u64,
    /// Keyset cursor for resuming this table, encoded per connector. `None` before the
    /// first chunk.
    pub cursor_position: Option<String>,
    /// Whether this table has been read to exhaustion.
    pub is_complete: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
/// Durable state of a PostgreSQL bulk snapshot.
pub struct PostgresSnapshot {
    /// Per-table progress.
    pub tables: Vec<TableSnapshot>,
    /// Stable identifier carried on every emitted row's `SnapshotMetadata`.
    pub snapshot_id: String,
    /// Unix epoch milliseconds when the snapshot started.
    pub snapshot_start_ts: u64,
    /// Unix epoch milliseconds when the snapshot finished; `0` while in progress.
    pub snapshot_end_ts: u64,
}

/// A PostgreSQL bulk snapshot in progress.
pub struct PostgresSnapshotHandle {
    source_name: String,
    snapshot: PostgresSnapshot,
    tables: Vec<TableSnapshotState>,
    client: Option<Arc<Client>>,
    transaction_open: bool,
    /// Where the stream must start: at or before every change the snapshot cannot see.
    snapshot_watermark: u64,
    /// The slot `snapshot_watermark` belongs to; `None` for an offline snapshot.
    slot_name: Option<String>,
    offset_key: SnapshotOffsetKey,
    /// Holds the exported snapshot every reader transaction imports; `None` once it is gone.
    anchor: Option<snapshot_start::SnapshotAnchor>,
    current_table: usize,
    next_chunk_index: u32,
    emitted_rows: u64,
    emitted_in_run: u64,
}

impl PostgresSnapshotHandle {
    fn new(
        source_name: String,
        snapshot: PostgresSnapshot,
        tables: Vec<TableSnapshotState>,
        client: Option<Arc<Client>>,
        transaction_open: bool,
        snapshot_watermark: u64,
    ) -> Result<Self> {
        Ok(Self {
            source_name,
            snapshot,
            tables,
            client,
            transaction_open,
            snapshot_watermark,
            slot_name: None,
            offset_key: SnapshotOffsetKey::generate()?,
            anchor: None,
            current_table: 0,
            next_chunk_index: 0,
            emitted_rows: 0,
            emitted_in_run: 0,
        })
    }

    fn is_complete(&self) -> bool {
        self.tables.iter().all(|table| table.snapshot.is_complete)
    }

    fn sync_snapshot_tables(&mut self) {
        self.snapshot.tables = self
            .tables
            .iter()
            .map(|table| table.snapshot.clone())
            .collect();
    }

    fn total_expected_rows(&self) -> u64 {
        self.tables
            .iter()
            .map(|table| table.snapshot.total_rows)
            .sum()
    }

    fn has_live_query_tables(&self) -> bool {
        self.tables.iter().any(|table| table.live_query)
    }

    fn decode_pk_cursor(cursor: &str, expected_columns: usize) -> Result<Vec<String>> {
        let values: Vec<String> = serde_json::from_str(cursor).map_err(|error| {
            Error::CheckpointError(format!(
                "invalid postgres snapshot cursor: expected JSON array of primary key values: {error}"
            ))
        })?;

        if values.len() != expected_columns {
            return Err(Error::CheckpointError(format!(
                "invalid postgres snapshot cursor: expected {expected_columns} key values, got {}",
                values.len()
            )));
        }

        Ok(values)
    }

    fn derive_current_table_from_progress(tables: &[TableSnapshotState]) -> usize {
        tables
            .iter()
            .position(|table| !table.snapshot.is_complete)
            .unwrap_or(tables.len())
    }

    fn resume_from_checkpoint_payload(mut self, payload: &[u8]) -> Result<Self> {
        let state: SnapshotCheckpointState =
            crate::source::snapshot_offset::decode_snapshot_checkpoint(payload, "postgres")?;
        if state.tables.len() != self.tables.len() {
            return Err(Error::CheckpointError(
                "postgres snapshot checkpoint table count does not match snapshot handle".into(),
            ));
        }

        self.snapshot.snapshot_id = state.snapshot_id;
        self.snapshot.snapshot_start_ts = state.snapshot_start_ts;
        self.snapshot.snapshot_end_ts = state.snapshot_end_ts;
        self.snapshot_watermark = state.snapshot_watermark;
        self.offset_key = state.offset_key;
        self.next_chunk_index = state.next_chunk_index;
        self.emitted_rows = 0;
        self.emitted_in_run = 0;

        for (index, table_state) in self.tables.iter_mut().enumerate() {
            let saved = &state.tables[index];
            if table_state.snapshot.table != saved.table {
                return Err(Error::CheckpointError(format!(
                    "postgres snapshot checkpoint table mismatch at index {index}: expected '{}' got '{}'",
                    table_state.snapshot.table, saved.table
                )));
            }

            table_state.snapshot = saved.clone();
            if table_state.live_query {
                if let Some(cursor) = table_state.snapshot.cursor_position.as_deref() {
                    Self::decode_pk_cursor(cursor, table_state.primary_key_columns.len()).map_err(
                        |error| {
                            Error::CheckpointError(format!(
                                "invalid postgres snapshot cursor for table '{}': {error}",
                                saved.table
                            ))
                        },
                    )?;
                }
                table_state.next_row = 0;
            } else {
                table_state.next_row = usize::try_from(saved.rows_processed).map_err(|_| {
                    Error::CheckpointError(format!(
                        "rows_processed does not fit into usize for table {}",
                        saved.table
                    ))
                })?;
                if table_state.next_row > table_state.rows.len() {
                    return Err(Error::CheckpointError(format!(
                        "rows_processed exceeds available rows for table {}",
                        saved.table
                    )));
                }
            }

            self.emitted_rows += saved.rows_processed;
        }

        self.current_table = Self::derive_current_table_from_progress(&self.tables);

        if state.current_table != self.current_table {
            return Err(Error::CheckpointError(format!(
                "postgres snapshot checkpoint current_table mismatch: saved={} derived={} from table completion state",
                state.current_table, self.current_table
            )));
        }

        if self.current_table > self.tables.len() {
            return Err(Error::CheckpointError(format!(
                "postgres snapshot checkpoint current_table {} exceeds table count {}",
                self.current_table,
                self.tables.len()
            )));
        }

        self.sync_snapshot_tables();
        Ok(self)
    }

    async fn fetch_live_rows(
        &self,
        table: &str,
        key_columns: &[String],
        key_types: &[String],
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(Vec<String>, serde_json::Value)>> {
        let client = self.client.as_ref().ok_or_else(|| {
            Error::StateError(
                "postgres snapshot live query requires an active client connection".into(),
            )
        })?;
        let (schema, table_name) = parse_table_reference(table)?;
        let table_ref = qualified_table_name(&schema, &table_name);
        let limit = i64::try_from(limit).map_err(|_| {
            Error::SourceError(format!("snapshot chunk size exceeds i64 limit: {limit}"))
        })?;

        if key_columns.is_empty() || key_types.is_empty() || key_columns.len() != key_types.len() {
            return Err(Error::SourceError(format!(
                "missing or invalid primary key metadata for snapshot table '{schema}.{table_name}'"
            )));
        }

        let order_expr = key_columns
            .iter()
            .map(|column| format!("t.{}", quote_pg_identifier(column)))
            .collect::<Vec<_>>()
            .join(", ");
        let key_value_expr = key_columns
            .iter()
            .map(|column| format!("t.{}::text", quote_pg_identifier(column)))
            .collect::<Vec<_>>()
            .join(", ");
        // The row payload is built column by column so its text matches what pgoutput
        // produces on the streaming path. See `query::row_as_text_json`.
        let all_columns = query::query_all_columns(client, &schema, &table_name).await?;
        let row_json = query::row_as_text_json(&all_columns);

        let rows = if let Some(last_pk_cursor) = cursor {
            let key_values =
                Self::decode_pk_cursor(last_pk_cursor, key_columns.len()).map_err(|error| {
                    Error::SourceError(format!(
                        "invalid snapshot cursor for table '{table}': {error}"
                    ))
                })?;

            // Bind snapshot keyset cursor values as text and cast inside SQL.
            // This keeps checkpoint cursor encoding stable across restarts while
            // avoiding driver-side serialization mismatches for typed PK columns.
            let predicate_expr = key_types
                .iter()
                .enumerate()
                .map(|(index, pg_type)| format!("${}::text::{pg_type}", index + 1))
                .collect::<Vec<_>>()
                .join(", ");

            let query = format!(
                "SELECT ARRAY[{key_value_expr}], {row_json} \
                 FROM {table_ref} t \
                 WHERE ({order_expr}) > ({predicate_expr}) \
                 ORDER BY {order_expr} \
                 LIMIT ${}",
                key_columns.len() + 1,
            );

            let mut params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> =
                Vec::with_capacity(key_values.len() + 1);
            for value in &key_values {
                params.push(value as &(dyn tokio_postgres::types::ToSql + Sync));
            }
            params.push(&limit as &(dyn tokio_postgres::types::ToSql + Sync));

            client
                .query(&query, &params)
                .await
                .map_err(PgError::from).map_err(|error| {
                    Error::SourceError(format!(
                        "failed fetching snapshot rows for table '{schema}.{table_name}' after cursor {last_pk_cursor}: {error}"
                    ))
                })?
        } else {
            let query = format!(
                "SELECT ARRAY[{key_value_expr}], {row_json} \
                 FROM {table_ref} t \
                 ORDER BY {order_expr} \
                 LIMIT $1"
            );
            client
                .query(&query, &[&limit])
                .await
                .map_err(PgError::from)
                .map_err(|error| {
                    Error::SourceError(format!(
                        "failed fetching snapshot rows for table '{schema}.{table_name}': {error}"
                    ))
                })?
        };

        let mut decoded = Vec::with_capacity(rows.len());
        for row in rows {
            let key_values: Vec<Option<String>> = row.get(0);
            let key_values = key_values
                .into_iter()
                .map(|value| {
                    value.ok_or_else(|| {
                        Error::SourceError(format!(
                            "primary key column returned null value for table '{schema}.{table_name}'"
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let payload: String = row.get(1);
            let json = serde_json::from_str(&payload).map_err(|error| {
                Error::SerializationError(format!(
                    "failed decoding live snapshot JSON row for table '{schema}.{table_name}': {error}"
                ))
            })?;
            decoded.push((key_values, json));
        }

        Ok(decoded)
    }
}

#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
/// Configuration for a PostgreSQL CDC connection.
pub struct PostgresSourceConfig {
    /// Server hostname or IP.
    pub host: String,
    /// Server port.
    #[serde(default = "PostgresSourceConfig::default_port")]
    pub port: u16,
    /// Login user. Needs the connector's replication/CDC privileges.
    pub user: String,
    /// Password material. Redacted in `Debug` and `Display`; prefer
    /// [`SecretString::from_provider`](crate::core::SecretString::from_provider) or
    /// `from_callback` so it is resolved at connect time rather than held in config.
    pub password: SecretString,
    /// Connector authentication mode.
    ///
    /// `AwsIamToken` indicates the password field should provide short-lived
    /// IAM auth tokens (typically via `SecretString::from_callback`).
    #[serde(default)]
    pub auth_mode: DatabaseAuthMode,
    /// Database to replicate from.
    pub database: String,
    /// Logical replication slot name.
    ///
    /// The slot is the durable retention anchor: PostgreSQL holds WAL for it until the
    /// connector confirms progress. Provision it out of band in production — see
    /// `create_replication_slot_if_missing` for why auto-creation is off by default.
    pub replication_slot_name: String,
    /// Publication the slot reads through. Must include every captured table.
    pub publication_name: String,
    /// Transport mode. TLS by default; plaintext is an explicit, loudly-logged opt-in.
    #[serde(default)]
    pub transport: TransportConfig,
    /// Connection timeout in seconds.
    #[serde(default = "PostgresSourceConfig::default_conn_timeout_secs")]
    pub conn_timeout_secs: u64,
    /// Stream poll interval in milliseconds.
    #[serde(default = "PostgresSourceConfig::default_stream_poll_interval_ms")]
    pub stream_poll_interval_ms: u64,
    /// Maximum events yielded by a single stream poll cycle.
    #[serde(default = "PostgresSourceConfig::default_max_events_per_poll")]
    pub max_events_per_poll: usize,
    /// Allowlist of tables to stream, in `"schema.table"` format.
    ///
    /// When non-empty, only tables in this list are forwarded to the caller.
    /// Takes precedence over [`table_exclude_list`](PostgresSourceConfig::table_exclude_list).
    /// An empty list means *all* tables are included (subject to the publication).
    #[serde(default)]
    pub table_include_list: Vec<String>,
    /// Blocklist of tables to suppress, in `"schema.table"` format.
    ///
    /// Ignored when [`table_include_list`](PostgresSourceConfig::table_include_list) is non-empty.
    /// An empty list means no tables are excluded.
    #[serde(default)]
    pub table_exclude_list: Vec<String>,
    /// Interval in milliseconds between WAL slot idle-advance calls.
    ///
    /// When no committed events are delivered (e.g., during bursts of rolled-back
    /// transactions or when the upstream database is idle), the replication slot's
    /// `confirmed_flush_lsn` stays pinned and PostgreSQL cannot recycle WAL segments.
    /// Setting this interval causes the connector to periodically call
    /// `pg_replication_slot_advance(pg_current_wal_lsn())` when no events have
    /// been observed for the configured duration.
    ///
    /// - Set to `0` to disable idle advances (not recommended for long-lived streams).
    /// - Default: 30 000 ms.
    #[serde(default = "PostgresSourceConfig::default_slot_idle_advance_interval_ms")]
    pub slot_idle_advance_interval_ms: u64,
    /// Whether `connect()` may create the replication slot when it does not exist.
    ///
    /// **Defaults to `false`, which is the safe setting for a running pipeline.**
    ///
    /// A replication slot that vanishes mid-life — dropped by an operator, lost in a
    /// failover to a replica that never had it, or invalidated by
    /// `max_slot_wal_keep_size` — is a *data-loss* event: the WAL it was retaining is
    /// gone. Recreating it silently restarts capture at the current WAL position and
    /// skips everything in between, which looks exactly like healthy operation.
    ///
    /// Set this to `true` only for first-time provisioning, or in environments where
    /// the slot is genuinely expected to be absent on startup (ephemeral test
    /// databases). Prefer creating the slot out of band in production.
    #[serde(default)]
    pub create_replication_slot_if_missing: bool,
    /// Require a failover-enabled logical slot (PostgreSQL **17+**).
    ///
    /// Provisioning requests the flag. Startup refuses an existing ordinary slot
    /// without altering it. This flag alone cannot establish promotion readiness.
    ///
    /// Slot synchronization additionally requires cluster-side configuration that this
    /// connector cannot set: on the standby `sync_replication_slots = on`,
    /// `primary_slot_name`, `hot_standby_feedback = on`, and a `dbname` in
    /// `primary_conninfo`; on the primary, `synchronized_standby_slots`. Sync is
    /// **asynchronous**, so verify `confirmed_flush_lsn` on the standby's synced slot
    /// before promoting, and disable subscriptions before promotion to avoid consuming
    /// from both old and new primary.
    ///
    /// Default: `false` (compatible with PostgreSQL 16 and earlier).
    #[serde(default)]
    pub failover_slot: bool,
    /// How the WAL stream is read. Defaults to [`WalTransport::StreamingReplication`].
    #[serde(default)]
    pub wal_transport: WalTransport,

    /// Re-read unchanged TOASTed values from the source instead of reporting them absent.
    ///
    /// PostgreSQL omits an unchanged out-of-line value from the WAL, so an `UPDATE` that does
    /// not touch such a column emits an event without it and names it in
    /// [`Event::unavailable_columns`](crate::Event::unavailable_columns). With this set, the
    /// connector reads the missing values back by row key and fills them in, removing them
    /// from that list. Recovered values use the same projection as the snapshot path, so they
    /// match what the WAL would have carried.
    ///
    /// **Cost:** one extra `SELECT` per event that has holes, on the ordinary SQL connection.
    ///
    /// **Limits:** the value is read *now*, not at the event's LSN. The window is narrow —
    /// PostgreSQL omits the value precisely because the statement did not modify it — but a
    /// later `UPDATE` to that column can attach a newer value to this event, and a later
    /// `DELETE` leaves the columns absent. Holes in the `before` image are never filled.
    ///
    /// Default: `false`.
    #[serde(default)]
    pub reselect_unavailable_columns: bool,
    /// Capture logical decoding messages — what `pg_logical_emit_message()` writes.
    ///
    /// This is the **table-free transactional outbox**. An application records an event in
    /// the same transaction as the row change that caused it, with no outbox table to
    /// create, index, poll or vacuum, and no window in which the row is committed and the
    /// event is not. For an embedder — a Rust service that already owns the transaction —
    /// it is strictly the better shape than the table-based `outbox` feature.
    ///
    /// With this set the connector adds `messages 'true'` to `START_REPLICATION` and emits
    /// [`Operation::Message`](crate::Operation::Message) events under the synthetic table
    /// `<prefix>__messages`, so a route can select by message prefix the same way
    /// `<table>__ddl_events` lets one select schema changes.
    ///
    /// **Opt-in**, because it changes what the server sends and adds an event shape every
    /// consumer of this stream then has to handle. A pipeline that does not use messages
    /// should not pay to decode them.
    ///
    /// **A non-transactional message survives a rollback.** `pg_logical_emit_message(false, …)`
    /// is written to the log immediately, so it is captured even if its surrounding
    /// transaction aborts. The event carries `transactional: false` rather than being
    /// filtered, because only the consumer knows whether that matters.
    ///
    /// Default: `false`.
    #[serde(default)]
    pub capture_logical_messages: bool,
    /// Which changes to capture by their replication origin: `any` (default) or `none`,
    /// only those written on this server. See [`PostgresOrigin`].
    #[serde(default)]
    pub origin: PostgresOrigin,
    /// How often, in milliseconds, to sample the replication slot's lag and state
    /// (`wal_status`, `safe_wal_size`).
    ///
    /// The sample is what reports a slot as `unreserved` — lost at the next checkpoint
    /// unless the pipeline catches up — and what detects a slot the server has invalidated
    /// when no read fails. One catalogue query per sample, none per event.
    ///
    /// Default: unset, which samples every `slot_idle_advance_interval_ms`, or every 15 s
    /// when idle advance is disabled.
    #[serde(default)]
    pub slot_state_sample_interval_ms: Option<u64>,
    /// Have PostgreSQL stream a large transaction while it runs (pgoutput protocol v2,
    /// PostgreSQL 14+), instead of spilling it to the primary's disk until it commits.
    ///
    /// Rows are still released only when the transaction commits, so what reaches a sink is
    /// the same either way. The streaming transport only: `sql_peek` always negotiates v1,
    /// because a peek can stop part-way through a stream and the next one restarts it.
    ///
    /// Default: `true`.
    #[serde(default = "PostgresSourceConfig::default_stream_in_progress_transactions")]
    pub stream_in_progress_transactions: bool,
    /// Bytes of streamed, not yet committed transactions held in memory. A transaction that
    /// would cross it moves to a temporary file in `stream_spill_directory`.
    ///
    /// Default: 64 MiB, PostgreSQL's default `logical_decoding_work_mem`.
    #[serde(default = "PostgresSourceConfig::default_stream_buffer_memory_bytes")]
    pub stream_buffer_memory_bytes: u64,
    /// Where streamed transactions spill. Checked writable when streaming starts.
    ///
    /// Default: unset, the system temporary directory.
    #[serde(default)]
    pub stream_spill_directory: Option<std::path::PathBuf>,
    /// Bytes of one open transaction's decoded events held until its commit, by their
    /// estimated JSON size (their size in memory is several times larger).
    ///
    /// Past it, events are released as they come with `total_events: None`; the last carries
    /// the total, and a checkpoint inside the transaction records how much was delivered.
    /// Under `wal_transport = "sql_peek"` it bounds one transaction's raw messages, and a
    /// transaction past it fails the stream: a peek cannot release one in parts.
    ///
    /// Default: 256 MiB.
    #[serde(default = "PostgresSourceConfig::default_transaction_buffer_bytes")]
    pub transaction_buffer_bytes: u64,
}

/// Which changes the slot sends, by where they came from.
///
/// A row a logical-replication subscriber applied carries the replication origin it came
/// from; a row written by an application on this server carries none. In a bidirectional
/// setup, capturing applied rows sends every change back to where it started.
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum PostgresOrigin {
    /// Every change, whatever its origin.
    #[default]
    Any,
    /// Only changes with no replication origin: those written on this server. PostgreSQL 16
    /// or later; refused at startup on an earlier server.
    None,
}

/// How the connector reads the WAL stream from PostgreSQL.
///
/// PostgreSQL offers two ways to consume a logical replication slot, and they are not
/// equivalent: one is the protocol logical replication was designed around, the other is
/// a SQL function that re-does work on every call. The default is the former.
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WalTransport {
    /// `START_REPLICATION ... LOGICAL` over the streaming replication protocol.
    ///
    /// The server pushes WAL as it is written, over a long-lived connection, and progress
    /// is reported back with Standby Status Update messages. This is what PostgreSQL's own
    /// subscribers, `pg_recvlogical` and every other mature CDC implementation use.
    ///
    /// Requires the connecting role to have the `REPLICATION` attribute (or be
    /// `rds_replication` / superuser), and requires a **direct** connection: a connection
    /// pooler in transaction-pooling mode cannot carry a replication stream.
    #[default]
    StreamingReplication,
    /// `pg_logical_slot_peek_binary_changes` over an ordinary SQL connection.
    ///
    /// **Slower by construction, and the cost grows with the workload rather than being
    /// constant.** The peek is non-consuming, and PostgreSQL begins decoding at the slot's
    /// `restart_lsn` while only emitting past `confirmed_flush_lsn`. Any long-running
    /// transaction pins `restart_lsn`, so *every* poll re-reads the WAL between the two —
    /// work that the streaming protocol pays once per connection. Delivery latency is also
    /// bounded by the poll interval rather than pushed by the server.
    ///
    /// It exists because it needs neither the `REPLICATION` attribute nor a direct
    /// connection, which makes it the fallback for environments that cannot grant one:
    ///
    /// * a managed service that withholds `REPLICATION` from the application role;
    /// * a connection routed through a pooler that cannot proxy replication.
    ///
    /// A [`TransportConfig::RustlsConfig`](crate::core::TransportConfig) is **not** a
    /// reason. The streaming client builds its own connector, so an injected config is used
    /// as-is, custom verifier and all — see
    /// [`rustls_client_config`](crate::core::rustls_client_config).
    ///
    /// Prefer fixing the environment. Reach for this when you cannot.
    SqlPeek,
}

/// PostgreSQL connector lifecycle manager.
pub struct PostgresConnection {
    config: PostgresSourceConfig,
    logger: StructuredLogger,
    state: Arc<Mutex<ConnectionState>>,
    stream_poll_interval_ms: u64,
    max_events_per_poll: usize,
    slot_idle_advance_interval_ms: u64,
}

/// Admission at observation time. No variant proves continuity with a checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostgresSlotStatus {
    /// An idle, persistent pgoutput slot in the connected database.
    Compatible,
    /// No slot with the configured name.
    Missing,
    /// A physical replication slot cannot emit logical changes.
    Physical,
    /// The slot belongs to another database in the cluster.
    WrongDatabase,
    /// A logical decoder other than pgoutput owns the format.
    WrongPlugin,
    /// A session-scoped slot cannot retain progress across restarts.
    Temporary,
    /// Another session is using the slot.
    Active,
    /// A synchronized standby copy cannot decode until promotion.
    SyncedStandby,
    /// PostgreSQL invalidated the slot.
    Invalidated,
}

/// Local failover evidence. Neither endpoint can prove the other is ready.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostgresFailoverStatus {
    /// This server predates failover slots.
    Unsupported,
    /// The logical slot lacks the requested failover flag.
    Disabled,
    /// No physical slots are listed for synchronization.
    Unlisted,
    /// At least one listed physical slot is absent, inactive or cannot retain WAL.
    PhysicalUnready,
    /// Every listed physical slot is active and retaining WAL on this primary.
    PrimaryConfigured,
    /// The standby lacks automatic synchronization, feedback or a primary slot.
    SyncOff,
    /// The standby has no healthy persistent synchronized copy.
    StandbyUnready,
    /// The local copy is synchronized with no observed skip or invalidation.
    StandbySynced,
    /// The necessary metadata could not be verified.
    Unknown,
}

/// Independent catalog observations. A failed query leaves its field unknown.
/// Observations cannot prove slot continuity or future publication membership.
#[derive(Debug, Default, Clone, Copy)]
#[non_exhaustive]
pub struct PostgresPrerequisites {
    /// The role has `REPLICATION`, is a superuser, or is a member of `rds_replication`.
    pub replication: Option<bool>,
    /// Configured publication exists in this database.
    pub publication: Option<bool>,
    /// Current stream selection. Absent for missing publications or incomplete evidence.
    pub coverage: Option<PostgresPublicationCoverage>,
    /// Slot binding and availability. None means catalog evidence was unavailable.
    pub slot: Option<PostgresSlotStatus>,
    /// Whether this endpoint was in recovery when its WAL settings were read.
    pub recovery: Option<bool>,
    /// Local synchronization evidence if failover was requested or observed.
    pub failover: Option<PostgresFailoverStatus>,
    /// Primary capability or effective upstream WAL on PostgreSQL 19+ standbys.
    pub wal: Option<bool>,
}

impl PostgresConnection {
    /// Inspect live prerequisites on a separate SQL connection without creating a slot.
    /// Uses the configured connection timeout as the budget for the entire check.
    ///
    /// # Errors
    /// Returns an error if configuration validation or connection establishment fails.
    pub async fn prerequisites(&self) -> Result<PostgresPrerequisites> {
        self.prerequisites_with_timeout(
            std::time::Duration::from_secs(self.config.conn_timeout_secs),
            &[],
        )
        .await
    }

    /// Check exact startup snapshot references and live prerequisites within one budget. A slow publication scan leaves
    /// completed role, slot and WAL observations intact. No partial counts are returned.
    ///
    /// # Errors
    /// Returns an error if configuration validation or connection establishment fails.
    pub async fn prerequisites_with_timeout(
        &self,
        budget: std::time::Duration,
        snapshots: &[String],
    ) -> Result<PostgresPrerequisites> {
        self.prerequisites_observing_tables(budget, snapshots, |_, _| {})
            .await
    }

    /// Visit selected schema and table names during the same catalog scan.
    /// Keep the callback nonblocking and discard its provisional results unless
    /// the returned [coverage](PostgresPrerequisites::coverage) is present.
    ///
    /// # Errors
    /// Returns an error if configuration validation or connection establishment fails.
    pub async fn prerequisites_observing_tables(
        &self,
        budget: std::time::Duration,
        snapshots: &[String],
        mut selected: impl FnMut(&str, &str),
    ) -> Result<PostgresPrerequisites> {
        self.config.validate()?;
        let deadline = tokio::time::Instant::now()
            .checked_add(budget)
            .ok_or_else(|| Error::ConfigError("invalid diagnostic timeout".into()))?;
        let (client, connection) = tokio::time::timeout_at(deadline, self.open_client())
            .await
            .map_err(|_| Error::SourceError("postgres diagnostic connection timed out".into()))??;
        let mut result = PostgresPrerequisites::default();
        let _ = tokio::time::timeout_at(deadline, async {
            validation::observe(&self.config, &client, &mut result).await;
            if result.publication == Some(true) {
                result.coverage =
                    publication::observe(&self.config, &client, snapshots, &mut selected)
                        .await
                        .ok();
            }
        })
        .await;
        connection.abort();
        Ok(result)
    }

    /// Build a connection from configuration. Does not connect; call `connect()`.
    pub fn new(config: PostgresSourceConfig) -> Self {
        let stream_poll_interval_ms = config.stream_poll_interval_ms.max(1);
        let max_events_per_poll = config.max_events_per_poll.max(1);
        let slot_idle_advance_interval_ms = config.slot_idle_advance_interval_ms;
        Self {
            config,
            logger: StructuredLogger::new("postgres"),
            state: Arc::new(Mutex::new(ConnectionState::default())),
            stream_poll_interval_ms,
            max_events_per_poll,
            slot_idle_advance_interval_ms,
        }
    }

    /// Build a connection with a caller-supplied structured logger.
    pub fn with_logger(config: PostgresSourceConfig, logger: StructuredLogger) -> Self {
        let stream_poll_interval_ms = config.stream_poll_interval_ms.max(1);
        let max_events_per_poll = config.max_events_per_poll.max(1);
        let slot_idle_advance_interval_ms = config.slot_idle_advance_interval_ms;
        Self {
            config,
            logger,
            state: Arc::new(Mutex::new(ConnectionState::default())),
            stream_poll_interval_ms,
            max_events_per_poll,
            slot_idle_advance_interval_ms,
        }
    }

    /// Establish the connection and validate the server-side prerequisites.
    ///
    /// Validation is the point: several PostgreSQL misconfigurations cause **silent**
    /// wrong results rather than errors, so they are rejected here with a remedy in the
    /// message. Connecting an already-connected source returns a state error.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SourceError`] for connection
    /// failures, or [`Error::Unrecoverable`] when the
    /// replication slot is missing and auto-creation is not enabled.
    pub async fn connect(&self) -> Result<()> {
        self.config.validate()?;
        crate::source::warn_on_schema_agnostic_include_entries(
            "postgres",
            &self.config.table_include_list,
        );
        {
            let state = self.state.lock().await;
            if state.client.is_some() {
                return Err(Error::StateError(
                    "postgres connection already established".into(),
                ));
            }
        }

        self.config.transport.warn_if_insecure("postgres");
        let (client, connection_task) = self.open_client().await?;
        let slot_created = self.validate_connected_client(&client).await?;
        let client = Arc::new(client);
        let heartbeat_task = self.start_heartbeat(client.clone());
        {
            let mut state = self.state.lock().await;
            state.client = Some(client);
            state.slot_created |= slot_created;
            state.connection_task = Some(connection_task);
            state.heartbeat_task = Some(heartbeat_task);
        }
        self.logger.source_connected();
        Ok(())
    }

    /// A SQL connection over the configured transport, not yet validated or registered.
    pub(super) async fn open_client(&self) -> Result<(Client, tokio::task::JoinHandle<()>)> {
        config::open_client(&self.config).await
    }

    /// Close the connection. Safe to call when already closed.
    pub async fn close(&self) {
        let mut state = self.state.lock().await;
        if let Some(handle) = state.heartbeat_task.take() {
            handle.abort();
        }
        if let Some(handle) = state.connection_task.take() {
            handle.abort();
        }
        state.client = None;
        self.logger.source_disconnected();
    }

    /// Whether a connection is currently established.
    pub async fn is_connected(&self) -> bool {
        self.state.lock().await.client.is_some()
    }

    async fn start_snapshot_internal(&mut self, tables: &[&str]) -> Result<PostgresSnapshotHandle> {
        start_postgres_snapshot_internal(self, tables).await
    }

    /// Resume a bulk snapshot from a persisted snapshot checkpoint.
    pub async fn start_snapshot_from_checkpoint(
        &mut self,
        tables: &[&str],
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn SnapshotHandle>> {
        start_postgres_snapshot_from_checkpoint(self, tables, resume_from).await
    }

    /// Start an incremental (non-blocking) snapshot using the DBLog watermark pattern.
    ///
    /// Unlike `start_snapshot`, this method:
    /// - Does **not** pause the replication stream.
    /// - Does **not** hold a `REPEATABLE READ` transaction.
    /// - Reads the table in small chunks (keyset-paginated, `READ COMMITTED`).
    /// - For each chunk, captures a low/high watermark LSN and uses the replication
    ///   stream to detect concurrent writes, suppressing stale chunk rows.
    ///
    /// The returned `StreamHandle` interleaves snapshot `Read` events with live
    /// replication events.  Once all tables are exhausted it acts as a pure
    /// stream delegate.
    ///
    /// `resume_from` is forwarded to `start_stream` to resume from a saved
    /// checkpoint offset.
    pub async fn start_incremental_snapshot(
        &mut self,
        config: IncrementalSnapshotConfig,
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn StreamHandle>> {
        let client = {
            let state = self.state.lock().await;
            state.client.clone().ok_or_else(|| {
                Error::StateError(
                    "postgres connection must be established before starting an incremental snapshot".into(),
                )
            })?
        };
        let resume_state = crate::source::incremental_snapshot_state_from_offset(resume_from);
        let inner = start_postgres_stream(self, resume_from).await?;
        let source_name = self.source_type().to_string();
        let handle =
            incremental_snapshot::start(inner, client, config, source_name, resume_state).await?;
        Ok(Box::new(handle))
    }

    async fn validate_connected_client(&self, client: &Client) -> Result<bool> {
        validate_connected_postgres_client(&self.config, client).await
    }

    fn start_heartbeat(&self, client: Arc<Client>) -> JoinHandle<()> {
        let logger = self.logger.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(HEARTBEAT_SECS));
            loop {
                interval.tick().await;
                if let Err(error) = client.simple_query("SELECT 1").await.map_err(PgError::from) {
                    logger.connection_error(&format!("heartbeat query failed: {error}"));
                    break;
                }
            }
        })
    }
}

impl Drop for PostgresConnection {
    fn drop(&mut self) {
        if let Ok(mut state) = self.state.try_lock() {
            if let Some(handle) = state.heartbeat_task.take() {
                handle.abort();
            }
            if let Some(handle) = state.connection_task.take() {
                handle.abort();
            }
        }
    }
}

#[async_trait]
impl Source for PostgresConnection {
    // The trait's defaults are no-ops, so without these a connector held as
    // `Box<dyn Source>` — registered with `register_source`, or wrapped — never connected.
    async fn connect(&self) -> Result<()> {
        PostgresConnection::connect(self).await
    }

    async fn close(&self) {
        PostgresConnection::close(self).await
    }

    async fn start_snapshot(&mut self, tables: &[&str]) -> Result<Box<dyn SnapshotHandle>> {
        Ok(Box::new(self.start_snapshot_internal(tables).await?))
    }

    async fn start_stream(
        &mut self,
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn StreamHandle>> {
        start_postgres_stream(self, resume_from).await
    }

    async fn perform_handoff(
        &mut self,
        snapshot: &mut dyn SnapshotHandle,
        stream: &mut dyn StreamHandle,
    ) -> Result<HandoffResult> {
        let (snapshot_watermark, stream_watermark) = {
            let state = self.state.lock().await;
            let snapshot_watermark = state.snapshot_watermark.ok_or_else(|| {
                Error::StateError(
                    "postgres perform_handoff requires start_snapshot to have been called first"
                        .into(),
                )
            })?;
            let stream_watermark = state.stream_start_watermark.ok_or_else(|| {
                Error::StateError(
                    "postgres perform_handoff requires start_stream to have been called first"
                        .into(),
                )
            })?;
            (snapshot_watermark, stream_watermark)
        };

        let snapshot_end = snapshot.finish().await?.snapshot_end_ts;
        stream.confirm_lsn(snapshot_watermark).await?;
        let handoff = PostgresHandoff {
            snapshot_watermark,
            stream_watermark,
            handoff_complete: true,
        };

        tracing::info!(
            target: "rustcdc::source::postgres",
            snapshot_watermark = handoff.snapshot_watermark,
            stream_watermark = handoff.stream_watermark,
            stream_watermark_gap = handoff.stream_watermark_gap(),
            "postgres snapshot-to-stream handoff completed",
        );

        postgres_handoff_result(
            Some(snapshot_end),
            Some(handoff.snapshot_watermark),
            Some(handoff.stream_watermark),
        )
    }

    fn source_type(&self) -> &str {
        PostgresSourceConfig::source_type()
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            snapshot: true,
            snapshot_checkpoint_resume: true,
            handoff: true,
            ddl_capture: true,
            // heartbeat = false: the SELECT 1 keepalive prevents TCP idle-timeout
            // but does NOT send a pgoutput StandbyStatusUpdate to the primary.
            // WAL keepalive is handled instead by the idle_advance mechanism
            // (slot_idle_advance_interval_ms) which periodically calls
            // pg_replication_slot_advance(pg_current_wal_lsn()).
            heartbeat: false,
            tls: cfg!(feature = "tls"),
            schema_introspection: true,
            truncate: true,
            incremental_snapshot: true,
        }
    }
}

#[async_trait]
impl SnapshotHandle for PostgresSnapshotHandle {
    async fn next_chunk(&mut self, chunk_size: usize) -> Result<Vec<Event>> {
        next_postgres_snapshot_chunk(self, chunk_size).await
    }

    async fn checkpoint(
        &self,
        checkpoint: &mut dyn crate::checkpoint::Checkpoint,
        committed_event_count: u64,
    ) -> Result<()> {
        checkpoint_postgres_snapshot(self, checkpoint, committed_event_count).await
    }

    async fn finish(&mut self) -> Result<crate::source::SnapshotEnd> {
        finish_postgres_snapshot(self).await
    }

    fn stream_start(&self) -> Option<Box<dyn Offset>> {
        Some(Box::new(PostgresOffset::new(
            self.snapshot_watermark,
            self.slot_name.clone()?,
        )))
    }
}

#[async_trait]
impl StreamHandle for PostgresStreamHandle {
    async fn next_events(&mut self, timeout_ms: u64) -> Result<Vec<Event>> {
        if self.stream.replication_status != StreamState::Streaming {
            return Err(Error::StateError(
                "postgres stream polling requested while stream is not running".into(),
            ));
        }

        if self.interrupted {
            return Err(Error::SourceError(
                "a poll of this postgres stream ended while it was decoding, so changes it had \
                 read were not delivered. Restart the stream from the last checkpoint"
                    .into(),
            ));
        }

        let started = std::time::Instant::now();
        let timeout = Duration::from_millis(timeout_ms);

        // A poll that returns events ends before the sample below, so a stream that always has
        // some would never take one. Here nothing has been read that an error could lose.
        if self.events_polled > 0 {
            self.sample_slot_if_due().await?;
        }

        loop {
            // What this budget means depends on the transport; see
            // `PgOutputMessageProvider::waits_for_data`.
            //
            // A query-based provider gets the backstop, because for it the value is a
            // ceiling on server-side work and shrinking it as the outer budget drains just
            // provokes spurious timeouts and a shrinking decode window.
            //
            // A provider that blocks on a socket gets the caller's **remaining** budget,
            // because for it the value is dead time on an idle stream. Handing it the 30 s
            // backstop made `next_events(250)` block for up to 30 s — the elapsed-time check
            // below cannot help, since it only runs once the provider has already returned.
            let poll_timeout = if self.provider.waits_for_data() {
                timeout.saturating_sub(started.elapsed())
            } else {
                Duration::from_millis(DEFAULT_POLL_BACKSTOP_MS)
            };
            // A zero budget still gets one attempt at whatever is already buffered, so a
            // caller passing `timeout_ms = 0` polls without blocking rather than not at all.
            let poll_timeout = poll_timeout.min(Duration::from_millis(DEFAULT_POLL_BACKSTOP_MS));

            let requested_window = self.peek_window;
            let poll_outcome = self
                .provider
                .poll_xlog_data(requested_window, poll_timeout)
                .await?;

            match &poll_outcome {
                decoder::PollOutcome::TimedOut => {
                    // Halve the window so the retry asks the server for strictly less work
                    // than the attempt that just failed. Repeated timeouts converge on a
                    // single change, which always decodes — so forward progress is
                    // guaranteed rather than merely likely.
                    let shrunk = (requested_window / 2).max(1);
                    if shrunk < self.peek_window {
                        tracing::warn!(
                            target: "rustcdc::source::postgres",
                            slot = %self.stream.slot_name,
                            previous_window = requested_window,
                            new_window = shrunk,
                            "postgres peek exceeded its budget; shrinking the decode window. \
                             The peek is non-consuming, so retrying the same window would \
                             repeat identical work and time out again — halting delivery \
                             while the changes sit unread in the WAL.",
                        );
                        self.peek_window = shrunk;
                    }
                }
                decoder::PollOutcome::Data(_) => {
                    // Recover toward the configured ceiling so a transient load spike does
                    // not permanently cap throughput.
                    if self.peek_window < self.max_events_per_poll {
                        self.peek_window = self
                            .peek_window
                            .saturating_mul(2)
                            .min(self.max_events_per_poll);
                    }
                }
            }
            // Only a *completed* poll that returned nothing proves the slot is caught
            // up. A timed-out poll means the opposite — there is more backlog than
            // could be decoded in the budget — so it must never reach the idle branch.
            let slot_is_caught_up = poll_outcome.is_caught_up();
            let xlog_data = poll_outcome.into_rows();
            let had_data = !xlog_data.is_empty();
            if had_data {
                // Got WAL data — reset the idle advance timer so the interval is
                // measured from the last active period, not from the last call.
                self.last_idle_advance_at = Some(std::time::Instant::now());

                let lsn_before = self.stream.lsn_position;
                self.interrupted = true;
                let mut events = self.process_messages(xlog_data).await?;
                // Fill unchanged-TOAST holes before the batch leaves the connector, so
                // every downstream stage — transforms, the idempotency fingerprint, the
                // sink — sees one shape of event rather than two.
                if let Some(client) = self.reselect_client.clone()
                    && events.iter().any(|e| !e.unavailable_columns.is_empty())
                {
                    let stats = reselect::reselect_events(
                        &client,
                        &mut events,
                        &mut self.reselect_column_types,
                    )
                    .await;
                    if stats.columns_filled > 0 || stats.events_unresolved > 0 {
                        tracing::debug!(
                            target: "rustcdc::source::postgres",
                            events_filled = stats.events_filled,
                            columns_filled = stats.columns_filled,
                            events_unresolved = stats.events_unresolved,
                            "postgres reselected unchanged TOASTed values",
                        );
                    }
                }
                // Nothing awaits between here and the return, so the batch cannot be lost.
                self.interrupted = false;
                self.returned_position = self.resume_floor;
                if !events.is_empty() {
                    tracing::debug!(
                        target: "rustcdc::source::postgres",
                        count = events.len(),
                        lsn = self.stream.lsn_position,
                        "postgres stream events received",
                    );
                    return Ok(events);
                }
                // No user-visible events were produced (e.g. filtered-table transactions
                // or schema-only messages), but lsn_position may have advanced via a
                // COMMIT in process_messages.  If we leave the provider's confirmed_lsn
                // behind, pg_logical_slot_peek_binary_changes returns the exact same
                // batch on every subsequent poll — creating an infinite busy-poll loop.
                // Advance the slot now so the next peek starts past these rows.
                if self.stream.lsn_position > lsn_before {
                    self.provider.confirm_lsn(self.stream.lsn_position).await?;
                }
            }

            self.sample_slot_if_due().await?;

            if !had_data && slot_is_caught_up && self.slot_idle_advance_interval_ms > 0 {
                // The slot is provably caught up: the poll completed and returned no
                // rows. Periodically advance the replication slot to the current WAL
                // write position so PostgreSQL can reclaim WAL segments that would
                // otherwise accumulate indefinitely during aborted-transaction storms
                // or idle periods.
                //
                // Guarded on `slot_is_caught_up` because `idle_advance` jumps the slot
                // to `pg_current_wal_lsn()`, permanently discarding anything not yet
                // consumed. Running it after a timed-out poll would discard exactly the
                // backlog that caused the timeout — and because the peek re-decodes the
                // whole backlog each cycle, a stalled consumer makes timeouts *more*
                // likely, so the two defaults (30 s poll backstop, 30 s idle interval)
                // would otherwise turn downstream backpressure into silent WAL loss.
                let threshold =
                    std::time::Duration::from_millis(self.slot_idle_advance_interval_ms);
                let should_advance = self
                    .last_idle_advance_at
                    .map(|t| t.elapsed() >= threshold)
                    .unwrap_or(true);
                if should_advance {
                    let lag_bytes = self.provider.idle_advance().await?;
                    self.last_slot_lag_bytes = lag_bytes;
                    self.last_idle_advance_at = Some(std::time::Instant::now());
                }
            }

            if timeout_ms == 0 || started.elapsed() >= timeout {
                return Ok(Vec::new());
            }

            // Rows with no events are a transaction still open across polls: read on. The
            // streaming transport blocks on its socket and a peek returns whole
            // transactions, so this cannot spin.
            if had_data {
                continue;
            }

            let remaining = timeout.saturating_sub(started.elapsed());
            tokio::time::sleep(Duration::from_millis(
                self.stream_poll_interval_ms
                    .min(remaining.as_millis() as u64),
            ))
            .await;
        }
    }

    async fn save_position(
        &self,
        checkpoint: &mut dyn crate::checkpoint::Checkpoint,
    ) -> Result<()> {
        let offset = PostgresOffset::new(self.returned_position, self.stream.slot_name.clone());
        checkpoint.save(&offset, self.events_polled).await
    }

    fn position_offset(&self) -> Option<Box<dyn crate::core::Offset>> {
        Some(Box::new(PostgresOffset::new(
            self.returned_position,
            self.stream.slot_name.clone(),
        )))
    }

    fn resume_offset_for(&self, event: &Event) -> Option<String> {
        // A transaction is delivered in as many batches as it takes, and the runtime
        // checkpoints and confirms the slot after each. Only its **last** event may resume
        // from its end — `StreamHandle::resume_offset_for` explains why that position is the
        // one that skips it. An earlier event resuming from there would move both past rows
        // still in memory, and a crash before they were delivered would lose them for good.
        // Every other event resumes from `resume_floor` as it stood at the BEGIN: the
        // highest position already checkpointable, and before the commit record, so a restart
        // decodes the transaction again and `resume_within` says how much of it to drop.
        //
        // An event of a transaction still open — released before its commit because the
        // transaction outgrew the buffer — resumes from that same start: it cannot be the
        // last, which is held until the commit.
        let tx = event.transaction.as_ref()?;
        let Some(boundary) = self.tx_boundary(tx.tx_id) else {
            return (self.current_xid.map(u64::from) == Some(tx.tx_id))
                .then(|| parser::format_pg_lsn(self.current_tx_start));
        };
        let last_of_transaction = tx
            .total_events
            .is_some_and(|total| tx.event_index.saturating_add(1) >= total);
        Some(parser::format_pg_lsn(if last_of_transaction {
            boundary.end_lsn
        } else {
            boundary.start_lsn
        }))
    }

    fn resume_within(&self, event: &Event) -> Option<crate::checkpoint::TransactionResume> {
        let tx = event.transaction.as_ref()?;
        let layout = match self.tx_boundary(tx.tx_id) {
            Some(boundary) => {
                // The last event resumes after the commit; nothing to drop.
                if tx
                    .total_events
                    .is_some_and(|total| tx.event_index.saturating_add(1) >= total)
                {
                    return None;
                }
                boundary.layout.clone()
            }
            None if self.current_xid.map(u64::from) == Some(tx.tx_id) => self.tx_buffer.layout(),
            None => return None,
        };
        crate::source::transaction::resume_within(
            Some(tx.tx_id),
            &layout,
            tx.event_index,
            &self.capture_filter,
        )
    }

    async fn confirm_lsn(&mut self, lsn: u64) -> Result<()> {
        self.provider.confirm_lsn(lsn).await?;
        // Everything at or below the confirmed position is settled; the consumer can never
        // ask to resume before it again.
        self.committed_tx_ends
            .retain(|boundary| boundary.end_lsn > lsn);
        Ok(())
    }

    fn replication_slot_lag_bytes(&self) -> Option<u64> {
        // Return None before the first measurement so callers can distinguish
        // "not yet measured" from "measured and zero".
        if self.last_slot_lag_at.is_none() {
            None
        } else {
            Some(self.last_slot_lag_bytes)
        }
    }

    fn replication_slot_wal_status(&self) -> Option<crate::core::SlotWalStatus> {
        self.last_slot_state.as_ref()?.wal_status
    }

    fn replication_slot_safe_wal_size_bytes(&self) -> Option<i64> {
        self.last_slot_state.as_ref()?.safe_wal_size
    }

    fn replication_slot_decoding(&self) -> Option<crate::core::SlotDecodingStats> {
        self.last_slot_state.as_ref()?.decoding
    }

    fn streamed_transactions(&self) -> Option<crate::core::StreamedTransactions> {
        self.provider.streamed_transactions()
    }
}

impl Drop for PostgresStreamHandle {
    fn drop(&mut self) {
        self.stream.replication_status = StreamState::Stopped;
    }
}

fn parse_table_reference(table: &str) -> Result<(String, String)> {
    parser::parse_table_reference(table)
}

fn quote_pg_identifier(identifier: &str) -> String {
    parser::quote_pg_identifier(identifier)
}

fn qualified_table_name(schema: &str, table: &str) -> String {
    parser::qualified_table_name(schema, table)
}

async fn query_primary_key_columns_and_types(
    client: &Client,
    schema: &str,
    table: &str,
) -> Result<(Vec<String>, Vec<String>)> {
    query::query_primary_key_columns_and_types(client, schema, table).await
}

fn parse_pg_lsn(value: &str) -> Result<u64> {
    parser::parse_pg_lsn(value)
}

/// Format a u64 LSN as the PostgreSQL "HIGH/LOW" hex string expected by SQL queries.
fn format_pg_lsn(lsn: u64) -> String {
    parser::format_pg_lsn(lsn)
}

/// Convert a PostgreSQL microsecond timestamp (since 2000-01-01 UTC) to Unix milliseconds.
fn pg_timestamp_to_millis(pg_us: i64) -> u64 {
    parser::pg_timestamp_to_millis(pg_us)
}

fn decode_stream_resume_lsn(
    source_type: &str,
    configured_slot_name: &str,
    resume_from: &dyn Offset,
) -> Result<(u64, Option<crate::checkpoint::TransactionResume>)> {
    parser::decode_stream_resume_lsn(source_type, configured_slot_name, resume_from)
}

async fn reconcile_stream_resume_lsn_with_retry(
    client: &Client,
    checkpoint_lsn: u64,
    slot_name: &str,
    attempts: usize,
    retry_delay: Duration,
) -> Result<u64> {
    query::reconcile_stream_resume_lsn_with_retry(
        client,
        checkpoint_lsn,
        slot_name,
        attempts,
        retry_delay,
    )
    .await
}

async fn query_slot_confirmed_lsn(client: &Client, slot_name: &str) -> Result<u64> {
    query::query_slot_confirmed_lsn(client, slot_name).await
}

async fn run_connection_task<S>(connection: Connection<Socket, S>)
where
    S: tokio_postgres::tls::TlsStream + Send + Unpin + 'static,
{
    if let Err(error) = connection.await {
        tracing::warn!(target: "rustcdc::source::postgres", %error, "postgres connection task ended with error");
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use async_trait::async_trait;
    use tokio::sync::Mutex;

    use crate::checkpoint::{Checkpoint, InMemoryCheckpoint, PostgresOffset};
    use crate::core::{BeforeImage, Event, RowWrite};
    use crate::source::{SnapshotHandle, Source, StreamHandle};

    use super::PostgresSourceConfig;
    use super::decoder::{
        PgOutputMessage, PgOutputXLogData, PgValue, PollOutcome, decode_pgoutput_message,
    };
    use super::validation::{ValidationBackend, validate_with_backend};
    use super::{
        MAX_EVENTS_PER_POLL, PgOutputMessageProvider, PostgresConnection, PostgresSnapshotHandle,
        PostgresStream, PostgresStreamHandle, STREAM_POLL_INTERVAL_MS, StreamState, TableSnapshot,
        TableSnapshotState,
    };
    use crate::{SecretString, core::TransportConfig};

    // ─── Validation backend mock ─────────────────────────────────────────────

    #[derive(Default)]
    struct MockValidationBackend {
        slot_exists: bool,
        create_slot_result: Option<crate::core::Error>,
        publication_exists: bool,
        has_replication_privilege: bool,
        create_called: Arc<AtomicBool>,
        /// Records the `failover` argument the connector passed to slot creation.
        create_failover: Arc<AtomicBool>,
        slot_state: Option<super::parser::SlotState>,
        server_major: Option<u32>,
    }

    #[async_trait]
    impl ValidationBackend for MockValidationBackend {
        async fn inspect_slot(
            &self,
            _slot_name: &str,
        ) -> crate::core::Result<super::validation::SlotInspection> {
            use super::PostgresSlotStatus;
            Ok(super::validation::SlotInspection {
                binding: if self.slot_exists {
                    PostgresSlotStatus::Compatible
                } else {
                    PostgresSlotStatus::Missing
                },
                state: self.slot_state.clone().unwrap_or_default(),
                failover: false,
                sync_skipped: false,
            })
        }

        async fn create_replication_slot(
            &self,
            _slot_name: &str,
            failover: bool,
        ) -> crate::core::Result<()> {
            self.create_failover.store(failover, Ordering::Relaxed);
            self.create_called.store(true, Ordering::Relaxed);
            if let Some(error) = &self.create_slot_result {
                return Err(crate::core::Error::SourceError(error.to_string()));
            }
            Ok(())
        }

        async fn publication_exists(&self, _publication_name: &str) -> crate::core::Result<bool> {
            Ok(self.publication_exists)
        }

        async fn has_replication_privilege(&self) -> crate::core::Result<bool> {
            Ok(self.has_replication_privilege)
        }

        async fn server_major(&self) -> crate::core::Result<Option<u32>> {
            Ok(self.server_major)
        }
    }

    // ─── Pgoutput message provider mock ──────────────────────────────────────

    struct MockPgOutputProvider {
        batches: VecDeque<Vec<PgOutputXLogData>>,
        confirmed_lsn: Arc<Mutex<u64>>,
    }

    impl MockPgOutputProvider {
        fn new(batches: Vec<Vec<PgOutputXLogData>>) -> Self {
            Self {
                batches: batches.into_iter().collect(),
                confirmed_lsn: Arc::new(Mutex::new(0)),
            }
        }
    }

    #[async_trait]
    impl PgOutputMessageProvider for MockPgOutputProvider {
        async fn poll_xlog_data(
            &mut self,
            _max: usize,
            _poll_timeout: std::time::Duration,
        ) -> crate::core::Result<PollOutcome> {
            Ok(PollOutcome::Data(
                self.batches.pop_front().unwrap_or_default(),
            ))
        }

        async fn confirm_lsn(&mut self, lsn: u64) -> crate::core::Result<()> {
            *self.confirmed_lsn.lock().await = lsn;
            Ok(())
        }
    }

    /// Provider that models a server too loaded to decode the requested window.
    ///
    /// `pg_logical_slot_peek_binary_changes` is **non-consuming**: it re-decodes the whole
    /// un-acked backlog on every call. So a peek that exceeds its `statement_timeout` is
    /// not a transient hiccup — the identical work is retried next poll and times out
    /// again. Asking for the same window forever is a livelock.
    /// A provider that behaves like a push transport: it blocks for the whole budget and
    /// then reports an empty, caught-up poll.
    struct BlockingProvider {
        /// Longest budget any single poll was handed.
        longest_budget_ms: Arc<Mutex<u64>>,
    }

    #[async_trait]
    impl PgOutputMessageProvider for BlockingProvider {
        async fn poll_xlog_data(
            &mut self,
            _max: usize,
            poll_timeout: std::time::Duration,
        ) -> crate::core::Result<PollOutcome> {
            {
                let mut longest = self.longest_budget_ms.lock().await;
                *longest = (*longest).max(poll_timeout.as_millis() as u64);
            }
            tokio::time::sleep(poll_timeout).await;
            Ok(PollOutcome::Data(Vec::new()))
        }

        fn waits_for_data(&self) -> bool {
            true
        }

        async fn confirm_lsn(&mut self, _lsn: u64) -> crate::core::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_waiting_provider_is_never_handed_more_than_the_callers_budget() {
        // Regression: the poll budget was always the 30 s backstop, on the reasoning that it
        // is a *work ceiling* and the outer `timeout_ms` is enforced by an elapsed-time check
        // afterwards. That holds for a query-based transport, which returns as soon as it has
        // rows. It is badly wrong for a transport that blocks on a socket: the elapsed check
        // only runs once the provider has returned, so `next_events(250)` blocked for up to
        // 30 s per empty poll. Against a live server that turned a 4-second incremental
        // snapshot into a 300-second one.
        let longest_budget_ms = Arc::new(Mutex::new(0_u64));
        let provider = BlockingProvider {
            longest_budget_ms: Arc::clone(&longest_budget_ms),
        };

        let mut handle = PostgresStreamHandle::new(
            "postgres".into(),
            PostgresStream {
                slot_name: "slot".into(),
                publication_name: "pub".into(),
                lsn_position: 0,
                replication_status: StreamState::Streaming,
            },
            Box::new(provider),
            1_000,
            1,
            0,
            Vec::new(),
            Vec::new(),
            std::collections::HashMap::new(),
            crate::source::schema_catalog::CatalogSchemas::new(),
            None,
        );

        let started = std::time::Instant::now();
        let events = handle.next_events(250).await.expect("poll completes");
        let elapsed = started.elapsed();

        assert!(events.is_empty());
        let longest = *longest_budget_ms.lock().await;
        assert!(
            longest <= 250,
            "a waiting provider must never be handed more than the caller asked for; got \
             {longest}ms for a 250ms budget"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "the call must respect its budget rather than the 30s backstop; took {elapsed:?}"
        );
    }

    struct SaturatedProvider {
        /// Largest window this server can decode inside the budget.
        max_decodable: usize,
        batches: VecDeque<Vec<PgOutputXLogData>>,
        timeouts: Arc<Mutex<usize>>,
        smallest_window_seen: Arc<Mutex<usize>>,
    }

    #[async_trait]
    impl PgOutputMessageProvider for SaturatedProvider {
        async fn poll_xlog_data(
            &mut self,
            max: usize,
            _poll_timeout: std::time::Duration,
        ) -> crate::core::Result<PollOutcome> {
            {
                let mut smallest = self.smallest_window_seen.lock().await;
                *smallest = (*smallest).min(max);
            }
            if max > self.max_decodable {
                *self.timeouts.lock().await += 1;
                return Ok(PollOutcome::TimedOut);
            }
            Ok(PollOutcome::Data(
                self.batches.pop_front().unwrap_or_default(),
            ))
        }

        async fn confirm_lsn(&mut self, _lsn: u64) -> crate::core::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_peek_that_times_out_shrinks_its_window_until_it_makes_progress() {
        // The failure this reproduces: under load the peek exceeds its budget, the
        // connector retries the *same* oversized window, and the pipeline stops
        // delivering permanently — events that exist in the WAL are never surfaced.
        let timeouts = Arc::new(Mutex::new(0usize));
        let smallest_window_seen = Arc::new(Mutex::new(usize::MAX));
        let provider = SaturatedProvider {
            // Only a tiny window decodes in time — the server is badly saturated.
            max_decodable: 4,
            batches: vec![vec![
                xlog(
                    800,
                    build_relation(999, "public", "users", &[("id", true), ("name", false)]),
                ),
                xlog(800, build_begin(1000, 0, 7)),
                xlog(900, build_insert(999, &[Some("1"), Some("row")])),
                xlog(1000, build_commit(900, 1100, 0)),
            ]]
            .into_iter()
            .collect(),
            timeouts: Arc::clone(&timeouts),
            smallest_window_seen: Arc::clone(&smallest_window_seen),
        };

        let mut handle = PostgresStreamHandle::new(
            "postgres".into(),
            PostgresStream {
                slot_name: "slot".into(),
                publication_name: "pub".into(),
                lsn_position: 0,
                replication_status: StreamState::Streaming,
            },
            Box::new(provider),
            // Far larger than the server can decode: every peek at this size times out.
            1_000,
            1,
            0,
            Vec::new(),
            Vec::new(),
            std::collections::HashMap::new(),
            crate::source::schema_catalog::CatalogSchemas::new(),
            None,
        );
        let events = handle
            .next_events(2_000)
            .await
            .expect("polling must not error");

        assert!(
            *timeouts.lock().await > 0,
            "the test must actually exercise the timeout path"
        );
        assert!(
            *smallest_window_seen.lock().await <= 4,
            "the connector must shrink the peek window after a timeout; it stayed at {} \
             and would retry the same impossible decode forever",
            *smallest_window_seen.lock().await
        );
        assert_eq!(
            rows_only(events).len(),
            1,
            "once the window is small enough to decode, the pending event must be delivered"
        );
    }

    #[tokio::test]
    async fn the_peek_window_recovers_after_the_pressure_passes() {
        // Shrinking must not be permanent: a transient load spike would otherwise cap
        // throughput for the rest of the process's life.
        let timeouts = Arc::new(Mutex::new(0usize));
        let smallest = Arc::new(Mutex::new(usize::MAX));
        let provider = SaturatedProvider {
            max_decodable: usize::MAX, // server is healthy
            batches: VecDeque::new(),
            timeouts: Arc::clone(&timeouts),
            smallest_window_seen: Arc::clone(&smallest),
        };
        let mut handle = PostgresStreamHandle::new(
            "postgres".into(),
            PostgresStream {
                slot_name: "slot".into(),
                publication_name: "pub".into(),
                lsn_position: 0,
                replication_status: StreamState::Streaming,
            },
            Box::new(provider),
            1_000,
            1,
            0,
            Vec::new(),
            Vec::new(),
            std::collections::HashMap::new(),
            crate::source::schema_catalog::CatalogSchemas::new(),
            None,
        );

        // Simulate having shrunk hard during an earlier spike.
        handle.peek_window = 1;
        let _ = handle.next_events(10).await.expect("poll");

        assert!(
            handle.peek_window > 1,
            "a successful poll must widen the window again, got {}",
            handle.peek_window
        );
        assert!(
            handle.peek_window <= 1_000,
            "recovery must not exceed the configured max_events_per_poll, got {}",
            handle.peek_window
        );
    }

    #[test]
    fn default_config_prefers_tls_when_available() {
        let config = PostgresSourceConfig::default();
        assert!(config.transport.is_tls());
    }

    // ─── Binary message builders ──────────────────────────────────────────────

    fn build_begin(final_lsn: u64, timestamp_us: i64, xid: u32) -> Vec<u8> {
        let mut buf = vec![b'B'];
        buf.extend_from_slice(&final_lsn.to_be_bytes());
        buf.extend_from_slice(&timestamp_us.to_be_bytes());
        buf.extend_from_slice(&xid.to_be_bytes());
        buf
    }

    fn build_commit(commit_lsn: u64, end_lsn: u64, timestamp_us: i64) -> Vec<u8> {
        let mut buf = vec![b'C', 0u8]; // flags = 0
        buf.extend_from_slice(&commit_lsn.to_be_bytes());
        buf.extend_from_slice(&end_lsn.to_be_bytes());
        buf.extend_from_slice(&timestamp_us.to_be_bytes());
        buf
    }

    /// A pgoutput `Message` (`M`) as the server frames it under `proto_version '1'`.
    ///
    /// No transaction id: pgoutput prefixes one only for a *streamed* transaction, which
    /// exists from v2. Building one here would pin a framing this connector refuses.
    fn build_logical_message(
        transactional: bool,
        lsn: u64,
        prefix: &str,
        content: &[u8],
    ) -> Vec<u8> {
        let mut buf = vec![b'M'];
        buf.push(u8::from(transactional));
        buf.extend_from_slice(&lsn.to_be_bytes());
        buf.extend_from_slice(prefix.as_bytes());
        buf.push(0);
        buf.extend_from_slice(&(content.len() as i32).to_be_bytes());
        buf.extend_from_slice(content);
        buf
    }

    fn build_relation(oid: u32, ns: &str, name: &str, cols: &[(&str, bool)]) -> Vec<u8> {
        build_relation_with_identity(oid, ns, name, cols, b'd')
    }

    fn build_relation_with_identity(
        oid: u32,
        ns: &str,
        name: &str,
        cols: &[(&str, bool)],
        replica_identity: u8,
    ) -> Vec<u8> {
        let mut buf = vec![b'R'];
        buf.extend_from_slice(&oid.to_be_bytes());
        buf.extend_from_slice(ns.as_bytes());
        buf.push(0);
        buf.extend_from_slice(name.as_bytes());
        buf.push(0);
        buf.push(replica_identity);
        let num: u16 = cols.len() as u16;
        buf.extend_from_slice(&num.to_be_bytes());
        for (col, is_key) in cols {
            buf.push(u8::from(*is_key));
            buf.extend_from_slice(col.as_bytes());
            buf.push(0);
            buf.extend_from_slice(&23u32.to_be_bytes()); // int4 OID
            buf.extend_from_slice(&(-1i32).to_be_bytes()); // atttypmod = -1
        }
        buf
    }

    fn append_tuple_data(buf: &mut Vec<u8>, values: &[Option<&str>]) {
        buf.extend_from_slice(&(values.len() as u16).to_be_bytes());
        for val in values {
            match val {
                None => buf.push(b'n'),
                Some(s) => {
                    buf.push(b't');
                    buf.extend_from_slice(&(s.len() as i32).to_be_bytes());
                    buf.extend_from_slice(s.as_bytes());
                }
            }
        }
    }

    /// Tuple builder that can emit the pgoutput `'u'` unchanged-TOAST placeholder.
    ///
    /// `None` → SQL NULL (`'n'`), `Some(None)` → unchanged TOAST (`'u'`),
    /// `Some(Some(text))` → a value (`'t'`).
    fn append_tuple_data_with_toast(buf: &mut Vec<u8>, values: &[Option<Option<&str>>]) {
        buf.extend_from_slice(&(values.len() as u16).to_be_bytes());
        for val in values {
            match val {
                None => buf.push(b'n'),
                Some(None) => buf.push(b'u'),
                Some(Some(s)) => {
                    buf.push(b't');
                    buf.extend_from_slice(&(s.len() as i32).to_be_bytes());
                    buf.extend_from_slice(s.as_bytes());
                }
            }
        }
    }

    fn build_update_with_toast(oid: u32, new: &[Option<Option<&str>>]) -> Vec<u8> {
        let mut buf = vec![b'U'];
        buf.extend_from_slice(&oid.to_be_bytes());
        buf.push(b'N');
        append_tuple_data_with_toast(&mut buf, new);
        buf
    }

    /// An UPDATE under `REPLICA IDENTITY FULL` (`'O'` old tuple) where either tuple can
    /// carry the `'u'` unchanged-TOAST placeholder.
    fn build_full_update_with_toast(
        oid: u32,
        old: &[Option<Option<&str>>],
        new: &[Option<Option<&str>>],
    ) -> Vec<u8> {
        let mut buf = vec![b'U'];
        buf.extend_from_slice(&oid.to_be_bytes());
        buf.push(b'O');
        append_tuple_data_with_toast(&mut buf, old);
        buf.push(b'N');
        append_tuple_data_with_toast(&mut buf, new);
        buf
    }

    fn build_insert(oid: u32, values: &[Option<&str>]) -> Vec<u8> {
        let mut buf = vec![b'I'];
        buf.extend_from_slice(&oid.to_be_bytes());
        buf.push(b'N');
        append_tuple_data(&mut buf, values);
        buf
    }

    fn build_update(oid: u32, old: Option<&[Option<&str>]>, new: &[Option<&str>]) -> Vec<u8> {
        let mut buf = vec![b'U'];
        buf.extend_from_slice(&oid.to_be_bytes());
        if let Some(old_vals) = old {
            buf.push(b'O');
            append_tuple_data(&mut buf, old_vals);
        }
        buf.push(b'N');
        append_tuple_data(&mut buf, new);
        buf
    }

    fn build_delete(oid: u32, key: &[Option<&str>]) -> Vec<u8> {
        let mut buf = vec![b'D'];
        buf.extend_from_slice(&oid.to_be_bytes());
        buf.push(b'K');
        append_tuple_data(&mut buf, key);
        buf
    }

    fn xlog(lsn: u64, data: Vec<u8>) -> PgOutputXLogData {
        PgOutputXLogData { lsn, data }
    }

    /// Row events only, with the schema-change events a changed `RELATION` emits filtered out.
    fn rows_only(events: Vec<crate::core::Event>) -> Vec<crate::core::Event> {
        events
            .into_iter()
            .filter(|event| !event.op.is_schema_change())
            .collect()
    }

    /// Only a transaction's **last** event may resume from its end.
    ///
    /// The runtime checkpoints after every delivered batch, and a transaction larger than
    /// one batch is delivered in several. If an earlier event of it resumed from the
    /// transaction's end, the first batch's commit would confirm the slot past rows still
    /// in memory, and a crash before the rest were delivered would lose them for good.
    /// Every other event resumes from the last committed end read before its
    /// BEGIN: never behind an earlier checkpoint, and inside the transaction's range, so a
    /// restart replays all of it.
    #[tokio::test]
    async fn only_the_last_event_of_a_transaction_resumes_from_its_end() {
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(100, build_relation(16384, "public", "t", &[("id", true)])),
            xlog(200, build_begin(900, 0, 7)),
            xlog(300, build_insert(16384, &[Some("1")])),
            xlog(400, build_insert(16384, &[Some("2")])),
            xlog(500, build_insert(16384, &[Some("3")])),
            xlog(900, build_commit(900, 950, 0)),
            xlog(1000, build_begin(1200, 0, 8)),
            xlog(1100, build_insert(16384, &[Some("4")])),
            xlog(1150, build_insert(16384, &[Some("5")])),
            xlog(1200, build_commit(1200, 1250, 0)),
        ]]);
        let mut handle = make_stream_handle(50, provider);
        let events = rows_only(handle.next_events(100).await.unwrap());
        let resumes: Vec<String> = events
            .iter()
            .map(|event| {
                handle
                    .resume_offset_for(event)
                    .expect("a stream event resumes")
            })
            .collect();

        let lsn = |value: u64| super::parser::format_pg_lsn(value);
        assert_eq!(
            resumes,
            vec![
                // Transaction 7: from before its BEGIN (the stream's start), then its end.
                lsn(50),
                lsn(50),
                lsn(950),
                // Transaction 8: from transaction 7's end, then its own end.
                lsn(950),
                lsn(1250),
            ],
            "a batch cut inside a transaction must not resume past it"
        );
    }

    /// The bounded transaction buffer and the in-transaction resume: what an open
    /// transaction larger than `transaction_buffer_bytes` does, and where a restart inside one
    /// picks up.
    mod transaction_buffer_tests {
        use super::*;

        const OID: u32 = 16384;
        /// About two of these tests' events: each estimates at roughly 160 bytes.
        const SMALL_LIMIT: u64 = 400;

        fn relation() -> PgOutputXLogData {
            xlog(100, build_relation(OID, "public", "t", &[("id", true)]))
        }

        /// BEGIN and six inserts of transaction `xid`, with no COMMIT yet.
        fn open_transaction_of(xid: u32) -> Vec<PgOutputXLogData> {
            let mut frames = vec![relation(), xlog(200, build_begin(900, 0, xid))];
            for id in 1..=6u64 {
                let value = id.to_string();
                frames.push(xlog(
                    200 + id * 10,
                    build_insert(OID, &[Some(value.as_str())]),
                ));
            }
            frames
        }

        fn open_transaction() -> Vec<PgOutputXLogData> {
            open_transaction_of(7)
        }

        fn commit() -> Vec<PgOutputXLogData> {
            vec![xlog(900, build_commit(900, 950, 0))]
        }

        fn ids(events: &[crate::core::Event]) -> Vec<String> {
            events
                .iter()
                .map(|event| event.after.as_ref().expect("a row")["id"].to_string())
                .collect()
        }

        fn handle(batches: Vec<Vec<PgOutputXLogData>>, limit: u64) -> PostgresStreamHandle {
            make_stream_handle(50, MockPgOutputProvider::new(batches))
                .with_transaction_buffer(limit)
                .with_resume_within(None, "filter".to_string())
        }

        /// Drain a handle until its batches are spent.
        async fn drain(handle: &mut PostgresStreamHandle) -> Vec<crate::core::Event> {
            let mut events = Vec::new();
            for _ in 0..4 {
                events.extend(rows_only(handle.next_events(100).await.unwrap()));
            }
            events
        }

        /// Past the limit, an open transaction's events are released before its commit,
        /// without a total, numbered from 0 — and the newest is kept back.
        ///
        /// Holding them all until the commit makes memory grow with the transaction: a
        /// large enough one gets the process killed, and the slot resends it on restart.
        #[tokio::test]
        async fn an_open_transaction_past_the_limit_is_released_before_its_commit() {
            let mut handle = handle(vec![open_transaction()], SMALL_LIMIT);
            let released = rows_only(handle.next_events(100).await.unwrap());

            assert!(
                !released.is_empty(),
                "an open transaction past the limit must not be held until its commit"
            );
            assert!(
                released.len() < 6,
                "the newest event is kept back for the commit"
            );
            for (index, event) in released.iter().enumerate() {
                let tx = event.transaction.as_ref().expect("transaction metadata");
                assert_eq!(tx.tx_id, 7);
                assert_eq!(
                    tx.total_events, None,
                    "the total is not known before the commit"
                );
                assert_eq!(tx.event_index, index as u32);
            }
        }

        /// The events released early and at the commit are one transaction: in order,
        /// numbered without a gap, and only the last carries the total.
        #[tokio::test]
        async fn a_transaction_released_in_parts_is_numbered_once_and_ends_with_its_total() {
            let mut handle = handle(vec![open_transaction(), commit()], SMALL_LIMIT);
            let mut events = rows_only(handle.next_events(100).await.unwrap());
            let early = events.len();
            events.extend(rows_only(handle.next_events(100).await.unwrap()));

            assert!(
                early > 0,
                "part of the transaction is released before its commit"
            );
            assert_eq!(
                ids(&events),
                ["\"1\"", "\"2\"", "\"3\"", "\"4\"", "\"5\"", "\"6\""]
            );
            let indexes: Vec<u32> = events
                .iter()
                .map(|event| event.transaction.as_ref().unwrap().event_index)
                .collect();
            assert_eq!(indexes, [0, 1, 2, 3, 4, 5]);
            let totals: Vec<Option<u32>> = events
                .iter()
                .map(|event| event.transaction.as_ref().unwrap().total_events)
                .collect();
            assert_eq!(
                totals.last(),
                Some(&Some(6)),
                "the last event carries the total"
            );
            assert!(
                totals[..early].iter().all(Option::is_none),
                "an event released before the commit has no total"
            );
        }

        /// An event released before its transaction commits resumes from before the
        /// transaction's BEGIN, and says how much of it was delivered.
        ///
        /// Without the stream position, the runtime falls back to the event's own change
        /// position, which can sit behind an earlier transaction's commit: the checkpoint
        /// would move back. Without the count, a restart delivers the first part again.
        #[tokio::test]
        async fn an_event_released_before_its_commit_resumes_inside_its_transaction() {
            let mut handle = handle(vec![open_transaction(), commit()], SMALL_LIMIT);
            let early = rows_only(handle.next_events(100).await.unwrap());
            assert!(!early.is_empty());
            let lsn = |value: u64| super::super::parser::format_pg_lsn(value);
            for (n, event) in early.iter().enumerate() {
                assert_eq!(handle.resume_offset_for(event), Some(lsn(50)));
                let within = handle.resume_within(event).expect("inside the transaction");
                assert_eq!(within.tx_id, Some(7));
                assert_eq!(within.delivered, n as u32 + 1);
            }

            let rest = rows_only(handle.next_events(100).await.unwrap());
            for (n, event) in early.iter().enumerate() {
                assert_eq!(handle.resume_offset_for(event), Some(lsn(50)));
                assert_eq!(
                    handle.resume_within(event).map(|w| w.delivered),
                    Some(n as u32 + 1),
                    "the position is the same once the transaction committed"
                );
            }
            let last = rest.last().expect("the last event");
            assert_eq!(
                handle.resume_offset_for(last),
                Some(lsn(950)),
                "only the last event resumes from the commit"
            );
            assert_eq!(handle.resume_within(last), None, "nothing to drop after it");
        }

        /// **The round trip.** A checkpoint taken inside a transaction, handed to a new
        /// stream that decodes the transaction again, delivers exactly what the first did
        /// not: every row once.
        #[tokio::test]
        async fn a_restart_inside_a_transaction_delivers_each_row_once() {
            for cut in 1..6usize {
                let mut first = handle(vec![open_transaction(), commit()], u64::MAX);
                let all = drain(&mut first).await;
                let checkpoint = first
                    .resume_within(&all[cut - 1])
                    .expect("a checkpoint inside the transaction");

                let mut second = make_stream_handle(
                    50,
                    MockPgOutputProvider::new(vec![open_transaction(), commit()]),
                )
                .with_resume_within(Some(checkpoint), "filter".to_string());
                let rest = drain(&mut second).await;

                let mut seen = ids(&all[..cut]);
                seen.extend(ids(&rest));
                assert_eq!(
                    seen,
                    ["\"1\"", "\"2\"", "\"3\"", "\"4\"", "\"5\"", "\"6\""],
                    "cut after {cut} rows"
                );
                assert_eq!(
                    rest.first()
                        .unwrap()
                        .transaction
                        .as_ref()
                        .unwrap()
                        .event_index,
                    cut as u32,
                    "the replay keeps the original numbering"
                );
            }
        }

        /// A checkpoint inside one transaction applied to another would drop that
        /// transaction's rows. The xid is checked, and a mismatch is a terminal error.
        #[tokio::test]
        async fn a_resume_into_a_different_transaction_fails() {
            let resume = crate::checkpoint::TransactionResume {
                tx_id: Some(7),
                delivered: 2,
                filter: "filter".into(),
            };
            let mut handle = make_stream_handle(
                50,
                MockPgOutputProvider::new(vec![open_transaction_of(8), commit()]),
            )
            .with_resume_within(Some(resume), "filter".to_string());
            let error = handle
                .next_events(100)
                .await
                .expect_err("wrong transaction");
            assert!(
                matches!(error, crate::core::Error::Unrecoverable(_)),
                "{error:?}"
            );
            assert!(error.to_string().contains("7") && error.to_string().contains("8"));
        }

        /// Under another capture filter the recorded count means nothing: the
        /// transaction is replayed whole rather than skipping rows on a guess.
        #[tokio::test]
        async fn a_resume_under_a_changed_filter_replays_the_transaction_whole() {
            let resume = crate::checkpoint::TransactionResume {
                tx_id: Some(7),
                delivered: 2,
                filter: "the old filter".into(),
            };
            let mut handle = make_stream_handle(
                50,
                MockPgOutputProvider::new(vec![open_transaction(), commit()]),
            )
            .with_resume_within(Some(resume), "filter".to_string());
            assert_eq!(drain(&mut handle).await.len(), 6);
        }

        /// The position applies to the first transaction only.
        #[tokio::test]
        async fn a_resume_position_is_spent_on_the_first_transaction() {
            let resume = crate::checkpoint::TransactionResume {
                tx_id: Some(7),
                delivered: 2,
                filter: "filter".into(),
            };
            let mut second = open_transaction_of(9);
            second.remove(0);
            let mut handle = make_stream_handle(
                50,
                MockPgOutputProvider::new(vec![
                    open_transaction(),
                    commit(),
                    second,
                    vec![xlog(1900, build_commit(1900, 1950, 0))],
                ]),
            )
            .with_resume_within(Some(resume), "filter".to_string());
            assert_eq!(drain(&mut handle).await.len(), 4 + 6);
        }

        /// Under the limit, a transaction comes out exactly as before: whole, at its commit.
        #[tokio::test]
        async fn a_transaction_under_the_limit_is_released_whole_at_its_commit() {
            let mut handle = handle(vec![open_transaction(), commit()], 1 << 20);
            // Nothing is released for the open transaction, so the poll runs on to its
            // commit and returns the transaction whole.
            let events = rows_only(handle.next_events(100).await.unwrap());
            assert_eq!(events.len(), 6);
            assert!(
                events
                    .iter()
                    .all(|event| event.transaction.as_ref().unwrap().total_events == Some(6))
            );
        }

        /// A TRUNCATE of several tables numbers each of its events.
        #[tokio::test]
        async fn a_truncate_of_several_tables_numbers_each_event() {
            let mut truncate = vec![b'T'];
            truncate.extend_from_slice(&2u32.to_be_bytes());
            truncate.push(0);
            truncate.extend_from_slice(&OID.to_be_bytes());
            truncate.extend_from_slice(&(OID + 1).to_be_bytes());
            let mut handle = make_stream_handle(
                50,
                MockPgOutputProvider::new(vec![vec![
                    xlog(100, build_relation(OID, "public", "t", &[("id", true)])),
                    xlog(110, build_relation(OID + 1, "public", "u", &[("id", true)])),
                    xlog(200, build_begin(900, 0, 7)),
                    xlog(300, truncate),
                    xlog(900, build_commit(900, 950, 0)),
                ]]),
            );
            let events = rows_only(handle.next_events(100).await.unwrap());
            let indexes: Vec<u32> = events
                .iter()
                .map(|event| event.transaction.as_ref().unwrap().event_index)
                .collect();
            assert_eq!(indexes, [0, 1]);
        }
    }

    /// A standalone event checkpoints at its own position, so a transaction after it must not
    /// resume from before that: the checkpoint would move backwards.
    #[tokio::test]
    async fn a_transaction_after_a_standalone_message_resumes_no_earlier_than_it() {
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(100, build_relation(16384, "public", "t", &[("id", true)])),
            xlog(
                300,
                build_logical_message(false, 300, "audit", b"standalone"),
            ),
            xlog(400, build_begin(900, 0, 7)),
            xlog(500, build_insert(16384, &[Some("1")])),
            xlog(600, build_insert(16384, &[Some("2")])),
            xlog(900, build_commit(900, 950, 0)),
        ]]);
        let mut handle = make_stream_handle(50, provider);
        let events = handle.next_events(100).await.unwrap();
        let message = events
            .iter()
            .find(|event| event.op == crate::core::Operation::Message)
            .expect("the standalone message is released");
        assert!(message.transaction.is_none());
        let lsn = |value: u64| super::parser::format_pg_lsn(value);
        assert_eq!(message.source.offset, lsn(300));

        let rows = rows_only(events)
            .into_iter()
            .filter(|event| event.op == crate::core::Operation::Insert)
            .collect::<Vec<_>>();
        let resumes: Vec<String> = rows
            .iter()
            .map(|event| {
                handle
                    .resume_offset_for(event)
                    .expect("a stream event resumes")
            })
            .collect();
        assert_eq!(resumes, vec![lsn(300), lsn(950)]);
    }

    /// pgoutput gives a RELATION message no position of its own, so a schema-change event
    /// built from a zero frame takes one from the stream. A standalone one after a message
    /// must not checkpoint behind the message.
    #[tokio::test]
    async fn a_standalone_schema_event_after_a_message_does_not_checkpoint_behind_it() {
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(0, build_relation(16384, "public", "t", &[("id", true)])),
            xlog(
                300,
                build_logical_message(false, 300, "audit", b"standalone"),
            ),
            xlog(
                0,
                build_relation(16384, "public", "t", &[("id", true), ("v", false)]),
            ),
        ]]);
        let mut handle = make_stream_handle(50, provider);
        let events = handle.next_events(100).await.unwrap();
        let checkpoints: Vec<u64> = events
            .iter()
            .map(|event| {
                let offset = handle
                    .resume_offset_for(event)
                    .unwrap_or_else(|| event.source.offset.clone());
                super::parser::parse_pg_lsn(&offset).unwrap()
            })
            .collect();
        assert_eq!(
            checkpoints,
            vec![300, 300],
            "message, then the schema event"
        );
    }

    fn position_of(handle: &PostgresStreamHandle) -> u64 {
        let encoded = handle.position_offset().unwrap().encode().unwrap();
        PostgresOffset::from_bytes(&encoded).unwrap().lsn
    }

    /// The runtime checkpoints a chunk of an incremental snapshot at this position. Before the
    /// slot's backlog is read it must be the slot's own, not the WAL head.
    #[tokio::test]
    async fn the_position_before_the_first_poll_is_where_the_slot_stands() {
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(100, build_relation(16384, "public", "t", &[("id", true)])),
            xlog(200, build_begin(900, 0, 7)),
            xlog(300, build_insert(16384, &[Some("1")])),
            xlog(900, build_commit(900, 950, 0)),
            // Open when the batch ends: nothing of it has been returned.
            xlog(960, build_begin(1200, 0, 8)),
            xlog(970, build_insert(16384, &[Some("2")])),
        ]]);
        let mut handle = make_stream_handle(50, provider);
        assert_eq!(position_of(&handle), 50);
        assert_eq!(handle.next_events(100).await.unwrap().len(), 1);
        assert_eq!(position_of(&handle), 950);
    }

    /// A poll that decoded a transaction and then failed returned none of it.
    #[tokio::test]
    async fn the_position_does_not_cover_events_a_failed_poll_decoded() {
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(100, build_relation(16384, "public", "t", &[("id", true)])),
            xlog(200, build_begin(900, 0, 7)),
            xlog(300, build_insert(16384, &[Some("1")])),
            xlog(900, build_commit(900, 950, 0)),
            xlog(960, build_begin(1200, 0, 8)),
            xlog(970, build_insert(4711, &[Some("2")])),
        ]]);
        let mut handle = make_stream_handle(50, provider);
        handle
            .next_events(100)
            .await
            .expect_err("a row of an unknown relation");
        assert_eq!(position_of(&handle), 50);
    }

    /// A zero-frame schema event stands at the position the stream started from, which is
    /// before every transaction the slot already holds.
    #[tokio::test]
    async fn a_zero_frame_schema_event_stands_before_a_backlogged_transaction() {
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(0, build_relation(16384, "public", "t", &[("id", true)])),
            xlog(
                0,
                build_relation(16384, "public", "t", &[("id", true), ("v", false)]),
            ),
            xlog(200, build_begin(900, 0, 7)),
            xlog(300, build_insert(16384, &[Some("1"), Some("a")])),
            xlog(400, build_insert(16384, &[Some("2"), Some("b")])),
            xlog(900, build_commit(900, 950, 0)),
        ]]);
        let mut handle = make_stream_handle(50, provider);
        let events = handle.next_events(100).await.unwrap();
        let lsn = |value: u64| super::parser::format_pg_lsn(value);
        let schema = events
            .iter()
            .find(|event| event.op.is_schema_change())
            .expect("the changed RELATION is announced");
        assert_eq!(schema.source.offset, lsn(50));
        let rows = rows_only(events);
        let resumes: Vec<String> = rows
            .iter()
            .map(|event| {
                handle
                    .resume_offset_for(event)
                    .expect("a stream event resumes")
            })
            .collect();
        assert_eq!(resumes, vec![lsn(50), lsn(950)]);
    }

    /// Past the tracking cap a transaction's events fall back to their own offsets. A
    /// schema-change event inside it must still fall back to a position before its commit,
    /// or a checkpoint there skips the rest of the transaction.
    #[tokio::test]
    async fn an_evicted_transactions_schema_event_still_falls_back_inside_it() {
        let mut frames = vec![
            xlog(200, build_begin(900, 0, 7)),
            xlog(0, build_relation(16384, "public", "t", &[("id", true)])),
            xlog(300, build_insert(16384, &[Some("1")])),
            xlog(
                0,
                build_relation(16384, "public", "t", &[("id", true), ("v", false)]),
            ),
            xlog(500, build_insert(16384, &[Some("2"), Some("b")])),
            xlog(900, build_commit(900, 950, 0)),
        ];
        for n in 0..super::MAX_TRACKED_TX_ENDS {
            let end = 1000 + n as u64 * 100;
            frames.push(xlog(end - 50, build_begin(end - 1, 0, 8 + n as u32)));
            frames.push(xlog(end - 1, build_commit(end - 1, end, 0)));
        }
        let provider = MockPgOutputProvider::new(vec![frames]);
        let mut handle = make_stream_handle(50, provider);
        let events = handle.next_events(100).await.unwrap();
        let schema = events
            .iter()
            .find(|event| event.op.is_schema_change())
            .expect("the changed RELATION is announced");
        assert_eq!(schema.transaction.as_ref().unwrap().tx_id, 7);
        assert!(
            handle.resume_offset_for(schema).is_none(),
            "the transaction was evicted"
        );
        let fallback = super::parser::parse_pg_lsn(&schema.source.offset).unwrap();
        assert!(
            fallback < 950,
            "the evicted transaction's schema event falls back to {fallback}, at or past its \
             commit (950): a checkpoint there skips its undelivered rows"
        );
    }

    fn make_stream_handle(
        initial_lsn: u64,
        provider: MockPgOutputProvider,
    ) -> PostgresStreamHandle {
        make_stream_handle_with_keys(initial_lsn, provider, std::collections::HashMap::new())
    }

    fn make_stream_handle_with_keys(
        initial_lsn: u64,
        provider: MockPgOutputProvider,
        catalog_primary_keys: std::collections::HashMap<(String, String), Vec<String>>,
    ) -> PostgresStreamHandle {
        make_stream_handle_with_catalog(
            initial_lsn,
            provider,
            catalog_primary_keys,
            crate::source::schema_catalog::CatalogSchemas::new(),
        )
    }

    /// A handle whose catalog read is supplied by the test.
    ///
    /// An empty map exercises the documented fallback — a table the stream-start catalog
    /// read did not cover — which is what most of these tests want. The tests that assert
    /// on declared types supply one.
    fn make_stream_handle_with_catalog(
        initial_lsn: u64,
        provider: MockPgOutputProvider,
        catalog_primary_keys: std::collections::HashMap<(String, String), Vec<String>>,
        catalog_columns: crate::source::schema_catalog::CatalogSchemas,
    ) -> PostgresStreamHandle {
        let mut handle = PostgresStreamHandle::new(
            "postgres".into(),
            PostgresStream {
                slot_name: "slot".into(),
                publication_name: "pub".into(),
                lsn_position: initial_lsn,
                replication_status: StreamState::Streaming,
            },
            Box::new(provider),
            super::MAX_EVENTS_PER_POLL,
            super::STREAM_POLL_INTERVAL_MS,
            0, // idle advance disabled in unit tests
            Vec::new(),
            Vec::new(),
            catalog_primary_keys,
            catalog_columns,
            None,
        );
        handle.stream.replication_status = StreamState::Streaming;
        handle
    }

    /// A `REPLICA IDENTITY FULL` table's key is its primary key, not its every column.
    ///
    /// PostgreSQL sets the pgoutput replica-identity flag on every column under `FULL`, so reading
    /// that flag as the primary key reported the whole row as the key. See
    /// `query_publication_primary_keys` for what that breaks; these tests pin the resolution.
    mod full_replica_identity_key_tests {
        use super::*;

        const OID: u32 = 77;

        fn catalog(keys: &[&str]) -> std::collections::HashMap<(String, String), Vec<String>> {
            let mut map = std::collections::HashMap::new();
            map.insert(
                ("public".to_string(), "toasty".to_string()),
                keys.iter().map(|k| (*k).to_string()).collect(),
            );
            map
        }

        /// Every column flagged, as PostgreSQL sends it under FULL.
        fn full_relation() -> Vec<u8> {
            build_relation_with_identity(
                OID,
                "public",
                "toasty",
                &[("id", true), ("small", true), ("big", true)],
                b'f',
            )
        }

        fn batch() -> MockPgOutputProvider {
            MockPgOutputProvider::new(vec![vec![
                xlog(100, full_relation()),
                xlog(100, build_begin(200, 0, 10)),
                xlog(
                    150,
                    build_insert(OID, &[Some("1"), Some("s"), Some("wide")]),
                ),
                xlog(200, build_commit(200, 250, 0)),
            ]])
        }

        #[tokio::test]
        async fn the_key_is_the_catalog_primary_key_not_every_flagged_column() {
            let mut handle = make_stream_handle_with_keys(0, batch(), catalog(&["id"]));
            let events = rows_only(handle.next_events(50).await.unwrap());

            assert_eq!(
                events[0].primary_key,
                Some(vec!["id".to_string()]),
                "under FULL every column carries the replica-identity flag; reporting them all \
                 as the key makes the key change with any column, so a compacted topic cannot \
                 collapse a row and one row's versions scatter across partitions"
            );
            assert_eq!(
                events[0].primary_key_values(),
                Some(serde_json::json!({"id": "1"})),
                "the key must address the row, and must not carry the row's payload"
            );
        }

        /// The reason the live TOAST test failed: a key that includes an unavailable column is a
        /// partial key, and a partial key must be refused rather than widened — so the whole
        /// update degraded to no write at all.
        #[tokio::test]
        async fn an_unavailable_column_does_not_destroy_the_key() {
            let provider = MockPgOutputProvider::new(vec![vec![
                xlog(100, full_relation()),
                xlog(100, build_begin(200, 0, 10)),
                // 'u' marks an unchanged TOAST value: present in the row, absent from the WAL.
                xlog(150, {
                    let mut buf = vec![b'U'];
                    buf.extend_from_slice(&OID.to_be_bytes());
                    buf.push(b'N');
                    buf.extend_from_slice(&3u16.to_be_bytes());
                    buf.push(b't');
                    buf.extend_from_slice(&1i32.to_be_bytes());
                    buf.extend_from_slice(b"1");
                    buf.push(b't');
                    buf.extend_from_slice(&2i32.to_be_bytes());
                    buf.extend_from_slice(b"s2");
                    buf.push(b'u');
                    buf
                }),
                xlog(200, build_commit(200, 250, 0)),
            ]]);
            let mut handle = make_stream_handle_with_keys(0, provider, catalog(&["id"]));
            let events = rows_only(handle.next_events(50).await.unwrap());

            assert_eq!(events[0].unavailable_columns, vec!["big".to_string()]);
            assert!(
                matches!(events[0].row_write(), crate::core::RowWrite::Merge { .. }),
                "an unchanged-TOAST update must still merge; it wrote nothing when the \
                 unavailable column was treated as part of the key: {:?}",
                events[0].row_write()
            );
        }

        /// The snapshot reads the key in index order. The flags come in table order, and a key
        /// in another order is another key to a compacted topic.
        #[tokio::test]
        async fn a_composite_key_is_reported_in_index_order_under_the_default_identity() {
            let provider = MockPgOutputProvider::new(vec![vec![
                xlog(
                    100,
                    build_relation(OID, "public", "toasty", &[("id", true), ("tenant", true)]),
                ),
                xlog(100, build_begin(200, 0, 10)),
                xlog(150, build_insert(OID, &[Some("1"), Some("a")])),
                xlog(200, build_commit(200, 250, 0)),
            ]]);
            let mut handle = make_stream_handle_with_keys(0, provider, catalog(&["tenant", "id"]));
            let events = rows_only(handle.next_events(50).await.unwrap());
            assert_eq!(
                events[0].primary_key,
                Some(vec!["tenant".to_string(), "id".to_string()])
            );
        }

        /// `USING INDEX` flags the index's columns, which need not be the primary key. The
        /// old image then carries only those, so they are what identifies the row.
        #[tokio::test]
        async fn another_index_as_identity_is_reported_as_flagged() {
            let provider = MockPgOutputProvider::new(vec![vec![
                xlog(
                    100,
                    build_relation(OID, "public", "toasty", &[("id", false), ("email", true)]),
                ),
                xlog(100, build_begin(200, 0, 10)),
                xlog(150, build_delete(OID, &[None, Some("a@x")])),
                xlog(200, build_commit(200, 250, 0)),
            ]]);
            let mut handle = make_stream_handle_with_keys(0, provider, catalog(&["id"]));
            let events = rows_only(handle.next_events(50).await.unwrap());
            assert_eq!(events[0].primary_key, Some(vec!["email".to_string()]));
            assert_eq!(
                events[0].before.row(),
                Some(&serde_json::json!({"email": "a@x"})),
                "pgoutput sends NULL for a column it does not log; that is not its value"
            );
        }

        #[tokio::test]
        async fn a_full_table_without_a_primary_key_reports_no_key_rather_than_the_whole_row() {
            let mut handle =
                make_stream_handle_with_keys(0, batch(), std::collections::HashMap::new());
            let events = rows_only(handle.next_events(50).await.unwrap());

            assert_eq!(
                events[0].primary_key, None,
                "FULL without a primary key has no key to report; the whole row is not one"
            );
        }

        /// The same flag drove the schema-change event, so a FULL table was published as one
        /// whose every column was a non-nullable primary key — which an Avro schema turns into a
        /// record with no optional fields.
        #[tokio::test]
        async fn the_published_schema_marks_only_the_real_key() {
            let provider = MockPgOutputProvider::new(vec![
                vec![xlog(100, full_relation())],
                // A changed relation is what emits the schema-change event, and it is released
                // with the transaction that carried it.
                vec![
                    xlog(105, build_begin(300, 0, 11)),
                    xlog(
                        110,
                        build_relation_with_identity(
                            OID,
                            "public",
                            "toasty",
                            &[
                                ("id", true),
                                ("small", true),
                                ("big", true),
                                ("added", true),
                            ],
                            b'f',
                        ),
                    ),
                    xlog(300, build_commit(300, 350, 0)),
                ],
            ]);
            let mut handle = make_stream_handle_with_keys(0, provider, catalog(&["id"]));
            // A poll keeps reading until it has something, so the schema change may land in
            // either poll; collect both rather than assuming.
            let mut events = handle.next_events(50).await.unwrap();
            events.extend(handle.next_events(50).await.unwrap());

            let schema = events
                .iter()
                .find(|event| event.op == crate::core::Operation::SchemaChange)
                .and_then(|event| event.after.clone())
                .and_then(|after| after.get("result_schema").cloned())
                .expect("a changed relation publishes its schema");

            assert_eq!(
                schema["primary_keys"],
                serde_json::json!(["id"]),
                "the published key must be the real one: {schema}"
            );
            for column in schema["columns"].as_array().expect("columns array") {
                let name = column["name"].as_str().expect("column name");
                let expected_key = name == "id";
                let constraints = column["constraints"].as_array().expect("constraints array");
                assert_eq!(
                    constraints.contains(&serde_json::json!("primary_key")),
                    expected_key,
                    "column '{name}' primary-key constraint is wrong: {column}"
                );
                assert_eq!(
                    column["nullable"].as_bool(),
                    Some(true),
                    "with no catalog for this table the connector falls back to the wire, \
                     which carries no nullability — so it must report the weaker claim \
                     rather than derive one from the key: {column}"
                );
            }
        }

        /// Nullability is read, never derived.
        ///
        /// Deriving `nullable` as `!is_primary_key` publishes every `NOT NULL` non-key
        /// column as nullable and cannot express a nullable key. pgoutput carries no
        /// nullability at all, so the only way to be right is to read the catalog.
        #[tokio::test]
        async fn the_published_schema_takes_nullability_from_the_catalog() {
            use crate::source::schema_catalog::{CatalogColumn, CatalogSchemas};

            let mut catalog_columns = CatalogSchemas::new();
            catalog_columns.insert(
                ("public".to_string(), "toasty".to_string()),
                vec![
                    CatalogColumn {
                        name: "id".into(),
                        data_type: "bigint".into(),
                        nullable: false,
                    },
                    CatalogColumn {
                        name: "small".into(),
                        // A NOT NULL column that is not the key: the case the old
                        // inference got wrong every time.
                        data_type: "numeric(12,4)".into(),
                        nullable: false,
                    },
                    CatalogColumn {
                        name: "big".into(),
                        data_type: "text".into(),
                        nullable: true,
                    },
                ],
            );

            let mut handle =
                make_stream_handle_with_catalog(0, batch(), catalog(&["id"]), catalog_columns);
            let events = handle.next_events(50).await.unwrap();

            let shape = events[0].shape.clone().expect("the row carries its shape");
            let nullable = |name: &str| {
                shape
                    .columns()
                    .unwrap()
                    .iter()
                    .find(|column| column.name == name)
                    .unwrap_or_else(|| panic!("column '{name}' missing from {shape:?}"))
                    .nullable
            };

            assert!(!nullable("id"));
            assert!(
                !nullable("small"),
                "a NOT NULL non-key column must not be published as nullable"
            );
            assert!(nullable("big"));
        }
    }

    // ─── Pgoutput decoder tests ───────────────────────────────────────────────

    #[test]
    fn decode_pgoutput_begin_message() {
        let data = build_begin(1000, 946_684_800_000_000, 42);
        match decode_pgoutput_message(&data).unwrap() {
            PgOutputMessage::Begin(b) => {
                assert_eq!(b.final_lsn, 1000);
                assert_eq!(b.xid, 42);
                assert_eq!(b.commit_timestamp_us, 946_684_800_000_000);
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn decode_pgoutput_commit_message() {
        let data = build_commit(900, 1000, 0);
        match decode_pgoutput_message(&data).unwrap() {
            PgOutputMessage::Commit(c) => {
                assert_eq!(c.commit_lsn, 900);
                assert_eq!(c.end_lsn, 1000);
                assert_eq!(c.flags, 0);
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn decode_pgoutput_relation_message() {
        let data = build_relation(1001, "public", "users", &[("id", true), ("name", false)]);
        match decode_pgoutput_message(&data).unwrap() {
            PgOutputMessage::Relation(r) => {
                assert_eq!(r.oid, 1001);
                assert_eq!(r.namespace, "public");
                assert_eq!(r.name, "users");
                assert_eq!(r.columns.len(), 2);
                assert_eq!(r.columns[0].name, "id");
                assert!(r.columns[0].is_key());
                assert_eq!(r.columns[1].name, "name");
                assert!(!r.columns[1].is_key());
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn decode_pgoutput_insert_message() {
        let data = build_insert(1001, &[Some("1"), Some("alice")]);
        match decode_pgoutput_message(&data).unwrap() {
            PgOutputMessage::Insert(i) => {
                assert_eq!(i.relation_oid, 1001);
                assert_eq!(i.new_tuple.len(), 2);
                assert_eq!(i.new_tuple[0], PgValue::Text("1".into()));
                assert_eq!(i.new_tuple[1], PgValue::Text("alice".into()));
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn decode_pgoutput_insert_with_null_column() {
        let data = build_insert(1001, &[Some("1"), None]);
        match decode_pgoutput_message(&data).unwrap() {
            PgOutputMessage::Insert(i) => {
                assert_eq!(i.new_tuple[1], PgValue::Null);
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn decode_pgoutput_update_message_with_old_tuple() {
        let data = build_update(
            1001,
            Some(&[Some("1"), Some("alice")]),
            &[Some("1"), Some("bob")],
        );
        match decode_pgoutput_message(&data).unwrap() {
            PgOutputMessage::Update(u) => {
                assert_eq!(u.relation_oid, 1001);
                assert!(u.old_tuple.is_some());
                let old = u.old_tuple.as_ref().unwrap();
                assert_eq!(old[1], PgValue::Text("alice".into()));
                assert_eq!(u.new_tuple[1], PgValue::Text("bob".into()));
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn decode_pgoutput_update_message_without_old_tuple() {
        let data = build_update(1001, None, &[Some("1"), Some("bob")]);
        match decode_pgoutput_message(&data).unwrap() {
            PgOutputMessage::Update(u) => {
                assert!(u.old_tuple.is_none());
                assert!(u.key_tuple.is_none());
                assert_eq!(u.new_tuple[0], PgValue::Text("1".into()));
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn decode_pgoutput_delete_message_with_key() {
        let data = build_delete(1001, &[Some("1"), None]);
        match decode_pgoutput_message(&data).unwrap() {
            PgOutputMessage::Delete(d) => {
                assert_eq!(d.relation_oid, 1001);
                assert!(d.key_tuple.is_some());
                let key = d.key_tuple.as_ref().unwrap();
                assert_eq!(key[0], PgValue::Text("1".into()));
                assert_eq!(key[1], PgValue::Null);
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn decode_pgoutput_unknown_message_type() {
        let data = vec![b'X'];
        match decode_pgoutput_message(&data).unwrap() {
            PgOutputMessage::Unknown(t) => assert_eq!(t, b'X'),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn decode_pgoutput_rejects_empty_message() {
        let result = decode_pgoutput_message(&[]);
        assert!(matches!(result, Err(crate::core::Error::SourceError(_))));
    }

    #[test]
    fn decode_pgoutput_rejects_truncated_begin() {
        let truncated = &build_begin(1000, 0, 1)[..5]; // cut short
        let result = decode_pgoutput_message(truncated);
        assert!(result.is_err());
    }

    // ─── Pgoutput timestamp conversion ───────────────────────────────────────

    #[test]
    fn pg_timestamp_to_millis_at_pg_epoch() {
        // PG epoch = 2000-01-01 → Unix ms = 946_684_800_000
        let ms = super::pg_timestamp_to_millis(0);
        assert_eq!(ms, 946_684_800_000);
    }

    #[test]
    fn pg_timestamp_to_millis_handles_negative() {
        // Before PG epoch is clamped to 0
        let ms = super::pg_timestamp_to_millis(i64::MIN);
        assert_eq!(ms, 0);
    }

    // ─── format_pg_lsn round-trip ─────────────────────────────────────────────

    #[test]
    fn format_pg_lsn_round_trips_with_parse() {
        let original: u64 = (0x16_u64 << 32) | 0xB374D848;
        let formatted = super::format_pg_lsn(original);
        let parsed = super::parse_pg_lsn(&formatted).unwrap();
        assert_eq!(parsed, original);
    }

    // ─── Stream handle — pgoutput integration tests ───────────────────────────

    #[tokio::test]
    async fn stream_next_events_returns_insert_event() {
        const OID: u32 = 999;
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(
                800,
                build_relation(OID, "public", "users", &[("id", true), ("name", false)]),
            ),
            xlog(800, build_begin(1000, 0, 1)),
            xlog(900, build_insert(OID, &[Some("1"), Some("alice")])),
            xlog(1000, build_commit(900, 1100, 0)),
        ]]);
        let mut handle = make_stream_handle(0, provider);

        let events = rows_only(handle.next_events(100).await.unwrap());
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].op, crate::core::Operation::Insert);
        assert_eq!(events[0].table, "users");
        assert_eq!(
            events[0].after,
            Some(serde_json::json!({"id": "1", "name": "alice"}))
        );
        assert_eq!(events[0].primary_key, Some(vec!["id".to_string()]));
        // LSN position updated to the end LSN from COMMIT
        assert_eq!(handle.stream.lsn_position, 1100);
    }

    /// The idle sleep is for a slot with nothing to read. A transaction larger than one poll
    /// returns rows that cannot be released before COMMIT; sleeping after that poll would cost a
    /// full interval per poll while a backlog waits.
    #[tokio::test]
    async fn a_transaction_spanning_polls_is_read_without_the_idle_sleep() {
        const OID: u32 = 999;
        let provider = MockPgOutputProvider::new(vec![
            vec![
                xlog(800, build_relation(OID, "public", "users", &[("id", true)])),
                xlog(800, build_begin(1000, 0, 1)),
                xlog(900, build_insert(OID, &[Some("1")])),
            ],
            vec![
                xlog(950, build_insert(OID, &[Some("2")])),
                xlog(1000, build_commit(950, 1100, 0)),
            ],
        ]);
        let mut handle = make_stream_handle(0, provider);
        handle.stream_poll_interval_ms = 2_000;

        let started = std::time::Instant::now();
        let events = rows_only(handle.next_events(10_000).await.unwrap());

        assert_eq!(events.len(), 2, "both rows of the transaction");
        assert!(
            started.elapsed() < std::time::Duration::from_millis(1_000),
            "a poll that returned rows was followed by the idle sleep ({:?})",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn stream_next_events_returns_update_event_with_before_after() {
        const OID: u32 = 999;
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(
                800,
                build_relation(OID, "public", "users", &[("id", true), ("name", false)]),
            ),
            xlog(800, build_begin(1000, 0, 2)),
            xlog(
                900,
                build_update(
                    OID,
                    Some(&[Some("1"), Some("alice")]),
                    &[Some("1"), Some("bob")],
                ),
            ),
            xlog(1000, build_commit(900, 1100, 0)),
        ]]);
        let mut handle = make_stream_handle(0, provider);

        let events = rows_only(handle.next_events(100).await.unwrap());
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].op, crate::core::Operation::Update);
        assert_eq!(
            events[0].before.row(),
            Some(&serde_json::json!({"id": "1", "name": "alice"}))
        );
        assert_eq!(
            events[0].after,
            Some(serde_json::json!({"id": "1", "name": "bob"}))
        );
    }

    #[tokio::test]
    async fn stream_next_events_returns_delete_event_with_before() {
        const OID: u32 = 999;
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(
                800,
                build_relation(OID, "public", "users", &[("id", true), ("name", false)]),
            ),
            xlog(800, build_begin(1000, 0, 3)),
            xlog(900, build_delete(OID, &[Some("1"), None])),
            xlog(1000, build_commit(900, 1100, 0)),
        ]]);
        let mut handle = make_stream_handle(0, provider);

        let events = rows_only(handle.next_events(100).await.unwrap());
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].op, crate::core::Operation::Delete);
        assert!(events[0].before.is_present());
        assert!(events[0].after.is_none());
    }

    #[tokio::test]
    async fn stream_next_events_times_out_when_provider_returns_empty() {
        let provider = MockPgOutputProvider::new(vec![]); // always empty
        let mut handle = make_stream_handle(100, provider);
        let events = handle.next_events(5).await.unwrap();
        assert!(events.is_empty());
        assert_eq!(handle.stream.lsn_position, 100);
    }

    #[tokio::test]
    async fn stream_next_events_returns_empty_on_zero_timeout() {
        let provider = MockPgOutputProvider::new(vec![]);
        let mut handle = make_stream_handle(100, provider);
        let events = handle.next_events(0).await.unwrap();
        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn stream_next_events_rejects_non_streaming_state() {
        let provider = MockPgOutputProvider::new(vec![]);
        let mut handle = PostgresStreamHandle::new(
            "postgres".into(),
            PostgresStream {
                slot_name: "slot".into(),
                publication_name: "pub".into(),
                lsn_position: 0,
                replication_status: StreamState::Starting,
            },
            Box::new(provider),
            super::MAX_EVENTS_PER_POLL,
            super::STREAM_POLL_INTERVAL_MS,
            0, // idle advance disabled in unit tests
            Vec::new(),
            Vec::new(),
            std::collections::HashMap::new(),
            crate::source::schema_catalog::CatalogSchemas::new(),
            None,
        );
        let result = handle.next_events(100).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn stream_save_position_persists_commit_lsn() {
        const OID: u32 = 1;
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(100, build_relation(OID, "public", "t", &[("id", true)])),
            xlog(100, build_begin(200, 0, 5)),
            xlog(150, build_insert(OID, &[Some("1")])),
            xlog(200, build_commit(200, 250, 0)),
        ]]);
        let mut handle = make_stream_handle(0, provider);
        handle.next_events(50).await.unwrap();

        let mut checkpoint = InMemoryCheckpoint::default();
        handle.save_position(&mut checkpoint).await.unwrap();
        let offset = checkpoint.load().await.unwrap().unwrap();
        let restored = PostgresOffset::from_bytes(&offset.encode().unwrap()).unwrap();
        assert_eq!(restored.lsn, 250);
        assert_eq!(restored.slot_name, "slot");
    }

    #[tokio::test]
    async fn stream_transaction_metadata_populated_correctly() {
        const OID: u32 = 1;
        // PG epoch timestamp → Unix ms = 946_684_800_000
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(100, build_relation(OID, "public", "t", &[("id", true)])),
            xlog(100, build_begin(200, 0, 77)),
            xlog(150, build_insert(OID, &[Some("1")])),
            xlog(160, build_insert(OID, &[Some("2")])),
            xlog(200, build_commit(200, 300, 0)),
        ]]);
        let mut handle = make_stream_handle(0, provider);
        let events = rows_only(handle.next_events(100).await.unwrap());

        assert_eq!(events.len(), 2);
        let tx0 = events[0].transaction.as_ref().unwrap();
        let tx1 = events[1].transaction.as_ref().unwrap();
        assert_eq!(tx0.tx_id, 77);
        assert_eq!(tx0.total_events, Some(2));
        assert_eq!(tx0.event_index, 0);
        assert_eq!(tx1.total_events, Some(2));
        assert_eq!(tx1.event_index, 1);
    }

    /// Answers what a `RELATION` message leaves open from fixed maps, as the server would.
    #[derive(Default)]
    struct FakeRelationCatalog {
        /// One reading per sample; the last one stands.
        coverage: std::sync::Mutex<VecDeque<super::relation_catalog::PublicationCoverage>>,
        types: std::collections::HashMap<(u32, i32), String>,
        tables: std::collections::HashMap<
            (String, String),
            (
                Vec<crate::source::schema_catalog::CatalogColumn>,
                Vec<String>,
            ),
        >,
    }

    #[async_trait]
    impl super::relation_catalog::RelationCatalog for FakeRelationCatalog {
        async fn type_names(&self, types: &[(u32, i32)]) -> crate::core::Result<Vec<String>> {
            Ok(types
                .iter()
                .map(|pair| self.types.get(pair).cloned().expect("type in the fake"))
                .collect())
        }

        async fn columns_and_key(
            &self,
            schema: &str,
            table: &str,
        ) -> crate::core::Result<(
            Vec<crate::source::schema_catalog::CatalogColumn>,
            Vec<String>,
        )> {
            Ok(self
                .tables
                .get(&(schema.to_string(), table.to_string()))
                .cloned()
                .unwrap_or_default())
        }

        async fn publication_coverage(
            &self,
            _publication: &str,
            _known: &[super::relation_catalog::CoveredTable],
        ) -> crate::core::Result<super::relation_catalog::PublicationCoverage> {
            let mut readings = self.coverage.lock().unwrap();
            Ok(if readings.len() > 1 {
                readings.pop_front().unwrap()
            } else {
                readings.front().cloned().unwrap_or_default()
            })
        }
    }

    const INT8: u32 = 20;
    const NUMERIC: u32 = 1700;
    const TEXT: u32 = 25;
    /// `atttypmod` of `numeric(p,s)`: `((p << 16) | s) + VARHDRSZ`.
    const fn numeric_typmod(precision: i32, scale: i32) -> i32 {
        ((precision << 16) | scale) + 4
    }

    /// A `RELATION` message whose columns carry their own type OID and modifier.
    fn build_typed_relation(
        oid: u32,
        name: &str,
        replica_identity: u8,
        cols: &[(&str, bool, u32, i32)],
    ) -> Vec<u8> {
        let mut buf = vec![b'R'];
        buf.extend_from_slice(&oid.to_be_bytes());
        buf.extend_from_slice(b"public\0");
        buf.extend_from_slice(name.as_bytes());
        buf.push(0);
        buf.push(replica_identity);
        buf.extend_from_slice(&(cols.len() as u16).to_be_bytes());
        for (col, is_key, type_oid, typmod) in cols {
            buf.push(u8::from(*is_key));
            buf.extend_from_slice(col.as_bytes());
            buf.push(0);
            buf.extend_from_slice(&type_oid.to_be_bytes());
            buf.extend_from_slice(&typmod.to_be_bytes());
        }
        buf
    }

    fn catalog_column(
        name: &str,
        data_type: &str,
        nullable: bool,
    ) -> crate::source::schema_catalog::CatalogColumn {
        crate::source::schema_catalog::CatalogColumn {
            name: name.into(),
            data_type: data_type.into(),
            nullable,
        }
    }

    fn shape_columns(event: &crate::core::Event) -> Vec<(String, String, bool)> {
        event
            .shape
            .as_ref()
            .expect("the row carries a shape")
            .columns()
            .unwrap()
            .iter()
            .map(|column| {
                (
                    column.name.clone(),
                    column.data_type.clone(),
                    column.nullable,
                )
            })
            .collect()
    }

    fn owned(columns: &[(&str, &str, bool)]) -> Vec<(String, String, bool)> {
        columns
            .iter()
            .map(|(name, data_type, nullable)| {
                ((*name).to_string(), (*data_type).to_string(), *nullable)
            })
            .collect()
    }

    fn items_types() -> std::collections::HashMap<(u32, i32), String> {
        std::collections::HashMap::from([
            ((INT8, -1), "bigint".to_string()),
            ((TEXT, -1), "text".to_string()),
            (
                (NUMERIC, numeric_typmod(12, 4)),
                "numeric(12,4)".to_string(),
            ),
            (
                (NUMERIC, numeric_typmod(14, 4)),
                "numeric(14,4)".to_string(),
            ),
        ])
    }

    /// A stream row carries the declared types of its `RELATION`, the catalogue's
    /// nullability and the key.
    #[tokio::test]
    async fn postgres_rows_carry_the_catalogue_shape() {
        const OID: u32 = 7;
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(
                100,
                build_typed_relation(
                    OID,
                    "items",
                    b'd',
                    &[
                        ("id", true, INT8, -1),
                        ("amount", false, NUMERIC, numeric_typmod(12, 4)),
                    ],
                ),
            ),
            xlog(100, build_begin(200, 0, 10)),
            xlog(150, build_insert(OID, &[Some("1"), Some("2.5000")])),
            xlog(200, build_commit(200, 250, 0)),
        ]]);
        let catalog_columns = crate::source::schema_catalog::CatalogSchemas::from([(
            ("public".to_string(), "items".to_string()),
            vec![
                catalog_column("id", "bigint", false),
                catalog_column("amount", "numeric(12,4)", false),
            ],
        )]);
        let mut handle = make_stream_handle_with_catalog(
            0,
            provider,
            std::collections::HashMap::new(),
            catalog_columns,
        )
        .with_relation_catalog(Box::new(FakeRelationCatalog {
            coverage: Default::default(),
            types: items_types(),
            ..FakeRelationCatalog::default()
        }));

        let events = handle.next_events(50).await.unwrap();

        let shape = events[0].shape.as_ref().expect("the row carries a shape");
        assert_eq!((shape.schema(), shape.table()), ("public", "items"));
        assert_eq!(
            shape_columns(&events[0]),
            owned(&[("id", "bigint", false), ("amount", "numeric(12,4)", false)])
        );
        assert_eq!(shape.primary_key().unwrap(), ["id".to_string()]);
    }

    /// The first rows of a table in a run arrive alone; the shape is on each of them.
    #[tokio::test]
    async fn no_read_schema_event_is_emitted() {
        const OID: u32 = 7;
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(
                100,
                build_relation(OID, "public", "items", &[("id", true), ("name", false)]),
            ),
            xlog(100, build_begin(200, 0, 10)),
            xlog(150, build_insert(OID, &[Some("1"), Some("a")])),
            xlog(200, build_commit(200, 250, 0)),
        ]]);
        let mut handle = make_stream_handle(0, provider);

        let events = handle.next_events(50).await.unwrap();

        assert_eq!(
            events.iter().map(|event| event.op).collect::<Vec<_>>(),
            [crate::core::Operation::Insert],
            "a RELATION seen for the first time emits no schema event"
        );
        assert!(events[0].shape.is_some());
    }

    /// After `ALTER COLUMN … TYPE` the rows carry the new type, taken from the `RELATION`
    /// message — not the catalogue read at stream start, which still says the old one.
    #[tokio::test]
    async fn a_type_change_reaches_the_row_shape_from_the_relation() {
        const OID: u32 = 9;
        let relation = |typmod: i32| {
            build_typed_relation(
                OID,
                "items",
                b'd',
                &[("id", true, INT8, -1), ("amount", false, NUMERIC, typmod)],
            )
        };
        let provider = MockPgOutputProvider::new(vec![
            vec![
                xlog(100, relation(numeric_typmod(12, 4))),
                xlog(100, build_begin(200, 0, 10)),
                xlog(150, build_insert(OID, &[Some("1"), Some("2.5000")])),
                xlog(200, build_commit(200, 250, 0)),
            ],
            vec![
                xlog(250, build_begin(300, 0, 11)),
                xlog(260, relation(numeric_typmod(14, 4))),
                xlog(280, build_insert(OID, &[Some("2"), Some("3.5000")])),
                xlog(300, build_commit(300, 350, 0)),
            ],
        ]);
        let catalog_columns = crate::source::schema_catalog::CatalogSchemas::from([(
            ("public".to_string(), "items".to_string()),
            vec![
                catalog_column("id", "bigint", false),
                catalog_column("amount", "numeric(12,4)", true),
            ],
        )]);
        let mut handle = make_stream_handle_with_catalog(
            0,
            provider,
            std::collections::HashMap::new(),
            catalog_columns.clone(),
        )
        .with_relation_catalog(Box::new(FakeRelationCatalog {
            coverage: Default::default(),
            types: items_types(),
            tables: std::collections::HashMap::from([(
                ("public".to_string(), "items".to_string()),
                (
                    catalog_columns[&("public".to_string(), "items".to_string())].clone(),
                    vec!["id".to_string()],
                ),
            )]),
        }));

        let before = rows_only(handle.next_events(50).await.unwrap());
        let after = handle.next_events(50).await.unwrap();

        assert_eq!(shape_columns(&before[0])[1].1, "numeric(12,4)");
        let row = after
            .iter()
            .find(|event| event.op == crate::core::Operation::Insert)
            .expect("the row after the ALTER");
        assert_eq!(
            shape_columns(row)[1].1,
            "numeric(14,4)",
            "the type comes from the RELATION's modifier, not the stream-start catalogue"
        );
        let alter = after
            .iter()
            .find(|event| event.op.is_schema_change())
            .expect("the changed RELATION is reported");
        assert_eq!(
            alter.after.as_ref().unwrap()["result_schema"]["columns"][1]["data_type"],
            "numeric(14,4)"
        );
    }

    /// pgoutput carries neither the primary key nor nullability, so a changed `RELATION`
    /// re-reads both from the catalogue.
    #[tokio::test]
    async fn a_relation_change_rereads_the_key_and_nullability() {
        const OID: u32 = 10;
        let provider = MockPgOutputProvider::new(vec![
            vec![
                xlog(
                    100,
                    build_typed_relation(
                        OID,
                        "items",
                        b'f',
                        &[("id", true, INT8, -1), ("code", true, TEXT, -1)],
                    ),
                ),
                xlog(100, build_begin(200, 0, 10)),
                xlog(150, build_insert(OID, &[Some("1"), Some("a")])),
                xlog(200, build_commit(200, 250, 0)),
            ],
            vec![
                xlog(250, build_begin(300, 0, 11)),
                xlog(
                    260,
                    build_typed_relation(
                        OID,
                        "items",
                        b'f',
                        &[
                            ("id", true, INT8, -1),
                            ("code", true, TEXT, -1),
                            ("region", true, TEXT, -1),
                        ],
                    ),
                ),
                xlog(280, build_insert(OID, &[Some("2"), Some("b"), Some("eu")])),
                xlog(300, build_commit(300, 350, 0)),
            ],
        ]);
        let key = ("public".to_string(), "items".to_string());
        let mut handle = make_stream_handle_with_catalog(
            0,
            provider,
            std::collections::HashMap::from([(key.clone(), vec!["id".to_string()])]),
            crate::source::schema_catalog::CatalogSchemas::from([(
                key.clone(),
                vec![
                    catalog_column("id", "bigint", false),
                    catalog_column("code", "text", true),
                ],
            )]),
        )
        .with_relation_catalog(Box::new(FakeRelationCatalog {
            coverage: Default::default(),
            types: items_types(),
            tables: std::collections::HashMap::from([(
                key,
                (
                    vec![
                        catalog_column("id", "bigint", false),
                        catalog_column("code", "text", false),
                        catalog_column("region", "text", false),
                    ],
                    vec!["id".to_string(), "region".to_string()],
                ),
            )]),
        }));

        let before = rows_only(handle.next_events(50).await.unwrap());
        let after = rows_only(handle.next_events(50).await.unwrap());

        assert_eq!(before[0].primary_key, Some(vec!["id".to_string()]));
        let shape = after[0].shape.as_ref().unwrap();
        assert_eq!(
            after[0].primary_key,
            Some(vec!["id".to_string(), "region".to_string()]),
            "the key the catalogue holds after the change"
        );
        assert_eq!(
            shape.primary_key().unwrap(),
            ["id".to_string(), "region".to_string()]
        );
        assert_eq!(
            shape_columns(&after[0]),
            owned(&[
                ("id", "bigint", false),
                ("code", "text", false),
                ("region", "text", false)
            ])
        );
    }

    /// A shape change must reach the rows, or a consumer parses them with the old one.
    #[tokio::test]
    async fn a_relation_that_gains_a_column_gets_a_new_shape() {
        const OID: u32 = 8;
        let provider = MockPgOutputProvider::new(vec![
            vec![
                xlog(100, build_relation(OID, "public", "items", &[("id", true)])),
                xlog(100, build_begin(200, 0, 10)),
                xlog(150, build_insert(OID, &[Some("1")])),
                xlog(200, build_commit(200, 250, 0)),
            ],
            vec![
                xlog(
                    250,
                    build_relation(OID, "public", "items", &[("id", true), ("name", false)]),
                ),
                xlog(250, build_begin(300, 0, 11)),
                xlog(280, build_insert(OID, &[Some("2"), Some("b")])),
                xlog(300, build_commit(300, 350, 0)),
            ],
        ]);
        let mut handle = make_stream_handle(0, provider);

        let before = rows_only(handle.next_events(50).await.unwrap());
        let after = rows_only(handle.next_events(50).await.unwrap());

        assert!(before[0].shape.is_some());
        assert_ne!(
            before[0].shape, after[0].shape,
            "a row captured under the widened table must not claim the old shape"
        );
        assert_eq!(after[0].shape.as_ref().unwrap().columns().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn stream_confirm_lsn_delegates_to_provider() {
        let provider = MockPgOutputProvider::new(vec![]);
        let lsn_store = provider.confirmed_lsn.clone();
        let mut handle = make_stream_handle(0, provider);
        handle.confirm_lsn(999).await.unwrap();
        assert_eq!(*lsn_store.lock().await, 999);
    }

    #[tokio::test]
    async fn stream_relation_map_persists_across_polls() {
        const OID: u32 = 5;
        // First batch: RELATION + first transaction.
        // Second batch: second transaction — no RELATION (schema already cached).
        let provider = MockPgOutputProvider::new(vec![
            vec![
                xlog(100, build_relation(OID, "public", "items", &[("id", true)])),
                xlog(100, build_begin(200, 0, 10)),
                xlog(150, build_insert(OID, &[Some("42")])),
                xlog(200, build_commit(200, 250, 0)),
            ],
            vec![
                // No RELATION — relation_map must still contain OID from first poll.
                xlog(250, build_begin(300, 0, 11)),
                xlog(280, build_insert(OID, &[Some("43")])),
                xlog(300, build_commit(300, 350, 0)),
            ],
        ]);
        let mut handle = make_stream_handle(0, provider);

        let first = rows_only(handle.next_events(50).await.unwrap());
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].table, "items");

        // relation_map preserved: second poll decodes correctly without a new RELATION.
        let second = rows_only(handle.next_events(50).await.unwrap());
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].table, "items");
    }

    #[tokio::test]
    async fn stream_schema_qualified_table_name() {
        const OID: u32 = 7;
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(
                100,
                build_relation(OID, "myschema", "orders", &[("id", true)]),
            ),
            xlog(100, build_begin(200, 0, 20)),
            xlog(150, build_insert(OID, &[Some("1")])),
            xlog(200, build_commit(200, 300, 0)),
        ]]);
        let mut handle = make_stream_handle(0, provider);
        let events = rows_only(handle.next_events(100).await.unwrap());

        // `table` is the BARE name and `schema` carries the namespace; the envelope
        // joins them via `qualified_table_name()`. Putting the namespace in both
        // produced `myschema.myschema.orders`, which no route pattern can match — so
        // every event from a non-public schema fell through to the default sink.
        assert_eq!(events[0].table, "orders");
        assert_eq!(events[0].schema, Some("myschema".to_string()));
        assert_eq!(events[0].qualified_table_name(), "myschema.orders");
    }

    #[tokio::test]
    async fn unchanged_toast_columns_are_reported_not_silently_omitted() {
        // An UPDATE that does not touch a large TOASTed column: PostgreSQL omits the
        // value from the WAL entirely and pgoutput sends the 'u' placeholder. The value
        // is unrecoverable, so the column must be reported as *unavailable* rather than
        // silently dropped — otherwise a consumer doing a full-row upsert writes NULL
        // over a multi-megabyte document that never changed.
        const OID: u32 = 31;
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(
                100,
                build_relation(
                    OID,
                    "public",
                    "docs",
                    &[("id", true), ("title", false), ("body", false)],
                ),
            ),
            xlog(100, build_begin(200, 0, 20)),
            xlog(
                150,
                // id=1, title changed, body unchanged-TOAST.
                build_update_with_toast(OID, &[Some(Some("1")), Some(Some("new")), Some(None)]),
            ),
            xlog(200, build_commit(200, 300, 0)),
        ]]);
        let mut handle = make_stream_handle(0, provider);
        let events = rows_only(handle.next_events(100).await.unwrap());
        assert_eq!(events.len(), 1);

        let after = events[0].after.as_ref().unwrap();
        assert_eq!(after.get("title").unwrap(), "new");
        assert!(
            after.get("body").is_none(),
            "an unchanged TOAST value is absent, never null"
        );
        assert_eq!(
            events[0].unavailable_columns,
            vec!["body".to_string()],
            "the omitted column must be reported so a consumer can exclude it from writes"
        );

        // A column whose value IS present must never be reported unavailable.
        assert!(!events[0].unavailable_columns.iter().any(|i| i == "title"));
    }

    /// Decode one FULL-identity UPDATE of `docs(id, title, body)` and return the event.
    async fn decode_full_update(
        old: &[Option<Option<&str>>],
        new: &[Option<Option<&str>>],
    ) -> Event {
        const OID: u32 = 32;
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(
                100,
                build_relation(
                    OID,
                    "public",
                    "docs",
                    &[("id", true), ("title", false), ("body", false)],
                ),
            ),
            xlog(100, build_begin(200, 0, 20)),
            xlog(150, build_full_update_with_toast(OID, old, new)),
            xlog(200, build_commit(200, 300, 0)),
        ]]);
        let mut handle = make_stream_handle(0, provider);
        let mut events = rows_only(handle.next_events(100).await.unwrap());
        assert_eq!(events.len(), 1);
        events.remove(0)
    }

    #[tokio::test]
    async fn under_full_identity_an_unchanged_toast_column_is_filled_from_the_old_tuple() {
        // `body` was not modified, so its new value is its old one, and FULL logged it.
        let event = decode_full_update(
            &[
                Some(Some("1")),
                Some(Some("old")),
                Some(Some("the document")),
            ],
            &[Some(Some("1")), Some(Some("new")), Some(None)],
        )
        .await;
        let after = event.after.as_ref().unwrap();
        assert_eq!(after.get("body").unwrap(), "the document");
        assert_eq!(after.get("title").unwrap(), "new");
        assert!(
            event.unavailable_columns.is_empty(),
            "a filled column is not unavailable: {:?}",
            event.unavailable_columns
        );
        assert!(matches!(event.row_write(), RowWrite::Replace { .. }));
        event.validate().unwrap();
    }

    #[tokio::test]
    async fn under_full_identity_a_column_missing_from_both_images_stays_reported() {
        let event = decode_full_update(
            &[Some(Some("1")), Some(Some("old")), Some(None)],
            &[Some(Some("1")), Some(Some("new")), Some(None)],
        )
        .await;
        assert!(event.after.as_ref().unwrap().get("body").is_none());
        assert_eq!(event.unavailable_columns, vec!["body".to_string()]);
        event.validate().unwrap();
    }

    #[tokio::test]
    async fn under_full_identity_a_modified_toast_column_keeps_its_new_value() {
        // Present in the new tuple, a hole in the old: the change must win, and the
        // before-image's own hole must not leak into `unavailable_columns`.
        let event = decode_full_update(
            &[Some(Some("1")), Some(Some("old")), Some(None)],
            &[Some(Some("1")), Some(Some("old")), Some(Some("rewritten"))],
        )
        .await;
        assert_eq!(
            event.after.as_ref().unwrap().get("body").unwrap(),
            "rewritten"
        );
        assert!(event.unavailable_columns.is_empty());
        match &event.before {
            BeforeImage::Full {
                unavailable_columns,
                ..
            } => {
                assert_eq!(unavailable_columns, &vec!["body".to_string()]);
            }
            other => panic!("expected a full pre-image, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_key_only_pre_image_never_fills_a_hole() {
        // `K`: DEFAULT identity, key changed. The key tuple's absent columns mean "not
        // logged", not "unchanged", so `body` stays reported even though `K` is present.
        const OID: u32 = 33;
        let mut update = vec![b'U'];
        update.extend_from_slice(&OID.to_be_bytes());
        update.push(b'K');
        append_tuple_data_with_toast(&mut update, &[Some(Some("1")), None, None]);
        update.push(b'N');
        append_tuple_data_with_toast(&mut update, &[Some(Some("2")), Some(Some("t")), Some(None)]);
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(
                100,
                build_relation(
                    OID,
                    "public",
                    "docs",
                    &[("id", true), ("title", false), ("body", false)],
                ),
            ),
            xlog(100, build_begin(200, 0, 20)),
            xlog(150, update),
            xlog(200, build_commit(200, 300, 0)),
        ]]);
        let mut handle = make_stream_handle(0, provider);
        let events = rows_only(handle.next_events(100).await.unwrap());
        assert_eq!(events.len(), 1);
        assert!(matches!(events[0].before, BeforeImage::KeyOnly { .. }));
        assert_eq!(events[0].unavailable_columns, vec!["body".to_string()]);
        assert!(events[0].after.as_ref().unwrap().get("body").is_none());
    }

    #[tokio::test]
    async fn stream_row_with_unknown_relation_fails_loud() {
        // pgoutput guarantees RELATION precedes any row referencing it. A row for an
        // unknown OID means the decoder state is inconsistent; the row cannot be
        // attributed to a table, and silently dropping it loses data.
        const KNOWN: u32 = 11;
        const UNKNOWN: u32 = 99;
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(
                100,
                build_relation(KNOWN, "public", "items", &[("id", true)]),
            ),
            xlog(100, build_begin(200, 0, 20)),
            xlog(150, build_insert(UNKNOWN, &[Some("1")])),
            xlog(200, build_commit(200, 300, 0)),
        ]]);
        let mut handle = make_stream_handle(0, provider);

        let error = handle
            .next_events(100)
            .await
            .expect_err("an unknown relation oid must fail loud, not be silently dropped");
        let message = error.to_string();
        assert!(message.contains("relation oid 99"), "{message}");
        assert!(message.contains("RELATION"), "{message}");
    }

    #[tokio::test]
    async fn stream_reports_a_relation_change() {
        const OID: u32 = 21;
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(
                100,
                build_relation(OID, "public", "users", &[("id", true), ("name", false)]),
            ),
            xlog(
                400,
                build_relation(
                    OID,
                    "public",
                    "users",
                    &[("id", true), ("name", false), ("email", false)],
                ),
            ),
        ]]);
        let mut handle = make_stream_handle(0, provider);

        let events = handle.next_events(100).await.unwrap();
        // One: the first sighting describes the rows that follow it and emits nothing.
        assert_eq!(events.len(), 1);

        let changed = &events[0];
        assert_eq!(changed.op, crate::core::Operation::SchemaChange);
        assert_eq!(changed.source.offset, "0/00000190");
        assert_eq!(changed.schema.as_deref(), Some("public"));
        assert_eq!(changed.table, "users__ddl_events");

        let after = changed.after.as_ref().expect("schema event payload");
        assert_eq!(after["ddl_type"], "ALTER_TABLE");
        assert_eq!(after["schema"], "public");
        assert_eq!(after["table"], "users");
        assert_eq!(
            after["result_schema"]["columns"]
                .as_array()
                .expect("columns")
                .len(),
            3,
            "the change carries the table's full column list"
        );
    }

    #[tokio::test]
    async fn stream_large_transaction_handles_10k_events() {
        const OID: u32 = 42;
        let mut batch = vec![
            xlog(
                100,
                build_relation(OID, "public", "big_table", &[("id", true)]),
            ),
            xlog(100, build_begin(1_000, 0, 555)),
        ];
        for i in 0..10_000_u32 {
            batch.push(xlog(
                200 + u64::from(i),
                build_insert(OID, &[Some(&i.to_string())]),
            ));
        }
        batch.push(xlog(20_500, build_commit(20_000, 21_000, 0)));

        let provider = MockPgOutputProvider::new(vec![batch]);
        let mut handle = make_stream_handle(0, provider);
        let events = rows_only(handle.next_events(100).await.unwrap());

        assert_eq!(events.len(), 10_000);
        assert_eq!(events[0].table, "big_table");
        assert_eq!(events[0].transaction.as_ref().map(|t| t.tx_id), Some(555));
        assert_eq!(
            events[0].transaction.as_ref().and_then(|t| t.total_events),
            Some(10_000)
        );
        assert_eq!(
            events
                .last()
                .and_then(|e| e.transaction.as_ref())
                .map(|t| t.event_index),
            Some(9_999)
        );
    }

    // ─── Existing tests kept ──────────────────────────────────────────────────

    #[test]
    fn parse_pg_lsn_supports_valid_hex_format() {
        let parsed = super::parse_pg_lsn("16/B374D848").unwrap();
        assert_eq!(parsed, (0x16_u64 << 32) | 0xB374D848);
    }

    #[test]
    fn parse_pg_lsn_rejects_invalid_format() {
        let error = super::parse_pg_lsn("invalid").unwrap_err();
        assert!(matches!(error, crate::core::Error::SourceError(_)));
    }

    #[test]
    fn parse_table_reference_supports_quoted_identifiers_and_rejects_injection_like_inputs() {
        assert!(super::parse_table_reference("public.users").is_ok());
        let quoted = super::parse_table_reference("public.\"users.with.dot\"").unwrap();
        assert_eq!(quoted.0, "public");
        assert_eq!(quoted.1, "users.with.dot");

        let quoted_schema = super::parse_table_reference("\"sales-team\".users").unwrap();
        assert_eq!(quoted_schema.0, "sales-team");
        assert_eq!(quoted_schema.1, "users");

        assert!(super::parse_table_reference("users;DROP TABLE audit").is_err());
        assert!(super::parse_table_reference("public.users --comment").is_err());
        assert!(super::parse_table_reference("public.\"unterminated").is_err());
    }

    #[test]
    fn decode_stream_resume_lsn_uses_checkpoint_value() {
        let offset = PostgresOffset {
            lsn: 4242,
            slot_name: "slot".into(),
            incremental_snapshot: None,
            transaction: None,
        };
        let (lsn, _) = super::decode_stream_resume_lsn("postgres", "slot", &offset).unwrap();
        assert_eq!(lsn, 4242);
    }

    #[test]
    fn config_validation_rejects_empty_fields() {
        let config = PostgresSourceConfig::default();
        assert!(config.validate().is_err());
    }

    #[test]
    fn config_validation_rejects_zero_stream_tuning() {
        let mut config = PostgresSourceConfig {
            host: "localhost".into(),
            port: 5432,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            replication_slot_name: "slot".into(),
            publication_name: "pub".into(),
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: 1,
            max_events_per_poll: 1,
            ..Default::default()
        };

        config.stream_poll_interval_ms = 0;
        assert!(config.validate().is_err());

        config.stream_poll_interval_ms = 1;
        config.max_events_per_poll = 0;
        assert!(config.validate().is_err());

        config.max_events_per_poll = 1;
        config.conn_timeout_secs = 301;
        assert!(config.validate().is_err());

        config.conn_timeout_secs = 30;
        config.stream_poll_interval_ms = 60_001;
        assert!(config.validate().is_err());

        config.stream_poll_interval_ms = 1;
        config.max_events_per_poll = 100_001;
        assert!(config.validate().is_err());
    }

    #[test]
    fn debug_redacts_password() {
        let config = PostgresSourceConfig {
            host: "localhost".into(),
            port: 5432,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            replication_slot_name: "slot".into(),
            publication_name: "pub".into(),
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        };

        let debug = format!("{config:?}");
        assert!(debug.contains("***redacted***"));
        assert!(!debug.contains("secret"));
    }

    #[test]
    fn validation_accepts_callback_backed_passwords() {
        let config = PostgresSourceConfig {
            host: "localhost".into(),
            port: 5432,
            user: "cdc".into(),
            password: SecretString::from_callback("postgres-password", || {
                Ok("callback-secret".to_string())
            }),
            database: "app".into(),
            replication_slot_name: "slot".into(),
            publication_name: "pub".into(),
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        };

        assert!(config.validate().is_ok());
        assert!(config.build_connect_config().is_ok());
    }

    #[test]
    fn aws_iam_auth_mode_requires_tls() {
        let mut config = PostgresSourceConfig {
            host: "localhost".into(),
            port: 5432,
            user: "cdc".into(),
            password: SecretString::from_callback("postgres-iam-token", || {
                Ok("iam-token".to_string())
            }),
            auth_mode: super::DatabaseAuthMode::AwsIamToken,
            database: "app".into(),
            replication_slot_name: "slot".into(),
            publication_name: "pub".into(),
            transport: TransportConfig::plaintext(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        };

        let error = config.validate().unwrap_err();
        assert!(
            matches!(error, crate::core::Error::ConfigError(message) if message.contains("requires TLS"))
        );

        config.transport = TransportConfig::tls();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn plaintext_transport_is_explicitly_supported() {
        let config = PostgresSourceConfig {
            host: "localhost".into(),
            port: 5432,
            user: "cdc".into(),
            password: "secret".into(),
            auth_mode: super::DatabaseAuthMode::Password,
            database: "app".into(),
            replication_slot_name: "slot".into(),
            publication_name: "pub".into(),
            transport: TransportConfig::plaintext(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        };

        assert!(config.validate().is_ok());
    }

    #[test]
    fn transport_helper_methods_set_expected_mode() {
        let plaintext = PostgresSourceConfig::default().with_plaintext_transport();
        assert!(!plaintext.transport.is_tls());

        let tls = plaintext.with_tls_transport();
        assert!(tls.transport.is_tls());
    }

    #[tokio::test]
    async fn source_type_is_postgres() {
        let connection = PostgresConnection::new(PostgresSourceConfig {
            host: "localhost".into(),
            port: 5432,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            replication_slot_name: "slot".into(),
            publication_name: "pub".into(),
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        });

        assert_eq!(connection.source_type(), "postgres");
        let capabilities = connection.capabilities();
        assert!(capabilities.snapshot);
        assert!(capabilities.handoff);
        assert!(!capabilities.heartbeat);
        assert!(capabilities.ddl_capture);
    }

    #[tokio::test]
    async fn validation_refuses_a_slot_the_server_has_invalidated() {
        let config = PostgresSourceConfig {
            host: "localhost".into(),
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            replication_slot_name: "slot".into(),
            publication_name: "pub".into(),
            ..Default::default()
        };
        let lost = super::parser::SlotState {
            wal_status: Some(crate::core::SlotWalStatus::Lost),
            safe_wal_size: None,
            invalidation_reason: Some("idle_timeout".into()),
            conflicting: false,
            decoding: None,
        };
        let backend = MockValidationBackend {
            slot_exists: true,
            publication_exists: true,
            has_replication_privilege: true,
            slot_state: Some(lost),
            ..Default::default()
        };

        let error = validate_with_backend(&config, &backend)
            .await
            .expect_err("an invalidated slot must be refused at startup");
        assert_eq!(
            error.source_kind(),
            Some(crate::core::SourceErrorKind::SlotInvalidated)
        );
        assert!(error.to_string().contains("idle_timeout"), "{error}");

        let reserved = MockValidationBackend {
            slot_exists: true,
            publication_exists: true,
            has_replication_privilege: true,
            slot_state: Some(super::parser::SlotState {
                wal_status: Some(crate::core::SlotWalStatus::Reserved),
                ..Default::default()
            }),
            ..Default::default()
        };
        validate_with_backend(&config, &reserved)
            .await
            .expect("a reserved slot is usable");
    }

    /// A provider whose catalogue reads report a fixed slot state.
    struct SlotStateProvider {
        state: super::parser::SlotState,
    }

    #[async_trait]
    impl PgOutputMessageProvider for SlotStateProvider {
        async fn poll_xlog_data(
            &mut self,
            _max: usize,
            _poll_timeout: std::time::Duration,
        ) -> crate::core::Result<PollOutcome> {
            Ok(PollOutcome::Data(Vec::new()))
        }

        async fn confirm_lsn(&mut self, _lsn: u64) -> crate::core::Result<()> {
            Ok(())
        }

        async fn sample_slot_state(
            &mut self,
        ) -> crate::core::Result<Option<super::parser::SlotState>> {
            Ok(Some(self.state.clone()))
        }
    }

    fn slot_state_handle(state: super::parser::SlotState) -> PostgresStreamHandle {
        PostgresStreamHandle::new(
            "postgres".into(),
            PostgresStream {
                slot_name: "slot".into(),
                publication_name: "pub".into(),
                lsn_position: 0,
                replication_status: StreamState::Streaming,
            },
            Box::new(SlotStateProvider { state }),
            100,
            1,
            0,
            Vec::new(),
            Vec::new(),
            std::collections::HashMap::new(),
            crate::source::schema_catalog::CatalogSchemas::new(),
            None,
        )
    }

    #[tokio::test]
    async fn the_sample_raises_slot_invalidated_without_a_reconnect() {
        // Every read succeeds; only the sample can see the slot is gone. Without it a
        // pipeline with reconnects disabled would report a poll loop that is not turning.
        let mut handle = slot_state_handle(super::parser::SlotState {
            wal_status: Some(crate::core::SlotWalStatus::Lost),
            ..Default::default()
        });
        let error = handle
            .next_events(10)
            .await
            .expect_err("a lost slot must fail the poll");
        assert_eq!(
            error.source_kind(),
            Some(crate::core::SourceErrorKind::SlotInvalidated)
        );
    }

    /// Every poll returns a transaction, as on a stream that is behind.
    struct BusyLostSlotProvider {
        polls: u64,
    }

    #[async_trait]
    impl PgOutputMessageProvider for BusyLostSlotProvider {
        async fn poll_xlog_data(
            &mut self,
            _max: usize,
            _poll_timeout: std::time::Duration,
        ) -> crate::core::Result<PollOutcome> {
            self.polls += 1;
            let at = self.polls * 100;
            Ok(PollOutcome::Data(vec![
                xlog(at, build_begin(at + 10, 0, self.polls as u32)),
                xlog(at, build_relation(1, "public", "users", &[("id", true)])),
                xlog(at + 5, build_insert(1, &[Some("1")])),
                xlog(at + 10, build_commit(at + 10, at + 20, 0)),
            ]))
        }

        async fn confirm_lsn(&mut self, _lsn: u64) -> crate::core::Result<()> {
            Ok(())
        }

        async fn sample_slot_state(
            &mut self,
        ) -> crate::core::Result<Option<super::parser::SlotState>> {
            Ok(Some(super::parser::SlotState {
                wal_status: Some(crate::core::SlotWalStatus::Lost),
                ..Default::default()
            }))
        }
    }

    #[tokio::test]
    async fn a_stream_that_always_has_events_still_samples_its_slot() {
        let mut handle = slot_state_handle(super::parser::SlotState::default());
        handle.provider = Box::new(BusyLostSlotProvider { polls: 0 });
        assert!(!handle.next_events(10).await.unwrap().is_empty());
        let error = handle
            .next_events(10)
            .await
            .expect_err("the sample is due and the slot is lost");
        assert_eq!(
            error.source_kind(),
            Some(crate::core::SourceErrorKind::SlotInvalidated)
        );
    }

    mod publication_coverage_tests {
        use super::super::relation_catalog::{CoveredTable, PublicationCoverage};
        use super::*;

        fn table(oid: u32, name: &str) -> CoveredTable {
            CoveredTable {
                oid,
                schema: "public".into(),
                name: name.into(),
                published: true,
                is_partition: false,
                row_filter: None,
            }
        }

        fn coverage(tables: &[CoveredTable]) -> PublicationCoverage {
            PublicationCoverage {
                operations: vec!["insert", "update", "delete", "truncate"],
                tables: tables.to_vec(),
            }
        }

        /// Samples `readings` one poll at a time and returns the first error.
        async fn stream_over(
            include: &[&str],
            readings: Vec<PublicationCoverage>,
        ) -> Option<crate::core::Error> {
            let polls = readings.len();
            let mut handle = slot_state_handle(super::super::parser::SlotState::default())
                .with_slot_state_sample_interval_ms(Some(0))
                .with_relation_catalog(Box::new(FakeRelationCatalog {
                    coverage: std::sync::Mutex::new(readings.into()),
                    ..Default::default()
                }));
            handle.table_include_list = include.iter().map(ToString::to_string).collect();
            for _ in 0..polls {
                if let Err(error) = handle.next_events(0).await {
                    return Some(error);
                }
            }
            None
        }

        async fn assert_fails(readings: Vec<PublicationCoverage>, expected: &str) {
            let error = stream_over(&["public.users"], readings)
                .await
                .unwrap_or_else(|| panic!("must fail: {expected}"));
            assert_eq!(
                error.source_kind(),
                Some(crate::core::SourceErrorKind::SchemaMismatch)
            );
            assert!(error.to_string().contains(expected), "{error}");
        }

        #[tokio::test]
        async fn a_captured_table_that_leaves_the_publication_fails_the_stream() {
            let mut gone = table(1, "users");
            gone.published = false;
            assert_fails(
                vec![coverage(&[table(1, "users")]), coverage(&[gone])],
                "table 'public.users' left it",
            )
            .await;
        }

        #[tokio::test]
        async fn a_table_recreated_under_its_name_without_being_published_fails_the_stream() {
            let mut recreated = table(2, "users");
            recreated.published = false;
            assert_fails(
                vec![coverage(&[table(1, "users")]), coverage(&[recreated])],
                "table 'public.users' left it",
            )
            .await;
        }

        #[tokio::test]
        async fn a_table_published_after_the_start_is_watched_too() {
            let mut gone = table(1, "users");
            gone.published = false;
            assert_fails(
                vec![
                    coverage(&[]),
                    coverage(&[table(1, "users")]),
                    coverage(&[gone]),
                ],
                "left it",
            )
            .await;
        }

        #[tokio::test]
        async fn an_operation_no_longer_published_fails_the_stream() {
            let mut fewer = coverage(&[table(1, "users")]);
            fewer.operations.retain(|operation| *operation != "delete");
            assert_fails(
                vec![coverage(&[table(1, "users")]), fewer],
                "no longer publishes delete",
            )
            .await;
        }

        #[tokio::test]
        async fn a_new_row_filter_fails_the_stream_and_a_removed_one_does_not() {
            let mut filtered = table(1, "users");
            filtered.row_filter = Some("(id > 5)".into());
            assert_fails(
                vec![
                    coverage(&[table(1, "users")]),
                    coverage(std::slice::from_ref(&filtered)),
                ],
                "row filter",
            )
            .await;
            let removed = vec![coverage(&[filtered]), coverage(&[table(1, "users")])];
            assert!(stream_over(&[], removed).await.is_none());
        }

        #[tokio::test]
        async fn a_dropped_table_a_detached_partition_and_an_uncaptured_one_are_no_loss() {
            let dropped = vec![coverage(&[table(1, "users")]), coverage(&[])];
            assert!(stream_over(&[], dropped).await.is_none());

            let mut partition = table(1, "users_2024");
            partition.is_partition = true;
            let mut detached = table(1, "users_2024");
            detached.published = false;
            let detach = vec![coverage(&[partition]), coverage(&[detached])];
            assert!(stream_over(&[], detach).await.is_none());

            let mut gone = table(2, "audit");
            gone.published = false;
            let uncaptured = vec![coverage(&[table(2, "audit")]), coverage(&[gone])];
            assert!(stream_over(&["public.users"], uncaptured).await.is_none());
        }
    }

    #[tokio::test]
    async fn the_sample_reports_an_unreserved_slot_and_its_safe_size() {
        use crate::source::StreamHandle as _;
        let mut handle = slot_state_handle(super::parser::SlotState {
            wal_status: Some(crate::core::SlotWalStatus::Unreserved),
            safe_wal_size: Some(-4096),
            invalidation_reason: None,
            conflicting: false,
            decoding: Some(crate::core::SlotDecodingStats::new(
                Some(1),
                Some(6_880_000),
                Some(0),
                Some(0),
                Some(104),
            )),
        });
        handle
            .next_events(10)
            .await
            .expect("an unreserved slot still reads");
        assert_eq!(
            handle.replication_slot_wal_status(),
            Some(crate::core::SlotWalStatus::Unreserved)
        );
        assert_eq!(handle.replication_slot_safe_wal_size_bytes(), Some(-4096));
        assert_eq!(
            handle
                .replication_slot_decoding()
                .and_then(|stats| stats.memory_exceeded),
            Some(104)
        );
    }

    #[tokio::test]
    async fn validation_creates_replication_slot_when_explicitly_opted_in() {
        let config = PostgresSourceConfig {
            host: "localhost".into(),
            port: 5432,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            replication_slot_name: "slot".into(),
            publication_name: "pub".into(),
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            create_replication_slot_if_missing: true,
            ..Default::default()
        };
        let backend = MockValidationBackend {
            slot_exists: false,
            publication_exists: true,
            has_replication_privilege: true,
            create_called: Arc::new(AtomicBool::new(false)),
            ..Default::default()
        };

        validate_with_backend(&config, &backend).await.unwrap();
        assert!(backend.create_called.load(Ordering::Relaxed));
    }

    /// `failover_slot` must reach slot creation, and must default to off.
    ///
    /// A failover-enabled slot (PostgreSQL 17+) is synchronized to standbys so logical
    /// replication can resume from the new primary after a promotion. Without it the
    /// slot lives only on the old primary and is lost on failover, taking every change
    /// since the last confirmed LSN with it.
    #[tokio::test]
    async fn failover_slot_flag_reaches_slot_creation() {
        let base = PostgresSourceConfig {
            host: "localhost".into(),
            port: 5432,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            replication_slot_name: "slot".into(),
            publication_name: "pub".into(),
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            create_replication_slot_if_missing: true,
            ..Default::default()
        };
        assert!(
            !base.failover_slot,
            "failover slots are PG17+, so they must be opt-in"
        );

        for failover in [false, true] {
            let config = PostgresSourceConfig {
                failover_slot: failover,
                ..base.clone()
            };
            let backend = MockValidationBackend {
                slot_exists: false,
                publication_exists: true,
                has_replication_privilege: true,
                create_called: Arc::new(AtomicBool::new(false)),
                create_failover: Arc::new(AtomicBool::new(false)),
                ..Default::default()
            };

            validate_with_backend(&config, &backend).await.unwrap();
            assert!(backend.create_called.load(Ordering::Relaxed));
            assert_eq!(
                backend.create_failover.load(Ordering::Relaxed),
                failover,
                "failover_slot={failover} must be passed through to slot creation"
            );
        }
    }

    #[tokio::test]
    async fn validation_refuses_to_recreate_a_missing_slot_by_default() {
        // Auto-creating a slot that disappeared mid-life restarts capture at the
        // current WAL position, silently discarding everything since the last
        // confirmed_flush_lsn. The default must fail loud instead.
        let config = PostgresSourceConfig {
            host: "localhost".into(),
            port: 5432,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            replication_slot_name: "slot".into(),
            publication_name: "pub".into(),
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        };
        assert!(
            !config.create_replication_slot_if_missing,
            "auto-create must be off by default"
        );
        let backend = MockValidationBackend {
            slot_exists: false,
            publication_exists: true,
            has_replication_privilege: true,
            create_called: Arc::new(AtomicBool::new(false)),
            ..Default::default()
        };

        let error = validate_with_backend(&config, &backend)
            .await
            .expect_err("a missing slot must fail loud unless explicitly opted in");
        assert!(
            !backend.create_called.load(Ordering::Relaxed),
            "the slot must not be created"
        );
        let message = error.to_string();
        assert!(message.contains("does not exist"), "{message}");
        assert!(
            message.contains("create_replication_slot_if_missing"),
            "the error must name the opt-in: {message}"
        );
    }

    #[tokio::test]
    async fn validation_rejects_missing_publication() {
        let config = PostgresSourceConfig {
            host: "localhost".into(),
            port: 5432,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            replication_slot_name: "slot".into(),
            publication_name: "pub".into(),
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        };
        let backend = MockValidationBackend {
            slot_exists: true,
            publication_exists: false,
            has_replication_privilege: true,
            ..Default::default()
        };

        let error = validate_with_backend(&config, &backend).await.unwrap_err();
        // Needs an operator: retrying a missing publication only delays the page.
        assert_eq!(
            error.source_kind(),
            Some(crate::core::SourceErrorKind::SlotNotFound),
            "{error}"
        );
        assert!(
            error.to_string().contains("CREATE PUBLICATION pub"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn validation_rejects_missing_replication_privilege() {
        let config = PostgresSourceConfig {
            host: "localhost".into(),
            port: 5432,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            replication_slot_name: "slot".into(),
            publication_name: "pub".into(),
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        };
        let backend = MockValidationBackend {
            slot_exists: true,
            publication_exists: true,
            has_replication_privilege: false,
            ..Default::default()
        };

        let error = validate_with_backend(&config, &backend).await.unwrap_err();
        assert_eq!(
            error.source_kind(),
            Some(crate::core::SourceErrorKind::AuthFailed),
            "{error}"
        );
    }

    #[tokio::test]
    async fn origin_none_is_refused_before_postgres_16() {
        let config = PostgresSourceConfig {
            replication_slot_name: "slot".into(),
            publication_name: "pub".into(),
            origin: super::PostgresOrigin::None,
            ..Default::default()
        };
        let on = |major| MockValidationBackend {
            slot_exists: true,
            publication_exists: true,
            has_replication_privilege: true,
            server_major: Some(major),
            ..Default::default()
        };

        let error = validate_with_backend(&config, &on(15)).await.unwrap_err();
        assert!(
            matches!(error, crate::core::Error::ConfigError(_)),
            "{error}"
        );
        assert!(error.to_string().contains("PostgreSQL 16"), "{error}");
        assert!(error.to_string().contains("is 15"), "{error}");
        validate_with_backend(&config, &on(16))
            .await
            .expect("16 filters by origin");
        let any = PostgresSourceConfig {
            origin: super::PostgresOrigin::Any,
            ..config
        };
        validate_with_backend(&any, &on(15))
            .await
            .expect("origin = any works everywhere");
    }

    #[tokio::test]
    async fn snapshot_handle_chunks_rows_and_finishes_consistently() {
        let snapshot = super::PostgresSnapshot {
            tables: vec![TableSnapshot {
                table: "users".into(),
                total_rows: 3,
                rows_processed: 0,
                cursor_position: None,
                is_complete: false,
            }],
            snapshot_id: "snap-1".into(),
            snapshot_start_ts: 1,
            snapshot_end_ts: 0,
        };
        let mut handle = PostgresSnapshotHandle::new(
            "postgres".into(),
            snapshot,
            vec![TableSnapshotState {
                snapshot: TableSnapshot {
                    table: "users".into(),
                    total_rows: 3,
                    rows_processed: 0,
                    cursor_position: None,
                    is_complete: false,
                },
                rows: vec![
                    serde_json::json!({"id": 1}),
                    serde_json::json!({"id": 2}),
                    serde_json::json!({"id": 3}),
                ],
                next_row: 0,
                live_query: false,
                primary_key_columns: vec![],
                primary_key_types: vec![],
                catalog_columns: Vec::new(),
                shape: None,
            }],
            None,
            false,
            0,
        )
        .unwrap();

        let first = handle.next_chunk(2).await.unwrap();
        assert_eq!(first.len(), 2);
        let second = handle.next_chunk(2).await.unwrap();
        assert_eq!(second.len(), 1);
        let none = handle.next_chunk(2).await.unwrap();
        assert!(none.is_empty());

        let end = handle.finish().await.unwrap();
        assert!(end.snapshot_end_ts > 0);
    }

    #[tokio::test]
    async fn snapshot_checkpoint_persists_cursor_state() {
        let snapshot = super::PostgresSnapshot {
            tables: vec![TableSnapshot {
                table: "users".into(),
                total_rows: 1,
                rows_processed: 0,
                cursor_position: None,
                is_complete: false,
            }],
            snapshot_id: "snap-1".into(),
            snapshot_start_ts: 1,
            snapshot_end_ts: 0,
        };
        let mut handle = PostgresSnapshotHandle::new(
            "postgres".into(),
            snapshot,
            vec![TableSnapshotState {
                snapshot: TableSnapshot {
                    table: "users".into(),
                    total_rows: 1,
                    rows_processed: 0,
                    cursor_position: None,
                    is_complete: false,
                },
                rows: vec![serde_json::json!({"id": 1})],
                next_row: 0,
                live_query: false,
                primary_key_columns: vec![],
                primary_key_types: vec![],
                catalog_columns: Vec::new(),
                shape: None,
            }],
            None,
            false,
            0,
        )
        .unwrap();

        handle.next_chunk(1).await.unwrap();
        let mut checkpoint = InMemoryCheckpoint::default();
        handle.checkpoint(&mut checkpoint, 7).await.unwrap();
        assert!(checkpoint.load().await.unwrap().is_some());
    }

    /// The offset outlives any transform that masks the key, and a row read again after a
    /// restart must carry the one it had.
    #[tokio::test]
    async fn a_snapshot_offset_hides_the_key_and_survives_a_resume() {
        fn handle() -> PostgresSnapshotHandle {
            let table = TableSnapshot {
                table: "public.users".into(),
                total_rows: 2,
                rows_processed: 0,
                cursor_position: None,
                is_complete: false,
            };
            let snapshot = super::PostgresSnapshot {
                tables: vec![table.clone()],
                snapshot_id: "snap-1".into(),
                snapshot_start_ts: 1,
                snapshot_end_ts: 0,
            };
            let state = TableSnapshotState {
                snapshot: table,
                rows: vec![
                    serde_json::json!({"email": "a@secret"}),
                    serde_json::json!({"email": "b@secret"}),
                ],
                next_row: 0,
                live_query: false,
                primary_key_columns: vec!["email".into()],
                primary_key_types: vec!["text".into()],
                catalog_columns: Vec::new(),
                shape: None,
            };
            PostgresSnapshotHandle::new("postgres".into(), snapshot, vec![state], None, false, 0)
                .unwrap()
        }

        let mut first = handle();
        let mut checkpoint = InMemoryCheckpoint::default();
        first.checkpoint(&mut checkpoint, 0).await.unwrap();
        let read = first.next_chunk(10).await.unwrap();
        assert_eq!(read.len(), 2);
        assert_ne!(read[0].source.offset, read[1].source.offset);

        let saved = checkpoint.load().await.unwrap().unwrap().encode().unwrap();
        let mut resumed = handle().resume_from_checkpoint_payload(&saved).unwrap();
        let again = resumed.next_chunk(10).await.unwrap();
        for (before, after) in read.iter().zip(&again) {
            assert_eq!(before.source.offset, after.source.offset);
            assert!(
                !before.source.offset.contains("secret"),
                "{}",
                before.source.offset
            );
        }
    }

    #[test]
    fn snapshot_live_query_cursor_validation_accepts_json_pk_values() {
        assert!(PostgresSnapshotHandle::decode_pk_cursor("[\"1\"]", 1).is_ok());
        assert!(PostgresSnapshotHandle::decode_pk_cursor("[\"42\",\"9\"]", 2).is_ok());
        assert!(PostgresSnapshotHandle::decode_pk_cursor("12", 1).is_err());
        assert!(PostgresSnapshotHandle::decode_pk_cursor("[\"1\"]", 2).is_err());
        assert!(PostgresSnapshotHandle::decode_pk_cursor("[]", 1).is_err());
    }

    #[test]
    fn snapshot_resume_rejects_malformed_pk_keyset_cursor() {
        let snapshot = super::PostgresSnapshot {
            tables: vec![TableSnapshot {
                table: "users".into(),
                total_rows: 10,
                rows_processed: 0,
                cursor_position: None,
                is_complete: false,
            }],
            snapshot_id: "snap-1".into(),
            snapshot_start_ts: 1,
            snapshot_end_ts: 0,
        };
        let handle = PostgresSnapshotHandle::new(
            "postgres".into(),
            snapshot,
            vec![TableSnapshotState {
                snapshot: TableSnapshot {
                    table: "users".into(),
                    total_rows: 10,
                    rows_processed: 0,
                    cursor_position: None,
                    is_complete: false,
                },
                rows: vec![],
                next_row: 0,
                live_query: true,
                primary_key_columns: vec!["id".into()],
                primary_key_types: vec!["bigint".into()],
                catalog_columns: Vec::new(),
                shape: None,
            }],
            None,
            false,
            0,
        )
        .unwrap();

        let state = super::SnapshotCheckpointState {
            snapshot_id: "snap-1".into(),
            snapshot_start_ts: 1,
            snapshot_end_ts: 0,
            snapshot_watermark: 10,
            offset_key: crate::source::SnapshotOffsetKey::generate().unwrap(),
            current_table: 0,
            next_chunk_index: 2,
            tables: vec![TableSnapshot {
                table: "users".into(),
                total_rows: 10,
                rows_processed: 5,
                cursor_position: Some("5".into()),
                is_complete: false,
            }],
        };

        let payload = serde_json::to_vec(&state).unwrap();
        let error = match handle.resume_from_checkpoint_payload(&payload) {
            Ok(_) => {
                panic!("resume should reject malformed keyset cursor for live query snapshots")
            }
            Err(error) => error,
        };
        match error {
            crate::core::Error::CheckpointError(message) => {
                assert!(message.contains("expected JSON array of primary key values"));
            }
            other => panic!("unexpected error: {other}"),
        }
    }

    #[tokio::test]
    async fn snapshot_empty_table_emits_no_rows() {
        let snapshot = super::PostgresSnapshot {
            tables: vec![TableSnapshot {
                table: "users".into(),
                total_rows: 0,
                rows_processed: 0,
                cursor_position: None,
                is_complete: true,
            }],
            snapshot_id: "snap-1".into(),
            snapshot_start_ts: 1,
            snapshot_end_ts: 1,
        };
        let mut handle = PostgresSnapshotHandle::new(
            "postgres".into(),
            snapshot,
            vec![TableSnapshotState {
                snapshot: TableSnapshot {
                    table: "users".into(),
                    total_rows: 0,
                    rows_processed: 0,
                    cursor_position: None,
                    is_complete: true,
                },
                rows: vec![],
                next_row: 0,
                live_query: false,
                primary_key_columns: vec![],
                primary_key_types: vec![],
                catalog_columns: Vec::new(),
                shape: None,
            }],
            None,
            false,
            0,
        )
        .unwrap();

        assert!(handle.next_chunk(10).await.unwrap().is_empty());
        assert!(handle.finish().await.unwrap().snapshot_end_ts > 0);
    }

    #[tokio::test]
    async fn snapshot_offsets_do_not_repeat_across_chunks() {
        let snapshot = super::PostgresSnapshot {
            tables: vec![TableSnapshot {
                table: "users".into(),
                total_rows: 4,
                rows_processed: 0,
                cursor_position: None,
                is_complete: false,
            }],
            snapshot_id: "snap-1".into(),
            snapshot_start_ts: 1,
            snapshot_end_ts: 0,
        };
        let mut handle = PostgresSnapshotHandle::new(
            "postgres".into(),
            snapshot,
            vec![TableSnapshotState {
                snapshot: TableSnapshot {
                    table: "users".into(),
                    total_rows: 4,
                    rows_processed: 0,
                    cursor_position: None,
                    is_complete: false,
                },
                rows: vec![
                    serde_json::json!({"id": 1}),
                    serde_json::json!({"id": 2}),
                    serde_json::json!({"id": 3}),
                    serde_json::json!({"id": 4}),
                ],
                next_row: 0,
                live_query: false,
                primary_key_columns: vec![],
                primary_key_types: vec![],
                catalog_columns: Vec::new(),
                shape: None,
            }],
            None,
            false,
            0,
        )
        .unwrap();

        let mut seen = std::collections::HashSet::new();
        for chunk in [2_usize, 1_usize, 10_usize] {
            for event in handle.next_chunk(chunk).await.unwrap() {
                assert!(seen.insert(event.source.offset));
            }
        }
        assert_eq!(seen.len(), 4);
        assert!(handle.finish().await.is_ok());
    }

    #[tokio::test]
    async fn snapshot_finish_allows_row_count_drift_for_live_query_tables() {
        let snapshot = super::PostgresSnapshot {
            tables: vec![TableSnapshot {
                table: "users".into(),
                total_rows: 10,
                rows_processed: 0,
                cursor_position: None,
                is_complete: false,
            }],
            snapshot_id: "snap-1".into(),
            snapshot_start_ts: 1,
            snapshot_end_ts: 0,
        };
        let mut handle = PostgresSnapshotHandle::new(
            "postgres".into(),
            snapshot,
            vec![TableSnapshotState {
                snapshot: TableSnapshot {
                    table: "users".into(),
                    total_rows: 10,
                    rows_processed: 0,
                    cursor_position: None,
                    is_complete: false,
                },
                rows: vec![
                    serde_json::json!({"id": 1}),
                    serde_json::json!({"id": 2}),
                    serde_json::json!({"id": 3}),
                ],
                next_row: 0,
                live_query: true,
                primary_key_columns: vec!["id".into()],
                primary_key_types: vec!["bigint".into()],
                catalog_columns: Vec::new(),
                shape: None,
            }],
            None,
            false,
            0,
        )
        .unwrap();

        let events = handle.next_chunk(10).await.unwrap();
        assert_eq!(events.len(), 3);
        assert!(handle.finish().await.is_ok());
    }

    #[test]
    fn handoff_watermarks_accept_equal_or_forward_progress() {
        let equal = super::postgres_handoff_stream_watermark_gap(100, 100).unwrap();
        assert_eq!(equal, 0);

        let overlap = super::postgres_handoff_stream_watermark_gap(100, 160).unwrap();
        assert_eq!(overlap, 60);
    }

    #[test]
    fn handoff_watermarks_reject_stream_behind_snapshot() {
        let err = super::postgres_handoff_stream_watermark_gap(200, 199).unwrap_err();
        assert!(matches!(err, crate::core::Error::SourceError(_)));
    }

    #[test]
    fn handoff_snapshot_only_returns_no_stream_start() {
        let result = super::postgres_handoff_result(Some(11), Some(10), None).unwrap();
        assert_eq!(result.snapshot_end_ts, Some(11));
        assert_eq!(result.stream_start_ts, None);
        assert_eq!(result.overlap_events_dropped, None);
        assert_eq!(result.stream_watermark_gap, None);
    }

    #[test]
    fn handoff_stream_only_returns_no_snapshot_end() {
        let result = super::postgres_handoff_result(None, None, Some(10)).unwrap();
        assert_eq!(result.snapshot_end_ts, None);
        assert!(result.stream_start_ts.is_some());
        assert_eq!(result.overlap_events_dropped, None);
        assert_eq!(result.stream_watermark_gap, None);
    }

    #[test]
    fn handoff_overlap_reports_watermark_gap_not_event_count() {
        let result = super::postgres_handoff_result(Some(25), Some(100), Some(160)).unwrap();
        assert_eq!(result.snapshot_end_ts, Some(25));
        assert_eq!(result.overlap_events_dropped, None);
        assert_eq!(result.stream_watermark_gap, Some(60));
        assert!(result.stream_start_ts.is_some());
    }

    /// Regression test: when all events in a batch are filtered out (e.g. the
    /// transaction only touches excluded tables), process_messages returns empty
    /// but the COMMIT still advances `lsn_position`.  next_events must call
    /// confirm_lsn on the new position so that the next pg_logical_slot_peek_binary_changes
    /// call returns fresh WAL rows rather than endlessly replaying the same batch.
    #[tokio::test]
    async fn stream_filtered_tx_advances_confirmed_lsn() {
        const OID: u32 = 99;
        // A single transaction on table "excluded_table".  The stream handle is
        // configured with an include-list that does NOT contain this table, so
        // process_messages will produce zero user events but the COMMIT still
        // moves lsn_position from 0 → 1100.
        let provider = MockPgOutputProvider::new(vec![vec![
            xlog(
                800,
                build_relation(OID, "public", "excluded_table", &[("id", true)]),
            ),
            xlog(800, build_begin(1000, 0, 42)),
            xlog(900, build_insert(OID, &[Some("1")])),
            xlog(1000, build_commit(900, 1100, 0)),
        ]]);
        let confirmed_lsn = provider.confirmed_lsn.clone();

        // Build a stream handle that only allows "allowed_table" — "excluded_table" is filtered.
        let mut handle = PostgresStreamHandle::new(
            "postgres".into(),
            PostgresStream {
                slot_name: "slot".into(),
                publication_name: "pub".into(),
                lsn_position: 0,
                replication_status: StreamState::Streaming,
            },
            Box::new(provider),
            super::MAX_EVENTS_PER_POLL,
            super::STREAM_POLL_INTERVAL_MS,
            0,                                   // idle advance disabled in unit tests
            vec!["public.allowed_table".into()], // include-list excludes "excluded_table"
            Vec::new(),
            std::collections::HashMap::new(),
            crate::source::schema_catalog::CatalogSchemas::new(),
            None,
        );

        // next_events times out with no events (batch is filtered) but must have
        // called confirm_lsn to unblock subsequent peeks.
        let events = handle.next_events(5).await.unwrap();
        assert!(events.is_empty(), "filtered batch should yield no events");
        assert_eq!(
            handle.stream.lsn_position, 1100,
            "lsn_position must advance even when all events are filtered"
        );
        assert_eq!(
            *confirmed_lsn.lock().await,
            1100,
            "confirm_lsn must be called with the new lsn_position to unblock next peek"
        );
    }

    /// A schema change on an excluded table must not be emitted.
    ///
    /// The relation cache is still updated — the decoder needs it to attribute any row it
    /// later sees — but the *event* carries the table's full column list to the sink, and
    /// an exclusion is an instruction about what may leave the database. This path used
    /// to bypass the include/exclude lists entirely, so an operator who allow-listed one
    /// table still received the schema of every other table in the publication.
    #[tokio::test]
    async fn a_schema_change_on_an_excluded_table_is_not_emitted() {
        const ALLOWED: u32 = 10;
        const EXCLUDED: u32 = 11;

        let provider = MockPgOutputProvider::new(vec![vec![
            // First sighting of each relation: establishes the cache, emits nothing.
            xlog(
                100,
                build_relation(ALLOWED, "public", "allowed_table", &[("id", true)]),
            ),
            xlog(
                100,
                build_relation(EXCLUDED, "public", "secret_table", &[("id", true)]),
            ),
            // Both tables gain a column. Only the allowed one may be reported.
            xlog(
                200,
                build_relation(
                    EXCLUDED,
                    "public",
                    "secret_table",
                    &[("id", true), ("ssn", false)],
                ),
            ),
            xlog(
                300,
                build_relation(
                    ALLOWED,
                    "public",
                    "allowed_table",
                    &[("id", true), ("note", false)],
                ),
            ),
        ]]);

        let mut handle = PostgresStreamHandle::new(
            "postgres".into(),
            PostgresStream {
                slot_name: "slot".into(),
                publication_name: "pub".into(),
                lsn_position: 0,
                replication_status: StreamState::Streaming,
            },
            Box::new(provider),
            super::MAX_EVENTS_PER_POLL,
            super::STREAM_POLL_INTERVAL_MS,
            0,
            vec!["public.allowed_table".into()],
            Vec::new(),
            std::collections::HashMap::new(),
            crate::source::schema_catalog::CatalogSchemas::new(),
            None,
        );

        let events = handle.next_events(5).await.unwrap();
        let tables: Vec<String> = events.iter().map(|event| event.table.clone()).collect();
        assert_eq!(
            tables,
            vec!["allowed_table__ddl_events".to_string()],
            "only the allowlisted table may publish a schema, got {tables:?}"
        );
        assert!(
            !format!("{events:?}").contains("ssn"),
            "no column of an excluded table may reach a sink"
        );
        assert!(
            handle.relation_map.contains_key(&EXCLUDED),
            "the relation cache must still track excluded tables so rows stay attributable"
        );
    }

    // ─── Logical decoding messages ────────────────────────────────────────────

    mod logical_message_tests {
        use super::*;

        /// The table-free outbox: a message emitted inside a transaction rides with it.
        #[tokio::test]
        async fn a_transactional_message_is_emitted_with_its_transaction() {
            const OID: u32 = 77;
            let provider = MockPgOutputProvider::new(vec![vec![
                xlog(
                    100,
                    build_relation(OID, "public", "orders", &[("id", true)]),
                ),
                xlog(100, build_begin(400, 0, 9)),
                xlog(150, build_insert(OID, &[Some("1")])),
                xlog(
                    160,
                    build_logical_message(true, 160, "outbox", br#"{"kind":"OrderPlaced"}"#),
                ),
                xlog(400, build_commit(400, 450, 0)),
            ]]);
            let mut handle = make_stream_handle(0, provider);

            let events = handle.next_events(100).await.unwrap();
            let message = events
                .iter()
                .find(|event| event.op == crate::core::Operation::Message)
                .expect("the logical decoding message must be captured");

            assert_eq!(
                message.table, "outbox__messages",
                "the prefix is the only routing key a message has, so it is the table name"
            );
            assert_eq!(
                message.schema, None,
                "a message belongs to no schema; inventing 'public' would let a route for \
                 public.* collect messages nobody asked for"
            );
            let after = message.after.as_ref().expect("message payload");
            assert_eq!(after["prefix"], "outbox");
            assert_eq!(after["content"], r#"{"kind":"OrderPlaced"}"#);
            assert_eq!(after["content_encoding"], "utf8");
            assert_eq!(after["transactional"], true);
            assert!(
                message.transaction.is_some(),
                "a transactional message is part of the transaction that wrote it"
            );

            // Ordering is the point of the outbox: the row and the message commit together.
            let positions: Vec<&str> = events
                .iter()
                .map(|event| match event.op {
                    crate::core::Operation::Insert => "insert",
                    crate::core::Operation::Message => "message",
                    crate::core::Operation::SchemaChange => "schema",
                    _ => "other",
                })
                .collect();
            assert_eq!(positions, vec!["insert", "message"]);
        }

        /// A non-transactional message is released immediately, not held for a commit.
        ///
        /// `pg_logical_emit_message(false, …)` is written to the log outside any
        /// transaction's fate. Holding it until a commit that may never come would strand
        /// it for the life of the transaction — and forever if that transaction aborts.
        #[tokio::test]
        async fn a_non_transactional_message_does_not_wait_for_a_commit() {
            let provider = MockPgOutputProvider::new(vec![vec![
                xlog(100, build_begin(400, 0, 9)),
                xlog(
                    160,
                    build_logical_message(false, 160, "audit", b"standalone"),
                ),
            ]]);
            let mut handle = make_stream_handle(0, provider);

            let events = handle.next_events(100).await.unwrap();
            let message = events
                .iter()
                .find(|event| event.op == crate::core::Operation::Message)
                .expect("a non-transactional message must be released without a commit");
            assert_eq!(message.after.as_ref().unwrap()["transactional"], false);
        }

        /// Content with no valid UTF-8 reading is base64, and says so.
        #[tokio::test]
        async fn binary_content_is_base64_and_labelled() {
            let provider = MockPgOutputProvider::new(vec![vec![
                xlog(100, build_begin(400, 0, 9)),
                xlog(
                    160,
                    build_logical_message(false, 160, "blob", &[0xDE, 0xAD, 0xBE, 0xEF]),
                ),
            ]]);
            let mut handle = make_stream_handle(0, provider);

            let events = handle.next_events(100).await.unwrap();
            let after = events
                .iter()
                .find(|event| event.op == crate::core::Operation::Message)
                .and_then(|event| event.after.clone())
                .expect("message payload");
            assert_eq!(after["content_encoding"], "base64");
            assert_eq!(after["content"], "3q2+7w==");
        }

        /// Messages are filtered by the same include/exclude lists as rows.
        ///
        /// A message carries no table, so without the synthetic name an operator who
        /// allow-listed one table would still receive every message reaching this slot.
        #[tokio::test]
        async fn a_message_outside_the_allowlist_is_not_emitted() {
            let provider = MockPgOutputProvider::new(vec![vec![
                xlog(100, build_begin(400, 0, 9)),
                xlog(160, build_logical_message(false, 160, "secret", b"nope")),
                xlog(170, build_logical_message(false, 170, "outbox", b"yes")),
            ]]);
            let mut handle = PostgresStreamHandle::new(
                "postgres".into(),
                PostgresStream {
                    slot_name: "slot".into(),
                    publication_name: "pub".into(),
                    lsn_position: 0,
                    replication_status: StreamState::Streaming,
                },
                Box::new(provider),
                super::super::MAX_EVENTS_PER_POLL,
                super::super::STREAM_POLL_INTERVAL_MS,
                0,
                vec!["outbox__messages".into()],
                Vec::new(),
                std::collections::HashMap::new(),
                crate::source::schema_catalog::CatalogSchemas::new(),
                None,
            );

            let events = handle.next_events(100).await.unwrap();
            let prefixes: Vec<String> = events
                .iter()
                .filter(|event| event.op == crate::core::Operation::Message)
                .map(|event| event.table.clone())
                .collect();
            assert_eq!(prefixes, vec!["outbox__messages".to_string()]);
        }

        /// A schema event never carries a zero LSN a checkpoint could rewind to.
        ///
        /// pgoutput does not stamp `RELATION` with a position, so the frame's `wal_start`
        /// is routinely `0`. Inside a transaction that is harmless — `resume_offset_for`
        /// answers with the transaction's end LSN. Outside one it returns `None`, the
        /// runtime falls back to the event's own offset, and `0/00000000` resumes from the
        /// start of the slot.
        #[tokio::test]
        async fn a_schema_event_outside_a_transaction_carries_the_stream_position() {
            const OID: u32 = 31;
            // A changed RELATION with no surrounding BEGIN, framed at wal_start 0 as pgoutput
            // sends it.
            let provider = MockPgOutputProvider::new(vec![vec![
                xlog(0, build_relation(OID, "public", "orders", &[("id", true)])),
                xlog(
                    0,
                    build_relation(OID, "public", "orders", &[("id", true), ("note", false)]),
                ),
            ]]);
            let mut handle = make_stream_handle(0x4000, provider);

            let events = handle.next_events(50).await.unwrap();
            let schema = events
                .iter()
                .find(|event| event.op == crate::core::Operation::SchemaChange)
                .expect("the change is reported");

            assert!(
                schema.transaction.is_none(),
                "this test is about the no-transaction path; with one, the offset is never used"
            );
            assert_ne!(
                schema.source.offset, "0/00000000",
                "a zero offset is a checkpoint at the start of the slot"
            );
            assert_eq!(
                schema.source.offset, "0/00004000",
                "the stream's current position is the truthful answer"
            );
        }

        /// A declared content length past the end of the frame is refused, not allocated.
        #[test]
        fn a_content_length_beyond_the_frame_is_rejected() {
            let mut buf = vec![b'M'];
            buf.push(1);
            buf.extend_from_slice(&160u64.to_be_bytes());
            buf.extend_from_slice(b"outbox");
            buf.push(0);
            // Claims 2 GB of content in a frame holding four bytes.
            buf.extend_from_slice(&i32::MAX.to_be_bytes());
            buf.extend_from_slice(b"tiny");

            let error = decode_pgoutput_message(&buf).expect_err("must not allocate on a lie");
            assert!(
                format!("{error}").contains("content bytes but only"),
                "the error must name the mismatch: {error}"
            );
        }

        /// A negative declared length is refused rather than wrapping.
        #[test]
        fn a_negative_content_length_is_rejected() {
            let mut buf = vec![b'M'];
            buf.push(1);
            buf.extend_from_slice(&160u64.to_be_bytes());
            buf.extend_from_slice(b"p");
            buf.push(0);
            buf.extend_from_slice(&(-1i32).to_be_bytes());

            let error = decode_pgoutput_message(&buf).expect_err("negative length is not a length");
            assert!(
                format!("{error}").contains("negative content length"),
                "{error}"
            );
        }
    }
}
