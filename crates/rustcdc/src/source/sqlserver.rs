//! SQL Server source configuration and connection lifecycle.
//!
//! # TLS
//!
//! tiberius builds its own TLS client on `rustls 0.23` — the same stack as the rest of
//! the crate — but not through `core::transport_tls`: it cannot consume a pre-built
//! `rustls::ClientConfig`, and it selects the aws-lc-rs crypto provider unless a process
//! default is installed. `SqlServerSourceConfig::to_tiberius_config` maps the transport
//! settings it can express and rejects the ones it cannot.

use std::{sync::Arc, time::Duration};

use ahash::AHashMap;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::{net::TcpStream, sync::Mutex};

use crate::source::helpers::now_millis;
use crate::source::schema_catalog::CatalogColumn;
use crate::{
    checkpoint::SqlServerOffset,
    core::Event,
    core::{Error, Offset, Result, SecretString, StructuredLogger, TransportConfig},
    source::{
        ConnectorCapabilities, HandoffResult, IncrementalSnapshotConfig, SnapshotHandle,
        SnapshotOffsetKey, Source, StreamHandle,
    },
};

mod config;
mod connection_lifecycle;
pub mod incremental_snapshot;
mod parser;
mod prereq;
mod query;
mod snapshot_chunk;
mod snapshot_fetch;
mod snapshot_finalize;
mod snapshot_start;
mod state;
mod stream_schema;
mod stream_start;
mod stream_window;

use self::connection_lifecycle::connect_sqlserver_with_probe;
use self::parser::{
    KeyColumn, LargeColumn, ProjectedColumn, SqlServerCdcCursor, increment_lsn, lsn_bytes_to_hex,
    lsn_hex_to_bytes, parse_schema_table, qualified_table_name, validate_capture_instance_name,
};
use self::snapshot_chunk::next_sqlserver_snapshot_chunk;
use self::snapshot_finalize::{checkpoint_sqlserver_snapshot, finish_sqlserver_snapshot};
use self::snapshot_start::{
    start_sqlserver_snapshot_from_checkpoint, start_sqlserver_snapshot_internal,
};
use self::stream_start::start_sqlserver_stream;
use self::stream_window::WindowPage;
#[cfg(test)]
use self::stream_window::{PageEnd, assemble_page};

use self::prereq::{LiveSqlServerPrereqProbe, SqlServerPrereqProbe};
pub use self::prereq::{SqlServerCaptureStatus, SqlServerDatabaseStatus, SqlServerPrerequisites};
use self::snapshot_fetch::{
    DisconnectedSqlServerSnapshotRowFetcher, LiveSqlServerSnapshotRowFetcher,
    SqlServerSnapshotRowFetcher,
};
use self::state::{
    ConnectionState, SqlServerHandoff, SqlServerSnapshotCheckpointState, TableSnapshotState,
};

const DEFAULT_STREAM_POLL_INTERVAL_MS: u64 = 5000;
// Keep this high enough to avoid dropping or starving busy CDC windows when
// a poll covers a large LSN span (for example, bursty insert workloads).
const MAX_EVENTS_PER_POLL: usize = 10_000;

type SqlClient = tiberius::Client<tokio_util::compat::Compat<TcpStream>>;

/// Configuration for a SQL Server CDC connection.
#[derive(Clone, PartialEq, Eq)]
pub struct SqlServerSourceConfig {
    /// SQL Server host, as an FQDN or IP address.
    pub host: String,
    /// SQL Server port. Defaults to 1433.
    pub port: u16,
    /// Login name. Requires SELECT on CDC metadata and access to the selected changes.
    pub user: String,
    /// Password material for `user`.
    pub password: SecretString,
    /// Database to capture from. CDC must be enabled on it.
    pub database: String,
    /// Named instance to connect to, or `None` for the default instance.
    pub instance_name: Option<String>,
    /// Transport mode. TLS by default when the `tls` feature is enabled.
    pub transport: TransportConfig,
    /// Connection timeout in seconds. Valid range 1-300.
    pub conn_timeout_secs: u64,
    /// Require CDC to be enabled on the database, failing `connect()` if it is not.
    ///
    /// Disabling this check does not make capture work against a non-CDC database; it
    /// only removes the diagnosis, so the failure surfaces later as missing tables.
    pub cdc_enabled: bool,
    /// Stream poll interval in milliseconds.
    ///
    /// # Latency characteristic
    ///
    /// SQL Server CDC uses **polling** against the change tables rather than a push-based protocol like PostgreSQL
    /// logical replication. The interval controls polling cadence. Capture job
    /// lag, query time and downstream backpressure also affect delivery latency.
    pub stream_poll_interval_ms: u64,
    /// Maximum events yielded by a single stream poll cycle.
    pub max_events_per_poll: usize,
    /// Allowlist of tables to stream, in `"schema.table"` format.
    ///
    /// When non-empty, only tables in this list are forwarded to the caller.
    /// Takes precedence over [`table_exclude_list`](SqlServerSourceConfig::table_exclude_list).
    /// An empty list means *all* tables are included.
    pub table_include_list: Vec<String>,
    /// Blocklist of tables to suppress, in `"schema.table"` format.
    ///
    /// Ignored when [`table_include_list`](SqlServerSourceConfig::table_include_list) is non-empty.
    /// An empty list means no tables are excluded.
    pub table_exclude_list: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CaptureInstanceMeta {
    capture_instance: String,
    schema: String,
    table: String,
    primary_key: Vec<String>,
    /// The captured columns with their declared types, read from `sys.columns` through
    /// the capture instance. See [`load_captured_columns_for_instance`].
    ///
    /// Computed columns are left out: change tables hold NULL for them.
    captured_columns: Vec<CatalogColumn>,
    /// Those of them whose NULL may only mean that SQL Server did not record the value.
    large_columns: Vec<LargeColumn>,
    /// The captured columns as a poll reads them, in the order of `captured_columns`.
    projection: Vec<ProjectedColumn>,
    /// Oldest LSN this capture instance can serve — `sys.fn_cdc_get_min_lsn`, read when
    /// the instance was first observed by this stream.
    ///
    /// Capture instances do not all begin at the same LSN. Enabling CDC on a second
    /// table, or adding a table to a pipeline that is already running, creates an
    /// instance whose floor is *later* than the stream's current window. Reading the floor lets
    /// the poll start each instance at `max(window_start, floor)`, so a window that opens below
    /// what an instance retains means one thing: cleanup removed changes nobody read.
    ///
    /// Deliberately **not** refreshed for an instance already known to the stream: if
    /// cleanup advances an instance's real floor past a window this connector has not
    /// read yet, that *is* data loss, and a stale floor here is what makes it surface
    /// instead of being silently clamped away.
    capture_floor: [u8; 10],
    /// `cdc.change_tables.create_date` as ISO 8601. A table may have two capture instances;
    /// when their floors are equal this orders them, and the newer one serves the table.
    created_at: String,
    /// The shape rows decoded against this instance are captured under, built once from the
    /// fields above by [`Self::with_shape`] so every row shares one `Arc`.
    shape: Option<Arc<crate::RowShape>>,
}

impl CaptureInstanceMeta {
    /// Fill [`Self::shape`] from the captured columns and primary key.
    fn with_shape(mut self) -> Self {
        self.shape = crate::source::schema_catalog::row_shape_from_catalog(
            &self.schema,
            &self.table,
            &self.captured_columns,
            &self.primary_key,
        );
        self
    }
}

/// Snapshot progress for a single captured table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSnapshot {
    /// Fully qualified `"schema.table"` name being snapshotted.
    pub table: String,
    /// Row count estimated when the snapshot started.
    ///
    /// An estimate, not a guarantee: rows may be inserted or deleted while the
    /// snapshot runs. Use it for progress reporting, not for completeness checks.
    pub total_rows: u64,
    /// Rows emitted for this table so far.
    pub rows_processed: u64,
    /// Keyset cursor marking the last row read, or `None` before the first chunk.
    pub cursor_position: Option<String>,
    /// Whether every row of this table has been emitted.
    pub is_complete: bool,
}

/// State of an in-progress or completed SQL Server snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlServerSnapshot {
    /// CDC LSN at which the snapshot read is consistent.
    ///
    /// Streaming resumes from this position so that changes committed during the
    /// snapshot are not lost.
    pub lsn_start: [u8; 10],
    /// Identifier for this snapshot run, carried in event metadata.
    pub snapshot_id: String,
    /// Per-table progress, in the order the tables are snapshotted.
    pub tables: Vec<TableSnapshot>,
}

/// SQL Server CDC stream state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlServerStream {
    /// Inclusive lower bound of the LSN window currently being read.
    pub lsn_start: [u8; 10],
    /// Inclusive upper bound of the LSN window currently being read.
    pub lsn_end: [u8; 10],
    /// Capture instances polled for this stream.
    pub change_tables: Vec<String>,
    /// Delay between polls, in milliseconds.
    ///
    /// SQL Server CDC is polling-based, so this is the dominant term in capture
    /// latency: p99 is roughly this value plus the capture agent's own delay.
    pub poll_interval_ms: u64,
    /// Resume point *within* the current window, set when a poll could not read the
    /// whole window because `max_events_per_poll` truncated the result set.
    ///
    /// While this is `Some`, the window is re-queried from the cursor rather than
    /// advanced — advancing would skip the unread remainder permanently.
    pub(crate) cursor: Option<parser::SqlServerCdcCursor>,
    /// The cursor the window continues from once `window_buffer` drains.
    ///
    /// Not yet [`Self::cursor`], which positions report: they must not pass rows the consumer
    /// has not been handed. Not dropped either, or the unread rest of the window would be.
    pub(crate) pending_cursor: Option<parser::SqlServerCdcCursor>,
    /// The last change a checkpoint says was delivered. The stream reads again from the start
    /// of that change's transaction, to number its events as before, and drops what precedes.
    pub(crate) delivered_through: Option<parser::SqlServerCdcCursor>,
}

#[derive(Debug, Clone)]
struct SqlServerRawChange {
    position: SqlServerCdcCursor,
    ts_ms: u64,
    row: serde_json::Value,
    /// For each of the instance's [`LargeColumn`]s, whether the update changed it.
    changed_large: Vec<bool>,
}

/// The transaction whose changes are being numbered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OpenTransaction {
    lsn: [u8; 10],
    events: u32,
}

impl SqlServerHandoff {
    fn has_no_gap(&self) -> bool {
        // Zero: nothing had been harvested, so the stream starts at the oldest change.
        self.snapshot_lsn_start == [0; 10]
            || self.stream_lsn_start <= increment_lsn(&self.snapshot_lsn_start)
    }
}

/// Live CDC stream handle for SQL Server.
pub struct SqlServerStreamHandle {
    config: SqlServerSourceConfig,
    stream: SqlServerStream,
    metas: Vec<CaptureInstanceMeta>,
    events_polled: u64,
    max_events_per_poll: usize,
    /// Which copy of the database this is; `None` when the server does not say.
    database_identity: Option<String>,
    /// Before-images (op 3) whose after-image (op 4) is on the next page.
    pending_update_befores: AHashMap<SqlServerCdcCursor, SqlServerRawChange>,
    open_transaction: Option<OpenTransaction>,
    /// Events collected from all capture instances in the current LSN window, sorted by
    /// LSN and waiting to be delivered in pages.
    ///
    /// SQL Server CDC requires polling each capture instance (table) independently.
    /// Without a merge-sort step the relative order of events across tables is
    /// determined by the poll loop iteration order — not by the commit LSN.
    ///
    /// It drains in `max_events_per_poll`-sized pages, and neither the window nor the cursor
    /// moves before it is empty, so a position never passes an event still in it.
    window_buffer: Vec<Event>,
}

/// Snapshot handle that reads captured tables in keyset-paginated chunks.
pub struct SqlServerSnapshotHandle {
    snapshot: SqlServerSnapshot,
    tables: Vec<TableSnapshotState>,
    client: Option<Arc<Mutex<SqlClient>>>,
    row_fetcher: Arc<dyn SqlServerSnapshotRowFetcher>,
    transaction_open: bool,
    offset_key: SnapshotOffsetKey,
    current_table: usize,
    next_chunk_index: u32,
}

impl SqlServerSnapshotHandle {
    fn new(
        snapshot: SqlServerSnapshot,
        tables: Vec<TableSnapshotState>,
        client: Option<SqlClient>,
        transaction_open: bool,
    ) -> Result<Self> {
        let client = client.map(|value| Arc::new(Mutex::new(value)));
        let row_fetcher: Arc<dyn SqlServerSnapshotRowFetcher> = if let Some(client_ref) = &client {
            Arc::new(LiveSqlServerSnapshotRowFetcher {
                client: client_ref.clone(),
            })
        } else {
            Arc::new(DisconnectedSqlServerSnapshotRowFetcher)
        };

        Ok(Self {
            snapshot,
            tables,
            client,
            row_fetcher,
            transaction_open,
            offset_key: SnapshotOffsetKey::generate()?,
            current_table: 0,
            next_chunk_index: 0,
        })
    }

    #[cfg(test)]
    fn new_with_fetcher(
        snapshot: SqlServerSnapshot,
        tables: Vec<TableSnapshotState>,
        row_fetcher: Arc<dyn SqlServerSnapshotRowFetcher>,
    ) -> Result<Self> {
        Ok(Self {
            snapshot,
            tables,
            client: None,
            row_fetcher,
            transaction_open: false,
            offset_key: SnapshotOffsetKey::generate()?,
            current_table: 0,
            next_chunk_index: 0,
        })
    }

    fn resume_from_checkpoint_payload(mut self, payload: &[u8]) -> Result<Self> {
        let state: SqlServerSnapshotCheckpointState =
            crate::source::snapshot_offset::decode_snapshot_checkpoint(payload, "sqlserver")?;
        let names = |tables: &mut dyn Iterator<Item = &TableSnapshot>| -> Vec<String> {
            tables.map(|table| table.table.clone()).collect()
        };
        let saved = names(&mut state.tables.iter());
        let requested = names(&mut self.tables.iter().map(|table| &table.snapshot));
        if saved != requested {
            return Err(Error::CheckpointError(format!(
                "the sqlserver snapshot checkpoint covers {saved:?}, but {requested:?} was \
                 requested. Restore that table list to finish the snapshot, or remove the \
                 checkpoint to start over"
            )));
        }

        self.snapshot.snapshot_id = state.snapshot_id;
        self.snapshot.lsn_start = state.lsn_start;
        self.offset_key = state.offset_key;
        self.current_table = state.current_table;
        self.next_chunk_index = state.next_chunk_index;
        for (table, saved) in self.tables.iter_mut().zip(state.tables) {
            table.snapshot = saved;
        }

        self.sync_snapshot_tables();
        Ok(self)
    }

    fn sync_snapshot_tables(&mut self) {
        self.snapshot.tables = self
            .tables
            .iter()
            .map(|table| table.snapshot.clone())
            .collect();
    }

    fn is_complete(&self) -> bool {
        self.tables.iter().all(|table| table.snapshot.is_complete)
    }
}

/// Where the stream takes over from a snapshot whose view was opened after everything through
/// `lsn` had been harvested, and so committed. Zero stays zero: nothing had been harvested.
fn stream_start_after_snapshot(lsn: &[u8; 10]) -> [u8; 10] {
    if *lsn == [0; 10] {
        *lsn
    } else {
        increment_lsn(lsn)
    }
}

/// Returns a monotonic u64 proxy for LSN ordering / distance calculations.
///
/// SQL Server LSN layout: `[vlfSeqNo:4][blockOffset:4][recordNo:2]`.
/// Taking the first 8 bytes as a big-endian u64 gives a value that increases
/// monotonically as the log advances and can be used for gap estimation.
fn lsn_bytes_to_u64_distance(lsn: &[u8; 10]) -> u64 {
    u64::from_be_bytes(lsn[..8].try_into().expect("slice is exactly 8 bytes"))
}

/// Whether a capture instance's source table is inside the configured filters.
///
/// Named separately from the row-event check so the two cannot drift: a capture instance
/// the operator excluded must be invisible to *every* path — the change-table poll, the
/// schema-change events derived from its metadata, and the capture-floor bookkeeping —
/// not merely to the rows it produces.
fn capture_instance_is_selected(config: &SqlServerSourceConfig, schema: &str, table: &str) -> bool {
    crate::source::table_is_allowed(
        Some(schema),
        table,
        &config.table_include_list,
        &config.table_exclude_list,
    )
}

// Active instances can have a NULL drop flag. Hide only confirmed orphans,
// so missing source permissions cannot make a partial catalog look complete.
const CAPTURE_CATALOG: &str = "SELECT ct.capture_instance, sc.name AS source_schema, tb.name AS source_name, \
             sys.fn_varbintohexstr(sys.fn_cdc_get_min_lsn(ct.capture_instance)) AS min_lsn_hex, \
             CONVERT(varchar(33), ct.create_date, 126) AS created_at, \
             HAS_PERMS_BY_NAME('cdc.' + QUOTENAME(ct.capture_instance + '_CT'), 'OBJECT', 'SELECT') \
             AS rows_readable \
             FROM cdc.change_tables ct \
             LEFT JOIN sys.tables tb ON ct.source_object_id = tb.object_id \
             LEFT JOIN sys.schemas sc ON tb.schema_id = sc.schema_id \
             WHERE tb.object_id IS NOT NULL OR ISNULL(ct.has_drop_pending, 0) = 0 \
             ORDER BY ct.capture_instance";

async fn load_capture_metas_for_config(
    config: &SqlServerSourceConfig,
    error_prefix: &str,
    require_non_empty_metas: bool,
    require_non_empty_columns: bool,
) -> Result<Vec<CaptureInstanceMeta>> {
    let mut client = query::connect_client(config).await?;
    let rows = client
        .query(CAPTURE_CATALOG, &[])
        .await
        .map_err(|error| {
            Error::SourceError(format!("{error_prefix} metadata query failed: {error}"))
        })?
        .into_first_result()
        .await
        .map_err(|error| {
            Error::SourceError(format!("{error_prefix} metadata decode failed: {error}"))
        })?;

    let mut metas = Vec::new();
    for row in rows {
        let capture_instance = row.get::<&str, _>(0).ok_or_else(|| {
            Error::SourceError(format!("{error_prefix} metadata missing capture_instance"))
        })?;
        let schema = row
            .get::<&str, _>(1)
            .ok_or_else(|| {
                Error::SourceError(format!("{error_prefix} metadata missing source_schema"))
            })?
            .to_string();
        let table = row
            .get::<&str, _>(2)
            .ok_or_else(|| {
                Error::SourceError(format!("{error_prefix} metadata missing source_name"))
            })?
            .to_string();

        // Apply the include/exclude lists here rather than only to the row events.
        //
        // `cdc.change_tables` lists every capture instance in the database, which is not
        // the same set the operator asked for. Reading them all meant a table the filter
        // excluded was still polled every cycle — and, worse, still produced
        // CREATE/ALTER/DROP_TABLE schema events carrying its full column list, because
        // those are derived from this metadata and never saw the filter. An exclusion is
        // an instruction about what may leave the database, so it has to bind the
        // metadata path too.
        if !capture_instance_is_selected(config, &schema, &table) {
            continue;
        }

        validate_capture_instance_name(capture_instance)?;
        let (captured_columns, large_columns, projection) =
            load_captured_columns_for_instance(&mut client, capture_instance, error_prefix).await?;
        if require_non_empty_columns && captured_columns.is_empty() {
            return Err(Error::SourceError(format!(
                "sqlserver capture instance '{capture_instance}' has no captured columns"
            )));
        }
        let primary_key =
            load_primary_key_columns_for_instance(&mut client, capture_instance, error_prefix)
                .await?;

        // `fn_cdc_get_min_lsn` returns NULL for an instance the capture job has not initialised
        // yet. A zero floor clamps nothing.
        let capture_floor = row
            .get::<&str, _>(3)
            .filter(|value| !value.is_empty())
            .map_or(Ok([0u8; 10]), lsn_hex_to_bytes)?;
        let created_at = row.get::<&str, _>(4).unwrap_or_default().to_string();

        metas.push(
            CaptureInstanceMeta {
                capture_instance: capture_instance.to_string(),
                schema,
                table,
                primary_key,
                captured_columns,
                large_columns,
                projection,
                capture_floor,
                created_at,
                shape: None,
            }
            .with_shape(),
        );
    }

    if require_non_empty_metas && metas.is_empty() {
        let filtered =
            !config.table_include_list.is_empty() || !config.table_exclude_list.is_empty();
        return Err(Error::SourceError(if filtered {
            format!(
                "sqlserver CDC has no capture instance matching the configured table \
                 filters (include: {:?}, exclude: {:?}). Either CDC is not enabled on \
                 those tables (sys.sp_cdc_enable_table), or the filter patterns do not \
                 match — entries are case-insensitive globs matched against \
                 'schema.table'.",
                config.table_include_list, config.table_exclude_list
            )
        } else {
            "sqlserver CDC has no capture instances; enable CDC on at least one table".into()
        }));
    }

    Ok(metas)
}

/// Render a SQL Server declared type from its catalog parts.
///
/// `cdc.captured_columns.column_type` carries the **base type name only** — that table has
/// six columns and none of them is a length, a precision or a scale — so a schema built
/// from it reports `decimal` for `decimal(12,4)` and `nvarchar` for `nvarchar(255)`. The
/// parts come from `sys.columns` instead, and this reassembles the declaration the way
/// the source spells it.
///
/// `max_length` is in **bytes**, so the Unicode types are halved: `nvarchar(255)` stores
/// 510 bytes. `-1` is the `(max)` forms. Types with no parameter pass through untouched
/// rather than acquiring a `(0)`.
fn format_sqlserver_type(base: &str, max_length: i16, precision: u8, scale: u8) -> String {
    let lowered = base.to_ascii_lowercase();
    match lowered.as_str() {
        "char" | "varchar" | "binary" | "varbinary" => {
            if max_length < 0 {
                format!("{lowered}(max)")
            } else {
                format!("{lowered}({max_length})")
            }
        }
        "nchar" | "nvarchar" => {
            if max_length < 0 {
                format!("{lowered}(max)")
            } else {
                format!("{lowered}({})", max_length / 2)
            }
        }
        "decimal" | "numeric" => format!("{lowered}({precision},{scale})"),
        // Fractional-second precision, which defaults to 7 and is routinely declared
        // lower. A consumer parsing the text form needs it to know how many digits to
        // expect after the seconds.
        "datetime2" | "datetimeoffset" | "time" => format!("{lowered}({scale})"),
        _ => lowered,
    }
}

/// Read a capture instance's columns with their **declared** types and nullability.
///
/// # Why this joins past `cdc.captured_columns`
///
/// `cc.column_type` is the base type name without length, precision or scale, so
/// `decimal(12,4)` would arrive as `decimal`. `sys.columns` has the parts, and reaching it
/// needs the source table, hence the join through `cdc.change_tables.source_object_id`:
/// `cdc.captured_columns.object_id` identifies the change table and `cc.column_id`
/// identifies the column in the source.
///
/// `sys.types` is joined on `user_type_id` rather than `system_type_id`, so an alias type
/// or a UDT reports its own name. That is the source's spelling, which is the contract.
async fn load_captured_columns_for_instance(
    client: &mut SqlClient,
    capture_instance: &str,
    error_prefix: &str,
) -> Result<(Vec<CatalogColumn>, Vec<LargeColumn>, Vec<ProjectedColumn>)> {
    let rows = client
        .query(
            "SELECT cc.column_name, t.name, c.max_length, c.precision, c.scale, c.is_nullable, \
                    cc.column_ordinal, c.system_type_id, cc.column_type \
             FROM cdc.captured_columns cc \
             JOIN cdc.change_tables ct ON cc.object_id = ct.object_id \
             LEFT JOIN sys.columns c \
               ON c.object_id = ct.source_object_id AND c.column_id = cc.column_id \
             LEFT JOIN sys.types t ON t.user_type_id = c.user_type_id \
             WHERE ct.capture_instance = @P1 AND ISNULL(c.is_computed, 0) = 0 \
             ORDER BY cc.column_id",
            &[&capture_instance],
        )
        .await
        .map_err(|error| {
            Error::SourceError(format!(
                "{error_prefix} captured columns query failed for '{capture_instance}': {error}"
            ))
        })?
        .into_first_result()
        .await
        .map_err(|error| {
            Error::SourceError(format!(
                "{error_prefix} captured columns decode failed for '{capture_instance}': {error}"
            ))
        })?;

    let mut columns = Vec::with_capacity(rows.len());
    let mut large = Vec::new();
    let mut projection = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(name) = row.get::<&str, _>(0).map(ToString::to_string) else {
            continue;
        };
        let max_length = row.get::<i16, _>(2).unwrap_or(0);
        // image, text, ntext. The id, because an alias type hides the name.
        let legacy = matches!(row.get::<u8, _>(7), Some(34 | 35 | 99));
        if legacy || max_length == -1 {
            large.push(LargeColumn {
                name: name.clone(),
                ordinal: row.get::<i32, _>(6).ok_or_else(|| {
                    Error::SourceError(format!(
                        "{error_prefix} column '{name}' of '{capture_instance}' has no ordinal"
                    ))
                })?,
                legacy,
            });
        }
        // The joins are `LEFT` on purpose: a captured column whose source column has
        // been dropped still has a row in `cdc.captured_columns`, and losing the
        // column from the schema entirely would describe a table the change rows do
        // not match. It is reported with an unknown type instead.
        let data_type = match row.get::<&str, _>(1) {
            Some(base) => format_sqlserver_type(
                base,
                max_length,
                row.get::<u8, _>(3).unwrap_or(0),
                row.get::<u8, _>(4).unwrap_or(0),
            ),
            None => CatalogColumn::UNKNOWN_TYPE.to_string(),
        };
        // The change table's own type: the source column may be an alias, or gone.
        projection.push(ProjectedColumn::new(
            &name,
            row.get::<&str, _>(8).unwrap_or_default(),
        ));
        columns.push(CatalogColumn {
            name,
            data_type,
            // A column the catalog cannot describe is reported nullable: the weaker
            // claim. A consumer that relaxes a column can be corrected; one that
            // tightens it rejects rows the source accepted.
            nullable: row.get::<bool, _>(5).unwrap_or(true),
        });
    }
    Ok((columns, large, projection))
}

async fn load_primary_key_columns_for_instance(
    client: &mut SqlClient,
    capture_instance: &str,
    error_prefix: &str,
) -> Result<Vec<String>> {
    let rows = client
        .query(
            "SELECT ic.column_name \
             FROM cdc.index_columns ic \
             JOIN cdc.change_tables ct ON ic.object_id = ct.object_id \
             WHERE ct.capture_instance = @P1 \
             ORDER BY ic.index_ordinal",
            &[&capture_instance],
        )
        .await
        .map_err(|error| {
            Error::SourceError(format!(
                "{error_prefix} primary key metadata query failed for '{capture_instance}': {error}"
            ))
        })?
        .into_first_result()
        .await
        .map_err(|error| {
            Error::SourceError(format!(
                "{error_prefix} primary key metadata decode failed for '{capture_instance}': {error}"
            ))
        })?;

    Ok(rows
        .into_iter()
        .filter_map(|row| row.get::<&str, _>(0).map(|value| value.to_string()))
        .collect())
}

#[async_trait]
impl StreamHandle for SqlServerStreamHandle {
    async fn next_events(&mut self, timeout_ms: u64) -> Result<Vec<Event>> {
        let schema_events = self.refresh_metas_and_collect_schema_events().await?;
        if !schema_events.is_empty() {
            self.events_polled = self
                .events_polled
                .saturating_add(schema_events.len() as u64);
            return Ok(schema_events);
        }
        if !self.window_buffer.is_empty() {
            return self.drain_page().await;
        }

        let deadline = std::time::Instant::now() + Duration::from_millis(timeout_ms);
        loop {
            match self.read_window_page().await? {
                WindowPage::Changes(changes, end) => {
                    self.window_buffer = self.number_changes(changes, end.as_ref())?;
                    self.events_polled = self
                        .events_polled
                        .saturating_add(self.window_buffer.len() as u64);
                    self.stream.pending_cursor = end.map(|end| end.cursor);
                    let page = self.drain_page().await?;
                    // Empty when a checkpoint covered it all, or it held before-images only.
                    if !page.is_empty() {
                        return Ok(page);
                    }
                    if std::time::Instant::now() >= deadline {
                        return Ok(page);
                    }
                    continue;
                }
                WindowPage::Empty => self.advance_window(true).await?,
                WindowPage::Unanswered => self.advance_window(false).await?,
            }

            if std::time::Instant::now() >= deadline {
                return Ok(vec![]);
            }
            let sleep_for = self
                .stream
                .poll_interval_ms
                .min(timeout_ms.max(1))
                .min(DEFAULT_STREAM_POLL_INTERVAL_MS);
            tokio::time::sleep(Duration::from_millis(sleep_for)).await;
        }
    }

    async fn save_position(
        &self,
        checkpoint: &mut dyn crate::checkpoint::Checkpoint,
    ) -> Result<()> {
        checkpoint.save(&self.offset(), self.events_polled).await
    }

    fn position_offset(&self) -> Option<Box<dyn Offset>> {
        Some(Box::new(self.offset()))
    }

    fn resume_offset_for(&self, event: &Event) -> Option<String> {
        // A schema event names its instance after the position; see `schema_event_offset`.
        let offset = &event.source.offset;
        Some(
            offset
                .split_once('#')
                .map_or(offset.as_str(), |(position, _)| position)
                .to_string(),
        )
    }

    async fn confirm_lsn(&mut self, _lsn: u64) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl SnapshotHandle for SqlServerSnapshotHandle {
    async fn next_chunk(&mut self, chunk_size: usize) -> Result<Vec<Event>> {
        next_sqlserver_snapshot_chunk(self, chunk_size).await
    }

    async fn checkpoint(
        &self,
        checkpoint: &mut dyn crate::checkpoint::Checkpoint,
        committed_event_count: u64,
    ) -> Result<()> {
        checkpoint_sqlserver_snapshot(self, checkpoint, committed_event_count).await
    }

    async fn finish(&mut self) -> Result<crate::source::SnapshotEnd> {
        finish_sqlserver_snapshot(self).await
    }

    fn stream_start(&self) -> Option<Box<dyn Offset>> {
        Some(Box::new(SqlServerOffset::new(lsn_bytes_to_hex(
            &stream_start_after_snapshot(&self.snapshot.lsn_start),
        ))))
    }
}

/// SQL Server connector lifecycle manager.
pub struct SqlServerConnection {
    config: SqlServerSourceConfig,
    logger: StructuredLogger,
    state: Arc<Mutex<ConnectionState>>,
    prereq_probe: Arc<dyn SqlServerPrereqProbe>,
    stream_poll_interval_ms: u64,
    max_events_per_poll: usize,
}

impl SqlServerConnection {
    /// Build a connection from the given configuration.
    ///
    /// Nothing is dialled here; call [`connect`](Self::connect) to establish the
    /// session and run the CDC prerequisite probes.
    pub fn new(config: SqlServerSourceConfig) -> Self {
        let stream_poll_interval_ms = config.stream_poll_interval_ms.max(1);
        let max_events_per_poll = config.max_events_per_poll.max(1);
        Self {
            config,
            logger: StructuredLogger::new("sqlserver"),
            state: Arc::new(Mutex::new(ConnectionState::default())),
            prereq_probe: Arc::new(LiveSqlServerPrereqProbe),
            stream_poll_interval_ms,
            max_events_per_poll,
        }
    }

    #[cfg(test)]
    fn with_probe(config: SqlServerSourceConfig, probe: Arc<dyn SqlServerPrereqProbe>) -> Self {
        let stream_poll_interval_ms = config.stream_poll_interval_ms.max(1);
        let max_events_per_poll = config.max_events_per_poll.max(1);
        Self {
            config,
            logger: StructuredLogger::new("sqlserver"),
            state: Arc::new(Mutex::new(ConnectionState::default())),
            prereq_probe: probe,
            stream_poll_interval_ms,
            max_events_per_poll,
        }
    }

    /// Establish the session and verify the CDC prerequisites.
    ///
    /// Requires database CDC by default. When enabled, the reader must have SELECT
    /// on the CDC metadata tables. Access to individual change tables is checked
    /// only when reading changes.
    pub async fn connect(&self) -> Result<()> {
        crate::source::warn_on_schema_agnostic_include_entries(
            "sqlserver",
            &self.config.table_include_list,
        );
        connect_sqlserver_with_probe(self).await
    }

    /// Close the session.
    ///
    /// Idempotent: closing an already-closed connection is a no-op.
    pub async fn close(&self) {
        let mut state = self.state.lock().await;
        if state.connected {
            self.logger.source_disconnected();
        }
        state.connected = false;
        state.snapshot_lsn_start = None;
        state.stream_lsn_start = None;
    }

    /// Whether the session is currently established.
    ///
    /// This reports the connector's own view, not liveness of the server. A socket that
    /// died without a FIN still reads as connected — use the runtime's `HealthVerdict`
    /// to distinguish "quiet" from "stalled".
    pub async fn is_connected(&self) -> bool {
        self.state.lock().await.connected
    }

    async fn ensure_connected(&self) -> Result<()> {
        if self.is_connected().await {
            Ok(())
        } else {
            Err(Error::StateError(
                "sqlserver connection must be established before starting stream".into(),
            ))
        }
    }

    async fn load_capture_metas(&self) -> Result<Vec<CaptureInstanceMeta>> {
        load_capture_metas_for_config(&self.config, "sqlserver change table", true, true).await
    }

    async fn load_snapshot_tables(
        &self,
        client: &mut SqlClient,
        tables: &[&str],
    ) -> Result<Vec<TableSnapshotState>> {
        if tables.is_empty() {
            return Err(Error::ConfigError(
                "sqlserver snapshot requires at least one table".into(),
            ));
        }

        let mut states = Vec::with_capacity(tables.len());

        for entry in tables {
            let (schema, table) = parse_schema_table(entry)?;
            let (catalog_columns, projection) =
                load_table_catalog_columns(client, schema.as_str(), table.as_str()).await?;
            if catalog_columns.is_empty() {
                return Err(Error::SourceError(format!(
                    "sqlserver snapshot table '{}.{}' has no columns",
                    schema, table
                )));
            }

            let keys = query::load_key_columns(client, &schema, &table).await?;
            let primary_key_columns: Vec<String> =
                keys.iter().map(|(name, _)| name.clone()).collect();
            let keys = keys
                .iter()
                .map(|(name, spec)| KeyColumn::new(name, spec))
                .collect::<Result<Vec<_>>>()?;
            if primary_key_columns.is_empty() {
                return Err(Error::SourceError(format!(
                    "sqlserver snapshot requires a PRIMARY KEY: {}.{}",
                    schema, table
                )));
            }

            let total_rows = self
                .query_table_row_count(client, schema.as_str(), table.as_str())
                .await?;

            states.push(TableSnapshotState {
                snapshot: TableSnapshot {
                    table: format!("{schema}.{table}"),
                    total_rows,
                    rows_processed: 0,
                    cursor_position: None,
                    is_complete: total_rows == 0,
                },
                schema,
                table,
                primary_key_columns,
                keys,
                projection,
                catalog_columns,
                shape: None,
            });
        }

        Ok(states)
    }

    /// Open the snapshot's view, where the database allows one. `false` without: each page then
    /// reads what is committed at that moment, and the stream carries what changed around it.
    async fn begin_snapshot_transaction(client: &mut SqlClient) -> Result<bool> {
        let state = client
            .query(
                "SELECT snapshot_isolation_state FROM sys.databases WHERE database_id = DB_ID()",
                &[],
            )
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "sqlserver snapshot isolation query failed: {error}"
                ))
            })?
            .into_row()
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "sqlserver snapshot isolation decode failed: {error}"
                ))
            })?
            .and_then(|row| row.get::<u8, _>(0));
        if state != Some(1) {
            tracing::warn!(
                target: "rustcdc::source::sqlserver",
                "ALLOW_SNAPSHOT_ISOLATION is OFF, so the snapshot is not one point in time: rows \
                 read later may be newer. The stream that follows brings every row to its \
                 current state. For a consistent snapshot, run ALTER DATABASE ... SET \
                 ALLOW_SNAPSHOT_ISOLATION ON",
            );
            return Ok(false);
        }

        query::run_batch(
            client,
            "SET TRANSACTION ISOLATION LEVEL SNAPSHOT; BEGIN TRANSACTION",
        )
        .await?;
        // A view that is not there reads as one that is, so ask.
        let open = query::query_i32(
            client,
            "snapshot transaction",
            "SELECT CASE WHEN @@TRANCOUNT = 1 AND transaction_isolation_level = 5 THEN 1 ELSE 0 \
             END FROM sys.dm_exec_sessions WHERE session_id = @@SPID",
        )
        .await?;
        if open != 1 {
            return Err(Error::SourceError(
                "sqlserver did not open a SNAPSHOT transaction for the snapshot".into(),
            ));
        }
        Ok(true)
    }

    async fn start_snapshot_internal(
        &mut self,
        tables: &[&str],
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn SnapshotHandle>> {
        start_sqlserver_snapshot_internal(self, tables, resume_from).await
    }

    /// Resume a snapshot from a persisted checkpoint offset.
    ///
    /// Tables already marked complete in the offset are skipped, and a partially read
    /// table continues from its keyset cursor rather than from row zero.
    pub async fn start_snapshot_from_checkpoint(
        &mut self,
        tables: &[&str],
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn SnapshotHandle>> {
        start_sqlserver_snapshot_from_checkpoint(self, tables, resume_from).await
    }

    /// Start a non-blocking incremental snapshot using the DBLog watermark pattern.
    pub async fn start_incremental_snapshot(
        &mut self,
        config: IncrementalSnapshotConfig,
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn StreamHandle>> {
        self.ensure_connected().await?;
        let resume_state = crate::source::incremental_snapshot_state_from_offset(resume_from);
        let inner = self.start_stream(resume_from).await?;
        let source_name = self.source_type().to_string();
        let handle = incremental_snapshot::start(
            inner,
            self.config.clone(),
            config,
            source_name,
            resume_state,
        )
        .await?;
        Ok(Box::new(handle))
    }

    async fn query_table_row_count(
        &self,
        client: &mut SqlClient,
        schema: &str,
        table: &str,
    ) -> Result<u64> {
        let sql = parser::build_snapshot_row_count_sql(schema, table);
        let rows = client
            .query(&sql, &[])
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "sqlserver snapshot row count query failed for '{}.{}': {error}",
                    schema, table
                ))
            })?
            .into_first_result()
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "sqlserver snapshot row count decode failed for '{}.{}': {error}",
                    schema, table
                ))
            })?;

        let count = rows
            .into_iter()
            .next()
            .and_then(|row| row.get::<i64, _>(0))
            .ok_or_else(|| {
                Error::SourceError(format!(
                    "sqlserver snapshot row count returned no value for '{}.{}'",
                    schema, table
                ))
            })?;
        u64::try_from(count).map_err(|_| {
            Error::SourceError(format!(
                "sqlserver snapshot row count was negative for '{}.{}'",
                schema, table
            ))
        })
    }
}

#[async_trait]
impl Source for SqlServerConnection {
    // The trait's defaults are no-ops, so without these a connector held as
    // `Box<dyn Source>` — registered with `register_source`, or wrapped — never connected.
    async fn connect(&self) -> Result<()> {
        SqlServerConnection::connect(self).await
    }

    async fn close(&self) {
        SqlServerConnection::close(self).await
    }

    async fn start_snapshot(&mut self, tables: &[&str]) -> Result<Box<dyn SnapshotHandle>> {
        self.start_snapshot_internal(tables, None).await
    }

    async fn start_stream(
        &mut self,
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn StreamHandle>> {
        start_sqlserver_stream(self, resume_from).await
    }

    async fn perform_handoff(
        &mut self,
        snapshot: &mut dyn SnapshotHandle,
        _stream: &mut dyn StreamHandle,
    ) -> Result<HandoffResult> {
        let (snapshot_lsn_start, stream_lsn_start) = {
            let state = self.state.lock().await;
            let snapshot_lsn_start = state.snapshot_lsn_start.ok_or_else(|| {
                Error::StateError(
                    "sqlserver perform_handoff requires start_snapshot to have been called first"
                        .into(),
                )
            })?;
            let stream_lsn_start = state.stream_lsn_start.ok_or_else(|| {
                Error::StateError(
                    "sqlserver perform_handoff requires start_stream to have been called first"
                        .into(),
                )
            })?;
            (snapshot_lsn_start, stream_lsn_start)
        };

        let handoff = SqlServerHandoff {
            snapshot_lsn_start,
            stream_lsn_start,
        };

        if !handoff.has_no_gap() {
            return Err(Error::StateError(format!(
                "sqlserver handoff detected a gap: stream start LSN {} is after snapshot start LSN {}",
                lsn_bytes_to_hex(&handoff.stream_lsn_start),
                lsn_bytes_to_hex(&handoff.snapshot_lsn_start)
            )));
        }

        let snapshot_end = snapshot.finish().await?.snapshot_end_ts;
        // Later streams of this connection start from a checkpoint or the oldest change.
        self.state.lock().await.snapshot_lsn_start = None;

        // Compute the LSN distance between the CDC maximum log position and the
        // stream start position as a proxy for capture-job backlog at handoff time.
        let stream_watermark_gap = match query::connect_client(&self.config).await {
            Ok(mut client) => query::max_lsn(&mut client).await.ok().map(|max_lsn| {
                lsn_bytes_to_u64_distance(&max_lsn)
                    .saturating_sub(lsn_bytes_to_u64_distance(&handoff.stream_lsn_start))
            }),
            Err(_) => None,
        };

        Ok(HandoffResult {
            snapshot_end_ts: Some(snapshot_end),
            stream_start_ts: Some(now_millis()),
            overlap_events_dropped: Some(0),
            stream_watermark_gap,
        })
    }

    fn source_type(&self) -> &str {
        SqlServerSourceConfig::source_type()
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            snapshot: true,
            snapshot_checkpoint_resume: true,
            handoff: true,
            ddl_capture: true,
            heartbeat: false,
            tls: cfg!(feature = "tls"),
            schema_introspection: true,
            truncate: false,
            incremental_snapshot: true,
        }
    }
}

/// Read a snapshot table's columns with their declared types and nullability, except the computed
/// ones: the stream cannot supply those, so neither does the snapshot.
///
/// `DATA_TYPE` plus the three length columns rather than a single field, because
/// `INFORMATION_SCHEMA.COLUMNS` has no assembled type string the way MySQL's does. A `(max)` column
/// reports `NULL` for `CHARACTER_MAXIMUM_LENGTH`, which is why the field is read as an `Option`.
async fn load_table_catalog_columns(
    client: &mut SqlClient,
    schema: &str,
    table: &str,
) -> Result<(Vec<CatalogColumn>, Vec<ProjectedColumn>)> {
    let rows = client
        .query(
            "SELECT COLUMN_NAME, COALESCE(DOMAIN_NAME, DATA_TYPE), \
                    CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, DATETIME_PRECISION, \
                    NUMERIC_SCALE, IS_NULLABLE, DATA_TYPE \
             FROM INFORMATION_SCHEMA.COLUMNS \
             WHERE TABLE_SCHEMA = @P1 AND TABLE_NAME = @P2 \
               AND ISNULL(COLUMNPROPERTY(OBJECT_ID(QUOTENAME(TABLE_SCHEMA) + '.' + \
                       QUOTENAME(TABLE_NAME)), COLUMN_NAME, 'IsComputed'), 0) = 0 \
             ORDER BY ORDINAL_POSITION",
            &[&schema, &table],
        )
        .await
        .map_err(|error| {
            Error::SourceError(format!(
                "sqlserver snapshot columns query failed for '{schema}.{table}': {error}"
            ))
        })?
        .into_first_result()
        .await
        .map_err(|error| {
            Error::SourceError(format!(
                "sqlserver snapshot columns decode failed for '{schema}.{table}': {error}"
            ))
        })?;

    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let name = row.get::<&str, _>(0)?.to_string();
            // `COALESCE(DOMAIN_NAME, DATA_TYPE)`: for an alias type `DATA_TYPE` is the
            // *base* system type while `DOMAIN_NAME` is the alias. The stream path
            // reads `sys.types` on `user_type_id`, which reports the alias — so
            // without the coalesce the snapshot and the stream would spell one column
            // two ways, which is the disagreement this whole change exists to remove.
            let base = row.get::<&str, _>(1).unwrap_or(CatalogColumn::UNKNOWN_TYPE);
            // `INFORMATION_SCHEMA` reports character length **in characters**, and
            // `-1` for the large-value `(max)` forms; `sys.columns` reports **bytes**,
            // and `-1` for the same forms. `format_sqlserver_type` speaks the
            // `sys.columns` convention, so the Unicode types are doubled here — but
            // the `-1` sentinel is a sentinel, not a length, and doubling it would
            // make it one.
            let max_length = match row.get::<i32, _>(2) {
                // Not a character or binary type: no length applies.
                None => -1,
                Some(-1) => -1,
                Some(len) => {
                    let bytes =
                        if matches!(base.to_ascii_lowercase().as_str(), "nchar" | "nvarchar") {
                            len.saturating_mul(2)
                        } else {
                            len
                        };
                    i16::try_from(bytes).unwrap_or(-1)
                }
            };
            let precision = row
                .get::<u8, _>(3)
                .or_else(|| row.get::<i16, _>(4).and_then(|v| u8::try_from(v).ok()))
                .unwrap_or(0);
            // `DATETIME_PRECISION` is the fractional-seconds scale for the temporal
            // types; `NUMERIC_SCALE` is the scale for the exact numerics.
            let scale = row
                .get::<i32, _>(5)
                .and_then(|v| u8::try_from(v).ok())
                .or_else(|| row.get::<i16, _>(4).and_then(|v| u8::try_from(v).ok()))
                .unwrap_or(0);
            let projected = ProjectedColumn::new(&name, row.get::<&str, _>(7).unwrap_or_default());
            let column = CatalogColumn {
                name,
                data_type: format_sqlserver_type(base, max_length, precision, scale),
                nullable: row
                    .get::<&str, _>(6)
                    .map(|value| value.eq_ignore_ascii_case("YES"))
                    .unwrap_or(true),
            };
            Some((column, projected))
        })
        .unzip())
}

#[cfg(test)]
mod tests {

    /// The `(max)` sentinel survives the snapshot path's unit conversion.
    ///
    /// `INFORMATION_SCHEMA.COLUMNS.CHARACTER_MAXIMUM_LENGTH` is in *characters* and returns
    /// `-1` for the large-value forms; `sys.columns.max_length` is in *bytes* and returns
    /// `-1` for the same forms. Converting one to the other means doubling the Unicode
    /// lengths — and `-1` is a sentinel, not a length, so doubling it makes it one.
    #[test]
    fn the_max_sentinel_is_not_a_length_to_convert() {
        // What the snapshot reader produces for `nvarchar(max)` after conversion, and for
        // `nvarchar(255)`, which INFORMATION_SCHEMA reports as 255 characters.
        assert_eq!(format_sqlserver_type("nvarchar", -1, 0, 0), "nvarchar(max)");
        assert_eq!(
            format_sqlserver_type("nvarchar", 255 * 2, 0, 0),
            "nvarchar(255)",
            "255 characters is 510 bytes, and the declared length is the character count"
        );
        assert_eq!(format_sqlserver_type("varchar", -1, 0, 0), "varchar(max)");
    }

    #[test]
    fn a_declared_type_is_reassembled_from_its_catalog_parts() {
        // `cdc.captured_columns.column_type` is the base name alone — the table has six
        // columns and none of them is a length, a precision or a scale. These are the
        // reassemblies that a consumer parsing text values actually needs.
        assert_eq!(format_sqlserver_type("decimal", 9, 12, 4), "decimal(12,4)");
        assert_eq!(format_sqlserver_type("varchar", 64, 0, 0), "varchar(64)");
        assert_eq!(
            format_sqlserver_type("nvarchar", 510, 0, 0),
            "nvarchar(255)",
            "max_length is in bytes; the Unicode types store two per character"
        );
        assert_eq!(
            format_sqlserver_type("nvarchar", -1, 0, 0),
            "nvarchar(max)",
            "-1 is the (max) form, not a length"
        );
        assert_eq!(
            format_sqlserver_type("varbinary", -1, 0, 0),
            "varbinary(max)"
        );
        assert_eq!(
            format_sqlserver_type("datetime2", 8, 27, 3),
            "datetime2(3)",
            "fractional-second precision, which a consumer needs to know how many digits \
             to expect"
        );
        assert_eq!(
            format_sqlserver_type("int", 4, 10, 0),
            "int",
            "a type with no parameter must not acquire a (0)"
        );
        assert_eq!(
            format_sqlserver_type("NVARCHAR", 100, 0, 0),
            "nvarchar(50)",
            "the spelling is normalised to lower case so one type has one spelling"
        );
    }

    use crate::core::Operation;
    use std::sync::Arc;

    use crate::checkpoint::{Checkpoint, InMemoryCheckpoint};
    use crate::{SecretProvider, SecretString};

    use super::*;

    type MockSnapshotRow = (String, serde_json::Value);

    struct MockProbe {
        snapshot: Option<SqlServerDatabaseStatus>,
        error_message: Option<String>,
    }

    #[async_trait]
    impl SqlServerPrereqProbe for MockProbe {
        async fn probe(&self, _config: &SqlServerSourceConfig) -> Result<SqlServerDatabaseStatus> {
            if let Some(message) = &self.error_message {
                return Err(Error::SourceError(message.clone()));
            }
            self.snapshot.ok_or_else(|| {
                Error::SourceError("mock probe missing prerequisite snapshot".into())
            })
        }
    }

    /// Serves one table's rows from behind the cursor, as the seek does.
    struct MockSnapshotRowFetcher(Vec<MockSnapshotRow>);

    impl MockSnapshotRowFetcher {
        fn with_pages(pages: Vec<Vec<MockSnapshotRow>>) -> Self {
            Self(pages.concat())
        }
    }

    #[async_trait]
    impl SqlServerSnapshotRowFetcher for MockSnapshotRowFetcher {
        async fn fetch_keyset_rows(
            &self,
            _table: &TableSnapshotState,
            cursor: Option<&str>,
            limit: usize,
        ) -> Result<Vec<MockSnapshotRow>> {
            let next = cursor
                .and_then(|cursor| self.0.iter().position(|(key, _)| key == cursor))
                .map_or(0, |index| index + 1);
            Ok(self.0.iter().skip(next).take(limit).cloned().collect())
        }
    }

    fn config() -> SqlServerSourceConfig {
        SqlServerSourceConfig {
            host: "localhost".into(),
            port: 1433,
            user: "sa".into(),
            password: "StrongPass!123".into(),
            database: "master".into(),
            instance_name: None,
            #[cfg(feature = "tls")]
            transport: TransportConfig::tls(),
            #[cfg(not(feature = "tls"))]
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            cdc_enabled: true,
            stream_poll_interval_ms: DEFAULT_STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        }
    }

    #[test]
    fn an_excluded_capture_instance_is_not_loaded_at_all() {
        // Not merely filtered out of the row stream: `cdc.change_tables` lists every
        // capture instance in the database, and the metadata drives the change-table
        // poll *and* the CREATE/ALTER/DROP_TABLE schema events. Those events carry the
        // table's full column list, so an excluded table that stayed in the metadata
        // leaked its schema to the sink on every capture-instance refresh.
        let mut cfg = config();
        cfg.table_exclude_list = vec!["dbo.secrets".into()];
        assert!(super::capture_instance_is_selected(&cfg, "dbo", "orders"));
        assert!(!super::capture_instance_is_selected(&cfg, "dbo", "secrets"));

        let mut allow = config();
        allow.table_include_list = vec!["dbo.orders".into()];
        assert!(super::capture_instance_is_selected(&allow, "dbo", "orders"));
        assert!(!super::capture_instance_is_selected(
            &allow, "dbo", "secrets"
        ));
    }

    #[test]
    fn config_validation_rejects_missing_values() {
        let mut cfg = config();
        cfg.host = String::new();
        assert!(cfg.validate().is_err());

        cfg = config();
        cfg.user = String::new();
        assert!(cfg.validate().is_err());

        cfg = config();
        cfg.password = SecretString::default();
        assert!(cfg.validate().is_err());

        cfg = config();
        cfg.stream_poll_interval_ms = 0;
        assert!(cfg.validate().is_err());

        cfg = config();
        cfg.max_events_per_poll = 0;
        assert!(cfg.validate().is_err());

        cfg = config();
        cfg.conn_timeout_secs = 301;
        assert!(cfg.validate().is_err());

        cfg = config();
        cfg.stream_poll_interval_ms = 60_001;
        assert!(cfg.validate().is_err());

        cfg = config();
        cfg.max_events_per_poll = 100_001;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn default_config_prefers_tls_when_available() {
        let cfg = SqlServerSourceConfig::default();
        #[cfg(feature = "tls")]
        assert!(cfg.transport.is_tls());
        #[cfg(not(feature = "tls"))]
        assert!(!cfg.transport.is_tls());
    }

    #[test]
    fn debug_redacts_password() {
        let cfg = config();
        let debug = format!("{cfg:?}");
        assert!(debug.contains("***redacted***"));
        assert!(!debug.contains("StrongPass!123"));
    }

    #[test]
    fn validation_accepts_provider_backed_passwords() {
        struct TestProvider;

        impl SecretProvider for TestProvider {
            fn resolve_secret(&self, reference: &str) -> Result<String> {
                Ok(format!("resolved-{reference}"))
            }
        }

        let mut cfg = config();
        cfg.password = SecretString::from_provider(
            "test-provider",
            "sqlserver/password",
            Arc::new(TestProvider),
        );

        assert!(cfg.validate().is_ok());
        assert!(cfg.to_tiberius_config().is_ok());
    }

    #[test]
    fn plaintext_transport_is_explicitly_supported() {
        let mut cfg = config();
        cfg.transport = TransportConfig::plaintext();

        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn transport_helper_methods_set_expected_mode() {
        let plaintext = SqlServerSourceConfig::default().with_plaintext_transport();
        assert!(!plaintext.transport.is_tls());

        let tls = plaintext.with_tls_transport();
        assert!(tls.transport.is_tls());
    }

    #[tokio::test]
    async fn source_capabilities_are_reported() {
        let connection = SqlServerConnection::with_probe(
            config(),
            Arc::new(MockProbe {
                snapshot: Some(SqlServerDatabaseStatus {
                    writable: Some(true),
                    metadata_access: Some(true),
                    is_cdc_enabled: true,
                    major_version: 16,
                }),
                error_message: None,
            }),
        );

        assert_eq!(connection.source_type(), "sqlserver");
        let capabilities = connection.capabilities();
        assert!(capabilities.snapshot);
        assert!(capabilities.handoff);
        assert!(
            !capabilities.heartbeat,
            "every poll opens its own connection"
        );
        assert!(capabilities.ddl_capture);
    }

    #[tokio::test]
    async fn connect_succeeds_when_prerequisites_pass() {
        let probe = Arc::new(MockProbe {
            snapshot: Some(SqlServerDatabaseStatus {
                writable: Some(true),
                metadata_access: Some(true),
                is_cdc_enabled: true,
                major_version: 16,
            }),
            error_message: None,
        });
        let connection = SqlServerConnection::with_probe(config(), probe);
        connection.connect().await.unwrap();
        assert!(connection.is_connected().await);
        connection.close().await;
        assert!(!connection.is_connected().await);
    }

    #[tokio::test]
    async fn connect_fails_when_authentication_fails() {
        let probe = Arc::new(MockProbe {
            snapshot: None,
            error_message: Some("authentication failed".into()),
        });
        let connection = SqlServerConnection::with_probe(config(), probe);
        let error = connection.connect().await.unwrap_err();
        assert!(matches!(error, Error::SourceError(_)));
    }

    #[tokio::test]
    async fn connect_fails_when_cdc_is_disabled() {
        let probe = Arc::new(MockProbe {
            snapshot: Some(SqlServerDatabaseStatus {
                writable: Some(true),
                metadata_access: Some(true),
                is_cdc_enabled: false,
                major_version: 16,
            }),
            error_message: None,
        });
        let connection = SqlServerConnection::with_probe(config(), probe);
        let error = connection.connect().await.unwrap_err();
        assert!(matches!(error, Error::SourceError(_)));
    }

    #[tokio::test]
    async fn reader_requires_positive_metadata_access() {
        let probe = Arc::new(MockProbe {
            snapshot: Some(SqlServerDatabaseStatus {
                writable: Some(true),
                metadata_access: Some(true),
                is_cdc_enabled: true,
                major_version: 16,
            }),
            error_message: None,
        });
        let reader = SqlServerConnection::with_probe(config(), probe.clone());
        reader.connect().await.unwrap();
        reader.close().await;
        for access in [None, Some(false)] {
            let denied = MockProbe {
                snapshot: Some(SqlServerDatabaseStatus {
                    metadata_access: access,
                    ..probe.snapshot.unwrap()
                }),
                error_message: None,
            };
            let connection = SqlServerConnection::with_probe(config(), Arc::new(denied));
            assert!(connection.connect().await.is_err());
        }
    }

    #[tokio::test]
    async fn connect_fails_for_unsupported_version() {
        let probe = Arc::new(MockProbe {
            snapshot: Some(SqlServerDatabaseStatus {
                writable: Some(true),
                metadata_access: Some(true),
                is_cdc_enabled: true,
                major_version: 12,
            }),
            error_message: None,
        });
        let connection = SqlServerConnection::with_probe(config(), probe);
        let error = connection.connect().await.unwrap_err();
        assert!(matches!(error, Error::SourceError(_)));
    }

    #[test]
    fn lsn_hex_round_trip() {
        // Parsing accepts either case; rendering normalizes to lowercase so it matches
        // `sys.fn_varbintohexstr`, which is what every LSN read back from the server
        // looks like.
        let bytes = lsn_hex_to_bytes("0x000000230000015A0004").unwrap();
        assert_eq!(lsn_bytes_to_hex(&bytes), "0x000000230000015a0004");
        assert_eq!(
            lsn_hex_to_bytes("0x000000230000015a0004").unwrap(),
            bytes,
            "lowercase must parse to the same bytes as uppercase"
        );
    }

    /// A handle with no capture instances, for exercising window bookkeeping.
    fn window_handle(lsn_start: [u8; 10], lsn_end: [u8; 10]) -> SqlServerStreamHandle {
        SqlServerStreamHandle {
            config: config(),
            stream: SqlServerStream {
                lsn_start,
                lsn_end,
                change_tables: vec!["dbo_users".into()],
                poll_interval_ms: 5000,
                cursor: None,
                pending_cursor: None,
                delivered_through: None,
            },
            metas: vec![],
            events_polled: 0,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            database_identity: None,
            pending_update_befores: AHashMap::new(),
            open_transaction: None,
            window_buffer: Vec::new(),
        }
    }

    fn users_meta(large: Vec<LargeColumn>) -> CaptureInstanceMeta {
        CaptureInstanceMeta {
            capture_instance: "dbo_users".into(),
            schema: "dbo".into(),
            table: "users".into(),
            primary_key: vec!["id".into()],
            captured_columns: vec!["id".into(), "name".into()],
            large_columns: large,
            projection: Vec::new(),
            capture_floor: [0u8; 10],
            created_at: String::new(),
            shape: None,
        }
    }

    /// A handle over `dbo.users` and, second, `dbo.orders`.
    fn two_table_handle() -> SqlServerStreamHandle {
        let mut handle = window_handle([1; 10], [9; 10]);
        let orders = CaptureInstanceMeta {
            capture_instance: "dbo_orders".into(),
            table: "orders".into(),
            ..users_meta(Vec::new())
        };
        handle.metas = vec![users_meta(Vec::new()), orders];
        handle
    }

    fn position(lsn: u8, seqval: u8, operation: i32) -> SqlServerCdcCursor {
        SqlServerCdcCursor {
            lsn: [lsn; 10],
            command: i32::from(seqval),
            seqval: [seqval; 10],
            operation,
        }
    }

    fn change(lsn: u8, seqval: u8, operation: i32, name: &str) -> SqlServerRawChange {
        SqlServerRawChange {
            position: position(lsn, seqval, operation),
            ts_ms: 1,
            row: serde_json::json!({"id": "1", "name": name}),
            changed_large: Vec::new(),
        }
    }

    fn numbers(events: &[Event]) -> Vec<(u32, Option<u32>)> {
        events
            .iter()
            .map(|event| event.transaction.as_ref().unwrap())
            .map(|tx| (tx.event_index, tx.total_events))
            .collect()
    }

    /// The change-table operations: insert, update as two rows (before, then after), delete.
    #[test]
    fn operation_mapping_produces_expected_events() {
        let mut handle = two_table_handle();
        let changes = vec![
            (0, change(2, 1, 2, "alice")),
            (0, change(3, 1, 3, "alice")),
            (0, change(3, 1, 4, "alice-v2")),
            (0, change(4, 1, 1, "alice-v2")),
        ];
        let events = handle.number_changes(changes, None).unwrap();
        let name = |row: Option<&serde_json::Value>| row.map(|row| row["name"].clone());
        let seen: Vec<_> = events
            .iter()
            .map(|e| (e.op, name(e.before.row()), name(e.after.as_ref())))
            .collect();
        let (v1, v2) = (serde_json::json!("alice"), serde_json::json!("alice-v2"));
        assert_eq!(
            seen,
            [
                (Operation::Insert, None, Some(v1.clone())),
                (Operation::Update, Some(v1), Some(v2.clone())),
                (Operation::Delete, Some(v2), None),
            ]
        );
    }

    /// Changes of one commit share its LSN, whatever their table, and are one transaction.
    #[test]
    fn changes_of_one_commit_are_one_transaction() {
        let mut handle = two_table_handle();
        let events = handle
            .number_changes(
                vec![
                    (0, change(2, 1, 2, "a")),
                    (1, change(2, 2, 3, "a")),
                    (1, change(2, 2, 4, "b")),
                    (0, change(2, 3, 1, "c")),
                    (0, change(5, 1, 2, "d")),
                ],
                None,
            )
            .unwrap();
        assert_eq!(
            numbers(&events),
            [(0, Some(3)), (1, Some(3)), (2, Some(3)), (0, Some(1))]
        );
        let ids: Vec<u64> = events
            .iter()
            .map(|event| event.transaction.as_ref().unwrap().tx_id)
            .collect();
        assert_eq!((ids[0], ids[1]), (ids[1], ids[2]));
        assert_ne!(ids[2], ids[3]);
        let offsets: std::collections::HashSet<&str> = events
            .iter()
            .map(|event| event.source.offset.as_str())
            .collect();
        assert_eq!(
            offsets.len(),
            events.len(),
            "every event has its own offset"
        );
    }

    /// A transaction larger than a page: its rows go out in parts, numbered on, and the last
    /// one carries the total.
    #[test]
    fn a_transaction_split_across_pages_is_numbered_through() {
        let mut handle = two_table_handle();
        let end = |cursor, inside_transaction| {
            Some(PageEnd {
                cursor,
                inside_transaction,
            })
        };
        let first = handle
            .number_changes(
                vec![(0, change(2, 1, 2, "a")), (0, change(2, 2, 3, "old"))],
                end(position(2, 2, 3), true).as_ref(),
            )
            .unwrap();
        assert_eq!(numbers(&first), [(0, None)]);
        let second = handle
            .number_changes(
                vec![(0, change(2, 2, 4, "new"))],
                end(position(2, 2, 4), false).as_ref(),
            )
            .unwrap();
        assert_eq!(numbers(&second), [(1, Some(2))]);
        assert_eq!(second[0].before.row().unwrap()["name"], "old");
        assert!(handle.pending_update_befores.is_empty());
    }

    /// A restart reads the last transaction again to number it alike, and delivers its rest.
    #[test]
    fn a_resume_inside_a_transaction_delivers_its_rest_numbered_as_before() {
        let changes = || {
            vec![
                (0, change(2, 1, 2, "a")),
                (0, change(2, 2, 3, "old")),
                (0, change(2, 2, 4, "new")),
                (0, change(2, 3, 2, "c")),
            ]
        };
        let all = two_table_handle().number_changes(changes(), None).unwrap();
        for delivered in 1..=all.len() {
            let mut handle = two_table_handle();
            handle.stream.lsn_start = [2; 10];
            let offset = handle.resume_offset_for(&all[delivered - 1]).unwrap();
            handle.stream.delivered_through = SqlServerCdcCursor::decode(&offset);
            assert_eq!(handle.position(), offset, "no progress yet");
            let rest = handle.number_changes(changes(), None).unwrap();
            assert_eq!(rest, all[delivered..]);
        }
    }

    /// Each instance is read for one change more than a page holds. The page ends where the
    /// first of them has changes nobody read, and rows of others beyond it wait.
    #[test]
    fn a_page_ends_where_the_first_instance_has_unread_changes() {
        let ends = |pages: Vec<Vec<SqlServerRawChange>>| {
            let (changes, end) = assemble_page(pages, 2);
            let read: Vec<(usize, u8, u8)> = changes
                .iter()
                .map(|(table, c)| (*table, c.position.lsn[0], c.position.seqval[0]))
                .collect();
            (read, end.map(|end| (end.cursor, end.inside_transaction)))
        };
        let insert = |lsn, seqval| change(lsn, seqval, 2, "x");
        assert_eq!(
            ends(vec![
                vec![insert(3, 1), insert(9, 1)],
                vec![insert(1, 1), insert(5, 1), insert(5, 2)],
            ]),
            (
                vec![(1, 1, 1), (0, 3, 1), (1, 5, 1)],
                Some((position(5, 1, 2), true))
            ),
        );
        // The transaction goes on in the other table only.
        assert_eq!(
            ends(vec![
                vec![insert(1, 1), insert(2, 1), insert(4, 1)],
                vec![insert(2, 2)],
            ]),
            (vec![(0, 1, 1), (0, 2, 1)], Some((position(2, 1, 2), true))),
        );
        assert_eq!(
            ends(vec![vec![insert(1, 1), insert(2, 1)], vec![]]),
            (vec![(0, 1, 1), (0, 2, 1)], None),
            "a full page with nothing behind it is the end of the window"
        );
    }

    /// While events wait in the buffer, a position names what was handed out before them.
    #[tokio::test]
    async fn a_position_does_not_pass_events_still_buffered() {
        let mut handle = two_table_handle();
        handle.max_events_per_poll = 2;
        handle.window_buffer = handle
            .number_changes(
                vec![
                    (0, change(2, 1, 2, "a")),
                    (0, change(3, 1, 2, "b")),
                    (1, change(4, 1, 2, "c")),
                ],
                None,
            )
            .unwrap();
        let last = position(4, 1, 2);
        handle.stream.pending_cursor = Some(last);
        let saved = |handle: &SqlServerStreamHandle| {
            let encoded = handle.position_offset().unwrap().encode().unwrap();
            SqlServerOffset::from_bytes(&encoded).unwrap().cursor
        };

        assert_eq!(handle.drain_page().await.unwrap().len(), 2);
        assert_eq!(saved(&handle), lsn_bytes_to_hex(&[1; 10]));
        // Needs no server: the window goes on from the cursor instead of moving.
        assert_eq!(handle.drain_page().await.unwrap().len(), 1);
        assert_eq!(saved(&handle), last.to_string());
        assert_eq!(handle.stream.lsn_start, [1; 10]);
    }

    /// SQL Server leaves large values out of before-images. An unchanged one is what the
    /// after-image says; the rest is unknown, which is not NULL.
    #[test]
    fn a_value_the_server_did_not_record_is_not_reported_as_null() {
        let large = |name: &str, ordinal, legacy| LargeColumn {
            name: name.into(),
            ordinal,
            legacy,
        };
        let mut handle = two_table_handle();
        handle.metas[0] = users_meta(vec![
            large("same_max", 2, false),
            large("was_null", 3, false),
            large("same_text", 4, true),
            large("new_text", 5, true),
        ]);
        let row = |same: Option<&str>, was: Option<&str>, text: Option<&str>, new: Option<&str>| {
            serde_json::json!({
                "id": "1", "same_max": same, "was_null": was, "same_text": text, "new_text": new,
            })
        };
        let with = |operation, row, changed: Vec<bool>| SqlServerRawChange {
            row,
            changed_large: changed,
            ..change(2, 1, operation, "")
        };
        let after = row(Some("m"), Some("set"), Some("t"), Some("n"));
        let events = handle
            .number_changes(
                vec![
                    (
                        0,
                        with(
                            3,
                            row(None, None, None, None),
                            vec![false, true, false, true],
                        ),
                    ),
                    (0, with(4, after.clone(), vec![false, true, false, true])),
                    (
                        0,
                        SqlServerRawChange {
                            position: position(3, 1, 1),
                            ..with(
                                1,
                                row(Some("m"), None, None, None),
                                vec![true, true, true, true],
                            )
                        },
                    ),
                ],
                None,
            )
            .unwrap();
        assert_eq!(events[0].after, Some(after));
        assert_eq!(
            events[0].before,
            crate::core::BeforeImage::full_with_holes(
                serde_json::json!({
                    "id": "1", "same_max": "m", "was_null": null, "same_text": "t",
                }),
                ["new_text"],
            )
        );
        assert_eq!(
            events[1].before,
            crate::core::BeforeImage::full_with_holes(
                serde_json::json!({"id": "1", "same_max": "m", "was_null": null}),
                ["same_text", "new_text"],
            )
        );
    }

    /// A stream row carries the capture instance's columns, declared types, nullability and
    /// key, and shares the instance's one `Arc` rather than building its own.
    #[test]
    fn sqlserver_rows_carry_the_capture_shape() {
        use crate::source::schema_catalog::CatalogColumn;

        let meta = CaptureInstanceMeta {
            capture_instance: "dbo_orders".into(),
            schema: "dbo".into(),
            table: "orders".into(),
            primary_key: vec!["id".into()],
            captured_columns: vec![
                CatalogColumn {
                    name: "id".into(),
                    data_type: "bigint".into(),
                    nullable: false,
                },
                CatalogColumn {
                    name: "note".into(),
                    data_type: "nvarchar(255)".into(),
                    nullable: true,
                },
            ],
            large_columns: Vec::new(),
            projection: Vec::new(),
            capture_floor: [0u8; 10],
            created_at: String::new(),
            shape: None,
        }
        .with_shape();

        let mut handle = two_table_handle();
        handle.metas = vec![meta.clone()];
        let row = handle
            .number_changes(vec![(0, change(2, 1, 2, "a"))], None)
            .unwrap()
            .remove(0);
        let shape = row
            .shape
            .as_ref()
            .expect("a captured row carries its shape");
        assert!(std::sync::Arc::ptr_eq(shape, meta.shape.as_ref().unwrap()));
        assert_eq!((shape.schema(), shape.table()), ("dbo", "orders"));
        let columns: Vec<_> = shape
            .columns()
            .unwrap()
            .iter()
            .map(|column| {
                (
                    column.name.as_str(),
                    column.data_type.as_str(),
                    column.nullable,
                )
            })
            .collect();
        assert_eq!(
            columns,
            [("id", "bigint", false), ("note", "nvarchar(255)", true)]
        );
        assert_eq!(shape.primary_key().unwrap(), ["id".to_string()]);
    }

    /// A schema event comes before the changes still unread, and so does its position.
    #[test]
    fn a_schema_event_resumes_before_the_unread_window() {
        let handle = two_table_handle();
        let events = handle.compute_schema_events_for_meta_refresh(&[]);
        assert_eq!(events.len(), 2);
        assert_ne!(events[0].source.offset, events[1].source.offset);
        for event in &events {
            assert_eq!(
                handle.resume_offset_for(event),
                Some(lsn_bytes_to_hex(&handle.stream.lsn_start))
            );
        }
    }

    #[test]
    fn metadata_refresh_emits_schema_change_events() {
        let mut handle = SqlServerStreamHandle {
            config: config(),
            stream: SqlServerStream {
                lsn_start: [0; 10],
                lsn_end: [1; 10],
                change_tables: vec!["dbo_users".into()],
                poll_interval_ms: 5000,
                cursor: None,
                pending_cursor: None,
                delivered_through: None,
            },
            metas: vec![CaptureInstanceMeta {
                capture_instance: "dbo_users".into(),
                schema: "dbo".into(),
                table: "users".into(),
                primary_key: vec!["id".into()],
                captured_columns: vec!["id".into(), "name".into()],
                large_columns: Vec::new(),
                projection: Vec::new(),
                capture_floor: [0u8; 10],
                created_at: String::new(),
                shape: None,
            }],
            events_polled: 0,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            database_identity: None,
            pending_update_befores: AHashMap::new(),
            open_transaction: None,
            window_buffer: Vec::new(),
        };

        let refreshed = vec![
            CaptureInstanceMeta {
                capture_instance: "dbo_users".into(),
                schema: "dbo".into(),
                table: "users".into(),
                primary_key: vec!["id".into()],
                captured_columns: vec!["id".into(), "name".into(), "email".into()],
                large_columns: Vec::new(),
                projection: Vec::new(),
                capture_floor: [0u8; 10],
                created_at: String::new(),
                shape: None,
            },
            CaptureInstanceMeta {
                capture_instance: "sales_orders".into(),
                schema: "sales".into(),
                table: "orders".into(),
                primary_key: vec!["order_id".into()],
                captured_columns: vec!["order_id".into(), "total".into()],
                large_columns: Vec::new(),
                projection: Vec::new(),
                capture_floor: [0u8; 10],
                created_at: String::new(),
                shape: None,
            },
        ];

        let events = handle.compute_schema_events_for_meta_refresh(&refreshed);
        assert_eq!(events.len(), 2);
        assert!(
            events
                .iter()
                .any(|event| event.op == Operation::SchemaChange)
        );
        assert!(events.iter().any(|event| {
            event
                .after
                .as_ref()
                .and_then(|value| value.get("ddl_type"))
                .and_then(|value| value.as_str())
                == Some("ALTER_TABLE")
        }));
        assert!(events.iter().any(|event| {
            event
                .after
                .as_ref()
                .and_then(|value| value.get("ddl_type"))
                .and_then(|value| value.as_str())
                == Some("CREATE_TABLE")
        }));

        handle.metas = refreshed;
        let second = handle.compute_schema_events_for_meta_refresh(&handle.metas);
        assert!(second.is_empty());
    }

    #[test]
    fn metadata_refresh_emits_drop_event_for_removed_capture_instance() {
        let handle = SqlServerStreamHandle {
            config: config(),
            stream: SqlServerStream {
                lsn_start: [0; 10],
                lsn_end: [2; 10],
                change_tables: vec!["dbo_users".into()],
                poll_interval_ms: 5000,
                cursor: None,
                pending_cursor: None,
                delivered_through: None,
            },
            metas: vec![CaptureInstanceMeta {
                capture_instance: "dbo_users".into(),
                schema: "dbo".into(),
                table: "users".into(),
                primary_key: vec!["id".into()],
                captured_columns: vec!["id".into(), "name".into()],
                large_columns: Vec::new(),
                projection: Vec::new(),
                capture_floor: [0u8; 10],
                created_at: String::new(),
                shape: None,
            }],
            events_polled: 0,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            database_identity: None,
            pending_update_befores: AHashMap::new(),
            open_transaction: None,
            window_buffer: Vec::new(),
        };

        let events = handle.compute_schema_events_for_meta_refresh(&[]);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].op, Operation::SchemaChange);
        let ddl_type = events[0]
            .after
            .as_ref()
            .and_then(|value| value.get("ddl_type"))
            .and_then(|value| value.as_str());
        assert_eq!(ddl_type, Some("DROP_TABLE"));
    }

    #[test]
    fn parse_schema_table_defaults_schema_and_validates_identifiers() {
        let (schema, table) = parse_schema_table("users").unwrap();
        assert_eq!(schema, "dbo");
        assert_eq!(table, "users");

        let (schema, table) = parse_schema_table("sales.orders").unwrap();
        assert_eq!(schema, "sales");
        assert_eq!(table, "orders");

        let (schema, table) = parse_schema_table("[sales-team].[orders.v2]").unwrap();
        assert_eq!(schema, "sales-team");
        assert_eq!(table, "orders.v2");

        assert!(parse_schema_table("sales.order-items").is_err());
        assert!(parse_schema_table("dbo.users;DROP TABLE audit").is_err());
        assert!(parse_schema_table("dbo.users --comment").is_err());
        assert!(parse_schema_table("[dbo].[users").is_err());
    }

    fn poll_sql(cursor: Option<&SqlServerCdcCursor>, before: Option<&[u8; 10]>) -> String {
        parser::build_cdc_poll_sql(
            "dbo_users",
            &[
                ProjectedColumn::new("id", "int"),
                ProjectedColumn::new("name", "varchar"),
            ],
            &[LargeColumn {
                name: "name".into(),
                ordinal: 2,
                legacy: false,
            }],
            128,
            (&[1; 10], &[9; 10]),
            cursor,
            before,
        )
    }

    #[test]
    fn a_poll_reads_the_change_table_in_command_order() {
        let sql = poll_sql(None, None);
        assert!(sql.contains("FROM cdc.[dbo_users_CT]"), "{sql}");
        assert!(sql.contains("c.[id] AS [0], c.[name] AS [1]"), "{sql}");
        assert_eq!(
            sql.matches("ORDER BY c.__$start_lsn, c.__$command_id, c.__$seqval, c.__$operation")
                .count(),
            2,
            "{sql}"
        );
        // Commit time must come from the LSN→time mapping, not the poll wall-clock.
        assert!(sql.contains("fn_cdc_map_lsn_to_time"), "{sql}");
        assert!(
            sql.contains("sys.fn_cdc_is_bit_set(2, c.__$update_mask)"),
            "{sql}"
        );
        // Cleanup moves the endpoint before it deletes, so only a later look sees both.
        let rows = sql.find("cdc.[dbo_users_CT]").unwrap();
        assert!(sql.find("fn_cdc_get_min_lsn('dbo_users')").unwrap() > rows);
    }

    /// An upgrade adds `__$command_id` to a change table, and the rows it already holds have none.
    #[test]
    fn a_change_from_before_the_command_id_is_read_and_passed() {
        let cursor = SqlServerCdcCursor {
            lsn: [2; 10],
            command: 0,
            seqval: [3; 10],
            operation: 3,
        };
        let sql = poll_sql(Some(&cursor), None);
        assert!(
            sql.contains("ISNULL(c.__$command_id, 0) AS command_id"),
            "{sql}"
        );
        assert_eq!(
            sql.matches("ISNULL(c.__$command_id, 0) = 0 AND").count(),
            2,
            "{sql}"
        );
        assert!(sql.contains("c.__$command_id > 0"), "{sql}");
    }

    #[test]
    fn a_poll_goes_on_behind_its_cursor_with_one_seek_per_range() {
        let cursor = SqlServerCdcCursor {
            lsn: [2; 10],
            command: 7,
            seqval: [3; 10],
            operation: 3,
        };
        let sql = poll_sql(Some(&cursor), Some(&[8; 10]));
        assert_eq!(sql.matches("UNION ALL").count(), 3, "{sql}");
        assert!(!sql.contains(" OR "), "{sql}");
        for range in [
            "c.__$command_id = 7 AND c.__$seqval = CONVERT(binary(10), \
             '0x03030303030303030303', 1) AND c.__$operation > 3",
            "c.__$command_id = 7 AND c.__$seqval > CONVERT",
            "c.__$command_id > 7",
            "c.__$start_lsn > CONVERT(binary(10), '0x02020202020202020202', 1)",
        ] {
            assert!(sql.contains(range), "{range}: {sql}");
        }
        assert_eq!(
            sql.matches("c.__$start_lsn < CONVERT(binary(10), '0x08080808080808080808', 1)")
                .count(),
            4,
            "every range stops where the newer instance takes over: {sql}"
        );

        // An instance that begins after the cursor has nothing to skip.
        let earlier = SqlServerCdcCursor {
            lsn: [0; 10],
            ..cursor
        };
        assert_eq!(poll_sql(Some(&earlier), None), poll_sql(None, None));
    }

    /// A sink skips by the log order, so it has to agree with the order changes are read in.
    #[test]
    fn the_log_order_is_the_cursors_order() {
        let at = |lsn, command, seqval, operation| SqlServerCdcCursor {
            lsn: [lsn; 10],
            command,
            seqval: [seqval; 10],
            operation,
        };
        let cursors = [
            at(1, 1, 9, 2),
            at(1, 2, 3, 1),
            at(1, 2, 3, 2),
            at(1, 2, 4, 1),
            at(1, 70_000, 1, 1),
            at(2, 0, 0, 1),
        ];
        assert!(cursors.is_sorted());
        for pair in cursors.windows(2) {
            assert!(pair[0].log_order(5) < pair[1].log_order(5), "{pair:?}");
        }
        assert_eq!(
            cursors[0]
                .log_order(5)
                .partial_cmp(&cursors[1].log_order(6)),
            None
        );
    }

    #[test]
    fn a_cursor_round_trips_through_the_checkpoint_offset() {
        let cursor = SqlServerCdcCursor {
            lsn: lsn_hex_to_bytes("0x0000002a0000015a0002").unwrap(),
            command: 12,
            seqval: lsn_hex_to_bytes("0x0000002a0000015a0003").unwrap(),
            operation: 4,
        };
        assert_eq!(
            cursor.to_string(),
            "0x0000002a0000015a0002:12:0x0000002a0000015a0003:4"
        );
        assert_eq!(
            SqlServerCdcCursor::decode(&cursor.to_string()),
            Some(cursor)
        );
        // A bare LSN is the window-boundary form and carries no cursor.
        assert_eq!(SqlServerCdcCursor::decode("0x0000002a0000015a0002"), None);
    }

    /// `UPDATE t SET id = id + 1` under a nonclustered key, as SQL Server records it: the log
    /// record of a row holds the delete of its old key and the insert of its new one.
    #[test]
    fn an_update_that_moves_keys_deletes_before_it_inserts() {
        let row = |command, record: u8, operation, id: &str| {
            let mut change = change(2, record, operation, "x");
            change.position.command = command;
            change.row["id"] = id.into();
            change
        };
        let (changes, _) = assemble_page(
            vec![vec![
                row(1, 1, 1, "1"),
                row(4, 1, 2, "2"),
                row(2, 2, 1, "2"),
                row(5, 2, 2, "3"),
            ]],
            10,
        );
        let events = two_table_handle().number_changes(changes, None).unwrap();
        let ops: Vec<Operation> = events.iter().map(|event| event.op).collect();
        assert_eq!(
            ops,
            [
                Operation::Delete,
                Operation::Delete,
                Operation::Insert,
                Operation::Insert
            ]
        );
    }

    #[test]
    fn lsn_hex_is_lowercase_to_match_server_rendering() {
        let hex = lsn_bytes_to_hex(&[0x0A, 0xBC, 0xDE, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(hex, hex.to_lowercase(), "LSN hex must be lowercase");
        assert!(hex.starts_with("0x0abcde"), "{hex}");
    }

    #[tokio::test]
    async fn snapshot_checkpoint_can_resume_handle_state() {
        let snapshot = SqlServerSnapshot {
            lsn_start: [1; 10],
            snapshot_id: "snap-1".into(),
            tables: vec![],
        };
        let table_state = TableSnapshotState {
            snapshot: TableSnapshot {
                table: "dbo.users".into(),
                total_rows: 10,
                rows_processed: 5,
                cursor_position: Some("[5]".into()),
                is_complete: false,
            },
            schema: "dbo".into(),
            table: "users".into(),
            primary_key_columns: vec!["id".into()],
            keys: vec![KeyColumn::new("id", "bigint").unwrap()],
            projection: vec![
                ProjectedColumn::new("id", "int"),
                ProjectedColumn::new("name", "int"),
            ],
            catalog_columns: Vec::new(),
            shape: None,
        };

        let mut handle =
            SqlServerSnapshotHandle::new(snapshot, vec![table_state], None, false).unwrap();
        handle.sync_snapshot_tables();
        handle.current_table = 0;
        handle.next_chunk_index = 3;

        let mut checkpoint = InMemoryCheckpoint::default();
        handle.checkpoint(&mut checkpoint, 11).await.unwrap();
        let payload = checkpoint.load().await.unwrap().unwrap().encode().unwrap();

        let resumed = SqlServerSnapshotHandle::new(
            SqlServerSnapshot {
                lsn_start: [0; 10],
                snapshot_id: "new".into(),
                tables: vec![],
            },
            vec![TableSnapshotState {
                snapshot: TableSnapshot {
                    table: "dbo.users".into(),
                    total_rows: 10,
                    rows_processed: 0,
                    cursor_position: None,
                    is_complete: false,
                },
                schema: "dbo".into(),
                table: "users".into(),
                primary_key_columns: vec!["id".into()],
                keys: vec![KeyColumn::new("id", "bigint").unwrap()],
                projection: vec![
                    ProjectedColumn::new("id", "int"),
                    ProjectedColumn::new("name", "int"),
                ],
                catalog_columns: Vec::new(),
                shape: None,
            }],
            None,
            false,
        )
        .unwrap()
        .resume_from_checkpoint_payload(&payload)
        .unwrap();

        let mut other_table = resumed.tables[0].clone();
        other_table.snapshot.table = "dbo.orders".into();
        let refused =
            SqlServerSnapshotHandle::new(resumed.snapshot.clone(), vec![other_table], None, false)
                .unwrap()
                .resume_from_checkpoint_payload(&payload);
        assert!(
            refused.is_err(),
            "a cursor of users says nothing about orders"
        );
        assert_eq!(resumed.snapshot.snapshot_id, "snap-1");
        assert_eq!(resumed.snapshot.lsn_start, [1; 10]);
        assert_eq!(resumed.next_chunk_index, 3);
        assert_eq!(resumed.tables[0].snapshot.rows_processed, 5);
        assert_eq!(
            resumed.tables[0].snapshot.cursor_position.as_deref(),
            Some("[5]")
        );
    }

    /// Rows come and go while a snapshot is stopped, or runs without a view: the table ends
    /// where its rows do, and not where the first count said.
    #[tokio::test]
    async fn a_table_ends_with_its_last_row_not_with_its_first_count() {
        for (counted, rows) in [(1, 3), (9, 3)] {
            let state = TableSnapshotState {
                snapshot: TableSnapshot {
                    table: "dbo.users".into(),
                    total_rows: counted,
                    rows_processed: 0,
                    cursor_position: None,
                    is_complete: false,
                },
                schema: "dbo".into(),
                table: "users".into(),
                primary_key_columns: vec!["id".into()],
                keys: vec![KeyColumn::new("id", "bigint").unwrap()],
                projection: vec![ProjectedColumn::new("id", "int")],
                catalog_columns: Vec::new(),
                shape: None,
            };
            let page = (0..rows)
                .map(|id| (format!("[{id}]"), serde_json::json!({ "id": id })))
                .collect();
            let mut handle = SqlServerSnapshotHandle::new_with_fetcher(
                SqlServerSnapshot {
                    lsn_start: [2; 10],
                    snapshot_id: "s".into(),
                    tables: vec![],
                },
                vec![state],
                Arc::new(MockSnapshotRowFetcher::with_pages(vec![page])),
            )
            .unwrap();
            let mut read = 0;
            assert!(handle.finish().await.is_err(), "nothing was read yet");
            loop {
                let chunk = handle.next_chunk(2).await.unwrap();
                read += chunk.len();
                if chunk.is_empty() {
                    break;
                }
            }
            assert_eq!(read, rows, "counted {counted}");
            handle.finish().await.unwrap();
            let start = handle.stream_start().unwrap();
            assert_eq!(start.source_type(), "sqlserver");
            assert_eq!(
                start.encode().unwrap(),
                SqlServerOffset::new("0x02020202020202020203")
                    .encode()
                    .unwrap()
            );
        }
    }

    #[tokio::test]
    async fn snapshot_large_table_is_chunked_in_order() {
        let snapshot = SqlServerSnapshot {
            lsn_start: [2; 10],
            snapshot_id: "snap-large".into(),
            tables: vec![],
        };
        let table_state = TableSnapshotState {
            snapshot: TableSnapshot {
                table: "dbo.users".into(),
                total_rows: 5,
                rows_processed: 0,
                cursor_position: None,
                is_complete: false,
            },
            schema: "dbo".into(),
            table: "users".into(),
            primary_key_columns: vec!["id".into()],
            keys: vec![KeyColumn::new("id", "bigint").unwrap()],
            projection: vec![
                ProjectedColumn::new("id", "int"),
                ProjectedColumn::new("name", "int"),
            ],
            catalog_columns: Vec::new(),
            shape: None,
        };

        let fetcher = Arc::new(MockSnapshotRowFetcher::with_pages(vec![
            vec![
                ("[1]".into(), serde_json::json!({"id": 1, "name": "u1"})),
                ("[2]".into(), serde_json::json!({"id": 2, "name": "u2"})),
            ],
            vec![
                ("[3]".into(), serde_json::json!({"id": 3, "name": "u3"})),
                ("[4]".into(), serde_json::json!({"id": 4, "name": "u4"})),
            ],
            vec![("[5]".into(), serde_json::json!({"id": 5, "name": "u5"}))],
        ]));

        let mut handle =
            SqlServerSnapshotHandle::new_with_fetcher(snapshot, vec![table_state], fetcher)
                .unwrap();

        let c1 = handle.next_chunk(2).await.unwrap();
        let c2 = handle.next_chunk(2).await.unwrap();
        let c3 = handle.next_chunk(2).await.unwrap();
        let c4 = handle.next_chunk(2).await.unwrap();

        assert_eq!(c1.len(), 2);
        assert_eq!(c2.len(), 2);
        assert_eq!(c3.len(), 1);
        assert!(c4.is_empty());

        assert_eq!(
            c1[0].snapshot.as_ref().map(|snapshot| snapshot.chunk_index),
            Some(0)
        );
        assert_eq!(
            c2[0].snapshot.as_ref().map(|snapshot| snapshot.chunk_index),
            Some(1)
        );
        assert_eq!(
            c3[0].snapshot.as_ref().map(|snapshot| snapshot.chunk_index),
            Some(2)
        );
        assert_eq!(
            c3[0]
                .snapshot
                .as_ref()
                .map(|snapshot| snapshot.is_last_chunk),
            Some(true)
        );
    }

    #[tokio::test]
    async fn snapshot_interrupt_resume_has_no_duplicate_rows() {
        let initial_snapshot = SqlServerSnapshot {
            lsn_start: [3; 10],
            snapshot_id: "snap-resume".into(),
            tables: vec![],
        };
        let table_state = TableSnapshotState {
            snapshot: TableSnapshot {
                table: "dbo.users".into(),
                total_rows: 5,
                rows_processed: 0,
                cursor_position: None,
                is_complete: false,
            },
            schema: "dbo".into(),
            table: "users".into(),
            primary_key_columns: vec!["id".into()],
            keys: vec![KeyColumn::new("id", "bigint").unwrap()],
            projection: vec![
                ProjectedColumn::new("id", "int"),
                ProjectedColumn::new("name", "int"),
            ],
            catalog_columns: Vec::new(),
            shape: None,
        };

        let fetcher = Arc::new(MockSnapshotRowFetcher::with_pages(vec![
            (1..=5)
                .map(|id| (format!("[{id}]"), serde_json::json!({"id": id})))
                .collect(),
        ]));

        let mut first = SqlServerSnapshotHandle::new_with_fetcher(
            initial_snapshot,
            vec![table_state.clone()],
            fetcher.clone(),
        )
        .unwrap();
        let first_chunk = first.next_chunk(2).await.unwrap();
        assert_eq!(first_chunk.len(), 2);

        let mut checkpoint = InMemoryCheckpoint::default();
        first.checkpoint(&mut checkpoint, 13).await.unwrap();
        let payload = checkpoint.load().await.unwrap().unwrap().encode().unwrap();

        let mut resumed = SqlServerSnapshotHandle::new_with_fetcher(
            SqlServerSnapshot {
                lsn_start: [0; 10],
                snapshot_id: "new".into(),
                tables: vec![],
            },
            vec![table_state],
            fetcher,
        )
        .unwrap()
        .resume_from_checkpoint_payload(&payload)
        .unwrap();

        let mut resumed_events = Vec::new();
        loop {
            let batch = resumed.next_chunk(2).await.unwrap();
            if batch.is_empty() {
                break;
            }
            resumed_events.extend(batch);
        }

        let mut ids = Vec::new();
        for event in first_chunk.into_iter().chain(resumed_events.into_iter()) {
            let id = event
                .after
                .as_ref()
                .and_then(|row| row.get("id"))
                .and_then(|value| value.as_i64())
                .unwrap();
            ids.push(id);
        }

        assert_eq!(ids, vec![1, 2, 3, 4, 5]);
        let unique = ids
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(unique.len(), 5);
    }

    /// The row count was taken when the snapshot began. Rows inserted ahead of the cursor since
    /// then must not use up the count and leave the table's last rows unread.
    #[tokio::test]
    async fn a_table_that_grew_before_a_resume_is_read_to_its_end() {
        let table_state = |total_rows| TableSnapshotState {
            snapshot: TableSnapshot {
                table: "dbo.users".into(),
                total_rows,
                rows_processed: 0,
                cursor_position: None,
                is_complete: false,
            },
            schema: "dbo".into(),
            table: "users".into(),
            primary_key_columns: vec!["id".into()],
            keys: vec![KeyColumn::new("id", "bigint").unwrap()],
            projection: vec![ProjectedColumn::new("id", "int")],
            catalog_columns: Vec::new(),
            shape: None,
        };
        let snapshot = || SqlServerSnapshot {
            lsn_start: [3; 10],
            snapshot_id: "snap".into(),
            tables: vec![],
        };
        let page = |ids: &[i64]| -> Vec<MockSnapshotRow> {
            ids.iter()
                .map(|id| (format!("[{id}]"), serde_json::json!({"id": id})))
                .collect()
        };
        let mut first = SqlServerSnapshotHandle::new_with_fetcher(
            snapshot(),
            vec![table_state(3)],
            Arc::new(MockSnapshotRowFetcher::with_pages(vec![page(&[
                10, 20, 30,
            ])])),
        )
        .unwrap();
        let first_rows = first.next_chunk(1).await.unwrap();
        let mut checkpoint = InMemoryCheckpoint::default();
        first.checkpoint(&mut checkpoint, 1).await.unwrap();
        let payload = checkpoint.load().await.unwrap().unwrap().encode().unwrap();

        // 11 was inserted while the snapshot was down; 20 and 30 were there all along.
        let mut runs = Vec::new();
        for _ in 0..2 {
            let mut resumed = SqlServerSnapshotHandle::new_with_fetcher(
                snapshot(),
                vec![table_state(4)],
                Arc::new(MockSnapshotRowFetcher::with_pages(vec![page(&[
                    10, 11, 20, 30,
                ])])),
            )
            .unwrap()
            .resume_from_checkpoint_payload(&payload)
            .unwrap();
            let mut rows = Vec::new();
            loop {
                let chunk = resumed.next_chunk(2).await.unwrap();
                if chunk.is_empty() {
                    break;
                }
                rows.extend(chunk);
            }
            resumed
                .finish()
                .await
                .expect("a changed row count is not an inconsistency");
            runs.push(rows);
        }
        let ids: Vec<i64> = runs[0]
            .iter()
            .map(|event| event.after.as_ref().unwrap()["id"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, vec![11, 20, 30]);

        // A row read again after a second restart is recognised by its offset, which does not
        // spell the key out.
        assert_eq!(runs[0][0].source.offset, runs[1][0].source.offset);
        assert_ne!(first_rows[0].source.offset, runs[0][0].source.offset);
        assert!(!runs[0][2].source.offset.contains("[30]"));
    }

    /// The stream starts one LSN past what had been harvested before the view opened; later is
    /// a gap.
    #[test]
    fn handoff_no_gap_validation() {
        let harvested = lsn_hex_to_bytes("0x000000230000015A0008").unwrap();
        let start = stream_start_after_snapshot(&harvested);
        let handoff = |stream_lsn_start| SqlServerHandoff {
            snapshot_lsn_start: harvested,
            stream_lsn_start,
        };
        assert!(handoff(harvested).has_no_gap());
        assert!(handoff(start).has_no_gap());
        assert!(!handoff(increment_lsn(&start)).has_no_gap());
        assert!(
            SqlServerHandoff {
                snapshot_lsn_start: [0; 10],
                stream_lsn_start: harvested,
            }
            .has_no_gap(),
            "nothing had been harvested, so nothing precedes the stream"
        );
        assert_eq!(stream_start_after_snapshot(&[0; 10]), [0; 10]);
    }
}
