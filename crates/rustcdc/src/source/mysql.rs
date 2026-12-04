//! MySQL source configuration, connection lifecycle, and validation helpers.

use std::{collections::VecDeque, sync::Arc, time::Duration};

use async_trait::async_trait;
use futures_util::StreamExt;
use mysql_async::{Pool as MySqlPool, prelude::Queryable};

use connections::MysqlConnections;
use mysql_async::{BinlogStream, BinlogStreamRequest, Conn as MySqlBinlogConn};
use mysql_common::{
    binlog::{
        events::{EventData, RowsEventData, TableMapEvent},
        row::BinlogRow,
    },
    packets::Sid,
    value::Value as MysqlValue,
};
use tokio::{sync::Mutex, task::JoinHandle};

use crate::{
    checkpoint::{GenericOffset, MysqlOffset},
    core::{Error, Event, Offset, Result, SecretString, StructuredLogger, TransportConfig},
    ddl_capture::{DdlDialect, extract_captured_ddl},
    source::{
        ConnectorCapabilities, DatabaseAuthMode, HandoffResult, IncrementalSnapshotConfig,
        SnapshotEnd, SnapshotHandle, Source, StreamHandle,
    },
};
use serde::{Deserialize, Serialize};

mod config;
mod connections;
/// GTID sets, which the incremental snapshot brackets chunk reads with.
///
/// A binlog file-and-position advances at the binlog *flush* stage, before the engine commit
/// that makes rows visible; `Executed_Gtid_Set` is updated after it. See the module docs.
mod gtid;
mod handoff;
pub mod incremental_snapshot;
mod parser;
mod query;
mod row_shape;
mod snapshot_chunk;
mod snapshot_start;
mod state;
mod stream_messages;
mod stream_start;
mod transaction_id;

use self::{
    parser::{
        mysql_qualified_table_name_from_reference, parse_truncate_target, quoted_mysql_identifier,
    },
    query::{
        EnumSetLabels, binlog_row_to_mysql_row, format_gtid, mysql_json_value_to_param,
        mysql_row_to_json, mysql_row_to_json_with_labels, mysql_value_to_json,
        primary_key_columns_from_row,
    },
    state::{
        ConnectionState, MysqlBinlogMessage, MysqlRowChange, MysqlStream, SnapshotCheckpointState,
        StreamState, TableSnapshotState,
    },
};
use crate::source::helpers::now_millis;
use handoff::mysql_handoff_result;
use snapshot_chunk::next_snapshot_chunk;
use snapshot_start::begin_snapshot_and_collect_table_states;
use stream_start::resolve_stream_start_position;

const HEARTBEAT_SECS: u64 = 60;
const DEFAULT_SNAPSHOT_CHUNK_SIZE: usize = 5_000;
const STREAM_POLL_INTERVAL_MS: u64 = 50;
const MAX_EVENTS_PER_POLL: usize = 1_000;

/// Identifies the server dialect for a MySQL-protocol connection.
///
/// Both MySQL and MariaDB use the same binlog wire protocol and `mysql_async`
/// driver. The flavor affects `source_type()` (and therefore checkpoint file
/// names) and structured log labels, but not connection or decoding logic.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ServerFlavor {
    /// Oracle MySQL. GTIDs are `uuid:interval`.
    #[default]
    Mysql,
    /// MariaDB. GTIDs are `domain-server-sequence` and are **not** interchangeable with
    /// MySQL's format; the flavor also selects the checkpoint file namespace.
    MariaDb,
}

impl ServerFlavor {
    /// The short name used as `source_type()` and in log labels.
    pub const fn source_name(self) -> &'static str {
        match self {
            Self::Mysql => "mysql",
            Self::MariaDb => "mariadb",
        }
    }

    /// The source type used for snapshot checkpoint offsets.
    pub const fn snapshot_source_name(self) -> &'static str {
        match self {
            Self::Mysql => "mysql_snapshot",
            Self::MariaDb => "mariadb_snapshot",
        }
    }
}

/// Configuration for a MySQL CDC connection.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MysqlSourceConfig {
    /// Server hostname or IP.
    pub host: String,
    /// Server port.
    #[serde(default = "MysqlSourceConfig::default_port")]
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
    /// Default database for unqualified table references.
    pub database: String,
    /// Replication server id, unique across every replica of this server.
    ///
    /// Defaults to `0`, which the server rejects — deliberately, as a tripwire. Two
    /// connectors sharing an id silently steal each other's binlog stream.
    pub server_id: u32,
    /// Position by GTID set rather than by binlog file and position.
    ///
    /// Binlog coordinates are server-local, so a file+position resume after a failover
    /// reads an unrelated point in an unrelated file. Enable this wherever failover is
    /// possible.
    #[serde(default)]
    pub gtid_mode_enabled: bool,
    /// Verify `binlog_format = ROW` at connect time.
    #[serde(default = "MysqlSourceConfig::default_binlog_format_check")]
    pub binlog_format_check: bool,
    /// Transport mode. TLS by default; plaintext is an explicit, loudly-logged opt-in.
    #[serde(default)]
    pub transport: TransportConfig,
    /// Connection timeout in seconds.
    #[serde(default = "MysqlSourceConfig::default_conn_timeout_secs")]
    pub conn_timeout_secs: u64,
    /// Stream poll interval in milliseconds.
    #[serde(default = "MysqlSourceConfig::default_stream_poll_interval_ms")]
    pub stream_poll_interval_ms: u64,
    /// Maximum events yielded by a single stream poll cycle.
    #[serde(default = "MysqlSourceConfig::default_max_events_per_poll")]
    pub max_events_per_poll: usize,
    /// Identifies the server dialect (MySQL or MariaDB).
    ///
    /// Defaults to `ServerFlavor::Mysql`. Set to `ServerFlavor::MariaDb` when
    /// connecting to a MariaDB server so that `source_type()` returns `"mariadb"`
    /// and checkpoints use a separate `checkpoint_mariadb.json` file.
    #[serde(default)]
    pub server_flavor: ServerFlavor,
    /// Allowlist of tables to stream, in `"schema.table"` format.
    ///
    /// When non-empty, only tables in this list are forwarded to the caller.
    /// Takes precedence over [`table_exclude_list`](MysqlSourceConfig::table_exclude_list).
    /// An empty list means *all* tables are included.
    #[serde(default)]
    pub table_include_list: Vec<String>,
    /// Blocklist of tables to suppress, in `"schema.table"` format.
    ///
    /// Ignored when [`table_include_list`](MysqlSourceConfig::table_include_list) is non-empty.
    /// An empty list means no tables are excluded.
    #[serde(default)]
    pub table_exclude_list: Vec<String>,
    /// Wall-clock budget in milliseconds for draining overlap events during snapshot-to-stream
    /// handoff deduplication.
    ///
    /// During handoff, the connector polls the stream for events that overlap between the
    /// snapshot consistent-read LSN and the stream start position. For high-traffic tables
    /// with large batches, a hard poll-count cap can be exhausted before overlap is fully
    /// drained, silently delivering duplicate rows.
    ///
    /// This budget replaces the legacy hard-coded `polls < 8` cap with an explicit
    /// wall-clock limit. When the budget is exhausted with remaining overlap events,
    /// a `tracing::warn!` is emitted with the residual count.
    ///
    /// Set to `0` to disable the budget (unlimited drain time — not recommended
    /// for latency-sensitive deployments). Default: `stream_poll_interval_ms * 8`.
    #[serde(default = "MysqlSourceConfig::default_handoff_overlap_drain_budget_ms")]
    pub handoff_overlap_drain_budget_ms: u64,
    /// Bytes of one open transaction's decoded events held until its XID, by their
    /// estimated JSON size (their size in memory is several times larger).
    ///
    /// Past it, events are released as they come with `total_events: None`; the last carries
    /// the total, and a checkpoint inside the transaction records how much was delivered.
    ///
    /// Default: 256 MiB.
    #[serde(default = "MysqlSourceConfig::default_transaction_buffer_bytes")]
    pub transaction_buffer_bytes: u64,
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
/// Durable state of a MySQL bulk snapshot, including the binlog position it was taken at.
pub struct MysqlSnapshot {
    /// Per-table progress.
    pub tables: Vec<TableSnapshot>,
    /// Stable identifier carried on every emitted row's `SnapshotMetadata`.
    pub snapshot_id: String,
    /// Unix epoch milliseconds when the snapshot started.
    pub snapshot_start_ts: u64,
    /// Binlog file the snapshot's consistent view corresponds to.
    pub binlog_file: String,
    /// Binlog position the snapshot's consistent view corresponds to.
    pub binlog_pos: u32,
    /// Executed GTID set at the snapshot's consistent view.
    ///
    /// This is what the stream resumes from at handoff. Losing it forces a resume by
    /// file+position, which is server-local.
    pub gtid: String,
}

/// A MySQL bulk snapshot in progress.
pub struct MysqlSnapshotHandle {
    source_name: String,
    snapshot: MysqlSnapshot,
    tables: Vec<TableSnapshotState>,
    connection: Option<mysql_async::Conn>,
    transaction_open: bool,
    current_table: usize,
    next_chunk_index: u32,
    emitted_rows: u64,
}

#[async_trait]
trait MysqlBinlogProvider: Send + Sync {
    /// Read up to `max_events` binlog messages, returning by `deadline` at the latest.
    ///
    /// `deadline` is not advisory. Bounded by `max_events` alone, a writer that keeps
    /// producing never lets the loop break early: it accumulates to the cap, and the first
    /// event of a 1,000-event batch waits for the other 999 — hundreds of milliseconds of
    /// capture latency that the caller's `max_poll_wait_ms` is meant to bound. See
    /// `binlog_read_timeout` for the measured effect.
    ///
    /// Returning fewer events than `max_events` is always correct: the remainder stays in
    /// the stream and arrives on the next poll.
    async fn poll_events(
        &mut self,
        max_events: usize,
        deadline: std::time::Instant,
    ) -> Result<Vec<MysqlBinlogMessage>>;
}

struct LiveMysqlBinlogProvider {
    stream: BinlogStream,
    binlog_file: String,
    next_pos: u32,
    tx: transaction_id::TransactionTracker,
    poll_interval_ms: u64,
    /// Binlog event types already warned about, so an unrecognised type produces one
    /// log line rather than one per event.
    warned_event_types: std::collections::HashSet<u8>,
}

/// Fold one binlog event's `log_pos` into the tracked resume coordinate.
///
/// `log_pos` is the *end* position of the event in the binlog file, and is what a
/// restart resumes from. It is **zero** for two classes of event, and both must leave
/// the last real position in place rather than overwrite it with zero:
///
/// * **Events unpacked from a `Transaction_payload_event`.** With
///   `binlog_transaction_compression = ON` (MySQL 8.0.20+) the server writes a whole
///   transaction as one zstd-compressed payload event. `mysql_async` decompresses it
///   transparently and yields the inner `BEGIN` / `TABLE_MAP` / rows / `XID` events —
///   but those inner headers carry `log_pos = 0`, because they were never written to
///   the file individually and so have no position of their own. MySQL's own rule is
///   that the resume coordinate for anything inside a compressed transaction is the
///   **end position of the payload event**, which is exactly what the caller still
///   holds here: the payload event is yielded before its contents.
/// * **Artificial events** the server synthesises at the head of a dump, notably the
///   `FORMAT_DESCRIPTION_EVENT`.
///
/// Without the guard, every commit under transaction compression checkpointed at
/// `<file>:0`. That is not a recoverable coordinate — the server rejects a dump
/// request below position 4 outright (`Client requested master to start replication
/// from position < 4`) — so a restart after any compressed transaction failed to
/// resume at all, and `checkpoint`'s monotonicity check does not catch it because the
/// committed-event count still advances. GTID-positioned streams were shielded by the
/// GTID set; the default file+position configuration was not.
///
/// This mirrors the guard in the reference Java binlog connector
/// (`BinaryLogClient::updateClientBinlogFilenameAndPosition`: `if (nextBinlogPosition
/// > 0)`).
const fn advance_binlog_pos(current: u32, event_log_pos: u32) -> u32 {
    if event_log_pos > 0 {
        event_log_pos
    } else {
        current
    }
}

/// How long the binlog read loop may block for its next event, or `None` to stop.
///
/// The loop is bounded by a wall-clock deadline as well as `max_events_per_poll`. Bounded
/// by the cap alone, a writer that keeps producing returns every `stream.next()` inside
/// the per-event timeout, so the loop never breaks early and accumulates to the cap — and
/// the *first* event of a 1,000-event batch waits for the other 999. Against MySQL 8 that
/// is the difference between p50 431 ms / p95 1,559 ms of capture latency and
/// p50 55 ms / p95 99 ms, at 2.8× the sustained throughput.
///
/// Rules:
///
/// * **Batch still empty** — wait a full poll interval regardless of the deadline. An idle
///   stream must not become a busy loop, and returning nothing early helps no one.
/// * **Batch has data, deadline passed** — `None`: return what we have. The remainder
///   stays in the stream and arrives on the next poll.
/// * **Batch has data, time remaining** — wait the shorter of the remaining budget and
///   one poll interval.
fn binlog_read_timeout(
    collected: usize,
    remaining: Duration,
    poll_interval_ms: u64,
) -> Option<Duration> {
    let poll_interval = Duration::from_millis(poll_interval_ms);
    if collected == 0 {
        return Some(poll_interval);
    }
    if remaining.is_zero() {
        return None;
    }
    Some(remaining.min(poll_interval))
}

/// Decode a MariaDB `GTID_EVENT` (type 162) body into `domain-server-sequence` form.
///
/// Body layout, per the MariaDB binlog documentation:
///
/// | Offset | Size | Field |
/// |---|---|---|
/// | 0 | 8 | sequence number (little-endian `u64`) |
/// | 8 | 4 | domain id (little-endian `u32`) |
/// | 12 | 1 | flags |
///
/// Further optional fields follow depending on `flags` and are not needed here. The
/// server id comes from the common event header, not the body.
///
/// Returns `None` when the body is too short to hold the fixed prefix — the caller
/// turns that into an error rather than a silent skip, because a missing GTID
/// downgrades the checkpoint to a server-local binlog coordinate.
fn parse_mariadb_gtid_event(server_id: u32, data: &[u8]) -> Option<String> {
    const MIN_BODY_LEN: usize = 13;
    if data.len() < MIN_BODY_LEN {
        return None;
    }

    let sequence = u64::from_le_bytes(data[0..8].try_into().ok()?);
    let domain_id = u32::from_le_bytes(data[8..12].try_into().ok()?);
    Some(format!("{domain_id}-{server_id}-{sequence}"))
}

/// Parse a MySQL GTID set into the `Sid` list `COM_BINLOG_DUMP_GTID` expects.
///
/// A GTID set is comma-separated `uuid_set`s, each `uuid:interval[:interval]...` with
/// intervals written `m` or `m-n`. Per-UUID parsing is delegated to `mysql_common`'s
/// `Sid: FromStr`, so the interval semantics (`m` means `[m, m+1)`, `m-n` means
/// `[m, n+1)`) and the binary encoding come from the same crate that writes the packet —
/// there is no place here for the two to disagree.
///
/// An empty or whitespace-only set yields an empty list, which the caller treats as
/// "no GTID position known" and leaves `BINLOG_THROUGH_GTID` unset.
fn parse_gtid_set(gtid_set: &str) -> std::result::Result<Vec<Sid<'static>>, String> {
    use std::str::FromStr as _;

    let trimmed = gtid_set.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    trimmed
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            Sid::from_str(entry).map_err(|error| format!("invalid GTID '{entry}': {error}"))
        })
        .collect()
}

impl LiveMysqlBinlogProvider {
    async fn new(
        config: &MysqlSourceConfig,
        binlog_file: String,
        next_pos: u32,
        gtid_mode_enabled: bool,
        resume_gtid_set: &str,
        poll_interval_ms: u64,
    ) -> Result<Self> {
        let connection = MySqlBinlogConn::new(config.build_pool_opts()?)
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "failed to establish mysql replication connection: {error}"
                ))
            })?;

        let mut request = BinlogStreamRequest::new(config.server_id)
            .with_filename(binlog_file.as_bytes())
            .with_pos(u64::from(next_pos));

        // Position by GTID set when the server supports it and we have one.
        //
        // Binlog file+position coordinates are **server-local**: `binlog.000042:88371`
        // addresses an unrelated point on a promoted replica, so resuming by file+pos
        // after a failover silently reads the wrong data. GTID coordinates are globally
        // meaningful, which is the whole reason GTIDs exist.
        //
        // `with_gtid()` alone is not enough: an empty sid_block makes mysql_common clear
        // `BINLOG_THROUGH_GTID`, and the server falls back to file+pos, so the GTID set
        // must be passed too. Encoding is delegated to `mysql_common`, which owns the
        // COM_BINLOG_DUMP_GTID wire format including the 8.4 tagged-GTID encoding.
        if gtid_mode_enabled {
            request = request.with_gtid();

            let sids = parse_gtid_set(resume_gtid_set).map_err(|error| {
                Error::CheckpointError(format!(
                    "cannot resume mysql stream: checkpointed GTID set is malformed: {error}. \
                     Expected a set such as \
                     '3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5,8-10'."
                ))
            })?;
            if !sids.is_empty() {
                request = request.with_gtid_set(sids);
            }
        }

        let stream = connection
            .get_binlog_stream(request)
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "failed to start mysql replication stream at {}:{}: {error}",
                    binlog_file, next_pos
                ))
            })?;

        Ok(Self {
            stream,
            binlog_file,
            next_pos,
            tx: transaction_id::TransactionTracker::default(),
            poll_interval_ms: poll_interval_ms.max(1),
            warned_event_types: std::collections::HashSet::new(),
        })
    }

    fn decode_row_change(
        &self,
        table_map: &TableMapEvent<'_>,
        table_map_columns: &Arc<row_shape::TableMapColumns>,
        before: Option<BinlogRow>,
        after: Option<BinlogRow>,
    ) -> Result<MysqlRowChange> {
        let before = before.map(binlog_row_to_mysql_row).transpose()?;
        let after = after.map(binlog_row_to_mysql_row).transpose()?;
        let primary_key = before
            .as_ref()
            .and_then(primary_key_columns_from_row)
            .or_else(|| after.as_ref().and_then(primary_key_columns_from_row));

        // ENUM and SET arrive as an ordinal and a bitmask; the labels live in the
        // table-map's optional metadata, which `binlog_row_metadata=FULL` supplies.
        let labels = EnumSetLabels::from_table_map(table_map);

        Ok(MysqlRowChange {
            schema: Some(table_map.database_name().into_owned()),
            table: table_map.table_name().into_owned(),
            primary_key,
            before: before
                .as_ref()
                .map(|row| mysql_row_to_json_with_labels(row, &labels)),
            after: after
                .as_ref()
                .map(|row| mysql_row_to_json_with_labels(row, &labels)),
            table_map: Arc::clone(table_map_columns),
        })
    }

    /// Decode a MariaDB-specific binlog event that `mysql_common` cannot classify.
    ///
    /// MariaDB defines its own event types above the MySQL range. `mysql_common`'s
    /// `EventType` enum stops before them, so `Event::read_data()` returns
    /// `Ok(None)` and the event vanishes. For most of these that is harmless; for two
    /// of them it is not, which is why this exists rather than a blanket skip.
    ///
    /// Types, per the MariaDB binlog event documentation:
    ///
    /// | Type | Name | Handling |
    /// |---|---|---|
    /// | 160 | `ANNOTATE_ROWS_EVENT` | Skip — carries the originating SQL text for humans |
    /// | 161 | `BINLOG_CHECKPOINT_EVENT` | Skip — names the oldest binlog still needed by an in-flight transaction |
    /// | 162 | `GTID_EVENT` | **Decoded** — this is the replication position |
    /// | 163 | `GTID_LIST_EVENT` | Skip — the state at the start of a binlog file |
    /// | 164 | `START_ENCRYPTION_EVENT` | **Hard error** — every following event is ciphertext |
    fn decode_mariadb_event(
        &mut self,
        raw_event_type: u8,
        server_id: u32,
        data: &[u8],
    ) -> Result<Vec<MysqlBinlogMessage>> {
        const MARIA_ANNOTATE_ROWS_EVENT: u8 = 160;
        const MARIA_BINLOG_CHECKPOINT_EVENT: u8 = 161;
        const MARIA_GTID_EVENT: u8 = 162;
        const MARIA_GTID_LIST_EVENT: u8 = 163;
        const MARIA_START_ENCRYPTION_EVENT: u8 = 164;

        match raw_event_type {
            MARIA_GTID_EVENT => {
                let Some(gtid) = parse_mariadb_gtid_event(server_id, data) else {
                    return Err(Error::SourceError(format!(
                        "mariadb GTID event payload is {} bytes, which is shorter than the \
                         13-byte minimum (8-byte sequence number, 4-byte domain id, 1-byte \
                         flags). Refusing to continue: without the GTID the checkpoint falls \
                         back to a binlog file and position, which is server-local and \
                         resumes at an unrelated point after a failover.",
                        data.len()
                    )));
                };
                self.tx.announce(gtid.clone());
                Ok(vec![MysqlBinlogMessage::Gtid { gtid }])
            }
            MARIA_START_ENCRYPTION_EVENT => Err(Error::Unrecoverable(
                "mariadb binlog encryption is enabled (START_ENCRYPTION_EVENT). Every \
                 subsequent event is ciphertext that this connector cannot decode, so \
                 continuing would silently drop all changes from this point on. Disable \
                 encrypt_binlog on the source, or capture from an unencrypted replica."
                    .into(),
            )),
            MARIA_ANNOTATE_ROWS_EVENT | MARIA_BINLOG_CHECKPOINT_EVENT | MARIA_GTID_LIST_EVENT => {
                Ok(Vec::new())
            }
            other => {
                // Warn once per type rather than per event: an unrecognised type is
                // usually informational, but a silent skip is how the GTID gap above
                // went unnoticed, so it must at least be visible.
                if self.warned_event_types.insert(other) {
                    tracing::warn!(
                        target: "rustcdc::source::mysql",
                        event_type = other,
                        "skipping binlog event of an unrecognised type; if this server \
                         produces change data in this event type, those changes are not \
                         being captured",
                    );
                }
                Ok(Vec::new())
            }
        }
    }

    fn decode_event_data(
        &mut self,
        data: EventData<'_>,
        timestamp_ms: u64,
    ) -> Result<Vec<MysqlBinlogMessage>> {
        let mut out = Vec::new();
        match data {
            EventData::QueryEvent(query) => {
                let statement = query.query();
                if statement.trim().eq_ignore_ascii_case("BEGIN") {
                    let (tx_id, _) = self.tx.open(&self.binlog_file, self.next_pos);
                    out.push(MysqlBinlogMessage::Begin {
                        tx_id,
                        timestamp_ms,
                    });
                } else if let Some(mut captured) =
                    extract_captured_ddl(DdlDialect::Mysql, &statement)
                {
                    captured.ts = timestamp_ms;
                    // The stream handle commits whatever is open; the GTID was the DDL's.
                    self.tx.implicit_commit();
                    out.push(MysqlBinlogMessage::Ddl {
                        captured,
                        timestamp_ms,
                        binlog_file: self.binlog_file.clone(),
                        binlog_pos: self.next_pos,
                    });
                } else if let Some((schema, table)) = parse_truncate_target(&statement) {
                    // TRUNCATE TABLE is a DDL statement logged as a QueryEvent in MySQL/MariaDB.
                    // It is NOT wrapped in BEGIN/XID, so it commits immediately on arrival.
                    // Flush any open implicit transaction before emitting the truncate event.
                    if let Some((tx_id, gtid)) = self.tx.implicit_commit() {
                        out.push(MysqlBinlogMessage::Xid {
                            tx_id,
                            timestamp_ms,
                            binlog_file: self.binlog_file.clone(),
                            binlog_pos: self.next_pos,
                            gtid,
                        });
                    }
                    out.push(MysqlBinlogMessage::Truncate {
                        schema,
                        table,
                        timestamp_ms,
                        binlog_file: self.binlog_file.clone(),
                        binlog_pos: self.next_pos,
                    });
                }
            }
            EventData::RowsEvent(rows) => {
                let (tx_id, opened_here) = self.tx.open(&self.binlog_file, self.next_pos);
                if opened_here {
                    out.push(MysqlBinlogMessage::Begin {
                        tx_id,
                        timestamp_ms,
                    });
                }

                let table_map = self.stream.get_tme(rows.table_id()).ok_or_else(|| {
                    Error::SourceError(format!(
                        "mysql rows event missing table map metadata for table_id {}",
                        rows.table_id()
                    ))
                })?;

                // Once per rows event: every row in it was written under this one table map.
                let table_map_columns =
                    Arc::new(row_shape::TableMapColumns::from_table_map(table_map));
                for row in rows.rows(table_map) {
                    let (before, after) = row.map_err(|error| {
                        Error::SourceError(format!(
                            "failed decoding mysql rows event row pair: {error}"
                        ))
                    })?;
                    let change =
                        self.decode_row_change(table_map, &table_map_columns, before, after)?;
                    match &rows {
                        RowsEventData::WriteRowsEventV1(_) | RowsEventData::WriteRowsEvent(_) => {
                            out.push(MysqlBinlogMessage::WriteRows(change));
                        }
                        RowsEventData::UpdateRowsEventV1(_)
                        | RowsEventData::UpdateRowsEvent(_)
                        | RowsEventData::PartialUpdateRowsEvent(_) => {
                            out.push(MysqlBinlogMessage::UpdateRows(change));
                        }
                        RowsEventData::DeleteRowsEventV1(_) | RowsEventData::DeleteRowsEvent(_) => {
                            out.push(MysqlBinlogMessage::DeleteRows(change));
                        }
                    }
                }
            }
            EventData::XidEvent(_) => {
                let (tx_id, gtid) = self.tx.commit(&self.binlog_file, self.next_pos);
                out.push(MysqlBinlogMessage::Xid {
                    tx_id,
                    timestamp_ms,
                    binlog_file: self.binlog_file.clone(),
                    binlog_pos: self.next_pos,
                    gtid,
                });
            }
            EventData::RotateEvent(rotate) => {
                // The name field can carry a trailing event checksum; see
                // `sanitize_binlog_file_name` for what that costs if it reaches a checkpoint.
                self.binlog_file = parser::sanitize_binlog_file_name(&rotate.name())?;
                self.next_pos = u32::try_from(rotate.position()).map_err(|_| {
                    Error::SourceError(format!(
                        "mysql rotate position exceeds u32: {}",
                        rotate.position()
                    ))
                })?;
                out.push(MysqlBinlogMessage::Rotate {
                    binlog_file: self.binlog_file.clone(),
                    binlog_pos: self.next_pos,
                });
            }
            EventData::GtidEvent(gtid) => {
                let value = format_gtid(gtid.sid(), gtid.gno());
                self.tx.announce(value.clone());
                out.push(MysqlBinlogMessage::Gtid { gtid: value });
            }
            EventData::HeartbeatEvent => out.push(MysqlBinlogMessage::Heartbeat),
            _ => {}
        }

        Ok(out)
    }
}

#[async_trait]
impl MysqlBinlogProvider for LiveMysqlBinlogProvider {
    async fn poll_events(
        &mut self,
        max_events: usize,
        deadline: std::time::Instant,
    ) -> Result<Vec<MysqlBinlogMessage>> {
        if max_events == 0 {
            return Ok(Vec::new());
        }

        let mut out = Vec::new();

        while out.len() < max_events {
            let Some(read_timeout) = binlog_read_timeout(
                out.len(),
                deadline.saturating_duration_since(std::time::Instant::now()),
                self.poll_interval_ms,
            ) else {
                break;
            };

            let next_event = tokio::time::timeout(read_timeout, self.stream.next()).await;

            let Some(event) = (match next_event {
                Ok(value) => value,
                Err(_) => break,
            }) else {
                return Err(Error::SourceError(
                    "mysql replication stream closed unexpectedly".into(),
                ));
            };

            let event = event.map_err(|error| {
                Error::SourceError(format!("mysql replication stream yielded error: {error}"))
            })?;

            let header = event.header();
            self.next_pos = advance_binlog_pos(self.next_pos, header.log_pos());
            // The binlog common header stores the timestamp in **whole seconds**, so this
            // is truncated down to the second — an event committed at T+0.999s reports
            // T+0.000s. Any lag figure derived from it is therefore over-reported by up
            // to 1,000 ms. Measured against MySQL 8 the median over-report is ~480 ms,
            // which is the expected half-second for uniformly distributed sub-second
            // commits. Documented on `SourceMetadata::timestamp`; PostgreSQL and SQL
            // Server both carry microsecond-resolution commit timestamps and are exact.
            let timestamp_ms = u64::from(header.timestamp()) * 1_000;

            // `read_data()` returns `Ok(None)` for any event type `mysql_common`'s
            // `EventType` enum does not know — which is every MariaDB-specific type
            // (160-164). Those were silently discarded, so MariaDB GTIDs never reached
            // the checkpoint (leaving file+position, which is server-local and
            // meaningless after a failover) and an encrypted binlog looked like an
            // empty one. Handle the raw type before falling through.
            let raw_event_type = event.header().event_type().err().map(u8::from);
            if let Some(raw_event_type) = raw_event_type {
                out.extend(self.decode_mariadb_event(
                    raw_event_type,
                    event.header().server_id(),
                    event.data(),
                )?);
                continue;
            }

            if let Some(data) = event.read_data().map_err(|error| {
                Error::SourceError(format!(
                    "failed decoding mysql binlog event payload: {error}"
                ))
            })? {
                out.extend(self.decode_event_data(data, timestamp_ms)?);
            }
        }

        Ok(out)
    }
}

/// Transactions remembered for `resume_offset_for`; the commit barrier bounds how many can be
/// in flight, so the cap only matters if a consumer stops acknowledging.
const MAX_TRACKED_TRANSACTIONS: usize = 100_000;

/// A committed transaction whose events may still be checkpointed.
#[derive(Debug)]
struct MysqlTxBoundary {
    tx_id: u64,
    /// Before the transaction: every event of it but its last resumes here.
    start: String,
    /// After its commit: its last event resumes here.
    end: String,
    layout: crate::source::transaction::TransactionLayout,
}

/// Live binlog stream. Obtain via `MysqlConnection::start_stream`.
pub struct MysqlStreamHandle {
    source_name: String,
    stream: MysqlStream,
    provider: Box<dyn MysqlBinlogProvider>,
    current_tx_id: Option<u64>,
    current_commit_ts: u64,
    /// The open transaction's events, released early past
    /// [`MysqlSourceConfig::transaction_buffer_bytes`].
    tx_buffer: crate::source::transaction::TransactionBuffer,
    /// The GTID set before the open transaction's GTID was merged into it.
    gtid_before_tx: Option<String>,
    /// The GTID announced for the next transaction.
    tx_gtid: Option<String>,
    /// Where the stream stood before the open transaction: every event but its last
    /// resumes here.
    tx_start: String,
    /// The open transaction's `source.offset`: its start position and its own GTID, which
    /// the incremental snapshot's bracket tests against the watermarks' executed sets.
    tx_event_offset: String,
    /// Boundaries of committed transactions whose events may still be checkpointed.
    tx_boundaries: VecDeque<MysqlTxBoundary>,
    /// The checkpoint's in-transaction position, applied to the first transaction decoded.
    pending_resume: Option<crate::checkpoint::TransactionResume>,
    /// Fingerprint of the table filter; see
    /// [`TransactionResume::filter`](crate::checkpoint::TransactionResume::filter).
    capture_filter: String,
    requeued_events: VecDeque<Event>,
    events_polled: u64,
    max_events_per_poll: usize,
    stream_poll_interval_ms: u64,
    table_include_list: Vec<String>,
    table_exclude_list: Vec<String>,
    /// The catalogue shape per table, seeded from the `information_schema` read at stream
    /// start and stamped on a row only when it agrees with the row's table map; see
    /// [`row_shape`].
    shapes: row_shape::StreamShapes,
}

impl MysqlStreamHandle {
    #[allow(clippy::too_many_arguments)]
    fn new(
        source_name: String,
        stream: MysqlStream,
        provider: Box<dyn MysqlBinlogProvider>,
        max_events_per_poll: usize,
        stream_poll_interval_ms: u64,
        table_include_list: Vec<String>,
        table_exclude_list: Vec<String>,
        catalog_columns: crate::source::schema_catalog::CatalogSchemas,
        catalog_primary_keys: std::collections::HashMap<(String, String), Vec<String>>,
    ) -> Self {
        Self {
            source_name,
            stream,
            provider,
            current_tx_id: None,
            current_commit_ts: 0,
            tx_buffer: crate::source::transaction::TransactionBuffer::new(
                MysqlSourceConfig::default_transaction_buffer_bytes(),
            ),
            gtid_before_tx: None,
            tx_gtid: None,
            tx_start: String::new(),
            tx_event_offset: String::new(),
            tx_boundaries: VecDeque::new(),
            pending_resume: None,
            capture_filter: crate::source::transaction::capture_filter_fingerprint(&[
                &table_include_list,
                &table_exclude_list,
            ]),
            requeued_events: VecDeque::new(),
            events_polled: 0,
            max_events_per_poll: max_events_per_poll.max(1),
            stream_poll_interval_ms: stream_poll_interval_ms.max(1),
            table_include_list,
            table_exclude_list,
            shapes: row_shape::StreamShapes::new(&catalog_columns, &catalog_primary_keys),
        }
    }
}

impl MysqlSnapshotHandle {
    fn new(
        source_name: String,
        snapshot: MysqlSnapshot,
        tables: Vec<TableSnapshotState>,
        connection: Option<mysql_async::Conn>,
        transaction_open: bool,
    ) -> Self {
        Self {
            source_name,
            snapshot,
            tables,
            connection,
            transaction_open,
            current_table: 0,
            next_chunk_index: 0,
            emitted_rows: 0,
        }
    }

    fn resume_from_checkpoint_payload(mut self, payload: &[u8]) -> Result<Self> {
        let state: SnapshotCheckpointState = serde_json::from_slice(payload)?;
        if state.tables.len() != self.tables.len() {
            return Err(Error::CheckpointError(
                "mysql snapshot checkpoint table count does not match snapshot handle".into(),
            ));
        }

        self.snapshot.snapshot_id = state.snapshot_id;
        self.snapshot.snapshot_start_ts = state.snapshot_start_ts;
        self.snapshot.binlog_file = state.binlog_file;
        self.snapshot.binlog_pos = state.binlog_pos;
        self.snapshot.gtid = state.gtid;
        self.current_table = state.current_table;
        self.next_chunk_index = state.next_chunk_index;
        self.emitted_rows = 0;

        for (index, table_state) in self.tables.iter_mut().enumerate() {
            let saved = &state.tables[index];
            table_state.snapshot = saved.clone();
            if table_state.live_query {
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

        self.sync_snapshot_tables();
        Ok(self)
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

    async fn fetch_live_rows(
        &mut self,
        table_index: usize,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(serde_json::Value, serde_json::Value)>> {
        let connection = self.connection.as_mut().ok_or_else(|| {
            Error::StateError("mysql snapshot live query requires an active connection".into())
        })?;

        let table = &self.tables[table_index];
        if table.primary_key_columns.is_empty() {
            return Err(Error::SourceError(format!(
                "mysql snapshot requires a PRIMARY KEY for keyset pagination: {}",
                table.snapshot.table
            )));
        }

        let table_ref = mysql_qualified_table_name_from_reference(&table.snapshot.table)?;

        let cursor_projection = table
            .primary_key_columns
            .iter()
            .map(|column| quoted_mysql_identifier(column))
            .collect::<Vec<_>>()
            .join(", ");

        let cursor_values = if let Some(raw_cursor) = cursor {
            let parsed_cursor: Vec<serde_json::Value> =
                serde_json::from_str(raw_cursor).map_err(|error| {
                    Error::CheckpointError(format!(
                        "mysql snapshot cursor decode failed for table '{}': {error}",
                        table.snapshot.table
                    ))
                })?;

            if parsed_cursor.len() != table.primary_key_columns.len() {
                return Err(Error::CheckpointError(format!(
                    "mysql snapshot cursor width mismatch for table '{}'",
                    table.snapshot.table
                )));
            }

            let mut params = Vec::with_capacity(parsed_cursor.len());
            for value in &parsed_cursor {
                params.push(mysql_json_value_to_param(value)?);
            }

            Some(params)
        } else {
            None
        };

        let where_clause = cursor_values
            .as_ref()
            .map(|values| {
                let placeholders = vec!["?"; values.len()].join(", ");
                format!("WHERE ({cursor_projection}) > ({placeholders})")
            })
            .unwrap_or_default();

        let query = format!(
            "SELECT * FROM {} {where_clause} ORDER BY {cursor_projection} LIMIT ?",
            table_ref
        );

        let mut query_params = cursor_values.unwrap_or_default();
        query_params.push(MysqlValue::UInt(limit as u64));

        let rows: Vec<mysql_async::Row> = connection
            .exec(query, mysql_async::Params::Positional(query_params))
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "failed fetching mysql snapshot rows for table '{}': {error}",
                    table.snapshot.table
                ))
            })?;

        let mut decoded = Vec::with_capacity(rows.len());
        for row in rows {
            let row_json = mysql_row_to_json(&row);
            let mut cursor_values = Vec::with_capacity(table.primary_key_columns.len());
            for column in &table.primary_key_columns {
                let index = row
                    .columns_ref()
                    .iter()
                    .position(|row_column| row_column.name_str() == column.as_str())
                    .ok_or_else(|| {
                        Error::SerializationError(format!(
                            "mysql snapshot primary key column '{}' missing from row for table '{}'",
                            column, table.snapshot.table
                        ))
                    })?;
                let value = row
                    .as_ref(index)
                    .map(mysql_value_to_json)
                    .unwrap_or(serde_json::Value::Null);
                cursor_values.push(value);
            }
            let cursor_json = serde_json::Value::Array(cursor_values);
            decoded.push((cursor_json, row_json));
        }

        Ok(decoded)
    }
}

/// MySQL connector lifecycle manager.
pub struct MysqlConnection {
    config: MysqlSourceConfig,
    logger: StructuredLogger,
    state: Arc<Mutex<ConnectionState>>,
    /// Binlog position captured at snapshot start — set by `start_snapshot`.
    snapshot_watermark: Option<MysqlOffset>,
    /// Binlog position the stream was initialised from — set by `start_stream`.
    stream_start: Option<MysqlOffset>,
    stream_poll_interval_ms: u64,
    max_events_per_poll: usize,
}

/// Record how connections will be obtained, and why.
///
/// `mysql_async::Opts` is immutable and the driver exposes no per-connection credential
/// hook, so a pooled connector authenticates every connection it ever opens with the
/// password resolved when the pool was built. That is correct for a static password and
/// wrong for a short-lived one: an AWS RDS IAM token is valid for fifteen minutes, and the
/// pool goes on opening connections long after that.
///
/// `auth_mode = AwsIamToken` is the operator declaring the credential short-lived, so it
/// selects per-connection mode — a fresh connection with the secret re-resolved each time.
/// A deferred secret alone does not: a fixed password fetched from Vault is deferred and
/// never expires, and dropping the pool for it would cost throughput and buy nothing.
fn log_connection_mode(config: &MysqlSourceConfig, connections: &MysqlConnections) {
    let connector = config.server_flavor.source_name();

    if connections.refreshes_credentials() {
        tracing::info!(
            target: "rustcdc::source::mysql",
            connector,
            mode = connections.mode_name(),
            "auth_mode = AwsIamToken: connection pooling is disabled and every connection \
             re-resolves the credential, because `mysql_async` fixes credentials when a pool \
             is built and an RDS IAM token expires in 15 minutes. The cost is a handshake \
             per connection, which is affordable at a CDC connector's request rate.",
        );
        return;
    }

    if config.password.is_deferred() {
        tracing::debug!(
            target: "rustcdc::source::mysql",
            connector,
            mode = connections.mode_name(),
            "the password is resolved once, when the pool is built, and every connection the \
             pool later opens reuses that value — correct for a long-lived secret. If it is \
             short-lived, set auth_mode = AwsIamToken so each connection re-resolves it.",
        );
    }
}

impl MysqlConnection {
    /// Build a connection from configuration. Does not connect; call `connect()`.
    pub fn new(config: MysqlSourceConfig) -> Self {
        let stream_poll_interval_ms = config.stream_poll_interval_ms.max(1);
        let max_events_per_poll = config.max_events_per_poll.max(1);
        let flavor_name = config.server_flavor.source_name();
        Self {
            config,
            logger: StructuredLogger::new(flavor_name),
            state: Arc::new(Mutex::new(ConnectionState::default())),
            snapshot_watermark: None,
            stream_start: None,
            stream_poll_interval_ms,
            max_events_per_poll,
        }
    }

    /// Establish the connection and validate the server-side prerequisites.
    ///
    /// Validation is the point: `binlog_row_metadata` and `binlog_row_image` both default
    /// to values under which capture produces **silently wrong** data — column names
    /// become `@0`, `@1`, primary keys vanish, and UPDATE after-images arrive partial but
    /// look complete. Both are rejected here with a remedy in the message.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SourceError`] for connection or
    /// validation failures.
    pub async fn connect(&self) -> Result<()> {
        self.config.validate()?;
        crate::source::warn_on_schema_agnostic_include_entries(
            self.config.server_flavor.source_name(),
            &self.config.table_include_list,
        );
        {
            let state = self.state.lock().await;
            if state.pool.is_some() {
                return Err(Error::StateError(
                    "mysql connection already established".into(),
                ));
            }
        }

        #[cfg(feature = "tls")]
        {
            let opts = self.config.build_pool_opts()?;
            // Pool unless the operator declared the credential short-lived. See
            // `connections::MysqlConnections`: `mysql_async::Opts` is immutable, so a pool
            // authenticates every connection it ever opens with the password resolved here.
            let connections = MysqlConnections::for_config(&self.config, MySqlPool::new(opts));
            log_connection_mode(&self.config, &connections);

            // Verify the connection works before storing.
            tokio::time::timeout(
                Duration::from_secs(self.config.conn_timeout_secs),
                connections.get_conn(),
            )
            .await
            .map_err(|_| Error::SourceError("mysql connection timed out".into()))?
            .map_err(|error| {
                Error::SourceError(format!(
                    "mysql connection failed: {}",
                    crate::core::render_error_chain(&error)
                ))
            })?;

            let backend = LiveValidationBackend { pool: &connections };
            Self::validate_with_backend(&self.config, &backend).await?;

            let heartbeat_task = self.start_heartbeat(connections.clone());

            let mut state = self.state.lock().await;
            state.pool = Some(connections);
            state.heartbeat_task = Some(heartbeat_task);
            self.logger.source_connected();
            Ok(())
        }
    }

    /// Close the connection. Safe to call when already closed.
    pub async fn close(&self) {
        let mut state = self.state.lock().await;
        if let Some(handle) = state.heartbeat_task.take() {
            handle.abort();
        }
        if let Some(pool) = state.pool.take() {
            let _ = pool.disconnect().await;
        }
        self.logger.source_disconnected();
    }

    /// Whether a connection is currently established.
    pub async fn is_connected(&self) -> bool {
        self.state.lock().await.pool.is_some()
    }

    async fn start_snapshot_internal(
        &mut self,
        tables: &[&str],
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn SnapshotHandle>> {
        if tables.is_empty() {
            return Err(Error::ConfigError(
                "mysql snapshot requires at least one table".into(),
            ));
        }

        let pool = {
            let state = self.state.lock().await;
            state.pool.clone().ok_or_else(|| {
                Error::StateError("mysql connection must be established before snapshot".into())
            })?
        };

        let mut connection = pool
            .get_conn()
            .await
            .map_err(|error| error.context("failed to acquire mysql connection"))?;

        let setup_result =
            begin_snapshot_and_collect_table_states(&mut connection, tables, &self.config.database)
                .await;

        let (snapshot, states) = match setup_result {
            Ok(value) => value,
            Err(error) => {
                let _ = connection.query_drop("ROLLBACK").await;
                return Err(error);
            }
        };

        let mut handle = MysqlSnapshotHandle::new(
            self.source_type().to_string(),
            snapshot,
            states,
            Some(connection),
            true,
        );

        if let Some(offset) = resume_from {
            let expected = self.config.server_flavor.snapshot_source_name();
            if offset.source_type() != expected {
                return Err(Error::CheckpointError(format!(
                    "cannot resume {} snapshot from source type '{}'",
                    self.config.source_type(),
                    offset.source_type()
                )));
            }
            handle = handle.resume_from_checkpoint_payload(&offset.encode()?)?;
        }

        self.snapshot_watermark = Some(MysqlOffset::new(
            self.config.server_flavor.source_name(),
            handle.snapshot.binlog_file.clone(),
            handle.snapshot.binlog_pos,
            handle.snapshot.gtid.clone(),
        ));

        Ok(Box::new(handle))
    }

    /// Resume a bulk snapshot from a persisted snapshot checkpoint.
    pub async fn start_snapshot_from_checkpoint(
        &mut self,
        tables: &[&str],
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn SnapshotHandle>> {
        self.start_snapshot_internal(tables, resume_from).await
    }

    async fn validate_with_backend(
        config: &MysqlSourceConfig,
        backend: &dyn ValidationBackend,
    ) -> Result<()> {
        if config.gtid_mode_enabled && !backend.gtid_mode_enabled().await? {
            return Err(Error::SourceError(
                "mysql GTID mode is required but not enabled".into(),
            ));
        }

        if config.binlog_format_check && !backend.binlog_format_row().await? {
            return Err(Error::SourceError(
                "mysql binlog_format must be ROW for CDC".into(),
            ));
        }

        if !backend.has_replication_privilege().await? {
            return Err(Error::SourceError(
                "mysql user lacks REPLICATION privilege".into(),
            ));
        }

        if !backend.binlog_enabled().await? {
            return Err(Error::SourceError(
                "mysql binary logging is disabled (log_bin=OFF)".into(),
            ));
        }

        // ── Row-image fidelity checks ─────────────────────────────────────────
        //
        // These three server variables determine whether the binlog carries enough
        // information to produce a correct event. Each unsuitable value causes
        // *silent* corruption rather than an error at decode time, so they must be
        // rejected at connect() — before a single event is emitted.

        // binlog_row_metadata: MySQL 8.0/8.4 default to MINIMAL, which omits column
        // names and PK flags from TABLE_MAP. Without FULL, every streamed event gets
        // synthetic `@N` column keys and `primary_key: None` — which also silently
        // disables handoff dedup and incremental-snapshot override suppression, both
        // of which key on the primary key.
        // A `None` result means the server does not expose the variable at all (older
        // MariaDB); skip rather than fail, since we cannot distinguish "unsupported"
        // from "misconfigured" on such a server.
        if let Some(row_metadata) = backend.binlog_row_metadata().await?
            && !row_metadata.eq_ignore_ascii_case("FULL")
        {
            return Err(Error::SourceError(format!(
                "binlog_row_metadata is '{row_metadata}' but rustcdc requires 'FULL'. \
                     Anything less omits column names and primary-key flags from the \
                     binlog, so streamed events would carry positional placeholder keys \
                     ('@0', '@1', …) instead of real column names, and no primary key — \
                     which additionally disables snapshot/stream duplicate suppression and \
                     incremental-snapshot override suppression. \
                     Neither default is suitable: MySQL 8 defaults to MINIMAL, MariaDB to \
                     NO_LOG. Fix: SET GLOBAL binlog_row_metadata = FULL (and add \
                     binlog_row_metadata=FULL to my.cnf / server config so it survives a \
                     restart). Note this only affects binlog events written after the \
                     change, so existing binlog content keeps the old encoding."
            )));
        }

        // binlog_row_image: MINIMAL emits only changed columns in the after-image and
        // only key columns in the before-image; NOBLOB omits unchanged BLOB/TEXT.
        // A consumer upserting from a partial after-image erases every column absent
        // from it, and nothing in the envelope marks the row as partial.
        if let Some(row_image) = backend.binlog_row_image().await?
            && !row_image.eq_ignore_ascii_case("FULL")
        {
            return Err(Error::SourceError(format!(
                "mysql binlog_row_image is '{row_image}' but rustcdc requires 'FULL'. \
                     With MINIMAL or NOBLOB the binlog records only a subset of columns, so \
                     UPDATE after-images would be emitted as if complete while silently \
                     missing columns — a consumer performing an upsert would erase them. \
                     Fix: SET GLOBAL binlog_row_image = FULL (and persist it in my.cnf)."
            )));
        }

        // binlog_row_value_options=PARTIAL_JSON makes the server emit JSON diffs
        // (BinlogValue::JsonDiff) that the row decoder cannot convert to a value. The
        // resulting error is raised before any checkpoint advance, so the connector
        // re-reads the same event on restart and fails identically — a permanent stall
        // that only an operator changing this variable can clear.
        if let Some(row_value_options) = backend.binlog_row_value_options().await?
            && !row_value_options.trim().is_empty()
        {
            return Err(Error::SourceError(format!(
                "mysql binlog_row_value_options is '{row_value_options}' but rustcdc \
                     requires it to be empty. PARTIAL_JSON makes the server write JSON diffs \
                     instead of complete JSON values; rustcdc cannot apply those diffs, and \
                     the resulting decode failure recurs on every restart because it happens \
                     before the checkpoint advances — stalling the pipeline permanently. \
                     Fix: SET GLOBAL binlog_row_value_options = '' (and persist it in \
                     my.cnf)."
            )));
        }

        let _ = backend.master_position().await?;
        Ok(())
    }

    fn start_heartbeat(&self, pool: MysqlConnections) -> JoinHandle<()> {
        let logger = self.logger.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(HEARTBEAT_SECS));
            loop {
                interval.tick().await;
                match pool.get_conn().await {
                    Ok(mut conn) => {
                        if let Err(error) = conn.query_drop("SELECT 1").await {
                            logger.connection_error(&format!("heartbeat query failed: {error}"));
                            break;
                        }
                    }
                    Err(error) => {
                        logger.connection_error(&format!(
                            "heartbeat failed to acquire connection: {error}"
                        ));
                        break;
                    }
                }
            }
        })
    }
}

impl Drop for MysqlConnection {
    fn drop(&mut self) {
        if let Ok(mut state) = self.state.try_lock()
            && let Some(handle) = state.heartbeat_task.take()
        {
            handle.abort();
        }
    }
}

impl MysqlConnection {
    /// Start a non-blocking incremental snapshot using the DBLog watermark pattern.
    pub async fn start_incremental_snapshot(
        &mut self,
        config: IncrementalSnapshotConfig,
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn StreamHandle>> {
        let pool = {
            let state = self.state.lock().await;
            state.pool.clone().ok_or_else(|| {
                Error::StateError(
                    "mysql connection must be established before incremental snapshot".into(),
                )
            })?
        };
        let resume_state = crate::source::incremental_snapshot_state_from_offset(resume_from);
        let inner = self.start_stream(resume_from).await?;
        let source_name = self.source_type().to_string();
        let default_database = self.config.database.clone();
        let handle = incremental_snapshot::start(
            inner,
            pool,
            config,
            source_name,
            default_database,
            resume_state,
        )
        .await?;
        Ok(Box::new(handle))
    }
}

#[async_trait]
impl Source for MysqlConnection {
    // The trait's defaults are no-ops, so without these a connector held as
    // `Box<dyn Source>` — registered with `register_source`, or wrapped — never connected.
    async fn connect(&self) -> Result<()> {
        MysqlConnection::connect(self).await
    }

    async fn close(&self) {
        MysqlConnection::close(self).await
    }

    async fn start_snapshot(&mut self, tables: &[&str]) -> Result<Box<dyn SnapshotHandle>> {
        self.start_snapshot_internal(tables, None).await
    }

    async fn start_stream(
        &mut self,
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn StreamHandle>> {
        let pool = {
            let state = self.state.lock().await;
            state.pool.clone().ok_or_else(|| {
                Error::StateError("mysql connection must be established before stream".into())
            })?
        };

        let start = resolve_stream_start_position(&pool, self.source_type(), resume_from).await?;
        let resume_within = start.transaction.clone();

        // Two catalog reads, once per stream start. The binlog decode path is synchronous
        // and has no SQL connection, so the declared types of a table cannot be fetched
        // when its first row arrives — and a row's values are text, so a consumer that
        // never receives the types cannot decode them.
        let (catalog_columns, catalog_primary_keys) = {
            let mut conn = pool.get_conn().await.map_err(|error| {
                Error::SourceError(format!(
                    "failed acquiring a mysql connection for catalog metadata: {error}"
                ))
            })?;
            let columns =
                query::query_database_column_types(&mut conn, &self.config.database).await?;
            let keys = query::query_database_primary_keys(&mut conn, &self.config.database).await?;
            (columns, keys)
        };

        let mut stream = MysqlStream {
            binlog_file: start.binlog_file.clone(),
            binlog_pos: start.binlog_pos,
            gtid: start.gtid.clone(),
            stream_state: StreamState::Starting,
        };
        stream.stream_state = StreamState::Streaming;

        // Store stream start watermark so perform_handoff can validate the gap-free invariant.
        self.stream_start = Some(MysqlOffset::new(
            self.config.server_flavor.source_name(),
            start.binlog_file.clone(),
            start.binlog_pos,
            start.gtid.clone(),
        ));

        let mut handle = MysqlStreamHandle::new(
            self.source_type().to_string(),
            stream,
            Box::new(
                LiveMysqlBinlogProvider::new(
                    &self.config,
                    start.binlog_file,
                    start.binlog_pos,
                    self.config.gtid_mode_enabled,
                    &start.gtid,
                    self.stream_poll_interval_ms,
                )
                .await?,
            ),
            self.max_events_per_poll,
            self.stream_poll_interval_ms,
            self.config.table_include_list.clone(),
            self.config.table_exclude_list.clone(),
            catalog_columns,
            catalog_primary_keys,
        );
        handle.pending_resume = resume_within;
        handle.tx_buffer = crate::source::transaction::TransactionBuffer::new(
            self.config.transaction_buffer_bytes,
        );
        // Re-reads after a DDL statement go through the connector's own connections, so an
        // `AwsIamToken` stream mints a fresh token per read like every other query.
        handle
            .shapes
            .set_reader(Box::new(row_shape::LiveMysqlCatalogReader {
                connections: pool,
            }));
        Ok(Box::new(handle))
    }

    async fn perform_handoff(
        &mut self,
        snapshot: &mut dyn SnapshotHandle,
        stream: &mut dyn StreamHandle,
    ) -> Result<HandoffResult> {
        // Retrieve watermarks recorded during start_snapshot / start_stream.
        let snapshot_wm = self.snapshot_watermark.clone().ok_or_else(|| {
            Error::StateError(
                "mysql perform_handoff requires start_snapshot to have been called first".into(),
            )
        })?;
        let stream_wm = self.stream_start.clone().ok_or_else(|| {
            Error::StateError(
                "mysql perform_handoff requires start_stream to have been called first".into(),
            )
        })?;

        mysql_handoff_result(
            snapshot,
            stream,
            snapshot_wm,
            stream_wm,
            self.config.handoff_overlap_drain_budget_ms,
        )
        .await
    }

    fn source_type(&self) -> &str {
        self.config.source_type()
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            snapshot: true,
            snapshot_checkpoint_resume: true,
            handoff: true,
            ddl_capture: true,
            heartbeat: true,
            tls: cfg!(feature = "tls"),
            schema_introspection: true,
            truncate: true,
            incremental_snapshot: true,
        }
    }
}

#[async_trait]
impl SnapshotHandle for MysqlSnapshotHandle {
    async fn next_chunk(&mut self, chunk_size: usize) -> Result<Vec<Event>> {
        next_snapshot_chunk(self, chunk_size).await
    }

    async fn checkpoint(
        &self,
        checkpoint: &mut dyn crate::checkpoint::Checkpoint,
        committed_event_count: u64,
    ) -> Result<()> {
        let payload = SnapshotCheckpointState {
            snapshot_id: self.snapshot.snapshot_id.clone(),
            snapshot_start_ts: self.snapshot.snapshot_start_ts,
            binlog_file: self.snapshot.binlog_file.clone(),
            binlog_pos: self.snapshot.binlog_pos,
            gtid: self.snapshot.gtid.clone(),
            current_table: self.current_table,
            next_chunk_index: self.next_chunk_index,
            tables: self.snapshot.tables.clone(),
        };

        let encoded = serde_json::to_vec(&payload)?;
        let snapshot_source = format!("{}_snapshot", self.source_name);
        let offset = GenericOffset::new(&snapshot_source, encoded);
        checkpoint.save(&offset, committed_event_count).await
    }

    async fn finish(&mut self) -> Result<SnapshotEnd> {
        self.sync_snapshot_tables();
        let total_processed: u64 = self
            .snapshot
            .tables
            .iter()
            .map(|table| table.rows_processed)
            .sum();
        if total_processed != self.emitted_rows {
            return Err(Error::SourceError(format!(
                "mysql snapshot consistency check failed: emitted_rows={} rows_processed={total_processed}",
                self.emitted_rows
            )));
        }
        if self.total_expected_rows() != total_processed {
            return Err(Error::SourceError(
                "mysql snapshot consistency check failed: not all rows were emitted".into(),
            ));
        }

        if self.transaction_open {
            let connection = self.connection.as_mut().ok_or_else(|| {
                Error::StateError(
                    "mysql snapshot transaction is open but connection is unavailable".into(),
                )
            })?;
            connection.query_drop("COMMIT").await.map_err(|error| {
                Error::SourceError(format!(
                    "failed to commit mysql snapshot transaction: {error}"
                ))
            })?;
            self.transaction_open = false;
            self.connection.take();
        }

        Ok(SnapshotEnd {
            snapshot_end_ts: now_millis(),
        })
    }
}

#[async_trait]
impl StreamHandle for MysqlStreamHandle {
    async fn next_events(&mut self, timeout_ms: u64) -> Result<Vec<Event>> {
        if self.stream.stream_state != StreamState::Streaming {
            return Err(Error::StateError(
                "mysql stream polling requested while stream is not running".into(),
            ));
        }

        if !self.requeued_events.is_empty() {
            let drained = self.requeued_events.drain(..).collect::<Vec<_>>();
            return Ok(drained);
        }

        let started = std::time::Instant::now();
        let timeout = Duration::from_millis(timeout_ms);
        // The caller's budget bounds batch assembly too, not only the wait for the first
        // event. A `timeout_ms` of 0 means "take what is immediately available", so give
        // the provider one poll interval to read what has already arrived.
        let deadline = if timeout_ms == 0 {
            started + Duration::from_millis(self.stream_poll_interval_ms)
        } else {
            started + timeout
        };

        loop {
            let messages = self
                .provider
                .poll_events(self.max_events_per_poll, deadline)
                .await?;
            if !messages.is_empty() {
                let events = self.process_messages(messages).await?;
                if !events.is_empty() {
                    tracing::debug!(
                        target: "rustcdc::source::mysql",
                        count = events.len(),
                        file = %self.stream.binlog_file,
                        pos = self.stream.binlog_pos,
                        "mysql stream events received",
                    );
                    return Ok(events);
                }
            }

            if timeout_ms == 0 || started.elapsed() >= timeout {
                return Ok(Vec::new());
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
        // `source_name` is the flavor ("mysql" or "mariadb") and determines the
        // checkpoint file name. Hardcoding "mysql" made a MariaDB stream write
        // checkpoint_mysql.json, find nothing on restart, and silently resume from the
        // current binlog position.
        let offset = MysqlOffset::new(
            self.source_name.clone(),
            self.stream.binlog_file.clone(),
            self.stream.binlog_pos,
            self.stream.gtid.clone(),
        );
        checkpoint.save(&offset, self.events_polled).await
    }

    fn position_offset(&self) -> Option<Box<dyn crate::core::Offset>> {
        Some(Box::new(MysqlOffset::new(
            self.source_name.clone(),
            self.stream.binlog_file.clone(),
            self.stream.binlog_pos,
            self.stream.gtid.clone(),
        )))
    }

    async fn requeue_events(&mut self, events: Vec<Event>) -> Result<()> {
        self.requeued_events.extend(events);
        Ok(())
    }

    async fn confirm_lsn(&mut self, _lsn: u64) -> Result<()> {
        Ok(())
    }

    fn resume_offset_for(&self, event: &Event) -> Option<String> {
        // A transaction is delivered in as many batches as it takes, so only its last event
        // may resume after its commit; every other resumes from before it, and
        // `resume_within` says how much of it to drop.
        let tx = event.transaction.as_ref()?;
        match self.tx_boundary(tx.tx_id) {
            Some(boundary) => Some(if is_last_of_transaction(event) {
                boundary.end.clone()
            } else {
                boundary.start.clone()
            }),
            None => (self.current_tx_id == Some(tx.tx_id)).then(|| self.tx_start.clone()),
        }
    }

    fn resume_within(&self, event: &Event) -> Option<crate::checkpoint::TransactionResume> {
        let tx = event.transaction.as_ref()?;
        let layout = match self.tx_boundary(tx.tx_id) {
            Some(_) if is_last_of_transaction(event) => return None,
            Some(boundary) => boundary.layout.clone(),
            None if self.current_tx_id == Some(tx.tx_id) => self.tx_buffer.layout(),
            None => return None,
        };
        crate::source::transaction::resume_within(
            Some(tx.tx_id),
            &layout,
            tx.event_index,
            &self.capture_filter,
        )
    }
}

fn is_last_of_transaction(event: &Event) -> bool {
    event.transaction.as_ref().is_some_and(|tx| {
        tx.total_events
            .is_some_and(|total| tx.event_index.saturating_add(1) >= total)
    })
}

impl MysqlStreamHandle {
    fn tx_boundary(&self, tx_id: u64) -> Option<&MysqlTxBoundary> {
        self.tx_boundaries
            .iter()
            .rev()
            .find(|boundary| boundary.tx_id == tx_id)
    }
}

impl Drop for MysqlStreamHandle {
    fn drop(&mut self) {
        self.stream.stream_state = StreamState::Stopped;
    }
}

#[async_trait]
trait ValidationBackend: Send + Sync {
    async fn gtid_mode_enabled(&self) -> Result<bool>;
    async fn binlog_format_row(&self) -> Result<bool>;
    async fn has_replication_privilege(&self) -> Result<bool>;
    async fn binlog_enabled(&self) -> Result<bool>;
    async fn master_position(&self) -> Result<(String, u64)>;
    /// `@@GLOBAL.binlog_row_metadata` — `FULL` or `MINIMAL`.
    ///
    /// MySQL 8.0/8.4 default to `MINIMAL`, under which `TABLE_MAP` events carry no
    /// column names and no primary-key flags. The binlog decoder then synthesizes
    /// positional placeholders (`@0`, `@1`, …) and reports `primary_key: None`.
    ///
    /// Returns `None` when the server does not expose the variable (older MariaDB),
    /// in which case the check is skipped rather than failing the connection.
    async fn binlog_row_metadata(&self) -> Result<Option<String>>;
    /// `@@GLOBAL.binlog_row_image` — `FULL`, `MINIMAL`, or `NOBLOB`.
    ///
    /// Anything other than `FULL` yields partial before/after images that this
    /// connector cannot distinguish from complete ones. `None` when unsupported.
    async fn binlog_row_image(&self) -> Result<Option<String>>;
    /// `@@GLOBAL.binlog_row_value_options` — empty, or `PARTIAL_JSON`.
    ///
    /// `PARTIAL_JSON` emits JSON diffs the row decoder cannot convert. `None` when
    /// the server does not expose the variable (MariaDB).
    async fn binlog_row_value_options(&self) -> Result<Option<String>>;
}

/// Read a global server variable, returning `None` when the server does not define it.
///
/// MySQL raises `ERROR 1193 (Unknown system variable)` for variables it does not
/// support — notably `binlog_row_metadata` and `binlog_row_value_options`, which do
/// not exist on MariaDB. Treating that as "not applicable" lets the same validation
/// run against both flavors without failing MariaDB outright.
async fn query_optional_global_var(pool: &MysqlConnections, expr: &str) -> Result<Option<String>> {
    let mut conn = pool
        .get_conn()
        .await
        .map_err(|error| error.context("failed to open connection for {expr}"))?;
    match conn
        .query_first::<Option<String>, _>(format!("SELECT {expr}"))
        .await
    {
        Ok(value) => Ok(value.flatten()),
        // Unknown system variable — the server does not support this setting.
        Err(error) if error.to_string().contains("1193") => Ok(None),
        Err(error) => Err(Error::SourceError(format!(
            "failed to query {expr}: {error}"
        ))),
    }
}

struct LiveValidationBackend<'a> {
    pool: &'a MysqlConnections,
}

#[async_trait]
impl ValidationBackend for LiveValidationBackend<'_> {
    async fn gtid_mode_enabled(&self) -> Result<bool> {
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|error| error.context("failed to query GTID mode"))?;
        let mode: Option<String> = conn
            .query_first("SELECT @@GLOBAL.GTID_MODE")
            .await
            .map_err(|error| Error::SourceError(format!("failed to query GTID mode: {error}")))?;
        Ok(mode
            .map(|value| value.eq_ignore_ascii_case("ON"))
            .unwrap_or(false))
    }

    async fn binlog_format_row(&self) -> Result<bool> {
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|error| error.context("failed to query binlog format"))?;
        let value: Option<String> = conn
            .query_first("SELECT @@GLOBAL.BINLOG_FORMAT")
            .await
            .map_err(|error| {
                Error::SourceError(format!("failed to query binlog format: {error}"))
            })?;
        Ok(value
            .map(|item| item.eq_ignore_ascii_case("ROW"))
            .unwrap_or(false))
    }

    async fn has_replication_privilege(&self) -> Result<bool> {
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|error| Error::SourceError(format!("failed to query grants: {error}")))?;
        let grants: Vec<String> = conn
            .query("SHOW GRANTS FOR CURRENT_USER()")
            .await
            .map_err(|error| Error::SourceError(format!("failed to query grants: {error}")))?;
        Ok(grants.into_iter().any(|grant| {
            let upper = grant.to_ascii_uppercase();
            upper.contains("REPLICATION") || upper.contains("ALL PRIVILEGES")
        }))
    }

    async fn binlog_enabled(&self) -> Result<bool> {
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|error| Error::SourceError(format!("failed to query log_bin: {error}")))?;
        let value: Option<u8> = conn
            .query_first("SELECT @@GLOBAL.LOG_BIN")
            .await
            .map_err(|error| Error::SourceError(format!("failed to query log_bin: {error}")))?;
        Ok(value.unwrap_or_default() != 0)
    }

    async fn binlog_row_metadata(&self) -> Result<Option<String>> {
        query_optional_global_var(self.pool, "@@GLOBAL.BINLOG_ROW_METADATA").await
    }

    async fn binlog_row_image(&self) -> Result<Option<String>> {
        query_optional_global_var(self.pool, "@@GLOBAL.BINLOG_ROW_IMAGE").await
    }

    async fn binlog_row_value_options(&self) -> Result<Option<String>> {
        query_optional_global_var(self.pool, "@@GLOBAL.BINLOG_ROW_VALUE_OPTIONS").await
    }

    async fn master_position(&self) -> Result<(String, u64)> {
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|error| error.context("failed to query master status"))?;
        let mut row: mysql_async::Row = match conn.query_first("SHOW MASTER STATUS").await {
            Ok(Some(row)) => row,
            Ok(None) => {
                return Err(Error::SourceError("mysql master status unavailable".into()));
            }
            Err(primary_error) => conn
                .query_first("SHOW BINARY LOG STATUS")
                .await
                .map_err(|fallback_error| {
                    Error::SourceError(format!(
                        "failed to query mysql binary log status (SHOW MASTER STATUS error: {primary_error}; SHOW BINARY LOG STATUS error: {fallback_error})"
                    ))
                })?
                .ok_or_else(|| Error::SourceError("mysql binary log status unavailable".into()))?,
        };
        let file: String = row.take(0).unwrap_or_default();
        let pos: u64 = row.take(1).unwrap_or(4);
        Ok((file, pos))
    }
}

#[cfg(test)]
mod tests {
    use super::row_shape;
    use crate::core::BeforeImage;
    use std::{
        collections::VecDeque,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
    };

    use async_trait::async_trait;
    use serde_json::json;

    use tokio::sync::Mutex;

    use super::advance_binlog_pos;

    use crate::{
        checkpoint::{Checkpoint, InMemoryCheckpoint, MysqlOffset},
        core::{Event, StructuredLogger, TransportConfig},
        source::{SnapshotHandle, Source, StreamHandle},
    };

    use super::MysqlSourceConfig;
    use super::parse_mariadb_gtid_event;
    use super::{
        ConnectionState, MAX_EVENTS_PER_POLL, MysqlBinlogMessage, MysqlBinlogProvider,
        MysqlConnection, MysqlRowChange, MysqlSnapshot, MysqlSnapshotHandle, MysqlStream,
        MysqlStreamHandle, STREAM_POLL_INTERVAL_MS, StreamState, TableSnapshot, TableSnapshotState,
        ValidationBackend,
    };
    use crate::SecretString;
    use crate::ddl_capture::{DdlDialect, extract_captured_ddl};

    struct MockValidationBackend {
        gtid_mode_enabled: bool,
        binlog_format_row: bool,
        has_replication_privilege: bool,
        binlog_enabled: bool,
        master_position_called: Arc<AtomicBool>,
        binlog_row_metadata: Option<String>,
        binlog_row_image: Option<String>,
        binlog_row_value_options: Option<String>,
    }

    impl Default for MockValidationBackend {
        fn default() -> Self {
            // Default to a correctly configured server so existing tests exercise the
            // checks they were written for, not the row-image guards.
            Self {
                gtid_mode_enabled: false,
                binlog_format_row: false,
                has_replication_privilege: false,
                binlog_enabled: false,
                master_position_called: Arc::new(AtomicBool::new(false)),
                binlog_row_metadata: Some("FULL".into()),
                binlog_row_image: Some("FULL".into()),
                binlog_row_value_options: Some(String::new()),
            }
        }
    }

    #[async_trait]
    impl ValidationBackend for MockValidationBackend {
        async fn binlog_row_metadata(&self) -> crate::core::Result<Option<String>> {
            Ok(self.binlog_row_metadata.clone())
        }

        async fn binlog_row_image(&self) -> crate::core::Result<Option<String>> {
            Ok(self.binlog_row_image.clone())
        }

        async fn binlog_row_value_options(&self) -> crate::core::Result<Option<String>> {
            Ok(self.binlog_row_value_options.clone())
        }

        async fn gtid_mode_enabled(&self) -> crate::core::Result<bool> {
            Ok(self.gtid_mode_enabled)
        }

        async fn binlog_format_row(&self) -> crate::core::Result<bool> {
            Ok(self.binlog_format_row)
        }

        async fn has_replication_privilege(&self) -> crate::core::Result<bool> {
            Ok(self.has_replication_privilege)
        }

        async fn binlog_enabled(&self) -> crate::core::Result<bool> {
            Ok(self.binlog_enabled)
        }

        async fn master_position(&self) -> crate::core::Result<(String, u64)> {
            self.master_position_called.store(true, Ordering::Relaxed);
            Ok(("mysql-bin.000001".into(), 4))
        }
    }

    #[test]
    fn config_validation_rejects_empty_fields() {
        let config = MysqlSourceConfig::default();
        assert!(config.validate().is_err());
    }

    #[test]
    fn config_validation_rejects_zero_stream_tuning() {
        let mut config = MysqlSourceConfig {
            host: "localhost".into(),
            port: 3306,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            server_id: 1,
            gtid_mode_enabled: false,
            binlog_format_check: true,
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
        config.transaction_buffer_bytes = 0;
        assert!(config.validate().is_err());
        config.transaction_buffer_bytes = MysqlSourceConfig::default_transaction_buffer_bytes();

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
    fn default_config_prefers_tls_when_available() {
        let config = MysqlSourceConfig::default();
        assert!(config.transport.is_tls());
    }

    #[test]
    fn debug_redacts_password() {
        let config = MysqlSourceConfig {
            host: "localhost".into(),
            port: 3306,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            server_id: 7,
            gtid_mode_enabled: true,
            binlog_format_check: true,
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
        let config = MysqlSourceConfig {
            host: "localhost".into(),
            port: 3306,
            user: "cdc".into(),
            password: SecretString::from_callback("mysql-test", || Ok("secret".to_string())),
            database: "app".into(),
            server_id: 7,
            gtid_mode_enabled: false,
            binlog_format_check: true,
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        };

        assert!(config.validate().is_ok());
        assert!(config.build_pool_opts().is_ok());
    }

    #[test]
    fn callback_backed_password_is_re_resolved_for_rotation() {
        let counter = Arc::new(AtomicUsize::new(0));
        let config = MysqlSourceConfig {
            host: "localhost".into(),
            port: 3306,
            user: "cdc".into(),
            password: {
                let counter = counter.clone();
                SecretString::from_callback("mysql-rotation", move || {
                    let next = counter.fetch_add(1, Ordering::Relaxed) + 1;
                    Ok(format!("secret-{next}"))
                })
            },
            database: "app".into(),
            server_id: 7,
            gtid_mode_enabled: false,
            binlog_format_check: true,
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        };

        let _ = config.build_pool_opts().unwrap();
        let _ = config.build_pool_opts().unwrap();

        assert_eq!(counter.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn a_deferred_secret_is_distinguishable_from_an_inline_one() {
        // The distinction the pool-credential warning rests on. A provider-backed secret
        // may be short-lived; an inline one cannot be.
        use crate::core::SecretString;

        assert!(!SecretString::new("static").is_deferred());
        assert!(SecretString::from_callback("iam-token", || Ok("t".into())).is_deferred());
    }

    #[test]
    fn aws_iam_auth_mode_requires_tls() {
        let mut config = MysqlSourceConfig {
            host: "localhost".into(),
            port: 3306,
            user: "cdc".into(),
            password: SecretString::from_callback(
                "mysql-iam-token",
                || Ok("iam-token".to_string()),
            ),
            auth_mode: super::DatabaseAuthMode::AwsIamToken,
            database: "app".into(),
            server_id: 7,
            gtid_mode_enabled: false,
            binlog_format_check: true,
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
        let config = MysqlSourceConfig {
            host: "localhost".into(),
            port: 3306,
            user: "cdc".into(),
            password: "secret".into(),
            auth_mode: super::DatabaseAuthMode::Password,
            database: "app".into(),
            server_id: 7,
            gtid_mode_enabled: false,
            binlog_format_check: true,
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
        let plaintext = MysqlSourceConfig::default().with_plaintext_transport();
        assert!(!plaintext.transport.is_tls());

        let tls = plaintext.with_tls_transport();
        assert!(tls.transport.is_tls());
    }

    #[tokio::test]
    async fn source_type_is_mysql() {
        let connection = MysqlConnection::new(MysqlSourceConfig {
            host: "localhost".into(),
            port: 3306,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            server_id: 10,
            gtid_mode_enabled: false,
            binlog_format_check: true,
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        });

        assert_eq!(connection.source_type(), "mysql");
        let capabilities = connection.capabilities();
        assert!(capabilities.snapshot);
        assert!(capabilities.handoff);
        assert!(capabilities.heartbeat);
        assert!(capabilities.ddl_capture);
    }

    #[tokio::test]
    async fn validation_passes_when_prerequisites_are_satisfied() {
        let config = MysqlSourceConfig {
            host: "localhost".into(),
            port: 3306,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            server_id: 10,
            gtid_mode_enabled: true,
            binlog_format_check: true,
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        };
        let backend = MockValidationBackend {
            gtid_mode_enabled: true,
            binlog_format_row: true,
            has_replication_privilege: true,
            binlog_enabled: true,
            ..Default::default()
        };

        MysqlConnection::validate_with_backend(&config, &backend)
            .await
            .unwrap();
        assert!(backend.master_position_called.load(Ordering::Relaxed));
    }

    /// Base config for the row-image fidelity guards below.
    fn row_image_guard_config() -> MysqlSourceConfig {
        MysqlSourceConfig {
            host: "localhost".into(),
            port: 3306,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            server_id: 10,
            gtid_mode_enabled: false,
            binlog_format_check: true,
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        }
    }

    fn row_image_guard_backend() -> MockValidationBackend {
        MockValidationBackend {
            gtid_mode_enabled: false,
            binlog_format_row: true,
            has_replication_privilege: true,
            binlog_enabled: true,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn validation_rejects_minimal_binlog_row_metadata() {
        // MySQL 8's default. Without FULL the binlog carries no column names and no
        // PK flags, so events would be emitted with `@0`/`@1` keys and no primary key.
        let backend = MockValidationBackend {
            binlog_row_metadata: Some("MINIMAL".into()),
            ..row_image_guard_backend()
        };

        let error = MysqlConnection::validate_with_backend(&row_image_guard_config(), &backend)
            .await
            .expect_err("MINIMAL binlog_row_metadata must be rejected");
        let message = error.to_string();
        assert!(message.contains("binlog_row_metadata"), "{message}");
        assert!(message.contains("FULL"), "{message}");
    }

    #[tokio::test]
    async fn validation_rejects_non_full_binlog_row_image() {
        for value in ["MINIMAL", "NOBLOB"] {
            let backend = MockValidationBackend {
                binlog_row_image: Some(value.into()),
                ..row_image_guard_backend()
            };

            let error = MysqlConnection::validate_with_backend(&row_image_guard_config(), &backend)
                .await
                .expect_err("non-FULL binlog_row_image must be rejected");
            let message = error.to_string();
            assert!(message.contains("binlog_row_image"), "{message}");
            assert!(message.contains(value), "{message}");
        }
    }

    #[test]
    fn a_compressed_transaction_keeps_the_payload_events_end_position() {
        // Regression: `binlog_transaction_compression = ON` (MySQL 8.0.20+) writes a
        // whole transaction as one zstd `Transaction_payload_event`. `mysql_async`
        // decompresses it transparently and hands back the inner events, whose headers
        // carry `log_pos = 0` — they were never written to the file individually. A
        // position tracker that assigned that zero would checkpoint every commit inside a
        // compressed transaction at `<file>:0`. The server rejects a dump request below
        // position 4 outright, so a restart could not resume; the checkpoint's
        // monotonicity check does not catch it because the committed-event count still
        // advances.
        //
        // This walks the exact header sequence such a transaction produces.
        const PAYLOAD_END: u32 = 4_242;

        let mut pos = 1_000;
        // GTID_EVENT — a real, positioned event.
        pos = advance_binlog_pos(pos, 1_100);
        // TRANSACTION_PAYLOAD_EVENT — yielded first, carries the real end position for
        // everything inside it.
        pos = advance_binlog_pos(pos, PAYLOAD_END);
        // The decompressed contents: BEGIN, TABLE_MAP, WRITE_ROWS, XID — all `log_pos = 0`.
        for _ in 0..4 {
            pos = advance_binlog_pos(pos, 0);
            assert_eq!(
                pos, PAYLOAD_END,
                "an event unpacked from a compressed payload must resume at the \
                 payload's end position, never at 0"
            );
        }

        // The next ordinary event resumes normal tracking.
        assert_eq!(advance_binlog_pos(pos, 4_400), 4_400);
    }

    #[test]
    fn an_artificial_event_does_not_reset_the_tracked_position() {
        // The server synthesises a FORMAT_DESCRIPTION_EVENT at the head of every dump
        // with `log_pos = 0`. Mid-stream — after a reconnect, for instance — that must
        // not rewind the coordinate the checkpoint is about to record.
        assert_eq!(advance_binlog_pos(9_999, 0), 9_999);
        // And it must not invent a position before the first real event either.
        assert_eq!(advance_binlog_pos(0, 0), 0);
    }

    #[tokio::test]
    async fn validation_rejects_partial_json_row_value_options() {
        // PARTIAL_JSON emits JSON diffs the row decoder cannot convert, and the failure
        // recurs on every restart because it precedes any checkpoint advance.
        let backend = MockValidationBackend {
            binlog_row_value_options: Some("PARTIAL_JSON".into()),
            ..row_image_guard_backend()
        };

        let error = MysqlConnection::validate_with_backend(&row_image_guard_config(), &backend)
            .await
            .expect_err("PARTIAL_JSON binlog_row_value_options must be rejected");
        assert!(
            error.to_string().contains("binlog_row_value_options"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn validation_skips_row_image_guards_when_server_lacks_the_variables() {
        // MariaDB does not define binlog_row_metadata / binlog_row_value_options.
        // `None` means "unsupported", which must not fail the connection.
        let backend = MockValidationBackend {
            binlog_row_metadata: None,
            binlog_row_image: None,
            binlog_row_value_options: None,
            ..row_image_guard_backend()
        };

        MysqlConnection::validate_with_backend(&row_image_guard_config(), &backend)
            .await
            .expect("absent variables must be treated as not-applicable, not as a failure");
    }

    #[tokio::test]
    async fn validation_rejects_missing_gtid_mode_when_required() {
        let config = MysqlSourceConfig {
            host: "localhost".into(),
            port: 3306,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            server_id: 10,
            gtid_mode_enabled: true,
            binlog_format_check: true,
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        };
        let backend = MockValidationBackend {
            gtid_mode_enabled: false,
            binlog_format_row: true,
            has_replication_privilege: true,
            binlog_enabled: true,
            ..Default::default()
        };

        let error = MysqlConnection::validate_with_backend(&config, &backend)
            .await
            .unwrap_err();
        assert!(matches!(error, crate::core::Error::SourceError(_)));
    }

    #[tokio::test]
    async fn validation_rejects_missing_binlog_or_privilege() {
        let config = MysqlSourceConfig {
            host: "localhost".into(),
            port: 3306,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            server_id: 10,
            gtid_mode_enabled: false,
            binlog_format_check: true,
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        };

        let missing_priv = MockValidationBackend {
            gtid_mode_enabled: true,
            binlog_format_row: true,
            has_replication_privilege: false,
            binlog_enabled: true,
            ..Default::default()
        };
        let error = MysqlConnection::validate_with_backend(&config, &missing_priv)
            .await
            .unwrap_err();
        assert!(matches!(error, crate::core::Error::SourceError(_)));

        let missing_binlog = MockValidationBackend {
            gtid_mode_enabled: true,
            binlog_format_row: true,
            has_replication_privilege: true,
            binlog_enabled: false,
            ..Default::default()
        };
        let error = MysqlConnection::validate_with_backend(&config, &missing_binlog)
            .await
            .unwrap_err();
        assert!(matches!(error, crate::core::Error::SourceError(_)));
    }

    struct MockBinlogProvider {
        batches: VecDeque<Vec<MysqlBinlogMessage>>,
    }

    impl MockBinlogProvider {
        fn new(batches: Vec<Vec<MysqlBinlogMessage>>) -> Self {
            Self {
                batches: batches.into_iter().collect(),
            }
        }
    }

    #[async_trait]
    impl MysqlBinlogProvider for MockBinlogProvider {
        async fn poll_events(
            &mut self,
            _max_events: usize,
            _deadline: std::time::Instant,
        ) -> crate::core::Result<Vec<MysqlBinlogMessage>> {
            Ok(self.batches.pop_front().unwrap_or_default())
        }
    }

    fn row_change(
        table: &str,
        before: Option<serde_json::Value>,
        after: Option<serde_json::Value>,
    ) -> MysqlRowChange {
        row_change_under(
            table,
            before,
            after,
            row_shape::tests::table_map(&[("id", row_shape::TypeFamily::Integer, false)], &["id"]),
        )
    }

    /// A row written under the given table map.
    fn row_change_under(
        table: &str,
        before: Option<serde_json::Value>,
        after: Option<serde_json::Value>,
        table_map: Arc<row_shape::TableMapColumns>,
    ) -> MysqlRowChange {
        MysqlRowChange {
            schema: Some("app".into()),
            table: table.into(),
            primary_key: Some(vec!["id".into()]),
            before,
            after,
            table_map,
        }
    }

    /// A handle whose `information_schema` read is supplied by the test.
    fn make_stream_handle_with_catalog(
        provider: MockBinlogProvider,
        catalog_columns: crate::source::schema_catalog::CatalogSchemas,
        catalog_primary_keys: std::collections::HashMap<(String, String), Vec<String>>,
    ) -> MysqlStreamHandle {
        MysqlStreamHandle::new(
            "mysql".into(),
            MysqlStream {
                binlog_file: "mysql-bin.000001".into(),
                binlog_pos: 4,
                gtid: String::new(),
                stream_state: StreamState::Streaming,
            },
            Box::new(provider),
            super::MAX_EVENTS_PER_POLL,
            super::STREAM_POLL_INTERVAL_MS,
            Vec::new(),
            Vec::new(),
            catalog_columns,
            catalog_primary_keys,
        )
    }

    /// A table's first rows in a run arrive alone: the shape is on each row, and no schema
    /// event stands in front of them.
    #[tokio::test]
    async fn no_read_schema_event_is_emitted() {
        use crate::source::schema_catalog::{CatalogColumn, CatalogSchemas};

        let mut catalog = CatalogSchemas::new();
        catalog.insert(
            ("app".to_string(), "users".to_string()),
            vec![
                CatalogColumn {
                    name: "id".into(),
                    data_type: "bigint unsigned".into(),
                    nullable: false,
                },
                CatalogColumn {
                    name: "amount".into(),
                    data_type: "decimal(12,4)".into(),
                    nullable: true,
                },
            ],
        );
        let mut keys = std::collections::HashMap::new();
        keys.insert(
            ("app".to_string(), "users".to_string()),
            vec!["id".to_string()],
        );

        let mut handle = make_stream_handle_with_catalog(
            MockBinlogProvider::new(vec![vec![
                MysqlBinlogMessage::Begin {
                    tx_id: 7,
                    timestamp_ms: 1,
                },
                MysqlBinlogMessage::WriteRows(row_change_under(
                    "users",
                    None,
                    Some(json!({"id": "1", "amount": "12345.6789"})),
                    users_table_map(),
                )),
                MysqlBinlogMessage::WriteRows(row_change_under(
                    "users",
                    None,
                    Some(json!({"id": "2", "amount": "1.0000"})),
                    users_table_map(),
                )),
                MysqlBinlogMessage::Xid {
                    tx_id: 7,
                    timestamp_ms: 2,
                    binlog_file: "mysql-bin.000001".into(),
                    binlog_pos: 100,
                    gtid: None,
                },
            ]]),
            catalog,
            keys,
        );

        let events = handle.next_events(50).await.unwrap();
        assert_eq!(
            events.iter().map(|event| event.op).collect::<Vec<_>>(),
            [
                crate::core::Operation::Insert,
                crate::core::Operation::Insert
            ],
            "a row carries its shape; no schema event precedes it"
        );
        assert!(events.iter().all(|event| event.shape.is_some()));
    }

    fn users_table_map() -> Arc<row_shape::TableMapColumns> {
        row_shape::tests::table_map(
            &[
                ("id", row_shape::TypeFamily::Integer, false),
                ("amount", row_shape::TypeFamily::Decimal, true),
            ],
            &["id"],
        )
    }

    /// A stream row carries the catalogue's declared types, nullability and key when they
    /// agree with the row's table map, and no shape when they do not.
    #[tokio::test]
    async fn mysql_rows_carry_the_catalogue_shape() {
        use crate::source::schema_catalog::{CatalogColumn, CatalogSchemas};

        let mut catalog = CatalogSchemas::new();
        catalog.insert(
            ("app".to_string(), "users".to_string()),
            vec![
                CatalogColumn {
                    name: "id".into(),
                    data_type: "bigint unsigned".into(),
                    nullable: false,
                },
                CatalogColumn {
                    name: "amount".into(),
                    data_type: "decimal(12,4)".into(),
                    nullable: true,
                },
            ],
        );
        let keys = std::collections::HashMap::from([(
            ("app".to_string(), "users".to_string()),
            vec!["id".to_string()],
        )]);
        let mut handle = make_stream_handle_with_catalog(
            MockBinlogProvider::new(vec![vec![
                MysqlBinlogMessage::Begin {
                    tx_id: 7,
                    timestamp_ms: 1,
                },
                MysqlBinlogMessage::WriteRows(row_change_under(
                    "users",
                    None,
                    Some(json!({"id": "1", "amount": "1.0000"})),
                    users_table_map(),
                )),
                // Written under a table map whose `amount` is NOT NULL: not this shape.
                MysqlBinlogMessage::WriteRows(row_change_under(
                    "users",
                    None,
                    Some(json!({"id": "2", "amount": "2.0000"})),
                    row_shape::tests::table_map(
                        &[
                            ("id", row_shape::TypeFamily::Integer, false),
                            ("amount", row_shape::TypeFamily::Decimal, false),
                        ],
                        &["id"],
                    ),
                )),
                MysqlBinlogMessage::Xid {
                    tx_id: 7,
                    timestamp_ms: 2,
                    binlog_file: "mysql-bin.000001".into(),
                    binlog_pos: 100,
                    gtid: None,
                },
            ]]),
            catalog,
            keys,
        );

        let events = handle.next_events(50).await.unwrap();
        let rows: Vec<_> = events
            .iter()
            .filter(|event| event.op == crate::core::Operation::Insert)
            .collect();
        let shape = rows[0]
            .shape
            .as_ref()
            .expect("the agreeing row carries a shape");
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
            [
                ("id", "bigint unsigned", false),
                ("amount", "decimal(12,4)", true)
            ]
        );
        assert_eq!(shape.primary_key().unwrap(), ["id".to_string()]);
        assert!(
            rows[1].shape.is_none(),
            "a disagreeing table map gets no shape"
        );
    }

    fn catalogue_of(shapes: &[crate::RowShape]) -> Box<row_shape::tests::FakeCatalogue> {
        let held = Arc::new(std::sync::Mutex::new(
            shapes
                .iter()
                .map(|shape| {
                    (
                        (shape.schema().to_string(), shape.table().to_string()),
                        shape.clone(),
                    )
                })
                .collect(),
        ));
        Box::new(row_shape::tests::FakeCatalogue {
            shapes: held,
            reads: Arc::new(std::sync::Mutex::new(0)),
        })
    }

    fn id_only() -> crate::RowShape {
        crate::RowShape::new(
            "app",
            "users",
            vec![crate::ShapeColumn::new("id", "bigint", false)],
            vec!["id".into()],
        )
        .unwrap()
    }

    fn id_and_note() -> crate::RowShape {
        crate::RowShape::new(
            "app",
            "users",
            vec![
                crate::ShapeColumn::new("id", "bigint", false),
                crate::ShapeColumn::new("note", "text", true),
            ],
            vec!["id".into()],
        )
        .unwrap()
    }

    fn id_and_note_map() -> Arc<row_shape::TableMapColumns> {
        row_shape::tests::table_map(
            &[
                ("id", row_shape::TypeFamily::Integer, false),
                ("note", row_shape::TypeFamily::Blob, true),
            ],
            &["id"],
        )
    }

    fn insert_tx(tx_id: u64, pos: u32, change: MysqlRowChange) -> Vec<MysqlBinlogMessage> {
        vec![
            MysqlBinlogMessage::Begin {
                tx_id,
                timestamp_ms: 1,
            },
            MysqlBinlogMessage::WriteRows(change),
            MysqlBinlogMessage::Xid {
                tx_id,
                timestamp_ms: 2,
                binlog_file: "mysql-bin.000001".into(),
                binlog_pos: pos,
                gtid: None,
            },
        ]
    }

    fn add_note_ddl(pos: u32) -> MysqlBinlogMessage {
        MysqlBinlogMessage::Ddl {
            captured: crate::ddl_capture::parse_ddl_statement(
                crate::ddl_capture::DdlDialect::Mysql,
                "ALTER TABLE users ADD COLUMN note text",
            )
            .expect("a parseable ALTER")
            .into_captured(),
            timestamp_ms: 3,
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: pos,
        }
    }

    /// Resumed from before an `ALTER`: the catalogue read at start is already the new shape,
    /// and the old rows' table maps disagree with it, so they carry none. The `ALTER` then
    /// triggers a re-read, and the rows after it carry the new shape.
    #[tokio::test]
    async fn mysql_rows_resumed_before_an_alter_carry_no_shape() {
        let mut messages = insert_tx(
            1,
            100,
            row_change_under(
                "users",
                None,
                Some(json!({"id": "1"})),
                row_shape::tests::table_map(
                    &[("id", row_shape::TypeFamily::Integer, false)],
                    &["id"],
                ),
            ),
        );
        // Unqualified, as an application would write it: the parser files it under a
        // placeholder schema, and the re-read must still find `app.users`.
        messages.push(add_note_ddl(200));
        messages.extend(insert_tx(
            2,
            300,
            row_change_under(
                "users",
                None,
                Some(json!({"id": "2", "note": "x"})),
                id_and_note_map(),
            ),
        ));
        let mut handle = make_stream_handle_with_catalog(
            MockBinlogProvider::new(vec![messages]),
            crate::source::schema_catalog::CatalogSchemas::from([(
                ("app".to_string(), "users".to_string()),
                vec![
                    crate::source::schema_catalog::CatalogColumn {
                        name: "id".into(),
                        data_type: "bigint".into(),
                        nullable: false,
                    },
                    crate::source::schema_catalog::CatalogColumn {
                        name: "note".into(),
                        data_type: "text".into(),
                        nullable: true,
                    },
                ],
            )]),
            std::collections::HashMap::from([(
                ("app".to_string(), "users".to_string()),
                vec!["id".to_string()],
            )]),
        );
        let reader = catalogue_of(&[id_and_note()]);
        handle.shapes.set_reader(reader);

        let events = handle.next_events(50).await.unwrap();
        let rows: Vec<_> = events
            .iter()
            .filter(|event| event.op == crate::core::Operation::Insert)
            .collect();
        assert_eq!(rows.len(), 2, "{events:?}");
        assert!(
            rows[0].shape.is_none(),
            "a row from before the ALTER must not carry the catalogue's newer shape"
        );
        assert_eq!(rows[1].shape.as_deref(), Some(&id_and_note()));
    }

    /// An `ALTER … ADD COLUMN` in the binlog: the rows before it carry the old shape, the
    /// rows after it the re-read one, which includes the new column.
    #[tokio::test]
    async fn mysql_rows_after_add_column_carry_it() {
        let mut messages = insert_tx(
            1,
            100,
            row_change_under(
                "users",
                None,
                Some(json!({"id": "1"})),
                row_shape::tests::table_map(
                    &[("id", row_shape::TypeFamily::Integer, false)],
                    &["id"],
                ),
            ),
        );
        messages.push(add_note_ddl(200));
        messages.extend(insert_tx(
            2,
            300,
            row_change_under(
                "users",
                None,
                Some(json!({"id": "2", "note": "x"})),
                id_and_note_map(),
            ),
        ));
        let mut handle = make_stream_handle_with_catalog(
            MockBinlogProvider::new(vec![messages]),
            crate::source::schema_catalog::CatalogSchemas::from([(
                ("app".to_string(), "users".to_string()),
                vec![crate::source::schema_catalog::CatalogColumn {
                    name: "id".into(),
                    data_type: "bigint".into(),
                    nullable: false,
                }],
            )]),
            std::collections::HashMap::from([(
                ("app".to_string(), "users".to_string()),
                vec!["id".to_string()],
            )]),
        );
        // The catalogue the stream will find when it re-reads after the ALTER.
        let reader = catalogue_of(&[id_and_note()]);
        handle.shapes.set_reader(reader);

        let events = handle.next_events(50).await.unwrap();
        let rows: Vec<_> = events
            .iter()
            .filter(|event| event.op == crate::core::Operation::Insert)
            .collect();
        assert_eq!(rows[0].shape.as_deref(), Some(&id_only()));
        assert_eq!(rows[1].shape.as_deref(), Some(&id_and_note()));
    }

    /// A change the table map cannot see (`varchar(64)` to `varchar(128)`) still reaches the
    /// rows after the `ALTER`, because the statement makes the stream re-read the catalogue.
    #[tokio::test]
    async fn a_type_change_within_a_family_reaches_the_rows_after_the_alter() {
        let note = |data_type: &str| {
            crate::RowShape::new(
                "app",
                "users",
                vec![
                    crate::ShapeColumn::new("id", "bigint", false),
                    crate::ShapeColumn::new("note", data_type, true),
                ],
                vec!["id".into()],
            )
            .unwrap()
        };
        let string_map = || {
            row_shape::tests::table_map(
                &[
                    ("id", row_shape::TypeFamily::Integer, false),
                    ("note", row_shape::TypeFamily::String, true),
                ],
                &["id"],
            )
        };
        let mut messages = insert_tx(
            1,
            100,
            row_change_under("users", None, Some(json!({"id": "1"})), string_map()),
        );
        messages.push(MysqlBinlogMessage::Ddl {
            captured: crate::ddl_capture::parse_ddl_statement(
                crate::ddl_capture::DdlDialect::Mysql,
                "ALTER TABLE users MODIFY note varchar(128)",
            )
            .expect("a parseable ALTER")
            .into_captured(),
            timestamp_ms: 3,
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 200,
        });
        messages.extend(insert_tx(
            2,
            300,
            row_change_under("users", None, Some(json!({"id": "2"})), string_map()),
        ));
        let mut handle = make_stream_handle_with_catalog(
            MockBinlogProvider::new(vec![messages]),
            crate::source::schema_catalog::CatalogSchemas::from([(
                ("app".to_string(), "users".to_string()),
                vec![
                    crate::source::schema_catalog::CatalogColumn {
                        name: "id".into(),
                        data_type: "bigint".into(),
                        nullable: false,
                    },
                    crate::source::schema_catalog::CatalogColumn {
                        name: "note".into(),
                        data_type: "varchar(64)".into(),
                        nullable: true,
                    },
                ],
            )]),
            std::collections::HashMap::from([(
                ("app".to_string(), "users".to_string()),
                vec!["id".to_string()],
            )]),
        );
        let reader = catalogue_of(&[note("varchar(128)")]);
        handle.shapes.set_reader(reader);

        let events = handle.next_events(50).await.unwrap();
        let rows: Vec<_> = events
            .iter()
            .filter(|event| event.op == crate::core::Operation::Insert)
            .collect();
        assert_eq!(rows[0].shape.as_deref(), Some(&note("varchar(64)")));
        assert_eq!(rows[1].shape.as_deref(), Some(&note("varchar(128)")));
    }

    /// After a DDL statement the catalogue's shape may be stale, and until a re-read succeeds
    /// (here there is no reader) the rows carry none — never the old one.
    #[tokio::test]
    async fn rows_after_an_alter_claim_no_stale_shape() {
        use crate::ddl_capture::{DdlDialect, parse_ddl_statement};
        use crate::source::schema_catalog::{CatalogColumn, CatalogSchemas};

        let mut catalog = CatalogSchemas::new();
        catalog.insert(
            ("app".to_string(), "users".to_string()),
            vec![CatalogColumn {
                name: "id".into(),
                data_type: "bigint".into(),
                nullable: false,
            }],
        );
        let alter = parse_ddl_statement(
            DdlDialect::Mysql,
            "ALTER TABLE app.users ADD COLUMN note text",
        )
        .expect("a parseable ALTER")
        .into_captured();
        let mut handle = make_stream_handle_with_catalog(
            MockBinlogProvider::new(vec![vec![
                MysqlBinlogMessage::Begin {
                    tx_id: 1,
                    timestamp_ms: 1,
                },
                MysqlBinlogMessage::WriteRows(row_change("users", None, Some(json!({"id": "1"})))),
                MysqlBinlogMessage::Xid {
                    tx_id: 1,
                    timestamp_ms: 2,
                    binlog_file: "mysql-bin.000001".into(),
                    binlog_pos: 100,
                    gtid: None,
                },
                MysqlBinlogMessage::Ddl {
                    captured: alter,
                    timestamp_ms: 3,
                    binlog_file: "mysql-bin.000001".into(),
                    binlog_pos: 200,
                },
                MysqlBinlogMessage::Begin {
                    tx_id: 2,
                    timestamp_ms: 4,
                },
                MysqlBinlogMessage::WriteRows(row_change(
                    "users",
                    None,
                    Some(json!({"id": "2", "note": "x"})),
                )),
                MysqlBinlogMessage::Xid {
                    tx_id: 2,
                    timestamp_ms: 5,
                    binlog_file: "mysql-bin.000001".into(),
                    binlog_pos: 300,
                    gtid: None,
                },
            ]]),
            catalog,
            std::collections::HashMap::from([(
                ("app".to_string(), "users".to_string()),
                vec!["id".to_string()],
            )]),
        );

        let events = handle.next_events(50).await.unwrap();
        let rows: Vec<_> = events
            .iter()
            .filter(|event| event.op == crate::core::Operation::Insert)
            .collect();
        assert_eq!(rows.len(), 2, "{events:?}");
        assert!(
            rows[0].shape.is_some(),
            "before the ALTER the row carries its shape"
        );
        assert_eq!(
            rows[1].shape, None,
            "after an ALTER, with no catalogue re-read possible, the shape is unknown — not the \
             old one"
        );
    }

    fn make_stream_handle(
        file: &str,
        pos: u32,
        gtid: &str,
        provider: MockBinlogProvider,
    ) -> MysqlStreamHandle {
        MysqlStreamHandle::new(
            "mysql".into(),
            MysqlStream {
                binlog_file: file.into(),
                binlog_pos: pos,
                gtid: gtid.into(),
                stream_state: StreamState::Streaming,
            },
            Box::new(provider),
            super::MAX_EVENTS_PER_POLL,
            super::STREAM_POLL_INTERVAL_MS,
            Vec::new(),
            Vec::new(),
            crate::source::schema_catalog::CatalogSchemas::new(),
            std::collections::HashMap::new(),
        )
    }

    fn rows_of(tx_id: u64, ids: std::ops::RangeInclusive<u32>) -> Vec<MysqlBinlogMessage> {
        let mut messages = vec![MysqlBinlogMessage::Begin {
            tx_id,
            timestamp_ms: 1,
        }];
        messages.extend(ids.map(|id| {
            MysqlBinlogMessage::WriteRows(row_change("users", None, Some(json!({ "id": id }))))
        }));
        messages
    }

    fn xid(tx_id: u64) -> MysqlBinlogMessage {
        MysqlBinlogMessage::Xid {
            tx_id,
            timestamp_ms: 2,
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 9_000,
            gtid: None,
        }
    }

    #[tokio::test]
    async fn a_transaction_past_the_buffer_is_released_before_its_xid() {
        // The XID arrives in a later poll: whatever the first poll returns was released
        // before it.
        let mut handle = make_stream_handle(
            "mysql-bin.000001",
            4,
            "",
            MockBinlogProvider::new(vec![rows_of(77, 1..=50), vec![xid(77)]]),
        );
        handle.tx_buffer = crate::source::transaction::TransactionBuffer::new(200);

        let early = handle.next_events(1_000).await.unwrap();
        assert!(
            !early.is_empty() && early.len() < 50,
            "released before the XID, all but the newest: {}",
            early.len()
        );
        let mut events = early;
        events.extend(handle.next_events(1_000).await.unwrap());
        assert_eq!(events.len(), 50);
        for (index, event) in events.iter().enumerate() {
            let tx = event.transaction.as_ref().expect("tx metadata");
            assert_eq!(tx.event_index as usize, index);
            assert_eq!(event.source.offset, "mysql-bin.000001:4", "event {index}");
        }
        assert_eq!(events[0].transaction.as_ref().unwrap().total_events, None);
        assert_eq!(
            events[49].transaction.as_ref().unwrap().total_events,
            Some(50),
            "the last event carries the total"
        );
        // An early event resumes before the transaction and records how much was delivered.
        let resume = handle
            .resume_within(&events[9])
            .expect("inside the transaction");
        assert_eq!((resume.tx_id, resume.delivered), (Some(77), 10));
        assert_eq!(
            handle.resume_offset_for(&events[9]).as_deref(),
            Some("mysql-bin.000001:4")
        );
        assert_eq!(
            handle.resume_offset_for(&events[49]).as_deref(),
            Some("mysql-bin.000001:9000"),
            "the last event resumes after the commit"
        );
    }

    #[tokio::test]
    async fn a_resume_into_another_transaction_fails() {
        let resume = |tx_id| crate::checkpoint::TransactionResume {
            tx_id: Some(tx_id),
            delivered: 3,
            filter: crate::source::transaction::capture_filter_fingerprint(&[&[], &[]]),
        };

        let mut same = make_stream_handle(
            "mysql-bin.000001",
            4,
            "",
            MockBinlogProvider::new(vec![[rows_of(77, 1..=5), vec![xid(77)]].concat()]),
        );
        same.pending_resume = Some(resume(77));
        let ids: Vec<_> = same
            .next_events(50)
            .await
            .unwrap()
            .iter()
            .map(|event| event.after.as_ref().unwrap()["id"].clone())
            .collect();
        assert_eq!(ids, [json!(4), json!(5)], "the delivered three are dropped");

        let mut other = make_stream_handle(
            "mysql-bin.000001",
            4,
            "",
            MockBinlogProvider::new(vec![[rows_of(78, 1..=5), vec![xid(78)]].concat()]),
        );
        other.pending_resume = Some(resume(77));
        let error = other
            .next_events(50)
            .await
            .expect_err("another transaction");
        assert!(
            matches!(error, crate::core::Error::Unrecoverable(_)),
            "{error}"
        );
    }

    #[tokio::test]
    async fn stream_maps_insert_update_delete_with_xid_boundaries() {
        let mut handle = make_stream_handle(
            "mysql-bin.000001",
            4,
            "",
            MockBinlogProvider::new(vec![vec![
                MysqlBinlogMessage::Begin {
                    tx_id: 77,
                    timestamp_ms: 1,
                },
                MysqlBinlogMessage::WriteRows(row_change(
                    "users",
                    None,
                    Some(json!({"id": 1, "name": "alice"})),
                )),
                MysqlBinlogMessage::UpdateRows(row_change(
                    "users",
                    Some(json!({"id": 1, "name": "alice"})),
                    Some(json!({"id": 1, "name": "bob"})),
                )),
                MysqlBinlogMessage::DeleteRows(row_change(
                    "users",
                    Some(json!({"id": 1, "name": "bob"})),
                    None,
                )),
                MysqlBinlogMessage::Xid {
                    tx_id: 77,
                    timestamp_ms: 1234,
                    binlog_file: "mysql-bin.000002".into(),
                    binlog_pos: 900,
                    gtid: Some("uuid:1-10".into()),
                },
            ]]),
        );

        let events = handle.next_events(50).await.unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].op, crate::core::Operation::Insert);
        assert_eq!(events[1].op, crate::core::Operation::Update);
        assert_eq!(events[2].op, crate::core::Operation::Delete);
        // Every event carries where the transaction starts: a value known before the XID.
        assert!(
            events
                .iter()
                .all(|event| event.source.offset == "mysql-bin.000001:4"),
            "{:?}",
            events.iter().map(|e| &e.source.offset).collect::<Vec<_>>()
        );
        assert_eq!(events[0].source.timestamp, 1234);

        let tx0 = events[0].transaction.as_ref().expect("tx metadata");
        let tx2 = events[2].transaction.as_ref().expect("tx metadata");
        assert_eq!(tx0.tx_id, 77);
        assert_eq!(tx0.total_events, Some(3));
        assert_eq!(tx0.event_index, 0);
        assert_eq!(tx2.event_index, 2);

        assert_eq!(handle.stream.binlog_file, "mysql-bin.000002");
        assert_eq!(handle.stream.binlog_pos, 900);
        assert_eq!(handle.stream.gtid, "uuid:1-10");
    }

    #[tokio::test]
    async fn stream_metadata_messages_update_position_without_events() {
        let mut handle = make_stream_handle(
            "mysql-bin.000001",
            4,
            "",
            MockBinlogProvider::new(vec![vec![
                MysqlBinlogMessage::Rotate {
                    binlog_file: "mysql-bin.000010".into(),
                    binlog_pos: 120,
                },
                MysqlBinlogMessage::Gtid {
                    gtid: "uuid:100-120".into(),
                },
                MysqlBinlogMessage::Heartbeat,
            ]]),
        );

        let events = handle.next_events(20).await.unwrap();
        assert!(events.is_empty());
        assert_eq!(handle.stream.binlog_file, "mysql-bin.000010");
        assert_eq!(handle.stream.binlog_pos, 120);
        assert_eq!(handle.stream.gtid, "uuid:100-120");
    }

    #[tokio::test]
    async fn stream_emits_schema_change_for_ddl_query_message() {
        let mut captured =
            extract_captured_ddl(DdlDialect::Mysql, "CREATE TABLE products (id INT)")
                .expect("expected mysql DDL extraction");
        captured.ts = 2500;

        let mut handle = make_stream_handle(
            "mysql-bin.000001",
            4,
            "",
            MockBinlogProvider::new(vec![vec![MysqlBinlogMessage::Ddl {
                captured,
                timestamp_ms: 2500,
                binlog_file: "mysql-bin.000010".into(),
                binlog_pos: 321,
            }]]),
        );

        let events = handle.next_events(20).await.unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].op, crate::core::Operation::SchemaChange);
        assert_eq!(events[0].source.offset, "mysql-bin.000010:321");
        assert_eq!(events[0].source.timestamp, 2500);
        assert_eq!(events[0].schema.as_deref(), Some("default"));
        assert_eq!(events[0].table, "products__ddl_events");
    }

    #[tokio::test]
    async fn a_ddl_statement_on_an_excluded_table_is_not_emitted_but_still_advances_the_position() {
        // Two separable obligations. The statement carries the table's full column list,
        // so an excluded table must not produce an event — the same include/exclude lists
        // apply as to every row event. The binlog position
        // moved regardless, so it must still be recorded, or the checkpoint would replay
        // the DDL forever.
        let mut captured = extract_captured_ddl(
            DdlDialect::Mysql,
            "CREATE TABLE app.secrets (id INT, ssn VARCHAR(11))",
        )
        .expect("expected mysql DDL extraction");
        captured.ts = 2500;

        let mut handle = MysqlStreamHandle::new(
            "mysql".into(),
            MysqlStream {
                binlog_file: "mysql-bin.000001".into(),
                binlog_pos: 4,
                gtid: String::new(),
                stream_state: StreamState::Streaming,
            },
            Box::new(MockBinlogProvider::new(vec![vec![
                MysqlBinlogMessage::Ddl {
                    captured,
                    timestamp_ms: 2500,
                    binlog_file: "mysql-bin.000010".into(),
                    binlog_pos: 321,
                },
            ]])),
            super::MAX_EVENTS_PER_POLL,
            super::STREAM_POLL_INTERVAL_MS,
            Vec::new(),
            vec!["app.secrets".into()],
            crate::source::schema_catalog::CatalogSchemas::new(),
            std::collections::HashMap::new(),
        );

        let events = handle.next_events(20).await.unwrap();
        assert!(
            events.is_empty(),
            "an excluded table's DDL must not reach a sink, got {:?}",
            events.iter().map(|e| e.table.clone()).collect::<Vec<_>>()
        );
        assert_eq!(handle.stream.binlog_file, "mysql-bin.000010");
        assert_eq!(handle.stream.binlog_pos, 321);
    }

    #[tokio::test]
    async fn stream_save_position_persists_mysql_offset() {
        let mut handle = make_stream_handle(
            "mysql-bin.000001",
            4,
            "",
            MockBinlogProvider::new(vec![vec![
                MysqlBinlogMessage::Begin {
                    tx_id: 88,
                    timestamp_ms: 10,
                },
                MysqlBinlogMessage::WriteRows(row_change("users", None, Some(json!({"id": 5})))),
                MysqlBinlogMessage::Xid {
                    tx_id: 88,
                    timestamp_ms: 20,
                    binlog_file: "mysql-bin.000003".into(),
                    binlog_pos: 12345,
                    gtid: Some("uuid:20-21".into()),
                },
            ]]),
        );

        let events = handle.next_events(50).await.unwrap();
        assert_eq!(events.len(), 1);

        let mut checkpoint = InMemoryCheckpoint::default();
        handle.save_position(&mut checkpoint).await.unwrap();

        let offset = checkpoint.load().await.unwrap().expect("offset saved");
        let restored = MysqlOffset::from_bytes(&offset.encode().unwrap()).unwrap();
        assert_eq!(restored.binlog_file, "mysql-bin.000003");
        assert_eq!(restored.binlog_pos, 12345);
        assert_eq!(restored.gtid, "uuid:20-21");
    }

    /// The decoder's XID names its transaction's own GTID, not the executed set. The
    /// checkpoint keeps the set, a resume inside the transaction starts before its GTID, and
    /// each event carries the GTID the incremental snapshot's bracket tests.
    #[tokio::test]
    async fn a_commit_keeps_the_executed_set_and_events_carry_their_gtid() {
        let mut handle = make_stream_handle(
            "mysql-bin.000001",
            4,
            "uuid:1-7",
            MockBinlogProvider::new(vec![vec![
                MysqlBinlogMessage::Gtid {
                    gtid: "uuid:8".into(),
                },
                MysqlBinlogMessage::Begin {
                    tx_id: 9,
                    timestamp_ms: 1,
                },
                MysqlBinlogMessage::WriteRows(row_change("users", None, Some(json!({"id": 1})))),
                MysqlBinlogMessage::WriteRows(row_change("users", None, Some(json!({"id": 2})))),
                MysqlBinlogMessage::Xid {
                    tx_id: 9,
                    timestamp_ms: 2,
                    binlog_file: "mysql-bin.000001".into(),
                    binlog_pos: 500,
                    gtid: Some("uuid:8".into()),
                },
            ]]),
        );

        let events = handle.next_events(50).await.unwrap();
        assert_eq!(events.len(), 2);
        assert!(
            events
                .iter()
                .all(|event| event.source.offset == "mysql-bin.000001:4#gtid=uuid:8"),
            "{:?}",
            events.iter().map(|e| &e.source.offset).collect::<Vec<_>>()
        );
        assert_eq!(
            handle.resume_offset_for(&events[0]).as_deref(),
            Some("mysql-bin.000001:4#gtid=uuid:1-7")
        );
        assert_eq!(
            handle.resume_offset_for(&events[1]).as_deref(),
            Some("mysql-bin.000001:500#gtid=uuid:1-8")
        );

        let mut checkpoint = InMemoryCheckpoint::default();
        handle.save_position(&mut checkpoint).await.unwrap();
        let offset = checkpoint.load().await.unwrap().expect("offset saved");
        let restored = MysqlOffset::from_bytes(&offset.encode().unwrap()).unwrap();
        assert_eq!(restored.gtid, "uuid:1-8");
    }

    #[test]
    fn decode_stream_resume_position_uses_mysql_checkpoint_offset() {
        let offset = MysqlOffset {
            gtid: "uuid:3-5".into(),
            binlog_file: "mysql-bin.000010".into(),
            binlog_pos: 777,
            source_flavor: "mysql".into(),
            incremental_snapshot: None,
            transaction: None,
        };
        let restored = super::parser::decode_stream_resume_position("mysql", &offset).unwrap();
        assert_eq!(restored.binlog_file, "mysql-bin.000010");
        assert_eq!(restored.binlog_pos, 777);
        assert_eq!(restored.gtid, "uuid:3-5");
    }

    #[test]
    fn decode_stream_resume_position_rejects_source_type_mismatch() {
        let offset = crate::checkpoint::GenericOffset::new("postgres", vec![1, 2, 3]);
        let result = super::parser::decode_stream_resume_position("mysql", &offset);
        assert!(matches!(
            result,
            Err(crate::core::Error::CheckpointError(_))
        ));
    }

    #[tokio::test]
    async fn stream_timeout_returns_empty() {
        let mut handle =
            make_stream_handle("mysql-bin.000001", 4, "", MockBinlogProvider::new(vec![]));
        let events = handle.next_events(5).await.unwrap();
        assert!(events.is_empty());
    }

    #[test]
    fn split_table_reference_accepts_valid_inputs() {
        let (schema, table) = super::parser::split_table_reference("users").unwrap();
        assert_eq!(schema, None);
        assert_eq!(table, "users");

        let (schema, table) = super::parser::split_table_reference("app.users").unwrap();
        assert_eq!(schema.as_deref(), Some("app"));
        assert_eq!(table, "users");
    }

    #[test]
    fn split_table_reference_rejects_invalid_inputs() {
        assert!(super::parser::split_table_reference("app.users.extra").is_err());
        assert!(super::parser::split_table_reference(" app.users ").is_ok());
        assert!(super::parser::split_table_reference("app.-users").is_err());
        assert!(super::parser::split_table_reference("users;DROP TABLE audit").is_err());
        assert!(super::parser::split_table_reference("app.users --comment").is_err());
        let (schema, table) = super::parser::split_table_reference("`users.with.dot`").unwrap();
        assert_eq!(schema, None);
        assert_eq!(table, "users.with.dot");

        let (schema, table) =
            super::parser::split_table_reference("`analytics-team`.`users`").unwrap();
        assert_eq!(schema.as_deref(), Some("analytics-team"));
        assert_eq!(table, "users");

        assert!(super::parser::split_table_reference(".users").is_err());
        assert!(super::parser::split_table_reference("users.").is_err());
        assert!(super::parser::split_table_reference("").is_err());
        assert!(super::parser::split_table_reference("`unterminated").is_err());
    }

    #[test]
    fn mysql_qualified_table_name_quotes_identifiers() {
        let unqualified = super::parser::mysql_qualified_table_name(None, "users");
        assert_eq!(unqualified, "`users`");

        let qualified = super::parser::mysql_qualified_table_name(Some("app"), "users");
        assert_eq!(qualified, "`app`.`users`");
    }

    fn test_snapshot_handle(rows: Vec<serde_json::Value>) -> MysqlSnapshotHandle {
        let table = TableSnapshot {
            table: "users".into(),
            total_rows: rows.len() as u64,
            rows_processed: 0,
            cursor_position: None,
            is_complete: rows.is_empty(),
        };
        let snapshot = MysqlSnapshot {
            tables: vec![table.clone()],
            snapshot_id: "mysql-snapshot-test".into(),
            snapshot_start_ts: 1,
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 4,
            gtid: "".into(),
        };

        MysqlSnapshotHandle::new(
            "mysql".into(),
            snapshot,
            vec![TableSnapshotState {
                snapshot: table,
                primary_key_columns: vec!["id".into()],
                rows,
                next_row: 0,
                live_query: false,
                schema_name: "testdb".into(),
                bare_table: "users".into(),
                catalog_columns: Vec::new(),
                shape: None,
            }],
            None,
            false,
        )
    }

    #[tokio::test]
    async fn snapshot_chunking_and_last_chunk_marker() {
        let mut handle = test_snapshot_handle(vec![
            json!({"id": 1, "name": "alice"}),
            json!({"id": 2, "name": "bob"}),
            json!({"id": 3, "name": "carol"}),
        ]);

        let chunk1 = handle.next_chunk(2).await.unwrap();
        assert_eq!(chunk1.len(), 2);
        assert_eq!(chunk1[0].op, crate::core::Operation::Read);
        assert_eq!(
            chunk1[0]
                .snapshot
                .as_ref()
                .expect("snapshot metadata")
                .chunk_index,
            0
        );
        assert!(
            !chunk1[1]
                .snapshot
                .as_ref()
                .expect("snapshot metadata")
                .is_last_chunk
        );

        let chunk2 = handle.next_chunk(2).await.unwrap();
        assert_eq!(chunk2.len(), 1);
        assert!(
            chunk2[0]
                .snapshot
                .as_ref()
                .expect("snapshot metadata")
                .is_last_chunk
        );
        assert_eq!(
            chunk2[0]
                .snapshot
                .as_ref()
                .expect("snapshot metadata")
                .chunk_index,
            1
        );

        let chunk3 = handle.next_chunk(2).await.unwrap();
        assert!(chunk3.is_empty());

        let seen_ids = chunk1
            .iter()
            .chain(chunk2.iter())
            .map(|event| event.after.as_ref().expect("after payload")["id"].clone())
            .collect::<Vec<_>>();
        assert_eq!(seen_ids, vec![json!(1), json!(2), json!(3)]);
    }

    #[tokio::test]
    async fn snapshot_checkpoint_resume_roundtrip() {
        let mut handle = test_snapshot_handle(vec![
            json!({"id": 10, "name": "nora"}),
            json!({"id": 11, "name": "otto"}),
            json!({"id": 12, "name": "pia"}),
        ]);

        let first = handle.next_chunk(1).await.unwrap();
        assert_eq!(first.len(), 1);

        let mut checkpoint = InMemoryCheckpoint::default();
        handle.checkpoint(&mut checkpoint, 9).await.unwrap();

        let saved = checkpoint.load().await.unwrap().expect("saved offset");
        assert_eq!(saved.source_type(), "mysql_snapshot");
        let payload = saved.encode().unwrap();

        let mut resumed = test_snapshot_handle(vec![
            json!({"id": 10, "name": "nora"}),
            json!({"id": 11, "name": "otto"}),
            json!({"id": 12, "name": "pia"}),
        ])
        .resume_from_checkpoint_payload(&payload)
        .unwrap();

        let next = resumed.next_chunk(10).await.unwrap();
        assert_eq!(next.len(), 2);
        assert_eq!(next[0].after.as_ref().unwrap()["id"], json!(11));
        assert_eq!(next[1].after.as_ref().unwrap()["id"], json!(12));
    }

    #[tokio::test]
    async fn snapshot_finish_returns_end_timestamp() {
        let mut handle = test_snapshot_handle(vec![json!({"id": 1, "name": "alice"})]);
        let _ = handle.next_chunk(10).await.unwrap();
        let end = handle.finish().await.unwrap();
        assert!(end.snapshot_end_ts > 0);
    }

    #[tokio::test]
    async fn snapshot_empty_tables_return_no_events() {
        let mut handle = test_snapshot_handle(Vec::new());
        let chunk = handle.next_chunk(10).await.unwrap();
        assert!(chunk.is_empty());
        let end = handle.finish().await.unwrap();
        assert!(end.snapshot_end_ts > 0);
    }

    #[tokio::test]
    async fn snapshot_start_rejects_empty_table_list() {
        let mut connection = MysqlConnection::new(MysqlSourceConfig {
            host: "localhost".into(),
            port: 3306,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            server_id: 10,
            gtid_mode_enabled: false,
            binlog_format_check: true,
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        });

        let result = connection.start_snapshot(&[]).await;
        assert!(matches!(result, Err(crate::core::Error::ConfigError(_))));
    }

    // ── Handoff unit tests ───────────────────────────────────────────────────

    fn make_connection_with_watermarks(
        snapshot_wm: MysqlOffset,
        stream_wm: MysqlOffset,
    ) -> MysqlConnection {
        MysqlConnection {
            config: MysqlSourceConfig {
                host: "localhost".into(),
                port: 3306,
                user: "cdc".into(),
                password: "secret".into(),
                database: "app".into(),
                server_id: 1,
                gtid_mode_enabled: false,
                binlog_format_check: true,
                transport: TransportConfig::tls(),
                conn_timeout_secs: 30,
                stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
                max_events_per_poll: MAX_EVENTS_PER_POLL,
                ..Default::default()
            },
            logger: StructuredLogger::new("mysql"),
            state: Arc::new(Mutex::new(ConnectionState::default())),
            snapshot_watermark: Some(snapshot_wm),
            stream_start: Some(stream_wm),
            stream_poll_interval_ms: super::STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: super::MAX_EVENTS_PER_POLL,
        }
    }

    struct AlreadyDoneSnapshotHandle;

    #[async_trait]
    impl SnapshotHandle for AlreadyDoneSnapshotHandle {
        async fn next_chunk(&mut self, _: usize) -> crate::core::Result<Vec<Event>> {
            Ok(Vec::new())
        }
        async fn checkpoint(
            &self,
            _: &mut dyn crate::checkpoint::Checkpoint,
            _: u64,
        ) -> crate::core::Result<()> {
            Ok(())
        }
        async fn finish(&mut self) -> crate::core::Result<crate::source::SnapshotEnd> {
            Ok(crate::source::SnapshotEnd {
                snapshot_end_ts: 1_700_000_000_000,
            })
        }
    }

    struct NoOpStreamHandle;

    #[async_trait]
    impl StreamHandle for NoOpStreamHandle {
        async fn next_events(&mut self, _: u64) -> crate::core::Result<Vec<Event>> {
            Ok(Vec::new())
        }
        async fn save_position(
            &self,
            _: &mut dyn crate::checkpoint::Checkpoint,
        ) -> crate::core::Result<()> {
            Ok(())
        }
        async fn confirm_lsn(&mut self, _: u64) -> crate::core::Result<()> {
            Ok(())
        }
    }

    struct HandoffStreamHandle {
        batches: VecDeque<Vec<Event>>,
        requeued: Vec<Event>,
    }

    impl HandoffStreamHandle {
        fn new(batches: Vec<Vec<Event>>) -> Self {
            Self {
                batches: batches.into_iter().collect(),
                requeued: Vec::new(),
            }
        }
    }

    #[async_trait]
    impl StreamHandle for HandoffStreamHandle {
        async fn next_events(&mut self, _: u64) -> crate::core::Result<Vec<Event>> {
            Ok(self.batches.pop_front().unwrap_or_default())
        }

        async fn save_position(
            &self,
            _: &mut dyn crate::checkpoint::Checkpoint,
        ) -> crate::core::Result<()> {
            Ok(())
        }

        async fn requeue_events(&mut self, events: Vec<Event>) -> crate::core::Result<()> {
            self.requeued.extend(events);
            Ok(())
        }

        async fn confirm_lsn(&mut self, _: u64) -> crate::core::Result<()> {
            Ok(())
        }
    }

    fn handoff_event(offset: &str, id: i64) -> Event {
        Event {
            before: BeforeImage::Unavailable,
            after: Some(json!({"id": id, "v": format!("value-{id}")})),
            op: crate::core::Operation::Update,
            source: crate::core::SourceMetadata {
                source_name: "mysql".into(),
                offset: offset.into(),
                timestamp: 1,
            },
            ts: 1,
            schema: Some("app".into()),
            table: "users".into(),
            primary_key: Some(vec!["id".into()]),
            snapshot: None,
            transaction: Some(crate::core::TransactionMetadata {
                tx_id: 1,
                total_events: Some(1),
                event_index: 0,
            }),
            envelope_version: crate::core::EVENT_ENVELOPE_VERSION,
            shape: None,
            unavailable_columns: Vec::new(),
        }
    }

    #[tokio::test]
    async fn handoff_succeeds_when_stream_starts_at_snapshot_watermark() {
        let wm = MysqlOffset {
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 1024,
            source_flavor: "mysql".into(),
            gtid: String::new(),
            incremental_snapshot: None,
            transaction: None,
        };
        let mut conn = make_connection_with_watermarks(wm.clone(), wm.clone());
        let result = conn
            .perform_handoff(&mut AlreadyDoneSnapshotHandle, &mut NoOpStreamHandle)
            .await
            .unwrap();
        assert_eq!(result.snapshot_end_ts, Some(1_700_000_000_000));
        assert!(result.stream_start_ts.is_some());
        assert_eq!(result.overlap_events_dropped, Some(0));
    }

    #[tokio::test]
    async fn handoff_succeeds_when_stream_starts_before_snapshot_watermark() {
        let snapshot_wm = MysqlOffset {
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 2048,
            source_flavor: "mysql".into(),
            gtid: String::new(),
            incremental_snapshot: None,
            transaction: None,
        };
        let stream_wm = MysqlOffset {
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 512,
            source_flavor: "mysql".into(),
            gtid: String::new(),
            incremental_snapshot: None,
            transaction: None,
        };
        let mut conn = make_connection_with_watermarks(snapshot_wm, stream_wm);
        let result = conn
            .perform_handoff(&mut AlreadyDoneSnapshotHandle, &mut NoOpStreamHandle)
            .await
            .unwrap();
        // No overlap events were prefetched from stream in this test setup.
        assert_eq!(result.overlap_events_dropped, Some(0));
    }

    #[tokio::test]
    async fn handoff_fails_when_stream_starts_after_snapshot_watermark() {
        let snapshot_wm = MysqlOffset {
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 512,
            source_flavor: "mysql".into(),
            gtid: String::new(),
            incremental_snapshot: None,
            transaction: None,
        };
        let stream_wm = MysqlOffset {
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 1024,
            source_flavor: "mysql".into(),
            gtid: String::new(),
            incremental_snapshot: None,
            transaction: None,
        };
        let mut conn = make_connection_with_watermarks(snapshot_wm, stream_wm);
        let err = conn
            .perform_handoff(&mut AlreadyDoneSnapshotHandle, &mut NoOpStreamHandle)
            .await
            .unwrap_err();
        assert!(matches!(err, crate::core::Error::SourceError(_)));
    }

    #[tokio::test]
    async fn handoff_fails_when_stream_starts_in_later_binlog_file() {
        // Even if pos is small, a later file means gap.
        let snapshot_wm = MysqlOffset {
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 9999,
            source_flavor: "mysql".into(),
            gtid: String::new(),
            incremental_snapshot: None,
            transaction: None,
        };
        let stream_wm = MysqlOffset {
            binlog_file: "mysql-bin.000002".into(),
            binlog_pos: 4,
            source_flavor: "mysql".into(),
            gtid: String::new(),
            incremental_snapshot: None,
            transaction: None,
        };
        let mut conn = make_connection_with_watermarks(snapshot_wm, stream_wm);
        let err = conn
            .perform_handoff(&mut AlreadyDoneSnapshotHandle, &mut NoOpStreamHandle)
            .await
            .unwrap_err();
        assert!(matches!(err, crate::core::Error::SourceError(_)));
    }

    #[tokio::test]
    async fn handoff_fails_when_snapshot_watermark_not_set() {
        let mut conn = MysqlConnection::new(MysqlSourceConfig {
            host: "localhost".into(),
            port: 3306,
            user: "cdc".into(),
            password: "secret".into(),
            database: "app".into(),
            server_id: 1,
            gtid_mode_enabled: false,
            binlog_format_check: true,
            transport: TransportConfig::tls(),
            conn_timeout_secs: 30,
            stream_poll_interval_ms: STREAM_POLL_INTERVAL_MS,
            max_events_per_poll: MAX_EVENTS_PER_POLL,
            ..Default::default()
        });
        // Only set stream_start, not snapshot_watermark
        conn.stream_start = Some(MysqlOffset {
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 4,
            source_flavor: "mysql".into(),
            gtid: String::new(),
            incremental_snapshot: None,
            transaction: None,
        });
        let err = conn
            .perform_handoff(&mut AlreadyDoneSnapshotHandle, &mut NoOpStreamHandle)
            .await
            .unwrap_err();
        assert!(matches!(err, crate::core::Error::StateError(_)));
    }

    #[tokio::test]
    async fn handoff_succeeds_when_stream_starts_in_earlier_binlog_file() {
        let snapshot_wm = MysqlOffset {
            binlog_file: "mysql-bin.000002".into(),
            binlog_pos: 100,
            source_flavor: "mysql".into(),
            gtid: String::new(),
            incremental_snapshot: None,
            transaction: None,
        };
        let stream_wm = MysqlOffset {
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 9999,
            source_flavor: "mysql".into(),
            gtid: String::new(),
            incremental_snapshot: None,
            transaction: None,
        };
        let mut conn = make_connection_with_watermarks(snapshot_wm, stream_wm);
        let result = conn
            .perform_handoff(&mut AlreadyDoneSnapshotHandle, &mut NoOpStreamHandle)
            .await
            .unwrap();
        // Different files: no byte-overlap count.
        assert_eq!(result.overlap_events_dropped, Some(0));
    }

    #[tokio::test]
    async fn handoff_overlap_is_deduplicated_by_primary_key_and_requeued() {
        let snapshot_wm = MysqlOffset {
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 100,
            source_flavor: "mysql".into(),
            gtid: String::new(),
            incremental_snapshot: None,
            transaction: None,
        };
        let stream_wm = MysqlOffset {
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 10,
            source_flavor: "mysql".into(),
            gtid: String::new(),
            incremental_snapshot: None,
            transaction: None,
        };
        let mut conn = make_connection_with_watermarks(snapshot_wm, stream_wm);

        let mut stream = HandoffStreamHandle::new(vec![vec![
            handoff_event("mysql-bin.000001:90", 1),
            handoff_event("mysql-bin.000001:95", 1),
            handoff_event("mysql-bin.000001:99", 2),
            handoff_event("mysql-bin.000001:120", 3),
        ]]);

        let result = conn
            .perform_handoff(&mut AlreadyDoneSnapshotHandle, &mut stream)
            .await
            .unwrap();

        // id=1 appears twice in the overlap window and must be compacted.
        assert_eq!(result.overlap_events_dropped, Some(1));
        assert_eq!(stream.requeued.len(), 3);
        assert_eq!(
            stream.requeued[0].after.as_ref().unwrap()["id"],
            serde_json::json!(1)
        );
        assert_eq!(
            stream.requeued[1].after.as_ref().unwrap()["id"],
            serde_json::json!(2)
        );
        assert_eq!(
            stream.requeued[2].after.as_ref().unwrap()["id"],
            serde_json::json!(3)
        );
    }

    #[test]
    fn dedup_overlap_events_by_pk_keeps_last_writer_wins() {
        let events = vec![
            handoff_event("mysql-bin.000001:10", 10),
            handoff_event("mysql-bin.000001:11", 10),
            handoff_event("mysql-bin.000001:12", 11),
        ];

        let (deduped, duplicates) = super::query::dedup_overlap_events_by_pk(events);
        assert_eq!(duplicates, 1);
        assert_eq!(deduped.len(), 2);
        assert_eq!(deduped[0].after.as_ref().unwrap()["id"], json!(10));
        assert_eq!(deduped[1].after.as_ref().unwrap()["id"], json!(11));
    }

    /// A GTID checkpoint must accumulate a **set**, never collapse to one GTID.
    ///
    /// Overwriting the executed set read at startup with each GtidEvent's single GTID
    /// would checkpoint `uuid:501` for a connector that began at `uuid:1-500` — resuming
    /// from which tells the server the replica executed only transaction 501, replaying
    /// 1–500 as a silent mass duplication.
    #[test]
    fn gtid_merge_accumulates_a_set_instead_of_overwriting() {
        use super::query::merge_gtid_into_set;
        const UUID: &str = "3e11fa47-71ca-11e1-9e33-c80aa9429562";

        // The catastrophic case: an existing range plus the next transaction. The
        // range must EXTEND to 1-501. Overwriting to a bare `501` is what caused the
        // replay of 1-500.
        let merged = merge_gtid_into_set(&format!("{UUID}:1-500"), &format!("{UUID}:501"));
        assert_eq!(
            merged,
            format!("{UUID}:1-501"),
            "an adjacent transaction must extend the existing range, never replace it"
        );
        assert_ne!(
            merged,
            format!("{UUID}:501"),
            "collapsing the set to a single GTID replays every earlier transaction"
        );

        // Consecutive transactions coalesce rather than accumulating one entry each —
        // otherwise the set grows without bound over a long-running stream.
        let mut set = format!("{UUID}:1");
        for gno in 2..=50 {
            set = merge_gtid_into_set(&set, &format!("{UUID}:{gno}"));
        }
        assert_eq!(set, format!("{UUID}:1-50"), "got {set}");

        // A gap must be preserved, not silently bridged — bridging would claim
        // transactions we never saw, so the server would skip them.
        let gapped = merge_gtid_into_set(&format!("{UUID}:1-5"), &format!("{UUID}:9"));
        assert_eq!(gapped, format!("{UUID}:1-5:9"), "got {gapped}");

        // A single transaction renders as `m`, never `m-m`: MySQL's grammar requires
        // n > m strictly in the range form and rejects `9-9`.
        assert_eq!(
            merge_gtid_into_set("", &format!("{UUID}:9")),
            format!("{UUID}:9")
        );

        // Multiple source UUIDs (multi-primary) are preserved independently.
        const UUID2: &str = "11111111-2222-3333-4444-555555555555";
        let multi = merge_gtid_into_set(&format!("{UUID}:1-5,{UUID2}:1-2"), &format!("{UUID2}:3"));
        assert!(multi.contains(&format!("{UUID}:1-5")), "got {multi}");
        assert!(multi.contains(&format!("{UUID2}:1-3")), "got {multi}");

        // Re-seeing an already-covered transaction is a no-op, not a duplicate entry.
        let idempotent = merge_gtid_into_set(&format!("{UUID}:1-10"), &format!("{UUID}:5"));
        assert_eq!(idempotent, format!("{UUID}:1-10"));
    }

    /// The parser that feeds `COM_BINLOG_DUMP_GTID` must accept what we checkpoint.
    ///
    /// Per-UUID parsing is delegated to `mysql_common`'s `Sid: FromStr`, which also owns
    /// the binary encoding — so the text we write and the packet we send cannot drift
    /// apart. This test guards the set-level splitting we do ourselves.
    #[test]
    fn gtid_set_parses_into_sids_for_the_dump_request() {
        const UUID: &str = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        const UUID2: &str = "11111111-2222-3333-4444-555555555555";

        assert!(
            super::parse_gtid_set("").unwrap().is_empty(),
            "an empty set means 'no GTID position known'"
        );
        assert!(super::parse_gtid_set("   ").unwrap().is_empty());

        assert_eq!(
            super::parse_gtid_set(&format!("{UUID}:1-500"))
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            super::parse_gtid_set(&format!("{UUID}:1-5:9,{UUID2}:1-2"))
                .unwrap()
                .len(),
            2,
            "each comma-separated uuid_set becomes one Sid"
        );

        // Round-trip: whatever `merge_gtid_into_set` produces must parse back.
        let merged =
            super::query::merge_gtid_into_set(&format!("{UUID}:1-5"), &format!("{UUID}:9"));
        assert!(
            super::parse_gtid_set(&merged).is_ok(),
            "checkpointed set must be parseable for resume: {merged}"
        );

        assert!(
            super::parse_gtid_set("not-a-uuid:1").is_err(),
            "a malformed set must fail loud rather than silently positioning nowhere"
        );
    }

    #[test]
    fn format_gtid_renders_standard_sid_gno_notation() {
        let sid = [
            0x3e, 0x11, 0xfa, 0x47, 0x71, 0xca, 0x11, 0xe1, 0x9e, 0x33, 0xc8, 0x0a, 0xa9, 0x42,
            0x95, 0x62,
        ];
        let gtid = super::format_gtid(sid, 23);
        assert_eq!(gtid, "3e11fa47-71ca-11e1-9e33-c80aa9429562:23");
    }

    #[test]
    fn mysql_value_to_json_encodes_binary_bytes_as_hex() {
        let value = super::mysql_value_to_json(&super::MysqlValue::Bytes(vec![0xff, 0x00, 0x1a]));
        assert_eq!(value, json!("ff001a"));
    }

    // ── Large transaction test ───────────────────────────────────────────────

    #[tokio::test]
    async fn stream_large_transaction_handles_1k_plus_events() {
        // Build a transaction that spans two provider batches (600 + 600 events).
        // The Xid commits only in the second batch, so partial_tx_events must accumulate
        // across poll boundaries without losing or duplicating events.
        const TX_EVENTS: usize = 1_200;
        const BATCH: usize = 600;

        let mut first_batch: Vec<MysqlBinlogMessage> = vec![MysqlBinlogMessage::Begin {
            tx_id: 42,
            timestamp_ms: 1,
        }];
        for i in 0..BATCH {
            first_batch.push(MysqlBinlogMessage::WriteRows(row_change(
                "orders",
                None,
                Some(json!({"id": i, "v": "a"})),
            )));
        }

        let mut second_batch: Vec<MysqlBinlogMessage> = Vec::new();
        for i in BATCH..TX_EVENTS {
            second_batch.push(MysqlBinlogMessage::WriteRows(row_change(
                "orders",
                None,
                Some(json!({"id": i, "v": "b"})),
            )));
        }
        second_batch.push(MysqlBinlogMessage::Xid {
            tx_id: 42,
            timestamp_ms: 2,
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 9999,
            gtid: None,
        });
        // Third batch is empty — triggers timeout path.
        let provider = MockBinlogProvider::new(vec![first_batch, second_batch, vec![]]);

        let mut handle = make_stream_handle("mysql-bin.000001", 4, "", provider);

        // First poll collects the first batch but no Xid yet → empty committed events.
        // timeout_ms=0 keeps the call to a single provider poll, making batching deterministic.
        let events1 = handle.next_events(0).await.unwrap();
        assert!(
            events1.is_empty(),
            "no Xid in first batch so nothing committed yet"
        );

        // Second poll processes the rest + Xid → all TX_EVENTS committed together.
        let events2 = handle.next_events(0).await.unwrap();
        assert_eq!(
            events2.len(),
            TX_EVENTS,
            "all {TX_EVENTS} events committed on Xid"
        );

        // All events in same transaction.
        for event in &events2 {
            let tx = event.transaction.as_ref().expect("transaction metadata");
            assert_eq!(tx.tx_id, 42);
        }
        assert_eq!(handle.events_polled, TX_EVENTS as u64);
    }

    // ─── MariaDB-specific binlog events ──────────────────────────────────────

    /// Build a MariaDB `GTID_EVENT` body: seq (u64 LE), domain (u32 LE), flags (u8).
    fn mariadb_gtid_body(sequence: u64, domain_id: u32, flags: u8) -> Vec<u8> {
        let mut body = Vec::with_capacity(13);
        body.extend_from_slice(&sequence.to_le_bytes());
        body.extend_from_slice(&domain_id.to_le_bytes());
        body.push(flags);
        body
    }

    #[test]
    fn mariadb_gtid_event_decodes_to_domain_server_sequence() {
        // `mysql_common`'s EventType enum stops below MariaDB's 160-164 range, so
        // `read_data()` returns Ok(None); dropping these events would leave the MariaDB
        // checkpoint with no GTID at all, i.e. a binlog file and
        // position, which is server-local and resumes somewhere unrelated after a
        // failover.
        let body = mariadb_gtid_body(100, 0, 0);
        assert_eq!(
            parse_mariadb_gtid_event(1, &body).as_deref(),
            Some("0-1-100"),
            "MariaDB GTIDs are written domain-server-sequence"
        );
    }

    #[test]
    fn mariadb_gtid_event_uses_the_header_server_id_and_a_non_zero_domain() {
        let body = mariadb_gtid_body(4_294_967_296, 7, 0);
        assert_eq!(
            parse_mariadb_gtid_event(42, &body).as_deref(),
            Some("7-42-4294967296"),
            "the sequence number is a u64 and must not be truncated to u32"
        );
    }

    #[test]
    fn mariadb_gtid_event_body_shorter_than_the_fixed_prefix_is_rejected() {
        // Returning a partial GTID would be worse than none: it would be checkpointed
        // and resumed from.
        assert!(parse_mariadb_gtid_event(1, &[0u8; 12]).is_none());
        assert!(parse_mariadb_gtid_event(1, &[]).is_none());
    }

    #[test]
    fn mariadb_gtid_event_ignores_trailing_optional_fields() {
        // `flags & FL_GROUP_COMMIT_ID` appends a commit id; the fixed prefix is
        // unaffected and must still decode.
        let mut body = mariadb_gtid_body(5, 1, 0x02);
        body.extend_from_slice(&99u64.to_le_bytes());
        assert_eq!(parse_mariadb_gtid_event(3, &body).as_deref(), Some("1-3-5"));
    }

    // ─── Binlog batch-assembly deadline ──────────────────────────────────────

    use super::binlog_read_timeout;
    use std::time::Duration;

    #[test]
    fn an_empty_batch_always_waits_a_full_poll_interval() {
        // Returning nothing early because the caller's budget is thin helps no one, and
        // a zero timeout on an idle stream is a busy loop.
        assert_eq!(
            binlog_read_timeout(0, Duration::ZERO, 50),
            Some(Duration::from_millis(50))
        );
        assert_eq!(
            binlog_read_timeout(0, Duration::from_millis(5), 50),
            Some(Duration::from_millis(50))
        );
    }

    #[test]
    fn a_non_empty_batch_stops_once_the_caller_budget_is_spent() {
        // Bounded only by max_events_per_poll, under a continuous writer the first event
        // of a 1,000-event batch would wait for the other 999 — hundreds of milliseconds
        // the caller's max_poll_wait_ms is supposed to bound.
        assert_eq!(binlog_read_timeout(1, Duration::ZERO, 50), None);
        assert_eq!(binlog_read_timeout(999, Duration::ZERO, 50), None);
    }

    #[test]
    fn a_non_empty_batch_never_waits_past_the_deadline() {
        assert_eq!(
            binlog_read_timeout(1, Duration::from_millis(12), 50),
            Some(Duration::from_millis(12)),
            "the remaining budget is shorter than the poll interval and must win"
        );
        assert_eq!(
            binlog_read_timeout(1, Duration::from_millis(500), 50),
            Some(Duration::from_millis(50)),
            "with budget to spare, one poll interval is the read granularity"
        );
    }
}
