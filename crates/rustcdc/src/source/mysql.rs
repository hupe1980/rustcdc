//! MySQL source configuration, connection lifecycle, and validation helpers.

use std::{collections::VecDeque, sync::Arc, time::Duration};

use async_trait::async_trait;
use futures_util::StreamExt;
use mysql_async::{Pool as MySqlPool, prelude::Queryable};

use connections::MysqlConnections;
use mysql_async::{BinlogStream, BinlogStreamRequest, Conn as MySqlBinlogConn};
use mysql_common::{
    binlog::{
        consts::EventFlags,
        events::{EventData, RowsEventData},
    },
    value::Value as MysqlValue,
};
use tokio::sync::Mutex;

use crate::source::POLL_BYTES;
use crate::{
    checkpoint::{GenericOffset, MysqlOffset},
    core::{Error, Event, Offset, Result, SecretString, StructuredLogger, TransportConfig},
    ddl_capture::{
        DdlDialect, ParsedDdlStatement, parse_ddl_statements, parse_truncate_targets,
        parsing::{strip_comments, strip_prefix_ascii_ci},
    },
    source::{
        ConnectorCapabilities, DatabaseAuthMode, HandoffResult, IncrementalSnapshotConfig,
        SnapshotEnd, SnapshotHandle, SnapshotOffsetKey, Source, StreamHandle, table_is_allowed,
    },
};
use serde::{Deserialize, Serialize};

mod config;
mod validation;
pub use validation::{MysqlPrerequisites, MysqlTableSelection};
mod connections;
/// GTID sets, which the incremental snapshot brackets chunk reads with.
///
/// A binlog file-and-position advances at the binlog *flush* stage, before the engine commit
/// that makes rows visible; `Executed_Gtid_Set` is updated after it. See the module docs.
mod gtid;
mod handoff;
pub mod incremental_snapshot;
mod json_text;
mod mariadb_types;
mod parser;
mod query;
mod row_decoder;
mod row_shape;
mod snapshot_chunk;
mod snapshot_start;
mod state;
mod stream_messages;
mod stream_start;
mod transaction_id;

use self::{
    gtid::{GtidSet, format_gtid},
    parser::mysql_qualified_table_name,
    query::{KeyColumn, cursor_params, key_cursor, mysql_row_to_json},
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

/// How often an idle server is asked to send a heartbeat on the replication connection.
const HEARTBEAT_PERIOD: Duration = Duration::from_secs(10);
/// How long the replication connection may stay silent. Several heartbeats, because one event
/// of up to 1 GiB arrives as a whole and nothing is heard while it does.
const SILENCE_LIMIT: Duration = Duration::from_secs(60);
const DEFAULT_SNAPSHOT_CHUNK_SIZE: usize = 5_000;
const STREAM_POLL_INTERVAL_MS: u64 = 50;
const MAX_EVENTS_PER_POLL: usize = 1_000;

/// Identifies the server dialect for a MySQL-protocol connection.
///
/// Both MySQL and MariaDB use the same binlog wire protocol and `mysql_async`
/// driver. The flavor affects `source_type()` (and therefore checkpoint file
/// names), log labels, positioning and binary log status queries.
#[non_exhaustive]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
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
    /// Position by MySQL GTID set. Leave false for MariaDB.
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
    /// Whether the server is MySQL or MariaDB. It decides `source_type()` and with it the
    /// checkpoint's name.
    ///
    /// Not a serialised setting: the configuration's type already says it, and
    /// [`MariaDbSourceConfig`](crate::MariaDbSourceConfig) sets it.
    #[serde(skip)]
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
    pub binlog_pos: u64,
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
    offset_key: SnapshotOffsetKey,
    current_table: usize,
    next_chunk_index: u32,
    emitted_rows: u64,
    /// Resumed from a checkpoint, under a view newer than the row counts.
    resumed: bool,
}

#[async_trait]
trait MysqlBinlogProvider: Send + Sync {
    /// Read up to about `max_events` row changes, returning by `deadline` at the latest.
    ///
    /// `deadline` is not advisory, nor is `max_events` bound enough: under a writer that keeps
    /// producing, the first event of a full batch would wait for all the others.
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
    next_pos: u64,
    /// Where the event group being read starts: at the GTID event that precedes it.
    group_start: Option<u64>,
    /// The server that wrote the last event read.
    server_id: u32,
    /// Empty on MariaDB.
    server_uuid: String,
    tx: transaction_id::TransactionTracker,
    poll_interval_ms: u64,
    /// When the server last sent anything.
    last_heard: std::time::Instant,
    table_include_list: Vec<String>,
    table_exclude_list: Vec<String>,
    /// `lower_case_table_names` is on: the server keeps and logs table names in lower case,
    /// however a statement spells them.
    folds_table_names: bool,
}

/// Judge an event this connector has no decoder for.
///
/// The server marks an event that a replica may skip without diverging. Any other may carry
/// changes, so passing it by could lose them.
fn check_unknown_event(event_type: u8, flags: EventFlags, at: &str) -> Result<()> {
    if flags.contains(EventFlags::LOG_EVENT_IGNORABLE_F) {
        return Ok(());
    }
    Err(Error::Unrecoverable(format!(
        "the binlog holds an event of type {event_type} at {at}, which this connector does not \
         know and the server does not mark as ignorable, so skipping it could lose changes. Turn \
         off the server feature that writes it, then take a new snapshot and start from its \
         position"
    )))
}

/// Fold one binlog event's `log_pos` into the tracked resume coordinate.
///
/// `log_pos` is the *end* position of the event in the binlog file, and is what a restart resumes
/// from. It is **zero** for two classes of event, and both must leave the last real position in
/// place:
///
/// * **Events unpacked from a `Transaction_payload_event`** (`binlog_transaction_compression =
///   ON`). They were never written to the file individually. The resume coordinate for anything
///   inside a compressed transaction is the **end position of the payload event**, which the caller
///   still holds here, because that event is yielded before its contents.
/// * **Artificial events** the server synthesises at the head of a dump, notably the
///   `FORMAT_DESCRIPTION_EVENT`.
///
/// A checkpoint at `<file>:0` could not be resumed from: the server rejects a dump request below
/// position 4. `checkpoint`'s monotonicity check would not catch it, because the committed-event
/// count still advances.
///
/// The field has 32 bits, and a transaction can make a file longer than that: it is written whole,
/// whatever `max_binlog_size` says. From there on the field starts over, so the upper bits are
/// counted here. An event is at most 1 GiB, which tells a wrap from the smaller steps back a server
/// may report.
const fn advance_binlog_pos(current: u64, event_log_pos: u32) -> u64 {
    const GIB: u64 = 1 << 30;
    let reported = event_log_pos as u64;
    if reported == 0 {
        return current;
    }
    let (turns, low) = (current >> 32, current & 0xffff_ffff);
    let wrapped = low >= 3 * GIB && reported < GIB;
    ((turns + wrapped as u64) << 32) | reported
}

/// The file and position to ask a binlog dump for.
///
/// Neither with a GTID set. A server that is given a file starts at that file and uses the
/// set only to filter, so after a failover it either has no such file or skips the
/// transactions its own earlier files hold. Without one it looks up the file by the set.
fn dump_start(binlog_file: &str, position: u64, by_gtid: bool) -> Result<(&str, u64)> {
    if by_gtid {
        return Ok(("", 4));
    }
    if position > u64::from(u32::MAX) {
        return Err(Error::Unrecoverable(format!(
            "cannot resume at {binlog_file}:{position}: the replication protocol cannot name a \
             position beyond 4 GiB. A transaction larger than that ended just before the \
             checkpoint. Start from a fresh snapshot, and resume by GTID (gtid_mode_enabled) \
             where the server supports it"
        )));
    }
    Ok((binlog_file, position))
}

/// How long a batch that holds something waits for more: long enough for the next packet of a
/// backlog, too short to be noticed when there is none.
const BATCH_GAP: Duration = Duration::from_millis(1);
/// How long a batch goes on collecting while changes keep coming. Every one of them waits for it.
const BATCH_COLLECT_FOR: Duration = Duration::from_millis(10);

/// How long the binlog read loop may block for its next event, or `None` to return the batch.
///
/// `collecting` is how long ago the batch took its first event, and `remaining` the caller's
/// budget. An empty batch waits a full poll interval whatever the budget, so that an idle stream
/// is no busy loop.
fn binlog_read_timeout(
    collecting: Option<Duration>,
    remaining: Duration,
    poll_interval_ms: u64,
) -> Option<Duration> {
    let Some(collecting) = collecting else {
        return Some(Duration::from_millis(poll_interval_ms));
    };
    let left = remaining.min(BATCH_COLLECT_FOR.saturating_sub(collecting));
    (!left.is_zero()).then(|| left.min(BATCH_GAP))
}

/// Decode a MariaDB `GTID_EVENT` (type 162) body: `domain-server-sequence`, and whether the
/// event group is a transaction, which this event then opens in place of a `BEGIN`.
///
/// Body layout, per the MariaDB binlog documentation:
///
/// | Offset | Size | Field |
/// |---|---|---|
/// | 0 | 8 | sequence number (little-endian `u64`) |
/// | 8 | 4 | domain id (little-endian `u32`) |
/// | 12 | 1 | flags; bit 0 (`FL_STANDALONE`) marks a statement with no commit event |
///
/// Further optional fields follow depending on `flags` and are not needed here. The
/// server id comes from the common event header, not the body.
///
/// Returns `None` when the body is too short to hold the fixed prefix — the caller
/// turns that into an error rather than a silent skip, because a missing GTID
/// downgrades the checkpoint to a server-local binlog coordinate.
fn parse_mariadb_gtid_event(server_id: u32, data: &[u8]) -> Option<(String, bool)> {
    const MIN_BODY_LEN: usize = 13;
    const FL_STANDALONE: u8 = 1;
    if data.len() < MIN_BODY_LEN {
        return None;
    }

    let sequence = u64::from_le_bytes(data[0..8].try_into().ok()?);
    let domain_id = u32::from_le_bytes(data[8..12].try_into().ok()?);
    Some((
        format!("{domain_id}-{server_id}-{sequence}"),
        data[12] & FL_STANDALONE == 0,
    ))
}

/// What a binlog `Query` event does to the transaction around it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueryKind {
    Begin,
    /// Ends a transaction that touched a non-transactional engine; InnoDB's ends in an XID.
    Commit,
    Rollback,
    RollbackToSavepoint,
    /// Changes nothing: a savepoint, or `XA END` before the prepare.
    Inert,
    /// A row change logged as its SQL text, so its rows are nowhere in the binlog.
    StatementChange,
    /// Any other statement, DDL included.
    Statement,
}

impl QueryKind {
    fn of(statement: &str) -> Self {
        // A client may put its name or a trace id in front of what it runs.
        let statement = strip_comments(DdlDialect::Mysql, statement);
        let statement = statement.trim();
        let starts = |keyword: &str| {
            strip_prefix_ascii_ci(statement, keyword)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace))
        };
        if statement.eq_ignore_ascii_case("BEGIN") || starts("XA START") || starts("XA BEGIN") {
            Self::Begin
        } else if statement.eq_ignore_ascii_case("COMMIT") {
            Self::Commit
        } else if statement.eq_ignore_ascii_case("ROLLBACK") {
            Self::Rollback
        } else if starts("ROLLBACK TO") {
            Self::RollbackToSavepoint
        } else if starts("SAVEPOINT") || starts("XA END") {
            Self::Inert
        } else if ["INSERT", "UPDATE", "DELETE", "REPLACE", "LOAD", "WITH"]
            .into_iter()
            .any(starts)
        {
            Self::StatementChange
        } else {
            Self::Statement
        }
    }
}

impl LiveMysqlBinlogProvider {
    async fn new(
        config: &MysqlSourceConfig,
        binlog_file: String,
        next_pos: u64,
        gtid_mode_enabled: bool,
        resume_gtids: &GtidSet,
        poll_interval_ms: u64,
    ) -> Result<Self> {
        let mut connection = MySqlBinlogConn::new(config.build_pool_opts()?)
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "failed to establish mysql replication connection: {error}"
                ))
            })?;

        // An idle server sends nothing on its own. MySQL and MariaDB read the period, in
        // nanoseconds, from a session variable of either name.
        let period = HEARTBEAT_PERIOD.as_nanos();
        connection
            .query_drop(format!(
                "SET @master_heartbeat_period = {period}, @source_heartbeat_period = {period}"
            ))
            .await
            .map_err(|error| {
                Error::SourceError(format!("failed to ask mysql for heartbeats: {error}"))
            })?;

        let folds_table_names = connection
            .query_first::<u8, _>("SELECT @@lower_case_table_names")
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "failed to read how mysql spells table names: {error}"
                ))
            })?
            .is_some_and(|mode| mode != 0);

        // MariaDB has no such variable, and answers with no row.
        let server_uuid = connection
            .query_first::<(String, String), _>("SHOW GLOBAL VARIABLES LIKE 'server_uuid'")
            .await
            .map_err(|error| {
                Error::SourceError(format!("failed to read the mysql server_uuid: {error}"))
            })?
            .map(|(_, uuid)| uuid)
            .unwrap_or_default();

        let (dump_file, dump_position) = dump_start(
            &binlog_file,
            next_pos,
            gtid_mode_enabled && !resume_gtids.is_empty(),
        )?;
        let mut request = BinlogStreamRequest::new(config.server_id)
            .with_filename(dump_file.as_bytes())
            .with_pos(dump_position);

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

            let sids = resume_gtids.to_sids().map_err(|error| {
                Error::CheckpointError(format!("cannot resume mysql stream: {error}"))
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
            group_start: None,
            server_id: 0,
            server_uuid,
            tx: transaction_id::TransactionTracker::default(),
            poll_interval_ms: poll_interval_ms.max(1),
            last_heard: std::time::Instant::now(),
            table_include_list: config.table_include_list.clone(),
            table_exclude_list: config.table_exclude_list.clone(),
            folds_table_names,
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
    /// | 165–171 | `QUERY_COMPRESSED_EVENT` … `DELETE_ROWS_COMPRESSED_EVENT` | **Hard error** — statements and rows under `log_bin_compress` |
    /// | others | | **Hard error**, unless the server marks the event as ignorable |
    fn decode_mariadb_event(
        &mut self,
        raw_event_type: u8,
        event: &mysql_common::binlog::events::Event,
        start: u64,
        timestamp_ms: u64,
    ) -> Result<Vec<MysqlBinlogMessage>> {
        const MARIA_ANNOTATE_ROWS_EVENT: u8 = 160;
        const MARIA_BINLOG_CHECKPOINT_EVENT: u8 = 161;
        const MARIA_GTID_EVENT: u8 = 162;
        const MARIA_GTID_LIST_EVENT: u8 = 163;
        const MARIA_START_ENCRYPTION_EVENT: u8 = 164;
        const MARIA_QUERY_COMPRESSED_EVENT: u8 = 165;
        const MARIA_DELETE_ROWS_COMPRESSED_EVENT: u8 = 171;

        let data = event.data();
        match raw_event_type {
            MARIA_GTID_EVENT => {
                let Some((gtid, opens_transaction)) =
                    parse_mariadb_gtid_event(event.header().server_id(), data)
                else {
                    return Err(Error::SourceError(format!(
                        "mariadb GTID event payload is {} bytes, which is shorter than the \
                         13-byte minimum (8-byte sequence number, 4-byte domain id, 1-byte \
                         flags). Refusing to continue: without the GTID the checkpoint falls \
                         back to a binlog file and position, which is server-local and \
                         resumes at an unrelated point after a failover.",
                        data.len()
                    )));
                };
                self.group_start = Some(start);
                self.tx.announce(gtid.clone());
                let mut out = vec![MysqlBinlogMessage::Gtid { gtid }];
                if opens_transaction {
                    out.push(self.begin(start, timestamp_ms));
                }
                Ok(out)
            }
            MARIA_QUERY_COMPRESSED_EVENT..=MARIA_DELETE_ROWS_COMPRESSED_EVENT => {
                Err(Error::Unrecoverable(format!(
                    "the mariadb binlog holds compressed events (type {raw_event_type}), which \
                     this connector cannot decode; skipping them would lose the changes they \
                     carry. Set log_bin_compress=OFF, then take a new snapshot and start from \
                     its position"
                )))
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
                let at = format!("{}:{}", self.binlog_file, self.next_pos);
                check_unknown_event(other, event.header().flags(), &at)?;
                Ok(Vec::new())
            }
        }
    }

    /// `start` is where the event that opens the transaction begins; a GTID event before it
    /// begins earlier.
    fn begin(&mut self, start: u64, timestamp_ms: u64) -> MysqlBinlogMessage {
        MysqlBinlogMessage::Begin {
            tx_id: self.tx.begin(&self.binlog_file, self.next_pos),
            timestamp_ms,
            binlog_pos: self.group_start.take().unwrap_or(start),
        }
    }

    fn commit(&mut self, timestamp_ms: u64) -> MysqlBinlogMessage {
        MysqlBinlogMessage::Commit {
            tx_id: self.tx.end(&self.binlog_file, self.next_pos),
            timestamp_ms,
            binlog_file: self.binlog_file.clone(),
            binlog_pos: self.next_pos,
        }
    }

    fn decode_query(
        &mut self,
        statement: &str,
        session_schema: &str,
        start: u64,
        timestamp_ms: u64,
        out: &mut Vec<MysqlBinlogMessage>,
    ) -> Result<()> {
        match QueryKind::of(statement) {
            QueryKind::Begin => out.push(self.begin(start, timestamp_ms)),
            QueryKind::Commit => out.push(self.commit(timestamp_ms)),
            QueryKind::Rollback => out.push(MysqlBinlogMessage::Rollback {
                tx_id: self.tx.end(&self.binlog_file, self.next_pos),
                timestamp_ms,
                binlog_file: self.binlog_file.clone(),
                binlog_pos: self.next_pos,
            }),
            // The server cuts the rolled-back part out of a row-based transaction before it
            // writes it, so this is not expected; the rows before it cannot all be trusted.
            QueryKind::RollbackToSavepoint => {
                return Err(Error::Unrecoverable(format!(
                    "the binlog rolls part of a transaction back at {}:{} ({statement}), which \
                     this connector cannot apply. Take a new snapshot and start from its \
                     position",
                    self.binlog_file, self.next_pos
                )));
            }
            QueryKind::Inert => {}
            QueryKind::StatementChange | QueryKind::Statement => {
                if QueryKind::of(statement) == QueryKind::StatementChange {
                    tracing::warn!(
                        target: "rustcdc::source::mysql",
                        file = %self.binlog_file,
                        pos = self.next_pos,
                        "the binlog holds a change as its SQL statement, not as rows, so it is \
                         not captured. A session set binlog_format to STATEMENT or MIXED, or the \
                         server emptied a MEMORY table at startup",
                    );
                }
                // A statement outside a transaction commits on its own. Bracketing it gives
                // its events one identity, one resume position and its GTID like any other's.
                let standalone = self.tx.current().is_none();
                if standalone {
                    out.push(self.begin(start, timestamp_ms));
                }
                let session_schema = (!session_schema.is_empty()).then_some(session_schema);
                if let Some(targets) = parse_truncate_targets(DdlDialect::Mysql, statement) {
                    let folds = self.folds_table_names;
                    out.extend(targets.into_iter().map(|(mut schema, mut table)| {
                        if folds {
                            schema = schema.map(|schema| schema.to_lowercase());
                            table = table.to_lowercase();
                        }
                        MysqlBinlogMessage::Truncate {
                            schema: schema.or_else(|| session_schema.map(str::to_string)),
                            table,
                        }
                    }));
                } else {
                    out.extend(
                        parse_ddl_statements(DdlDialect::Mysql, session_schema, statement)
                            .into_iter()
                            .map(ParsedDdlStatement::into_captured)
                            .map(|mut captured| {
                                captured.ts = timestamp_ms;
                                if self.folds_table_names {
                                    captured.fold_table_names();
                                }
                                MysqlBinlogMessage::Ddl { captured }
                            }),
                    );
                }
                if standalone {
                    out.push(self.commit(timestamp_ms));
                }
            }
        }
        Ok(())
    }

    fn decode_event_data(
        &mut self,
        data: EventData<'_>,
        start: u64,
        timestamp_ms: u64,
    ) -> Result<Vec<MysqlBinlogMessage>> {
        let mut out = Vec::new();
        match data {
            EventData::QueryEvent(query) => {
                let schema = query.schema();
                self.decode_query(&query.query(), &schema, start, timestamp_ms, &mut out)?;
            }
            EventData::RowsEvent(rows) => {
                if self.tx.current().is_none() {
                    out.push(self.begin(start, timestamp_ms));
                }

                let table_map = self.stream.get_tme(rows.table_id()).ok_or_else(|| {
                    Error::SourceError(format!(
                        "mysql rows event missing table map metadata for table_id {}",
                        rows.table_id()
                    ))
                })?;
                let (schema, table) = (table_map.database_name(), table_map.table_name());
                // Before anything of it is decoded: a table nobody captures may hold what this
                // connector cannot read.
                if !table_is_allowed(
                    Some(&schema),
                    &table,
                    &self.table_include_list,
                    &self.table_exclude_list,
                ) {
                    return Ok(out);
                }

                let decoder = row_decoder::RowDecoder::from_table_map(table_map)?;
                let message = match &rows {
                    RowsEventData::WriteRowsEventV1(_) | RowsEventData::WriteRowsEvent(_) => {
                        MysqlBinlogMessage::WriteRows
                    }
                    RowsEventData::UpdateRowsEventV1(_)
                    | RowsEventData::UpdateRowsEvent(_)
                    | RowsEventData::PartialUpdateRowsEvent(_) => MysqlBinlogMessage::UpdateRows,
                    RowsEventData::DeleteRowsEventV1(_) | RowsEventData::DeleteRowsEvent(_) => {
                        MysqlBinlogMessage::DeleteRows
                    }
                };
                for (before, after) in decoder.rows(&rows)? {
                    out.push(message(MysqlRowChange {
                        schema: Some(schema.to_string()),
                        table: table.to_string(),
                        before,
                        after,
                        table_map: Arc::clone(&decoder.table),
                    }));
                }
            }
            EventData::XidEvent(_) => out.push(self.commit(timestamp_ms)),
            EventData::XaPrepareLogEvent(body) => {
                // The body opens with a flag: this is `XA COMMIT ... ONE PHASE`, which is a
                // commit, rather than `XA PREPARE`.
                out.push(if body.first().is_some_and(|flag| *flag != 0) {
                    self.commit(timestamp_ms)
                } else {
                    MysqlBinlogMessage::XaPrepare {
                        tx_id: self.tx.end(&self.binlog_file, self.next_pos),
                        timestamp_ms,
                        binlog_file: self.binlog_file.clone(),
                        binlog_pos: self.next_pos,
                    }
                });
            }
            EventData::IncidentEvent(incident) => {
                return Err(Error::Unrecoverable(format!(
                    "the server recorded that changes are missing from its binlog: {}. Take a \
                     new snapshot and start from its position",
                    incident.message()
                )));
            }
            EventData::RotateEvent(rotate) => {
                // The name field can carry a trailing event checksum; see
                // `sanitize_binlog_file_name` for what that costs if it reaches a checkpoint.
                self.binlog_file = parser::sanitize_binlog_file_name(&rotate.name())?;
                self.next_pos = rotate.position();
                out.push(MysqlBinlogMessage::Rotate {
                    binlog_file: self.binlog_file.clone(),
                    binlog_pos: self.next_pos,
                    server: format!("{}/{}", self.server_id, self.server_uuid),
                });
            }
            EventData::GtidEvent(gtid) => {
                let value = format_gtid(gtid.sid(), gtid.tag().map(|tag| &**tag), gtid.gno());
                self.group_start = Some(start);
                self.tx.announce(value.clone());
                out.push(MysqlBinlogMessage::Gtid { gtid: value });
            }
            // Without GTID mode this still precedes every transaction.
            EventData::AnonymousGtidEvent(_) => self.group_start = Some(start),
            // Rows of servers older than any this connector connects to.
            EventData::PreGaWriteRowsEvent(_)
            | EventData::PreGaUpdateRowsEvent(_)
            | EventData::PreGaDeleteRowsEvent(_) => {
                return Err(Error::Unrecoverable(
                    "the binlog holds rows in a format older than MySQL 5.1.16".into(),
                ));
            }
            // Describe the file, the connection or the statement around the changes. A table map
            // is kept by the stream, and a compressed payload is unpacked there.
            EventData::UnknownEvent
            | EventData::StartEventV3(_)
            | EventData::StopEvent
            | EventData::IntvarEvent(_)
            | EventData::LoadEvent(_)
            | EventData::SlaveEvent
            | EventData::CreateFileEvent(_)
            | EventData::AppendBlockEvent(_)
            | EventData::ExecLoadEvent(_)
            | EventData::DeleteFileEvent(_)
            | EventData::NewLoadEvent(_)
            | EventData::RandEvent(_)
            | EventData::UserVarEvent(_)
            | EventData::FormatDescriptionEvent(_)
            | EventData::BeginLoadQueryEvent(_)
            | EventData::ExecuteLoadQueryEvent(_)
            | EventData::TableMapEvent(_)
            | EventData::HeartbeatEvent
            | EventData::IgnorableEvent(_)
            | EventData::RowsQueryEvent(_)
            | EventData::PreviousGtidsEvent(_)
            | EventData::TransactionContextEvent(_)
            | EventData::ViewChangeEvent(_)
            | EventData::TransactionPayloadEvent(_) => {}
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
        let mut first_event_at = None;
        // Rows, not messages: a transaction of one row takes four or five messages.
        let mut rows = 0;
        let mut bytes = 0;

        while rows < max_events && bytes < POLL_BYTES {
            let now = std::time::Instant::now();
            if !out.is_empty() && first_event_at.is_none() {
                first_event_at = Some(now);
            }
            let Some(read_timeout) = binlog_read_timeout(
                first_event_at.map(|at| now.duration_since(at)),
                deadline.saturating_duration_since(now),
                self.poll_interval_ms,
            ) else {
                break;
            };

            let next_event = tokio::time::timeout(read_timeout, self.stream.next()).await;

            let Some(event) = (match next_event {
                Ok(value) => value,
                Err(_) if self.last_heard.elapsed() > SILENCE_LIMIT => {
                    return Err(Error::SourceError(format!(
                        "the mysql replication connection has been silent for {} s, not even a \
                         heartbeat came. The server or the network went away without closing it; \
                         reconnect and resume from the checkpoint",
                        self.last_heard.elapsed().as_secs()
                    )));
                }
                Err(_) => break,
            }) else {
                return Err(Error::SourceError(
                    "mysql replication stream closed unexpectedly".into(),
                ));
            };

            let event = event.map_err(|error| {
                Error::SourceError(format!("mysql replication stream yielded error: {error}"))
            })?;

            self.last_heard = std::time::Instant::now();
            let header = event.header();
            bytes += header.event_size() as usize;
            let before = self.next_pos;
            self.next_pos = advance_binlog_pos(self.next_pos, header.log_pos());
            // Where this event begins. Not the end of the one before it, which the server may
            // have left out; an event that was not written on its own has no better answer.
            let start = if header.log_pos() == 0 {
                before
            } else {
                self.next_pos
                    .saturating_sub(u64::from(header.event_size()))
                    .max(before)
            };
            self.server_id = header.server_id();
            // The binlog common header stores the timestamp in **whole seconds**, so this
            // is truncated down to the second — an event committed at T+0.999s reports
            // T+0.000s. Any lag figure derived from it is therefore over-reported by up
            // to 1,000 ms. Measured against MySQL 8 the median over-report is ~480 ms,
            // which is the expected half-second for uniformly distributed sub-second
            // commits. Documented on `SourceMetadata::timestamp`; PostgreSQL and SQL
            // Server both carry microsecond-resolution commit timestamps and are exact.
            let timestamp_ms = u64::from(header.timestamp()) * 1_000;

            // `read_data()` returns `Ok(None)` for any event type `mysql_common`'s `EventType` enum
            // does not know, which is every MariaDB-specific type. Falling through would lose
            // MariaDB's GTIDs and make an encrypted binlog look like an empty one, so handle the
            // raw type first.
            let raw_event_type = event.header().event_type().err().map(u8::from);
            if let Some(raw_event_type) = raw_event_type {
                out.extend(self.decode_mariadb_event(
                    raw_event_type,
                    &event,
                    start,
                    timestamp_ms,
                )?);
                continue;
            }

            if let Some(data) = event.read_data().map_err(|error| {
                Error::SourceError(format!(
                    "failed decoding mysql binlog event payload: {error}"
                ))
            })? {
                let messages = self.decode_event_data(data, start, timestamp_ms)?;
                rows += messages.iter().filter(|message| message.is_row()).count();
                out.extend(messages);
            }
        }

        Ok(out)
    }
}

/// Transactions remembered for `resume_offset_for`. A poll returns the outstanding batch before
/// it reads on, so the cap only matters for a batch of that many transactions.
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
    /// The GTID announced for the open or next transaction, until it ends.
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
    /// The server whose binlog is read, once it has said so.
    binlog_server: Option<String>,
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
            tx_gtid: None,
            tx_start: String::new(),
            tx_event_offset: String::new(),
            tx_boundaries: VecDeque::new(),
            pending_resume: None,
            capture_filter: crate::source::transaction::capture_filter_fingerprint(&[
                &table_include_list,
                &table_exclude_list,
            ]),
            binlog_server: None,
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
    ) -> Result<Self> {
        Ok(Self {
            source_name,
            snapshot,
            tables,
            connection,
            transaction_open,
            offset_key: SnapshotOffsetKey::generate()?,
            current_table: 0,
            next_chunk_index: 0,
            emitted_rows: 0,
            resumed: false,
        })
    }

    fn resume_from_checkpoint_payload(mut self, payload: &[u8]) -> Result<Self> {
        let state: SnapshotCheckpointState =
            crate::source::snapshot_offset::decode_snapshot_checkpoint(payload, "mysql")?;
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
        self.offset_key = state.offset_key;
        self.current_table = state.current_table;
        self.next_chunk_index = state.next_chunk_index;
        self.emitted_rows = 0;

        for (index, table_state) in self.tables.iter_mut().enumerate() {
            let saved = &state.tables[index];
            if saved.table != table_state.snapshot.table {
                return Err(Error::CheckpointError(format!(
                    "mysql snapshot checkpoint holds table '{}' where the configuration names \
                     '{}'; resume with the tables the snapshot started with",
                    saved.table, table_state.snapshot.table
                )));
            }
            table_state.snapshot = saved.clone();
            self.emitted_rows += saved.rows_processed;
        }

        self.resumed = true;
        self.sync_snapshot_tables();
        Ok(self)
    }

    /// Where the snapshot's view stands in the binlog, as a stream position.
    fn watermark(&self) -> MysqlOffset {
        MysqlOffset::new(
            self.source_name.clone(),
            self.snapshot.binlog_file.clone(),
            self.snapshot.binlog_pos,
            self.snapshot.gtid.clone(),
        )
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

        let table_ref = mysql_qualified_table_name(Some(&table.schema_name), &table.bare_table);
        let keys: Vec<KeyColumn> = table
            .primary_key_columns
            .iter()
            .map(|name| {
                let declared = table.catalog_columns.iter().find(|c| c.name == *name);
                KeyColumn::new(name, declared.map_or("", |c| c.data_type.as_str()))
            })
            .collect();
        let (key_order, placeholders) = KeyColumn::lists(&keys);
        let columns = parser::column_list(table.catalog_columns.iter().map(|c| c.name.as_str()));

        let mut query_params = Vec::with_capacity(keys.len() + 1);
        let mut where_clause = String::new();
        if let Some(raw_cursor) = cursor {
            let cursor: Vec<serde_json::Value> =
                serde_json::from_str(raw_cursor).map_err(|error| {
                    Error::CheckpointError(format!(
                        "mysql snapshot cursor decode failed for table '{}': {error}",
                        table.snapshot.table
                    ))
                })?;
            if cursor.len() != keys.len() {
                return Err(Error::CheckpointError(format!(
                    "mysql snapshot cursor width mismatch for table '{}'",
                    table.snapshot.table
                )));
            }
            query_params = cursor_params(&cursor)?;
            where_clause = format!("WHERE ({key_order}) > ({placeholders})");
        }

        let query = format!(
            "SELECT {columns} FROM {table_ref} {where_clause} ORDER BY {key_order} LIMIT ?"
        );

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
            let row_json = mysql_row_to_json(&row)?;
            let cursor_json = serde_json::Value::Array(key_cursor(
                &row,
                &table.primary_key_columns,
                &table.snapshot.table,
            )?);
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

            let mut conn = tokio::time::timeout(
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

            let mut observed = MysqlPrerequisites::default();
            observed.observe(&mut conn, self.config.server_flavor).await;
            observed.validate(&self.config)?;
            drop(conn);

            let mut state = self.state.lock().await;
            state.pool = Some(connections);
            self.logger.source_connected();
            Ok(())
        }
    }

    /// Close the connection. Safe to call when already closed.
    pub async fn close(&self) {
        let mut state = self.state.lock().await;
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

        let locker = pool
            .get_conn()
            .await
            .map_err(|error| error.context("failed to acquire mysql connection"))?;

        let setup_result = begin_snapshot_and_collect_table_states(
            &mut connection,
            locker,
            tables,
            &self.config.database,
        )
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
        )?;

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

        self.snapshot_watermark = Some(handle.watermark());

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

        // After a snapshot, "no position" means the snapshot's: the live head is past every
        // change committed since its view.
        let snapshot_start = self
            .snapshot_watermark
            .as_ref()
            .map(|watermark| watermark as &dyn Offset);
        let start = resolve_stream_start_position(
            &pool,
            self.source_type(),
            resume_from.or(snapshot_start),
            self.config.gtid_mode_enabled,
        )
        .await?;
        let executed = GtidSet::parse(&start.gtid).map_err(|error| {
            Error::CheckpointError(format!("cannot start the mysql stream: {error}"))
        })?;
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
            for ((schema, table), columns) in &columns {
                if table_is_allowed(
                    Some(schema),
                    table,
                    &self.config.table_include_list,
                    &self.config.table_exclude_list,
                ) {
                    for column in columns {
                        query::refuse_undescribed_fraction(
                            schema,
                            table,
                            &column.name,
                            &column.data_type,
                        )?;
                    }
                }
            }
            let keys = query::query_database_primary_keys(&mut conn, &self.config.database).await?;
            (columns, keys)
        };

        let mut stream = MysqlStream {
            binlog_file: start.binlog_file.clone(),
            binlog_pos: start.binlog_pos,
            // A set started empty on a server that already ran transactions would be partial,
            // and a resume from it would replay everything it leaves out.
            tracks_gtids: self.config.gtid_mode_enabled || !executed.is_empty(),
            executed: executed.clone(),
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
                    &executed,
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
        _stream: &mut dyn StreamHandle,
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

        let result = mysql_handoff_result(snapshot, snapshot_wm, stream_wm).await?;
        // Spent: a later `start_stream(None)` means "from now" again.
        self.snapshot_watermark = None;
        Ok(result)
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
            offset_key: self.offset_key.clone(),
            current_table: self.current_table,
            next_chunk_index: self.next_chunk_index,
            tables: self.snapshot.tables.clone(),
        };

        let encoded = serde_json::to_vec(&payload)?;
        let snapshot_source = format!("{}_snapshot", self.source_name);
        let offset = GenericOffset::new(&snapshot_source, encoded);
        checkpoint.save(&offset, committed_event_count).await
    }

    fn stream_start(&self) -> Option<Box<dyn Offset>> {
        Some(Box::new(self.watermark()))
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
        // One view serves the count and every chunk, so a difference means a chunk skipped or
        // repeated rows.
        if !self.resumed && self.total_expected_rows() != total_processed {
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
            let idle = messages.is_empty();
            if !idle {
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

            // The provider has waited already. This only keeps one that answers at once from
            // spinning; messages of excluded tables are no reason to wait at all.
            if idle {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }

    async fn save_position(
        &self,
        checkpoint: &mut dyn crate::checkpoint::Checkpoint,
    ) -> Result<()> {
        checkpoint.save(&self.position(), self.events_polled).await
    }

    fn position_offset(&self) -> Option<Box<dyn crate::core::Offset>> {
        Some(Box::new(self.position()))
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
    /// The end of the last transaction handed over whole. An open transaction moves neither
    /// the coordinate nor the executed set.
    fn position(&self) -> MysqlOffset {
        // `source_name` is the flavor ("mysql" or "mariadb") and determines the checkpoint
        // file name.
        MysqlOffset::new(
            self.source_name.clone(),
            self.stream.binlog_file.clone(),
            self.stream.binlog_pos,
            self.stream.executed.to_string(),
        )
    }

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

#[cfg(test)]
mod tests {
    use super::row_shape;
    use std::{
        collections::VecDeque,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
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
        MysqlConnection, MysqlPrerequisites, MysqlRowChange, MysqlSnapshot, MysqlSnapshotHandle,
        MysqlStream, MysqlStreamHandle, STREAM_POLL_INTERVAL_MS, ServerFlavor, StreamState,
        TableSnapshot, TableSnapshotState,
    };
    use crate::SecretString;
    use crate::ddl_capture::DdlDialect;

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

    fn ready() -> MysqlPrerequisites {
        MysqlPrerequisites {
            writable: Some(true),
            gtid_mode_enabled: Some(true),
            binlog_format_row: Some(true),
            full_metadata: Some(true),
            full_image: Some(true),
            complete_json: Some(true),
            uncompressed_events: None,
            replication: Some(true),
            binlog_enabled: Some(true),
            position: Some(true),
        }
    }

    #[test]
    fn validation_requires_positive_evidence_for_each_guard() {
        let config = MysqlSourceConfig {
            gtid_mode_enabled: true,
            ..Default::default()
        };
        ready().validate(&config).unwrap();
        for (value, accepted) in [(Some(true), true), (Some(false), false)] {
            let observed = MysqlPrerequisites {
                uncompressed_events: value,
                ..ready()
            };
            assert_eq!(observed.validate(&config).is_ok(), accepted);
        }
        for value in [Some(false), None] {
            for (observed, field) in [
                (
                    MysqlPrerequisites {
                        full_metadata: value,
                        ..ready()
                    },
                    "binlog_row_metadata",
                ),
                (
                    MysqlPrerequisites {
                        full_image: value,
                        ..ready()
                    },
                    "binlog_row_image",
                ),
                (
                    MysqlPrerequisites {
                        complete_json: value,
                        ..ready()
                    },
                    "binlog_row_value_options",
                ),
                (
                    MysqlPrerequisites {
                        binlog_format_row: value,
                        ..ready()
                    },
                    "binlog_format",
                ),
                (
                    MysqlPrerequisites {
                        gtid_mode_enabled: value,
                        ..ready()
                    },
                    "GTID",
                ),
                (
                    MysqlPrerequisites {
                        replication: value,
                        ..ready()
                    },
                    "REPLICATION SLAVE",
                ),
                (
                    MysqlPrerequisites {
                        binlog_enabled: value,
                        ..ready()
                    },
                    "log_bin",
                ),
                (
                    MysqlPrerequisites {
                        position: value,
                        ..ready()
                    },
                    "binary log status",
                ),
            ] {
                let error = observed.validate(&config).unwrap_err();
                assert!(error.to_string().contains(field), "{error}");
            }
        }
        let maria = MysqlSourceConfig {
            server_flavor: ServerFlavor::MariaDb,
            binlog_format_check: false,
            ..Default::default()
        };
        MysqlPrerequisites {
            complete_json: None,
            gtid_mode_enabled: None,
            binlog_format_row: None,
            ..ready()
        }
        .validate(&maria)
        .unwrap();
    }

    #[test]
    fn a_compressed_transaction_keeps_the_payload_events_end_position() {
        // The header sequence of a transaction written with `binlog_transaction_compression = ON`:
        // the inner events carry `log_pos = 0`. Checkpointed as it stands, `<file>:0` cannot be
        // resumed from, and the monotonicity check does not catch it.
        const PAYLOAD_END: u64 = 4_242;

        let mut pos = 1_000;
        // GTID_EVENT — a real, positioned event.
        pos = advance_binlog_pos(pos, 1_100);
        // TRANSACTION_PAYLOAD_EVENT — yielded first, carries the real end position for
        // everything inside it.
        pos = advance_binlog_pos(pos, 4_242);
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

    /// One transaction can make a binlog file longer than its 32-bit positions reach.
    #[test]
    fn a_position_past_four_gib_keeps_counting() {
        let mut pos = 0;
        for reported in [1 << 30, 2 << 30, 3 << 30, u32::MAX, 500, 1_000] {
            pos = advance_binlog_pos(pos, reported);
        }
        assert_eq!(pos, (1 << 32) + 1_000);
        assert_eq!(advance_binlog_pos(pos, 0), pos, "an unpositioned event");
        assert_eq!(advance_binlog_pos(9_000, 8_000), 8_000, "not a wrap");
    }

    /// A file named beside a GTID set is where the server starts reading: after a failover,
    /// past transactions it holds in earlier files.
    #[test]
    fn a_resume_by_gtid_names_no_file() {
        use super::dump_start;
        assert_eq!(dump_start("bin.000042", 900, true).unwrap(), ("", 4));
        assert_eq!(dump_start("bin.000042", 1 << 40, true).unwrap(), ("", 4));
        assert_eq!(
            dump_start("bin.000042", 900, false).unwrap(),
            ("bin.000042", 900)
        );
    }

    /// The dump request holds 32 bits: asked for more, the server would read from elsewhere.
    #[test]
    fn a_file_position_the_protocol_cannot_name_is_refused() {
        assert!(super::dump_start("bin.000001", u64::from(u32::MAX), false).is_ok());
        let error = super::dump_start("bin.000001", 1 << 32, false).unwrap_err();
        assert!(error.to_string().contains("bin.000001"), "{error}");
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
                executed: super::GtidSet::default(),
                tracks_gtids: true,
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
                    binlog_pos: 4,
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
                MysqlBinlogMessage::Commit {
                    tx_id: 7,
                    timestamp_ms: 2,
                    binlog_file: "mysql-bin.000001".into(),
                    binlog_pos: 100,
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
                    binlog_pos: 4,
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
                MysqlBinlogMessage::Commit {
                    tx_id: 7,
                    timestamp_ms: 2,
                    binlog_file: "mysql-bin.000001".into(),
                    binlog_pos: 100,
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

    fn insert_tx(tx_id: u64, pos: u64, change: MysqlRowChange) -> Vec<MysqlBinlogMessage> {
        vec![
            MysqlBinlogMessage::Begin {
                tx_id,
                timestamp_ms: 1,
                binlog_pos: 4,
            },
            MysqlBinlogMessage::WriteRows(change),
            MysqlBinlogMessage::Commit {
                tx_id,
                timestamp_ms: 2,
                binlog_file: "mysql-bin.000001".into(),
                binlog_pos: pos,
            },
        ]
    }

    /// A statement that commits on its own, as the provider hands it over.
    fn statement_tx(tx_id: u64, file: &str, pos: u64, statement: &str) -> Vec<MysqlBinlogMessage> {
        let mut messages = vec![MysqlBinlogMessage::Begin {
            tx_id,
            timestamp_ms: 2500,
            binlog_pos: 4,
        }];
        messages.extend(
            crate::ddl_capture::parse_ddl_statements(DdlDialect::Mysql, Some("app"), statement)
                .into_iter()
                .map(|parsed| MysqlBinlogMessage::Ddl {
                    captured: parsed.into_captured(),
                }),
        );
        messages.push(MysqlBinlogMessage::Commit {
            tx_id,
            timestamp_ms: 2500,
            binlog_file: file.into(),
            binlog_pos: pos,
        });
        messages
    }

    fn add_note_ddl(pos: u64) -> Vec<MysqlBinlogMessage> {
        statement_tx(
            50,
            "mysql-bin.000001",
            pos,
            "ALTER TABLE users ADD COLUMN note text",
        )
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
        messages.extend(add_note_ddl(200));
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

    /// A column's type is looked up by its name, so a catalogue ahead of the row still tells a
    /// `uuid` from a `binary(16)`; without an answer the row must not go out as either.
    #[tokio::test]
    async fn a_mariadb_uuid_reads_as_text_whatever_else_changed() {
        let table_map = Arc::new(row_shape::TableMapColumns {
            columns: vec![row_shape::TableMapColumn {
                name: "id".into(),
                family: row_shape::TypeFamily::String,
                nullable: false,
                binary_length: Some(16),
                old_temporal: false,
            }],
            primary_key: vec!["id".into()],
        });
        let row = json!({"id": "123e4567e89b12d3a456426655440000"});
        let messages = || {
            let change = row_change_under("users", None, Some(row.clone()), table_map.clone());
            MockBinlogProvider::new(vec![insert_tx(1, 100, change)])
        };
        let newer = crate::RowShape::new(
            "app",
            "users",
            vec![
                crate::ShapeColumn::new("id", "uuid", false),
                crate::ShapeColumn::new("added_since", "int(11)", true),
            ],
            vec!["id".into()],
        )
        .unwrap();

        let mut handle = make_stream_handle("mysql-bin.000001", 4, "", messages());
        handle.source_name = "mariadb".into();
        handle.shapes.set_reader(catalogue_of(&[newer]));
        let events = handle.next_events(50).await.unwrap();
        assert!(events[0].shape.is_none());
        assert_eq!(
            events[0].after,
            Some(json!({"id": "123e4567-e89b-12d3-a456-426655440000"}))
        );

        let mut handle = make_stream_handle("mysql-bin.000001", 4, "", messages());
        handle.source_name = "mariadb".into();
        let error = handle.next_events(50).await.unwrap_err();
        assert!(error.to_string().contains("app"), "{error}");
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
        messages.extend(add_note_ddl(200));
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
        messages.extend(statement_tx(
            50,
            "mysql-bin.000001",
            200,
            "ALTER TABLE users MODIFY note varchar(128)",
        ));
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
        let mut handle = make_stream_handle_with_catalog(
            MockBinlogProvider::new(vec![
                [
                    insert_tx(1, 100, row_change("users", None, Some(json!({"id": "1"})))),
                    add_note_ddl(200),
                    insert_tx(
                        2,
                        300,
                        row_change("users", None, Some(json!({"id": "2", "note": "x"}))),
                    ),
                ]
                .concat(),
            ]),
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
        pos: u64,
        gtid: &str,
        provider: MockBinlogProvider,
    ) -> MysqlStreamHandle {
        MysqlStreamHandle::new(
            "mysql".into(),
            MysqlStream {
                binlog_file: file.into(),
                binlog_pos: pos,
                executed: super::GtidSet::parse(gtid).unwrap(),
                tracks_gtids: true,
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
            binlog_pos: 4,
        }];
        messages.extend(ids.map(|id| {
            MysqlBinlogMessage::WriteRows(row_change("users", None, Some(json!({ "id": id }))))
        }));
        messages
    }

    fn xid(tx_id: u64) -> MysqlBinlogMessage {
        MysqlBinlogMessage::Commit {
            tx_id,
            timestamp_ms: 2,
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 9_000,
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
                MysqlBinlogMessage::Gtid {
                    gtid: "uuid:1-10".into(),
                },
                MysqlBinlogMessage::Begin {
                    tx_id: 77,
                    timestamp_ms: 1,
                    binlog_pos: 4,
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
                MysqlBinlogMessage::Commit {
                    tx_id: 77,
                    timestamp_ms: 1234,
                    binlog_file: "mysql-bin.000002".into(),
                    binlog_pos: 900,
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
                .all(|event| event.source.offset == "mysql-bin.000001:4#gtid=uuid:1-10"),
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
        assert_eq!(handle.stream.executed.to_string(), "uuid:1-10");
    }

    fn begin(tx_id: u64) -> MysqlBinlogMessage {
        MysqlBinlogMessage::Begin {
            tx_id,
            timestamp_ms: 1,
            binlog_pos: 4,
        }
    }

    fn gtid(gtid: &str) -> MysqlBinlogMessage {
        MysqlBinlogMessage::Gtid { gtid: gtid.into() }
    }

    fn insert(id: u32) -> MysqlBinlogMessage {
        MysqlBinlogMessage::WriteRows(row_change("users", None, Some(json!({"id": id}))))
    }

    fn position(handle: &MysqlStreamHandle) -> MysqlOffset {
        MysqlOffset::from_bytes(&handle.position_offset().unwrap().encode().unwrap()).unwrap()
    }

    /// A position taken while a transaction is open names where the stream stood before it:
    /// one that already claimed its GTID would have the server skip the rest of it.
    #[tokio::test]
    async fn a_position_inside_a_transaction_does_not_claim_it() {
        let mut handle = make_stream_handle(
            "mysql-bin.000001",
            4,
            "uuid:1-7",
            MockBinlogProvider::new(vec![
                vec![gtid("uuid:8"), begin(8), insert(1), insert(2)],
                vec![xid(8)],
            ]),
        );
        handle.tx_buffer = crate::source::transaction::TransactionBuffer::new(1);
        let released = handle.next_events(0).await.unwrap();
        assert_eq!(released.len(), 1, "one event is released before the commit");
        let open = position(&handle);
        assert_eq!((open.binlog_pos, open.gtid.as_str()), (4, "uuid:1-7"));

        handle.next_events(0).await.unwrap();
        let ended = position(&handle);
        assert_eq!((ended.binlog_pos, ended.gtid.as_str()), (9_000, "uuid:1-8"));
    }

    /// Every way a transaction can end, and what becomes of its rows.
    #[tokio::test]
    async fn a_transaction_ends_by_commit_rollback_or_prepare() {
        let end = |tx_id| (tx_id, 2, "mysql-bin.000001".to_string(), 9_000);
        let rollback = |tx_id| {
            let (tx_id, timestamp_ms, binlog_file, binlog_pos) = end(tx_id);
            MysqlBinlogMessage::Rollback {
                tx_id,
                timestamp_ms,
                binlog_file,
                binlog_pos,
            }
        };
        let prepare = |tx_id| {
            let (tx_id, timestamp_ms, binlog_file, binlog_pos) = end(tx_id);
            MysqlBinlogMessage::XaPrepare {
                tx_id,
                timestamp_ms,
                binlog_file,
                binlog_pos,
            }
        };
        let run = |messages: Vec<MysqlBinlogMessage>| async move {
            let mut handle = make_stream_handle(
                "mysql-bin.000001",
                4,
                "uuid:1-7",
                MockBinlogProvider::new(vec![messages]),
            );
            let result = handle.next_events(0).await;
            (result, position(&handle).gtid)
        };

        let (events, executed) = run(vec![
            gtid("uuid:8"),
            begin(8),
            insert(1),
            rollback(8),
            gtid("uuid:9"),
            begin(9),
            insert(2),
            xid(9),
        ])
        .await;
        let events = events.unwrap();
        assert_eq!(events.len(), 1, "only the committed row stands: {events:?}");
        assert_eq!(events[0].after, Some(json!({"id": 2})));
        assert_eq!(executed, "uuid:1-9", "the rolled-back one was executed too");

        // No captured row: nothing to decide, so the stream moves on.
        let (events, executed) = run(vec![gtid("uuid:8"), begin(8), prepare(8)]).await;
        assert!(events.unwrap().is_empty());
        assert_eq!(executed, "uuid:1-8");

        let (result, executed) = run(vec![gtid("uuid:8"), begin(8), insert(1), prepare(8)]).await;
        let error = result.unwrap_err();
        assert!(matches!(error, crate::Error::Unrecoverable(_)), "{error:?}");
        assert!(error.to_string().contains("XA PREPARE"), "{error}");
        assert_eq!(executed, "uuid:1-7", "a restart meets it again");
    }

    /// The rows of a transaction whose end is not recognised must not be dropped in silence.
    #[tokio::test]
    async fn a_transaction_that_never_ended_is_an_error_not_a_loss() {
        let mut handle = make_stream_handle(
            "mysql-bin.000001",
            4,
            "",
            MockBinlogProvider::new(vec![vec![begin(1), insert(1), begin(2), insert(2), xid(2)]]),
        );
        let error = handle.next_events(0).await.unwrap_err();
        assert!(matches!(error, crate::Error::Unrecoverable(_)), "{error:?}");
    }

    /// A GTID nothing used names a transaction this connector did not see.
    #[tokio::test]
    async fn a_gtid_that_opened_nothing_is_an_error_not_a_loss() {
        let mut handle = make_stream_handle(
            "mysql-bin.000001",
            4,
            "uuid:1-7",
            MockBinlogProvider::new(vec![vec![gtid("uuid:8"), gtid("uuid:9")]]),
        );
        let error = handle.next_events(0).await.unwrap_err();
        assert!(matches!(error, crate::Error::Unrecoverable(_)), "{error:?}");
    }

    /// Type 172 is MariaDB's partial row data event, and stands for whatever comes next.
    #[test]
    fn an_unknown_event_stops_the_stream_unless_the_server_says_it_may_be_skipped() {
        use mysql_common::binlog::consts::EventFlags;
        let error = super::check_unknown_event(172, EventFlags::empty(), "bin.000001:4");
        assert!(matches!(error, Err(crate::Error::Unrecoverable(_))));
        super::check_unknown_event(172, EventFlags::LOG_EVENT_IGNORABLE_F, "bin.000001:4").unwrap();
    }

    /// `CREATE TABLE ... SELECT` is one transaction holding a statement and rows, and `DROP
    /// TABLE a, b` one statement about two tables. Each resumes as a whole.
    #[tokio::test]
    async fn a_statements_events_belong_to_its_transaction() {
        let mut create = statement_tx(8, "mysql-bin.000001", 9_000, "CREATE TABLE users (id INT)");
        create.insert(0, gtid("uuid:8"));
        create.insert(3, insert(1));
        let mut handle = make_stream_handle(
            "mysql-bin.000001",
            4,
            "uuid:1-7",
            MockBinlogProvider::new(vec![
                create,
                statement_tx(9, "mysql-bin.000001", 9_500, "DROP TABLE a, b"),
            ]),
        );
        let created = handle.next_events(0).await.unwrap();
        let indexes = |events: &[Event]| -> Vec<(u32, Option<u32>)> {
            events
                .iter()
                .map(|event| event.transaction.as_ref().unwrap())
                .map(|tx| (tx.event_index, tx.total_events))
                .collect()
        };
        assert_eq!(indexes(&created), [(0, Some(2)), (1, Some(2))]);
        assert_eq!(
            handle.resume_offset_for(&created[0]).as_deref(),
            Some("mysql-bin.000001:4#gtid=uuid:1-7"),
            "the row after the statement is still owed"
        );
        let dropped = handle.next_events(0).await.unwrap();
        let tables: Vec<&str> = dropped.iter().map(|event| event.table.as_str()).collect();
        assert_eq!(tables, ["a__ddl_events", "b__ddl_events"]);
        assert_eq!(indexes(&dropped), [(0, Some(2)), (1, Some(2))]);
    }

    #[test]
    fn a_query_event_is_classified_by_what_it_does_to_the_transaction() {
        use super::QueryKind;
        for (statement, kind) in [
            ("BEGIN", QueryKind::Begin),
            ("XA START X'7831',X'',1", QueryKind::Begin),
            ("COMMIT", QueryKind::Commit),
            ("ROLLBACK", QueryKind::Rollback),
            ("ROLLBACK TO `s`", QueryKind::RollbackToSavepoint),
            ("SAVEPOINT `s`", QueryKind::Inert),
            ("XA END X'7831',X'',1", QueryKind::Inert),
            ("XA COMMIT X'7831',X'',1", QueryKind::Statement),
            ("XA ROLLBACK X'7831',X'',1", QueryKind::Statement),
            ("INSERT INTO t VALUES (1)", QueryKind::StatementChange),
            (
                "/* app:billing */ UPDATE t SET n = 1",
                QueryKind::StatementChange,
            ),
            (
                "WITH d AS (SELECT 1) DELETE FROM t",
                QueryKind::StatementChange,
            ),
            ("TRUNCATE TABLE t", QueryKind::Statement),
        ] {
            assert_eq!(QueryKind::of(statement), kind, "{statement}");
        }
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
                    server: "1/".into(),
                },
                MysqlBinlogMessage::Gtid {
                    gtid: "uuid:100-120".into(),
                },
            ]]),
        );

        let events = handle.next_events(20).await.unwrap();
        assert!(events.is_empty());
        assert_eq!(handle.stream.binlog_file, "mysql-bin.000010");
        assert_eq!(handle.stream.binlog_pos, 120);
        // What the GTID names has not ended, so a position taken now must not claim it.
        assert!(handle.stream.executed.is_empty());
    }

    /// A server rebuilt from a backup keeps its `server_id` and starts its binlog again: the
    /// same position there is another change, and nothing may be skipped as already delivered.
    #[tokio::test]
    async fn positions_of_a_rebuilt_server_are_not_compared() {
        async fn order(server: &str, pos: u64) -> crate::core::LogOrder {
            let batch = vec![
                MysqlBinlogMessage::Rotate {
                    binlog_file: "mysql-bin.000001".into(),
                    binlog_pos: 4,
                    server: server.into(),
                },
                MysqlBinlogMessage::Begin {
                    tx_id: 7,
                    timestamp_ms: 1,
                    binlog_pos: pos,
                },
                MysqlBinlogMessage::WriteRows(row_change_under(
                    "users",
                    None,
                    Some(json!({"id": "1", "amount": "1.0000"})),
                    users_table_map(),
                )),
                MysqlBinlogMessage::Commit {
                    tx_id: 7,
                    timestamp_ms: 2,
                    binlog_file: "mysql-bin.000001".into(),
                    binlog_pos: pos + 100,
                },
            ];
            let mut handle = make_stream_handle(
                "mysql-bin.000001",
                4,
                "",
                MockBinlogProvider::new(vec![batch]),
            );
            let events = handle.next_events(20).await.unwrap();
            events[0].transaction.as_ref().unwrap().log_order.unwrap()
        }
        let first = order("1/uuid-a", 200).await;
        assert!(first < order("1/uuid-a", 300).await);
        assert_eq!(first.partial_cmp(&order("1/uuid-b", 300).await), None);
    }

    #[tokio::test]
    async fn stream_emits_schema_change_for_ddl_query_message() {
        let mut handle = make_stream_handle(
            "mysql-bin.000001",
            4,
            "",
            MockBinlogProvider::new(vec![statement_tx(
                7,
                "mysql-bin.000001",
                321,
                "CREATE TABLE products (id INT)",
            )]),
        );

        let events = handle.next_events(20).await.unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].op, crate::core::Operation::SchemaChange);
        assert_eq!(events[0].source.offset, "mysql-bin.000001:4");
        assert_eq!(
            handle.resume_offset_for(&events[0]).as_deref(),
            Some("mysql-bin.000001:321")
        );
        assert_eq!(events[0].source.timestamp, 2500);
        assert_eq!(events[0].schema.as_deref(), Some("app"));
        assert_eq!(events[0].table, "products__ddl_events");
    }

    #[tokio::test]
    async fn a_ddl_statement_on_an_excluded_table_is_not_emitted_but_still_advances_the_position() {
        // Two separable obligations. The statement carries the table's full column list,
        // so an excluded table must not produce an event — the same include/exclude lists
        // apply as to every row event. The binlog position
        // moved regardless, so it must still be recorded, or the checkpoint would replay
        // the DDL forever.
        let mut handle = MysqlStreamHandle::new(
            "mysql".into(),
            MysqlStream {
                binlog_file: "mysql-bin.000001".into(),
                binlog_pos: 4,
                executed: super::GtidSet::default(),
                tracks_gtids: true,
                stream_state: StreamState::Streaming,
            },
            Box::new(MockBinlogProvider::new(vec![statement_tx(
                7,
                "mysql-bin.000010",
                321,
                "CREATE TABLE app.secrets (id INT, ssn VARCHAR(11))",
            )])),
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
                MysqlBinlogMessage::Gtid {
                    gtid: "uuid:20-21".into(),
                },
                MysqlBinlogMessage::Begin {
                    tx_id: 88,
                    timestamp_ms: 10,
                    binlog_pos: 4,
                },
                MysqlBinlogMessage::WriteRows(row_change("users", None, Some(json!({"id": 5})))),
                MysqlBinlogMessage::Commit {
                    tx_id: 88,
                    timestamp_ms: 20,
                    binlog_file: "mysql-bin.000003".into(),
                    binlog_pos: 12345,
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
                    binlog_pos: 4,
                },
                MysqlBinlogMessage::WriteRows(row_change("users", None, Some(json!({"id": 1})))),
                MysqlBinlogMessage::WriteRows(row_change("users", None, Some(json!({"id": 2})))),
                MysqlBinlogMessage::Commit {
                    tx_id: 9,
                    timestamp_ms: 2,
                    binlog_file: "mysql-bin.000001".into(),
                    binlog_pos: 500,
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

    /// A snapshot of `testdb.users`, with no server behind it.
    fn test_snapshot_handle(total_rows: u64) -> MysqlSnapshotHandle {
        let table = TableSnapshot {
            table: "users".into(),
            total_rows,
            rows_processed: 0,
            cursor_position: None,
            is_complete: total_rows == 0,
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
                schema_name: "testdb".into(),
                bare_table: "users".into(),
                catalog_columns: Vec::new(),
                shape: None,
            }],
            None,
            false,
        )
        .unwrap()
    }

    /// As a page of one row leaves it.
    fn deliver_one_row(handle: &mut MysqlSnapshotHandle) {
        handle.tables[0].snapshot.rows_processed += 1;
        handle.tables[0].snapshot.cursor_position = Some(r#"["1"]"#.into());
        handle.emitted_rows += 1;
        handle.next_chunk_index += 1;
        handle.sync_snapshot_tables();
    }

    async fn checkpoint_of(handle: &MysqlSnapshotHandle) -> Vec<u8> {
        let mut checkpoint = InMemoryCheckpoint::default();
        handle.checkpoint(&mut checkpoint, 1).await.unwrap();
        let saved = checkpoint.load().await.unwrap().expect("saved offset");
        assert_eq!(saved.source_type(), "mysql_snapshot");
        saved.encode().unwrap()
    }

    #[tokio::test]
    async fn a_snapshot_resumes_after_its_last_row() {
        let mut handle = test_snapshot_handle(3);
        deliver_one_row(&mut handle);
        let payload = checkpoint_of(&handle).await;

        let resumed = test_snapshot_handle(3)
            .resume_from_checkpoint_payload(&payload)
            .unwrap();
        assert_eq!(resumed.tables[0].snapshot, handle.tables[0].snapshot);
        assert_eq!((resumed.emitted_rows, resumed.next_chunk_index), (1, 1));
        // The same key, so a row read again carries the offset it had.
        let offset = |handle: &MysqlSnapshotHandle| {
            handle
                .offset_key
                .row_offset(&handle.snapshot.snapshot_id, "testdb", "users", "[\"1\"]")
        };
        assert_eq!(offset(&resumed), offset(&handle));
        assert_ne!(offset(&test_snapshot_handle(3)), offset(&handle));
    }

    /// The runtime starts the stream here, also after a resume, whose own view is newer.
    #[tokio::test]
    async fn a_snapshot_names_where_the_stream_starts() {
        let payload = checkpoint_of(&test_snapshot_handle(2)).await;

        let mut later = test_snapshot_handle(2);
        later.snapshot.binlog_pos = 700;
        later.source_name = "mariadb".into();
        let resumed = later.resume_from_checkpoint_payload(&payload).unwrap();
        let start = resumed.stream_start().unwrap();
        assert_eq!(start.source_type(), "mariadb");
        let start = MysqlOffset::from_bytes(&start.encode().unwrap()).unwrap();
        assert_eq!(
            start.binlog_pos, 4,
            "the first view's position, not the second's"
        );
    }

    /// Rows can come and go while a snapshot is stopped, so its first count binds no more.
    #[tokio::test]
    async fn only_a_resumed_snapshot_may_end_with_another_row_count() {
        let mut handle = test_snapshot_handle(2);
        deliver_one_row(&mut handle);
        let payload = checkpoint_of(&handle).await;
        assert!(handle.finish().await.is_err(), "a row is missing");

        let mut resumed = test_snapshot_handle(3)
            .resume_from_checkpoint_payload(&payload)
            .unwrap();
        assert!(resumed.finish().await.unwrap().snapshot_end_ts > 0);
    }

    #[tokio::test]
    async fn snapshot_empty_tables_return_no_events() {
        let mut handle = test_snapshot_handle(0);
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

    #[test]
    fn mysql_value_to_json_encodes_binary_bytes_as_hex() {
        let value =
            super::query::mysql_value_to_json(&super::MysqlValue::Bytes(vec![0xff, 0x00, 0x1a]));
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
            binlog_pos: 4,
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
        second_batch.push(MysqlBinlogMessage::Commit {
            tx_id: 42,
            timestamp_ms: 2,
            binlog_file: "mysql-bin.000001".into(),
            binlog_pos: 9999,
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
            parse_mariadb_gtid_event(1, &body),
            Some(("0-1-100".to_string(), true)),
            "MariaDB GTIDs are written domain-server-sequence, and one without FL_STANDALONE \
             opens a transaction"
        );
    }

    #[test]
    fn mariadb_gtid_event_uses_the_header_server_id_and_a_non_zero_domain() {
        let body = mariadb_gtid_body(4_294_967_296, 7, 0);
        assert_eq!(
            parse_mariadb_gtid_event(42, &body),
            Some(("7-42-4294967296".to_string(), true)),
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
        let mut body = mariadb_gtid_body(5, 1, 0x03);
        body.extend_from_slice(&99u64.to_le_bytes());
        assert_eq!(
            parse_mariadb_gtid_event(3, &body),
            Some(("1-3-5".to_string(), false)),
            "FL_STANDALONE: no transaction opens"
        );
    }

    // ─── Binlog batch-assembly deadline ──────────────────────────────────────

    use super::{BATCH_COLLECT_FOR, BATCH_GAP, binlog_read_timeout};
    use std::time::Duration;

    #[test]
    fn an_empty_batch_always_waits_a_full_poll_interval() {
        for remaining in [Duration::ZERO, Duration::from_millis(5)] {
            assert_eq!(
                binlog_read_timeout(None, remaining, 50),
                Some(Duration::from_millis(50))
            );
        }
    }

    /// A lone change is handed over at once, and under a continuous writer the first change of a
    /// batch does not wait for the thousandth.
    #[test]
    fn a_batch_with_a_change_never_waits_long() {
        let plenty = Duration::from_millis(500);
        assert_eq!(
            binlog_read_timeout(Some(Duration::ZERO), plenty, 50),
            Some(BATCH_GAP)
        );
        assert_eq!(
            binlog_read_timeout(Some(BATCH_COLLECT_FOR), plenty, 50),
            None
        );
        assert_eq!(
            binlog_read_timeout(Some(Duration::ZERO), Duration::ZERO, 50),
            None,
            "the caller's budget is spent"
        );
        let left = Duration::from_micros(200);
        assert_eq!(
            binlog_read_timeout(Some(Duration::ZERO), left, 50),
            Some(left)
        );
    }
}
