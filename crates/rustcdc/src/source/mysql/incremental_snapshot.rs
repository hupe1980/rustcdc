//! MySQL and MariaDB backend for the DBLog incremental snapshot.
//!
//! The watermark algorithm itself lives in
//! [`crate::source::IncrementalSnapshotDriver`]; this module supplies only what is
//! specific to the binlog protocol: `(file, position)` coordinates as the position
//! type, keyset-paginated chunk SELECTs over the connection pool, and the
//! [`MysqlOffset`](crate::checkpoint::MysqlOffset) encoding that carries the snapshot
//! state inside the checkpoint record.

use async_trait::async_trait;
use mysql_async::prelude::Queryable;

use super::connections::MysqlConnections;

use crate::{
    core::{Error, Event, Offset, Result},
    source::{
        ChunkRow, IncrementalSnapshotBackend, IncrementalSnapshotConfig, IncrementalSnapshotDriver,
        IncrementalSnapshotState, SnapshotTable, StreamHandle,
    },
};

use super::{
    ServerFlavor,
    parser::{
        column_list, parse_mysql_source_offset, quoted_mysql_identifier, split_table_reference,
    },
    query::{KeyColumn, cursor_params, key_cursor},
    state::compare_binlog_position,
};

/// A [`StreamHandle`] that interleaves MySQL chunk reads with the live binlog stream.
///
/// Obtain one via `MysqlConnection::start_incremental_snapshot`.
pub type MysqlIncrementalSnapshotHandle = IncrementalSnapshotDriver<MysqlSnapshotBackend>;

/// Build the MySQL incremental-snapshot handle.
pub(super) async fn start(
    inner: Box<dyn StreamHandle>,
    pool: MysqlConnections,
    config: IncrementalSnapshotConfig,
    source_name: String,
    default_database: String,
    resume: Option<IncrementalSnapshotState>,
) -> Result<MysqlIncrementalSnapshotHandle> {
    IncrementalSnapshotDriver::new(
        MysqlSnapshotBackend {
            pool,
            default_database,
            flavor: if source_name == ServerFlavor::MariaDb.source_name() {
                ServerFlavor::MariaDb
            } else {
                ServerFlavor::Mysql
            },
            view: None,
        },
        inner,
        config,
        source_name,
        resume,
    )
    .await
}

/// Binlog coordinate: `(file, position)`.
///
/// Ordering is deliberately **not** derived. `"binlog.000010"` sorts before
/// `"binlog.000009"` as text but follows it numerically, so a derived `Ord` would
/// compare positions backwards at every file rollover — and the override window
/// would then suppress rows it should emit, or emit rows it should suppress, with no
/// error anywhere. The connector's own `compare_binlog_position` compares the numeric
/// file suffix first, then the byte offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinlogPos {
    /// Binlog file name, e.g. `binlog.000042`.
    pub file: String,
    /// Byte offset within the file.
    pub position: u64,
    /// `Executed_Gtid_Set` as of this watermark, when the server reports one.
    ///
    /// Empty for an **event's** position — an event carries one transaction, not a set — and
    /// empty on a server with `gtid_mode = OFF`. The connector treats an empty low watermark as
    /// "no GTID information available" and falls back to the ordinal bracket; see
    /// [`MysqlSnapshotBackend`]'s `current_position` for what that leaves open.
    ///
    /// This field takes no part in [`Ord`]. Ordering answers "has the stream caught up to the
    /// high watermark yet?", which is a question about the binlog coordinate and is safe on it:
    /// every GTID in a watermark's set was written to the binlog before that watermark was read,
    /// so a stream past the coordinate has decoded them all. Membership answers a different
    /// question — "could the chunk read have seen this?" — and that one the set answers and the
    /// coordinate cannot.
    pub(super) executed_gtids: super::gtid::GtidSet,
}

impl Ord for BinlogPos {
    /// Compares the binlog coordinate only. The GTID set a position also carries is deliberately
    /// excluded: it is a set, so it has no total order, and ordering by it would contradict the
    /// binlog sequence the driver relies on for chunk resumption.
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        compare_binlog_position(&self.file, self.position, &other.file, other.position)
    }
}

impl PartialOrd for BinlogPos {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// The single GTID an event carries, from its `<file>:<pos>#gtid=<uuid:seqno>` offset.
///
/// `None` when the offset has no `#gtid=` suffix, which is what `gtid_mode = OFF` produces.
fn event_gtid(event: &Event) -> Option<String> {
    let (_, gtid) = event.source.offset.split_once("#gtid=")?;
    let gtid = gtid.trim();
    (!gtid.is_empty()).then(|| gtid.to_string())
}

/// The ordinal bracket test: `position` is where the event's transaction starts.
///
/// A watermark stands between two transactions, so the one that starts exactly there is the
/// first it does not cover.
fn ordinal_bracket(
    position: &BinlogPos,
    low: &BinlogPos,
    high: &BinlogPos,
) -> crate::source::BracketPosition {
    use crate::source::BracketPosition;

    if position >= high {
        BracketPosition::After
    } else if position >= low {
        BracketPosition::Inside
    } else {
        BracketPosition::Before
    }
}

/// MySQL/MariaDB half of the incremental snapshot.
pub struct MysqlSnapshotBackend {
    pool: MysqlConnections,
    /// Schema applied to an unqualified table reference.
    default_database: String,
    flavor: ServerFlavor,
    /// The MariaDB session whose read view the low watermark belongs to. The chunk is read in
    /// it, so the watermark says exactly which transactions the chunk saw.
    view: Option<mysql_async::Conn>,
}

/// Open a consistent read view on a MariaDB session and read where in the binlog it stands.
async fn open_view(conn: &mut mysql_async::Conn) -> Result<BinlogPos> {
    let failed = |error: mysql_async::Error| {
        Error::SourceError(format!(
            "incremental snapshot: failed to open a consistent read view: {error}"
        ))
    };
    // At any lower level WITH CONSISTENT SNAPSHOT is ignored.
    for statement in [
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "START TRANSACTION WITH CONSISTENT SNAPSHOT",
    ] {
        conn.query_drop(statement).await.map_err(failed)?;
    }
    let status: Vec<(String, String)> = conn
        .query("SHOW STATUS LIKE 'binlog_snapshot_%'")
        .await
        .map_err(failed)?;
    let value = |wanted: &str| {
        status
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(wanted))
            .map(|(_, value)| value.as_str())
    };
    let position = value("binlog_snapshot_position").and_then(|position| position.parse().ok());
    match (value("binlog_snapshot_file"), position) {
        (Some(file), Some(position)) if !file.is_empty() => Ok(BinlogPos {
            file: file.to_string(),
            position,
            executed_gtids: super::gtid::GtidSet::default(),
        }),
        _ => Err(Error::SourceError(
            "incremental snapshot: the server did not report the binlog position of its read \
             view (SHOW STATUS LIKE 'binlog_snapshot_%'). It needs log_bin=ON"
                .into(),
        )),
    }
}

/// Render a table's row filter as a SQL fragment, or nothing when it has none.
///
/// Parenthesised so an `OR` inside the operator's expression cannot escape and widen the
/// keyset seek — `a > b AND x = 1 OR y = 2` would otherwise return rows before the cursor
/// and re-read them on every chunk.
fn condition_clause(table: &SnapshotTable, lead_in: &str) -> String {
    table
        .condition
        .as_deref()
        .map(|condition| format!("{lead_in}({condition})"))
        .unwrap_or_default()
}

#[async_trait]
impl IncrementalSnapshotBackend for MysqlSnapshotBackend {
    type Position = BinlogPos;

    async fn describe_table(&mut self, table_ref: &str) -> Result<Option<SnapshotTable>> {
        let (schema_opt, name) = split_table_reference(table_ref)?;
        let schema = schema_opt.unwrap_or_else(|| self.default_database.clone());

        let mut conn = self.pool.get_conn().await.map_err(|error| {
            error.context("incremental snapshot: failed to acquire mysql connection")
        })?;
        let (pk_columns, pk_types): (Vec<String>, Vec<String>) = conn
            .exec::<(String, String), _, _>(
                "SELECT k.COLUMN_NAME, c.COLUMN_TYPE \
                 FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE k \
                 JOIN INFORMATION_SCHEMA.COLUMNS c \
                   ON c.TABLE_SCHEMA = k.TABLE_SCHEMA AND c.TABLE_NAME = k.TABLE_NAME \
                  AND c.COLUMN_NAME = k.COLUMN_NAME \
                 WHERE k.TABLE_SCHEMA = ? AND k.TABLE_NAME = ? AND k.CONSTRAINT_NAME = 'PRIMARY' \
                 ORDER BY k.ORDINAL_POSITION",
                (&schema, &name),
            )
            .await
            .map_err(|error| {
                Error::ConfigError(format!(
                    "incremental snapshot: PK query failed for '{schema}.{name}': {error}"
                ))
            })?
            .into_iter()
            .unzip();

        if pk_columns.is_empty() {
            // No chunk follows, and an open view keeps the server from purging old row versions.
            self.view = None;
            let exists: Option<u8> = conn
                .exec_first(
                    "SELECT 1 FROM INFORMATION_SCHEMA.TABLES \
                     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                    (&schema, &name),
                )
                .await
                .map_err(|error| {
                    Error::SourceError(format!(
                        "incremental snapshot: table query failed for '{schema}.{name}': {error}"
                    ))
                })?;
            if exists.is_none() {
                return Ok(None);
            }
        }

        let columns = super::query::query_table_columns(&mut conn, &schema, &name)
            .await?
            .into_iter()
            .map(|column| column.name)
            .collect();
        let qualified = format!(
            "{}.{}",
            quoted_mysql_identifier(&schema),
            quoted_mysql_identifier(&name)
        );
        Ok(Some(SnapshotTable {
            // Filled in by the driver from `IncrementalSnapshotConfig::table_conditions`.
            condition: None,
            shape: None,
            schema,
            name,
            qualified,
            pk_columns,
            pk_types,
            columns,
        }))
    }

    async fn describe_shape(
        &mut self,
        table: &SnapshotTable,
    ) -> Result<Option<std::sync::Arc<crate::RowShape>>> {
        let mut conn = self.pool.get_conn().await.map_err(|error| {
            error.context("incremental snapshot: failed to acquire mysql connection")
        })?;
        let columns =
            super::query::query_table_columns(&mut conn, &table.schema, &table.name).await?;
        Ok(crate::source::schema_catalog::row_shape_from_catalog(
            &table.schema,
            &table.name,
            &columns,
            &table.pk_columns,
        ))
    }

    /// The server's current binlog coordinate **and** its executed-GTID set, from one row of `SHOW
    /// MASTER STATUS` / `SHOW BINARY LOG STATUS`.
    ///
    /// The coordinate alone cannot bracket a chunk read; see the `gtid` module.
    ///
    /// # Without GTID mode
    ///
    /// The set is empty and the bracket falls back to the ordinal test, whose residual window is
    /// one commit's flush-to-engine-commit gap and matters only for a row *both* modified inside it
    /// *and* present in the chunk being read. Enable `gtid_mode` to close it; failing that,
    /// snapshot from a quiesced replica or restrict the snapshot with
    /// [`IncrementalSnapshotConfig::table_conditions`](crate::source::IncrementalSnapshotConfig::table_conditions).
    ///
    /// MariaDB has no such window, see [`chunk_position`](Self::chunk_position).
    async fn current_position(&mut self) -> Result<BinlogPos> {
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|error| error.context("incremental snapshot: failed to get mysql conn"))?;
        let super::stream_start::BinlogStatus {
            file,
            position,
            executed_gtids: raw_gtids,
        } = super::stream_start::binlog_status(&mut conn).await?;

        // Empty means the ordinal bracket. A *malformed* value is an error rather than an empty
        // set, because silently shrinking a watermark is the failure this mechanism avoids.
        let executed_gtids = super::gtid::GtidSet::parse(&raw_gtids).map_err(|error| {
            Error::SourceError(format!(
                "incremental snapshot: could not parse Executed_Gtid_Set '{raw_gtids}': {error}. \
                 Refusing to continue with a partially-parsed watermark, which would suppress \
                 snapshot rows it should emit or emit rows it should suppress."
            ))
        })?;

        Ok(BinlogPos {
            file,
            position,
            executed_gtids,
        })
    }

    /// On MariaDB, the position a consistent read view was opened at, which the server records under
    /// the lock that orders commits. The chunk is read in that view, so the watermark says exactly
    /// which transactions it saw.
    async fn chunk_position(&mut self) -> Result<BinlogPos> {
        if self.flavor != ServerFlavor::MariaDb {
            return self.current_position().await;
        }
        self.view = None;
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|error| error.context("incremental snapshot: failed to get mysql conn"))?;
        let position = open_view(&mut conn).await?;
        self.view = Some(conn);
        Ok(position)
    }

    /// Classify a live event using **executed-GTID set membership** when the server provides it:
    /// inside iff in `high` and not in `low`, and after when not in `high`. See the
    /// `gtid` module for why both bounds come from the set.
    ///
    /// # When it falls back
    ///
    /// Two cases defer to the default ordinal test and its documented residual window:
    ///
    /// - **`gtid_mode = OFF`**, so the watermarks carry no set.
    /// - **An event with no GTID** while the watermarks do have sets. With GTID mode on every
    ///   transaction has one, so this is a synthetic event rather than a row change. Treating a
    ///   missing GTID as "not in `high`" would defer the event past the chunk on no evidence.
    fn event_in_bracket(
        &self,
        event: &Event,
        position: &BinlogPos,
        low: &BinlogPos,
        high: &BinlogPos,
    ) -> crate::source::BracketPosition {
        use crate::source::BracketPosition;

        // No GTID information: the ordinal test is all there is.
        if low.executed_gtids.is_empty() && high.executed_gtids.is_empty() {
            return ordinal_bracket(position, low, high);
        }

        let Some(gtid) = event_gtid(event) else {
            return ordinal_bracket(position, low, high);
        };

        if !high.executed_gtids.contains_gtid(&gtid) {
            return BracketPosition::After;
        }
        if low.executed_gtids.contains_gtid(&gtid) {
            BracketPosition::Before
        } else {
            BracketPosition::Inside
        }
    }

    async fn fetch_chunk(
        &mut self,
        table: &SnapshotTable,
        cursor: Option<&[serde_json::Value]>,
        limit: usize,
    ) -> Result<Vec<ChunkRow>> {
        let table_ref = &table.qualified;
        let keys: Vec<KeyColumn> = table
            .pk_columns
            .iter()
            .zip(&table.pk_types)
            .map(|(name, declared)| KeyColumn::new(name, declared))
            .collect();
        let (order_expr, placeholders) = KeyColumn::lists(&keys);

        let columns = column_list(table.columns.iter().map(String::as_str));

        let mut conn = match self.view.take() {
            Some(conn) => conn,
            None => self.pool.get_conn().await.map_err(|error| {
                Error::SourceError(format!(
                    "incremental snapshot: chunk fetch failed to get conn for '{}': {error}",
                    table.qualified
                ))
            })?,
        };

        let rows: Vec<mysql_async::Row> = if let Some(cursor) = cursor {
            // MySQL supports the row-value constructor `(pk1, pk2) > (?, ?)`, so a
            // composite key needs no manual expansion into an OR-chain.
            let sql = format!(
                "SELECT {columns} FROM {table_ref} AS t WHERE ({order_expr}) > ({placeholders}){filter} \
                 ORDER BY {order_expr} LIMIT {limit}",
                filter = condition_clause(table, " AND "),
            );
            let params = cursor_params(cursor)?;
            conn.exec(sql, params).await
        } else {
            let sql = format!(
                "SELECT {columns} FROM {table_ref} AS t{filter} ORDER BY {order_expr} LIMIT {limit}",
                filter = condition_clause(table, " WHERE "),
            );
            conn.exec(sql, ()).await
        }
        .map_err(|error| {
            Error::SourceError(format!(
                "incremental snapshot: chunk SELECT failed for '{}': {error}",
                table.qualified
            ))
        })?;

        let mut decoded = Vec::with_capacity(rows.len());
        for row in rows {
            let json = super::query::mysql_row_to_json(&row)?;
            let cursor = key_cursor(&row, &table.pk_columns, &table.qualified)?;
            decoded.push(ChunkRow { cursor, row: json });
        }
        Ok(decoded)
    }

    fn position_of_event(&self, event: &Event) -> Option<BinlogPos> {
        let (file, position) = parse_mysql_source_offset(&event.source.offset)?;
        Some(BinlogPos {
            // An event carries one transaction, not a set; membership is answered against the
            // *watermarks'* sets, never against an event's.
            executed_gtids: super::gtid::GtidSet::default(),
            file: file.to_string(),
            position,
        })
    }

    fn render_position(&self, position: &BinlogPos) -> String {
        format!("{}:{}", position.file, position.position)
    }

    fn offset_with_snapshot_state(
        &self,
        inner: &dyn Offset,
        state: IncrementalSnapshotState,
    ) -> Option<Box<dyn Offset>> {
        let encoded = inner.encode().ok()?;
        let mut offset = crate::checkpoint::MysqlOffset::from_bytes(&encoded).ok()?;
        offset.incremental_snapshot = Some(state);
        Some(Box::new(offset))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::mysql::query::mysql_value_to_json;

    fn pos(file: &str, position: u64) -> BinlogPos {
        BinlogPos {
            file: file.to_string(),
            position,
            executed_gtids: crate::source::mysql::gtid::GtidSet::default(),
        }
    }

    #[test]
    fn binlog_positions_order_by_file_number_not_by_text() {
        // `"binlog.000010" < "binlog.000009"` lexicographically. Getting this wrong
        // makes the override window compare backwards at every file rollover.
        assert!(pos("binlog.000009", 4) < pos("binlog.000010", 4));
        assert!(pos("binlog.000010", 4) > pos("binlog.000009", 999_999));
    }

    #[test]
    fn within_one_file_positions_order_by_offset() {
        assert!(pos("binlog.000001", 4) < pos("binlog.000001", 120));
        assert_eq!(pos("binlog.000001", 120), pos("binlog.000001", 120));
    }

    #[test]
    fn non_utf8_column_data_is_hex_encoded_rather_than_lossily_transcoded() {
        // A replacement character would be delivered as if it were the stored value.
        let value = mysql_value_to_json(&mysql_common::value::Value::Bytes(vec![0xff, 0xfe]));
        assert_eq!(value, serde_json::Value::String("fffe".to_string()));
    }

    #[test]
    fn utf8_column_data_stays_readable() {
        let value =
            mysql_value_to_json(&mysql_common::value::Value::Bytes(b"caf\xc3\xa9".to_vec()));
        assert_eq!(value, serde_json::Value::String("café".to_string()));
    }
}

#[cfg(test)]
mod gtid_bracket_tests {
    use super::{BinlogPos, MysqlSnapshotBackend, event_gtid};
    use crate::core::{Event, Operation, SourceMetadata, TransactionMetadata};
    use crate::source::{BracketPosition, IncrementalSnapshotBackend};

    const A: &str = "3e11fa47-71ca-11e1-9e33-c80aa9429562";

    fn watermark(file: &str, position: u64, gtids: &str) -> BinlogPos {
        BinlogPos {
            file: file.to_string(),
            position,
            executed_gtids: super::super::gtid::GtidSet::parse(gtids).expect("parses"),
        }
    }

    /// An event as the connector renders it: `<file>:<pos>#gtid=<uuid:seqno>`.
    fn event_at(file: &str, position: u64, gtid: Option<&str>) -> Event {
        let offset = match gtid {
            Some(gtid) => format!("{file}:{position}#gtid={gtid}"),
            None => format!("{file}:{position}"),
        };
        Event::builder("users", Operation::Update)
            .schema("app")
            .source(SourceMetadata::new("mysql", offset, 1))
            .ts(1)
            .before(serde_json::json!({ "id": "1" }))
            .after(serde_json::json!({ "id": "1", "v": "2" }))
            .primary_key(["id"])
            .transaction(TransactionMetadata::new(7, 0, None))
            .build()
    }

    fn backend() -> MysqlSnapshotBackend {
        // `event_in_bracket` is pure over its arguments; the pool is never touched.
        MysqlSnapshotBackend {
            pool: super::super::connections::MysqlConnections::pooled(mysql_async::Pool::new(
                mysql_async::OptsBuilder::default()
                    .ip_or_hostname("127.0.0.1")
                    .tcp_port(1),
            )),
            default_database: "app".to_string(),
            flavor: crate::source::mysql::ServerFlavor::Mysql,
            view: None,
        }
    }

    /// The race this closes, expressed exactly.
    ///
    /// A transaction is written to the binlog in the flush stage and engine-committed after, so
    /// its **coordinate can sit below the low watermark while its rows were still invisible** to
    /// the chunk read. The ordinal test therefore answers `Before` — do not suppress — and the
    /// chunk's stale pre-image is emitted over the newer value.
    ///
    /// Its GTID is absent from the low watermark's executed set precisely because it had not
    /// engine-committed when that set was read, so set membership answers `Inside`.
    #[test]
    fn a_transaction_below_the_low_coordinate_but_not_yet_visible_is_inside_the_bracket() {
        let backend = backend();

        // Coordinate 500 is *below* the low watermark's 600 — the flush already happened.
        let event = event_at("binlog.000001", 500, Some(&format!("{A}:11")));
        let position = watermark("binlog.000001", 500, "");
        let low = watermark("binlog.000001", 600, &format!("{A}:1-10"));
        let high = watermark("binlog.000001", 900, &format!("{A}:1-15"));

        assert_eq!(
            super::ordinal_bracket(&position, &low, &high),
            BracketPosition::Before,
            "the ordinal test is what gets this wrong: 500 <= 600, so it sees nothing to suppress"
        );
        assert_eq!(
            backend.event_in_bracket(&event, &position, &low, &high),
            BracketPosition::Inside,
            "GTID 11 is absent from the low watermark's set because it had not engine-committed \
             when that set was read, so the chunk could not have seen it"
        );
    }

    #[test]
    fn a_transaction_the_chunk_did_see_is_before_the_bracket() {
        let backend = backend();
        let event = event_at("binlog.000001", 700, Some(&format!("{A}:5")));
        assert_eq!(
            backend.event_in_bracket(
                &event,
                &watermark("binlog.000001", 700, ""),
                &watermark("binlog.000001", 600, &format!("{A}:1-10")),
                &watermark("binlog.000001", 900, &format!("{A}:1-15")),
            ),
            BracketPosition::Before,
            "GTID 5 is in the low watermark's set, so it was visible to the chunk read"
        );
    }

    /// Both bounds come from the set. An event inside the ordinal high bound but absent from the
    /// high watermark's set committed *after* that read, so suppressing it would discard the
    /// newer value — this is the mixing that must not happen.
    #[test]
    fn an_event_absent_from_the_high_set_is_after_even_when_its_coordinate_is_below_high() {
        let backend = backend();
        let event = event_at("binlog.000001", 800, Some(&format!("{A}:20")));
        let position = watermark("binlog.000001", 800, "");
        let low = watermark("binlog.000001", 600, &format!("{A}:1-10"));
        let high = watermark("binlog.000001", 900, &format!("{A}:1-15"));

        assert_eq!(
            super::ordinal_bracket(&position, &low, &high),
            BracketPosition::Inside,
            "the ordinal test would suppress it: 800 is inside (600, 900]"
        );
        assert_eq!(
            backend.event_in_bracket(&event, &position, &low, &high),
            BracketPosition::After,
            "GTID 20 is not in the high watermark's set, so it committed after the chunk read \
             finished and the chunk must be emitted before it"
        );
    }

    /// `gtid_mode = OFF`: the watermarks carry no set, and the ordinal test is all there is.
    #[test]
    fn without_gtid_mode_the_ordinal_bracket_is_used_unchanged() {
        let backend = backend();
        for (position, expected) in [
            (500u64, BracketPosition::Before),
            // The first transaction after a watermark starts where the watermark stands.
            (600, BracketPosition::Inside),
            (700, BracketPosition::Inside),
            (900, BracketPosition::After),
            (950, BracketPosition::After),
        ] {
            let event = event_at("binlog.000001", position, None);
            let pos = watermark("binlog.000001", position, "");
            let low = watermark("binlog.000001", 600, "");
            let high = watermark("binlog.000001", 900, "");
            assert_eq!(
                backend.event_in_bracket(&event, &pos, &low, &high),
                expected,
                "with no GTID sets the classification must match the ordinal test at {position}"
            );
            assert_eq!(super::ordinal_bracket(&pos, &low, &high), expected,);
        }
    }

    /// An event with no GTID while the watermarks have sets is non-transactional or synthetic.
    /// Falling back is conservative: reading a missing GTID as "not in `high`" would defer it
    /// past the chunk on no evidence.
    #[test]
    fn an_event_without_a_gtid_falls_back_rather_than_being_deferred() {
        let backend = backend();
        let event = event_at("binlog.000001", 700, None);
        let position = watermark("binlog.000001", 700, "");
        let low = watermark("binlog.000001", 600, &format!("{A}:1-10"));
        let high = watermark("binlog.000001", 900, &format!("{A}:1-15"));
        assert_eq!(
            backend.event_in_bracket(&event, &position, &low, &high),
            BracketPosition::Inside,
            "the ordinal test applies, not `After`"
        );
    }

    #[test]
    fn an_events_gtid_is_read_from_its_offset_suffix() {
        assert_eq!(
            event_gtid(&event_at("binlog.000001", 4, Some(&format!("{A}:9")))).as_deref(),
            Some(format!("{A}:9").as_str())
        );
        assert!(event_gtid(&event_at("binlog.000001", 4, None)).is_none());
    }

    /// The set takes no part in ordering: `Ord` answers "has the stream caught up?", which is a
    /// question about the coordinate. Mixing the two would make the deferral depend on set
    /// contents.
    #[test]
    fn the_gtid_set_does_not_participate_in_ordering() {
        let bare = watermark("binlog.000001", 500, "");
        let with_set = watermark("binlog.000001", 500, &format!("{A}:1-99"));
        assert_eq!(bare.cmp(&with_set), std::cmp::Ordering::Equal);
        assert!(watermark("binlog.000001", 400, &format!("{A}:1-99")) < bare);
    }
}
