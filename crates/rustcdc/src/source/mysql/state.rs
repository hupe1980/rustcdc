use super::connections::MysqlConnections;
use serde::{Deserialize, Serialize};

use super::gtid::GtidSet;
use crate::{checkpoint::binlog_sequence, ddl_capture::CapturedDdl};

#[derive(Default)]
pub(super) struct ConnectionState {
    pub(super) pool: Option<MysqlConnections>,
}

#[derive(Debug, Clone)]
pub(super) struct TableSnapshotState {
    pub(super) snapshot: super::TableSnapshot,
    pub(super) primary_key_columns: Vec<String>,
    /// Schema (database) the table was resolved under, and the bare table name.
    ///
    /// Carrying both halves lets snapshot and streaming emit one identity. With
    /// `schema: None` and the *configured* table string, one physical table would be
    /// `"app.users"` during the snapshot and `"users"` with `schema: Some("app")` during
    /// streaming — a router configured for one would silently receive nothing from the
    /// other phase.
    pub(super) schema_name: String,
    /// The bare table name, without the schema qualifier.
    pub(super) bare_table: String,
    /// The table's declared columns, read from `information_schema` at snapshot start.
    pub(super) catalog_columns: Vec<crate::source::schema_catalog::CatalogColumn>,
    /// The shape the snapshot's rows carry, built from `catalog_columns` before the table's
    /// first chunk. `None` when the catalogue read nothing.
    pub(super) shape: Option<std::sync::Arc<crate::RowShape>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct SnapshotCheckpointState {
    pub(super) snapshot_id: String,
    pub(super) snapshot_start_ts: u64,
    pub(super) binlog_file: String,
    pub(super) binlog_pos: u64,
    pub(super) gtid: String,
    /// The secret behind this snapshot's row offsets. Never published.
    pub(super) offset_key: crate::source::SnapshotOffsetKey,
    pub(super) current_table: usize,
    pub(super) next_chunk_index: u32,
    pub(super) tables: Vec<super::TableSnapshot>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StreamState {
    Starting,
    Streaming,
    Stopped,
}

/// Watermark pair describing the binlog positions at snapshot start and stream start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MysqlHandoff {
    pub(super) snapshot_binlog_file: String,
    pub(super) snapshot_binlog_pos: u64,
    pub(super) snapshot_gtid: String,
    pub(super) stream_start_binlog_file: String,
    pub(super) stream_start_binlog_pos: u64,
    pub(super) stream_start_gtid: String,
}

impl MysqlHandoff {
    /// Whether the stream starts at or before the snapshot's view, so that nothing falls between.
    ///
    /// By executed set when both have one: file and position belong to one server, and mean
    /// nothing after a failover between a snapshot's checkpoint and its resume.
    pub(super) fn has_no_gap(&self) -> bool {
        if let (Ok(stream), Ok(snapshot)) = (
            GtidSet::parse(&self.stream_start_gtid),
            GtidSet::parse(&self.snapshot_gtid),
        ) && !stream.is_empty()
            && !snapshot.is_empty()
        {
            return stream.is_subset_of(&snapshot);
        }
        compare_binlog_position(
            &self.stream_start_binlog_file,
            self.stream_start_binlog_pos,
            &self.snapshot_binlog_file,
            self.snapshot_binlog_pos,
        )
        .is_le()
    }
}

/// Order two binlog positions as the server does: by file sequence number, then position. A
/// name without a sequence number falls back to its text.
pub(super) fn compare_binlog_position(
    file_a: &str,
    pos_a: u64,
    file_b: &str,
    pos_b: u64,
) -> std::cmp::Ordering {
    let by_file = match (binlog_sequence(file_a), binlog_sequence(file_b)) {
        (Some(a), Some(b)) => a.cmp(&b),
        _ => file_a.cmp(file_b),
    };
    by_file.then(pos_a.cmp(&pos_b))
}

#[derive(Debug, Clone)]
pub(super) struct MysqlStream {
    pub(super) binlog_file: String,
    pub(super) binlog_pos: u64,
    /// Every transaction ended so far. The open one's GTID joins it at its end, so a position
    /// taken mid-transaction does not claim it.
    pub(super) executed: GtidSet,
    /// Whether `executed` is complete, and so worth keeping up to date.
    pub(super) tracks_gtids: bool,
    pub(super) stream_state: StreamState,
}

#[derive(Debug, Clone)]
pub(super) struct MysqlRowChange {
    pub(super) schema: Option<String>,
    pub(super) table: String,
    pub(super) before: Option<serde_json::Value>,
    pub(super) after: Option<serde_json::Value>,
    /// The table map the row was written under: its key, and what a catalogue shape must
    /// agree with before the row may carry it.
    pub(super) table_map: std::sync::Arc<super::row_shape::TableMapColumns>,
}

#[derive(Debug, Clone)]
pub(super) enum MysqlBinlogMessage {
    Begin {
        tx_id: u64,
        timestamp_ms: u64,
        /// Where its first event begins. A file opens with events of its own, so this is not
        /// always where the transaction before it ended. It is the server's own
        /// position, whatever the session started reading at.
        binlog_pos: u64,
    },
    WriteRows(MysqlRowChange),
    UpdateRows(MysqlRowChange),
    DeleteRows(MysqlRowChange),
    /// The open transaction ended and its changes stand.
    Commit {
        tx_id: u64,
        timestamp_ms: u64,
        binlog_file: String,
        binlog_pos: u64,
    },
    /// The open transaction ended and its changes do not stand.
    Rollback {
        tx_id: u64,
        timestamp_ms: u64,
        binlog_file: String,
        binlog_pos: u64,
    },
    /// The open transaction ended in `XA PREPARE`: whether its changes stand is decided by a
    /// later `XA COMMIT` or `XA ROLLBACK`.
    XaPrepare {
        tx_id: u64,
        timestamp_ms: u64,
        binlog_file: String,
        binlog_pos: u64,
    },
    Rotate {
        binlog_file: String,
        binlog_pos: u64,
        /// Whose binlog the file is: positions in it mean nothing on another server. The
        /// `server_id` and, on MySQL, the `server_uuid`, which a server rebuilt from a backup
        /// has anew.
        server: String,
    },
    Gtid {
        gtid: String,
    },
    /// A DDL statement of the open transaction. The binlog holds one that commits on its own
    /// without `BEGIN`; the provider brackets it, so every change belongs to a transaction.
    Ddl {
        captured: CapturedDdl,
    },
    /// A `TRUNCATE` statement of the open transaction, bracketed like [`Self::Ddl`].
    Truncate {
        schema: Option<String>,
        table: String,
    },
}

impl MysqlBinlogMessage {
    pub(super) fn is_row(&self) -> bool {
        matches!(
            self,
            Self::WriteRows(_) | Self::UpdateRows(_) | Self::DeleteRows(_)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cmp::Ordering;

    #[test]
    fn binlog_files_order_by_number_across_the_seven_digit_rollover() {
        let compare = |a, b| compare_binlog_position(a, 4, b, 9);
        assert_eq!(compare("binlog.999999", "binlog.1000000"), Ordering::Less);
        assert_eq!(
            compare("binlog.1000000", "binlog.999999"),
            Ordering::Greater
        );
        assert_eq!(compare("binlog.000001", "binlog.000001"), Ordering::Less);
    }

    #[test]
    fn a_handoff_with_executed_sets_is_judged_by_them() {
        let mut handoff = MysqlHandoff {
            snapshot_binlog_file: "binlog.000002".into(),
            snapshot_binlog_pos: 100,
            snapshot_gtid: "uuid:1-5".into(),
            // Another server's coordinate: later as text, earlier in fact.
            stream_start_binlog_file: "binlog.000009".into(),
            stream_start_binlog_pos: 4,
            stream_start_gtid: "uuid:1-5".into(),
        };
        assert!(handoff.has_no_gap());
        handoff.stream_start_gtid = "uuid:1-6".into();
        assert!(!handoff.has_no_gap());
        handoff.stream_start_gtid = String::new();
        assert!(
            !handoff.has_no_gap(),
            "without sets, the coordinate decides"
        );
    }
}
