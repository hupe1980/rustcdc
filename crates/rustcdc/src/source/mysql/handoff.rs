use crate::{
    checkpoint::MysqlOffset,
    core::{Error, Result},
    source::{HandoffResult, SnapshotHandle, helpers::now_millis},
};

use super::state::MysqlHandoff;

/// Finish the snapshot once the stream is known to start at or before its view.
///
/// The snapshot's coordinate is read while its tables are locked against commits, so nothing
/// in the stream is a change the snapshot already holds and there is nothing to deduplicate.
pub(super) async fn mysql_handoff_result(
    snapshot: &mut dyn SnapshotHandle,
    snapshot_wm: MysqlOffset,
    stream_wm: MysqlOffset,
) -> Result<HandoffResult> {
    let handoff = MysqlHandoff {
        snapshot_binlog_file: snapshot_wm.binlog_file,
        snapshot_binlog_pos: snapshot_wm.binlog_pos,
        snapshot_gtid: snapshot_wm.gtid,
        stream_start_binlog_file: stream_wm.binlog_file,
        stream_start_binlog_pos: stream_wm.binlog_pos,
        stream_start_gtid: stream_wm.gtid,
    };
    if !handoff.has_no_gap() {
        return Err(Error::SourceError(format!(
            "mysql handoff invariant violated: stream starts at {}:{} ({}) which is after snapshot watermark {}:{} ({}) - events would be lost",
            handoff.stream_start_binlog_file,
            handoff.stream_start_binlog_pos,
            handoff.stream_start_gtid,
            handoff.snapshot_binlog_file,
            handoff.snapshot_binlog_pos,
            handoff.snapshot_gtid,
        )));
    }

    let snapshot_end = snapshot.finish().await?.snapshot_end_ts;
    Ok(HandoffResult {
        snapshot_end_ts: Some(snapshot_end),
        stream_start_ts: Some(now_millis()),
        overlap_events_dropped: Some(0),
        stream_watermark_gap: None,
    })
}
