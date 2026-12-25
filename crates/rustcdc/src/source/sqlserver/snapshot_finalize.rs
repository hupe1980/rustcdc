use crate::{
    checkpoint::GenericOffset,
    core::{Error, Result},
};

use super::{SqlServerSnapshotCheckpointState, SqlServerSnapshotHandle};

pub(super) async fn checkpoint_sqlserver_snapshot(
    handle: &SqlServerSnapshotHandle,
    checkpoint: &mut dyn crate::checkpoint::Checkpoint,
    committed_event_count: u64,
) -> Result<()> {
    let payload = SqlServerSnapshotCheckpointState {
        snapshot_id: handle.snapshot.snapshot_id.clone(),
        lsn_start: handle.snapshot.lsn_start,
        offset_key: handle.offset_key.clone(),
        current_table: handle.current_table,
        next_chunk_index: handle.next_chunk_index,
        tables: handle
            .tables
            .iter()
            .map(|table| table.snapshot.clone())
            .collect(),
    };
    let offset = GenericOffset::new("sqlserver_snapshot", serde_json::to_vec(&payload)?);
    checkpoint.save(&offset, committed_event_count).await
}

pub(super) async fn finish_sqlserver_snapshot(
    handle: &mut SqlServerSnapshotHandle,
) -> Result<crate::source::SnapshotEnd> {
    if !handle.is_complete() {
        return Err(Error::SourceError(
            "sqlserver snapshot consistency check failed: not all rows were emitted".into(),
        ));
    }

    if handle.transaction_open {
        let client = handle.client.as_ref().ok_or_else(|| {
            Error::StateError(
                "sqlserver snapshot handle is missing an active transaction client".into(),
            )
        })?;
        let mut client = client.lock().await;
        super::query::run_batch(&mut client, "COMMIT TRANSACTION").await?;
        handle.transaction_open = false;
    }

    Ok(crate::source::SnapshotEnd {
        snapshot_end_ts: crate::source::helpers::now_millis(),
    })
}
