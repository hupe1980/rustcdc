use crate::{
    core::{Error, Offset, Result},
    source::{Source, StreamHandle},
};

use super::{
    CaptureInstanceMeta, SqlServerCdcCursor, SqlServerConnection, SqlServerSourceConfig,
    SqlServerStream, SqlServerStreamHandle, lsn_bytes_to_hex, lsn_hex_to_bytes,
    parser::{lsn_from_source_offset, sqlserver_cursor_from_offset_bytes},
    query, stream_start_after_snapshot,
};

/// Whether cleanup has removed changes of a capture instance that a stream resuming at
/// `resume` was owed.
///
/// An instance whose oldest change (`floor`) is past `resume` either lost what lay between, or
/// did not exist yet. SQL Server moves the one endpoint it keeps, so the instance's creation
/// tells: `before` and `after` are the last commit before it and the first one well after it,
/// as far as the retained log times know. An unknown `before` means they were purged as well.
fn lost_changes(
    resume: [u8; 10],
    floor: [u8; 10],
    before: Option<[u8; 10]>,
    after: Option<[u8; 10]>,
) -> bool {
    floor > resume && (before.is_none() || after.is_some_and(|after| floor > after))
}

/// Refuse to resume at `resume` when an instance lost changes since.
///
/// Per instance: cleanup of one table must not hide behind another that still has its history.
async fn check_retention(
    config: &SqlServerSourceConfig,
    metas: &[CaptureInstanceMeta],
    resume: [u8; 10],
) -> Result<()> {
    let mut client = query::connect_client(config).await?;
    for meta in metas.iter().filter(|meta| meta.capture_floor > resume) {
        let fail = |error: String| {
            Error::SourceError(format!(
                "sqlserver retention query failed for capture instance '{}': {error}",
                meta.capture_instance
            ))
        };
        // Ten seconds, because the enabling transaction commits after its create date.
        let row = client
            .query(
                "SELECT sys.fn_varbintohexstr(sys.fn_cdc_map_time_to_lsn( \
                            'largest less than', create_date)), \
                        sys.fn_varbintohexstr(sys.fn_cdc_map_time_to_lsn( \
                            'smallest greater than or equal', DATEADD(SECOND, 10, create_date))) \
                 FROM cdc.change_tables WHERE capture_instance = @P1",
                &[&meta.capture_instance],
            )
            .await
            .map_err(|error| fail(error.to_string()))?
            .into_row()
            .await
            .map_err(|error| fail(error.to_string()))?
            .ok_or_else(|| fail("the instance is gone".into()))?;
        let lsn = |index: usize| {
            row.get::<&str, _>(index)
                .filter(|hex| !hex.is_empty())
                .map(lsn_hex_to_bytes)
                .transpose()
        };
        if lost_changes(resume, meta.capture_floor, lsn(0)?, lsn(1)?) {
            return Err(Error::Unrecoverable(format!(
                "sqlserver CDC cleanup removed changes of '{}.{}' this stream has not read: the \
                 checkpoint is at {}, and capture instance '{}' retains changes from {} on. \
                 Snapshot the table again and start from a fresh checkpoint. Raise the CDC \
                 retention above the longest outage to expect",
                meta.schema,
                meta.table,
                lsn_bytes_to_hex(&resume),
                meta.capture_instance,
                lsn_bytes_to_hex(&meta.capture_floor)
            )));
        }
    }
    Ok(())
}

pub(super) async fn start_sqlserver_stream(
    connection: &mut SqlServerConnection,
    resume_from: Option<&dyn Offset>,
) -> Result<Box<dyn StreamHandle>> {
    connection.ensure_connected().await?;

    let metas = connection.load_capture_metas().await?;
    let lsn_end = query::max_lsn(&mut query::connect_client(&connection.config).await?).await?;

    // A checkpoint offset is either a bare `"{lsn}"`, the first LSN not read, or
    // `"{lsn}:{command}:{seqval}:{op}"`, the last change delivered.
    let mut delivered_through: Option<SqlServerCdcCursor> = None;
    let resume = if let Some(offset) = resume_from {
        if offset.source_type() != connection.source_type() {
            return Err(Error::CheckpointError(format!(
                "cannot resume sqlserver stream from source type '{}'",
                offset.source_type()
            )));
        }
        let position = sqlserver_cursor_from_offset_bytes(&offset.encode()?)?;
        delivered_through = SqlServerCdcCursor::decode(&position);
        Some(lsn_from_source_offset(&position).ok_or_else(|| {
            Error::CheckpointError(format!("invalid sqlserver checkpoint offset: {position}"))
        })?)
    } else {
        let snapshot_lsn_start = connection.state.lock().await.snapshot_lsn_start;
        snapshot_lsn_start.as_ref().map(stream_start_after_snapshot)
    };
    // Zero: nothing had been harvested yet, so whatever there is now is new.
    let lsn_start = match resume.filter(|resume| *resume != [0; 10]) {
        Some(resume) => {
            check_retention(&connection.config, &metas, resume).await?;
            resume
        }
        None => metas
            .iter()
            .map(|meta| meta.capture_floor)
            .min()
            .ok_or_else(|| {
                Error::SourceError("sqlserver could not determine CDC minimum LSN".into())
            })?,
    };

    connection.state.lock().await.stream_lsn_start = Some(lsn_start);

    let stream = SqlServerStream {
        lsn_start,
        // Below the start when nothing was harvested since: an empty window, which keeps it.
        lsn_end,
        change_tables: metas
            .iter()
            .map(|meta| meta.capture_instance.clone())
            .collect(),
        poll_interval_ms: connection.stream_poll_interval_ms,
        cursor: None,
        pending_cursor: None,
        delivered_through,
    };

    Ok(Box::new(SqlServerStreamHandle {
        config: connection.config.clone(),
        stream,
        metas,
        events_polled: 0,
        max_events_per_poll: connection.max_events_per_poll,
        database_identity: query::database_identity(
            &mut query::connect_client(&connection.config).await?,
        )
        .await,
        pending_update_befores: ahash::AHashMap::new(),
        open_transaction: None,
        window_buffer: Vec::new(),
    }))
}

#[cfg(test)]
mod tests {
    use super::lost_changes;

    fn lsn(tail: u8) -> [u8; 10] {
        let mut bytes = [0u8; 10];
        bytes[9] = tail;
        bytes
    }

    #[test]
    fn a_later_floor_is_a_loss_unless_the_instance_is_new() {
        let lost = |resume, floor, before: Option<u8>, after: Option<u8>| {
            lost_changes(lsn(resume), lsn(floor), before.map(lsn), after.map(lsn))
        };
        assert!(
            !lost(50, 40, None, None),
            "its history reaches the checkpoint"
        );
        assert!(
            !lost(50, 60, Some(55), Some(62)),
            "enabled after the checkpoint"
        );
        assert!(!lost(50, 60, Some(49), None), "enabled last, nothing since");
        assert!(
            lost(50, 60, Some(10), Some(12)),
            "old, and purged past the checkpoint"
        );
        assert!(lost(50, 80, Some(55), Some(62)), "new, and purged since");
        assert!(
            lost(50, 60, None, Some(60)),
            "even the commit times are purged"
        );
    }
}
