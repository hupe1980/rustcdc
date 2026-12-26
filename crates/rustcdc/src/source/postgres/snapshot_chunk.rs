use crate::{
    core::{
        BeforeImage, EVENT_ENVELOPE_VERSION, Event, Operation, Result, SnapshotMetadata,
        SourceMetadata,
    },
    source::helpers::now_millis,
};

use super::{DEFAULT_SNAPSHOT_CHUNK_SIZE, PostgresSnapshotHandle, parse_table_reference};

pub(super) async fn next_postgres_snapshot_chunk(
    handle: &mut PostgresSnapshotHandle,
    chunk_size: usize,
) -> Result<Vec<Event>> {
    if handle.is_complete() {
        if handle.snapshot.snapshot_end_ts == 0 {
            handle.snapshot.snapshot_end_ts = now_millis();
        }
        return Ok(Vec::new());
    }

    reopen_snapshot_transaction_if_aborted(handle).await?;

    let mut events = Vec::new();
    let requested = if chunk_size == 0 {
        DEFAULT_SNAPSHOT_CHUNK_SIZE
    } else {
        chunk_size
    };

    while events.len() < requested && handle.current_table < handle.tables.len() {
        match handle.fetch_rows(requested - events.len()).await {
            Ok(rows) if rows.is_empty() => {
                handle.tables[handle.current_table].snapshot.is_complete = true;
                handle.current_table += 1;
            }
            Ok(rows) => events.extend(record_rows(handle, rows)?),
            Err(error) => {
                abandon_aborted_snapshot_transaction(handle).await;
                // Events already in this chunk have moved their table's cursor. Dropping them
                // with the error would leave that state past rows nobody received, and a retry
                // would never produce them again. Hand them over; the next call meets the error
                // again if it is still there.
                if events.is_empty() {
                    return Err(error);
                }
                tracing::warn!(
                    table = %handle.tables[handle.current_table].snapshot.table,
                    error = %error,
                    delivered = events.len(),
                    "postgres snapshot chunk failed after part of it was read; \
                     delivering that part and retrying the rest on the next chunk"
                );
                break;
            }
        }
    }

    if !events.is_empty() {
        let final_chunk = handle.is_complete();
        if final_chunk
            && let Some(last) = events.last_mut()
            && let Some(snapshot) = last.snapshot.as_mut()
        {
            snapshot.is_last_chunk = true;
        }
        handle.next_chunk_index += 1;
    }
    handle.sync_snapshot_tables();
    if handle.is_complete() {
        handle.snapshot.snapshot_end_ts = now_millis();
    }
    Ok(events)
}

/// Turn rows read from the current table into events, moving its cursor past them.
pub(super) fn record_rows(
    handle: &mut PostgresSnapshotHandle,
    rows: Vec<(Vec<String>, serde_json::Value)>,
) -> Result<Vec<Event>> {
    let table = &mut handle.tables[handle.current_table];
    // The identity the streaming path emits: without the key a snapshot row is a record that
    // compaction and upserts cannot correlate with later updates, and without the schema a router
    // for `public.users` receives no snapshot rows.
    let (schema, name) = parse_table_reference(&table.snapshot.table)?;
    let mut events = Vec::with_capacity(rows.len());
    for (key, row) in rows {
        let cursor = serde_json::to_string(&key)?;
        let now = now_millis();
        events.push(Event {
            before: BeforeImage::Unavailable,
            after: Some(row),
            op: Operation::Read,
            source: SourceMetadata {
                source_name: handle.source_name.clone(),
                offset: handle.offset_key.row_offset(
                    &handle.snapshot.snapshot_id,
                    &schema,
                    &name,
                    &cursor,
                ),
                timestamp: now,
            },
            ts: now,
            schema: Some(schema.clone()),
            table: name.clone(),
            primary_key: Some(table.primary_key_columns.clone()),
            snapshot: Some(SnapshotMetadata {
                snapshot_id: handle.snapshot.snapshot_id.clone(),
                chunk_index: handle.next_chunk_index,
                is_last_chunk: false,
            }),
            transaction: None,
            envelope_version: EVENT_ENVELOPE_VERSION,
            shape: table.shape.clone(),
            unavailable_columns: Vec::new(),
        });
        table.snapshot.rows_processed += 1;
        table.snapshot.cursor_position = Some(cursor);
    }
    handle.emitted_rows += events.len() as u64;
    handle.emitted_in_run += events.len() as u64;
    Ok(events)
}

/// After a failed statement the snapshot's `REPEATABLE READ` transaction is aborted, and
/// every later statement on it fails with `25P02` until it ends. Roll it back and mark it, so
/// the next chunk opens a fresh one rather than retrying into the same abort forever.
async fn abandon_aborted_snapshot_transaction(handle: &mut PostgresSnapshotHandle) {
    if let Some(client) = handle.client.as_ref()
        && handle.transaction_open
    {
        let _ = client.batch_execute("ROLLBACK").await;
        handle.transaction_open = false;
    }
}

/// Reopen the snapshot transaction a failed chunk rolled back, on the original snapshot.
///
/// The anchor keeps the exported snapshot alive, so the reopened transaction reads the same point
/// in time as the one it replaces. Without the anchor it reads a later point; anything that
/// changed after the watermark still reaches the consumer through the stream, which starts there.
async fn reopen_snapshot_transaction_if_aborted(handle: &mut PostgresSnapshotHandle) -> Result<()> {
    let Some(client) = handle.client.clone() else {
        return Ok(());
    };
    if handle.transaction_open {
        return Ok(());
    }
    super::snapshot_start::begin_snapshot_transaction(&client, &mut handle.anchor).await?;
    handle.transaction_open = true;
    Ok(())
}
