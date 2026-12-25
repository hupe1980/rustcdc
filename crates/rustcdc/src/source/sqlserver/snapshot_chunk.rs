use crate::core::{
    BeforeImage, EVENT_ENVELOPE_VERSION, Event, Operation, Result, SnapshotMetadata, SourceMetadata,
};
use crate::source::helpers::now_millis;
use crate::source::schema_catalog::row_shape_from_catalog;

use super::SqlServerSnapshotHandle;

pub(super) async fn next_sqlserver_snapshot_chunk(
    handle: &mut SqlServerSnapshotHandle,
    chunk_size: usize,
) -> Result<Vec<Event>> {
    if handle.is_complete() {
        return Ok(Vec::new());
    }

    let requested = if chunk_size == 0 { 1000 } else { chunk_size };
    let mut events = Vec::with_capacity(requested);

    while events.len() < requested && handle.current_table < handle.tables.len() {
        let table_index = handle.current_table;
        let (schema_name, cursor, primary_key_columns, table_name_only, is_complete) = {
            let state = &handle.tables[table_index];
            (
                state.schema.clone(),
                state.snapshot.cursor_position.clone(),
                state.primary_key_columns.clone(),
                state.table.clone(),
                state.snapshot.is_complete,
            )
        };

        if is_complete {
            handle.current_table += 1;
            continue;
        }

        if handle.tables[table_index].shape.is_none() {
            let state = &handle.tables[table_index];
            let shape = row_shape_from_catalog(
                &schema_name,
                &table_name_only,
                &state.catalog_columns,
                &primary_key_columns,
            );
            handle.tables[table_index].shape = shape;
        }

        let remaining = requested - events.len();
        // One more than wanted tells whether the table goes on. The count taken at the start
        // does not: rows come and go under a resumed snapshot, or one without a view.
        let mut rows = handle
            .row_fetcher
            .fetch_keyset_rows(
                &handle.tables[table_index],
                cursor.as_deref(),
                remaining + 1,
            )
            .await?;
        let table_ends = rows.len() <= remaining;
        rows.truncate(remaining);

        let offset_key = handle.offset_key.clone();
        let snapshot_id = handle.snapshot.snapshot_id.clone();
        let row_offset =
            |key: &str| offset_key.row_offset(&snapshot_id, &schema_name, &table_name_only, key);
        for (cursor_json, row_json) in rows {
            {
                let state = &mut handle.tables[table_index];
                state.snapshot.rows_processed = state.snapshot.rows_processed.saturating_add(1);
                state.snapshot.cursor_position = Some(cursor_json.clone());
            }
            let ts = now_millis();

            events.push(Event {
                before: BeforeImage::Unavailable,
                after: Some(row_json),
                op: Operation::Read,
                source: SourceMetadata {
                    source_name: "sqlserver".into(),
                    offset: row_offset(&cursor_json),
                    timestamp: ts,
                },
                ts,
                schema: Some(schema_name.clone()),
                table: table_name_only.clone(),
                primary_key: if primary_key_columns.is_empty() {
                    None
                } else {
                    Some(primary_key_columns.clone())
                },
                snapshot: Some(SnapshotMetadata {
                    snapshot_id: handle.snapshot.snapshot_id.clone(),
                    chunk_index: handle.next_chunk_index,
                    is_last_chunk: false,
                }),
                transaction: None,
                envelope_version: EVENT_ENVELOPE_VERSION,
                shape: handle.tables[table_index].shape.clone(),
                unavailable_columns: Vec::new(),
            });
        }

        if table_ends {
            handle.tables[table_index].snapshot.is_complete = true;
            handle.current_table += 1;
        }
    }

    if !events.is_empty() {
        if handle.is_complete()
            && let Some(last) = events.last_mut()
            && let Some(snapshot) = last.snapshot.as_mut()
        {
            snapshot.is_last_chunk = true;
        }
        handle.next_chunk_index = handle.next_chunk_index.saturating_add(1);
    }

    handle.sync_snapshot_tables();
    Ok(events)
}
