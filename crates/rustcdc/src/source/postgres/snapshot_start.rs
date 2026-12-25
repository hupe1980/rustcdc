use super::pg_error::PgError;
use std::sync::Arc;

use tokio_postgres::Client;

use crate::{
    core::{Error, Offset, Result},
    source::{SnapshotHandle, Source},
};

use super::{
    PostgresConnection, PostgresSnapshot, PostgresSnapshotHandle, TableSnapshot,
    TableSnapshotState, now_millis, parse_table_reference, qualified_table_name,
    query_primary_key_columns_and_types, query_slot_confirmed_lsn,
};

pub(super) async fn start_postgres_snapshot_internal(
    connection: &mut PostgresConnection,
    tables: &[&str],
) -> Result<PostgresSnapshotHandle> {
    if tables.is_empty() {
        return Err(Error::ConfigError(
            "postgres snapshot requires at least one table".into(),
        ));
    }

    let client = connected_client(connection).await?;
    // A snapshot abandoned on this connection leaves its transaction open, and this one would
    // then read from that older point in time. Outside a transaction this only warns.
    client
        .batch_execute("ROLLBACK")
        .await
        .map_err(PgError::from)
        .map_err(|error| {
            Error::SourceError(format!("failed to reset the postgres session: {error}"))
        })?;

    // Read before the snapshot is taken, and from the slot, which holds every change that is not
    // confirmed. The WAL head will not do, even read with the snapshot: a transaction's commit
    // record is written before the transaction becomes visible — under synchronous replication,
    // long before — so the head can be past a commit the snapshot does not see.
    let slot_name = connection.config.replication_slot_name.clone();
    let watermark = query_slot_confirmed_lsn(&client, &slot_name).await?;

    // Every reader transaction, the first and any reopened after a failed chunk, imports the
    // snapshot the anchor exports.
    let mut anchor = match SnapshotAnchor::open(connection).await {
        Ok(anchor) => Some(anchor),
        Err(error) => {
            tracing::warn!(
                target: "rustcdc::source::postgres",
                error = %error,
                "postgres snapshot: no anchor connection; the snapshot reads from one point in \
                 time only until a chunk fails, after which a row written since it began may \
                 arrive both as a snapshot read and as a stream change",
            );
            None
        }
    };
    begin_snapshot_transaction(&client, &mut anchor).await?;

    let start_ts = now_millis();
    let setup_result = build_snapshot_setup(&client, tables, start_ts).await;

    let (snapshot, states) = match setup_result {
        Ok(value) => value,
        Err(error) => {
            let _ = client.batch_execute("ROLLBACK").await;
            return Err(error);
        }
    };

    let mut handle = PostgresSnapshotHandle::new(
        connection.source_type().to_string(),
        snapshot,
        states,
        Some(client),
        true,
        watermark,
    )?;
    handle.slot_name = Some(slot_name);
    handle.anchor = anchor;

    {
        let mut state = connection.state.lock().await;
        state.snapshot_watermark = Some(handle.snapshot_watermark);
        state.slot_created = false;
    }

    Ok(handle)
}

async fn connected_client(connection: &PostgresConnection) -> Result<Arc<Client>> {
    connection.state.lock().await.client.clone().ok_or_else(|| {
        Error::StateError("postgres connection must be established before snapshot".into())
    })
}

pub(super) async fn start_postgres_snapshot_from_checkpoint(
    connection: &mut PostgresConnection,
    tables: &[&str],
    resume_from: Option<&dyn Offset>,
) -> Result<Box<dyn SnapshotHandle>> {
    if let Some(offset) = resume_from
        && offset.source_type() != "postgres_snapshot"
    {
        return Err(Error::CheckpointError(format!(
            "cannot resume postgres snapshot from source type '{}'",
            offset.source_type()
        )));
    }

    if let Some(offset) = resume_from {
        // Before the remaining tables are read, not at the handoff after them.
        let state: super::state::SnapshotCheckpointState =
            crate::source::snapshot_offset::decode_snapshot_checkpoint(
                &offset.encode()?,
                "postgres",
            )?;
        let client = connected_client(connection).await?;
        super::stream_start::refuse_missing_history(connection, &client, state.snapshot_watermark)
            .await?;
    }
    let mut handle = start_postgres_snapshot_internal(connection, tables).await?;

    if let Some(offset) = resume_from {
        handle = handle.resume_from_checkpoint_payload(&offset.encode()?)?;
        let mut state = connection.state.lock().await;
        state.snapshot_watermark = Some(handle.snapshot_watermark);
    }

    Ok(Box::new(handle))
}

async fn build_snapshot_setup(
    client: &Arc<Client>,
    tables: &[&str],
    start_ts: u64,
) -> Result<(PostgresSnapshot, Vec<TableSnapshotState>)> {
    let snapshot_id: String = client
        .query_one("SELECT txid_current_snapshot()::text", &[])
        .await
        .map(|row| row.get(0))
        .unwrap_or_else(|_| format!("pg-snapshot-{start_ts}-{}", tables.len()));
    let mut states = Vec::with_capacity(tables.len());

    for table in tables {
        let (schema, name) = parse_table_reference(table)?;
        let (pk_columns, pk_types) =
            query_primary_key_columns_and_types(client, &schema, &name).await?;
        // The same projection the stream uses, so one table is described identically in
        // both phases. A snapshot has no publication to enumerate — a snapshot-only
        // deployment need not have one — so this reads per table rather than per
        // publication.
        let catalog_columns =
            super::query::query_table_column_types(client, &schema, &name).await?;
        if pk_columns.is_empty() {
            return Err(Error::ConfigError(format!(
                "postgres snapshot requires a primary key for resumable table '{schema}.{name}'"
            )));
        }
        let total_rows_query = format!(
            "SELECT COUNT(*)::BIGINT FROM {}",
            qualified_table_name(&schema, &name)
        );
        let total_rows = client
            .query_one(&total_rows_query, &[])
            .await
            .map_err(PgError::from)
            .map_err(|error| {
                Error::SourceError(format!(
                    "failed counting rows for table '{schema}.{name}': {error}"
                ))
            })?
            .get::<usize, i64>(0);

        states.push(TableSnapshotState {
            snapshot: TableSnapshot {
                table: super::parser::table_reference(&schema, &name),
                total_rows: u64::try_from(total_rows).map_err(|_| {
                    Error::SourceError(format!(
                        "negative row count returned for table '{schema}.{name}'"
                    ))
                })?,
                rows_processed: 0,
                cursor_position: None,
                is_complete: total_rows == 0,
            },
            rows: Vec::new(),
            next_row: 0,
            live_query: true,
            catalog_columns,
            shape: None,
            primary_key_columns: pk_columns,
            primary_key_types: pk_types,
        });
    }

    let mut snapshot = PostgresSnapshot {
        tables: states.iter().map(|state| state.snapshot.clone()).collect(),
        snapshot_id,
        snapshot_start_ts: start_ts,
        snapshot_end_ts: 0,
    };
    if states.iter().all(|state| state.snapshot.is_complete) {
        snapshot.snapshot_end_ts = start_ts;
    }

    Ok((snapshot, states))
}

/// The connection holding a snapshot open for the snapshot's readers to import.
///
/// Its transaction exports the snapshot and does nothing else, so it cannot fail part-way the way
/// a reader can. Dropping it closes the connection, which ends the transaction.
pub(super) struct SnapshotAnchor {
    _client: Client,
    task: tokio::task::JoinHandle<()>,
    snapshot_id: String,
}

impl SnapshotAnchor {
    async fn open(connection: &PostgresConnection) -> Result<Self> {
        let (client, task) = connection.open_client().await?;
        let anchor = async {
            client
                .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .await
                .map_err(PgError::from)?;
            let row = client
                .query_one("SELECT pg_export_snapshot()", &[])
                .await
                .map_err(PgError::from)?;
            Ok::<_, PgError>(row.get::<_, String>(0))
        }
        .await;
        let snapshot_id = match anchor {
            Ok(snapshot_id) => snapshot_id,
            Err(error) => {
                task.abort();
                return Err(Error::SourceError(format!(
                    "failed to export a postgres snapshot: {error}"
                )));
            }
        };
        // Interpolated into `SET TRANSACTION SNAPSHOT`, which takes no parameter.
        if snapshot_id.is_empty()
            || !snapshot_id
                .chars()
                .all(|c| c.is_ascii_hexdigit() || c == '-')
        {
            task.abort();
            return Err(Error::SourceError(format!(
                "postgres exported an unexpected snapshot id '{snapshot_id}'"
            )));
        }
        Ok(Self {
            _client: client,
            task,
            snapshot_id,
        })
    }
}

impl Drop for SnapshotAnchor {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Begin a reader transaction on the anchor's snapshot, or on a fresh one when there is no anchor
/// or it is gone — in which case the anchor is dropped and the WARN says what that costs.
pub(super) async fn begin_snapshot_transaction(
    client: &Client,
    anchor: &mut Option<SnapshotAnchor>,
) -> Result<()> {
    let begin = |error: tokio_postgres::Error| {
        Error::SourceError(format!(
            "failed to begin postgres snapshot transaction: {}",
            PgError::from(error)
        ))
    };
    client
        .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await
        .map_err(begin)?;
    let Some(held) = anchor.as_ref() else {
        return Ok(());
    };
    let import = format!("SET TRANSACTION SNAPSHOT '{}'", held.snapshot_id);
    if let Err(error) = client.batch_execute(&import).await {
        tracing::warn!(
            target: "rustcdc::source::postgres",
            error = %PgError::from(error),
            "postgres snapshot: its anchor connection is gone; continuing in a new transaction, so \
             the rest of this snapshot reads a later point in time and a row written since it \
             began may arrive both as a snapshot read and as a stream change",
        );
        *anchor = None;
        let _ = client.batch_execute("ROLLBACK").await;
        client
            .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .map_err(begin)?;
    }
    Ok(())
}
