use mysql_async::prelude::Queryable;

use crate::{
    core::{Error, Result},
    source::helpers::now_millis,
};

use super::{
    MysqlSnapshot, TableSnapshot,
    parser::{mysql_qualified_table_name, split_table_reference},
    state::TableSnapshotState,
    stream_start::{BinlogStatus, binlog_status},
};

/// How long the snapshot waits for writers of its tables to finish.
const LOCK_WAIT_SECS: u32 = 30;

/// Open the snapshot's view and read the binlog coordinate it corresponds to.
///
/// The two are separate statements, and a transaction that commits between them is in
/// neither the view nor the stream. `File`/`Position` also advance before the engine commit,
/// so reading them first does not help. `locker` therefore holds a read lock on the tables
/// across both: it waits for transactions that wrote them, prepared XA ones included, and
/// admits no new ones. Unlike `FLUSH TABLES WITH READ LOCK` it needs no global privilege and
/// blocks no other table.
async fn open_view(
    connection: &mut mysql_async::Conn,
    locker: &mut mysql_async::Conn,
    tables: &[String],
) -> Result<BinlogStatus> {
    let locks = tables
        .iter()
        .map(|table| format!("{table} READ"))
        .collect::<Vec<_>>()
        .join(", ");
    locker
        .query_drop(format!("SET SESSION lock_wait_timeout = {LOCK_WAIT_SECS}"))
        .await
        .map_err(|error| {
            Error::SourceError(format!(
                "failed to bound the mysql snapshot lock wait: {error}"
            ))
        })?;
    locker
        .query_drop(format!("LOCK TABLES {locks}"))
        .await
        .map_err(|error| {
            Error::SourceError(format!(
                "failed to lock the snapshot tables for reading: {error}. The snapshot holds the \
                 lock only while it opens its view and reads the binlog position. It needs the \
                 LOCK TABLES privilege on these tables, and gives up after {LOCK_WAIT_SECS} s if \
                 a transaction that wrote them stays open; a prepared XA transaction does until \
                 XA COMMIT or XA ROLLBACK (see XA RECOVER)"
            ))
        })?;

    // The view needs REPEATABLE READ: at any lower level WITH CONSISTENT SNAPSHOT is ignored.
    for statement in [
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "START TRANSACTION WITH CONSISTENT SNAPSHOT",
    ] {
        connection.query_drop(statement).await.map_err(|error| {
            Error::SourceError(format!(
                "failed to start mysql snapshot transaction: {error}"
            ))
        })?;
    }
    binlog_status(connection).await
}

/// `locker` is dropped, and its locks with it, before any row is read.
pub(super) async fn begin_snapshot_and_collect_table_states(
    connection: &mut mysql_async::Conn,
    mut locker: mysql_async::Conn,
    tables: &[&str],
    default_database: &str,
) -> Result<(MysqlSnapshot, Vec<TableSnapshotState>)> {
    let start_ts = now_millis();
    let qualified = tables
        .iter()
        .map(|table| {
            let (schema, name) = split_table_reference(table)?;
            Ok(mysql_qualified_table_name(
                Some(schema.as_deref().unwrap_or(default_database)),
                &name,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let status = open_view(connection, &mut locker, &qualified).await;
    // Closing the session releases the lock whatever happened above.
    let _ = locker.disconnect().await;
    let BinlogStatus {
        file: binlog_file,
        position: binlog_pos,
        executed_gtids: gtid,
    } = status?;

    let mut states = Vec::with_capacity(tables.len());
    for (table, table_ref) in tables.iter().zip(&qualified) {
        let (schema_name, table_name) = split_table_reference(table)?;
        let table_schema = schema_name.unwrap_or_else(|| default_database.to_string());

        let primary_key_columns: Vec<String> = connection
            .exec(
                "SELECT COLUMN_NAME \
                 FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE \
                 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND CONSTRAINT_NAME = 'PRIMARY' \
                 ORDER BY ORDINAL_POSITION",
                (&table_schema, &table_name),
            )
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "failed to query mysql primary key metadata for '{}': {error}",
                    table
                ))
            })?;

        if primary_key_columns.is_empty() {
            return Err(Error::SourceError(format!(
                "mysql snapshot requires PRIMARY KEY columns for table '{table}'"
            )));
        }

        // Names and declared types in one read. The names drive the snapshot projection;
        // the types go into the shape every row carries, because a snapshot row's values are
        // text like every other event's.
        let catalog_rows: Vec<(String, String, String)> = connection
            .exec(
                "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE \
                 FROM INFORMATION_SCHEMA.COLUMNS \
                 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? \
                 ORDER BY ORDINAL_POSITION",
                (&table_schema, &table_name),
            )
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "failed to query mysql column metadata for '{}': {error}",
                    table
                ))
            })?;

        let catalog_columns: Vec<crate::source::schema_catalog::CatalogColumn> = catalog_rows
            .iter()
            .map(
                |(name, column_type, is_nullable)| crate::source::schema_catalog::CatalogColumn {
                    name: name.clone(),
                    data_type: column_type.clone(),
                    nullable: is_nullable.eq_ignore_ascii_case("YES"),
                },
            )
            .collect();
        let all_columns: Vec<String> = catalog_rows.into_iter().map(|(name, _, _)| name).collect();

        if all_columns.is_empty() {
            return Err(Error::SourceError(format!(
                "mysql snapshot table '{table}' has no columns"
            )));
        }

        let total_rows_query = format!("SELECT COUNT(*) FROM {table_ref}");
        let total_rows: i64 = connection
            .query_first(&total_rows_query)
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "failed counting rows for mysql table '{}': {error}",
                    table
                ))
            })?
            .unwrap_or(0);

        let total_rows = u64::try_from(total_rows).map_err(|_| {
            Error::SourceError(format!(
                "negative row count returned for mysql table '{}'",
                table
            ))
        })?;

        states.push(TableSnapshotState {
            snapshot: TableSnapshot {
                table: (*table).to_string(),
                total_rows,
                rows_processed: 0,
                cursor_position: None,
                is_complete: total_rows == 0,
            },
            primary_key_columns,
            rows: Vec::new(),
            next_row: 0,
            live_query: true,
            schema_name: table_schema.clone(),
            bare_table: table_name.clone(),
            catalog_columns,
            shape: None,
        });
    }

    let snapshot = MysqlSnapshot {
        tables: states.iter().map(|state| state.snapshot.clone()).collect(),
        snapshot_id: format!("mysql-snapshot-{start_ts}-{}", tables.len()),
        snapshot_start_ts: start_ts,
        binlog_file,
        binlog_pos,
        gtid,
    };

    Ok((snapshot, states))
}
