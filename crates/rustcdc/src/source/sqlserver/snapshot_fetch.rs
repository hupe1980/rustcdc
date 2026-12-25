use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::Mutex;

use crate::core::{Error, Result};

use super::{
    SqlClient, TableSnapshotState,
    parser::{build_snapshot_fetch_sql, decode_cursor, decode_row_json},
    qualified_table_name,
};

#[async_trait]
pub(super) trait SqlServerSnapshotRowFetcher: Send + Sync {
    async fn fetch_keyset_rows(
        &self,
        table: &TableSnapshotState,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, serde_json::Value)>>;
}

pub(super) struct DisconnectedSqlServerSnapshotRowFetcher;

#[async_trait]
impl SqlServerSnapshotRowFetcher for DisconnectedSqlServerSnapshotRowFetcher {
    async fn fetch_keyset_rows(
        &self,
        _table: &TableSnapshotState,
        _cursor: Option<&str>,
        _limit: usize,
    ) -> Result<Vec<(String, serde_json::Value)>> {
        Err(Error::StateError(
            "sqlserver snapshot handle is missing an active row fetcher".into(),
        ))
    }
}

pub(super) struct LiveSqlServerSnapshotRowFetcher {
    pub(super) client: Arc<Mutex<SqlClient>>,
}

#[async_trait]
impl SqlServerSnapshotRowFetcher for LiveSqlServerSnapshotRowFetcher {
    async fn fetch_keyset_rows(
        &self,
        table: &TableSnapshotState,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, serde_json::Value)>> {
        if table.primary_key_columns.is_empty() {
            return Err(Error::SourceError(format!(
                "sqlserver snapshot requires a PRIMARY KEY for keyset pagination: {}.{}",
                table.schema, table.table
            )));
        }

        let mut client = self.client.lock().await;
        let table_ref = qualified_table_name(&table.schema, &table.table);

        let cursor = cursor
            .map(|cursor| decode_cursor(cursor, table.keys.len()))
            .transpose()?;
        let sql = build_snapshot_fetch_sql(
            &table_ref,
            &table.keys,
            &table.column_names,
            cursor.is_some(),
            None,
        );

        let limit_value = i64::try_from(limit).map_err(|_| {
            Error::SourceError(format!(
                "sqlserver snapshot chunk size exceeds i64: {limit}"
            ))
        })?;

        let mut query = tiberius::Query::new(sql);
        for value in cursor.into_iter().flatten() {
            query.bind(value);
        }
        query.bind(limit_value);

        let rows = query
            .query(&mut *client)
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "sqlserver snapshot query failed for table '{}.{}': {error}",
                    table.schema, table.table
                ))
            })?
            .into_first_result()
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "sqlserver snapshot decode failed for table '{}.{}': {error}",
                    table.schema, table.table
                ))
            })?;

        let mut decoded = Vec::with_capacity(rows.len());
        for row in rows {
            let cursor_json = row
                .get::<&str, _>(0)
                .map(ToOwned::to_owned)
                .ok_or_else(|| {
                    Error::SourceError(format!(
                        "sqlserver snapshot row missing cursor_json for table '{}.{}'",
                        table.schema, table.table
                    ))
                })?;
            let row_json = row
                .get::<&str, _>(1)
                .map(ToOwned::to_owned)
                .ok_or_else(|| {
                    Error::SourceError(format!(
                        "sqlserver snapshot row missing row_json for table '{}.{}'",
                        table.schema, table.table
                    ))
                })?;
            let parsed_row = decode_row_json(&row_json, &table.column_names).map_err(|error| {
                Error::SerializationError(format!(
                    "sqlserver snapshot JSON parse failed for table '{}.{}': {error}",
                    table.schema, table.table
                ))
            })?;
            decoded.push((cursor_json, parsed_row));
        }

        Ok(decoded)
    }
}
