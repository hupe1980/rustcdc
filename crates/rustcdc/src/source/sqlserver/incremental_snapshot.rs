//! SQL Server backend for the DBLog incremental snapshot.
//!
//! The watermark algorithm itself lives in
//! [`crate::source::IncrementalSnapshotDriver`]; this module supplies only what is
//! specific to SQL Server: CDC LSNs as the position type, keyset-paginated chunk
//! SELECTs projected through `FOR JSON PATH`, and the
//! [`SqlServerOffset`](crate::checkpoint::SqlServerOffset) encoding that carries the
//! snapshot state inside the checkpoint record.

use ahash::AHashMap;
use async_trait::async_trait;

use crate::{
    core::{Error, Event, Offset, Result},
    source::{
        ChunkRow, IncrementalSnapshotBackend, IncrementalSnapshotConfig, IncrementalSnapshotDriver,
        IncrementalSnapshotState, SnapshotTable, StreamHandle,
    },
};

use super::{
    SqlClient, SqlServerSourceConfig,
    parser::{
        KeyColumn, ProjectedColumn, build_snapshot_fetch_sql, decode_cursor, decode_row_json,
        lsn_bytes_to_hex, lsn_from_source_offset, parse_schema_table, qualified_table_name,
    },
    query::{self, connect_client},
};

/// A [`StreamHandle`] that interleaves SQL Server chunk reads with the live CDC stream.
///
/// Obtain one via `SqlServerConnection::start_incremental_snapshot`.
pub type SqlServerIncrementalSnapshotHandle = IncrementalSnapshotDriver<SqlServerSnapshotBackend>;

/// Build the SQL Server incremental-snapshot handle.
pub(super) async fn start(
    inner: Box<dyn StreamHandle>,
    config: SqlServerSourceConfig,
    snapshot_config: IncrementalSnapshotConfig,
    source_name: String,
    resume: Option<IncrementalSnapshotState>,
) -> Result<SqlServerIncrementalSnapshotHandle> {
    // A dedicated connection: chunk reads must not contend with the CDC poll loop,
    // and tiberius clients are not shareable across concurrent queries.
    let client = connect_client(&config).await?;
    IncrementalSnapshotDriver::new(
        SqlServerSnapshotBackend {
            client,
            projections: AHashMap::new(),
        },
        inner,
        snapshot_config,
        source_name,
        resume,
    )
    .await
}

/// CDC log sequence number: the 10-byte `binary(10)` SQL Server uses, which is big-endian, so
/// its byte order is the LSN order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct CdcLsn(pub [u8; 10]);

/// SQL Server half of the incremental snapshot.
pub struct SqlServerSnapshotBackend {
    client: SqlClient,
    /// How a chunk reads each described table's columns, by qualified name.
    projections: AHashMap<String, Vec<ProjectedColumn>>,
}

#[async_trait]
impl IncrementalSnapshotBackend for SqlServerSnapshotBackend {
    type Position = CdcLsn;

    async fn describe_table(&mut self, table_ref: &str) -> Result<Option<SnapshotTable>> {
        let (schema, name) = parse_schema_table(table_ref)?;
        let pk_columns = query::load_key_columns(&mut self.client, &schema, &name).await?;
        let (pk_columns, pk_types) = pk_columns.into_iter().unzip();
        let (columns, projection) =
            super::load_table_catalog_columns(&mut self.client, &schema, &name).await?;
        let columns: Vec<String> = columns.into_iter().map(|column| column.name).collect();
        if columns.is_empty() {
            return Ok(None);
        }
        let qualified = qualified_table_name(&schema, &name);
        self.projections.insert(qualified.clone(), projection);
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
        let (columns, _) =
            super::load_table_catalog_columns(&mut self.client, &table.schema, &table.name).await?;
        Ok(crate::source::schema_catalog::row_shape_from_catalog(
            &table.schema,
            &table.name,
            &columns,
            &table.pk_columns,
        ))
    }

    /// The highest LSN the CDC **capture tables** hold.
    ///
    /// # This connector is not exposed to the commit-visibility race
    ///
    /// [`event_in_bracket`](crate::source::IncrementalSnapshotBackend::event_in_bracket) exists
    /// to be overridden because on a log-tailing connector the watermark can run *ahead* of what
    /// a chunk `SELECT` can see — as it does on PostgreSQL and MySQL. SQL Server inverts that:
    /// `fn_cdc_get_max_lsn()` reports what the capture job has already harvested into `cdc.*`,
    /// and the capture job reads the log asynchronously *after* transactions commit. The
    /// watermark therefore lags visibility rather than leading it.
    ///
    /// Lagging is the safe direction. A transaction the chunk read could not see has, by
    /// definition, not been harvested yet, so its position is above the low watermark and
    /// the position test already catches it. The only cost is over-suppression — a chunk
    /// row dropped in favour of a stream event carrying the same or a newer value — which
    /// changes nothing downstream. So this backend keeps the default ordinal bracket
    /// deliberately, not for lack of a way to override it.
    async fn current_position(&mut self) -> Result<CdcLsn> {
        query::max_lsn(&mut self.client).await.map(CdcLsn)
    }

    async fn fetch_chunk(
        &mut self,
        table: &SnapshotTable,
        cursor: Option<&[serde_json::Value]>,
        limit: usize,
    ) -> Result<Vec<ChunkRow>> {
        let keys = table
            .pk_columns
            .iter()
            .zip(&table.pk_types)
            .map(|(name, spec)| KeyColumn::new(name, spec))
            .collect::<Result<Vec<_>>>()?;
        let projection = self.projections.get(&table.qualified).ok_or_else(|| {
            Error::StateError(format!(
                "incremental snapshot: '{}' was not described before it was read",
                table.qualified
            ))
        })?;
        let sql = build_snapshot_fetch_sql(
            &table.qualified,
            &keys,
            projection,
            cursor.is_some(),
            table.condition.as_deref(),
        );
        let limit = i32::try_from(limit.min(i32::MAX as usize)).unwrap_or(i32::MAX);

        let mut query = tiberius::Query::new(&sql);
        for value in cursor.into_iter().flatten() {
            let value = value.as_str().ok_or_else(|| {
                Error::CheckpointError(format!(
                    "incremental snapshot: the cursor of '{}' holds {value}, but its values are \
                     text",
                    table.qualified
                ))
            })?;
            query.bind(value);
        }
        query.bind(limit);

        let rows = query
            .query(&mut self.client)
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "incremental snapshot: chunk SELECT failed for '{}': {error}",
                    table.qualified
                ))
            })?
            .into_first_result()
            .await
            .map_err(|error| {
                Error::SourceError(format!(
                    "incremental snapshot: chunk SELECT decode failed for '{}': {error}",
                    table.qualified
                ))
            })?;

        let mut decoded = Vec::with_capacity(rows.len());
        for row in &rows {
            // Both projections are `FOR JSON PATH ... WITHOUT_ARRAY_WRAPPER`, so each
            // is a single JSON object rather than an array.
            let cursor_json: &str = row.get(0).ok_or_else(|| {
                Error::SourceError(format!(
                    "incremental snapshot: missing cursor_json for '{}'",
                    table.qualified
                ))
            })?;
            let row_json: &str = row.get(1).ok_or_else(|| {
                Error::SourceError(format!(
                    "incremental snapshot: missing row_json for '{}'",
                    table.qualified
                ))
            })?;

            decoded.push(ChunkRow {
                cursor: decode_cursor(cursor_json, keys.len())?
                    .into_iter()
                    .map(serde_json::Value::String)
                    .collect(),
                row: decode_row_json(row_json, projection)?,
            });
        }
        Ok(decoded)
    }

    fn position_of_event(&self, event: &Event) -> Option<CdcLsn> {
        lsn_from_source_offset(&event.source.offset).map(CdcLsn)
    }

    fn render_position(&self, position: &CdcLsn) -> String {
        lsn_bytes_to_hex(&position.0)
    }

    fn offset_with_snapshot_state(
        &self,
        inner: &dyn Offset,
        state: IncrementalSnapshotState,
    ) -> Option<Box<dyn Offset>> {
        let encoded = inner.encode().ok()?;
        let mut offset = crate::checkpoint::SqlServerOffset::from_bytes(&encoded).ok()?;
        offset.incremental_snapshot = Some(state);
        Some(Box::new(offset))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lsn(low: u8) -> CdcLsn {
        let mut bytes = [0u8; 10];
        bytes[9] = low;
        CdcLsn(bytes)
    }

    #[test]
    fn cdc_lsns_order_by_their_high_bytes_first() {
        assert!(lsn(1) < lsn(2));
        assert_eq!(lsn(3), lsn(3));

        // A high-order byte must dominate the low-order ones.
        let mut high = [0u8; 10];
        high[0] = 1;
        assert!(CdcLsn(high) > lsn(255));
    }
}
