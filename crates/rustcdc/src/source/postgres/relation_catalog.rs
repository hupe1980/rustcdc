use std::sync::Arc;

use async_trait::async_trait;
use tokio_postgres::Client;

use crate::core::{Error, Result};
use crate::source::schema_catalog::CatalogColumn;

use super::pg_error::PgError;

/// What a `RELATION` message cannot say about a table, asked of the server.
///
/// pgoutput carries each column's type OID and modifier but not the type's name, its
/// nullability or the primary key. A trait so the decode path is testable without a server.
#[async_trait]
pub(super) trait RelationCatalog: Send + Sync {
    /// `format_type(oid, typmod)` for each pair, in order.
    async fn type_names(&self, types: &[(u32, i32)]) -> Result<Vec<String>>;

    /// The table's columns (for nullability) and primary key, as the catalogue holds them now.
    async fn columns_and_key(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<(Vec<CatalogColumn>, Vec<String>)>;

    /// What `publication` covers now, with the current state of every table in `known`.
    async fn publication_coverage(
        &self,
        publication: &str,
        known: &[CoveredTable],
    ) -> Result<PublicationCoverage>;
}

/// A table as the publication treats it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CoveredTable {
    pub(super) oid: u32,
    pub(super) schema: String,
    pub(super) name: String,
    pub(super) published: bool,
    pub(super) is_partition: bool,
    /// The row filter's text; always `None` before PostgreSQL 15.
    pub(super) row_filter: Option<String>,
}

/// What a publication sends, compared from one sample to the next.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct PublicationCoverage {
    /// Of `insert`, `update`, `delete` and `truncate`, those the publication sends.
    pub(super) operations: Vec<&'static str>,
    pub(super) tables: Vec<CoveredTable>,
}

impl PublicationCoverage {
    /// What `now` no longer sends that `self` did, or `None` when nothing was lost.
    ///
    /// A dropped table is no loss, and neither is a partition that was detached: both end the
    /// table's part in the capture on purpose. A table is followed by OID through a rename, and
    /// by name through a drop and re-create, which leaves the new table unpublished.
    pub(super) fn lost_in(&self, now: &Self) -> Option<String> {
        if let Some(operation) = self
            .operations
            .iter()
            .find(|operation| !now.operations.contains(operation))
        {
            return Some(format!("it no longer publishes {operation}"));
        }
        self.tables.iter().find_map(|before| {
            now.tables.iter().find_map(|table| {
                let same_table = table.oid == before.oid;
                let same_name = table.schema == before.schema && table.name == before.name;
                if !same_table && !same_name {
                    return None;
                }
                if !table.published {
                    let detached = same_table && before.is_partition && !table.is_partition;
                    return (!detached)
                        .then(|| format!("table '{}.{}' left it", table.schema, table.name));
                }
                (same_table && table.row_filter.is_some() && table.row_filter != before.row_filter)
                    .then(|| {
                        format!(
                            "the row filter of table '{}.{}' changed",
                            table.schema, table.name
                        )
                    })
            })
        })
    }
}

/// The catalogue read over the connection's ordinary SQL client.
pub(super) struct ClientRelationCatalog(pub(super) Arc<Client>);

#[async_trait]
impl RelationCatalog for ClientRelationCatalog {
    async fn type_names(&self, types: &[(u32, i32)]) -> Result<Vec<String>> {
        let oids: Vec<u32> = types.iter().map(|(oid, _)| *oid).collect();
        let modifiers: Vec<i32> = types.iter().map(|(_, typmod)| *typmod).collect();
        let rows = self
            .0
            .query(
                "SELECT pg_catalog.format_type(t.oid, t.typmod)
                 FROM unnest($1::oid[], $2::int4[]) WITH ORDINALITY AS t(oid, typmod, ord)
                 ORDER BY t.ord",
                &[&oids, &modifiers],
            )
            .await
            .map_err(PgError::from)
            .map_err(|error| {
                Error::SourceError(format!(
                    "failed resolving declared types of a pgoutput RELATION: {error}"
                ))
            })?;
        Ok(rows.iter().map(|row| row.get::<usize, String>(0)).collect())
    }

    async fn columns_and_key(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<(Vec<CatalogColumn>, Vec<String>)> {
        let columns = super::query::query_table_column_types(&self.0, schema, table).await?;
        let (key, _) =
            super::query::query_primary_key_columns_and_types(&self.0, schema, table).await?;
        Ok((columns, key))
    }

    async fn publication_coverage(
        &self,
        publication: &str,
        known: &[CoveredTable],
    ) -> Result<PublicationCoverage> {
        super::query::query_publication_coverage(&self.0, publication, known).await
    }
}
