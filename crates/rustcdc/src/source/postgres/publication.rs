use super::PostgresSourceConfig;
use futures_util::TryStreamExt;
use std::collections::HashMap;
use tokio_postgres::Client;

/// Why a requested startup table could not be matched to a keyed stream relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotIssue {
    /// The connector cannot parse this table reference.
    Invalid,
    /// No exact match in expanded publication membership.
    Unpublished,
    /// Stream table selection rejected this relation.
    Excluded,
    /// A snapshot needs a primary key even with replica identity FULL.
    MissingKey,
}

/// Current expanded publication membership after stream table selection.
/// Counts describe relations, never data rows or snapshot coverage.
#[derive(Debug, Default, Clone, Copy, serde::Serialize)]
#[non_exhaustive]
pub struct PostgresPublicationCoverage {
    /// Relations emitted by pg_publication_tables.
    pub published: usize,
    /// Published relations selected by the connector.
    pub selected: usize,
    /// First unmatched entry in table_include_list, indexed from zero.
    pub first_unmatched_include: Option<usize>,
    /// At least one selected relation is published for UPDATE or DELETE.
    pub requires_identity: bool,
    /// Selected relations missing a required replica identity.
    pub missing_identity: usize,
    /// Selected relations with a publication row predicate.
    pub row_filters: usize,
    /// Selected relations omitting at least one ordinary, non-generated column.
    pub column_lists: usize,
    /// First startup mismatch in configuration order, indexed from zero.
    #[serde(skip)]
    pub snapshot_issue: Option<(usize, SnapshotIssue)>,
}

// Keep predicates on the server. The expanded view accounts for schema
// publications and publish_via_partition_root. A deferrable primary key
// cannot serve as DEFAULT replica identity.
const COVERAGE: &str = "
    SELECT t.schemaname, t.tablename, p.pubupdate OR p.pubdelete,
           CASE c.relreplident
             WHEN 'f' THEN true
             WHEN 'n' THEN false
             WHEN 'd' THEN idx.has_primary
             WHEN 'i' THEN idx.has_replica
           END,
           t.rowfilter IS NOT NULL,
           EXISTS (
             SELECT 1 FROM pg_catalog.pg_attribute a
             WHERE a.attrelid = c.oid AND a.attnum > 0
               AND NOT a.attisdropped AND a.attgenerated = ''
               AND (a.attname = ANY(t.attnames)) IS NOT TRUE
           ), idx.snapshot_key
    FROM pg_catalog.pg_publication_tables t
    JOIN pg_catalog.pg_publication p ON p.pubname = t.pubname
    LEFT JOIN pg_catalog.pg_namespace n ON n.nspname = t.schemaname
    LEFT JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = t.tablename
    CROSS JOIN LATERAL (
      SELECT COALESCE(bool_or(i.indisprimary AND i.indimmediate),false) AS has_primary,
             COALESCE(bool_or(i.indisreplident AND i.indimmediate),false) AS has_replica,
             COALESCE(bool_or(i.indisprimary),false) AS snapshot_key
      FROM pg_catalog.pg_index i
      WHERE i.indrelid = c.oid AND i.indisvalid AND i.indislive
    ) idx
    WHERE t.pubname = $1";

pub(super) async fn observe(
    config: &PostgresSourceConfig,
    client: &Client,
    snapshots: &[String],
    visit: &mut impl FnMut(&str, &str),
) -> Result<PostgresPublicationCoverage, tokio_postgres::Error> {
    let stream = client
        .query_raw(COVERAGE, [&config.publication_name])
        .await?;
    futures_util::pin_mut!(stream);
    let mut coverage = PostgresPublicationCoverage::default();
    let mut matched = vec![false; config.table_include_list.len()];
    // Borrow catalog names per row. Only configured references survive the scan.
    let requested: Vec<_> = snapshots
        .iter()
        .map(|name| super::parse_table_reference(name).ok())
        .collect();
    let mut issues = HashMap::new();
    for (schema, table) in requested.iter().flatten() {
        issues
            .entry(schema.as_str())
            .or_insert_with(HashMap::new)
            .insert(table.as_str(), Some(SnapshotIssue::Unpublished));
    }
    while let Some(row) = stream.try_next().await? {
        coverage.published += 1;
        let relation = (row.try_get::<_, &str>(0)?, row.try_get::<_, &str>(1)?);
        let selected = crate::source::select_table(
            Some(relation.0),
            relation.1,
            &config.table_include_list,
            &config.table_exclude_list,
            Some(&mut matched),
        );
        if let Some(issue) = issues
            .get_mut(relation.0)
            .and_then(|tables| tables.get_mut(relation.1))
        {
            *issue = if !selected {
                Some(SnapshotIssue::Excluded)
            } else if !row.try_get::<_, bool>(6)? {
                Some(SnapshotIssue::MissingKey)
            } else {
                None
            };
        }
        if !selected {
            continue;
        }
        visit(relation.0, relation.1);
        coverage.selected += 1;
        coverage.requires_identity = row.try_get(2)?;
        if coverage.requires_identity && !row.try_get::<_, bool>(3)? {
            coverage.missing_identity += 1;
        }
        coverage.row_filters += usize::from(row.try_get::<_, bool>(4)?);
        coverage.column_lists += usize::from(row.try_get::<_, bool>(5)?);
    }
    coverage.first_unmatched_include = matched.iter().position(|seen| !seen);
    coverage.snapshot_issue = requested.iter().enumerate().find_map(|(index, entry)| {
        let issue = match entry {
            None => Some(SnapshotIssue::Invalid),
            Some((schema, table)) => issues[schema.as_str()][table.as_str()],
        };
        issue.map(|reason| (index, reason))
    });
    Ok(coverage)
}
