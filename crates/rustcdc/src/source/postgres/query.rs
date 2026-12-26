use super::pg_error::PgError;
use std::time::Duration;

use tokio_postgres::Client;

#[cfg(feature = "tls")]
pub(super) use crate::core::rustls_client_config;
#[cfg(feature = "tls")]
pub(super) use crate::core::transport_tls::build_tls_client_config;

use crate::core::{Error, Result};
use crate::source::schema_catalog::{CatalogColumn, CatalogSchemas};

use super::parser::{qualified_table_name, quote_pg_identifier};
use super::relation_catalog::{CoveredTable, PublicationCoverage};

use super::parser::{format_pg_lsn, parse_pg_lsn};

/// Abstraction over the two Postgres I/O operations required by startup slot
/// reconciliation.  Allows the self-heal logic to be unit-tested without a
/// live database connection.
pub(super) trait ReconcileOps {
    async fn query_confirmed_lsn(&self, slot_name: &str) -> Result<u64>;
    async fn advance_slot(&self, slot_name: &str, lsn: u64) -> Result<()>;
}

impl ReconcileOps for Client {
    async fn query_confirmed_lsn(&self, slot_name: &str) -> Result<u64> {
        query_slot_confirmed_lsn(self, slot_name).await
    }

    async fn advance_slot(&self, slot_name: &str, lsn: u64) -> Result<()> {
        advance_replication_slot(self, slot_name, lsn).await
    }
}

/// Read every published table's declared column types and nullability, once per stream start.
///
/// # Why `format_type` and not the pgoutput type OID
///
/// pgoutput's RELATION message carries a type OID and a type modifier per column. Mapping the OID
/// through a built-in table loses:
///
/// * **The modifier**: `numeric(12,4)` arrives as `numeric`.
/// * **Every type that is not built in.** Enums, domains, ranges, `hstore` and PostGIS types have
///   installation-specific OIDs.
/// * **Nullability**, which pgoutput does not carry at all.
///
/// `pg_catalog.format_type(atttypid, atttypmod)`, which PostgreSQL's own `\d` uses, answers in the
/// server's own syntax for every type the server knows.
///
/// # Why once, over the publication, rather than per relation
///
/// A query when a RELATION message arrives would sit in the middle of decoding a WAL stream, on a
/// connection the streaming transport does not have.
///
/// A table added to the publication *after* this runs is absent from the map, the documented
/// fallback in `relation_to_table_schema`.
pub(super) async fn query_publication_column_types(
    client: &Client,
    publication: &str,
) -> Result<CatalogSchemas> {
    let rows = client
        .query(
            "
            SELECT
              published.schemaname,
              published.tablename,
              attribute.attname,
              pg_catalog.format_type(attribute.atttypid, attribute.atttypmod),
              attribute.attnotnull
            FROM pg_catalog.pg_publication_tables published
            JOIN pg_catalog.pg_class class_def
              ON class_def.relname = published.tablename
            JOIN pg_catalog.pg_namespace namespace_def
              ON namespace_def.oid = class_def.relnamespace
             AND namespace_def.nspname = published.schemaname
            JOIN pg_catalog.pg_attribute attribute
              ON attribute.attrelid = class_def.oid
            WHERE published.pubname = $1
              AND attribute.attnum > 0
              AND NOT attribute.attisdropped
            ORDER BY published.schemaname, published.tablename, attribute.attnum
            ",
            &[&publication],
        )
        .await
        .map_err(PgError::from)
        .map_err(|error| {
            Error::SourceError(format!(
                "failed querying column types for publication '{publication}': {error}"
            ))
        })?;

    let mut schemas: CatalogSchemas = std::collections::HashMap::new();
    for row in rows {
        let schema: String = row.get(0);
        let table: String = row.get(1);
        let name: String = row.get(2);
        let data_type: String = row.get(3);
        let not_null: bool = row.get(4);
        schemas
            .entry((schema, table))
            .or_default()
            .push(CatalogColumn {
                name,
                data_type,
                nullable: !not_null,
            });
    }
    Ok(schemas)
}

/// What the publication sends, and the state of each `known` table that still exists.
pub(super) async fn query_publication_coverage(
    client: &Client,
    publication: &str,
    known: &[CoveredTable],
) -> Result<PublicationCoverage> {
    let failed = |error: tokio_postgres::Error| {
        Error::SourceError(format!(
            "failed reading the coverage of publication '{publication}': {}",
            PgError::from(error)
        ))
    };
    let operations = client
        .query_opt(
            "SELECT pubinsert, pubupdate, pubdelete, pubtruncate
             FROM pg_catalog.pg_publication WHERE pubname = $1",
            &[&publication],
        )
        .await
        .map_err(failed)?
        .map(|row| {
            ["insert", "update", "delete", "truncate"]
                .into_iter()
                .enumerate()
                .filter(|(index, _)| row.get::<_, bool>(*index))
                .map(|(_, operation)| operation)
                .collect()
        })
        .unwrap_or_default();

    let oids: Vec<u32> = known.iter().map(|table| table.oid).collect();
    let schemas: Vec<&str> = known.iter().map(|table| table.schema.as_str()).collect();
    let names: Vec<&str> = known.iter().map(|table| table.name.as_str()).collect();
    // Through `to_jsonb`, because `rowfilter` exists only from PostgreSQL 15 on.
    let rows = client
        .query(
            "
            SELECT
              class_def.oid,
              namespace_def.nspname::text,
              class_def.relname::text,
              published.tablename IS NOT NULL,
              class_def.relispartition,
              pg_catalog.to_jsonb(published) ->> 'rowfilter'
            FROM pg_catalog.pg_class class_def
            JOIN pg_catalog.pg_namespace namespace_def
              ON namespace_def.oid = class_def.relnamespace
            LEFT JOIN pg_catalog.pg_publication_tables published
              ON published.pubname = $1
             AND published.schemaname = namespace_def.nspname
             AND published.tablename = class_def.relname
            WHERE class_def.relkind IN ('r', 'p')
              AND (published.tablename IS NOT NULL
                   OR class_def.oid = ANY($2::oid[])
                   OR (namespace_def.nspname::text, class_def.relname::text) IN
                      (SELECT * FROM unnest($3::text[], $4::text[])))
            ",
            &[&publication, &oids, &schemas, &names],
        )
        .await
        .map_err(failed)?;
    Ok(PublicationCoverage {
        operations,
        tables: rows
            .iter()
            .map(|row| CoveredTable {
                oid: row.get(0),
                schema: row.get(1),
                name: row.get(2),
                published: row.get(3),
                is_partition: row.get(4),
                row_filter: row.get(5),
            })
            .collect(),
    })
}

/// Which WAL this server writes: its system identifier and timeline.
///
/// `None` when it does not say. A failover that lost WAL writes other changes at the same
/// positions on a new timeline, so without the timeline no position proves which change it is.
pub(super) async fn query_wal_identity(client: &Client) -> Option<String> {
    let row = client
        .query_one(
            "SELECT (SELECT system_identifier::text FROM pg_catalog.pg_control_system()),
                    CASE WHEN pg_catalog.pg_is_in_recovery()
                         THEN (SELECT timeline_id::text FROM pg_catalog.pg_control_checkpoint())
                         ELSE pg_catalog.substr(
                             pg_catalog.pg_walfile_name(pg_catalog.pg_current_wal_lsn()), 1, 8)
                    END",
            &[],
        )
        .await;
    match row.map(|row| {
        (
            row.get::<_, Option<String>>(0),
            row.get::<_, Option<String>>(1),
        )
    }) {
        Ok((Some(system), Some(timeline))) => Some(format!("{system}/{timeline}")),
        Ok(_) => None,
        Err(error) => {
            tracing::warn!(
                target: "rustcdc::source::postgres",
                error = %PgError::from(error),
                "the server does not tell its system identifier and timeline, so changes carry no \
                 log order: after a crash a sink that resumes by it repeats changes instead of \
                 skipping them. Grant EXECUTE on pg_control_system(), pg_control_checkpoint() and \
                 pg_walfile_name() to the replication user",
            );
            None
        }
    }
}

/// The slot's confirmed position and the end of the WAL this server can decode.
pub(super) async fn query_slot_and_wal_end(client: &Client, slot_name: &str) -> Result<(u64, u64)> {
    let confirmed = query_slot_confirmed_lsn(client, slot_name).await?;
    let end: String = client
        .query_one(
            "SELECT (CASE WHEN pg_catalog.pg_is_in_recovery()
                          THEN pg_catalog.pg_last_wal_replay_lsn()
                          ELSE pg_catalog.pg_current_wal_flush_lsn() END)::text",
            &[],
        )
        .await
        .map_err(PgError::from)
        .map_err(|error| {
            Error::SourceError(format!("failed reading the server's WAL position: {error}"))
        })?
        .get(0);
    Ok((confirmed, parse_pg_lsn(&end)?))
}

/// Read one table's declared column types, for a path that knows its table but has no
/// publication to enumerate.
///
/// The snapshot reads configured tables, which need not be in the publication. Same projection as
/// [`query_publication_column_types`] so the snapshot and the stream describe one table
/// identically; a disagreement between the two phases is the failure class
/// `split_qualified_table_name` exists to prevent, applied to the schema instead of the
/// name.
pub(super) async fn query_table_column_types(
    client: &Client,
    schema: &str,
    table: &str,
) -> Result<Vec<CatalogColumn>> {
    let rows = client
        .query(
            "
            SELECT
              attribute.attname,
              pg_catalog.format_type(attribute.atttypid, attribute.atttypmod),
              attribute.attnotnull
            FROM pg_catalog.pg_attribute attribute
            JOIN pg_catalog.pg_class class_def ON class_def.oid = attribute.attrelid
            JOIN pg_catalog.pg_namespace namespace_def
              ON namespace_def.oid = class_def.relnamespace
            WHERE namespace_def.nspname = $1
              AND class_def.relname = $2
              AND attribute.attnum > 0
              AND NOT attribute.attisdropped
            ORDER BY attribute.attnum
            ",
            &[&schema, &table],
        )
        .await
        .map_err(PgError::from)
        .map_err(|error| {
            Error::SourceError(format!(
                "failed querying column types for '{schema}.{table}': {error}"
            ))
        })?;

    Ok(rows
        .iter()
        .map(|row| CatalogColumn {
            name: row.get(0),
            data_type: row.get(1),
            nullable: !row.get::<usize, bool>(2),
        })
        .collect())
}

/// Primary-key columns of every table in `publication`, keyed by `(schema, table)`.
///
/// # Why the stream needs this at all
///
/// pgoutput's RELATION message flags each column with `LOGICALREP_IS_REPLICA_IDENTITY`, and that
/// flag is **not** "part of the primary key": PostgreSQL sets it on *every* column of a table with
/// `REPLICA IDENTITY FULL`. Read as a primary key, it would make the whole row the key, which:
///
/// * changes whenever **any** column changes, so a log-compacted topic can never collapse a row's
///   history and per-key routing spreads one row's versions over several partitions;
/// * disagrees with the snapshot path, which reads the real key from this catalog;
/// * turns an unchanged-TOAST update into no write at all, because a partial key is refused.
///
/// The flag is right for `DEFAULT` and `INDEX` identities, where it names the primary key or the
/// nominated index.
///
/// A composite key is returned in index order, matching [`query_primary_key_columns_and_types`] so
/// the two paths produce identical keys.
pub(super) async fn query_publication_primary_keys(
    client: &Client,
    publication: &str,
) -> Result<std::collections::HashMap<(String, String), Vec<String>>> {
    let rows = client
        .query(
            "
            SELECT
              published.schemaname,
              published.tablename,
              attribute.attname
            FROM pg_catalog.pg_publication_tables published
            JOIN pg_catalog.pg_class class_def
              ON class_def.relname = published.tablename
            JOIN pg_catalog.pg_namespace namespace_def
              ON namespace_def.oid = class_def.relnamespace
             AND namespace_def.nspname = published.schemaname
            JOIN pg_catalog.pg_index index_def
              ON index_def.indrelid = class_def.oid
             AND index_def.indisprimary
            JOIN LATERAL unnest(index_def.indkey) WITH ORDINALITY AS key_attnum(attnum, ord)
              ON key_attnum.ord <= index_def.indnkeyatts
            JOIN pg_catalog.pg_attribute attribute
              ON attribute.attrelid = class_def.oid
             AND attribute.attnum = key_attnum.attnum
            WHERE published.pubname = $1
            ORDER BY published.schemaname, published.tablename, key_attnum.ord
            ",
            &[&publication],
        )
        .await
        .map_err(PgError::from)
        .map_err(|error| {
            Error::SourceError(format!(
                "failed querying primary keys for publication '{publication}': {error}"
            ))
        })?;

    let mut keys: std::collections::HashMap<(String, String), Vec<String>> =
        std::collections::HashMap::new();
    for row in rows {
        let schema: String = row.get(0);
        let table: String = row.get(1);
        let column: String = row.get(2);
        keys.entry((schema, table)).or_default().push(column);
    }
    Ok(keys)
}

pub(super) async fn query_primary_key_columns_and_types(
    client: &Client,
    schema: &str,
    table: &str,
) -> Result<(Vec<String>, Vec<String>)> {
    let rows = client
        .query(
            "
            SELECT
              attribute.attname,
              pg_catalog.format_type(attribute.atttypid, attribute.atttypmod)
            FROM pg_catalog.pg_index index_def
            JOIN pg_catalog.pg_class class_def ON class_def.oid = index_def.indrelid
            JOIN pg_catalog.pg_namespace namespace_def ON namespace_def.oid = class_def.relnamespace
            JOIN LATERAL unnest(index_def.indkey) WITH ORDINALITY AS key_attnum(attnum, ord)
              ON key_attnum.ord <= index_def.indnkeyatts
            JOIN pg_catalog.pg_attribute attribute
              ON attribute.attrelid = index_def.indrelid
             AND attribute.attnum = key_attnum.attnum
            WHERE index_def.indisprimary
              AND namespace_def.nspname = $1
              AND class_def.relname = $2
            ORDER BY key_attnum.ord
            ",
            &[&schema, &table],
        )
        .await
        .map_err(PgError::from)
        .map_err(|error| {
            Error::SourceError(format!(
                "failed querying primary key columns for table '{schema}.{table}': {error}"
            ))
        })?;

    let mut columns = Vec::with_capacity(rows.len());
    let mut types = Vec::with_capacity(rows.len());
    for row in rows {
        columns.push(row.get::<usize, String>(0));
        types.push(row.get::<usize, String>(1));
    }

    Ok((columns, types))
}

pub(super) async fn reconcile_stream_resume_lsn_with_retry(
    client: &Client,
    checkpoint_lsn: u64,
    slot_name: &str,
    attempts: usize,
    retry_delay: Duration,
) -> Result<u64> {
    reconcile_with_ops(client, checkpoint_lsn, slot_name, attempts, retry_delay).await
}

/// Core reconciliation logic, decoupled from I/O for unit-testability.
/// See [`reconcile_stream_resume_lsn_with_retry`] for the production entry point.
async fn reconcile_with_ops(
    ops: &impl ReconcileOps,
    checkpoint_lsn: u64,
    slot_name: &str,
    attempts: usize,
    retry_delay: Duration,
) -> Result<u64> {
    let attempts = attempts.max(1);
    let mut last_slot_lsn = 0_u64;

    for attempt in 0..attempts {
        let slot_lsn = ops.query_confirmed_lsn(slot_name).await?;
        last_slot_lsn = slot_lsn;
        if checkpoint_lsn <= slot_lsn {
            return Ok(checkpoint_lsn);
        }

        if attempt + 1 < attempts {
            tokio::time::sleep(retry_delay).await;
        }
    }

    // The checkpoint was saved and confirming it to the slot failed. What precedes the
    // checkpoint is delivered, so the slot can move there; failing instead would repeat on
    // every restart.
    tracing::warn!(
        target: "rustcdc::source::postgres",
        slot_name,
        checkpoint_lsn = %format_pg_lsn(checkpoint_lsn),
        slot_confirmed_lsn = %format_pg_lsn(last_slot_lsn),
        "replication slot behind checkpoint after confirm_lsn failure; \
         self-healing by advancing slot to checkpoint LSN",
    );
    ops.advance_slot(slot_name, checkpoint_lsn).await?;
    Ok(checkpoint_lsn)
}

/// Advance a replication slot to the given LSN.  Used both during startup
/// self-healing (see `reconcile_stream_resume_lsn_with_retry`) and by
/// [`super::decoder::LivePgOutputMessageProvider::confirm_lsn`].
pub(super) async fn advance_replication_slot(
    client: &Client,
    slot_name: &str,
    lsn: u64,
) -> Result<()> {
    let lsn_str = format_pg_lsn(lsn);
    client
        .query(
            "SELECT 1 FROM pg_replication_slot_advance($1::text::name, $2::text::pg_lsn)",
            &[&slot_name.to_string(), &lsn_str],
        )
        .await
        .map_err(PgError::from)
        .map_err(|error| {
            Error::SourceError(format!(
                "failed to advance replication slot '{slot_name}' to LSN {lsn_str}: {error}"
            ))
        })?;
    Ok(())
}

/// Read `wal_status`, `safe_wal_size` and, on PostgreSQL 17+, `invalidation_reason` for
/// one slot, in one query. `None` when the slot does not exist.
///
/// The row is read as JSON so one statement serves every version: naming
/// `invalidation_reason` would fail on a server that predates the column.
pub(super) async fn query_slot_state(
    client: &Client,
    slot_name: &str,
) -> Result<Option<super::parser::SlotState>> {
    let row = client
        .query_opt(
            // One statement, so the counters never describe a different moment than the slot.
            // By `to_jsonb`, a column a release adds (19's `mem_exceeded_count`) needs no
            // version check.
            "SELECT to_jsonb(s)::text, \
                    (SELECT to_jsonb(t)::text FROM pg_catalog.pg_stat_replication_slots t \
                      WHERE t.slot_name = s.slot_name) \
               FROM pg_catalog.pg_replication_slots s WHERE s.slot_name = $1",
            &[&slot_name],
        )
        .await
        .map_err(PgError::from)
        .map_err(|error| {
            Error::SourceError(format!(
                "failed reading the state of replication slot '{slot_name}': {error}"
            ))
        })?;
    row.map(|row| {
        let mut state = parse_slot_state(&row.get::<usize, String>(0))?;
        state.decoding = row
            .get::<usize, Option<String>>(1)
            .as_deref()
            .and_then(parse_slot_stats);
        Ok(state)
    })
    .transpose()
}

/// The slot's statistics row. Never an error: a row this crate cannot read costs the
/// counters, not the sample that reports whether the slot is about to be lost.
fn parse_slot_stats(row_json: &str) -> Option<crate::core::SlotDecodingStats> {
    let row: serde_json::Value = serde_json::from_str(row_json).ok()?;
    let count = |field: &str| row.get(field).and_then(serde_json::Value::as_u64);
    Some(crate::core::SlotDecodingStats {
        spill_transactions: count("spill_txns"),
        spill_bytes: count("spill_bytes"),
        stream_transactions: count("stream_txns"),
        stream_bytes: count("stream_bytes"),
        memory_exceeded: count("mem_exceeded_count"),
    })
}

fn parse_slot_state(row_json: &str) -> Result<super::parser::SlotState> {
    let row: serde_json::Value = serde_json::from_str(row_json).map_err(|error| {
        Error::SourceError(format!(
            "pg_replication_slots returned a row that is not JSON: {error}"
        ))
    })?;
    Ok(slot_state_from_row(&row))
}

pub(super) fn slot_state_from_row(row: &serde_json::Value) -> super::parser::SlotState {
    let text = |field: &str| row.get(field).and_then(serde_json::Value::as_str);
    super::parser::SlotState {
        wal_status: text("wal_status").and_then(crate::core::SlotWalStatus::from_pg),
        safe_wal_size: row.get("safe_wal_size").and_then(serde_json::Value::as_i64),
        invalidation_reason: text("invalidation_reason").map(str::to_string),
        conflicting: row["conflicting"] == true,
        decoding: None,
    }
}

pub(super) async fn query_slot_confirmed_lsn(client: &Client, slot_name: &str) -> Result<u64> {
    let row = client
        .query_opt(
            "SELECT confirmed_flush_lsn::text FROM pg_catalog.pg_replication_slots WHERE slot_name = $1",
            &[&slot_name],
        )
        .await
        .map_err(PgError::from).map_err(|error| {
            Error::SourceError(format!(
                "failed querying replication slot state for '{slot_name}': {error}"
            ))
        })?
        .ok_or_else(|| {
            Error::SourceError(format!(
                "replication slot '{slot_name}' not found while validating checkpoint alignment"
            ))
        })?;

    let lsn_text = row.get::<usize, Option<String>>(0).ok_or_else(|| {
        Error::SourceError(format!(
            "replication slot '{slot_name}' has no confirmed_flush_lsn"
        ))
    })?;
    parse_pg_lsn(&lsn_text)
}

/// What a snapshot reads of a table: the rows and columns the stream publishes of it.
#[derive(Debug, Clone, Default)]
pub(super) struct SnapshotSource {
    /// The `FROM` item, aliased `t`.
    from: String,
    /// Column names in table order.
    pub(super) columns: Vec<String>,
    /// The publication's row filter.
    row_filter: Option<String>,
    /// Tables inherit from this one. Their rows are not read; see [`query_snapshot_source`].
    pub(super) has_children: bool,
}

/// Read what a snapshot of `schema.table` covers, `None` when there is no such table.
///
/// The publication's column list and row filter apply here as they do to the stream: a column the
/// operator left out must not reach the sink through a snapshot, and a row outside the filter would
/// arrive with no later change to correct or delete it. A table the publication does not name is
/// read whole, since a snapshot needs no publication.
///
/// A partition is published under its own entry or, with `publish_via_partition_root`, an
/// ancestor's. The rows of an inheritance parent are read with `ONLY`: a child's changes arrive
/// under the child's name, so its rows must too.
pub(super) async fn query_snapshot_source(
    client: &Client,
    publication: &str,
    schema: &str,
    table: &str,
) -> Result<Option<SnapshotSource>> {
    let row = client
        .query_opt(
            // Through `to_jsonb`, so a server before 15, whose view has neither column, needs no
            // statement of its own. `attnames` names generated columns only from 18 on.
            "
            SELECT
              class_def.relkind = 'p',
              EXISTS (SELECT 1 FROM pg_catalog.pg_inherits WHERE inhparent = class_def.oid),
              published.entry->>'rowfilter',
              ARRAY(
                SELECT attribute.attname::text
                FROM pg_catalog.pg_attribute attribute
                WHERE attribute.attrelid = class_def.oid
                  AND attribute.attnum > 0
                  AND NOT attribute.attisdropped
                  AND (published.entry IS NULL
                    OR ((attribute.attgenerated = ''
                         OR current_setting('server_version_num')::int >= 180000)
                      AND (published.entry->'attnames' IS NULL
                        OR published.entry->'attnames' ? attribute.attname::text)))
                ORDER BY attribute.attnum
              )
            FROM pg_catalog.pg_class class_def
            JOIN pg_catalog.pg_namespace namespace_def
              ON namespace_def.oid = class_def.relnamespace
            LEFT JOIN LATERAL (
              SELECT to_jsonb(entry) AS entry
              FROM pg_catalog.pg_publication_tables entry
              JOIN pg_catalog.pg_namespace entry_schema ON entry_schema.nspname = entry.schemaname
              JOIN pg_catalog.pg_class entry_table
                ON entry_table.relnamespace = entry_schema.oid
               AND entry_table.relname = entry.tablename
              WHERE entry.pubname = $1
                AND (entry_table.oid = class_def.oid
                  OR entry_table.oid IN (
                    SELECT relid FROM pg_catalog.pg_partition_ancestors(class_def.oid)))
              ORDER BY entry_table.oid = class_def.oid DESC
              LIMIT 1
            ) published ON true
            WHERE namespace_def.nspname = $2 AND class_def.relname = $3
            ",
            &[&publication, &schema, &table],
        )
        .await
        .map_err(PgError::from)
        .map_err(|error| {
            Error::SourceError(format!(
                "failed reading what publication '{publication}' publishes of \
                 '{schema}.{table}': {error}"
            ))
        })?;
    Ok(row.map(|row| {
        let partitioned: bool = row.get(0);
        let only = if partitioned { "" } else { "ONLY " };
        SnapshotSource {
            from: format!("{only}{} t", qualified_table_name(schema, table)),
            has_children: !partitioned && row.get::<_, bool>(1),
            row_filter: row.get(2),
            columns: row.get(3),
        }
    }))
}

impl SnapshotSource {
    /// Refuse a key the publication leaves out: such rows could not be told apart, nor matched
    /// with their changes.
    pub(super) fn require_key(&self, table: &str, key: &[String]) -> Result<()> {
        let Some(missing) = key.iter().find(|column| !self.columns.contains(column)) else {
            return Ok(());
        };
        Err(Error::ConfigError(format!(
            "a snapshot of '{table}' needs its primary key, and the publication's column list \
             leaves out '{missing}'. Add the column to the list with ALTER PUBLICATION"
        )))
    }

    /// The columns of `catalog` this snapshot reads.
    pub(super) fn published(&self, mut catalog: Vec<CatalogColumn>) -> Vec<CatalogColumn> {
        catalog.retain(|column| self.columns.contains(&column.name));
        catalog
    }

    /// `WHERE` over the row filter and `conditions`.
    ///
    /// Each is parenthesised so an `OR` inside one cannot widen the others: `a > b AND x = 1 OR
    /// y = 2` would return rows before the cursor.
    fn where_clause<'a>(&'a self, conditions: impl IntoIterator<Item = &'a str>) -> String {
        let all: Vec<String> = self
            .row_filter
            .as_deref()
            .into_iter()
            .chain(conditions)
            .map(|condition| format!("({condition})"))
            .collect();
        if all.is_empty() {
            return String::new();
        }
        format!(" WHERE {}", all.join(" AND "))
    }

    /// Count the rows this snapshot covers.
    pub(super) async fn count_rows(&self, client: &Client, table: &str) -> Result<u64> {
        let count: i64 = client
            .query_one(
                &format!(
                    "SELECT COUNT(*) FROM {}{}",
                    self.from,
                    self.where_clause([])
                ),
                &[],
            )
            .await
            .map_err(PgError::from)
            .map_err(|error| {
                Error::SourceError(format!("failed counting rows for table '{table}': {error}"))
            })?
            .get(0);
        Ok(count.unsigned_abs())
    }

    /// Read up to `limit` rows beyond `cursor` in key order, each with its key as text.
    ///
    /// The cursor is bound as text and cast in SQL to the key's own types, so one path serves
    /// every key type and the checkpoint holds what the server printed.
    pub(super) async fn read_rows(
        &self,
        client: &Client,
        table: &str,
        key: (&[String], &[String]),
        condition: Option<&str>,
        cursor: Option<&[String]>,
        limit: usize,
    ) -> Result<Vec<(Vec<String>, serde_json::Value)>> {
        let (columns, types) = key;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let quoted: Vec<String> = columns
            .iter()
            .map(|column| format!("t.{}", quote_pg_identifier(column)))
            .collect();
        let order = quoted.join(", ");
        let key_values = quoted
            .iter()
            .map(|column| format!("{column}::text"))
            .collect::<Vec<_>>()
            .join(", ");
        let seek = cursor.map(|_| {
            let bound = types
                .iter()
                .enumerate()
                .map(|(index, pg_type)| format!("${}::text::{pg_type}", index + 2))
                .collect::<Vec<_>>()
                .join(", ");
            format!("({order}) > ({bound})")
        });
        let query = format!(
            "SELECT ARRAY[{key_values}], {row} FROM {from}{filter} ORDER BY {order} LIMIT $1",
            row = row_as_text_json(&self.columns),
            from = self.from,
            filter = self.where_clause(seek.as_deref().into_iter().chain(condition)),
        );
        let mut params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![&limit];
        for value in cursor.unwrap_or_default() {
            params.push(value);
        }
        client
            .query(&query, &params)
            .await
            .map_err(PgError::from)
            .map_err(|error| {
                Error::SourceError(format!(
                    "failed reading snapshot rows of '{table}': {error}"
                ))
            })?
            .into_iter()
            .map(|row| {
                let key: Option<Vec<String>> =
                    row.get::<_, Vec<Option<String>>>(0).into_iter().collect();
                let key = key.ok_or_else(|| {
                    Error::SourceError(format!("a primary-key column of '{table}' is NULL"))
                })?;
                let payload = serde_json::from_str(row.get(1)).map_err(|error| {
                    Error::SerializationError(format!(
                        "failed decoding a snapshot row of '{table}': {error}"
                    ))
                })?;
                Ok((key, payload))
            })
            .collect()
    }
}

/// Build the row-payload projection: every column cast with its own type output function.
///
/// # Why not `row_to_json(t)`
///
/// 1. **It disagrees with the live stream on type.** pgoutput delivers values as text, so one row
///    would arrive as `{"id": 1}` from a snapshot and `{"id": "1"}` from the stream.
///    `numeric(38,4)` and `int8` above 2^53 would not survive a JSON number either.
/// 2. **It disagrees on the text.** `json_each_text(row_to_json(t))` and `::text` both render a
///    `boolean` as `true`. pgoutput emits `t`, because it calls the type's **output function**,
///    which is what `format('%s', …)` invokes.
///
/// `format` renders SQL NULL as the empty string, so each column is guarded by a `CASE`, leaving
/// NULL as SQL NULL for `json_object` to render as JSON `null`. The guard is not `IS NULL`, which is
/// also true for a composite value whose fields are all NULL.
///
/// The object is `json_object(keys text[], values text[])`, not `json_build_object(k, v, …)`, which
/// PostgreSQL caps at 100 arguments, or 50 columns. The values array is cast to `text[]` because an
/// all-NULL row otherwise has no resolvable element type.
pub(super) fn row_as_text_json(columns: &[String]) -> String {
    if columns.is_empty() {
        return "'{}'::json::text".to_string();
    }
    let keys = columns
        .iter()
        .map(|column| quote_pg_literal(column))
        .collect::<Vec<_>>()
        .join(", ");
    let values = columns
        .iter()
        .map(|column| {
            let quoted = quote_pg_identifier(column);
            format!(
                "CASE WHEN t.{quoted} IS NOT DISTINCT FROM NULL THEN NULL \
                 ELSE format('%s', t.{quoted}) END"
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("json_object(ARRAY[{keys}]::text[], ARRAY[{values}]::text[])::text")
}

/// Quote a string as a SQL literal, doubling any embedded quote.
pub(super) fn quote_pg_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    #[test]
    fn a_slot_row_reads_the_same_with_and_without_invalidation_reason() {
        use crate::core::SlotWalStatus;

        // PostgreSQL 16: no `invalidation_reason` column at all.
        let pg16 = parse_slot_state(
            r#"{"slot_name":"s1","wal_status":"unreserved","safe_wal_size":-1048576}"#,
        )
        .unwrap();
        assert_eq!(pg16.wal_status, Some(SlotWalStatus::Unreserved));
        assert_eq!(pg16.safe_wal_size, Some(-1_048_576));
        assert_eq!(pg16.invalidation_reason, None);

        let conflict = parse_slot_state(r#"{"conflicting":true,"wal_status":"reserved"}"#).unwrap();
        assert!(conflict.is_invalidated());
        assert_eq!(conflict.invalidation_reason, None);

        // PostgreSQL 18, invalidated: `safe_wal_size` is null.
        let pg18 = parse_slot_state(
            r#"{"wal_status":"lost","safe_wal_size":null,"invalidation_reason":"idle_timeout"}"#,
        )
        .unwrap();
        assert_eq!(pg18.wal_status, Some(SlotWalStatus::Lost));
        assert_eq!(pg18.safe_wal_size, None);
        assert_eq!(pg18.invalidation_reason.as_deref(), Some("idle_timeout"));

        // A spelling this crate does not know is unknown, not a guess.
        let future = parse_slot_state(r#"{"wal_status":"someday"}"#).unwrap();
        assert_eq!(future.wal_status, None);
    }

    /// As PostgreSQL 19.0 returned it for a 6.9 MB transaction under a 64 kB
    /// `logical_decoding_work_mem`.
    const PG19_STATS: &str = r#"{"slot_name": "s", "spill_txns": 1, "total_txns": 1, "spill_bytes": 6880000, "spill_count": 105, "stats_reset": null, "stream_txns": 0, "total_bytes": 6880000, "stream_bytes": 0, "stream_count": 0, "mem_exceeded_count": 104, "slotsync_last_skip": null, "slotsync_skip_count": 0}"#;

    #[test]
    fn slot_state_parses_19_decoding_counters() {
        let stats = parse_slot_stats(PG19_STATS).unwrap();
        assert_eq!(
            stats,
            crate::core::SlotDecodingStats::new(
                Some(1),
                Some(6_880_000),
                Some(0),
                Some(0),
                Some(104)
            )
        );
    }

    #[test]
    fn slot_state_before_19_has_no_memory_exceeded() {
        let pg15 = parse_slot_stats(
            r#"{"slot_name":"s","spill_txns":2,"spill_bytes":4096,"stream_txns":3,"stream_bytes":8192}"#,
        )
        .unwrap();
        assert_eq!(pg15.memory_exceeded, None, "absent, not zero");
        assert_eq!(pg15.stream_bytes, Some(8192));
    }

    #[test]
    fn a_missing_stats_row_still_reports_the_slot() {
        use crate::core::SlotWalStatus;
        let state = parse_slot_state(r#"{"wal_status":"unreserved","safe_wal_size":-1}"#).unwrap();
        assert_eq!(state.wal_status, Some(SlotWalStatus::Unreserved));
        assert_eq!(state.decoding, None);
        assert_eq!(parse_slot_stats("not json"), None);
    }

    #[test]
    fn a_malformed_stats_row_leaves_only_its_counter_unread() {
        let stats = parse_slot_stats(
            r#"{"spill_txns":1,"spill_bytes":"6880000","stream_txns":0,"stream_bytes":0,"mem_exceeded_count":-1}"#,
        )
        .unwrap();
        assert_eq!(stats.spill_bytes, None);
        assert_eq!(stats.memory_exceeded, None);
        assert_eq!(stats.spill_transactions, Some(1));
    }

    // ── Mock ReconcileOps ─────────────────────────────────────────────────────

    struct MockReconcileOps {
        /// LSN values returned by successive `query_confirmed_lsn` calls (FIFO).
        slot_lsn_sequence: Arc<Mutex<Vec<u64>>>,
        /// Records each `(slot_name, lsn)` pair passed to `advance_slot`.
        advance_calls: Arc<Mutex<Vec<(String, u64)>>>,
    }

    impl MockReconcileOps {
        fn new(slot_lsns: Vec<u64>) -> Self {
            Self {
                slot_lsn_sequence: Arc::new(Mutex::new(slot_lsns)),
                advance_calls: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn advance_calls_snapshot(&self) -> Vec<(String, u64)> {
            self.advance_calls.lock().unwrap().clone()
        }
    }

    impl ReconcileOps for MockReconcileOps {
        async fn query_confirmed_lsn(&self, _slot_name: &str) -> Result<u64> {
            let mut seq = self.slot_lsn_sequence.lock().unwrap();
            if seq.is_empty() {
                return Err(Error::SourceError(
                    "mock: no more slot LSN values configured".into(),
                ));
            }
            Ok(seq.remove(0))
        }

        async fn advance_slot(&self, slot_name: &str, lsn: u64) -> Result<()> {
            self.advance_calls
                .lock()
                .unwrap()
                .push((slot_name.to_string(), lsn));
            Ok(())
        }
    }

    // ── reconcile_with_ops tests ──────────────────────────────────────────────

    /// Normal path: checkpoint == slot_lsn → returns immediately, no advance.
    #[tokio::test]
    async fn reconcile_returns_checkpoint_when_slot_equals_checkpoint() {
        let ops = MockReconcileOps::new(vec![100]);
        let result = reconcile_with_ops(&ops, 100, "demo_slot", 3, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(result, 100);
        assert!(
            ops.advance_calls_snapshot().is_empty(),
            "no advance when slot == checkpoint"
        );
    }

    /// Normal path: slot ahead of checkpoint → returns checkpoint, no advance.
    #[tokio::test]
    async fn reconcile_returns_checkpoint_when_slot_is_ahead() {
        let ops = MockReconcileOps::new(vec![200]); // slot at 200, checkpoint at 100
        let result = reconcile_with_ops(&ops, 100, "demo_slot", 1, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(result, 100);
        assert!(
            ops.advance_calls_snapshot().is_empty(),
            "no advance when slot is ahead of checkpoint"
        );
    }

    /// Self-heal path: checkpoint > slot after all retries → advance is called.
    #[tokio::test]
    async fn reconcile_self_heals_when_checkpoint_ahead_of_slot() {
        let ops = MockReconcileOps::new(vec![50]); // slot at 50, checkpoint at 100
        let result = reconcile_with_ops(&ops, 100, "demo_slot", 1, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(result, 100, "self-heal must return checkpoint_lsn");
        let calls = ops.advance_calls_snapshot();
        assert_eq!(calls.len(), 1, "advance must be called exactly once");
        assert_eq!(
            calls[0],
            ("demo_slot".to_string(), 100),
            "advance must target checkpoint_lsn"
        );
    }

    /// Retry path: slot catches up on second attempt → returns without advancing.
    #[tokio::test]
    async fn reconcile_short_circuits_when_slot_catches_up_during_retry() {
        // First query: slot behind. Second query: slot caught up.
        let ops = MockReconcileOps::new(vec![50, 100]);
        let result = reconcile_with_ops(&ops, 100, "demo_slot", 3, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(result, 100);
        assert!(
            ops.advance_calls_snapshot().is_empty(),
            "no advance when slot eventually catches up within retry budget"
        );
    }

    /// Retry exhaustion: slot stays behind across all attempts → single advance.
    #[tokio::test]
    async fn reconcile_advances_once_after_all_retries_fail() {
        let ops = MockReconcileOps::new(vec![50, 50, 50]);
        let result = reconcile_with_ops(&ops, 100, "demo_slot", 3, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(result, 100);
        let calls = ops.advance_calls_snapshot();
        assert_eq!(
            calls.len(),
            1,
            "advance must be called exactly once after retries"
        );
        assert_eq!(calls[0].1, 100);
    }
}
