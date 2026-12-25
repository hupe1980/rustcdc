//! DDL (Data Definition Language) capture and schema evolution support.
//!
//! This module provides abstractions and implementations for capturing CREATE/ALTER/DROP
//! statements from different database sources (PostgreSQL, MySQL, SQL Server) and
//! converting them into canonical schema change events.

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::core::{BeforeImage, Event, Operation, SourceMetadata};
use crate::schema_history::{ColumnDef, DDLEvent, TableSchema};

pub mod mysql;
pub mod postgres;
pub mod sqlserver;

pub use mysql::MysqlDdlExtractor;
pub use postgres::PostgresDdlExtractor;
pub use sqlserver::SqlServerDdlExtractor;

pub(crate) mod parsing;
use self::parsing::*;
pub use self::parsing::{
    extract_columns_from_create, extract_primary_keys, extract_qualified_name,
    extract_qualified_name_with_default, normalize_identifier,
};
#[cfg(test)]
mod tests;

/// Database dialect used for DDL parsing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum DdlDialect {
    /// PostgreSQL DDL grammar.
    Postgres,
    /// MySQL and MariaDB DDL grammar.
    Mysql,
    /// SQL Server (T-SQL) DDL grammar.
    SqlServer,
}

impl DdlDialect {
    fn default_schema(self) -> &'static str {
        match self {
            Self::Postgres => "public",
            Self::Mysql => "default",
            Self::SqlServer => "dbo",
        }
    }
}

/// Normalized operation parsed from a DDL statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum DdlOperation {
    /// `CREATE TABLE`.
    CreateTable,
    /// `ALTER TABLE`.
    AlterTable,
    /// `DROP TABLE`.
    DropTable,
    /// `RENAME TABLE`. One statement is reported once per name, old and new; it carries no
    /// resulting schema and does not change the schema history.
    RenameTable,
}

/// Normalized ALTER TABLE schema-diff operations for replay-grade metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum SchemaDiffOperation {
    /// A column was added.
    AddColumn {
        /// The new column's definition.
        column: ColumnDef,
    },
    /// A column was removed.
    DropColumn {
        /// Name of the removed column.
        name: String,
    },
    /// A column was renamed.
    ///
    /// Renames matter downstream well beyond the schema: a mask rule, a field mapping, or
    /// a filter that names the old path silently stops matching.
    RenameColumn {
        /// Previous column name.
        from: String,
        /// New column name.
        to: String,
    },
    /// A clause this parser does not model.
    ///
    /// Surfaced rather than dropped, so a consumer can decide whether the unparsed change
    /// is one it must react to.
    Unsupported {
        /// The clause text as written.
        clause: String,
    },
}

/// Canonical schema diff extracted from a DDL statement when available.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaDiff {
    /// Ordered operations taking the previous schema to the new one.
    pub operations: Vec<SchemaDiffOperation>,
}

impl DdlOperation {
    fn as_ddl_type(self) -> &'static str {
        match self {
            Self::CreateTable => "CREATE_TABLE",
            Self::AlterTable => "ALTER_TABLE",
            Self::DropTable => "DROP_TABLE",
            Self::RenameTable => "RENAME_TABLE",
        }
    }
}

/// Dialect-aware normalized DDL parse result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedDdlStatement {
    /// Grammar the statement was parsed with.
    pub dialect: DdlDialect,
    /// Top-level DDL operation.
    pub operation: DdlOperation,
    /// Schema the statement targets.
    pub schema: String,
    /// Table the statement targets.
    pub table: String,
    /// The DDL statement as written.
    pub statement: String,
    /// Table schema after the statement, when the parser could derive it.
    pub result_schema: Option<TableSchema>,
    /// Column-level diff, when the parser could derive one.
    pub schema_diff: Option<SchemaDiff>,
}

impl ParsedDdlStatement {
    /// Convert the parsed statement to a captured DDL envelope.
    pub fn into_captured(self) -> CapturedDdl {
        CapturedDdl {
            ddl_type: self.operation.as_ddl_type().to_string(),
            schema: self.schema,
            table: self.table,
            statement: self.statement,
            result_schema: self.result_schema,
            schema_diff: self.schema_diff,
            ts: 0,
        }
    }
}

/// Metadata about a DDL statement captured from the source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapturedDdl {
    /// The type of DDL: `CREATE_TABLE`, `ALTER_TABLE`, `DROP_TABLE` or `RENAME_TABLE`.
    pub ddl_type: String,
    /// Schema name (namespace) affected by the DDL.
    pub schema: String,
    /// Table name affected by the DDL.
    pub table: String,
    /// The raw DDL statement as received from the source.
    pub statement: String,
    /// Current schema after applying DDL (if available).
    pub result_schema: Option<TableSchema>,
    /// Canonical schema diff metadata for ALTER-style evolution events.
    pub schema_diff: Option<SchemaDiff>,
    /// Timestamp when the DDL was applied at the source.
    pub ts: u64,
}

impl CapturedDdl {
    /// Reconstruct a [`CapturedDdl`] from the `after` payload of a schema-change event.
    ///
    /// This is the inverse of [`CapturedDdl::to_event`] and exists so the runtime can
    /// record connector-synthesized schema-change events into the durable schema
    /// history. The connectors build these events directly rather than going through
    /// [`CapturedDdl`], so the payload is the only common representation.
    ///
    /// Returns `None` when the payload is not a schema-change envelope — i.e. when
    /// `ddl_type`, `schema`, `table` or `statement` is missing or not a string.
    pub fn from_event_payload(after: &serde_json::Value) -> Option<Self> {
        let object = after.as_object()?;
        let string_field = |key: &str| object.get(key).and_then(serde_json::Value::as_str);

        Some(Self {
            ddl_type: string_field("ddl_type")?.to_string(),
            schema: string_field("schema").unwrap_or_default().to_string(),
            table: string_field("table")?.to_string(),
            statement: string_field("statement").unwrap_or_default().to_string(),
            result_schema: object
                .get("result_schema")
                .and_then(|value| serde_json::from_value(value.clone()).ok()),
            schema_diff: object
                .get("schema_diff")
                .and_then(|value| serde_json::from_value(value.clone()).ok()),
            ts: object
                .get("ts")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or_default(),
        })
    }

    /// The identity the schema history records this statement under: the source `offset` it
    /// was read at, and its table, because one statement can name several.
    ///
    /// `record_ddl` is idempotent on it, and the offset is stable under at-least-once replay —
    /// a crash between recording the DDL and committing the checkpoint replays the event, and
    /// without the identity check the replay re-applies it. It is deliberately *not*
    /// content-derived: a table altered from A to B and back to A has three entries in its
    /// history and the third is not the first. A row's shape is recorded under
    /// `shape:<schema>.<table>:<offset>` for the same reason.
    #[must_use]
    pub fn history_identity(&self, offset: &str) -> String {
        format!("{offset}#ddl={}.{}", self.schema, self.table)
    }

    /// The table shape this statement leaves, as rows carry it ([`Event::shape`]).
    ///
    /// `None` when the statement carries no resulting schema (a `DROP`, an `ALTER` the parser
    /// could not apply): one shape standing for "unknown" would compare equal across two
    /// different unknown shapes.
    #[must_use]
    pub fn row_shape(&self) -> Option<crate::RowShape> {
        self.result_schema.as_ref().and_then(|result| {
            crate::RowShape::from_table_schema(&self.schema, &self.table, result)
        })
    }

    /// Convert a captured DDL into a SchemaHistory DDLEvent for persistence.
    pub fn to_schema_event(&self) -> Option<DDLEvent> {
        match self.ddl_type.as_str() {
            "CREATE_TABLE" => self.result_schema.clone().map(DDLEvent::CreateTable),
            "ALTER_TABLE" => {
                if let Some(schema) = self
                    .result_schema
                    .as_ref()
                    .filter(|schema| !schema.columns.is_empty())
                {
                    Some(DDLEvent::AlterTable(schema.clone()))
                } else {
                    self.schema_diff
                        .clone()
                        .map(|diff| DDLEvent::AlterTableDiff {
                            schema: self.schema.clone(),
                            table: self.table.clone(),
                            diff,
                        })
                }
            }
            "DROP_TABLE" => Some(DDLEvent::DropTable {
                schema: self.schema.clone(),
                table: self.table.clone(),
            }),
            _ => None,
        }
    }

    /// Convert a captured DDL into a canonical Event for stream emission.
    pub fn to_event(&self, source_name: &str, offset: String, ts_ms: u64) -> Event {
        let mut after = json!({
            "ddl_type": self.ddl_type,
            "schema": self.schema,
            "table": self.table,
            "statement": self.statement,
        });

        // Include result schema if available
        if let Some(schema) = &self.result_schema
            && let Ok(schema_json) = serde_json::to_value(schema)
        {
            after
                .as_object_mut()
                .unwrap()
                .insert("result_schema".into(), schema_json);
        }

        if let Some(diff) = &self.schema_diff
            && let Ok(diff_json) = serde_json::to_value(diff)
        {
            after
                .as_object_mut()
                .unwrap()
                .insert("schema_diff".into(), diff_json);
        }

        Event {
            before: BeforeImage::Unavailable,
            after: Some(after),
            op: Operation::SchemaChange,
            source: SourceMetadata {
                source_name: source_name.to_string(),
                offset,
                timestamp: self.ts,
            },
            ts: ts_ms,
            schema: Some(self.schema.clone()),
            table: format!("{}__ddl_events", self.table),
            primary_key: None,
            snapshot: None,
            transaction: None,
            envelope_version: crate::core::EVENT_ENVELOPE_VERSION,
            unavailable_columns: Vec::new(),
            // The shape the statement leaves, so the event decodes on its own like a row.
            shape: self.row_shape().map(std::sync::Arc::new),
        }
    }
}

/// Trait for extracting DDL from source-specific message formats.
pub trait DdlExtractor: Send + Sync {
    /// Extract DDL from a source message if it contains a DDL statement.
    /// Returns None if the message is not DDL-related (e.g., DML or control message).
    fn extract_ddl(&self, message: &str) -> Option<CapturedDdl>;

    /// Parse a DDL statement to extract schema/table names.
    fn parse_schema_table(&self, statement: &str) -> Option<(String, String)>;

    /// Parse a CREATE TABLE statement to extract schema information.
    fn parse_create_table_schema(&self, statement: &str) -> Option<TableSchema>;
}

/// Parse a source statement into a normalized DDL shape for a specific dialect.
///
/// The first table only; [`parse_ddl_statements`] returns one entry per table named.
pub fn parse_ddl_statement(dialect: DdlDialect, statement: &str) -> Option<ParsedDdlStatement> {
    parse_ddl_statements(dialect, None, statement)
        .into_iter()
        .next()
}

/// Parse a source statement into one normalized DDL shape per table it names.
///
/// `DROP TABLE a, b` names two tables; `RENAME TABLE a TO b` names both sides. `default_schema`
/// qualifies a bare name: the session's database, where the source reports it. Empty for a
/// statement that is not table DDL, and for one on a temporary table.
pub fn parse_ddl_statements(
    dialect: DdlDialect,
    default_schema: Option<&str>,
    statement: &str,
) -> Vec<ParsedDdlStatement> {
    let text = strip_comments(dialect, statement);
    let Some(head) = parse_table_statement(&text) else {
        return Vec::new();
    };
    let operation = match head.verb {
        TableVerb::Create => DdlOperation::CreateTable,
        TableVerb::Alter => DdlOperation::AlterTable,
        TableVerb::Drop => DdlOperation::DropTable,
        TableVerb::Rename => DdlOperation::RenameTable,
        TableVerb::Truncate => return Vec::new(),
    };
    let schema_diff = (operation == DdlOperation::AlterTable)
        .then(|| alter_table_diff(head.body))
        .flatten();
    head.tables
        .iter()
        .map(|(schema, table)| {
            let schema = schema
                .as_deref()
                .or(default_schema)
                .unwrap_or(dialect.default_schema())
                .to_string();
            ParsedDdlStatement {
                dialect,
                operation,
                result_schema: (operation == DdlOperation::CreateTable)
                    .then(|| created_table_schema(&schema, table, head.body))
                    .flatten(),
                schema,
                table: table.clone(),
                statement: statement.trim().to_string(),
                schema_diff: schema_diff.clone(),
            }
        })
        .collect()
}

/// The tables a `TRUNCATE [TABLE]` statement names, `None` for any other statement.
#[cfg(feature = "mysql")]
pub(crate) fn parse_truncate_targets(
    dialect: DdlDialect,
    statement: &str,
) -> Option<Vec<(Option<String>, String)>> {
    let text = strip_comments(dialect, statement);
    parse_table_statement(&text)
        .filter(|head| head.verb == TableVerb::Truncate)
        .map(|head| head.tables)
}

/// Extract a captured DDL object from a source statement using a dialect parser.
pub fn extract_captured_ddl(dialect: DdlDialect, message: &str) -> Option<CapturedDdl> {
    parse_ddl_statement(dialect, message).map(ParsedDdlStatement::into_captured)
}

/// Parse schema/table names from CREATE/ALTER/DROP/RENAME TABLE statements for a dialect.
pub fn parse_schema_table_for_dialect(
    dialect: DdlDialect,
    statement: &str,
) -> Option<(String, String)> {
    parse_ddl_statement(dialect, statement).map(|parsed| (parsed.schema, parsed.table))
}

/// Parse a CREATE statement into a normalized schema model for a dialect.
///
/// `None` for every other statement, and for a `CREATE TABLE` that lists no columns
/// (`LIKE other`, `AS SELECT ...`).
pub fn parse_create_table_schema_for_dialect(
    dialect: DdlDialect,
    statement: &str,
) -> Option<TableSchema> {
    parse_ddl_statement(dialect, statement)?.result_schema
}

fn created_table_schema(schema: &str, table: &str, body: &str) -> Option<TableSchema> {
    let columns = body
        .starts_with('(')
        .then(|| extract_columns_from_create(body))
        .filter(|columns| !columns.is_empty())?;
    Some(TableSchema {
        schema: schema.to_string(),
        table: table.to_string(),
        columns,
        primary_keys: extract_primary_keys(body),
        version: 0,
    })
}

/// Parse ALTER TABLE clauses into normalized schema-diff operations.
pub fn parse_alter_table_diff_for_dialect(
    dialect: DdlDialect,
    statement: &str,
) -> Option<SchemaDiff> {
    parse_ddl_statement(dialect, statement)?.schema_diff
}

fn alter_table_diff(clauses: &str) -> Option<SchemaDiff> {
    let mut operations = Vec::new();
    for clause in split_sql_clauses(clauses) {
        if let Some(op) = parse_alter_clause(&clause) {
            if let SchemaDiffOperation::Unsupported {
                clause: ref unsupported_clause,
            } = op
            {
                tracing::warn!(
                    clause = %unsupported_clause,
                    "unsupported ALTER TABLE clause; schema history will not reflect this change"
                );
            }
            operations.push(op);
        }
    }

    if operations.is_empty() {
        None
    } else {
        Some(SchemaDiff { operations })
    }
}
