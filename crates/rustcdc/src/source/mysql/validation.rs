//! One connection for all observations. Keep settings already read when a later
//! query stalls or the account cannot read binary log coordinates.
use super::{MysqlSourceConfig, ServerFlavor};
use mysql_async::{Conn, Row, prelude::Queryable};
use std::time::Duration;

/// Local server defaults and direct grants. Missing evidence is unknown.
/// Writer sessions and events already retained in the binlog may differ.
#[derive(Default, Debug)]
pub struct MysqlPrerequisites {
    /// Global read_only is off. This cannot prove a unique primary.
    pub writable: Option<bool>,
    /// Global binary logging is enabled.
    pub binlog_enabled: Option<bool>,
    /// MySQL GTID mode is ON.
    pub gtid_mode_enabled: Option<bool>,
    /// Default binlog format is ROW.
    pub binlog_format_row: Option<bool>,
    /// Full column metadata is enabled.
    pub full_metadata: Option<bool>,
    /// Complete row images are enabled.
    pub full_image: Option<bool>,
    /// JSON diffs are disabled. Absent on MariaDB.
    pub complete_json: Option<bool>,
    /// Binlog events are not compressed (`log_bin_compress`). Absent on MySQL, whose
    /// transaction compression is supported.
    pub uncompressed_events: Option<bool>,
    /// Direct global REPLICATION SLAVE grant was observed.
    pub replication: Option<bool>,
    /// The account can read a nonempty binary log filename and valid position.
    pub position: Option<bool>,
}

pub(super) fn writable(value: &str) -> Option<bool> {
    match value.to_ascii_uppercase().as_str() {
        "OFF" | "0" => Some(true),
        "ON" | "1" | "NO_LOCK" | "NO_LOCK_NO_ADMIN" => Some(false),
        _ => None,
    }
}

/// Visible persistent tables matching the same filters as binlog row events.
/// The login can miss tables that still appear in the replication stream.
#[derive(Debug, Default, PartialEq, Eq)]
pub enum MysqlTableSelection {
    /// Inspection was skipped, failed or timed out.
    #[default]
    Unknown,
    /// No selected base table was visible.
    Empty,
    /// At least one configured include matched no visible base table.
    Unmatched,
    /// The caller's budget was exceeded. No partial selection is returned.
    TooLarge,
    /// Complete for this catalog view. Pairs contain sensitive database and table names.
    Visible(Vec<(String, String)>),
}

impl MysqlSourceConfig {
    /// Inspect local capture prerequisites without registering a replica.
    /// A timeout or denied read leaves unobserved evidence unknown.
    pub async fn prerequisites(&self, deadline: Duration) -> MysqlPrerequisites {
        self.inspect(deadline, None).await.0
    }

    /// Also inspect current visible tables across databases on the same connection.
    /// The default database does not constrain a replication stream. At most
    /// `limit` matching names are retained under the shared deadline.
    pub async fn prerequisites_with_tables(
        &self,
        deadline: Duration,
        limit: usize,
    ) -> (MysqlPrerequisites, MysqlTableSelection) {
        self.inspect(deadline, Some(limit)).await
    }

    async fn inspect(
        &self,
        deadline: Duration,
        limit: Option<usize>,
    ) -> (MysqlPrerequisites, MysqlTableSelection) {
        let mut result = MysqlPrerequisites::default();
        let selection = tokio::time::timeout(deadline, async {
            self.validate().ok()?;
            let mut conn = Conn::new(self.build_pool_opts().ok()?).await.ok()?;
            result.observe(&mut conn, self.server_flavor).await;
            self.visible_tables(&mut conn, limit?).await
        })
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
        (result, selection)
    }

    async fn visible_tables(&self, conn: &mut Conn, limit: usize) -> Option<MysqlTableSelection> {
        use MysqlTableSelection as Selection;
        let mut matched = vec![false; self.table_include_list.len()];
        let mut tables = Vec::new();
        let mut rows = conn
            .query_iter(
                "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES
             WHERE TABLE_TYPE IN ('BASE TABLE','SYSTEM VERSIONED')",
            )
            .await
            .ok()?;
        while let Some(row) = rows.next().await.ok()? {
            let schema = row.get_opt::<String, _>(0)?.ok()?;
            let table = row.get_opt::<String, _>(1)?.ok()?;
            if crate::source::select_table(
                Some(&schema),
                &table,
                &self.table_include_list,
                &self.table_exclude_list,
                Some(&mut matched),
            ) {
                if tables.len() == limit {
                    return Some(Selection::TooLarge);
                }
                tables.push((schema, table));
            }
        }
        Some(if matched.contains(&false) {
            Selection::Unmatched
        } else if tables.is_empty() {
            Selection::Empty
        } else {
            // Keep collision diagnosis independent of the database's catalog order.
            tables.sort_unstable();
            Selection::Visible(tables)
        })
    }
}

impl MysqlPrerequisites {
    pub(super) async fn observe(&mut self, conn: &mut Conn, flavor: ServerFlavor) {
        if let Ok(rows) = conn
            .query::<Row, _>(
                "SHOW GLOBAL VARIABLES WHERE Variable_name IN
            ('log_bin','gtid_mode','binlog_format','binlog_row_metadata',
             'binlog_row_image','binlog_row_value_options','log_bin_compress',
             'read_only')",
            )
            .await
        {
            for row in rows {
                let (Some(Ok(key)), Some(Ok(value))) =
                    (row.get_opt::<String, _>(0), row.get_opt::<String, _>(1))
                else {
                    continue;
                };
                match key.to_ascii_lowercase().as_str() {
                    "log_bin" => self.binlog_enabled = Some(value.eq_ignore_ascii_case("ON")),
                    "gtid_mode" => self.gtid_mode_enabled = Some(value.eq_ignore_ascii_case("ON")),
                    "binlog_format" => {
                        self.binlog_format_row = Some(value.eq_ignore_ascii_case("ROW"))
                    }
                    "binlog_row_metadata" => {
                        self.full_metadata = Some(value.eq_ignore_ascii_case("FULL"))
                    }
                    "binlog_row_image" => {
                        self.full_image = Some(value.eq_ignore_ascii_case("FULL"))
                    }
                    "binlog_row_value_options" => self.complete_json = Some(value.is_empty()),
                    "log_bin_compress" => {
                        self.uncompressed_events = Some(value.eq_ignore_ascii_case("OFF"))
                    }
                    "read_only" => self.writable = writable(&value),
                    _ => {}
                }
            }
        }

        // Match the authenticated account, including its grant host. SHOW GRANTS
        // may include password hashes, role names and unrelated database grants.
        if let Ok(row) = conn
            .query_first::<Row, _>(
                "SELECT 1 FROM information_schema.USER_PRIVILEGES
             WHERE PRIVILEGE_TYPE = 'REPLICATION SLAVE'
               AND CAST(GRANTEE AS BINARY) = CAST(CONCAT(
                 QUOTE(LEFT(CURRENT_USER(), CHAR_LENGTH(CURRENT_USER()) -
                       CHAR_LENGTH(SUBSTRING_INDEX(CURRENT_USER(), '@', -1)) - 1)),
                 '@', QUOTE(SUBSTRING_INDEX(CURRENT_USER(), '@', -1))) AS BINARY)
             LIMIT 1",
            )
            .await
        {
            self.replication = Some(row.is_some());
        }
        let query = match flavor {
            ServerFlavor::Mysql => "SHOW BINARY LOG STATUS",
            ServerFlavor::MariaDb => "SHOW MASTER STATUS",
        };
        if let Ok(row) = conn.query_first::<Row, _>(query).await {
            self.position = Some(row.is_some_and(|r| {
                matches!(r.get_opt::<String,_>(0), Some(Ok(file)) if !file.is_empty())
                    && matches!(r.get_opt::<u64, _>(1), Some(Ok(4..)))
            }));
        }
    }

    /// MariaDB need not expose the MySQL JSON option.
    pub fn check_json(&self, config: &MysqlSourceConfig) -> bool {
        config.server_flavor == ServerFlavor::Mysql || self.complete_json.is_some()
    }

    pub(super) fn validate(&self, config: &MysqlSourceConfig) -> crate::core::Result<()> {
        for (required, observed, message) in [
            (
                true,
                self.binlog_enabled,
                "enable binary logging (log_bin=ON)",
            ),
            (
                config.gtid_mode_enabled,
                self.gtid_mode_enabled,
                "GTID mode is required but not enabled",
            ),
            (
                config.binlog_format_check,
                self.binlog_format_row,
                "binlog_format must be ROW for CDC",
            ),
            (
                true,
                self.full_metadata,
                "binlog_row_metadata must be FULL for column names and primary keys",
            ),
            (
                true,
                self.full_image,
                "binlog_row_image must be FULL to prevent partial updates",
            ),
            (
                self.check_json(config),
                self.complete_json,
                "binlog_row_value_options must be empty to prevent JSON diffs",
            ),
            (
                self.uncompressed_events.is_some(),
                self.uncompressed_events,
                "log_bin_compress must be OFF: compressed binlog events cannot be decoded",
            ),
            (
                true,
                self.replication,
                "verify a direct global REPLICATION SLAVE grant for the capture account",
            ),
            (
                true,
                self.position,
                "verify binary log status access (REPLICATION CLIENT or BINLOG MONITOR)",
            ),
        ] {
            if required && observed != Some(true) {
                return Err(crate::core::Error::SourceError(format!(
                    "binlog prerequisite failed or unavailable: {message}"
                )));
            }
        }
        Ok(())
    }
}
