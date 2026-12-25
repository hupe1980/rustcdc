use std::sync::Arc;

use async_trait::async_trait;

use crate::core::{Error, Result};

use super::{SqlServerSourceConfig, query};

/// Database observations shared with connector startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SqlServerDatabaseStatus {
    /// Database-level CDC flag. Individual tables require separate setup.
    pub is_cdc_enabled: bool,
    /// SQL Server product major version.
    pub major_version: u32,
    /// Current database updateability. This does not establish leadership.
    pub writable: Option<bool>,
    /// Effective object-level SELECT on the three CDC metadata tables.
    /// Column-level permissions and change-function access remain unverified.
    pub metadata_access: Option<bool>,
}

impl SqlServerDatabaseStatus {
    /// Whether the engine meets the connector minimum.
    pub fn version_supported(&self) -> bool {
        self.major_version >= 13
    }
}

pub(super) async fn database_status(
    client: &mut super::SqlClient,
) -> Result<SqlServerDatabaseStatus> {
    let row = client
        .query(
            "SELECT CAST(is_cdc_enabled AS int),
           CAST(SERVERPROPERTY('ProductMajorVersion') AS int),
           CAST(DATABASEPROPERTYEX(DB_NAME(), 'Updateability') AS nvarchar(32)),
           HAS_PERMS_BY_NAME('cdc.change_tables', 'OBJECT', 'SELECT') &
           HAS_PERMS_BY_NAME('cdc.captured_columns', 'OBJECT', 'SELECT') &
           HAS_PERMS_BY_NAME('cdc.index_columns', 'OBJECT', 'SELECT')
         FROM sys.databases WHERE database_id = DB_ID()",
            &[],
        )
        .await
        .map_err(|e| Error::SourceError(format!("sqlserver database query failed: {e}")))?
        .into_row()
        .await
        .map_err(|e| Error::SourceError(format!("sqlserver database result failed: {e}")))?
        .ok_or_else(|| Error::SourceError("sqlserver database metadata unavailable".into()))?;
    let number = |index: usize| {
        row.try_get::<i32, _>(index)
            .ok()
            .flatten()
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| Error::SourceError("invalid sqlserver database metadata".into()))
    };
    Ok(SqlServerDatabaseStatus {
        is_cdc_enabled: number(0)? == 1,
        major_version: number(1)?,
        metadata_access: row
            .try_get::<i32, _>(3)
            .ok()
            .flatten()
            .map(|value| value == 1),
        writable: match row.try_get::<&str, _>(2).ok().flatten() {
            Some("READ_WRITE") => Some(true),
            Some("READ_ONLY") => Some(false),
            _ => None,
        },
    })
}

#[async_trait]
pub(super) trait SqlServerPrereqProbe: Send + Sync {
    async fn probe(&self, config: &SqlServerSourceConfig) -> Result<SqlServerDatabaseStatus>;
    async fn heartbeat(&self, config: &SqlServerSourceConfig) -> Result<()>;
}

pub(super) struct LiveSqlServerPrereqProbe {
    connection_slots: Arc<tokio::sync::Semaphore>,
}

impl LiveSqlServerPrereqProbe {
    pub(super) fn new(pool_size: usize) -> Self {
        Self {
            connection_slots: Arc::new(tokio::sync::Semaphore::new(pool_size.max(1))),
        }
    }
}

#[async_trait]
impl SqlServerPrereqProbe for LiveSqlServerPrereqProbe {
    async fn probe(&self, config: &SqlServerSourceConfig) -> Result<SqlServerDatabaseStatus> {
        let _permit = self.connection_slots.acquire().await.map_err(|_| {
            Error::StateError("sqlserver connection pool semaphore was closed".into())
        })?;
        let mut client = query::connect_client(config).await?;

        database_status(&mut client).await
    }

    async fn heartbeat(&self, config: &SqlServerSourceConfig) -> Result<()> {
        let _permit = self.connection_slots.acquire().await.map_err(|_| {
            Error::StateError("sqlserver connection pool semaphore was closed".into())
        })?;
        let mut client = query::connect_client(config).await?;
        let _ = query::query_u32(&mut client, "heartbeat", "SELECT 1").await?;
        Ok(())
    }
}

/// Read-only observations. Failure to scan capture instances preserves database evidence.
#[derive(Debug, Default)]
pub struct SqlServerPrerequisites {
    /// None when the database query could not complete.
    pub database: Option<SqlServerDatabaseStatus>,
    /// Visibility of the current capture instances.
    pub captures: SqlServerCaptureStatus,
}

/// A successful scan describes current metadata only. It cannot certify job health.
#[derive(Debug, Default, PartialEq, Eq)]
pub enum SqlServerCaptureStatus {
    /// A timeout, missing metadata or unavailable connection interrupted inspection.
    #[default]
    Unknown,
    /// SQL Server explicitly denied catalog access.
    Denied,
    /// CDC is enabled but no capture instances exist in the visible catalog.
    Empty,
    /// A selected capture instance cannot be used in a change function name.
    UnsupportedName,
    /// All catalog rows were inspected.
    Observed {
        /// Selected instances, including both generations during rollover.
        selected: usize,
        /// Include patterns matching no source table.
        unmatched: usize,
        /// Every selected instance returned a nonzero minimum LSN.
        floors_known: bool,
    },
}

impl SqlServerSourceConfig {
    /// Inspect local CDC evidence without starting capture or modifying the database.
    ///
    /// The callback sees sensitive names, possibly twice during rollover. Discard its
    /// output unless the catalog scan completed. Keep callback work short and synchronous.
    pub async fn prerequisites_observing_tables(
        &self,
        deadline: std::time::Duration,
        mut observe: impl FnMut(&str, &str),
    ) -> SqlServerPrerequisites {
        let mut result = SqlServerPrerequisites::default();
        let _ = tokio::time::timeout(deadline, async {
            self.validate().ok()?;
            let mut client = query::connect_client(self).await.ok()?;
            let database = database_status(&mut client).await.ok()?;
            result.database = Some(database);
            if database.is_cdc_enabled {
                result.captures = self
                    .inspect_captures(&mut client, &mut observe)
                    .await
                    .unwrap_or_else(|e| {
                        if e.code() == Some(229) {
                            SqlServerCaptureStatus::Denied
                        } else {
                            SqlServerCaptureStatus::Unknown
                        }
                    });
            }
            Some(())
        })
        .await;
        result
    }

    async fn inspect_captures(
        &self,
        client: &mut super::SqlClient,
        observe: &mut impl FnMut(&str, &str),
    ) -> std::result::Result<SqlServerCaptureStatus, tiberius::error::Error> {
        use SqlServerCaptureStatus as Status;
        use futures_util::TryStreamExt;
        let mut rows = client.query(super::CAPTURE_CATALOG, &[]).await?;
        let mut matched = vec![false; self.table_include_list.len()];
        let mut any = false;
        let mut selected = 0;
        let mut floors_known = true;
        while let Some(item) = rows.try_next().await? {
            let Some(row) = item.into_row() else { continue };
            any = true;
            let (Some(instance), Some(schema), Some(table)) = (
                row.try_get::<&str, _>(0)?,
                row.try_get::<&str, _>(1)?,
                row.try_get::<&str, _>(2)?,
            ) else {
                return Ok(Status::Unknown);
            };
            if !crate::source::select_table(
                Some(schema),
                table,
                &self.table_include_list,
                &self.table_exclude_list,
                Some(&mut matched),
            ) {
                continue;
            }
            if super::validate_capture_instance_name(instance).is_err() {
                return Ok(Status::UnsupportedName);
            }
            // SQL Server can return all zeroes when the caller lacks access.
            floors_known &= row
                .try_get::<&str, _>(3)?
                .and_then(|hex| super::parser::lsn_hex_to_bytes(hex).ok())
                .is_some_and(|lsn| lsn != [0; 10]);
            selected += 1;
            observe(schema, table);
        }
        Ok(if !any {
            Status::Empty
        } else {
            Status::Observed {
                selected,
                unmatched: matched.iter().filter(|v| !**v).count(),
                floors_known: selected > 0 && floors_known,
            }
        })
    }
}
