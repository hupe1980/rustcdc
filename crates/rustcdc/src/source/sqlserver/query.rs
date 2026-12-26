use std::time::Duration;

use tokio::net::TcpStream;
use tokio_util::compat::TokioAsyncWriteCompatExt;

use crate::core::{Error, Result};

use super::{SqlClient, SqlServerDatabaseStatus, SqlServerSourceConfig};

pub(super) async fn connect_client(config: &SqlServerSourceConfig) -> Result<SqlClient> {
    let tcp = tokio::time::timeout(
        Duration::from_secs(config.conn_timeout_secs),
        TcpStream::connect((config.host.as_str(), config.port)),
    )
    .await
    .map_err(|_| {
        Error::TimeoutError(format!(
            "sqlserver connection to {}:{} timed out",
            config.host, config.port
        ))
    })?
    .map_err(|error| Error::SourceError(format!("sqlserver tcp connect failed: {error}")))?;
    tcp.set_nodelay(true)
        .map_err(|error| Error::SourceError(format!("sqlserver tcp setup failed: {error}")))?;

    tiberius::Client::connect(config.to_tiberius_config()?, tcp.compat_write())
        .await
        .map_err(|error| Error::SourceError(format!("sqlserver authentication failed: {error}")))
}

/// Run a statement outside `sp_executesql`, which `Client::execute` always goes through: what
/// a `SET` or `BEGIN TRANSACTION` does there is undone when it returns.
pub(super) async fn run_batch(client: &mut SqlClient, batch: &str) -> Result<()> {
    client
        .simple_query(batch)
        .await
        .map_err(|error| Error::SourceError(format!("sqlserver batch '{batch}' failed: {error}")))?
        .into_results()
        .await
        .map_err(|error| {
            Error::SourceError(format!("sqlserver batch '{batch}' failed: {error}"))
        })?;
    Ok(())
}

/// The highest LSN the capture job has harvested, or zero before its first harvest.
pub(super) async fn max_lsn(client: &mut SqlClient) -> Result<[u8; 10]> {
    let row = client
        .query(
            "SELECT sys.fn_varbintohexstr(sys.fn_cdc_get_max_lsn())",
            &[],
        )
        .await
        .map_err(|error| Error::SourceError(format!("sqlserver max LSN query failed: {error}")))?
        .into_row()
        .await
        .map_err(|error| Error::SourceError(format!("sqlserver max LSN decode failed: {error}")))?;
    row.as_ref()
        .and_then(|row| row.get::<&str, _>(0))
        .filter(|hex| !hex.is_empty())
        .map_or(Ok([0; 10]), super::parser::lsn_hex_to_bytes)
}

/// Which copy of the database this is: its server, creation and, where the login may see it, its
/// recovery fork. A forced failover or a restore reuses LSNs for other changes.
///
/// `None` when the server does not say, and then changes carry no log order.
pub(super) async fn database_identity(client: &mut SqlClient) -> Option<String> {
    let answer = async {
        client
            .query(
                "SELECT CONCAT(@@SERVERNAME, '/', d.name, '/', \
                               CONVERT(nvarchar(33), d.create_date, 126), '/', \
                               CONVERT(nvarchar(36), r.recovery_fork_guid)) \
                 FROM sys.databases d \
                 LEFT JOIN sys.database_recovery_status r ON r.database_id = d.database_id \
                 WHERE d.database_id = DB_ID()",
                &[],
            )
            .await?
            .into_row()
            .await
    }
    .await;
    match answer {
        Ok(row) => row.and_then(|row| row.get::<&str, _>(0).map(ToOwned::to_owned)),
        Err(error) => {
            tracing::warn!(
                target: "rustcdc::source::sqlserver",
                %error,
                "the server does not identify its database, so changes carry no log order: after \
                 a crash a sink that resumes by it repeats changes instead of skipping them",
            );
            None
        }
    }
}

/// The primary key of a table, in key order, as [`KeyColumn`](super::parser::KeyColumn) wants
/// it: names, and types with their collation.
pub(super) async fn load_key_columns(
    client: &mut SqlClient,
    schema: &str,
    table: &str,
) -> Result<Vec<(String, String)>> {
    let fail = |error: String| {
        Error::SourceError(format!(
            "sqlserver primary key query failed for '{schema}.{table}': {error}"
        ))
    };
    // The base type, not the alias a column may be declared with.
    let rows = client
        .query(
            "SELECT c.name, t.name, c.max_length, c.precision, c.scale, c.is_computed, \
                    c.collation_name \
             FROM sys.indexes i \
             JOIN sys.index_columns ic \
               ON ic.object_id = i.object_id AND ic.index_id = i.index_id \
             JOIN sys.columns c \
               ON c.object_id = ic.object_id AND c.column_id = ic.column_id \
             LEFT JOIN sys.types t ON t.user_type_id = c.system_type_id \
             WHERE i.is_primary_key = 1 AND i.object_id = OBJECT_ID(@P1) \
             ORDER BY ic.key_ordinal",
            &[&super::parser::qualified_table_name(schema, table)],
        )
        .await
        .map_err(|error| fail(error.to_string()))?
        .into_first_result()
        .await
        .map_err(|error| fail(error.to_string()))?;
    rows.iter()
        .map(|row| {
            let name = row.get::<&str, _>(0).unwrap_or_default().to_string();
            if row.get::<bool, _>(5) == Some(true) {
                return Err(fail(format!(
                    "key column '{name}' is computed, and change tables hold NULL for it"
                )));
            }
            let base = row
                .get::<&str, _>(1)
                .ok_or_else(|| fail(format!("key column '{name}' has a CLR type")))?;
            let mut spec = super::format_sqlserver_type(
                base,
                row.get::<i16, _>(2).unwrap_or(0),
                row.get::<u8, _>(3).unwrap_or(0),
                row.get::<u8, _>(4).unwrap_or(0),
            );
            if let Some(collation) = row.get::<&str, _>(6) {
                spec = format!("{spec} COLLATE {collation}");
            }
            Ok((name, spec))
        })
        .collect()
}

pub(super) async fn query_i32(client: &mut SqlClient, operation: &str, query: &str) -> Result<i32> {
    let rows = client
        .query(query, &[])
        .await
        .map_err(|error| Error::SourceError(format!("sqlserver query failed: {error}")))?
        .into_first_result()
        .await
        .map_err(|error| Error::SourceError(format!("sqlserver result decode failed: {error}")))?;

    let row = rows.into_iter().next().ok_or_else(|| {
        Error::SourceError(format!(
            "sqlserver operation '{operation}' returned no rows"
        ))
    })?;
    row.get::<i32, _>(0).ok_or_else(|| {
        Error::SourceError(format!("sqlserver operation '{operation}' returned NULL"))
    })
}

pub(super) fn validate_prereq_snapshot(
    config: &SqlServerSourceConfig,
    snapshot: &SqlServerDatabaseStatus,
) -> Result<()> {
    if config.cdc_enabled && !snapshot.is_cdc_enabled {
        return Err(Error::SourceError(
            "sqlserver CDC is disabled on target database".into(),
        ));
    }
    if snapshot.is_cdc_enabled && snapshot.metadata_access != Some(true) {
        return Err(Error::SourceError(
            "sqlserver requires visible SELECT access to cdc.change_tables, cdc.captured_columns and cdc.index_columns".into(),
        ));
    }
    if !snapshot.version_supported() {
        return Err(Error::SourceError(format!(
            "sqlserver version {} is not supported; requires SQL Server 2016+",
            snapshot.major_version
        )));
    }
    Ok(())
}
