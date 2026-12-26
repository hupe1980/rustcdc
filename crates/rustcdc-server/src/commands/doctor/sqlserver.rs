use super::{DEADLINE, Report, report, topics::TABLE_LIMIT};
use crate::topic::QualifiedTable;
use rustcdc::{SqlServerSourceConfig, source::sqlserver::SqlServerCaptureStatus as Capture};
use std::collections::BTreeSet;

pub(super) async fn inspect(
    config: &SqlServerSourceConfig,
    primary: bool,
    collect: bool,
) -> (Vec<Report>, Option<Vec<QualifiedTable>>) {
    let mut tables = BTreeSet::new();
    let observed = config
        .prerequisites_observing_tables(DEADLINE, |schema, table| {
            // Two generations can describe one table. Keep one extra distinct table
            // to detect overflow without treating a prefix as complete.
            if collect && tables.len() <= TABLE_LIMIT {
                tables.insert(QualifiedTable {
                    schema: Some(schema.to_owned()),
                    table: table.to_owned(),
                });
            }
        })
        .await;
    let db = observed.database;
    let owner = "SQL Server administrator";
    let check = |scope, guarantee, value, pass, fail, unknown, fix| {
        let (status, code, action) = match value {
            Some(true) => (
                "pass",
                pass,
                "Verify the capture job and checkpoint separately.",
            ),
            Some(false) => ("fail", fail, fix),
            None => (
                "unknown",
                unknown,
                "Check connectivity, TLS, credentials and database metadata access.",
            ),
        };
        report(scope, owner, guarantee, status, code, action)
    };
    let mut rows = vec![
        check(
            "source.version",
            "Engine meets the connector minimum.",
            db.map(|d| d.version_supported()),
            "sqlserver_version_supported",
            "sqlserver_version_unsupported",
            "sqlserver_version_unknown",
            "Use a supported SQL Server release.",
        ),
        check(
            "source.cdc",
            "Database CDC is enabled.",
            db.map(|d| d.is_cdc_enabled),
            "sqlserver_cdc_enabled",
            "sqlserver_cdc_disabled",
            "sqlserver_cdc_unknown",
            "Verify the database and ask its administrator to enable CDC before streaming.",
        ),
    ];
    if db.is_some_and(|d| d.is_cdc_enabled) {
        rows.push(check(
            "source.metadata",
            "Object SELECT is visible on the three CDC metadata tables.",
            db.and_then(|d| d.metadata_access),
            "sqlserver_metadata_ready",
            "sqlserver_metadata_denied",
            "sqlserver_metadata_unknown",
            "Check SELECT on cdc.change_tables, cdc.captured_columns and cdc.index_columns.",
        ));
    }
    if primary {
        rows.push(check(
            "source.topology",
            "Database is writable.",
            db.and_then(|d| d.writable),
            "sqlserver_writable",
            "sqlserver_primary_required",
            "sqlserver_topology_unknown",
            "Check primary routing and database updateability.",
        ));
    }
    let (status, code, action) = match observed.captures {
        Capture::Unknown if db.is_some_and(|d| !d.is_cdc_enabled) => (
            "skipped",
            "sqlserver_catalog_skipped",
            "Enable database CDC before checking capture instances.",
        ),
        Capture::Unknown => (
            "unknown",
            "sqlserver_catalog_unknown",
            "Check CDC metadata visibility, connection and timeout.",
        ),
        Capture::Denied => (
            "fail",
            "sqlserver_catalog_denied",
            "Check SELECT access to CDC metadata under the capture login.",
        ),
        Capture::Empty => (
            "fail",
            "sqlserver_instances_empty",
            "Verify CDC is enabled on each intended table.",
        ),
        Capture::UnsupportedName => (
            "fail",
            "sqlserver_instance_invalid",
            "Selected capture instance names must contain only ASCII letters, digits or underscores.",
        ),
        Capture::Observed { unmatched: 1.., .. } => (
            "fail",
            "sqlserver_include_unmatched",
            "Check every include pattern against CDC-enabled tables visible to this login.",
        ),
        Capture::Observed { selected: 0, .. } => (
            "fail",
            "sqlserver_tables_excluded",
            "Check exclusions against visible capture instances.",
        ),
        Capture::Observed { .. } => (
            "pass",
            "sqlserver_tables_covered",
            "Verify captured columns and snapshot scope separately.",
        ),
    };
    rows.push(report(
        "source.tables",
        owner,
        "Visible CDC instances match the configured selection.",
        status,
        code,
        action,
    ));
    if let Capture::Observed {
        selected: 1..,
        floors_known,
        rows_readable,
        ..
    } = observed.captures
    {
        rows.push(check(
            "source.rows",
            "Object SELECT is visible on the change table of each selected capture.",
            Some(rows_readable),
            "sqlserver_rows_readable",
            "sqlserver_rows_denied",
            "sqlserver_rows_unknown",
            "Grant the capture login SELECT on cdc.<capture instance>_CT.",
        ));
        let (status, code, action) = if floors_known {
            (
                "pass",
                "sqlserver_floor_ready",
                "Check job progress, retention and checkpoint continuity separately.",
            )
        } else {
            (
                "unknown",
                "sqlserver_floor_unknown",
                "Check capture initialization, gating roles and SELECT on captured columns.",
            )
        };
        rows.push(report(
            "source.floor",
            owner,
            "Each selected capture has a nonzero minimum LSN.",
            status,
            code,
            action,
        ));
    }
    let complete = matches!(
        observed.captures,
        Capture::Observed {
            selected: 1..,
            unmatched: 0,
            ..
        }
    ) && !tables.is_empty()
        && tables.len() <= TABLE_LIMIT;
    (rows, complete.then(|| tables.into_iter().collect()))
}
