#[cfg(feature = "sqlserver")]
mod sqlserver;
mod topics;
use crate::{
    cli::DoctorCheck,
    config::{self, schema::StateBackend},
    error::AppError,
    state::offset::remote::{self, ObservationError},
};
use std::{io::Write, path::Path, time::Duration};

#[derive(Clone, Copy, PartialEq)]
enum Finding {
    Available,
    Held,
    Missing,
    Invalid,
    Unknown,
    Timeout,
    Unsupported,
    Config,
}

#[derive(serde::Serialize)]
struct Report {
    #[serde(skip_serializing_if = "Option::is_none")]
    route_index: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    topics: Option<topics::Counts>,
    code: &'static str,
    status: &'static str,
    scope: &'static str,
    observed_at: String,
    owner: &'static str,
    guarantee: &'static str,
    action: &'static str,
    verify: &'static str,
    #[cfg(feature = "postgres")]
    #[serde(skip_serializing_if = "Option::is_none")]
    snapshot_index: Option<usize>,
    #[cfg(feature = "postgres")]
    #[serde(skip_serializing_if = "Option::is_none")]
    coverage: Option<rustcdc::source::postgres::PostgresPublicationCoverage>,
}

impl Finding {
    // All report strings are fixed. Even a parser error can contain a password.
    fn report(self) -> Report {
        let operator = "pipeline operator";
        let admin = "state administrator";
        let (code, status, owner, action) = match self {
            Self::Available => (
                "checkpoint_available",
                "pass",
                operator,
                "No active lease observed. Startup must still acquire the lease. Write access is unverified.",
            ),
            Self::Held => (
                "checkpoint_held",
                "fail",
                operator,
                "Check the active writer. Stop it before a planned handover or wait for its lease to expire.",
            ),
            Self::Missing => (
                "checkpoint_missing",
                "fail",
                admin,
                "Verify the namespace and access. Restore lost state. Use init-state only for a new pipeline.",
            ),
            Self::Invalid => (
                "checkpoint_invalid",
                "fail",
                admin,
                "Stop writers and verify the stored record. Recover from trusted state before restarting.",
            ),
            Self::Unknown => (
                "checkpoint_unverified",
                "unknown",
                admin,
                "Check connectivity, permissions, TLS and store durability settings.",
            ),
            Self::Timeout => (
                "checkpoint_timeout",
                "unknown",
                admin,
                "Check store responsiveness and local configuration access before retrying.",
            ),
            Self::Unsupported => (
                "checkpoint_unsupported",
                "unsupported",
                operator,
                "This check supports only PostgreSQL and Redis offset stores.",
            ),
            Self::Config => (
                "configuration_invalid",
                "fail",
                operator,
                "Check the configuration file and secret references locally with validate-config.",
            ),
        };
        Report {
            code,
            status,
            owner,
            action,
            scope: "state.offset",
            observed_at: crate::rfc3339::auto_si_offset(jiff::Timestamp::now()),
            guarantee: "A readable remote checkpoint namespace with no active lease at observation time.",
            verify: "rustcdc doctor state --config-file FILE",
            #[cfg(feature = "postgres")]
            snapshot_index: None,
            route_index: None,
            topics: None,
            #[cfg(feature = "postgres")]
            coverage: None,
        }
    }
}

fn supports_remote(backend: &StateBackend) -> bool {
    matches!(
        backend,
        StateBackend::Postgresql(_) | StateBackend::Redis(_)
    )
}

async fn state(backend: &StateBackend) -> Finding {
    if !supports_remote(backend) {
        return Finding::Unsupported;
    }
    match remote::observe(backend).await {
        Ok(obs) if obs.held => Finding::Held,
        Ok(_) => Finding::Available,
        Err(ObservationError::Missing) => Finding::Missing,
        Err(ObservationError::Invalid) => Finding::Invalid,
        Err(ObservationError::Unknown) => Finding::Unknown,
        Err(ObservationError::Timeout) => Finding::Timeout,
    }
}

const VERIFY: &str = "rustcdc doctor pipeline --config-file FILE";
const DEADLINE: Duration = Duration::from_secs(5);

fn report(
    scope: &'static str,
    owner: &'static str,
    guarantee: &'static str,
    status: &'static str,
    code: &'static str,
    action: &'static str,
) -> Report {
    Report {
        scope,
        owner,
        guarantee,
        status,
        code,
        action,
        verify: VERIFY,
        #[cfg(feature = "postgres")]
        snapshot_index: None,
        route_index: None,
        topics: None,
        #[cfg(feature = "postgres")]
        coverage: None,
        observed_at: crate::rfc3339::auto_si_offset(jiff::Timestamp::now()),
    }
}

#[cfg(feature = "postgres")]
fn slot_report(slot: Option<rustcdc::source::postgres::PostgresSlotStatus>) -> Report {
    use rustcdc::source::postgres::PostgresSlotStatus::*;
    let (status, code, action) = match slot {
        Some(Compatible) => (
            "pass",
            "postgres_slot_compatible",
            "Verify checkpoint continuity before capture.",
        ),
        Some(Missing) => (
            "fail",
            "postgres_slot_missing",
            "Check cluster and slot name. Recover lost progress before restart. Provision only for a new pipeline.",
        ),
        Some(Physical) => (
            "fail",
            "postgres_slot_physical",
            "Select a logical pgoutput slot. Leave the physical replica slot intact.",
        ),
        Some(WrongDatabase) => (
            "fail",
            "postgres_slot_wrong_database",
            "Verify the source database and slot pairing. Slot names are cluster-wide.",
        ),
        Some(WrongPlugin) => (
            "fail",
            "postgres_slot_wrong_plugin",
            "Verify the slot uses pgoutput. Preserve the existing decoder's slot.",
        ),
        Some(Temporary) => (
            "fail",
            "postgres_slot_temporary",
            "Select a persistent slot. A temporary slot disappears with its session.",
        ),
        Some(Active) => (
            "fail",
            "postgres_slot_active",
            "Identify the active consumer. For a planned handover, stop it cleanly and wait for release.",
        ),
        Some(SyncedStandby) => (
            "fail",
            "postgres_slot_synced_standby",
            "Verify the intended primary and promotion state before capture.",
        ),
        Some(Invalidated) => (
            "fail",
            "postgres_slot_invalidated",
            "Stop capture and reconcile the gap. Recover from trusted history or plan a fresh snapshot.",
        ),
        None => (
            "unknown",
            "postgres_slot_unknown",
            "Check connection, TLS and access to pg_replication_slots.",
        ),
    };
    report(
        "source.slot",
        "PostgreSQL administrator",
        "An idle, persistent pgoutput slot in this database with no observed invalidation. Replay continuity is unverified.",
        status,
        code,
        action,
    )
}

#[cfg(feature = "postgres")]
fn publication_reports(observed: &rustcdc::source::postgres::PostgresPrerequisites) -> [Report; 3] {
    let owner = "PostgreSQL administrator";
    let tables = |status, code, action| Report {
        coverage: observed.coverage,
        ..report(
            "source.tables",
            owner,
            "At least one published relation selected and every include matched.",
            status,
            code,
            action,
        )
    };
    let identity = |status, code, action| {
        report(
            "source.replica_identity",
            owner,
            "Selected relations have replica identity where UPDATE or DELETE is published.",
            status,
            code,
            action,
        )
    };
    let projection = |status, code, action| {
        report(
            "source.projection",
            owner,
            "No publication predicates or omitted ordinary columns on selected relations.",
            status,
            code,
            action,
        )
    };
    let skipped = "Verify the publication and table selection first.";
    let Some(c) = observed.coverage else {
        if observed.publication == Some(false) {
            return [
                tables("skipped", "postgres_tables_skipped", skipped),
                identity("skipped", "postgres_identity_skipped", skipped),
                projection("skipped", "postgres_projection_skipped", skipped),
            ];
        }
        let action = "Check connectivity, catalog access and publication scan time.";
        return [
            tables("unknown", "postgres_tables_unknown", action),
            identity("unknown", "postgres_identity_unknown", action),
            projection("unknown", "postgres_projection_unknown", action),
        ];
    };
    let membership = if c.published == 0 {
        tables(
            "fail",
            "postgres_publication_empty",
            "Verify the publication contains the intended tables in this database.",
        )
    } else if c.first_unmatched_include.is_some() {
        tables(
            "fail",
            "postgres_include_unmatched",
            "Check the unmatched table_include_list entry against pg_publication_tables and partition routing.",
        )
    } else if c.selected == 0 {
        tables(
            "fail",
            "postgres_tables_excluded",
            "Check table_exclude_list against the published relations.",
        )
    } else {
        tables(
            "pass",
            "postgres_tables_covered",
            "Verify that the current matches cover all intended tables.",
        )
    };
    let keys = if c.selected == 0 {
        identity("skipped", "postgres_identity_skipped", skipped)
    } else if !c.requires_identity {
        identity(
            "pass",
            "postgres_identity_not_required",
            "Neither UPDATE nor DELETE is published.",
        )
    } else if c.missing_identity > 0 {
        identity(
            "fail",
            "postgres_identity_missing",
            "Check replica identity on selected tables. Verify an immediate primary key, a replica identity index or FULL.",
        )
    } else {
        identity(
            "pass",
            "postgres_identity_ready",
            "Verify destination key requirements separately.",
        )
    };
    let shape = if c.selected == 0 {
        projection("skipped", "postgres_projection_skipped", skipped)
    } else if c.row_filters > 0 || c.column_lists > 0 {
        projection(
            "unknown",
            "postgres_projection_review",
            "Review publication filters and column lists against snapshot scope and downstream expectations.",
        )
    } else {
        projection(
            "pass",
            "postgres_projection_clear",
            "Verify generated columns and snapshot scope separately.",
        )
    };
    [membership, keys, shape]
}

#[cfg(feature = "postgres")]
fn snapshot_report(observed: &rustcdc::source::postgres::PostgresPrerequisites) -> Report {
    use rustcdc::source::postgres::SnapshotIssue;
    let (status, code, action, index) = match observed.coverage {
        None if observed.publication == Some(false) => (
            "skipped",
            "postgres_snapshot_skipped",
            "Verify the publication first.",
            None,
        ),
        None => (
            "unknown",
            "postgres_snapshot_unknown",
            "Verify catalog access and retry.",
            None,
        ),
        Some(c) => match c.snapshot_issue {
            None => (
                "pass",
                "postgres_snapshot_covered",
                "Check SELECT access, partitions and row filters separately.",
                None,
            ),
            Some((index, reason)) => {
                let (code, action) = match reason {
                    SnapshotIssue::Invalid => (
                        "postgres_snapshot_invalid",
                        "Use an exact table reference, optionally qualified by schema.",
                    ),
                    SnapshotIssue::Unpublished => (
                        "postgres_snapshot_unpublished",
                        "Check the exact schema, table and publication membership.",
                    ),
                    SnapshotIssue::Excluded => (
                        "postgres_snapshot_excluded",
                        "Review stream selection or confirm a snapshot-only backfill is intended.",
                    ),
                    SnapshotIssue::MissingKey => (
                        "postgres_snapshot_key_missing",
                        "Choose a table with a primary key. Replica identity alone is insufficient.",
                    ),
                };
                ("fail", code, action, Some(index))
            }
        },
    };
    Report {
        snapshot_index: index,
        ..report(
            "source.snapshot",
            "pipeline operator",
            "Startup tables match selected published relations with primary keys.",
            status,
            code,
            action,
        )
    }
}

#[cfg(feature = "postgres")]
fn failover_report(observed: rustcdc::source::postgres::PostgresFailoverStatus) -> Report {
    use rustcdc::source::postgres::PostgresFailoverStatus::*;
    let (status, code, action) = match observed {
        Unsupported => (
            "unsupported",
            "postgres_failover_unsupported",
            "Use PostgreSQL 17 or later for failover slots.",
        ),
        Disabled => (
            "fail",
            "postgres_failover_disabled",
            "The existing slot lacks the requested failover flag. Preserve its progress and plan migration with the administrator.",
        ),
        Unlisted => (
            "fail",
            "postgres_failover_unlisted",
            "List the intended standby physical slots in synchronized_standby_slots. Verify each standby separately.",
        ),
        PhysicalUnready => (
            "fail",
            "postgres_failover_physical_unready",
            "Check every listed physical slot for activity, persistence and retained WAL. Failover decoding can stall.",
        ),
        PrimaryConfigured => (
            "pass",
            "postgres_failover_primary_configured",
            "Verify the intended standby is listed, synchronized and ahead of the consumer before promotion.",
        ),
        SyncOff => (
            "fail",
            "postgres_failover_sync_off",
            "Check sync_replication_slots, hot_standby_feedback and primary_slot_name. Verify dbname locally without sharing credentials.",
        ),
        StandbyUnready => (
            "fail",
            "postgres_failover_standby_unready",
            "Verify the synced slot is present, persistent and valid. Investigate synchronization skips before promotion.",
        ),
        StandbySynced => (
            "pass",
            "postgres_failover_standby_synced",
            "Compare the standby position with the consumer and verify primary synchronization before promotion.",
        ),
        Unknown => (
            "unknown",
            "postgres_failover_unknown",
            "Verify the slot binding, server version, catalog access and connectivity.",
        ),
    };
    report(
        "source.failover",
        "PostgreSQL administrator",
        "Local failover prerequisites only. Remote synchronization and promotion safety are unverified.",
        status,
        code,
        action,
    )
}

#[cfg(feature = "postgres")]
fn standby_wal(wal: Option<bool>) -> Report {
    let (status, code) = match wal {
        Some(true) => ("pass", "postgres_standby_wal_compatible"),
        Some(false) => ("fail", "postgres_standby_wal_incompatible"),
        None => ("unknown", "postgres_standby_wal_unknown"),
    };
    report(
        "source.wal",
        "PostgreSQL administrator",
        "Standby supports decoding and upstream WAL is logical.",
        status,
        code,
        "Standby decoding requires PostgreSQL 16+. Check wal_level on both servers through 18, then effective_wal_level on 19+.",
    )
}

#[cfg(feature = "mysql")]
async fn binlog_reports(
    config: &rustcdc::MysqlSourceConfig,
    primary: bool,
    collect: bool,
) -> (Vec<Report>, Option<Vec<crate::topic::QualifiedTable>>) {
    let (obs, selection) = if collect {
        config
            .prerequisites_with_tables(DEADLINE, topics::TABLE_LIMIT)
            .await
    } else {
        (config.prerequisites(DEADLINE).await, Default::default())
    };
    let mut rows = Vec::new();
    let mut add = |scope, guarantee, value, pass, fail, unknown, fix| {
        let (status, code, action) = match value {
            Some(true) => (
                "pass",
                pass,
                "Check writer sessions and retained events separately.",
            ),
            Some(false) => ("fail", fail, fix),
            None => ("unknown", unknown, fix),
        };
        rows.push(report(
            scope,
            "Database administrator",
            guarantee,
            status,
            code,
            action,
        ));
    };
    if primary {
        add(
            "source.topology",
            "Global read_only is off.",
            obs.writable,
            "binlog_writable",
            "binlog_primary_required",
            "binlog_topology_unknown",
            "Check transport and select the writable primary.",
        );
    }
    add(
        "source.logging",
        "Binary logging is enabled.",
        obs.binlog_enabled,
        "binlog_enabled",
        "binlog_disabled",
        "binlog_logging_unknown",
        "Check transport, account access and log_bin.",
    );
    if config.binlog_format_check {
        add(
            "source.format",
            "Default binlog format is ROW.",
            obs.binlog_format_row,
            "binlog_format_row",
            "binlog_format_incompatible",
            "binlog_format_unknown",
            "Verify binlog_format=ROW on the source.",
        );
    }
    if config.gtid_mode_enabled {
        add(
            "source.gtid",
            "MySQL GTID mode is ON.",
            obs.gtid_mode_enabled,
            "binlog_gtid_enabled",
            "binlog_gtid_disabled",
            "binlog_gtid_unknown",
            "Verify MySQL gtid_mode=ON and the resume strategy.",
        );
    }
    add(
        "source.metadata",
        "Full column metadata is enabled.",
        obs.full_metadata,
        "binlog_metadata_full",
        "binlog_metadata_partial",
        "binlog_metadata_unknown",
        "Verify binlog_row_metadata=FULL for column and key identity.",
    );
    add(
        "source.image",
        "Row images are complete by default.",
        obs.full_image,
        "binlog_image_full",
        "binlog_image_partial",
        "binlog_image_unknown",
        "Verify binlog_row_image=FULL before writing new changes.",
    );
    if obs.check_json(config) {
        add(
            "source.json",
            "JSON diffs are disabled by default.",
            obs.complete_json,
            "binlog_json_complete",
            "binlog_json_partial",
            "binlog_json_unknown",
            "Verify binlog_row_value_options is empty.",
        );
    }
    if config.server_flavor == rustcdc::ServerFlavor::MariaDb {
        add(
            "source.compression",
            "Binary log events are not compressed.",
            obs.uncompressed_events,
            "binlog_events_uncompressed",
            "binlog_events_compressed",
            "binlog_compression_unknown",
            "Verify log_bin_compress=OFF before writing new changes.",
        );
    }
    add(
        "source.position",
        "Binary log coordinates are readable.",
        obs.position,
        "binlog_position_ready",
        "binlog_position_missing",
        "binlog_position_unknown",
        "Verify logging and REPLICATION CLIENT or BINLOG MONITOR access.",
    );
    let (status, code, action) = if obs.replication == Some(true) {
        (
            "pass",
            "binlog_replication_ready",
            "Check snapshot SELECT and LOCK TABLES privileges separately.",
        )
    } else {
        (
            "unknown",
            "binlog_replication_unknown",
            "Verify direct global REPLICATION SLAVE. Role grants cannot be confirmed.",
        )
    };
    rows.push(report(
        "source.replication",
        "Database administrator",
        "Direct global replication grant is visible.",
        status,
        code,
        action,
    ));
    if !collect {
        return (rows, None);
    }
    use rustcdc::source::mysql::MysqlTableSelection as Selection;
    let (status, code, action) = match &selection {
        Selection::Visible(_) => (
            "pass",
            "binlog_tables_visible",
            "Verify hidden and future tables separately. Replication may include other databases.",
        ),
        Selection::Empty => (
            "unknown",
            "binlog_tables_empty",
            "Check catalog visibility and table exclusions.",
        ),
        Selection::Unmatched => (
            "unknown",
            "binlog_include_unmatched",
            "Check each include against visible base tables and verify the reader's grants.",
        ),
        Selection::TooLarge => (
            "unknown",
            "binlog_tables_limit",
            "Narrow the selection to at most 4096 tables or verify destinations separately.",
        ),
        Selection::Unknown => (
            "unknown",
            "binlog_tables_unknown",
            "Check connectivity and access to information_schema.TABLES.",
        ),
    };
    rows.push(report(
        "source.tables",
        "Database administrator",
        "Current visible base tables match the stream filters across databases.",
        status,
        code,
        action,
    ));
    let tables = match selection {
        Selection::Visible(names) => Some(
            names
                .into_iter()
                .map(|(schema, table)| crate::topic::QualifiedTable {
                    schema: Some(schema),
                    table,
                })
                .collect(),
        ),
        _ => None,
    };
    (rows, tables)
}

async fn source(
    config: &config::AppConfig,
    collect: bool,
) -> (Vec<Report>, Option<Vec<crate::topic::QualifiedTable>>) {
    #[cfg(feature = "postgres")]
    {
        use config::schema::SourceDriver;
        #[allow(irrefutable_let_patterns)]
        if let SourceDriver::Postgres(pg) = &config.source.driver {
            let client = rustcdc::PostgresConnection::new(pg.clone());
            let snapshots = config
                .incremental_snapshot
                .as_ref()
                .map_or(config.snapshot_tables.as_slice(), |inc| {
                    inc.tables.as_slice()
                });
            let mut selected = Vec::new();
            let observations = client
                .prerequisites_observing_tables(DEADLINE, snapshots, |schema, table| {
                    if collect && selected.len() < topics::TABLE_LIMIT {
                        selected.push(crate::topic::QualifiedTable {
                            schema: Some(schema.to_owned()),
                            table: table.to_owned(),
                        });
                    }
                })
                .await
                .unwrap_or_default();
            let check = |scope, guarantee, value, pass, fail, unknown, fix| {
                let (status, code, action) = match value {
                    Some(true) => (
                        "pass",
                        pass,
                        "No action for this check. Startup must validate the live source.",
                    ),
                    Some(false) => ("fail", fail, fix),
                    None => (
                        "unknown",
                        unknown,
                        "Check connection, TLS and catalog permissions on the primary.",
                    ),
                };
                report(
                    scope,
                    "PostgreSQL administrator",
                    guarantee,
                    status,
                    code,
                    action,
                )
            };
            let mut rows = vec![
                check(
                    "source.role",
                    "Current role has REPLICATION or SUPERUSER.",
                    observations.replication,
                    "postgres_role_ready",
                    "postgres_role_missing",
                    "postgres_role_unknown",
                    "Verify the configured login and grant REPLICATION to the capture role.",
                ),
                check(
                    "source.publication",
                    "Publication exists in this database.",
                    observations.publication,
                    "postgres_publication_visible",
                    "postgres_publication_missing",
                    "postgres_publication_unknown",
                    "Check database and publication name, then verify the published tables.",
                ),
                slot_report(observations.slot),
                if observations.recovery == Some(true) {
                    standby_wal(observations.wal)
                } else {
                    check(
                        "source.wal",
                        "Primary WAL level permits logical decoding. Slot capacity is unverified.",
                        observations.wal,
                        "postgres_wal_compatible",
                        "postgres_wal_incompatible",
                        "postgres_wal_unknown",
                        "Configure logical WAL on the primary and verify after restart.",
                    )
                },
            ];
            rows.extend(publication_reports(&observations));
            if !snapshots.is_empty() {
                rows.push(snapshot_report(&observations));
            }
            if config.source.require_primary && observations.recovery == Some(true) {
                rows.push(report(
                    "source.topology",
                    "pipeline operator",
                    "The configured source requires a primary.",
                    "fail",
                    "postgres_primary_required",
                    "This endpoint is in recovery. Verify primary routing before capture.",
                ));
            }
            if let Some(status) = observations.failover.or_else(|| {
                pg.failover_slot
                    .then_some(rustcdc::source::postgres::PostgresFailoverStatus::Unknown)
            }) {
                rows.push(failover_report(status));
            }
            let complete = observations
                .coverage
                .filter(|c| c.selected > 0 && c.selected == selected.len());
            return (rows, complete.map(|_| selected));
        }
    }
    #[cfg(feature = "mysql")]
    {
        use config::schema::SourceDriver;
        #[allow(unreachable_patterns)]
        let mysql: Option<&rustcdc::MysqlSourceConfig> = match &config.source.driver {
            SourceDriver::Mysql(c) => Some(c),
            SourceDriver::Mariadb(c) => Some(c),
            _ => None,
        };
        if let Some(c) = mysql {
            return binlog_reports(c, config.source.require_primary, collect).await;
        }
    }
    #[cfg(feature = "sqlserver")]
    #[allow(irrefutable_let_patterns)]
    if let config::schema::SourceDriver::Sqlserver(sql) = &config.source.driver {
        return sqlserver::inspect(
            &sql.to_runtime_config(),
            config.source.require_primary,
            collect,
        )
        .await;
    }
    let _ = (config, collect);
    (
        vec![report(
            "source",
            "pipeline operator",
            "Source capture prerequisites.",
            "unsupported",
            "source_unsupported",
            "Check this connector using its setup guide.",
        )],
        None,
    )
}

async fn probe(path: Option<&Path>, pipeline: bool) -> Vec<Report> {
    let invalid = || {
        let mut row = Finding::Config.report();
        if pipeline {
            row.scope = "configuration";
            row.guarantee = "Read and validate pipeline configuration.";
            row.verify = VERIFY;
        }
        vec![row]
    };
    let Some(path) = path.map(Path::to_owned) else {
        return invalid();
    };
    let Ok(result) = tokio::time::timeout(
        DEADLINE,
        tokio::task::spawn_blocking(move || config::load(&path)),
    )
    .await
    else {
        if !pipeline {
            return vec![Finding::Timeout.report()];
        }
        return vec![report(
            "configuration",
            "pipeline operator",
            "Read pipeline configuration.",
            "unknown",
            "configuration_timeout",
            "Check local file and secret access.",
        )];
    };
    let Ok(Ok(config)) = result else {
        return invalid();
    };
    let backend = &config.state.offset.backend;
    if !pipeline {
        return vec![state(backend).await.report()];
    }
    let (mut rows, offset) = tokio::join!(topics::pipeline(&config), async {
        state(backend).await.report()
    });
    if supports_remote(backend) {
        rows.push(Report {
            verify: VERIFY,
            ..offset
        });
    }
    rows
}

pub(super) async fn execute(check: DoctorCheck, path: Option<&Path>) -> Result<(), AppError> {
    let (pipeline, json) = match check {
        DoctorCheck::State { json } => (false, json),
        DoctorCheck::Pipeline { json } => (true, json),
    };
    let rows = probe(path, pipeline).await;
    let Some(first) = rows.first() else {
        return Err(AppError::Other("no diagnostic results".into()));
    };
    let mut out = std::io::stdout().lock();
    if json {
        if pipeline {
            serde_json::to_writer(&mut out, &rows)
        } else {
            serde_json::to_writer(&mut out, first)
        }
        .map_err(std::io::Error::other)?;
        writeln!(out)?;
    } else {
        for r in &rows {
            writeln!(
                out,
                "{:<11} {}  {}  {}",
                r.status, r.code, r.scope, r.observed_at
            )?;
            if let Some(i) = r.route_index {
                writeln!(out, "  Route   pipeline.routes[{i}]")?;
            }
            writeln!(out, "  Check   {}", r.guarantee)?;
            if let Some(c) = &r.topics {
                c.write(&mut out)?;
            }
            #[cfg(feature = "postgres")]
            if let Some(c) = r.coverage {
                writeln!(
                    out,
                    "  Tables  {} selected of {} published, {} missing identity, {} row filters, {} column lists",
                    c.selected, c.published, c.missing_identity, c.row_filters, c.column_lists
                )?;
                if let Some(index) = c.first_unmatched_include {
                    writeln!(
                        out,
                        "  First unmatched selector   table_include_list[{index}]"
                    )?;
                }
            }
            #[cfg(feature = "postgres")]
            if let Some(index) = r.snapshot_index {
                writeln!(
                    out,
                    "  First mismatch   snapshot_tables[{index}] or incremental_snapshot.tables[{index}]"
                )?;
            }
            if !pipeline || r.status != "pass" {
                writeln!(out, "  Owner   {}\n  Action  {}", r.owner, r.action)?;
            }
        }
        writeln!(out, "Verify  {}", first.verify)?;
    }
    if let Some(r) = rows.iter().find(|r| r.status != "pass") {
        return Err(AppError::Other(r.code.into()));
    }
    Ok(())
}
