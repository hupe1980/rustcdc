use super::pg_error::PgError;
use async_trait::async_trait;
use tokio_postgres::Client;

use crate::core::{Error, Result, SourceErrorKind};

use super::PostgresFailoverStatus as Failover;
use super::parser::SlotState;
use super::{PostgresOrigin, PostgresSlotStatus as Slot, PostgresSourceConfig};

pub(super) struct SlotInspection {
    pub(super) binding: Slot,
    pub(super) failover: bool,
    pub(super) sync_skipped: bool,
    pub(super) state: SlotState,
}

impl SlotInspection {
    fn status(&self) -> Slot {
        if self.state.is_invalidated() {
            Slot::Invalidated
        } else {
            self.binding
        }
    }

    fn synced_copy_ready(&self) -> bool {
        use crate::core::SlotWalStatus::{Extended, Reserved};
        self.status() == Slot::SyncedStandby
            && self.failover
            && !self.sync_skipped
            && matches!(self.state.wal_status, Some(Reserved | Extended))
    }

    fn from_catalog(row: &serde_json::Value, database: &str, recovery: bool) -> Result<Self> {
        let incomplete = || Error::SourceError("incomplete replication slot metadata".into());
        let flag = |name: &str| row[name].as_bool().ok_or_else(incomplete);
        let text = |name: &str| row[name].as_str().ok_or_else(incomplete);
        let binding = match text("slot_type")? {
            "physical" => Slot::Physical,
            "logical" if text("database")? != database => Slot::WrongDatabase,
            "logical" if text("plugin")? != "pgoutput" => Slot::WrongPlugin,
            "logical" if flag("temporary")? => Slot::Temporary,
            "logical" if recovery && row.get("synced").is_some() && flag("synced")? => {
                Slot::SyncedStandby
            }
            "logical" if flag("active")? => Slot::Active,
            "logical" => Slot::Compatible,
            _ => return Err(incomplete()),
        };
        Ok(Self {
            binding,
            state: super::query::slot_state_from_row(row),
            failover: row.get("failover").is_some() && flag("failover")?,
            sync_skipped: !row["slotsync_skip_reason"].is_null(),
        })
    }
}

pub(super) async fn validate_connected_postgres_client(
    config: &PostgresSourceConfig,
    client: &Client,
) -> Result<bool> {
    let backend = LiveValidationBackend { client };
    validate_with_backend(config, &backend).await
}

fn refuse_unless_creatable(config: &PostgresSourceConfig) -> Result<()> {
    // A missing slot is only safe to create when the caller has explicitly opted
    // in. Creating it unconditionally on every `connect()` turns "the slot was
    // dropped" — by an operator, by a failover to a replica that never had it, or
    // by `max_slot_wal_keep_size` invalidation — into a silent restart at the
    // *current* WAL position, permanently discarding every change since the last
    // confirmed_flush_lsn. That is indistinguishable from normal operation.
    if !config.create_replication_slot_if_missing {
        return Err(Error::Unrecoverable(format!(
            "postgres replication slot '{}' does not exist. rustcdc will not create it \
                 automatically, because a slot that disappeared after the stream was already \
                 running would be recreated at the current WAL position — silently skipping \
                 every change written since the last confirmed position. \
                 Set `create_replication_slot_if_missing = true` only for first-time provisioning. \
                 Otherwise verify routing and reconcile retained history, checkpoint and destination \
                 before planning recovery. A new snapshot alone cannot restore missed deletes.",
            config.replication_slot_name
        )));
    }
    Ok(())
}

async fn create_slot(config: &PostgresSourceConfig, backend: &dyn ValidationBackend) -> Result<()> {
    backend
        .create_replication_slot(&config.replication_slot_name, config.failover_slot)
        .await
        .map_err(|error| {
            Error::SourceError(format!(
                "postgres replication slot validation failed for '{}': {error}",
                config.replication_slot_name
            ))
        })
}

/// Check the prerequisites, creating the slot when the configuration allows it. Returns whether
/// it did.
pub(super) async fn validate_with_backend(
    config: &PostgresSourceConfig,
    backend: &dyn ValidationBackend,
) -> Result<bool> {
    let slot = backend.inspect_slot(&config.replication_slot_name).await?;
    let missing = matches!(slot.status(), Slot::Missing);
    let problem =
        match slot.status() {
            Slot::Invalidated => {
                return Err(slot.state.invalidation_error(&config.replication_slot_name));
            }
            Slot::Missing => {
                refuse_unless_creatable(config)?;
                None
            }
            Slot::Physical => Some("is physical"),
            Slot::WrongDatabase => Some("belongs to another database"),
            Slot::WrongPlugin => Some("uses a different output plugin"),
            Slot::Temporary => Some("is temporary"),
            Slot::SyncedStandby => Some("is a synchronized standby copy"),
            // A disconnected walsender can take a moment to release its slot.
            Slot::Active => return Err(Error::SourceError(
                "postgres replication slot is active. Verify the consumer and wait for release."
                    .into(),
            )),
            Slot::Compatible if config.failover_slot && !slot.failover => {
                Some("lacks failover support required by failover_slot = true (PostgreSQL 17+)")
            }
            Slot::Compatible => None,
        };
    if let Some(problem) = problem {
        return Err(Error::ConfigError(format!(
            "postgres replication slot {problem}. Verify an idle, persistent pgoutput slot in the connected database. Preserve existing slots during recovery."
        )));
    }

    if !backend.publication_exists(&config.publication_name).await? {
        return Err(Error::source_error(
            SourceErrorKind::SlotNotFound,
            format!(
                "postgres publication '{}' not found: create it with `CREATE PUBLICATION {} \
                 FOR TABLE …`",
                config.publication_name, config.publication_name
            ),
        ));
    }

    if !backend.has_replication_privilege().await? {
        return Err(Error::source_error(
            SourceErrorKind::AuthFailed,
            "postgres user lacks the REPLICATION attribute: `ALTER ROLE … WITH REPLICATION`, \
             or `GRANT rds_replication` on RDS",
        ));
    }

    if config.origin == PostgresOrigin::None {
        let major = backend.server_major().await?;
        if major.is_some_and(|major| major < 16) {
            return Err(Error::ConfigError(format!(
                "postgres origin = \"none\" needs PostgreSQL 16 or later; this server is {}",
                major.unwrap_or_default()
            )));
        }
    }

    // Last, so that a connect refused for another reason leaves no new slot behind for the next
    // one to take for the old.
    if missing {
        create_slot(config, backend).await?;
    }
    Ok(missing)
}

#[async_trait]
pub(super) trait ValidationBackend: Send + Sync {
    async fn inspect_slot(&self, slot_name: &str) -> Result<SlotInspection>;
    async fn create_replication_slot(&self, slot_name: &str, failover: bool) -> Result<()>;
    async fn publication_exists(&self, publication_name: &str) -> Result<bool>;
    async fn has_replication_privilege(&self) -> Result<bool>;
    /// The server's major version, or `None` when it cannot be read.
    async fn server_major(&self) -> Result<Option<u32>> {
        Ok(None)
    }
}

struct LiveValidationBackend<'a> {
    client: &'a Client,
}

#[async_trait]
impl ValidationBackend for LiveValidationBackend<'_> {
    async fn inspect_slot(&self, slot_name: &str) -> Result<SlotInspection> {
        // One observation avoids the race between existence and health queries.
        let row = self.client.query_opt(
            "SELECT pg_catalog.to_jsonb(s)::text, pg_catalog.current_database()::text, pg_catalog.pg_is_in_recovery() \
             FROM pg_catalog.pg_replication_slots s WHERE s.slot_name = $1",
            &[&slot_name],
        ).await.map_err(PgError::from).map_err(|error| {
            Error::SourceError(format!("failed to inspect replication slot: {error}"))
        })?;
        let Some(row) = row else {
            return Ok(SlotInspection {
                binding: Slot::Missing,
                failover: false,
                sync_skipped: false,
                state: SlotState::default(),
            });
        };
        let value = serde_json::from_str(row.get(0))
            .map_err(|_| Error::SourceError("invalid replication slot metadata".into()))?;
        SlotInspection::from_catalog(&value, row.get(1), row.get(2))
    }

    async fn create_replication_slot(&self, slot_name: &str, failover: bool) -> Result<()> {
        if failover {
            // PostgreSQL 17+ only. Signature is positional:
            //   pg_create_logical_replication_slot(slot_name, plugin,
            //                                      temporary, twophase, failover)
            // so `temporary` and `twophase` must be supplied explicitly to reach the
            // 5th argument. Synchronization still depends on both servers.
            self.client
                .query_one(
                    "SELECT slot_name FROM pg_catalog.pg_create_logical_replication_slot(\
                     $1, 'pgoutput', false, false, true)",
                    &[&slot_name],
                )
                .await
                .map_err(PgError::from)
                .map_err(|error| {
                    Error::SourceError(format!(
                        "failed creating failover-enabled replication slot '{slot_name}': \
                         {error}. Failover slots require PostgreSQL 17 or later; on an older \
                         server set `failover_slot = false` (and accept that the slot is lost \
                         on promotion, requiring a re-snapshot)."
                    ))
                })?;
            return Ok(());
        }

        self.client
            .query_one(
                "SELECT slot_name FROM pg_catalog.pg_create_logical_replication_slot($1, 'pgoutput')",
                &[&slot_name],
            )
            .await
            .map_err(PgError::from).map_err(|error| Error::SourceError(format!("failed to create replication slot: {error}")))?;
        Ok(())
    }

    async fn publication_exists(&self, publication_name: &str) -> Result<bool> {
        let row = self
            .client
            .query_opt(
                "SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = $1",
                &[&publication_name],
            )
            .await
            .map_err(PgError::from)
            .map_err(|error| {
                Error::SourceError(format!("failed to inspect publications: {error}"))
            })?;
        Ok(row.is_some())
    }

    async fn server_major(&self) -> Result<Option<u32>> {
        let row = self
            .client
            .query_one("SELECT current_setting('server_version_num')::int", &[])
            .await
            .map_err(|error| {
                PgError::from(error).into_error("failed to read the server version")
            })?;
        Ok(u32::try_from(row.get::<_, i32>(0) / 10_000).ok())
    }

    async fn has_replication_privilege(&self) -> Result<bool> {
        let row = self
            .client
            .query_one(
                // RDS and Aurora grant the right through membership and leave the attribute off.
                "SELECT rolreplication OR rolsuper OR EXISTS (
                     SELECT FROM pg_catalog.pg_roles granted
                     WHERE granted.rolname = 'rds_replication'
                       AND pg_catalog.pg_has_role(own.oid, granted.oid, 'MEMBER'))
                 FROM pg_catalog.pg_roles own WHERE rolname = current_user",
                &[],
            )
            .await
            .map_err(PgError::from)
            .map_err(|error| {
                Error::SourceError(format!("failed to inspect role privileges: {error}"))
            })?;
        Ok(row.get::<usize, bool>(0))
    }
}

pub(super) async fn observe(
    config: &PostgresSourceConfig,
    client: &Client,
    result: &mut super::PostgresPrerequisites,
) {
    let backend = LiveValidationBackend { client };
    let server = async {
        let row = client.query_one(
            "SELECT pg_catalog.current_setting('wal_level'), pg_catalog.current_setting('server_version_num')::int,
                    pg_catalog.pg_is_in_recovery(), pg_catalog.current_setting('effective_wal_level', true)", &[]
        ).await.ok()?;
        let version = row.try_get(1).ok()?;
        let recovery = row.try_get(2).ok()?;
        let wal = decoding_wal(
            row.try_get(0).ok()?,
            version,
            recovery,
            row.try_get(3).ok()?,
        );
        Some((version, recovery, wal))
    };
    let (replication, publication, slot, server) = tokio::join!(
        backend.has_replication_privilege(),
        backend.publication_exists(&config.publication_name),
        backend.inspect_slot(&config.replication_slot_name),
        server
    );
    let slot = slot.ok();
    // Commit completed evidence before a slow topology query can hit the deadline.
    result.replication = replication.ok();
    result.publication = publication.ok();
    result.slot = slot.as_ref().map(SlotInspection::status);
    result.wal = server.and_then(|s| s.2);
    result.recovery = server.map(|s| s.1);
    if config.failover_slot || slot.as_ref().is_some_and(|s| s.failover) {
        result.failover = Some(Failover::Unknown);
        result.failover = Some(match (server, slot.as_ref()) {
            (Some((version, _, _)), _) if version < 170_000 => Failover::Unsupported,
            (Some((_, recovery, _)), Some(s)) => observe_failover(client, recovery, s)
                .await
                .unwrap_or(Failover::Unknown),
            _ => Failover::Unknown,
        });
    }
}

async fn observe_failover(
    client: &Client,
    recovery: bool,
    slot: &SlotInspection,
) -> Option<Failover> {
    if recovery {
        // Never fetch primary_conninfo. It can contain the replication password.
        let row = client
            .query_opt(
                "SELECT pg_catalog.current_setting('sync_replication_slots')::boolean
                AND pg_catalog.current_setting('hot_standby_feedback')::boolean
                AND pg_catalog.current_setting('primary_slot_name') <> ''
             WHERE pg_catalog.pg_is_in_recovery()",
                &[],
            )
            .await
            .ok()??;
        return Some(if !row.try_get::<_, bool>(0).ok()? {
            Failover::SyncOff
        } else if slot.synced_copy_ready() {
            Failover::StandbySynced
        } else {
            Failover::StandbyUnready
        });
    }
    if !matches!(slot.status(), Slot::Compatible | Slot::Active) {
        return None;
    }
    if !slot.failover {
        return Some(Failover::Disabled);
    }
    // Keep slot names on the server. Missing joins must count against readiness.
    let row = client
        .query_opt(
            "SELECT count(*), count(s.slot_name)
         FROM pg_catalog.unnest(pg_catalog.string_to_array(
            pg_catalog.current_setting('synchronized_standby_slots'), ',')) AS listed(name)
         LEFT JOIN pg_catalog.pg_replication_slots s
           ON s.slot_name::text = pg_catalog.btrim(listed.name, ' \"')
          AND s.slot_type = 'physical' AND s.active AND NOT s.temporary
          AND s.restart_lsn IS NOT NULL AND s.wal_status IN ('reserved','extended')
          AND s.invalidation_reason IS NULL
         HAVING NOT pg_catalog.pg_is_in_recovery()",
            &[],
        )
        .await
        .ok()??;
    let listed: i64 = row.try_get(0).ok()?;
    Some(if listed == 0 {
        Failover::Unlisted
    } else if row.try_get::<_, i64>(1).ok()? != listed {
        Failover::PhysicalUnready
    } else {
        Failover::PrimaryConfigured
    })
}

fn decoding_wal(
    level: &str,
    version: i32,
    recovery: bool,
    effective: Option<&str>,
) -> Option<bool> {
    if recovery {
        // Before 19 the local setting cannot establish the upstream WAL level.
        return match version {
            ..160_000 => Some(false),
            160_000..190_000 if level == "logical" => None,
            160_000..190_000 => Some(false),
            _ => match effective? {
                "logical" => Some(true),
                "replica" | "minimal" => Some(false),
                _ => None,
            },
        };
    }
    match level {
        "logical" => Some(true),
        "replica" => Some(version >= 190_000),
        "minimal" => Some(false),
        _ => None,
    }
}

#[test]
fn decoding_depends_on_endpoint_version_and_upstream_level() {
    assert_eq!(decoding_wal("replica", 180_000, false, None), Some(false));
    assert_eq!(
        decoding_wal("replica", 190_000, false, Some("replica")),
        Some(true)
    );
    assert_eq!(decoding_wal("minimal", 190_000, false, None), Some(false));
    assert_eq!(decoding_wal("logical", 150_000, true, None), Some(false));
    assert_eq!(decoding_wal("replica", 170_000, true, None), Some(false));
    assert_eq!(decoding_wal("logical", 180_000, true, None), None);
    assert_eq!(decoding_wal("logical", 190_000, true, None), None);
    assert_eq!(
        decoding_wal("logical", 190_000, true, Some("replica")),
        Some(false)
    );
    assert_eq!(
        decoding_wal("replica", 190_000, true, Some("logical")),
        Some(true)
    );
}

#[test]
fn slot_admission_uses_live_recovery_and_invalidation_evidence() {
    let mut row = serde_json::json!({
        "slot_type":"logical","database":"app","plugin":"pgoutput",
        "temporary":false,"active":false,"synced":true,"wal_status":"unreserved"
    });
    let inspect = |row: &serde_json::Value, recovery| {
        SlotInspection::from_catalog(row, "app", recovery).map(|s| s.status())
    };
    assert_eq!(inspect(&row, true).unwrap(), Slot::SyncedStandby);
    assert_eq!(inspect(&row, false).unwrap(), Slot::Compatible);
    let synced = |row: &serde_json::Value| {
        SlotInspection::from_catalog(row, "app", true)
            .unwrap()
            .synced_copy_ready()
    };
    row["failover"] = true.into();
    assert!(!synced(&row));
    row["wal_status"] = "reserved".into();
    assert!(synced(&row));
    row["slotsync_skip_reason"] = "sentinel".into();
    assert!(!synced(&row));
    row["active"] = true.into();
    assert_eq!(inspect(&row, false).unwrap(), Slot::Active);
    row["conflicting"] = true.into();
    assert_eq!(inspect(&row, false).unwrap(), Slot::Invalidated);
    row["active"] = serde_json::Value::Null;
    assert!(inspect(&row, false).is_err());
}
