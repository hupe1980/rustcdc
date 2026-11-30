#![cfg(feature = "mysql")]

#[path = "support/matrix.rs"]
mod matrix;

use std::{
    path::{Path, PathBuf},
    process::{Child, Command},
    time::Duration,
};

use rustcdc::{
    CdcRuntime, MysqlSourceConfig, RuntimeConfig, RuntimeSourceConfig, TransportConfig,
    checkpoint::{Checkpoint, FileCheckpoint, MysqlOffset},
    core::Operation,
    schema_history::InMemorySchemaHistory,
};
#[cfg(feature = "encryption")]
use rustcdc::{
    core::SecretString,
    transform::{MaskHashConfig, MaskHashTransform, MaskRule},
};
use sqlx::Row;
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};

mod process_crash_marker;
mod process_crash_worker;
use process_crash_marker::{read_worker_batch_len, read_worker_marker, wait_for_marker};
use process_crash_worker::resolve_crash_worker_bin;

#[path = "rustls_provider_common.rs"]
mod rustls_provider_common;
use rustls_provider_common::install_rustls_provider;

async fn connect_admin_pool(dsn: &str) -> rustcdc::Result<sqlx::MySqlPool> {
    install_rustls_provider();
    let mut last_error = None;
    for _ in 0..30 {
        match sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .connect(dsn)
            .await
        {
            Ok(pool) => return Ok(pool),
            Err(error) => {
                last_error = Some(error);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }

    Err(rustcdc::Error::SourceError(format!(
        "failed to connect mysql admin pool: {}",
        last_error
            .map(|error| error.to_string())
            .unwrap_or_else(|| "unknown error".to_string())
    )))
}

#[tokio::test]
async fn runtime_mysql_process_kill_replays_uncommitted_batch() -> rustcdc::Result<()> {
    install_rustls_provider();
    run_mysql_process_kill_replay_scenario(false).await
}

#[tokio::test]
async fn runtime_mysql_process_kill_resumes_snapshot_after_committed_batch() -> rustcdc::Result<()>
{
    install_rustls_provider();
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!(
            "skipping mysql snapshot crash-resume integration test (set CDC_RS_RUN_DOCKER_TESTS=1)"
        );
        return Ok(());
    }

    let container = GenericImage::new("mysql", matrix::full(matrix::Engine::Mysql))
        .with_exposed_port(3306.tcp())
        .with_wait_for(WaitFor::message_on_stderr("ready for connections"))
        .with_env_var("MYSQL_ROOT_PASSWORD", "rootpass")
        .with_env_var("MYSQL_DATABASE", "cdc")
        // rustcdc requires FULL row metadata and row images. MySQL 8 defaults
        // binlog_row_metadata to MINIMAL, under which the binlog carries no column
        // names and no primary-key flags — events would be emitted with positional
        // placeholder keys ("@0", "@1") and no key at all. connect() rejects that, so
        // the test server must be configured the way a production server must be.
        .with_cmd(vec![
            "--log-bin=mysql-bin",
            "--binlog-format=ROW",
            "--binlog-row-metadata=FULL",
            "--binlog-row-image=FULL",
            "--server-id=1",
        ])
        .start()
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    let host = container
        .get_host()
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;
    let host_text = host.to_string();
    let port = container
        .get_host_port_ipv4(3306.tcp())
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    let admin_dsn = format!("mysql://root:rootpass@{host}:{port}/cdc");
    let admin_pool = connect_admin_pool(&admin_dsn).await?;

    sqlx::query("DROP TABLE IF EXISTS runtime_crash_snapshot_users")
        .execute(&admin_pool)
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    sqlx::query(
        "CREATE TABLE runtime_crash_snapshot_users (
            id BIGINT PRIMARY KEY AUTO_INCREMENT,
            payload VARCHAR(255) NOT NULL
        ) ENGINE=InnoDB",
    )
    .execute(&admin_pool)
    .await
    .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    let total_rows = 600_i64;
    for id in 1_i64..=total_rows {
        sqlx::query("INSERT INTO runtime_crash_snapshot_users (payload) VALUES (?)")
            .bind(format!("payload-{id}"))
            .execute(&admin_pool)
            .await
            .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;
    }

    let checkpoint_dir = tempfile::tempdir().map_err(rustcdc::Error::IoError)?;
    let marker_file = checkpoint_dir.path().join("worker-polled.marker");

    let mut worker = spawn_crash_worker(
        &host_text,
        port,
        checkpoint_dir.path(),
        &marker_file,
        410,
        Some("runtime_crash_snapshot_users"),
        true,
    )?;

    wait_for_marker(&marker_file, Duration::from_secs(90))?;
    let marker = read_worker_marker(&marker_file)?;
    assert!(marker.acked, "worker should ack first snapshot batch");
    assert!(!marker.ids.is_empty(), "worker should record acked ids");

    worker.kill().map_err(rustcdc::Error::IoError)?;
    let _ = worker.wait().map_err(rustcdc::Error::IoError)?;

    // Read-only: a writer instance here would hold the owner lease that the runtime's
    // own checkpoint store needs a few lines below.
    let reader_after_worker = FileCheckpoint::read_only(checkpoint_dir.path());
    let saved = reader_after_worker.load().await?.ok_or_else(|| {
        rustcdc::Error::StateError("checkpoint should exist after worker ack".into())
    })?;
    assert_eq!(saved.source_type(), "mysql_snapshot");
    assert_eq!(
        reader_after_worker.get_committed_count().await?,
        marker.events as u64
    );

    let source_cfg = MysqlSourceConfig {
        host: host_text,
        port,
        user: "root".to_string(),
        password: "rootpass".to_string().into(),
        database: "cdc".to_string(),
        server_id: 411,
        gtid_mode_enabled: false,
        binlog_format_check: true,
        transport: TransportConfig::plaintext(),
        conn_timeout_secs: 30,
        stream_poll_interval_ms: 50,
        max_events_per_poll: 1_000,
        ..Default::default()
    };

    let mut runtime = CdcRuntime::new(
        RuntimeConfig::new(
            RuntimeSourceConfig::Mysql(source_cfg),
            FileCheckpoint::new(checkpoint_dir.path()),
            InMemorySchemaHistory::default(),
        )
        .with_snapshot_tables(vec!["runtime_crash_snapshot_users".to_string()])
        .with_max_buffer_size(256)
        .with_max_poll_wait_ms(150),
    )?;

    runtime.start().await?;

    let mut resumed_snapshot_ids = std::collections::HashSet::new();
    for _ in 0..80 {
        let batch = runtime.poll_event_batch().await?;
        if batch.is_empty() {
            continue;
        }

        for event in batch.events() {
            if event.op != Operation::Read {
                continue;
            }
            let id = event
                .after
                .as_ref()
                .and_then(|after| after.get("id"))
                .and_then(|value| match value {
                    serde_json::Value::Number(n) => n.as_i64(),
                    serde_json::Value::String(s) => s.parse::<i64>().ok(),
                    _ => None,
                })
                .ok_or_else(|| rustcdc::Error::StateError("snapshot event id missing".into()))?;
            resumed_snapshot_ids.insert(id.to_string());
        }

        runtime.commit_ack(batch.ack_mode()).await?;
        if resumed_snapshot_ids.len() >= (total_rows as usize).saturating_sub(marker.ids.len()) {
            break;
        }
    }

    // Normalise both sides before comparing. `event_ids` renders a `serde_json::Value`
    // with `to_string()`, and a column value is **text** under the envelope contract — so
    // the marker holds `"\"1\""` while the resume side parses to an integer and formats
    // `"1"`. Compared raw, the two sets are disjoint whatever happens, and the assertion
    // below could never fail.
    let acked: std::collections::HashSet<String> = marker
        .ids
        .iter()
        .map(|id| id.trim_matches('"').to_string())
        .collect();
    assert!(
        acked.is_disjoint(&resumed_snapshot_ids),
        "resumed snapshot should not replay ids already commit-acked before crash: \
         acked={acked:?} resumed={resumed_snapshot_ids:?}"
    );
    assert!(
        resumed_snapshot_ids.len() >= (total_rows as usize).saturating_sub(acked.len()),
        "expected resumed snapshot to deliver remaining rows: total={total_rows} \
         acked_before_crash={} resumed={}",
        acked.len(),
        resumed_snapshot_ids.len()
    );

    // **No row may be skipped.** Acked ∪ resumed must cover the table, and the gap this
    // catches is a one-row hole at the resume boundary: a chunk that returns more events
    // than the buffer holds has the overflow dropped by the runtime, while the snapshot
    // cursor has already advanced past it. Counting alone does not see that — the totals
    // still look plausible — so the assertion is on the set.
    let covered: std::collections::HashSet<String> =
        acked.union(&resumed_snapshot_ids).cloned().collect();
    let missing: Vec<String> = (1..=total_rows)
        .map(|id| id.to_string())
        .filter(|id| !covered.contains(id))
        .collect();
    assert!(
        missing.is_empty(),
        "every row must be delivered either before the crash or after the resume; \
         {} of {total_rows} were skipped entirely, first few: {:?}",
        missing.len(),
        &missing[..missing.len().min(10)]
    );

    Ok(())
}

#[cfg(feature = "encryption")]
#[tokio::test]
async fn runtime_mysql_process_kill_replays_uncommitted_batch_with_encryption_transform()
-> rustcdc::Result<()> {
    install_rustls_provider();
    run_mysql_process_kill_replay_scenario(true).await
}

async fn run_mysql_process_kill_replay_scenario(
    _enable_encryption_transform: bool,
) -> rustcdc::Result<()> {
    install_rustls_provider();
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping mysql process crash integration test (set CDC_RS_RUN_DOCKER_TESTS=1)");
        return Ok(());
    }

    let container = GenericImage::new("mysql", matrix::full(matrix::Engine::Mysql))
        .with_exposed_port(3306.tcp())
        .with_wait_for(WaitFor::message_on_stderr("ready for connections"))
        .with_env_var("MYSQL_ROOT_PASSWORD", "rootpass")
        .with_env_var("MYSQL_DATABASE", "cdc")
        // rustcdc requires FULL row metadata and row images. MySQL 8 defaults
        // binlog_row_metadata to MINIMAL, under which the binlog carries no column
        // names and no primary-key flags — events would be emitted with positional
        // placeholder keys ("@0", "@1") and no key at all. connect() rejects that, so
        // the test server must be configured the way a production server must be.
        .with_cmd(vec![
            "--log-bin=mysql-bin",
            "--binlog-format=ROW",
            "--binlog-row-metadata=FULL",
            "--binlog-row-image=FULL",
            "--server-id=1",
        ])
        .start()
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    let host = container
        .get_host()
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;
    let host_text = host.to_string();
    let port = container
        .get_host_port_ipv4(3306.tcp())
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    let admin_dsn = format!("mysql://root:rootpass@{host}:{port}/cdc");
    let admin_pool = connect_admin_pool(&admin_dsn).await?;

    sqlx::query("DROP TABLE IF EXISTS runtime_crash_users")
        .execute(&admin_pool)
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    sqlx::query(
        "CREATE TABLE runtime_crash_users (
            id BIGINT PRIMARY KEY AUTO_INCREMENT,
            payload VARCHAR(255) NOT NULL
        ) ENGINE=InnoDB",
    )
    .execute(&admin_pool)
    .await
    .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    let status: sqlx::mysql::MySqlRow = sqlx::query("SHOW BINARY LOG STATUS")
        .fetch_one(&admin_pool)
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;
    let baseline_file: String = status.try_get(0).unwrap_or_default();
    let baseline_pos: u32 = status.try_get::<u64, _>(1).unwrap_or(4) as u32;
    let baseline_gtid: String = sqlx::query_scalar("SELECT @@GLOBAL.GTID_EXECUTED")
        .fetch_optional(&admin_pool)
        .await
        .ok()
        .flatten()
        .unwrap_or_default();

    let checkpoint_dir = tempfile::tempdir().map_err(rustcdc::Error::IoError)?;
    let marker_file = checkpoint_dir.path().join("worker-polled.marker");

    let mut seed_checkpoint = FileCheckpoint::new(checkpoint_dir.path());
    seed_checkpoint
        .save(
            &MysqlOffset {
                gtid: baseline_gtid,
                binlog_file: baseline_file,
                binlog_pos: baseline_pos,
                source_flavor: "mysql".into(),
                incremental_snapshot: None,
                transaction: None,
            },
            0,
        )
        .await?;
    drop(seed_checkpoint);

    for id in 1_i64..=100_i64 {
        sqlx::query("INSERT INTO runtime_crash_users (payload) VALUES (?)")
            .bind(format!("payload-{id}"))
            .execute(&admin_pool)
            .await
            .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;
    }

    let mut worker = spawn_crash_worker(
        &host_text,
        port,
        checkpoint_dir.path(),
        &marker_file,
        402,
        None,
        false,
    )?;

    wait_for_marker(&marker_file, Duration::from_secs(90))?;
    let worker_batch_len = read_worker_batch_len(&marker_file)?;

    worker.kill().map_err(rustcdc::Error::IoError)?;
    let _ = worker.wait().map_err(rustcdc::Error::IoError)?;

    // Read-only, for the same reason as above.
    let reader_before = FileCheckpoint::read_only(checkpoint_dir.path());
    assert_eq!(reader_before.get_committed_count().await?, 0);

    let source_cfg = MysqlSourceConfig {
        host: host_text,
        port,
        user: "root".to_string(),
        password: "rootpass".to_string().into(),
        database: "cdc".to_string(),
        server_id: 403,
        gtid_mode_enabled: false,
        binlog_format_check: true,
        transport: TransportConfig::plaintext(),
        conn_timeout_secs: 30,
        stream_poll_interval_ms: 50,
        max_events_per_poll: 1_000,
        ..Default::default()
    };

    let mut runtime = CdcRuntime::new(
        RuntimeConfig::new(
            RuntimeSourceConfig::Mysql(source_cfg),
            FileCheckpoint::new(checkpoint_dir.path()),
            InMemorySchemaHistory::default(),
        )
        .with_max_buffer_size(256)
        .with_max_poll_wait_ms(150),
    )?;

    #[cfg(feature = "encryption")]
    if _enable_encryption_transform {
        use ahash::AHashMap as HashMap;

        let mut mask_rules = HashMap::new();
        mask_rules.insert(
            "payload".to_string(),
            MaskRule::Encrypt(SecretString::new("integration-key")),
        );
        runtime.add_transform(Box::new(
            MaskHashTransform::new(MaskHashConfig {
                mask_rules,
                default_rule: MaskRule::UnsaltedSha256,
            })
            .expect("valid mask configuration"),
        ));
    }

    runtime.start().await?;

    // Accumulate the replay across batches rather than asserting on one batch's length.
    // At-least-once guarantees every uncommitted event comes back — not that it comes back
    // grouped the way the killed worker happened to receive it. Batches are cut on
    // `max_buffer_size`, `max_event_bytes` and free commit-barrier capacity, none of which
    // are stable between two independent polls.
    let mut replayed: Vec<rustcdc::Event> = Vec::new();
    let mut acknowledged = 0usize;
    for _ in 0..50 {
        let batch = runtime.poll_event_batch().await?;
        if batch.is_empty() {
            continue;
        }
        acknowledged += batch.len();
        replayed.extend(batch.events().iter().cloned());
        runtime.commit_ack(batch.ack_mode()).await?;
        if replayed.len() >= worker_batch_len {
            break;
        }
    }

    assert!(
        replayed.len() >= worker_batch_len,
        "the replay must return every event the killed worker had polled but not \
         committed; worker saw {worker_batch_len}, replay returned {}",
        replayed.len()
    );

    #[cfg(feature = "encryption")]
    if _enable_encryption_transform {
        for event in &replayed {
            if let Some(payload) = event
                .after
                .as_ref()
                .and_then(|after| after.get("payload"))
                .and_then(|value| value.as_str())
            {
                assert!(
                    payload.starts_with("enc:"),
                    "expected encrypted payload format, got: {payload}"
                );
            }
        }
    }

    let reader_after = FileCheckpoint::read_only(checkpoint_dir.path());
    assert_eq!(
        reader_after.get_committed_count().await?,
        acknowledged as u64,
        "the durable count must equal what was actually acknowledged"
    );

    Ok(())
}

fn spawn_crash_worker(
    host: &str,
    port: u16,
    checkpoint_dir: &Path,
    marker_file: &Path,
    server_id: u32,
    snapshot_table: Option<&str>,
    ack_first_batch: bool,
) -> rustcdc::Result<Child> {
    let worker_bin = resolve_worker_bin()?;

    let mut command = Command::new(worker_bin);
    command
        .env("CDC_RS_WORKER_HOST", host)
        .env("CDC_RS_WORKER_PORT", port.to_string())
        .env("CDC_RS_WORKER_USER", "root")
        .env("CDC_RS_WORKER_PASSWORD", "rootpass")
        .env("CDC_RS_WORKER_DATABASE", "cdc")
        .env("CDC_RS_WORKER_SERVER_ID", server_id.to_string())
        .env("CDC_RS_WORKER_CHECKPOINT_DIR", checkpoint_dir)
        .env("CDC_RS_WORKER_MARKER_FILE", marker_file)
        .env(
            "CDC_RS_WORKER_ACK_FIRST_BATCH",
            if ack_first_batch { "1" } else { "0" },
        );
    if let Some(table) = snapshot_table {
        command.env("CDC_RS_WORKER_SNAPSHOT_TABLES", table);
    }
    command.spawn().map_err(rustcdc::Error::IoError)
}

fn resolve_worker_bin() -> rustcdc::Result<PathBuf> {
    resolve_crash_worker_bin("mysql_crash_worker", "mysql")
}
