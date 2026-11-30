//! A MySQL or MariaDB transaction delivered across several batches loses no row when the
//! pipeline stops after an early batch.
//!
//! The runtime cuts batches on `max_buffer_size`, which knows nothing about transactions, so a
//! transaction larger than one batch is checkpointed part-way through. That checkpoint must
//! resume where a restart delivers the rest of the transaction: never after its commit, and
//! never from its start.
#![cfg(feature = "mysql")]

#[path = "support/matrix.rs"]
mod matrix;

use rustcdc::{
    CdcRuntime, MysqlSourceConfig, RuntimeConfig, RuntimeSourceConfig, TransportConfig,
    checkpoint::FileCheckpoint, schema_history::InMemorySchemaHistory,
};
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::time::{Duration, sleep};

#[path = "rustls_provider_common.rs"]
mod rustls_provider_common;
use rustls_provider_common::install_rustls_provider;

const ROWS: i64 = 300;
const BATCH: usize = 100;

fn source_error(error: impl std::fmt::Display) -> rustcdc::Error {
    rustcdc::Error::SourceError(error.to_string())
}

fn runtime(config: &MysqlSourceConfig, dir: &std::path::Path) -> rustcdc::Result<CdcRuntime> {
    CdcRuntime::new(
        RuntimeConfig::new(
            RuntimeSourceConfig::Mysql(config.clone()),
            FileCheckpoint::new(dir),
            InMemorySchemaHistory::default(),
        )
        .with_max_buffer_size(BATCH)
        .with_max_poll_wait_ms(150),
    )
}

fn row_ids(batch: &rustcdc::EventBatch) -> Vec<i64> {
    batch
        .events()
        .iter()
        .filter(|event| !event.op.is_schema_change())
        .filter_map(|event| event.after.as_ref()?.get("id")?.as_str()?.parse().ok())
        .collect()
}

/// Commits the first batch of a `ROWS`-row transaction, stops, restarts from the checkpoint,
/// and returns every row id the two sessions delivered, in delivery order.
async fn delivered_across_a_restart(image: &str, tag: &str) -> rustcdc::Result<Vec<i64>> {
    let container = GenericImage::new(image, tag)
        .with_exposed_port(3306.tcp())
        .with_wait_for(WaitFor::message_on_stderr("ready for connections"))
        .with_env_var("MYSQL_ROOT_PASSWORD", "rootpass")
        .with_env_var("MYSQL_DATABASE", "cdc")
        .with_cmd(vec![
            "--log-bin=mysql-bin",
            "--binlog-format=ROW",
            "--binlog-row-metadata=FULL",
            "--binlog-row-image=FULL",
            "--server-id=1",
        ])
        .start()
        .await
        .map_err(source_error)?;
    let host = container.get_host().await.map_err(source_error)?;
    let port = container
        .get_host_port_ipv4(3306.tcp())
        .await
        .map_err(source_error)?;

    let dsn = format!("mysql://root:rootpass@{host}:{port}/cdc");
    let mut pool = None;
    for _ in 0..60 {
        if let Ok(connected) = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .connect(&dsn)
            .await
        {
            pool = Some(connected);
            break;
        }
        sleep(Duration::from_millis(500)).await;
    }
    let pool = pool.ok_or_else(|| source_error("mysql admin connection"))?;
    sqlx::query("CREATE TABLE t (id BIGINT PRIMARY KEY, data TEXT)")
        .execute(&pool)
        .await
        .map_err(source_error)?;

    let config = MysqlSourceConfig {
        host: host.to_string(),
        port,
        user: "root".into(),
        password: "rootpass".to_string().into(),
        database: "cdc".into(),
        server_id: 4343,
        transport: TransportConfig::plaintext(),
        stream_poll_interval_ms: 50,
        ..MysqlSourceConfig::default()
    };
    let dir = tempfile::tempdir().map_err(rustcdc::Error::IoError)?;

    // Session 1: the stream starts at the binlog head, then one transaction of `ROWS` rows.
    let mut first = runtime(&config, dir.path())?;
    first.start().await?;
    for _ in 0..5 {
        let batch = first.poll_event_batch().await?;
        first.commit_ack(batch.ack_mode()).await?;
    }
    let mut tx = pool.begin().await.map_err(source_error)?;
    for id in 1..=ROWS {
        sqlx::query("INSERT INTO t (id, data) VALUES (?, 'x')")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(source_error)?;
    }
    tx.commit().await.map_err(source_error)?;

    let mut delivered = Vec::new();
    for _ in 0..100 {
        let batch = first.poll_event_batch().await?;
        let ids = row_ids(&batch);
        first.commit_ack(batch.ack_mode()).await?;
        if !ids.is_empty() {
            assert!(
                ids.len() < ROWS as usize,
                "the transaction must be split for this test to mean anything"
            );
            delivered.extend(ids);
            break;
        }
    }
    assert!(!delivered.is_empty(), "session 1 delivered nothing");
    // Stop without delivering the rest, as a crash would.
    drop(first);

    // Session 2: resume from the checkpoint the first batch wrote.
    let mut second = runtime(&config, dir.path())?;
    second.start().await?;
    let mut idle = 0;
    while idle < 20 {
        let batch = second.poll_event_batch().await?;
        let ids = row_ids(&batch);
        second.commit_ack(batch.ack_mode()).await?;
        if ids.is_empty() {
            idle += 1;
        } else {
            idle = 0;
            delivered.extend(ids);
        }
    }
    drop(second);
    Ok(delivered)
}

async fn assert_no_row_is_lost(image: &str, tag: &str) -> rustcdc::Result<()> {
    install_rustls_provider();
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping {image} split transaction test (set CDC_RS_RUN_DOCKER_TESTS=1)");
        return Ok(());
    }
    let delivered = delivered_across_a_restart(image, tag).await?;
    let missing: Vec<i64> = (1..=ROWS).filter(|id| !delivered.contains(id)).collect();
    assert!(
        missing.is_empty(),
        "{} of {ROWS} rows never arrived after a restart inside a split transaction \
         (first missing: {:?})",
        missing.len(),
        missing.first(),
    );
    // The checkpoint inside the transaction records how much of it was delivered, so the
    // restart delivers only the rest.
    assert_eq!(
        delivered.len(),
        ROWS as usize,
        "every row exactly once: {} deliveries for {ROWS} rows",
        delivered.len()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn mysql_restart_inside_a_split_transaction_loses_no_row() -> rustcdc::Result<()> {
    assert_no_row_is_lost("mysql", matrix::full(matrix::Engine::Mysql)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn mariadb_restart_inside_a_split_transaction_loses_no_row() -> rustcdc::Result<()> {
    assert_no_row_is_lost("mariadb", matrix::full(matrix::Engine::Mariadb)).await
}
