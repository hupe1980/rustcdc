//! A sink that holds the pipeline must not cost the replication connection.
//!
//! The runtime polls the source, then hands the batch to the sink and waits; nothing reads
//! the replication socket while it waits. PostgreSQL ends a walsender that hears nothing
//! from its client for `wal_sender_timeout`, so a sink stalled past it — a commit retrying
//! with backoff, a throttled warehouse — would turn into a dropped connection, a reconnect,
//! and a replay from the last confirmed position.
#![cfg(feature = "postgres")]

#[path = "support/matrix.rs"]
mod matrix;

use std::time::Duration;

use rustcdc::{
    CdcRuntime, PostgresSourceConfig, RuntimeConfig, RuntimeSourceConfig,
    checkpoint::FileCheckpoint, schema_history::InMemorySchemaHistory,
};
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};

const SLOT: &str = "sink_stall_slot";
/// Three times the server's `wal_sender_timeout`.
const STALL: Duration = Duration::from_secs(30);

fn source_error(error: impl std::error::Error) -> rustcdc::Error {
    rustcdc::Error::SourceError(rustcdc::render_error_chain(&error))
}

async fn walsender_pid(admin: &tokio_postgres::Client) -> rustcdc::Result<Option<i32>> {
    let row = admin
        .query_one(
            "SELECT active_pid FROM pg_replication_slots WHERE slot_name = $1",
            &[&SLOT],
        )
        .await
        .map_err(source_error)?;
    Ok(row.get(0))
}

/// Poll until an event for `id` arrives, acknowledging every batch; returns every id seen.
/// A `bigint` arrives as a string: it can exceed what a JSON number holds exactly.
async fn read_until(runtime: &mut CdcRuntime, id: i64) -> rustcdc::Result<Vec<i64>> {
    let mut seen = Vec::new();
    for _ in 0..100 {
        let batch = runtime.poll_event_batch().await?;
        seen.extend(batch.events().iter().filter_map(|event| {
            event
                .after
                .as_ref()
                .and_then(|row| row.get("id"))
                .and_then(serde_json::Value::as_str)
                .and_then(|id| id.parse::<i64>().ok())
        }));
        runtime.commit_ack(batch.ack_mode()).await?;
        if seen.contains(&id) {
            return Ok(seen);
        }
    }
    panic!("row {id} never arrived; saw {seen:?}");
}

#[tokio::test]
async fn a_stalled_sink_keeps_the_replication_connection() -> rustcdc::Result<()> {
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping postgres sink stall test (set CDC_RS_RUN_DOCKER_TESTS=1)");
        return Ok(());
    }

    let container = GenericImage::new("postgres", matrix::full(matrix::Engine::Postgres))
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_USER", "postgres")
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_DB", "cdc")
        .with_cmd(vec![
            "postgres",
            "-c",
            "wal_level=logical",
            "-c",
            "max_replication_slots=8",
            "-c",
            "max_wal_senders=8",
            "-c",
            "wal_sender_timeout=10s",
        ])
        .start()
        .await
        .map_err(source_error)?;
    let host = container.get_host().await.map_err(source_error)?;
    let port = container
        .get_host_port_ipv4(5432.tcp())
        .await
        .map_err(source_error)?;

    let (admin, connection) = tokio_postgres::connect(
        &format!("host={host} port={port} user=postgres password=postgres dbname=cdc"),
        tokio_postgres::NoTls,
    )
    .await
    .map_err(source_error)?;
    tokio::spawn(connection);
    admin
        .batch_execute(
            "CREATE TABLE public.stall (id BIGINT PRIMARY KEY);
             CREATE PUBLICATION stall_pub FOR TABLE public.stall;",
        )
        .await
        .map_err(source_error)?;

    let checkpoint_dir = tempfile::tempdir().map_err(rustcdc::Error::IoError)?;
    let mut runtime = CdcRuntime::new(
        RuntimeConfig::new(
            RuntimeSourceConfig::Postgres(PostgresSourceConfig {
                host: host.to_string(),
                port,
                user: "postgres".to_string(),
                password: "postgres".into(),
                database: "cdc".to_string(),
                replication_slot_name: SLOT.to_string(),
                publication_name: "stall_pub".to_string(),
                create_replication_slot_if_missing: true,
                conn_timeout_secs: 30,
                transport: rustcdc::TransportConfig::plaintext(),
                ..PostgresSourceConfig::default()
            }),
            FileCheckpoint::new(checkpoint_dir.path()),
            InMemorySchemaHistory::default(),
        )
        .with_max_poll_wait_ms(200),
    )?;
    runtime.start().await?;

    admin
        .batch_execute("INSERT INTO public.stall VALUES (1)")
        .await
        .map_err(source_error)?;
    read_until(&mut runtime, 1).await?;
    let before = walsender_pid(&admin).await?;
    assert!(before.is_some(), "the slot is streaming");

    // The sink holds the next batch: polled, not acknowledged, nothing polls meanwhile.
    admin
        .batch_execute("INSERT INTO public.stall VALUES (2)")
        .await
        .map_err(source_error)?;
    let held = loop {
        let batch = runtime.poll_event_batch().await?;
        if !batch.is_empty() {
            break batch;
        }
        runtime.commit_ack(batch.ack_mode()).await?;
    };
    tokio::time::sleep(STALL).await;
    assert_eq!(
        walsender_pid(&admin).await?,
        before,
        "the walsender must survive a sink stall of {STALL:?} (wal_sender_timeout = 10s)"
    );
    runtime.commit_ack(held.ack_mode()).await?;

    admin
        .batch_execute("INSERT INTO public.stall VALUES (3)")
        .await
        .map_err(source_error)?;
    let after = read_until(&mut runtime, 3).await?;
    assert!(
        !after.contains(&2),
        "row 2 was acknowledged and must not be replayed: {after:?}"
    );
    assert_eq!(walsender_pid(&admin).await?, before, "same connection");

    runtime.stop().await?;
    Ok(())
}
