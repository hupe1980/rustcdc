//! What the PostgreSQL connector does with a replication origin, and with a refused login.
//!
//! A row a logical-replication subscriber applies carries the origin it came from. With
//! `origin = none` the slot leaves those out, on either WAL transport. A wrong password is an
//! operator's problem, and the error says so by its kind rather than its text. RDS grants
//! replication through a role membership, which counts like the attribute.
#![cfg(feature = "postgres")]

#[path = "support/matrix.rs"]
mod matrix;

use rustcdc::{
    CdcRuntime, PostgresOrigin, PostgresSourceConfig, RuntimeConfig, RuntimeSourceConfig,
    SourceErrorKind, WalTransport, checkpoint::FileCheckpoint,
    schema_history::InMemorySchemaHistory,
};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};

fn source_error(error: impl std::error::Error) -> rustcdc::Error {
    rustcdc::Error::SourceError(rustcdc::render_error_chain(&error))
}

async fn start_postgres() -> rustcdc::Result<(ContainerAsync<GenericImage>, String, u16)> {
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
        ])
        .start()
        .await
        .map_err(source_error)?;
    let host = container
        .get_host()
        .await
        .map_err(source_error)?
        .to_string();
    let port = container
        .get_host_port_ipv4(5432.tcp())
        .await
        .map_err(source_error)?;
    Ok((container, host, port))
}

fn config(host: &str, port: u16, slot: &str) -> PostgresSourceConfig {
    PostgresSourceConfig {
        host: host.to_string(),
        port,
        user: "postgres".to_string(),
        password: "postgres".into(),
        database: "cdc".to_string(),
        replication_slot_name: slot.to_string(),
        publication_name: "origin_pub".to_string(),
        create_replication_slot_if_missing: true,
        conn_timeout_secs: 30,
        transport: rustcdc::TransportConfig::plaintext(),
        ..PostgresSourceConfig::default()
    }
}

async fn runtime(
    source: PostgresSourceConfig,
    dir: &tempfile::TempDir,
) -> rustcdc::Result<CdcRuntime> {
    CdcRuntime::new(
        RuntimeConfig::new(
            RuntimeSourceConfig::Postgres(source),
            FileCheckpoint::new(dir.path()),
            InMemorySchemaHistory::default(),
        )
        .with_max_poll_wait_ms(200),
    )
}

/// The `note` of every insert captured until `last` arrives.
async fn notes_until(runtime: &mut CdcRuntime, last: &str) -> rustcdc::Result<Vec<String>> {
    let mut notes = Vec::new();
    for _ in 0..100 {
        let batch = runtime.poll_event_batch().await?;
        notes.extend(batch.events().iter().filter_map(|event| {
            event
                .after
                .as_ref()
                .and_then(|row| row.get("note"))
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
        }));
        runtime.commit_ack(batch.ack_mode()).await?;
        if notes.iter().any(|note| note == last) {
            return Ok(notes);
        }
    }
    panic!("'{last}' never arrived; saw {notes:?}");
}

#[tokio::test]
async fn origin_none_leaves_out_rows_a_replication_peer_applied() -> rustcdc::Result<()> {
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping postgres origin test (set CDC_RS_RUN_DOCKER_TESTS=1)");
        return Ok(());
    }
    let (_container, host, port) = start_postgres().await?;
    let (admin, connection) = tokio_postgres::connect(
        &format!("host={host} port={port} user=postgres password=postgres dbname=cdc"),
        tokio_postgres::NoTls,
    )
    .await
    .map_err(source_error)?;
    tokio::spawn(connection);
    admin
        .batch_execute(
            "CREATE TABLE public.notes (id SERIAL PRIMARY KEY, note TEXT NOT NULL);
             CREATE PUBLICATION origin_pub FOR TABLE public.notes;
             SELECT pg_replication_origin_create('peer');",
        )
        .await
        .map_err(source_error)?;

    for transport in [WalTransport::StreamingReplication, WalTransport::SqlPeek] {
        let slot = format!("origin_{transport:?}").to_lowercase();
        for origin in [PostgresOrigin::None, PostgresOrigin::Any] {
            let dir = tempfile::tempdir().map_err(rustcdc::Error::IoError)?;
            let mut source = config(&host, port, &format!("{slot}_{origin:?}").to_lowercase());
            source.wal_transport = transport;
            source.origin = origin;
            let mut runtime = runtime(source, &dir).await?;
            runtime.start().await?;

            let tag = format!("{transport:?}/{origin:?}");
            // What a subscriber's apply worker does: write under the peer's origin.
            admin
                .batch_execute(&format!(
                    "SELECT pg_replication_origin_session_setup('peer');
                     INSERT INTO public.notes (note) VALUES ('applied {tag}');
                     SELECT pg_replication_origin_session_reset();
                     INSERT INTO public.notes (note) VALUES ('local {tag}');"
                ))
                .await
                .map_err(source_error)?;

            let notes = notes_until(&mut runtime, &format!("local {tag}")).await?;
            let applied = notes.contains(&format!("applied {tag}"));
            match origin {
                PostgresOrigin::None => assert!(!applied, "{tag}: {notes:?}"),
                _ => assert!(applied, "{tag}: {notes:?}"),
            }
            runtime.stop().await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_refused_password_is_an_auth_failure_not_a_retry() -> rustcdc::Result<()> {
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping postgres auth test (set CDC_RS_RUN_DOCKER_TESTS=1)");
        return Ok(());
    }
    let (_container, host, port) = start_postgres().await?;
    let dir = tempfile::tempdir().map_err(rustcdc::Error::IoError)?;
    let mut source = config(&host, port, "auth_slot");
    source.password = "wrong".into();
    let mut runtime = runtime(source, &dir).await?;

    let error = runtime.start().await.expect_err("the password is wrong");
    assert_eq!(
        error.source_kind(),
        Some(SourceErrorKind::AuthFailed),
        "{error}"
    );
    assert!(!error.is_recoverable(), "{error}");
    assert!(error.to_string().contains("28P01"), "{error}");
    Ok(())
}

#[tokio::test]
async fn membership_in_rds_replication_counts_as_the_replication_right() -> rustcdc::Result<()> {
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping postgres role test (set CDC_RS_RUN_DOCKER_TESTS=1)");
        return Ok(());
    }
    let (_container, host, port) = start_postgres().await?;
    let (admin, connection) = tokio_postgres::connect(
        &format!("host={host} port={port} user=postgres password=postgres dbname=cdc"),
        tokio_postgres::NoTls,
    )
    .await
    .map_err(source_error)?;
    tokio::spawn(connection);
    admin
        .batch_execute("CREATE ROLE rds_replication; CREATE ROLE capture LOGIN PASSWORD 'capture'")
        .await
        .map_err(source_error)?;

    let mut source = config(&host, port, "role_slot");
    source.user = "capture".into();
    source.password = "capture".into();
    let source = rustcdc::PostgresConnection::new(source);
    assert_eq!(source.prerequisites().await?.replication, Some(false));

    admin
        .batch_execute("GRANT rds_replication TO capture")
        .await
        .map_err(source_error)?;
    assert_eq!(source.prerequisites().await?.replication, Some(true));
    Ok(())
}
