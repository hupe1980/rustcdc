//! PostgreSQL 19 captures with no server configuration change and no restart.
//!
//! Every PostgreSQL CDC guide begins with `wal_level = logical` and a restart. From 19 the
//! server enables logical decoding itself when a logical slot is created under the default
//! `wal_level = replica` (`effective_wal_level`). This runs the connector against a stock
//! server, started with no `-c` options at all, on both WAL transports.
#![cfg(feature = "postgres")]

#[path = "support/matrix.rs"]
mod matrix;

use rustcdc::source::Source;
use rustcdc::{PostgresConnection, PostgresSourceConfig, WalTransport};
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};

fn source_error(error: impl std::fmt::Display) -> rustcdc::Error {
    rustcdc::Error::SourceError(error.to_string())
}

async fn captures_on_a_stock_server(transport: WalTransport, slot: &str) -> rustcdc::Result<()> {
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping postgres default wal_level test (set CDC_RS_RUN_DOCKER_TESTS=1)");
        return Ok(());
    }
    // No `with_cmd`: the image's own defaults, `wal_level = replica` among them.
    let container = GenericImage::new("postgres", matrix::full(matrix::Engine::Postgres))
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_DB", "cdc")
        .start()
        .await
        .map_err(source_error)?;
    let host = container.get_host().await.map_err(source_error)?;
    let port = container
        .get_host_port_ipv4(5432.tcp())
        .await
        .map_err(source_error)?;
    let (admin, conn) = tokio_postgres::connect(
        &format!("host={host} port={port} user=postgres password=postgres dbname=cdc"),
        tokio_postgres::NoTls,
    )
    .await
    .map_err(source_error)?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let version: i32 = admin
        .query_one("SELECT current_setting('server_version_num')::int", &[])
        .await
        .map_err(source_error)?
        .get(0);
    assert!(
        version >= 190_000,
        "this test means something only on PostgreSQL 19 or later; the matrix's full-suite \
         version is {version}"
    );
    let wal_level: String = admin
        .query_one("SHOW wal_level", &[])
        .await
        .map_err(source_error)?
        .get(0);
    assert_eq!(
        wal_level, "replica",
        "the server must run with the default wal_level for this test to mean anything"
    );

    admin
        .batch_execute(
            "CREATE TABLE public.t (id BIGINT PRIMARY KEY, data TEXT);
             CREATE PUBLICATION p FOR TABLE public.t;",
        )
        .await
        .map_err(source_error)?;

    let mut connection = PostgresConnection::new(PostgresSourceConfig {
        host: host.to_string(),
        port,
        user: "postgres".into(),
        password: "postgres".to_string().into(),
        database: "cdc".into(),
        replication_slot_name: slot.to_string(),
        publication_name: "p".into(),
        create_replication_slot_if_missing: true,
        stream_poll_interval_ms: 50,
        wal_transport: transport,
        transport: rustcdc::TransportConfig::plaintext(),
        ..PostgresSourceConfig::default()
    });
    connection.connect().await?;
    let mut stream = connection.start_stream(None).await?;

    admin
        .execute("INSERT INTO public.t (id, data) VALUES (1, 'one')", &[])
        .await
        .map_err(source_error)?;

    let mut rows = Vec::new();
    for _ in 0..60 {
        rows.extend(
            stream
                .next_events(250)
                .await?
                .into_iter()
                .filter(|event| !event.op.is_schema_change()),
        );
        if !rows.is_empty() {
            break;
        }
    }
    assert_eq!(rows.len(), 1, "the insert must arrive: {rows:?}");
    assert_eq!(
        rows[0].after.as_ref().and_then(|after| after.get("id")),
        Some(&serde_json::json!("1"))
    );

    let effective: String = admin
        .query_one("SHOW effective_wal_level", &[])
        .await
        .map_err(source_error)?
        .get(0);
    assert_eq!(
        effective, "logical",
        "creating the slot enables logical decoding"
    );
    drop(stream);
    connection.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn streaming_replication_captures_on_a_stock_postgres() -> rustcdc::Result<()> {
    captures_on_a_stock_server(WalTransport::StreamingReplication, "stock_streaming").await
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_peek_captures_on_a_stock_postgres() -> rustcdc::Result<()> {
    captures_on_a_stock_server(WalTransport::SqlPeek, "stock_peek").await
}
