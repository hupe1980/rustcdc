//! A clean restart with no new writes must deliver nothing — MySQL and MariaDB.
//!
//! The PostgreSQL sibling of this suite (`postgres_restart_resume_integration.rs`) exists
//! because logical decoding there filters at *transaction* granularity, so checkpointing a
//! change's own LSN replayed the whole transaction on every restart.
//!
//! MySQL is claimed not to need the same treatment: the binlog event header's `log_pos` is
//! the position of the **next** event, so a checkpointed coordinate is already a boundary
//! and `StreamHandle::resume_offset_for` can keep its default. This measures that claim.
#![cfg(feature = "mysql")]

#[path = "support/matrix.rs"]
mod matrix;

use rustcdc::source::Source;
use rustcdc::source::mysql::ServerFlavor;
use rustcdc::{MysqlConnection, MysqlSourceConfig, TransportConfig, checkpoint::MysqlOffset};
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::time::{Duration, sleep};

#[path = "rustls_provider_common.rs"]
mod rustls_provider_common;
use rustls_provider_common::install_rustls_provider;

async fn connect_admin_pool(dsn: &str) -> rustcdc::Result<sqlx::MySqlPool> {
    install_rustls_provider();
    for _ in 0..40 {
        if let Ok(pool) = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .connect(dsn)
            .await
        {
            return Ok(pool);
        }
        sleep(Duration::from_millis(500)).await;
    }
    Err(rustcdc::Error::SourceError(
        "failed to connect mysql admin pool".into(),
    ))
}

/// Returns how many events a second session receives after a clean shutdown with no DML.
async fn replayed_after_clean_restart(flavor: ServerFlavor, tag: &str) -> rustcdc::Result<usize> {
    install_rustls_provider();
    let container = GenericImage::new(flavor.source_name(), tag)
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
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;

    let host = container
        .get_host()
        .await
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;
    let port = container
        .get_host_port_ipv4(3306.tcp())
        .await
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;

    let pool = connect_admin_pool(&format!("mysql://root:rootpass@{host}:{port}/cdc")).await?;
    sqlx::query("CREATE TABLE t (id BIGINT PRIMARY KEY, data TEXT)")
        .execute(&pool)
        .await
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;

    let config = MysqlSourceConfig {
        server_flavor: flavor,
        host: host.to_string(),
        port,
        user: "root".into(),
        password: "rootpass".to_string().into(),
        database: "cdc".into(),
        server_id: 4242,
        transport: TransportConfig::plaintext(),
        ..MysqlSourceConfig::default()
    };

    // ── Session 1: capture one insert, then shut down cleanly ────────────────
    let mut connection = MysqlConnection::new(config.clone());
    connection.connect().await?;
    let mut stream = connection.start_stream(None).await?;

    sqlx::query("INSERT INTO t (id, data) VALUES (1, 'one')")
        .execute(&pool)
        .await
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;

    let mut delivered = Vec::new();
    for _ in 0..60 {
        // Rows only: a schema-change event must not count as the delivery this test
        // asserts on.
        delivered.extend(
            stream
                .next_events(250)
                .await?
                .into_iter()
                .filter(|event| !event.op.is_schema_change()),
        );
        if !delivered.is_empty() {
            break;
        }
    }
    assert_eq!(delivered.len(), 1, "session 1 must see exactly the insert");

    assert!(
        delivered[0]
            .source
            .offset
            .chars()
            .all(|c| !c.is_control() && c.is_ascii()),
        "the resume coordinate must not carry raw checksum bytes: {:?}",
        delivered[0].source.offset,
    );
    // What the runtime checkpoints for this event.
    let resume = stream
        .resume_offset_for(&delivered[0])
        .unwrap_or_else(|| delivered[0].source.offset.clone());
    // `file:pos`, then `#gtid=<set>` when GTIDs are on (MySQL 9.x defaults them on); a GTID set
    // contains colons of its own.
    let coordinate = resume
        .split_once("#gtid=")
        .map_or(resume.as_str(), |(c, _)| c);
    let (file, pos) = coordinate
        .split_once(':')
        .map(|(f, pos)| {
            let pos = pos
                .parse::<u64>()
                .unwrap_or_else(|_| panic!("mysql offset position in {resume:?}"));
            (f.to_string(), pos)
        })
        .expect("mysql offset is file:pos");
    println!("session 1 resume coordinate: {file}:{pos}");

    // Idle, then clean shutdown.
    sleep(Duration::from_secs(2)).await;
    drop(stream);
    connection.close().await;

    // ── Session 2: resume from that checkpoint, no new DML ───────────────────
    let mut connection = MysqlConnection::new(config);
    connection.connect().await?;
    let offset = MysqlOffset::new(flavor.source_name(), file, pos, String::new());
    let mut stream = connection.start_stream(Some(&offset)).await?;

    let mut replayed = Vec::new();
    for _ in 0..20 {
        replayed.extend(
            stream
                .next_events(250)
                .await?
                .into_iter()
                .filter(|event| !event.op.is_schema_change()),
        );
    }
    for event in &replayed {
        println!("REPLAYED offset={} op={}", event.source.offset, event.op);
    }
    drop(stream);
    connection.close().await;

    Ok(replayed.len())
}

#[tokio::test(flavor = "multi_thread")]
async fn mysql_restart_delivers_nothing_new() -> rustcdc::Result<()> {
    install_rustls_provider();
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping mysql restart resume test (set CDC_RS_RUN_DOCKER_TESTS=1)");
        return Ok(());
    }
    let replayed =
        replayed_after_clean_restart(ServerFlavor::Mysql, matrix::full(matrix::Engine::Mysql))
            .await?;
    assert_eq!(
        replayed, 0,
        "a clean restart with no new writes must deliver nothing; the binlog coordinate \
         recorded in the checkpoint must already be a boundary"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn mariadb_restart_delivers_nothing_new() -> rustcdc::Result<()> {
    install_rustls_provider();
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping mariadb restart resume test (set CDC_RS_RUN_DOCKER_TESTS=1)");
        return Ok(());
    }
    let replayed =
        replayed_after_clean_restart(ServerFlavor::MariaDb, matrix::full(matrix::Engine::Mariadb))
            .await?;
    assert_eq!(
        replayed, 0,
        "a clean restart with no new writes must deliver nothing on MariaDB either"
    );
    Ok(())
}
