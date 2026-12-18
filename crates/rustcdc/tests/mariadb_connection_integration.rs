#![cfg(feature = "mariadb")]

#[path = "support/matrix.rs"]
mod matrix;

use rustcdc::TransportConfig;
use rustcdc::{MariaDbConnection, MariaDbSourceConfig, MysqlSourceConfig};
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::time::{Duration, sleep};

#[path = "rustls_provider_common.rs"]
mod rustls_provider_common;
use rustls_provider_common::install_rustls_provider;

const READY_TIMEOUT: Duration = Duration::from_secs(90);
const CONNECT_TIMEOUT_SECS: u64 = 5;
const CONNECT_RETRY_BUDGET: Duration = Duration::from_secs(75);

struct MariadbTestTarget {
    _container: testcontainers::ContainerAsync<GenericImage>,
    config: MariaDbSourceConfig,
}

fn skip_mariadb_connection_case(case_label: &str) -> bool {
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() == Ok("1") {
        return false;
    }

    eprintln!("skipping {case_label} (set CDC_RS_RUN_DOCKER_TESTS=1)",);
    true
}

async fn start_mariadb_container(
    version: &str,
) -> rustcdc::Result<testcontainers::ContainerAsync<GenericImage>> {
    install_rustls_provider();
    GenericImage::new("mariadb", version)
        .with_exposed_port(3306.tcp())
        .with_wait_for(WaitFor::message_on_stderr("ready for connections"))
        .with_cmd(vec![
            "--log-bin=mysql-bin",
            "--binlog-format=ROW",
            // MariaDB defaults binlog_row_metadata to NO_LOG, MySQL to MINIMAL —
            // neither carries column names or primary-key flags, so events would be
            // emitted with positional placeholder keys and no key. connect() rejects
            // that, so the test server must match a valid production configuration.
            "--binlog-row-metadata=FULL",
            "--binlog-row-image=FULL",
            "--server-id=1",
        ])
        .with_env_var("MYSQL_ROOT_PASSWORD", "rootpass")
        .with_env_var("MYSQL_DATABASE", "cdc")
        .start()
        .await
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))
}

async fn wait_for_mariadb_admin_ready(host: &str, port: u16) -> rustcdc::Result<()> {
    install_rustls_provider();
    let dsn = format!("mysql://root:rootpass@{host}:{port}/cdc");
    let deadline = std::time::Instant::now() + READY_TIMEOUT;
    let mut backoff = Duration::from_millis(250);
    let mut last_error = None;

    while std::time::Instant::now() < deadline {
        match sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(2))
            .connect(&dsn)
            .await
        {
            Ok(pool) => {
                match sqlx::query("SELECT 1").execute(&pool).await {
                    Ok(_) => {
                        pool.close().await;
                        return Ok(());
                    }
                    Err(error) => {
                        last_error = Some(error.to_string());
                    }
                }
                pool.close().await;
            }
            Err(error) => {
                last_error = Some(error.to_string());
            }
        }

        sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(2));
    }

    Err(rustcdc::Error::SourceError(format!(
        "mariadb admin readiness probe timed out: {}",
        last_error.unwrap_or_else(|| "unknown error".to_string())
    )))
}

async fn mariadb_base_config(version: &str, server_id: u32) -> rustcdc::Result<MariadbTestTarget> {
    install_rustls_provider();
    let container = start_mariadb_container(version).await?;
    let host = container
        .get_host()
        .await
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;
    let port = container
        .get_host_port_ipv4(3306.tcp())
        .await
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;

    let host_string = host.to_string();
    wait_for_mariadb_admin_ready(&host_string, port).await?;

    Ok(MariadbTestTarget {
        _container: container,
        config: MariaDbSourceConfig::new(MysqlSourceConfig {
            host: host_string,
            port,
            user: "root".to_string(),
            password: "rootpass".to_string().into(),
            database: "cdc".to_string(),
            server_id,
            gtid_mode_enabled: false,
            binlog_format_check: true,
            transport: TransportConfig::plaintext(),
            conn_timeout_secs: CONNECT_TIMEOUT_SECS,
            stream_poll_interval_ms: 50,
            max_events_per_poll: 1_000,
            ..Default::default()
        }),
    })
}

async fn run_mariadb_connection_lifecycle(version: &str, server_id: u32) -> rustcdc::Result<()> {
    install_rustls_provider();
    let target = mariadb_base_config(version, server_id).await?;
    let observed = target
        .config
        .prerequisites(Duration::from_secs(CONNECT_TIMEOUT_SECS))
        .await;
    assert_eq!(
        observed.writable,
        Some(target.config.check_is_primary().await?)
    );
    assert_eq!(observed.full_metadata, Some(true));
    assert_eq!(observed.full_image, Some(true));
    assert_eq!(observed.replication, Some(true));
    assert_eq!(observed.position, Some(true));
    let connection = MariaDbConnection::new(target.config.into_inner());
    connect_with_retry(&connection).await?;
    assert!(connection.is_connected().await);
    connection.close().await;
    Ok(())
}

async fn connect_with_retry(connection: &MariaDbConnection) -> rustcdc::Result<()> {
    install_rustls_provider();
    let deadline = std::time::Instant::now() + CONNECT_RETRY_BUDGET;
    let mut backoff = Duration::from_millis(250);
    let mut last_error = None;
    while std::time::Instant::now() < deadline {
        match connection.connect().await {
            Ok(()) => return Ok(()),
            Err(error) => {
                last_error = Some(error);
                sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(2));
            }
        }
    }

    Err(last_error.unwrap_or_else(|| {
        rustcdc::Error::SourceError("mariadb connection did not become ready in time".into())
    }))
}

#[tokio::test]
async fn mariadb_refuses_mysql_gtid_positioning() -> rustcdc::Result<()> {
    install_rustls_provider();
    if skip_mariadb_connection_case("MariaDB positioning") {
        return Ok(());
    }

    let mut target = mariadb_base_config(matrix::full(matrix::Engine::Mariadb), 102).await?;
    target.config.gtid_mode_enabled = true;
    let connection = MariaDbConnection::new(target.config.into_inner());
    let error = connection.connect().await.unwrap_err();
    assert!(error.to_string().contains("gtid_mode_enabled"), "{error}");
    assert!(!connection.is_connected().await);
    Ok(())
}

#[tokio::test]
async fn mariadb_connection_every_tested_version() -> rustcdc::Result<()> {
    if skip_mariadb_connection_case("mariadb connection integration test") {
        return Ok(());
    }
    for (server_id, tag) in (100..).zip(matrix::tested(matrix::Engine::Mariadb)) {
        run_mariadb_connection_lifecycle(tag, server_id)
            .await
            .map_err(|error| rustcdc::Error::SourceError(format!("mariadb {tag}: {error}")))?;
    }
    Ok(())
}
