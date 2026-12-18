#![cfg(feature = "mysql")]

#[path = "support/matrix.rs"]
mod matrix;

use rustcdc::TransportConfig;
use rustcdc::{MysqlConnection, MysqlSourceConfig, source::Source};
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::time::{Duration, sleep};

fn skip_mysql_version_matrix_case(case_label: &str) -> bool {
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!(
            "skipping {case_label} (set CDC_RS_RUN_DOCKER_TESTS=1 for docker-backed integration tests)"
        );
        true
    } else {
        false
    }
}

async fn connect_with_retry(connection: &MysqlConnection) -> rustcdc::Result<()> {
    let mut last_error = None;
    for _ in 0..45 {
        match connection.connect().await {
            Ok(()) => return Ok(()),
            Err(error) => {
                last_error = Some(error);
                sleep(Duration::from_millis(500)).await;
            }
        }
    }

    Err(last_error.unwrap_or_else(|| {
        rustcdc::Error::SourceError("mysql connection did not become ready in time".into())
    }))
}

async fn run_mysql_connection_lifecycle(version: &str, server_id: u32) -> rustcdc::Result<()> {
    let container = GenericImage::new("mysql", version)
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
            format!("--server-id={server_id}").as_str(),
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

    let config = MysqlSourceConfig {
        host: host.to_string(),
        port,
        user: "root".to_string(),
        password: "rootpass".to_string().into(),
        database: "cdc".to_string(),
        server_id,
        gtid_mode_enabled: false,
        binlog_format_check: true,
        transport: TransportConfig::tls_insecure_skip_verify(),
        conn_timeout_secs: 30,
        stream_poll_interval_ms: 50,
        max_events_per_poll: 1_000,
        ..Default::default()
    };

    let connection = MysqlConnection::new(config.clone());
    connect_with_retry(&connection).await?;

    use rustcdc::source::mysql::MysqlTableSelection;
    let mut probe = config;
    probe.table_include_list = vec!["mysql.*".into()];
    let (observed, selection) = probe
        .prerequisites_with_tables(Duration::from_secs(5), 1)
        .await;
    assert_eq!(observed.binlog_enabled, Some(true));
    assert_eq!(selection, MysqlTableSelection::TooLarge);
    probe.table_include_list = vec!["mysql.user".into()];
    let (_, selection) = probe
        .prerequisites_with_tables(Duration::from_secs(5), 1)
        .await;
    assert_eq!(
        selection,
        MysqlTableSelection::Visible(vec![("mysql".into(), "user".into())])
    );
    probe.table_include_list.clear();
    probe.table_exclude_list = vec!["*.*".into()];
    let (_, selection) = probe
        .prerequisites_with_tables(Duration::from_secs(5), 1)
        .await;
    assert_eq!(selection, MysqlTableSelection::Empty);

    assert_eq!(connection.source_type(), "mysql");
    assert!(connection.is_connected().await);
    connection.close().await;
    Ok(())
}

#[tokio::test]
async fn mysql_capabilities_are_consistent_in_matrix_profile() -> rustcdc::Result<()> {
    if skip_mysql_version_matrix_case("mysql capability matrix test") {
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
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;

    let host = container
        .get_host()
        .await
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;
    let port = container
        .get_host_port_ipv4(3306.tcp())
        .await
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;

    let config = MysqlSourceConfig {
        host: host.to_string(),
        port,
        user: "root".to_string(),
        password: "rootpass".to_string().into(),
        database: "cdc".to_string(),
        server_id: 303,
        gtid_mode_enabled: false,
        binlog_format_check: true,
        transport: TransportConfig::tls_insecure_skip_verify(),
        conn_timeout_secs: 30,
        stream_poll_interval_ms: 50,
        max_events_per_poll: 1_000,
        ..Default::default()
    };

    let connection = MysqlConnection::new(config);
    connect_with_retry(&connection).await?;

    let caps = connection.capabilities();
    assert!(caps.snapshot);
    assert!(caps.snapshot_checkpoint_resume);
    assert!(caps.handoff);
    assert!(caps.ddl_capture);
    assert!(caps.heartbeat);
    assert!(caps.schema_introspection);

    connection.close().await;
    Ok(())
}

#[tokio::test]
async fn mysql_connection_every_tested_version_matrix() -> rustcdc::Result<()> {
    if skip_mysql_version_matrix_case("mysql version matrix connection test") {
        return Ok(());
    }
    for (server_id, tag) in (301..).zip(matrix::tested(matrix::Engine::Mysql)) {
        run_mysql_connection_lifecycle(tag, server_id)
            .await
            .map_err(|error| rustcdc::Error::SourceError(format!("mysql {tag}: {error}")))?;
    }
    Ok(())
}
