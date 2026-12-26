//! What a MySQL or MariaDB server writes to its binlog, and what the connector makes of it:
//! the ways a transaction ends, the statements among them, and where a snapshot meets it.
//! Every case here depends on what the server does, which a unit test can only assume.

#![cfg(all(feature = "mysql", feature = "mariadb"))]

#[path = "support/matrix.rs"]
mod matrix;
#[path = "rustls_provider_common.rs"]
mod rustls_provider_common;

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use matrix::Engine;
use rustcdc::{
    Event, IncrementalSnapshotConfig, MariaDbConnection, MariaDbSourceConfig, MysqlConnection,
    MysqlSourceConfig, Operation, TransportConfig,
    checkpoint::{Checkpoint, InMemoryCheckpoint, MysqlOffset},
    source::{Source, StreamHandle},
};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};

fn source_error(error: impl std::fmt::Display) -> rustcdc::Error {
    rustcdc::Error::SourceError(error.to_string())
}

struct Server {
    _container: ContainerAsync<GenericImage>,
    pool: sqlx::MySqlPool,
    config: MysqlSourceConfig,
}

impl Server {
    /// `None` when the container suites are off.
    async fn start(engine: Engine, extra: &[&str]) -> rustcdc::Result<Option<Self>> {
        if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
            eprintln!("skipping (set CDC_RS_RUN_DOCKER_TESTS=1)");
            return Ok(None);
        }
        rustls_provider_common::install_rustls_provider();
        let (image, prefix) = match engine {
            Engine::Mariadb => ("mariadb", "MARIADB"),
            _ => ("mysql", "MYSQL"),
        };
        let mut command = vec![
            "--log-bin=mysql-bin",
            "--binlog-format=ROW",
            "--binlog-row-metadata=FULL",
            "--binlog-row-image=FULL",
            "--server-id=1",
        ];
        command.extend(extra);
        let container = GenericImage::new(image, matrix::full(engine))
            .with_exposed_port(3306.tcp())
            .with_wait_for(WaitFor::message_on_stderr("ready for connections"))
            .with_env_var(format!("{prefix}_ROOT_PASSWORD"), "rootpass")
            .with_env_var(format!("{prefix}_DATABASE"), "cdc")
            .with_cmd(command)
            .start()
            .await
            .map_err(source_error)?;
        let host = container
            .get_host()
            .await
            .map_err(source_error)?
            .to_string();
        let port = container
            .get_host_port_ipv4(3306.tcp())
            .await
            .map_err(source_error)?;
        // The first "ready" is the initialising server's, which goes away again.
        let dsn = format!("mysql://root:rootpass@{host}:{port}/cdc?charset=utf8mb4");
        let deadline = Instant::now() + Duration::from_secs(120);
        let pool = loop {
            match sqlx::MySqlPool::connect(&dsn).await {
                Ok(pool) => break pool,
                Err(_) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(error) => return Err(source_error(error)),
            }
        };
        Ok(Some(Self {
            _container: container,
            pool,
            config: MysqlSourceConfig {
                host,
                port,
                user: "root".into(),
                password: "rootpass".to_string().into(),
                database: "cdc".into(),
                server_id: 4300,
                gtid_mode_enabled: extra.contains(&"--gtid-mode=ON"),
                transport: TransportConfig::plaintext(),
                stream_poll_interval_ms: 50,
                ..MysqlSourceConfig::default()
            },
        }))
    }

    /// Run statements on one session.
    async fn run(&self, statements: &[&str]) -> rustcdc::Result<()> {
        let mut session = self.pool.acquire().await.map_err(source_error)?;
        for statement in statements {
            sqlx::raw_sql(sqlx::AssertSqlSafe(*statement))
                .execute(&mut *session)
                .await
                .map_err(|error| source_error(format!("{statement}: {error}")))?;
        }
        Ok(())
    }

    async fn mysql(&self) -> rustcdc::Result<MysqlConnection> {
        let connection = MysqlConnection::new(self.config.clone());
        connection.connect().await?;
        Ok(connection)
    }

    async fn mariadb(&self) -> rustcdc::Result<MariaDbConnection> {
        let connection =
            MariaDbConnection::new(MariaDbSourceConfig::new(self.config.clone()).into_inner());
        connection.connect().await?;
        Ok(connection)
    }
}

const GTID: &[&str] = &["--gtid-mode=ON", "--enforce-gtid-consistency=ON"];

/// Read until the row or statement `done` accepts, which the test wrote last.
async fn read_until(
    stream: &mut dyn StreamHandle,
    done: impl Fn(&Event) -> bool,
) -> rustcdc::Result<Vec<Event>> {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut events = Vec::new();
    while Instant::now() < deadline {
        let batch = stream.next_events(200).await?;
        let end = batch.iter().any(&done);
        events.extend(batch);
        if end {
            return Ok(events);
        }
    }
    panic!("the last write never arrived; got {:?}", lines(&events));
}

fn id(event: &Event) -> String {
    let row = event.after.as_ref().or(event.before.row());
    match row.and_then(|row| row.get("id")) {
        Some(serde_json::Value::String(id)) => id.clone(),
        Some(id) => id.to_string(),
        None => String::new(),
    }
}

/// `schema.table op id`, one per event.
fn lines(events: &[Event]) -> Vec<String> {
    events
        .iter()
        .map(|event| {
            format!(
                "{}.{} {:?} {}",
                event.schema.as_deref().unwrap_or("-"),
                event.table,
                event.op,
                id(event)
            )
            .trim_end()
            .to_string()
        })
        .collect()
}

fn is_marker(event: &Event) -> bool {
    event.table == "marker" && event.op == Operation::Insert
}

const MARKER: &str = "CREATE TABLE cdc.marker (id INT PRIMARY KEY)";

/// A MyISAM transaction ends in a `COMMIT` statement, not in an XID event.
#[tokio::test]
async fn rows_of_a_non_transactional_table_are_delivered() -> rustcdc::Result<()> {
    for (engine, table) in [(Engine::Mysql, "MyISAM"), (Engine::Mariadb, "Aria")] {
        let Some(server) = Server::start(engine, &[]).await? else {
            return Ok(());
        };
        let create = format!("CREATE TABLE plain (id INT PRIMARY KEY) ENGINE={table}");
        server.run(&[MARKER, &create]).await?;
        let mut stream = match engine {
            Engine::Mariadb => server.mariadb().await?.start_stream(None).await?,
            _ => server.mysql().await?.start_stream(None).await?,
        };
        server
            .run(&[
                "INSERT INTO plain VALUES (1), (2)",
                "DELETE FROM plain WHERE id = 1",
                "INSERT INTO marker VALUES (1)",
            ])
            .await?;
        let events = read_until(stream.as_mut(), is_marker).await?;
        assert_eq!(
            lines(&events),
            [
                "cdc.plain Insert 1",
                "cdc.plain Insert 2",
                "cdc.plain Delete 1",
                "cdc.marker Insert 1"
            ],
            "{table}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_one_phase_xa_transaction_is_delivered_and_a_two_phase_one_refused() -> rustcdc::Result<()>
{
    for engine in [Engine::Mysql, Engine::Mariadb] {
        let Some(server) = Server::start(engine, &[]).await? else {
            return Ok(());
        };
        server
            .run(&[MARKER, "CREATE TABLE t (id INT PRIMARY KEY)"])
            .await?;
        let mut stream = match engine {
            Engine::Mariadb => server.mariadb().await?.start_stream(None).await?,
            _ => server.mysql().await?.start_stream(None).await?,
        };
        server
            .run(&[
                "XA START 'one'",
                "INSERT INTO t VALUES (1)",
                "XA END 'one'",
                "XA COMMIT 'one' ONE PHASE",
                "INSERT INTO marker VALUES (1)",
            ])
            .await?;
        let events = read_until(stream.as_mut(), is_marker).await?;
        assert_eq!(lines(&events), ["cdc.t Insert 1", "cdc.marker Insert 1"]);

        server
            .run(&[
                "XA START 'two'",
                "INSERT INTO t VALUES (2)",
                "XA END 'two'",
                "XA PREPARE 'two'",
                "XA ROLLBACK 'two'",
                "INSERT INTO marker VALUES (2)",
            ])
            .await?;
        let error = read_until(stream.as_mut(), is_marker)
            .await
            .expect_err("a prepared change is neither committed nor rolled back");
        assert!(
            matches!(error, rustcdc::Error::Unrecoverable(_)),
            "{error:?}"
        );
        assert!(error.to_string().contains("XA PREPARE"), "{error}");
    }
    Ok(())
}

/// Two writers keep committing while snapshots are taken. Every row must be in the snapshot or
/// in the stream that starts where it ends, and in one of them only.
#[tokio::test]
async fn a_row_committed_while_the_snapshot_opens_is_in_it_or_in_the_stream() -> rustcdc::Result<()>
{
    let Some(server) = Server::start(Engine::Mysql, GTID).await? else {
        return Ok(());
    };
    server
        .run(&[
            MARKER,
            "CREATE TABLE t (id BIGINT PRIMARY KEY AUTO_INCREMENT, v INT)",
        ])
        .await?;
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..8)
        .map(|writer| {
            let (pool, stop) = (server.pool.clone(), stop.clone());
            tokio::spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    sqlx::query("INSERT INTO t (v) VALUES (?)")
                        .bind(writer)
                        .execute(&pool)
                        .await
                        .unwrap();
                }
            })
        })
        .collect();
    let mut problems = Vec::new();
    for round in 1..=15 {
        let mut connection = server.mysql().await?;
        let mut snapshot = connection.start_snapshot(&["cdc.t"]).await?;
        let mut seen: BTreeMap<u64, u32> = BTreeMap::new();
        loop {
            let chunk = snapshot.next_chunk(5_000).await?;
            if chunk.is_empty() {
                break;
            }
            for event in chunk.iter().filter(|event| event.op == Operation::Read) {
                *seen.entry(id(event).parse().unwrap()).or_default() += 1;
            }
        }
        let mut stream = connection.start_stream(None).await?;
        connection
            .perform_handoff(snapshot.as_mut(), stream.as_mut())
            .await?;
        server
            .run(&[&format!("INSERT INTO marker VALUES ({round})")])
            .await?;
        for event in read_until(stream.as_mut(), is_marker).await? {
            if event.table == "t" {
                *seen.entry(id(&event).parse().unwrap()).or_default() += 1;
            }
        }
        let newest = *seen.keys().last().unwrap();
        // The newest ids can still be uncommitted at the marker.
        for wanted in 1..newest.saturating_sub(50) {
            match seen.get(&wanted) {
                Some(1) => {}
                other => problems.push(format!("round {round}: id {wanted} seen {other:?}")),
            }
        }
        connection.close().await;
    }
    stop.store(true, Ordering::Relaxed);
    for writer in writers {
        writer.await.map_err(source_error)?;
    }
    assert!(problems.is_empty(), "{problems:#?}");
    Ok(())
}

/// Two tables with one name, and a row changed twice between the snapshot and the stream.
#[tokio::test]
async fn the_handoff_drops_no_change() -> rustcdc::Result<()> {
    let Some(server) = Server::start(Engine::Mysql, &[]).await? else {
        return Ok(());
    };
    server
        .run(&[
            MARKER,
            "CREATE DATABASE other",
            "CREATE TABLE cdc.t (id INT PRIMARY KEY, v INT)",
            "CREATE TABLE other.t (id INT PRIMARY KEY, v INT)",
            "INSERT INTO cdc.t VALUES (1, 0)",
        ])
        .await?;
    let mut connection = server.mysql().await?;
    let mut snapshot = connection.start_snapshot(&["cdc.t", "other.t"]).await?;
    server
        .run(&[
            "INSERT INTO other.t VALUES (7, 1)",
            "INSERT INTO cdc.t VALUES (7, 1)",
            "UPDATE cdc.t SET v = 2 WHERE id = 7",
            "DELETE FROM cdc.t WHERE id = 7",
            "INSERT INTO marker VALUES (1)",
        ])
        .await?;
    while !snapshot.next_chunk(100).await?.is_empty() {}
    let mut stream = connection.start_stream(None).await?;
    connection
        .perform_handoff(snapshot.as_mut(), stream.as_mut())
        .await?;
    let events = read_until(stream.as_mut(), is_marker).await?;
    assert_eq!(
        lines(&events),
        [
            "other.t Insert 7",
            "cdc.t Insert 7",
            "cdc.t Update 7",
            "cdc.t Delete 7",
            "cdc.marker Insert 1"
        ]
    );
    Ok(())
}

/// A checkpoint taken from another server of the topology: its GTID set holds here, its file
/// and position do not. Whatever they name, everything after the set must arrive.
#[tokio::test]
async fn a_failover_resumes_by_the_gtid_set_alone() -> rustcdc::Result<()> {
    let Some(server) = Server::start(Engine::Mysql, GTID).await? else {
        return Ok(());
    };
    server
        .run(&[MARKER, "CREATE TABLE t (id INT PRIMARY KEY)"])
        .await?;
    let mut connection = server.mysql().await?;
    let stream = connection.start_stream(None).await?;
    let mut checkpoint = InMemoryCheckpoint::default();
    stream.save_position(&mut checkpoint).await?;
    drop(stream);
    connection.close().await;
    let saved = checkpoint.load().await?.expect("a saved position");
    let saved = MysqlOffset::from_bytes(&saved.encode()?)?;

    server
        .run(&[
            "INSERT INTO t VALUES (1)",
            "FLUSH BINARY LOGS",
            "INSERT INTO t VALUES (2)",
            "INSERT INTO marker VALUES (1)",
        ])
        .await?;
    let newest: String = sqlx::query_scalar("SHOW BINARY LOG STATUS")
        .fetch_one(&server.pool)
        .await
        .map_err(source_error)?;

    // A file this server does not have, and one it has with the missed change before it.
    for file in ["old-primary.000042".to_string(), newest] {
        let elsewhere = MysqlOffset {
            binlog_file: file.clone(),
            binlog_pos: 4,
            ..saved.clone()
        };
        let mut resumed = server.mysql().await?;
        let mut stream = resumed.start_stream(Some(&elsewhere)).await?;
        let events = read_until(stream.as_mut(), is_marker).await?;
        assert_eq!(
            lines(&events),
            ["cdc.t Insert 1", "cdc.t Insert 2", "cdc.marker Insert 1"],
            "{file}"
        );
        drop(stream);
        resumed.close().await;
    }
    Ok(())
}

/// MySQL 8.4 puts a tag into the GTID, and into the executed set a stream resumes from.
#[tokio::test]
async fn a_stream_resumes_past_tagged_gtids() -> rustcdc::Result<()> {
    let Some(server) = Server::start(Engine::Mysql, GTID).await? else {
        return Ok(());
    };
    server
        .run(&[
            MARKER,
            "CREATE TABLE t (id INT PRIMARY KEY)",
            "SET SESSION gtid_next = 'AUTOMATIC:billing'",
            "INSERT INTO t VALUES (1)",
            "SET SESSION gtid_next = 'AUTOMATIC'",
        ])
        .await?;
    let mut connection = server.mysql().await?;
    let mut stream = connection.start_stream(None).await?;
    server
        .run(&[
            "SET SESSION gtid_next = 'AUTOMATIC:billing'",
            "INSERT INTO t VALUES (2)",
            "SET SESSION gtid_next = 'AUTOMATIC'",
            "INSERT INTO marker VALUES (1)",
        ])
        .await?;
    let events = read_until(stream.as_mut(), is_marker).await?;
    assert_eq!(lines(&events), ["cdc.t Insert 2", "cdc.marker Insert 1"]);
    let mut checkpoint = InMemoryCheckpoint::default();
    stream.save_position(&mut checkpoint).await?;
    connection.close().await;

    server
        .run(&[
            "SET SESSION gtid_next = 'AUTOMATIC:billing'",
            "INSERT INTO t VALUES (3)",
            "SET SESSION gtid_next = 'AUTOMATIC'",
            "INSERT INTO marker VALUES (2)",
        ])
        .await?;
    let saved = checkpoint.load().await?.expect("a saved position");
    let mut resumed = server.mysql().await?;
    let mut stream = resumed.start_stream(Some(saved.as_ref())).await?;
    let events = read_until(stream.as_mut(), is_marker).await?;
    assert_eq!(lines(&events), ["cdc.t Insert 3", "cdc.marker Insert 2"]);
    Ok(())
}

/// The keyset cursor compares in SQL what it read as JSON: every key type must survive that.
#[tokio::test]
async fn an_incremental_snapshot_pages_through_every_key_type() -> rustcdc::Result<()> {
    let Some(server) = Server::start(Engine::Mysql, &[]).await? else {
        return Ok(());
    };
    let keys = [
        (
            "k_uuid",
            "BINARY(16)",
            [
                "x'00FF00000000000000000000000000AA'",
                "x'7F000000000000000000000000000001'",
                "x'80000000000000000000000000000001'",
                "x'C3280000000000000000000000000001'",
                "x'FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF'",
            ],
        ),
        (
            "k_dec",
            "DECIMAL(30,10)",
            [
                "-1.5",
                "9",
                "10",
                "12345678901234567890.0000000001",
                "12345678901234567890.0000000002",
            ],
        ),
        (
            "k_enum",
            "ENUM('small','medium','large','x','a')",
            ["'small'", "'medium'", "'large'", "'x'", "'a'"],
        ),
        (
            "k_big",
            "BIGINT UNSIGNED",
            [
                "1",
                "9007199254740993",
                "9007199254740994",
                "18446744073709551614",
                "18446744073709551615",
            ],
        ),
        (
            "k_ts",
            "DATETIME(6)",
            [
                "'2026-01-01 00:00:00.000001'",
                "'2026-01-01 00:00:00.000002'",
                "'2026-01-01 00:00:00.1'",
                "'2026-01-02'",
                "'2027-01-01'",
            ],
        ),
        (
            "k_latin",
            "VARCHAR(20) CHARACTER SET latin1",
            ["'a'", "'B'", "'c'", "'\u{e9}'", "'\u{fc}'"],
        ),
        ("k_float", "FLOAT", ["-1.1", "0.1", "0.2", "1.1", "3.4e10"]),
        (
            "k_double",
            "DOUBLE",
            [
                "-1e300",
                "0.1",
                "0.1e0 + 0.2e0",
                "0.3000000000000001",
                "1e300",
            ],
        ),
    ];
    server.run(&["SET NAMES utf8mb4"]).await?;
    for (table, key_type, values) in keys {
        let create = format!("CREATE TABLE {table} (id {key_type} PRIMARY KEY, n INT)");
        let rows: Vec<String> = values
            .iter()
            .enumerate()
            .map(|(n, value)| format!("({value}, {n})"))
            .collect();
        let insert = format!("INSERT INTO {table} VALUES {}", rows.join(", "));
        server.run(&[&create, &insert]).await?;
    }

    let mut problems = Vec::new();
    for (table, _, _) in keys {
        let mut connection = server.mysql().await?;
        let mut handle = connection
            .start_incremental_snapshot(
                IncrementalSnapshotConfig::new(vec![format!("cdc.{table}")]).with_chunk_size(2),
                None,
            )
            .await?;
        let mut seen = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            match handle.next_events(50).await {
                Ok(events) => seen.extend(
                    events
                        .iter()
                        .filter(|event| event.op == Operation::Read)
                        .map(|event| event.after.as_ref().unwrap()["n"].to_string()),
                ),
                Err(error) => {
                    problems.push(format!("{table}: {error}"));
                    break;
                }
            }
        }
        seen.sort();
        let numbers: Vec<&str> = seen.iter().map(|n| n.trim_matches('"')).collect();
        if numbers != ["0", "1", "2", "3", "4"] {
            problems.push(format!("{table}: read rows {numbers:?}"));
        }
        connection.close().await;
    }
    assert!(problems.is_empty(), "{problems:#?}");
    Ok(())
}

/// The binlog holds text in the column's own character set; a snapshot arrives as UTF-8.
#[tokio::test]
async fn text_reads_the_same_from_the_snapshot_and_the_stream() -> rustcdc::Result<()> {
    let Some(server) = Server::start(Engine::Mysql, &[]).await? else {
        return Ok(());
    };
    server
        .run(&[
            "CREATE TABLE marker (id INT PRIMARY KEY)",
            "CREATE TABLE t (id INT PRIMARY KEY, \
             latin VARCHAR(20) CHARACTER SET latin1, gbk VARCHAR(20) CHARACTER SET gbk, \
             u16 VARCHAR(20) CHARACTER SET utf16, \
             kind ENUM('stra\u{df}e', 'x') CHARACTER SET latin1)",
        ])
        .await?;
    let insert = |id: u32| {
        format!(
            "INSERT INTO t VALUES ({id}, 'caf\u{e9} \u{20ac}', '\u{4e2d}\u{6587}', \
             '\u{1f600}', 'stra\u{df}e')"
        )
    };
    server.run(&["SET NAMES utf8mb4", &insert(1)]).await?;
    let mut connection = server.mysql().await?;
    let mut snapshot = connection.start_snapshot(&["cdc.t"]).await?;
    let read = snapshot.next_chunk(10).await?;
    let mut stream = connection.start_stream(None).await?;
    server
        .run(&[
            "SET NAMES utf8mb4",
            &insert(2),
            "INSERT INTO marker VALUES (1)",
        ])
        .await?;
    let streamed = read_until(stream.as_mut(), is_marker).await?;
    let row = |events: &[Event]| {
        let event = events.iter().find(|event| event.table == "t").unwrap();
        let mut row = event.after.clone().unwrap();
        row.as_object_mut().unwrap().remove("id");
        row
    };
    assert_eq!(row(&read)["latin"], "caf\u{e9} \u{20ac}");
    assert_eq!(row(&read), row(&streamed));
    Ok(())
}

/// Statements as clients spell them. The default schema is the session's, not the connector's.
#[tokio::test]
async fn a_statement_is_attributed_to_its_table_however_it_is_spelled() -> rustcdc::Result<()> {
    for engine in [Engine::Mysql, Engine::Mariadb] {
        let Some(server) = Server::start(engine, &[]).await? else {
            return Ok(());
        };
        server
            .run(&[
                MARKER,
                "CREATE DATABASE other",
                "CREATE TABLE other.t (id INT PRIMARY KEY)",
                "CREATE TABLE cdc.a (id INT PRIMARY KEY)",
                "CREATE TABLE cdc.b (id INT PRIMARY KEY)",
            ])
            .await?;
        let mut stream = match engine {
            Engine::Mariadb => server.mariadb().await?.start_stream(None).await?,
            _ => server.mysql().await?.start_stream(None).await?,
        };
        server
            .run(&[
                "USE other",
                "/* app */ TRUNCATE t",
                "alter table t add column v int",
                "USE cdc",
                "RENAME TABLE a TO a2",
                "DROP TABLE a2, b",
                "CREATE TABLE copied (id INT PRIMARY KEY) SELECT 5 AS id",
                "INSERT INTO marker VALUES (1)",
            ])
            .await?;
        let events = read_until(stream.as_mut(), is_marker).await?;
        assert_eq!(
            lines(&events),
            [
                "other.t Truncate",
                "other.t__ddl_events SchemaChange",
                "cdc.a__ddl_events SchemaChange",
                "cdc.a2__ddl_events SchemaChange",
                "cdc.a2__ddl_events SchemaChange",
                "cdc.b__ddl_events SchemaChange",
                "cdc.copied__ddl_events SchemaChange",
                "cdc.copied Insert 5",
                "cdc.marker Insert 1"
            ]
        );
    }
    Ok(())
}

/// Compressed events decode to nothing, so a server that writes them is refused up front.
#[tokio::test]
async fn a_mariadb_that_compresses_events_is_refused() -> rustcdc::Result<()> {
    let Some(server) = Server::start(Engine::Mariadb, &["--log-bin-compress=ON"]).await? else {
        return Ok(());
    };
    let error = match server.mariadb().await {
        Ok(_) => panic!("connect accepted log_bin_compress=ON"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("log_bin_compress"), "{error}");
    Ok(())
}

/// The snapshot's lock needs a privilege the replication grants do not include.
#[tokio::test]
async fn a_snapshot_without_lock_tables_says_what_is_missing() -> rustcdc::Result<()> {
    let Some(mut server) = Server::start(Engine::Mysql, &[]).await? else {
        return Ok(());
    };
    server
        .run(&[
            "CREATE TABLE t (id INT PRIMARY KEY)",
            "CREATE USER capture IDENTIFIED BY 'secret'",
            "GRANT SELECT ON cdc.* TO capture",
            "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO capture",
        ])
        .await?;
    server.config.user = "capture".into();
    server.config.password = "secret".to_string().into();
    server.config.transport = TransportConfig::tls_insecure_skip_verify();
    let mut connection = server.mysql().await?;
    let error = match connection.start_snapshot(&["cdc.t"]).await {
        Ok(_) => panic!("the snapshot started without its lock"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("LOCK TABLES privilege"),
        "{error}"
    );
    server
        .run(&["GRANT LOCK TABLES ON cdc.* TO capture"])
        .await?;
    // An open session keeps its database privileges until its next `USE`.
    connection.close().await;
    connection.connect().await?;
    connection.start_snapshot(&["cdc.t"]).await?;
    Ok(())
}

/// One value per line of `cases`, inserted twice: before a snapshot reads it and while the
/// stream runs. Whatever the server stores, both paths must hand over the same row, under the
/// same key.
#[tokio::test]
async fn every_value_and_key_reads_the_same_from_the_snapshot_and_the_stream() -> rustcdc::Result<()>
{
    let shared: &[(&str, &[&str])] = &[
        ("BINARY(4)", &["x'01020300'", "x'00000000'", "x'FFFFFFFF'"]),
        ("VARBINARY(4)", &["x'0100'", "x''", "'text'"]),
        ("BLOB", &["x'DEAD00'", "'text'"]),
        ("CHAR(4)", &["'ab'", "''"]),
        ("TINYINT UNSIGNED", &["0", "255"]),
        ("BIGINT UNSIGNED", &["18446744073709551615"]),
        (
            "DECIMAL(30,10)",
            &["-0.5", "12345678901234567890.0000000001"],
        ),
        ("FLOAT", &["0.1", "-3.4e38"]),
        ("DOUBLE", &["0.1e0 + 0.2e0", "1e300"]),
        ("BIT(9)", &["b'100000001'", "b'0'"]),
        ("YEAR", &["2026", "1901", "0"]),
        ("DATE", &["'2026-01-02'", "'0000-00-00'"]),
        ("TIME(1)", &["'01:02:03.5'", "'-01:02:03.5'"]),
        ("TIME(2)", &["'-01:02:03.50'", "'-838:59:58.01'"]),
        ("TIME(3)", &["'-00:00:00.250'"]),
        ("TIME(6)", &["'-00:00:00.000001'", "'838:59:59'"]),
        ("TIME", &["'-10:00:00'"]),
        (
            "DATETIME(3)",
            &["'2026-01-02 03:04:05.678'", "'0000-00-00 00:00:00'"],
        ),
        ("TIMESTAMP(6)", &["'2026-01-02 03:04:05.000001'"]),
        (
            "TIMESTAMP",
            &["'2026-01-02 03:04:05'", "'0000-00-00 00:00:00'"],
        ),
        ("ENUM('a','b')", &["'b'"]),
        ("SET('a','b','c')", &["'a,c'", "''"]),
        (
            "POINT",
            &[
                "ST_GeomFromText('POINT(0 0)')",
                "ST_GeomFromText('POINT(1 1)')",
            ],
        ),
        ("INT INVISIBLE", &["7"]),
        ("JSON", &["'{\"b\": [1, null, \"x\"], \"a\": 1.5}'"]),
    ];
    let mysql: &[(&str, &[&str])] = &[(
        "JSON",
        &[
            "JSON_OBJECT('p', 1.50, 'n', CAST(2 AS UNSIGNED))",
            "JSON_OBJECT('d', DATE'2026-01-02')",
            "JSON_OBJECT('t', TIME'-01:02:03.5')",
            "JSON_OBJECT('at', TIMESTAMP'2026-01-02 03:04:05.5')",
            "JSON_ARRAY(1e0, 0.1e0, -5, true)",
            "JSON_OBJECT('b', x'0102')",
        ],
    )];
    let mariadb: &[(&str, &[&str])] = &[
        ("UUID", &["'123e4567-e89b-12d3-a456-426655440000'"]),
        ("INET4", &["'10.0.0.1'"]),
        ("INET6", &["'2001:db8::ff00:42:8329'"]),
        ("TIMESTAMP(3)", &["'2050-01-02 03:04:05.678'"]),
    ];

    let mut problems = Vec::new();
    for (engine, own) in [(Engine::Mysql, mysql), (Engine::Mariadb, mariadb)] {
        let Some(server) = Server::start(engine, &["--sql-mode="]).await? else {
            return Ok(());
        };
        server.run(&[MARKER]).await?;
        for (n, (declared, values)) in shared.iter().chain(own).enumerate() {
            let table = format!("t{n}");
            let nullable = if declared.starts_with("TIMESTAMP") {
                "NULL"
            } else {
                ""
            };
            let insert = |first: usize| -> String {
                let rows: Vec<String> = values
                    .iter()
                    .enumerate()
                    .map(|(i, value)| format!("({}, {value})", first + i))
                    .collect();
                format!("INSERT INTO {table} (id, v) VALUES {}", rows.join(", "))
            };
            server
                .run(&[
                    &format!("CREATE TABLE {table} (id INT PRIMARY KEY, v {declared} {nullable})"),
                    &insert(0),
                ])
                .await?;
            problems.extend(
                paths_that_differ(&server, engine, &table, &[insert(100)], values.len())
                    .await
                    .into_iter()
                    .map(|problem| format!("{engine:?} {declared}: {problem}")),
            );
        }
        // Key order is not column order, and the last column of the key ends in zero bytes.
        server
            .run(&[
                "CREATE TABLE keyed (id INT, a INT, b BINARY(2), PRIMARY KEY (b, id))",
                "INSERT INTO keyed VALUES (0, 1, x'0100')",
            ])
            .await?;
        let insert = "INSERT INTO keyed VALUES (100, 1, x'0100')".to_string();
        problems.extend(
            paths_that_differ(&server, engine, "keyed", &[insert], 1)
                .await
                .into_iter()
                .map(|problem| format!("{engine:?} composite key: {problem}")),
        );
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
    Ok(())
}

/// Rows `0..count` are in the table; `writes` insert the same values as `100..`.
async fn paths_that_differ(
    server: &Server,
    engine: Engine,
    table: &str,
    writes: &[String],
    count: usize,
) -> Vec<String> {
    let config = server.config.clone();
    let name = format!("cdc.{table}");
    let (ready, started) = tokio::sync::oneshot::channel();
    let watched = table.to_string();
    // A task of its own, so that a decoder's panic is a finding and not the end of the test.
    let reader = tokio::spawn(async move {
        let marker = move |event: &Event| {
            event.table == watched && id(event) == (100 + count - 1).to_string()
        };
        macro_rules! read {
            ($connection:expr) => {{
                let mut connection = $connection;
                connection.connect().await?;
                let mut handle = connection.start_snapshot(&[&name]).await?;
                let snapshot = handle.next_chunk(100).await?;
                let mut stream = connection.start_stream(None).await?;
                let _ = ready.send(());
                let streamed = tokio::time::timeout(
                    Duration::from_secs(10),
                    read_until(stream.as_mut(), marker),
                )
                .await
                .map_err(|_| source_error("the row never arrived"))??;
                Ok::<_, rustcdc::Error>((snapshot, streamed))
            }};
        }
        match engine {
            Engine::Mariadb => read!(MariaDbConnection::new(
                MariaDbSourceConfig::new(config).into_inner()
            )),
            _ => read!(MysqlConnection::new(config)),
        }
    });
    let _ = started.await;
    for write in writes {
        if let Err(error) = server.run(&[write]).await {
            return vec![error.to_string()];
        }
    }
    let (snapshot, streamed) = match reader.await {
        Ok(Ok(read)) => read,
        Ok(Err(error)) => return vec![error.to_string()],
        Err(panic) => return vec![panic.to_string()],
    };
    let find = |events: &[Event], wanted: usize| {
        let event = events
            .iter()
            .find(|event| event.table == table && id(event) == wanted.to_string())?;
        let mut row = event.after.clone()?;
        row.as_object_mut()?.remove("id");
        Some((row, event.primary_key.clone()))
    };
    (0..count)
        .filter_map(|n| {
            let (left, right) = (find(&snapshot, n), find(&streamed, 100 + n));
            (left.is_none() || left != right)
                .then(|| format!("row {n}: snapshot {left:?}, stream {right:?}"))
        })
        .collect()
}

/// Writers race the chunk reads. Applying the events in order must end in the table's state:
/// a chunk row read before a change and delivered after it would undo the change.
#[tokio::test]
async fn an_incremental_snapshot_under_writes_ends_in_the_table() -> rustcdc::Result<()> {
    let mut problems = Vec::new();
    for (engine, extra) in [
        (Engine::Mariadb, &[][..]),
        (Engine::Mysql, &[][..]),
        (Engine::Mysql, GTID),
    ] {
        let Some(server) = Server::start(engine, extra).await? else {
            return Ok(());
        };
        let rows: Vec<String> = (0..2_000).map(|n| format!("({n}, 0)")).collect();
        let insert = format!("INSERT INTO t VALUES {}", rows.join(","));
        server
            .run(&[
                MARKER,
                "CREATE TABLE t (id INT PRIMARY KEY, v INT)",
                &insert,
            ])
            .await?;
        let config = IncrementalSnapshotConfig::new(vec!["cdc.t".into()]).with_chunk_size(500);
        let stop = Arc::new(AtomicBool::new(false));
        let mut writers: tokio::task::JoinSet<_> = (0..4)
            .map(|writer: i64| {
                let (pool, stop) = (server.pool.clone(), Arc::clone(&stop));
                async move {
                    let mut n = writer * 7_919;
                    while !stop.load(Ordering::Relaxed) {
                        n += 104_729;
                        let row = n % 2_000;
                        let sql = if n % 5 == 0 {
                            format!("DELETE FROM t WHERE id = {row}")
                        } else {
                            format!("UPDATE t SET v = v + 1 WHERE id = {row}")
                        };
                        let _ = sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&pool).await;
                    }
                }
            })
            .collect();

        let mut table: BTreeMap<String, String> = BTreeMap::new();
        let mut last_read = Instant::now();
        macro_rules! drive {
            ($connection:expr) => {{
                let mut connection = $connection;
                let mut handle = connection.start_incremental_snapshot(config, None).await?;
                let mut marked = false;
                loop {
                    let events = handle.next_events(200).await?;
                    let mut done = false;
                    for event in &events {
                        done |= is_marker(event);
                        if event.table != "t" {
                            continue;
                        }
                        if event.op == Operation::Read {
                            last_read = Instant::now();
                        }
                        match &event.after {
                            Some(row) => table.insert(id(event), row["v"].to_string()),
                            None => table.remove(&id(event)),
                        };
                    }
                    if done {
                        break;
                    }
                    if !marked && last_read.elapsed() > Duration::from_secs(3) {
                        stop.store(true, Ordering::Relaxed);
                        // The marker is the end, so no write may come after it.
                        while writers.join_next().await.is_some() {}
                        server.run(&["INSERT INTO marker VALUES (1)"]).await?;
                        marked = true;
                    }
                }
            }};
        }
        match engine {
            Engine::Mariadb => drive!(server.mariadb().await?),
            _ => drive!(server.mysql().await?),
        }
        let want: BTreeMap<String, String> = sqlx::query_as::<_, (i32, i32)>("SELECT id, v FROM t")
            .fetch_all(&server.pool)
            .await
            .map_err(source_error)?
            .into_iter()
            .map(|(id, v)| (id.to_string(), format!("\"{v}\"")))
            .collect();
        let ids: std::collections::BTreeSet<_> = table.keys().chain(want.keys()).collect();
        let wrong: Vec<_> = ids
            .into_iter()
            .map(|id| (id, table.get(id), want.get(id)))
            .filter(|(_, delivered, stored)| delivered != stored)
            .collect();
        if !wrong.is_empty() {
            problems.push(format!(
                "{engine:?} {extra:?}: {} rows differ (id, delivered, stored): {:?}",
                wrong.len(),
                &wrong[..wrong.len().min(20)]
            ));
        }
    }
    assert!(problems.is_empty(), "{problems:#?}");
    Ok(())
}

/// A table nobody captures must not be able to stop the pipeline, whatever is in it.
#[tokio::test]
async fn a_row_that_cannot_be_decoded_stops_only_a_pipeline_that_captures_it() -> rustcdc::Result<()>
{
    let Some(mut server) = Server::start(Engine::Mysql, &[]).await? else {
        return Ok(());
    };
    server
        .run(&[
            MARKER,
            "CREATE TABLE odd (id INT PRIMARY KEY, v VARCHAR(9) CHARACTER SET utf32)",
        ])
        .await?;
    server.config.table_include_list = vec!["cdc.marker".into()];
    let mut stream = server.mysql().await?.start_stream(None).await?;
    server
        .run(&[
            "INSERT INTO odd VALUES (1, 'x')",
            "INSERT INTO marker VALUES (1)",
        ])
        .await?;
    let events = read_until(stream.as_mut(), is_marker).await?;
    assert_eq!(lines(&events), ["cdc.marker Insert 1"]);
    Ok(())
}

/// A peer that goes away without closing the connection sends nothing, and an idle server sends
/// nothing either: only the heartbeat tells the two apart.
#[tokio::test]
async fn a_server_that_falls_silent_ends_the_stream() -> rustcdc::Result<()> {
    for engine in [Engine::Mysql, Engine::Mariadb] {
        let Some(server) = Server::start(engine, &[]).await? else {
            return Ok(());
        };
        server.run(&[MARKER]).await?;
        let mut stream = match engine {
            Engine::Mariadb => server.mariadb().await?.start_stream(None).await?,
            _ => server.mysql().await?.start_stream(None).await?,
        };
        server.run(&["INSERT INTO marker VALUES (1)"]).await?;
        read_until(stream.as_mut(), is_marker).await?;

        // Idle for longer than the bound: the heartbeats keep it alive.
        let idle = Instant::now();
        while idle.elapsed() < Duration::from_secs(70) {
            stream.next_events(1_000).await?;
        }
        server._container.pause().await.map_err(source_error)?;
        let silent = Instant::now();
        let ended = loop {
            match stream.next_events(1_000).await {
                Err(error) => break Some(error.to_string()),
                Ok(_) if silent.elapsed() > Duration::from_secs(90) => break None,
                Ok(_) => {}
            }
        };
        server._container.unpause().await.map_err(source_error)?;
        let ended = ended.unwrap_or_else(|| panic!("{engine:?}: 90 s of silence went unnoticed"));
        assert!(ended.contains("heartbeat"), "{ended}");
    }
    Ok(())
}

/// Each batch costs the pipeline a round trip, so a backlog of small transactions has to fill
/// it; and a change on its own must not wait for company.
#[tokio::test]
async fn a_backlog_arrives_in_large_batches() -> rustcdc::Result<()> {
    let fast = [
        "--sync-binlog=0",
        "--innodb-flush-log-at-trx-commit=0",
        GTID[0],
        GTID[1],
    ];
    let Some(server) = Server::start(Engine::Mysql, &fast).await? else {
        return Ok(());
    };
    server
        .run(&[
            "CREATE TABLE cdc.t (id INT PRIMARY KEY)",
            "CREATE PROCEDURE fill() BEGIN DECLARE i INT DEFAULT 1; \
             WHILE i <= 5000 DO INSERT INTO t VALUES (i); SET i = i + 1; END WHILE; END",
        ])
        .await?;
    let mut stream = server.mysql().await?.start_stream(None).await?;
    server.run(&["CALL fill()"]).await?;

    let started = Instant::now();
    let mut sizes = Vec::new();
    let mut filled = 0;
    while sizes.iter().sum::<usize>() < 5000 {
        let poll = Instant::now();
        let rows = stream.next_events(1_000).await?.len();
        // A batch collects for 10 ms at most, which a slow machine spends on fewer rows.
        filled += usize::from(rows > 300 || poll.elapsed() >= Duration::from_millis(10));
        sizes.push(rows);
    }
    eprintln!("rows per poll: {sizes:?} in {:?}", started.elapsed());
    assert!(
        filled * 2 >= sizes.len(),
        "{filled} batches were filled, rows per poll: {sizes:?}"
    );

    let mut waits = Vec::new();
    for id in 5001..=5020 {
        server
            .run(&[&format!("INSERT INTO t VALUES ({id})")])
            .await?;
        let committed = Instant::now();
        assert_eq!(stream.next_events(1_000).await?.len(), 1);
        waits.push(committed.elapsed());
    }
    waits.sort_unstable();
    eprintln!("a lone change took {waits:?}");
    assert!(waits[10] < Duration::from_millis(25), "{waits:?}");
    Ok(())
}
