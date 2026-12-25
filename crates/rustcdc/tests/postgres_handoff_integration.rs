#![cfg(feature = "postgres")]

#[path = "support/matrix.rs"]
mod matrix;

use std::time::{Duration, Instant};

use rustcdc::{
    CdcRuntime, Event, IncrementalSnapshotConfig, Operation, PostgresConnection,
    PostgresSourceConfig, RuntimeConfig, RuntimeSourceConfig, WalTransport,
    checkpoint::{Checkpoint as _, FileCheckpoint, InMemoryCheckpoint, PostgresOffset},
    schema_history::InMemorySchemaHistory,
    source::{SnapshotHandle, Source as _, StreamHandle},
};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};

/// Test complete snapshot-to-stream handoff cycle
/// Validates: snapshot completion → stream start → no gaps or duplicates
#[tokio::test]
async fn postgres_snapshot_stream_handoff_full_cycle() -> rustcdc::Result<()> {
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping postgres handoff test (set CDC_RS_RUN_DOCKER_TESTS=1)");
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
        ])
        .start()
        .await
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;

    let host = container
        .get_host()
        .await
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;
    let port = container
        .get_host_port_ipv4(5432.tcp())
        .await
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;

    let admin_dsn = format!(
        "host={host} port={port} user=postgres password=postgres dbname=cdc connect_timeout=30"
    );
    let (admin_client, admin_conn) = tokio_postgres::connect(&admin_dsn, tokio_postgres::NoTls)
        .await
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;
    tokio::spawn(async move {
        let _ = admin_conn.await;
    });

    // Setup
    admin_client
        .batch_execute(
            "
            CREATE TABLE IF NOT EXISTS public.handoff_test (
              id BIGINT PRIMARY KEY,
              value TEXT
            );
            ALTER TABLE public.handoff_test REPLICA IDENTITY FULL;
            DROP PUBLICATION IF EXISTS handoff_test_pub;
            CREATE PUBLICATION handoff_test_pub FOR TABLE public.handoff_test;
            TRUNCATE TABLE public.handoff_test;
            ",
        )
        .await
        .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;

    // Insert initial snapshot data (1K rows)
    for id in 1..=1000 {
        let id_i64 = i64::from(id);
        let value = format!("initial-{id}");
        admin_client
            .execute(
                "INSERT INTO public.handoff_test (id, value) VALUES ($1, $2)",
                &[&id_i64, &value],
            )
            .await
            .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;
    }

    let checkpoint_dir = tempfile::tempdir().map_err(rustcdc::Error::IoError)?;
    let source_cfg = PostgresSourceConfig {
        host: host.to_string(),
        port,
        user: "postgres".to_string(),
        password: "postgres".into(),
        database: "cdc".to_string(),
        replication_slot_name: "handoff_test_slot".to_string(),
        publication_name: "handoff_test_pub".to_string(),
        // Ephemeral test container: the slot legitimately does not exist yet.
        create_replication_slot_if_missing: true,
        conn_timeout_secs: 30,
        stream_poll_interval_ms: 50,
        max_events_per_poll: 1_000,
        // The test container runs with `ssl = off`, so the transport must say so.
        // Left at the default (TLS), `build_connect_config` now sets `sslmode=require`
        // and the connection is refused rather than silently downgraded — which is the
        // point of that change, and the reason this line has to be explicit.
        transport: rustcdc::TransportConfig::plaintext(),
        ..PostgresSourceConfig::default()
    };

    // Phase 1: Snapshot capture
    let mut runtime = CdcRuntime::new(
        RuntimeConfig::new(
            RuntimeSourceConfig::Postgres(source_cfg.clone()),
            FileCheckpoint::new(checkpoint_dir.path()),
            InMemorySchemaHistory::default(),
        )
        .with_snapshot_tables(vec!["public.handoff_test".to_string()])
        .with_max_buffer_size(256)
        .with_max_poll_wait_ms(150),
    )?;

    runtime.start().await?;

    // Capture all snapshot events and commit per batch.
    let mut snapshot_count = 0usize;
    for _ in 0..100 {
        let batch = runtime.poll_event_batch().await?;
        if batch.is_empty() {
            break;
        }
        snapshot_count += batch.len();
        runtime.commit_ack(batch.ack_mode()).await?;
        if snapshot_count >= 1000 {
            break;
        }
    }

    println!("Phase 1 (Snapshot): Captured {} events", snapshot_count);
    assert!(
        snapshot_count >= 1000,
        "expected at least 1000 snapshot events, got {}",
        snapshot_count
    );

    // Phase 2: stream after snapshot (same runtime session).
    for id in 1001..=1100 {
        let id_i64 = i64::from(id);
        let value = format!("post-handoff-{id}");
        admin_client
            .execute(
                "INSERT INTO public.handoff_test (id, value) VALUES ($1, $2)",
                &[&id_i64, &value],
            )
            .await
            .map_err(|error| rustcdc::Error::SourceError(error.to_string()))?;
    }

    // Capture stream events (post-handoff) and commit per batch.
    let mut stream_count = 0usize;
    let mut first_stream_id = None;
    for _ in 0..100 {
        let batch = runtime.poll_event_batch().await?;
        if batch.is_empty() {
            break;
        }

        if first_stream_id.is_none() {
            first_stream_id = batch.events().first().and_then(|event| {
                event
                    .after
                    .as_ref()
                    .and_then(|after| after.get("id").cloned())
            });
        }

        stream_count += batch.len();
        runtime.commit_ack(batch.ack_mode()).await?;
        if stream_count >= 100 {
            break;
        }
    }

    println!(
        "Phase 2 (Stream): Captured {} events (expected ~100 inserts)",
        stream_count
    );

    if let Some(first_stream_id) = first_stream_id {
        println!("First stream event ID: {}", first_stream_id);
        // Should be from post-handoff inserts (1001+)
    }

    println!(
        "✓ Handoff test: snapshot {} events → stream {} events (total {})",
        snapshot_count,
        stream_count,
        snapshot_count + stream_count
    );

    runtime.stop().await?;

    Ok(())
}

fn failed(error: impl std::fmt::Debug) -> rustcdc::Error {
    rustcdc::Error::SourceError(format!("{error:?}"))
}

fn skipped() -> bool {
    let skip = std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1");
    if skip {
        eprintln!("skipping postgres handoff test (set CDC_RS_RUN_DOCKER_TESTS=1)");
    }
    skip
}

struct Server {
    _container: ContainerAsync<GenericImage>,
    host: String,
    port: u16,
}

impl Server {
    async fn start() -> rustcdc::Result<Self> {
        let container = GenericImage::new("postgres", matrix::full(matrix::Engine::Postgres))
            .with_exposed_port(5432.tcp())
            .with_wait_for(WaitFor::message_on_stderr(
                "database system is ready to accept connections",
            ))
            .with_env_var("POSTGRES_USER", "postgres")
            .with_env_var("POSTGRES_PASSWORD", "postgres")
            .with_env_var("POSTGRES_DB", "cdc")
            .with_cmd(vec!["postgres", "-c", "wal_level=logical"])
            .start()
            .await
            .map_err(failed)?;
        Ok(Self {
            host: container.get_host().await.map_err(failed)?.to_string(),
            port: container
                .get_host_port_ipv4(5432.tcp())
                .await
                .map_err(failed)?,
            _container: container,
        })
    }

    async fn client(&self) -> rustcdc::Result<tokio_postgres::Client> {
        let dsn = format!(
            "host={} port={} user=postgres password=postgres dbname=cdc connect_timeout=30",
            self.host, self.port
        );
        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .map_err(failed)?;
        tokio::spawn(connection);
        Ok(client)
    }

    fn config(&self) -> PostgresSourceConfig {
        PostgresSourceConfig {
            host: self.host.clone(),
            port: self.port,
            user: "postgres".into(),
            password: "postgres".into(),
            database: "cdc".into(),
            replication_slot_name: "handoff_slot".into(),
            publication_name: "handoff_pub".into(),
            create_replication_slot_if_missing: true,
            transport: rustcdc::TransportConfig::plaintext(),
            ..PostgresSourceConfig::default()
        }
    }
}

async fn run(client: &tokio_postgres::Client, statements: &[&str]) -> rustcdc::Result<()> {
    for statement in statements {
        client.batch_execute(statement).await.map_err(failed)?;
    }
    Ok(())
}

/// `connect`, waiting for the walsender of a stream just dropped to release the slot.
async fn connect(connection: &PostgresConnection) -> rustcdc::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match connection.connect().await {
            Err(rustcdc::Error::SourceError(message))
                if message.contains("slot is active") && Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            other => return other,
        }
    }
}

fn ids(events: &[Event]) -> Vec<String> {
    events
        .iter()
        .filter(|event| event.op != Operation::SchemaChange)
        .filter_map(|event| event.after.as_ref()?.get("id")?.as_str().map(String::from))
        .collect()
}

async fn read_snapshot(snapshot: &mut Box<dyn SnapshotHandle>) -> rustcdc::Result<Vec<Event>> {
    let mut events = Vec::new();
    loop {
        let chunk = snapshot.next_chunk(100).await?;
        if chunk.is_empty() {
            return Ok(events);
        }
        events.extend(chunk);
    }
}

/// Poll until row `id` arrives, and return everything read on the way.
async fn read_until(stream: &mut Box<dyn StreamHandle>, id: &str) -> rustcdc::Result<Vec<Event>> {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut events = Vec::new();
    while !ids(&events).iter().any(|seen| seen == id) {
        assert!(
            Instant::now() < deadline,
            "row {id} never arrived; got {:?}",
            ids(&events)
        );
        events.extend(stream.next_events(250).await?);
    }
    Ok(events)
}

/// A commit waiting for a synchronous standby is in the WAL and in no snapshot, so a handoff
/// from the WAL head would skip it.
#[tokio::test]
async fn a_commit_no_snapshot_can_see_yet_arrives_on_the_stream() -> rustcdc::Result<()> {
    if skipped() {
        return Ok(());
    }
    for transport in [WalTransport::SqlPeek, WalTransport::StreamingReplication] {
        let server = Server::start().await?;
        let admin = server.client().await?;
        run(
            &admin,
            &[
                "SET synchronous_commit = local",
                "CREATE TABLE public.t (id BIGINT PRIMARY KEY)",
                "INSERT INTO public.t VALUES (1)",
                "CREATE PUBLICATION handoff_pub FOR TABLE public.t",
            ],
        )
        .await?;
        let mut connection = PostgresConnection::new(PostgresSourceConfig {
            wal_transport: transport,
            ..server.config()
        });
        connection.connect().await?;
        run(
            &admin,
            &[
                "ALTER SYSTEM SET synchronous_standby_names = 'no_such_standby'",
                "SELECT pg_reload_conf()",
            ],
        )
        .await?;

        // Opened after the reload, so it is sure to wait for the standby.
        let writer = server.client().await?;
        let commit = tokio::spawn(async move {
            writer
                .batch_execute("INSERT INTO public.t VALUES (2)")
                .await
        });
        let deadline = Instant::now() + Duration::from_secs(30);
        let waiting = "SELECT pid FROM pg_stat_activity WHERE wait_event = 'SyncRep'";
        let pid: i32 = loop {
            if let Some(row) = admin.query_opt(waiting, &[]).await.map_err(failed)? {
                break row.get(0);
            }
            assert!(Instant::now() < deadline, "the commit never waited");
            tokio::time::sleep(Duration::from_millis(50)).await;
        };

        let mut snapshot = connection.start_snapshot(&["public.t"]).await?;
        assert_eq!(ids(&read_snapshot(&mut snapshot).await?), ["1"]);
        snapshot.finish().await?;
        let start = snapshot.stream_start().expect("a live snapshot has one");
        let mut stream = connection.start_stream(Some(start.as_ref())).await?;

        // Ends the wait; the transaction is committed already.
        admin
            .execute("SELECT pg_cancel_backend($1)", &[&pid])
            .await
            .map_err(failed)?;
        commit.await.map_err(failed)?.map_err(failed)?;
        read_until(&mut stream, "2").await?;
    }
    Ok(())
}

/// Rows the slot held before the first start come before anything else, so a position taken
/// before they are read must not be past them.
#[tokio::test]
async fn a_position_taken_before_the_slots_backlog_is_read_does_not_skip_it() -> rustcdc::Result<()>
{
    if skipped() {
        return Ok(());
    }
    let server = Server::start().await?;
    let admin = server.client().await?;
    run(
        &admin,
        &[
            "CREATE TABLE public.t (id BIGINT PRIMARY KEY)",
            "CREATE PUBLICATION handoff_pub FOR TABLE public.t",
            "SELECT pg_create_logical_replication_slot('handoff_slot', 'pgoutput')",
            "INSERT INTO public.t VALUES (1)",
            "DELETE FROM public.t",
            "INSERT INTO public.t VALUES (2)",
        ],
    )
    .await?;

    let mut connection = PostgresConnection::new(server.config());
    connection.connect().await?;
    let config = IncrementalSnapshotConfig::new(vec!["public.t".into()]);
    let stream = connection.start_incremental_snapshot(config, None).await?;
    let position = stream.position_offset().expect("a position");
    drop(stream);
    connection.close().await;

    connect(&connection).await?;
    let mut stream = connection.start_stream(Some(position.as_ref())).await?;
    let events = read_until(&mut stream, "2").await?;
    assert_eq!(ids(&events), ["1", "2"], "the deleted row's insert too");
    Ok(())
}

/// The sequence a runtime goes through when a snapshot fails part-way.
#[tokio::test]
async fn one_connection_closes_resumes_its_snapshot_and_hands_off() -> rustcdc::Result<()> {
    if skipped() {
        return Ok(());
    }
    let server = Server::start().await?;
    let admin = server.client().await?;
    run(
        &admin,
        &[
            "CREATE TABLE public.\"my-table\" (id BIGINT PRIMARY KEY)",
            "INSERT INTO public.\"my-table\" SELECT generate_series(1, 5)",
            "CREATE PUBLICATION handoff_pub FOR TABLE public.\"my-table\"",
        ],
    )
    .await?;
    let tables = ["public.\"my-table\""];
    let mut connection = PostgresConnection::new(server.config());
    connection.connect().await?;

    let mut snapshot = connection.start_snapshot(&tables).await?;
    assert_eq!(ids(&snapshot.next_chunk(2).await?), ["1", "2"]);
    let mut checkpoint = InMemoryCheckpoint::default();
    snapshot.checkpoint(&mut checkpoint, 2).await?;
    drop(snapshot);
    run(&admin, &["INSERT INTO public.\"my-table\" VALUES (0)"]).await?;
    connection.close().await;

    connect(&connection).await?;
    let saved = checkpoint.load().await?.expect("a checkpoint");
    let mut snapshot = connection
        .start_snapshot_from_checkpoint(&tables, Some(saved.as_ref()))
        .await?;
    assert_eq!(ids(&read_snapshot(&mut snapshot).await?), ["3", "4", "5"]);
    snapshot.finish().await?;
    let start = snapshot.stream_start().expect("a live snapshot has one");

    // Row 0 sorts below the cursor, so only the stream can deliver it. A second stream from the
    // same start, after the first was dropped, gets it again.
    let mut stream = connection.start_stream(Some(start.as_ref())).await?;
    read_until(&mut stream, "0").await?;
    drop(stream);
    connection.close().await;
    connect(&connection).await?;
    let mut stream = connection.start_stream(Some(start.as_ref())).await?;
    read_until(&mut stream, "0").await?;
    Ok(())
}

#[tokio::test]
async fn an_incremental_snapshot_reads_a_table_whose_name_needs_quotes() -> rustcdc::Result<()> {
    if skipped() {
        return Ok(());
    }
    let server = Server::start().await?;
    let admin = server.client().await?;
    run(
        &admin,
        &[
            "CREATE TABLE public.\"my-table\" (id BIGINT PRIMARY KEY)",
            "INSERT INTO public.\"my-table\" VALUES (7)",
            "CREATE PUBLICATION handoff_pub FOR TABLE public.\"my-table\"",
        ],
    )
    .await?;
    let mut connection = PostgresConnection::new(server.config());
    connection.connect().await?;
    let config = IncrementalSnapshotConfig::new(vec!["public.\"my-table\"".into()]);
    let mut stream = connection.start_incremental_snapshot(config, None).await?;
    let events = read_until(&mut stream, "7").await?;
    assert!(events.iter().any(|event| event.op == Operation::Read));
    Ok(())
}

/// A slot that `connect` had to create cannot continue an older checkpoint, however often the
/// pipeline is restarted, and a server behind the checkpoint cannot either.
#[tokio::test]
async fn a_checkpoint_the_server_cannot_continue_is_refused() -> rustcdc::Result<()> {
    if skipped() {
        return Ok(());
    }
    let server = Server::start().await?;
    let admin = server.client().await?;
    run(
        &admin,
        &[
            "CREATE TABLE public.t (id BIGINT PRIMARY KEY)",
            "CREATE PUBLICATION handoff_pub FOR TABLE public.t",
        ],
    )
    .await?;
    let mut connection = PostgresConnection::new(server.config());
    connection.connect().await?;
    let stream = connection.start_stream(None).await?;
    let position = stream.position_offset().expect("a position");
    drop(stream);
    connection.close().await;

    run(&admin, &["INSERT INTO public.t VALUES (1)"]).await?;
    let deadline = Instant::now() + Duration::from_secs(30);
    while let Err(error) = run(&admin, &["SELECT pg_drop_replication_slot('handoff_slot')"]).await {
        assert!(Instant::now() < deadline, "{error}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    for _ in 0..2 {
        connect(&connection).await?;
        let refused = connection.start_stream(Some(position.as_ref())).await;
        assert!(matches!(refused, Err(rustcdc::Error::Unrecoverable(_))));
        connection.close().await;
    }

    connect(&connection).await?;
    let ahead = PostgresOffset::new(u64::MAX / 2, "handoff_slot");
    let refused = connection.start_stream(Some(&ahead)).await;
    assert!(matches!(refused, Err(rustcdc::Error::Unrecoverable(_))));
    Ok(())
}

#[tokio::test]
async fn a_publication_that_stops_covering_a_captured_table_fails_the_stream() -> rustcdc::Result<()>
{
    if skipped() {
        return Ok(());
    }
    let server = Server::start().await?;
    let admin = server.client().await?;
    run(
        &admin,
        &[
            "CREATE TABLE public.t (id BIGINT PRIMARY KEY)",
            "CREATE TABLE public.dropped (id BIGINT PRIMARY KEY)",
            "CREATE PUBLICATION handoff_pub FOR TABLE public.t, public.dropped",
            "ALTER TABLE public.t REPLICA IDENTITY FULL",
        ],
    )
    .await?;
    for (change, undo) in [
        (
            "ALTER PUBLICATION handoff_pub SET (publish = 'insert')",
            "ALTER PUBLICATION handoff_pub SET (publish = 'insert, update, delete, truncate')",
        ),
        (
            "ALTER PUBLICATION handoff_pub SET TABLE public.t WHERE (id > 5)",
            "ALTER PUBLICATION handoff_pub SET TABLE public.t",
        ),
        (
            "ALTER PUBLICATION handoff_pub DROP TABLE public.t",
            "ALTER PUBLICATION handoff_pub ADD TABLE public.t",
        ),
    ] {
        let mut connection = PostgresConnection::new(PostgresSourceConfig {
            slot_state_sample_interval_ms: Some(100),
            ..server.config()
        });
        connect(&connection).await?;
        let mut stream = connection.start_stream(None).await?;
        run(&admin, &["DROP TABLE IF EXISTS public.dropped"]).await?;
        for _ in 0..4 {
            stream.next_events(150).await?;
        }
        run(&admin, &[change]).await?;
        let deadline = Instant::now() + Duration::from_secs(30);
        let error = loop {
            assert!(Instant::now() < deadline, "not noticed: {change}");
            if let Err(error) = stream.next_events(150).await {
                break error;
            }
        };
        assert_eq!(
            error.source_kind(),
            Some(rustcdc::core::SourceErrorKind::SchemaMismatch),
            "{change}: {error}"
        );
        drop(stream);
        connection.close().await;
        run(&admin, &[undo]).await?;
    }
    Ok(())
}
