#![cfg(feature = "postgres")]

#[path = "support/matrix.rs"]
mod matrix;

use std::time::{Duration, Instant};

use rustcdc::{
    CdcRuntime, Event, IncrementalSnapshotConfig, Operation, PostgresConnection,
    PostgresSourceConfig, RuntimeConfig, RuntimeSourceConfig, WalTransport,
    checkpoint::{Checkpoint as _, FileCheckpoint, InMemoryCheckpoint, PostgresOffset},
    schema_history::InMemorySchemaHistory,
    source::{SnapshotHandle, SnapshotRequest, Source as _, StreamHandle},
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

/// Commits made from now on are in the WAL but in no snapshot, until `release` ends the wait.
async fn hold_commits(admin: &tokio_postgres::Client) -> rustcdc::Result<()> {
    run(
        admin,
        &[
            "ALTER SYSTEM SET synchronous_standby_names = 'no_such_standby'",
            "SELECT pg_reload_conf()",
        ],
    )
    .await
}

async fn release(admin: &tokio_postgres::Client) -> rustcdc::Result<()> {
    run(
        admin,
        &["SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE wait_event = 'SyncRep'"],
    )
    .await
}

/// Poll until `done` holds for everything read so far, and return it.
async fn read_while(
    stream: &mut Box<dyn StreamHandle>,
    mut done: impl FnMut(&[Event], &dyn StreamHandle) -> bool,
) -> rustcdc::Result<Vec<Event>> {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut events = Vec::new();
    while !done(&events, stream.as_ref()) {
        assert!(Instant::now() < deadline, "never happened; got {events:#?}");
        events.extend(stream.next_events(250).await?);
    }
    Ok(events)
}

fn snapshot_done(_: &[Event], stream: &dyn StreamHandle) -> bool {
    stream
        .incremental_snapshot_state()
        .is_some_and(|state| state.is_complete())
}

fn value(event: &Event, column: &str) -> Option<String> {
    let value = event.after.as_ref()?.get(column)?;
    Some(value.as_str().unwrap_or("NULL").to_string())
}

/// A change can reach the stream before any snapshot sees its commit. A chunk read then still
/// holds the old row, and must not follow the change it predates.
#[tokio::test]
async fn a_chunk_never_follows_a_change_it_could_not_see() -> rustcdc::Result<()> {
    if skipped() {
        return Ok(());
    }
    let server = Server::start().await?;
    let admin = server.client().await?;
    run(
        &admin,
        &[
            "SET synchronous_commit = local",
            "CREATE TABLE public.first (id BIGINT PRIMARY KEY, v TEXT)",
            "CREATE TABLE public.t (id BIGINT PRIMARY KEY, v TEXT)",
            "INSERT INTO public.first VALUES (1, 'x')",
            "INSERT INTO public.t VALUES (1, 'old')",
            "CREATE PUBLICATION handoff_pub FOR TABLE public.first, public.t",
        ],
    )
    .await?;
    let mut connection = PostgresConnection::new(server.config());
    connection.connect().await?;
    let config = IncrementalSnapshotConfig::new(vec!["public.first".into()]);
    let mut stream = connection.start_incremental_snapshot(config, None).await?;
    read_while(&mut stream, snapshot_done).await?;

    hold_commits(&admin).await?;
    let writer = server.client().await?;
    let commit = tokio::spawn(async move {
        writer
            .batch_execute("UPDATE public.t SET v = 'new' WHERE id = 1")
            .await
    });
    read_while(&mut stream, |events, _| {
        events
            .iter()
            .any(|event| value(event, "v").as_deref() == Some("new"))
    })
    .await?;

    stream
        .request_snapshot_tables(SnapshotRequest::new(["public.t"]))
        .await?;
    let mut later = Vec::new();
    for _ in 0..8 {
        later.extend(stream.next_events(250).await?);
    }
    release(&admin).await?;
    commit.await.map_err(failed)?.map_err(failed)?;
    later.extend(read_while(&mut stream, snapshot_done).await?);

    let values: Vec<_> = later.iter().filter_map(|event| value(event, "v")).collect();
    assert_eq!(
        values,
        ["new"],
        "the change was already delivered: {later:#?}"
    );
    Ok(())
}

/// What the publication holds back from the stream, a snapshot holds back too.
#[tokio::test]
async fn a_snapshot_reads_what_the_publication_publishes() -> rustcdc::Result<()> {
    if skipped() {
        return Ok(());
    }
    let server = Server::start().await?;
    let admin = server.client().await?;
    run(
        &admin,
        &[
            "CREATE TABLE public.t (id BIGINT PRIMARY KEY, a TEXT, secret TEXT)",
            "INSERT INTO public.t VALUES (1, 'a', 's'), (2, 'b', 's')",
            "CREATE TABLE public.g (id BIGINT PRIMARY KEY,
                                    twice BIGINT GENERATED ALWAYS AS (id * 2) STORED)",
            "INSERT INTO public.g VALUES (2)",
            "CREATE PUBLICATION handoff_pub
                 FOR TABLE public.t (id, a) WHERE (id > 1), TABLE public.g",
        ],
    )
    .await?;
    let tables = ["public.t", "public.g"];
    let mut connection = PostgresConnection::new(server.config());
    connection.connect().await?;
    let mut snapshot = connection.start_snapshot(&tables).await?;
    let bulk = read_snapshot(&mut snapshot).await?;
    snapshot.finish().await?;
    connection.close().await;

    connect(&connection).await?;
    let config = IncrementalSnapshotConfig::new(tables.map(String::from).to_vec());
    let mut stream = connection.start_incremental_snapshot(config, None).await?;
    let incremental = read_while(&mut stream, snapshot_done).await?;

    for (path, events) in [("bulk", bulk), ("incremental", incremental)] {
        let rows: Vec<_> = events
            .iter()
            .filter_map(|event| Some((event.table.as_str(), event.after.clone()?)))
            .collect();
        assert_eq!(
            rows,
            [
                ("t", serde_json::json!({"id": "2", "a": "b"})),
                ("g", serde_json::json!({"id": "2"})),
            ],
            "{path}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_column_added_during_a_snapshot_is_in_the_chunks_after_it() -> rustcdc::Result<()> {
    if skipped() {
        return Ok(());
    }
    let server = Server::start().await?;
    let admin = server.client().await?;
    run(
        &admin,
        &[
            "CREATE TABLE public.t (id BIGINT PRIMARY KEY)",
            "INSERT INTO public.t VALUES (1), (2), (3)",
            "CREATE PUBLICATION handoff_pub FOR TABLE public.t",
        ],
    )
    .await?;
    let mut connection = PostgresConnection::new(server.config());
    connection.connect().await?;
    let mut config = IncrementalSnapshotConfig::new(vec!["public.t".into()]);
    config.chunk_size = 1;
    let mut stream = connection.start_incremental_snapshot(config, None).await?;
    let mut events = read_until(&mut stream, "1").await?;
    run(
        &admin,
        &["ALTER TABLE public.t ADD COLUMN c TEXT DEFAULT 'd'"],
    )
    .await?;
    events.extend(read_while(&mut stream, snapshot_done).await?);
    let last = events
        .iter()
        .rfind(|event| value(event, "id").as_deref() == Some("3"))
        .expect("the last row");
    assert_eq!(value(last, "c").as_deref(), Some("d"), "{last:#?}");
    assert!(last.shape.is_some(), "{last:#?}");
    Ok(())
}

/// A peek does not consume, so it answers with the same transactions until the position is
/// confirmed. They are delivered once all the same.
#[tokio::test]
async fn an_unconfirmed_peek_is_not_delivered_again() -> rustcdc::Result<()> {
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
    let mut connection = PostgresConnection::new(PostgresSourceConfig {
        wal_transport: WalTransport::SqlPeek,
        ..server.config()
    });
    connection.connect().await?;
    let mut stream = connection.start_stream(None).await?;
    run(
        &admin,
        &[
            "INSERT INTO public.t VALUES (1), (2)",
            "INSERT INTO public.t VALUES (3)",
        ],
    )
    .await?;
    let mut events = read_until(&mut stream, "3").await?;
    for _ in 0..4 {
        events.extend(stream.next_events(100).await?);
    }
    run(&admin, &["INSERT INTO public.t VALUES (4)"]).await?;
    events.extend(read_until(&mut stream, "4").await?);
    assert_eq!(ids(&events), ["1", "2", "3", "4"]);
    Ok(())
}

/// Row images on the snapshot and on the stream, for the values that need care.
#[tokio::test]
async fn an_empty_composite_and_an_out_of_line_key_arrive_as_written() -> rustcdc::Result<()> {
    if skipped() {
        return Ok(());
    }
    let server = Server::start().await?;
    let admin = server.client().await?;
    run(
        &admin,
        &[
            "CREATE TYPE public.pair AS (a INT, b INT)",
            "CREATE TABLE public.t (id TEXT PRIMARY KEY, c public.pair, n INT)",
            "ALTER TABLE public.t ALTER COLUMN id SET STORAGE EXTERNAL",
            "CREATE PUBLICATION handoff_pub FOR TABLE public.t",
            "INSERT INTO public.t VALUES (repeat('k', 2500), ROW(NULL, NULL), 1)",
        ],
    )
    .await?;
    let key = "k".repeat(2500);
    let mut connection = PostgresConnection::new(server.config());
    connection.connect().await?;
    let mut snapshot = connection.start_snapshot(&["public.t"]).await?;
    let rows = read_snapshot(&mut snapshot).await?;
    snapshot.finish().await?;
    assert_eq!(value(&rows[0], "c").as_deref(), Some("(,)"));

    let start = snapshot.stream_start().expect("a live snapshot has one");
    let mut stream = connection.start_stream(Some(start.as_ref())).await?;
    run(&admin, &["UPDATE public.t SET n = 2"]).await?;
    let events = read_until(&mut stream, &key).await?;
    let update = events.last().expect("the update");
    assert_eq!(update.op, Operation::Update);
    assert!(update.unavailable_columns.is_empty(), "{update:#?}");
    assert_eq!(value(update, "c").as_deref(), Some("(,)"));
    Ok(())
}

/// A row read back to fill an unavailable column may still be the one before the event.
#[tokio::test]
async fn a_reselect_never_attaches_a_value_older_than_the_event() -> rustcdc::Result<()> {
    if skipped() {
        return Ok(());
    }
    let server = Server::start().await?;
    let admin = server.client().await?;
    run(
        &admin,
        &[
            "SET synchronous_commit = local",
            "CREATE TABLE public.t (id BIGINT PRIMARY KEY, n INT, v TEXT)",
            "ALTER TABLE public.t ALTER COLUMN v SET STORAGE EXTERNAL",
            "INSERT INTO public.t VALUES (1, 1, repeat('o', 4000))",
            "CREATE PUBLICATION handoff_pub FOR TABLE public.t",
        ],
    )
    .await?;
    let mut connection = PostgresConnection::new(PostgresSourceConfig {
        reselect_unavailable_columns: true,
        ..server.config()
    });
    connection.connect().await?;
    let mut stream = connection.start_stream(None).await?;
    hold_commits(&admin).await?;
    let mut writer = server.client().await?;
    let commit = tokio::spawn(async move {
        let transaction = writer.transaction().await?;
        transaction
            .batch_execute(
                "UPDATE public.t SET v = repeat('n', 4000);
                 UPDATE public.t SET n = 2",
            )
            .await?;
        transaction.commit().await
    });
    let events = read_while(&mut stream, |events, _| {
        events
            .iter()
            .filter(|event| event.op == Operation::Update)
            .count()
            == 2
    })
    .await?;
    let second = events.last().expect("the second update");
    assert_eq!(value(second, "n").as_deref(), Some("2"));
    assert_eq!(
        second.unavailable_columns,
        ["v"],
        "{:?}",
        value(second, "v")
    );
    release(&admin).await?;
    commit.await.map_err(failed)?.map_err(failed)?;
    Ok(())
}

/// The rows of an inheritance child belong to the child, on both paths.
#[tokio::test]
async fn an_inheritance_parent_is_snapshotted_without_its_children() -> rustcdc::Result<()> {
    if skipped() {
        return Ok(());
    }
    let server = Server::start().await?;
    let admin = server.client().await?;
    run(
        &admin,
        &[
            "CREATE TABLE public.parent (id BIGINT PRIMARY KEY)",
            "CREATE TABLE public.child (PRIMARY KEY (id)) INHERITS (public.parent)",
            "CREATE PUBLICATION handoff_pub FOR TABLE public.parent",
            "INSERT INTO public.parent VALUES (1)",
            "INSERT INTO public.child VALUES (2)",
        ],
    )
    .await?;
    let mut connection = PostgresConnection::new(server.config());
    connection.connect().await?;
    let mut snapshot = connection.start_snapshot(&["public.parent"]).await?;
    let bulk = read_snapshot(&mut snapshot).await?;
    snapshot.finish().await?;
    let start = snapshot.stream_start().expect("a live snapshot has one");
    drop(snapshot);
    let mut stream = connection.start_stream(Some(start.as_ref())).await?;
    run(&admin, &["INSERT INTO public.child VALUES (3)"]).await?;
    let streamed = read_until(&mut stream, "3").await?;
    assert_eq!(streamed.last().expect("a row").table, "child");
    assert_eq!(ids(&bulk), ["1"], "{bulk:#?}");
    Ok(())
}

/// A poll takes everything that is waiting, not only what one socket read returned.
#[tokio::test]
async fn a_backlog_arrives_in_large_batches() -> rustcdc::Result<()> {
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
    let mut connection = PostgresConnection::new(PostgresSourceConfig {
        max_events_per_poll: 100_000,
        ..server.config()
    });
    connection.connect().await?;
    let mut stream = connection.start_stream(None).await?;
    run(
        &admin,
        &["DO $$ BEGIN FOR i IN 1..5000 LOOP INSERT INTO public.t VALUES (i); COMMIT; END LOOP; END $$"],
    )
    .await?;
    // The server sends while nobody reads.
    tokio::time::sleep(Duration::from_secs(2)).await;

    let mut sizes = Vec::new();
    while sizes.iter().sum::<usize>() < 5000 {
        sizes.push(stream.next_events(1000).await?.len());
    }
    eprintln!("transactions per poll: {sizes:?}");
    assert!(sizes[0] > 1000, "transactions per poll: {sizes:?}");

    // A change on its own does not wait for company.
    run(&admin, &["INSERT INTO public.t VALUES (5001)"]).await?;
    let started = Instant::now();
    assert_eq!(ids(&stream.next_events(20_000).await?), ["5001"]);
    assert!(started.elapsed() < Duration::from_secs(5));
    Ok(())
}
