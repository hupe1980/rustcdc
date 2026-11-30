#![cfg(feature = "postgres")]

#[path = "support/matrix.rs"]
mod matrix;

use std::{
    path::{Path, PathBuf},
    process::{Child, Command},
    time::Duration,
};

use rustcdc::{
    CdcRuntime, PostgresSourceConfig, RuntimeConfig, RuntimeSourceConfig,
    checkpoint::{Checkpoint, FileCheckpoint, PostgresOffset},
    core::Operation,
    schema_history::InMemorySchemaHistory,
};
#[cfg(feature = "encryption")]
use rustcdc::{
    core::SecretString,
    transform::{MaskHashConfig, MaskHashTransform, MaskRule},
};
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};

mod process_crash_marker;
mod process_crash_worker;
use process_crash_marker::{read_worker_batch_len, read_worker_marker, wait_for_marker};
use process_crash_worker::resolve_crash_worker_bin;

#[tokio::test]
async fn runtime_postgres_process_kill_replays_uncommitted_batch() -> rustcdc::Result<()> {
    run_postgres_process_kill_replay_scenario(false, false).await
}

/// Acknowledged under a checkpoint interval, then killed before the interval ran out: the
/// position was never written or confirmed, so the restart replays the batch and loses none.
#[tokio::test]
async fn runtime_postgres_process_kill_replays_a_batch_acknowledged_within_the_interval()
-> rustcdc::Result<()> {
    run_postgres_process_kill_replay_scenario(false, true).await
}

#[tokio::test]
async fn runtime_postgres_process_kill_resumes_snapshot_after_committed_batch()
-> rustcdc::Result<()> {
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!(
            "skipping postgres snapshot crash-resume integration test (set CDC_RS_RUN_DOCKER_TESTS=1)"
        );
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
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    let host = container
        .get_host()
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;
    let host_text = host.to_string();
    let port = container
        .get_host_port_ipv4(5432.tcp())
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    let admin_dsn = format!(
        "host={host} port={port} user=postgres password=postgres dbname=cdc connect_timeout=30"
    );
    let (admin_client, admin_conn) = tokio_postgres::connect(&admin_dsn, tokio_postgres::NoTls)
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;
    tokio::spawn(async move {
        let _ = admin_conn.await;
    });

    admin_client
        .batch_execute(
            "
            CREATE TABLE IF NOT EXISTS public.runtime_crash_snapshot_users (
              id BIGINT PRIMARY KEY,
              payload TEXT NOT NULL
            );
            ALTER TABLE public.runtime_crash_snapshot_users REPLICA IDENTITY FULL;
            DROP PUBLICATION IF EXISTS rustcdc_runtime_crash_snapshot_pub;
            CREATE PUBLICATION rustcdc_runtime_crash_snapshot_pub FOR TABLE public.runtime_crash_snapshot_users;
            TRUNCATE TABLE public.runtime_crash_snapshot_users;
            ",
        )
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    let _lsn_text: String = admin_client
        .query_one(
            "SELECT lsn::text FROM pg_create_logical_replication_slot($1, 'pgoutput')",
            &[&"rustcdc_runtime_crash_snapshot_slot"],
        )
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?
        .get(0);

    let total_rows = 600_i64;
    for id in 1_i64..=total_rows {
        admin_client
            .execute(
                "INSERT INTO public.runtime_crash_snapshot_users (id, payload) VALUES ($1, $2)",
                &[&id, &format!("payload-{id}")],
            )
            .await
            .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;
    }

    let checkpoint_dir = tempfile::tempdir().map_err(rustcdc::Error::IoError)?;
    let marker_file = checkpoint_dir.path().join("worker-polled.marker");

    let mut worker = spawn_crash_worker(
        &host_text,
        port,
        checkpoint_dir.path(),
        &marker_file,
        "rustcdc_runtime_crash_snapshot_slot",
        "rustcdc_runtime_crash_snapshot_pub",
        Some("public.runtime_crash_snapshot_users"),
        true,
        false,
        None,
    )?;

    wait_for_marker(&marker_file, Duration::from_secs(90))?;
    let marker = read_worker_marker(&marker_file)?;
    assert!(marker.acked, "worker should ack first snapshot batch");
    assert!(!marker.ids.is_empty(), "worker should record acked ids");

    worker.kill().map_err(rustcdc::Error::IoError)?;
    let _ = worker.wait().map_err(rustcdc::Error::IoError)?;
    wait_for_slot_released(&admin_client, "rustcdc_runtime_crash_snapshot_slot").await?;

    // Read-only: a writer instance here would hold the owner lease that the runtime's
    // own checkpoint store needs a few lines below.
    let reader_after_worker = FileCheckpoint::read_only(checkpoint_dir.path());
    let saved = reader_after_worker.load().await?.ok_or_else(|| {
        rustcdc::Error::StateError("checkpoint should exist after worker ack".into())
    })?;
    assert_eq!(saved.source_type(), "postgres_snapshot");
    assert_eq!(
        reader_after_worker.get_committed_count().await?,
        marker.events as u64
    );

    admin_client
        .query_one(
            "SELECT end_lsn::text FROM pg_replication_slot_advance($1, pg_current_wal_lsn())",
            &[&"rustcdc_runtime_crash_snapshot_slot"],
        )
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    let source_cfg = PostgresSourceConfig {
        host: host.to_string(),
        port,
        user: "postgres".to_string(),
        password: "postgres".into(),
        database: "cdc".to_string(),
        replication_slot_name: "rustcdc_runtime_crash_snapshot_slot".to_string(),
        publication_name: "rustcdc_runtime_crash_snapshot_pub".to_string(),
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

    let mut runtime = CdcRuntime::new(
        RuntimeConfig::new(
            RuntimeSourceConfig::Postgres(source_cfg),
            FileCheckpoint::new(checkpoint_dir.path()),
            InMemorySchemaHistory::default(),
        )
        .with_snapshot_tables(vec!["public.runtime_crash_snapshot_users".to_string()])
        .with_max_buffer_size(256)
        .with_max_poll_wait_ms(150),
    )?;

    runtime.start().await?;

    let mut resumed_snapshot_ids = std::collections::HashSet::new();
    for _ in 0..80 {
        let batch = runtime.poll_event_batch().await?;
        if batch.is_empty() {
            continue;
        }

        for event in batch.events() {
            if event.op != Operation::Read {
                continue;
            }
            let id = event
                .after
                .as_ref()
                .and_then(|after| after.get("id"))
                .and_then(|value| match value {
                    serde_json::Value::Number(n) => n.as_i64(),
                    serde_json::Value::String(s) => s.parse::<i64>().ok(),
                    _ => None,
                })
                .ok_or_else(|| rustcdc::Error::StateError("snapshot event id missing".into()))?;
            resumed_snapshot_ids.insert(id.to_string());
        }

        runtime.commit_ack(batch.ack_mode()).await?;
        if resumed_snapshot_ids.len() >= (total_rows as usize).saturating_sub(marker.ids.len()) {
            break;
        }
    }

    assert!(
        marker.ids.is_disjoint(&resumed_snapshot_ids),
        "resumed snapshot should not replay ids already commit-acked before crash"
    );
    assert!(
        resumed_snapshot_ids.len() >= (total_rows as usize).saturating_sub(marker.ids.len()),
        "expected resumed snapshot to deliver remaining rows"
    );

    Ok(())
}

#[cfg(feature = "encryption")]
#[tokio::test]
async fn runtime_postgres_process_kill_replays_uncommitted_batch_with_encryption_transform()
-> rustcdc::Result<()> {
    run_postgres_process_kill_replay_scenario(true, false).await
}

async fn run_postgres_process_kill_replay_scenario(
    _enable_encryption_transform: bool,
    acknowledged_within_interval: bool,
) -> rustcdc::Result<()> {
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!(
            "skipping postgres process crash integration test (set CDC_RS_RUN_DOCKER_TESTS=1)"
        );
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
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    let host = container
        .get_host()
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;
    let host_text = host.to_string();
    let port = container
        .get_host_port_ipv4(5432.tcp())
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    let admin_dsn = format!(
        "host={host} port={port} user=postgres password=postgres dbname=cdc connect_timeout=30"
    );
    let (admin_client, admin_conn) = tokio_postgres::connect(&admin_dsn, tokio_postgres::NoTls)
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;
    tokio::spawn(async move {
        let _ = admin_conn.await;
    });

    admin_client
        .batch_execute(
            "
            CREATE TABLE IF NOT EXISTS public.runtime_crash_users (
              id BIGINT PRIMARY KEY,
              payload TEXT NOT NULL
            );
            ALTER TABLE public.runtime_crash_users REPLICA IDENTITY FULL;
            DROP PUBLICATION IF EXISTS rustcdc_runtime_crash_pub;
            CREATE PUBLICATION rustcdc_runtime_crash_pub FOR TABLE public.runtime_crash_users;
            TRUNCATE TABLE public.runtime_crash_users;
            ",
        )
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

    // Ensure the replication slot exists before inserts so stream events are
    // guaranteed to be visible to the crash worker.
    let lsn_text: String = admin_client
        .query_one(
            "SELECT lsn::text FROM pg_create_logical_replication_slot($1, 'pgoutput')",
            &[&"rustcdc_runtime_crash_slot"],
        )
        .await
        .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?
        .get(0);
    let baseline_lsn = parse_pg_lsn(&lsn_text)?;

    let checkpoint_dir = tempfile::tempdir().map_err(rustcdc::Error::IoError)?;
    let marker_file = checkpoint_dir.path().join("worker-polled.marker");

    let mut seed_checkpoint = FileCheckpoint::new(checkpoint_dir.path());
    seed_checkpoint
        .save(
            &PostgresOffset {
                lsn: baseline_lsn,
                slot_name: "rustcdc_runtime_crash_slot".to_string(),
                incremental_snapshot: None,
                transaction: None,
            },
            0,
        )
        .await?;
    drop(seed_checkpoint);

    for id in 1_i64..=100_i64 {
        admin_client
            .execute(
                "INSERT INTO public.runtime_crash_users (id, payload) VALUES ($1, $2)",
                &[&id, &format!("payload-{id}")],
            )
            .await
            .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;
    }

    let mut worker = spawn_crash_worker(
        &host_text,
        port,
        checkpoint_dir.path(),
        &marker_file,
        "rustcdc_runtime_crash_slot",
        "rustcdc_runtime_crash_pub",
        None,
        acknowledged_within_interval,
        false,
        acknowledged_within_interval.then_some(3_600_000),
    )?;

    wait_for_marker(&marker_file, Duration::from_secs(90))?;
    let worker_batch_len = read_worker_batch_len(&marker_file)?;

    // External hard kill simulates real process termination without graceful shutdown.
    worker.kill().map_err(rustcdc::Error::IoError)?;
    let _ = worker.wait().map_err(rustcdc::Error::IoError)?;
    // The runtime below re-attaches to this same slot, and `START_REPLICATION` against a
    // slot the server still considers active fails with SQLSTATE 55006.
    wait_for_slot_released(&admin_client, "rustcdc_runtime_crash_slot").await?;

    // Read-only, for the same reason as above. Nothing is durable — under an interval,
    // not even what the worker acknowledged.
    let reader_before = FileCheckpoint::read_only(checkpoint_dir.path());
    assert_eq!(reader_before.get_committed_count().await?, 0);
    if acknowledged_within_interval {
        assert!(
            read_worker_marker(&marker_file)?.acked,
            "the worker acknowledged its batch"
        );
    }

    let source_cfg = PostgresSourceConfig {
        host: host.to_string(),
        port,
        user: "postgres".to_string(),
        password: "postgres".into(),
        database: "cdc".to_string(),
        replication_slot_name: "rustcdc_runtime_crash_slot".to_string(),
        publication_name: "rustcdc_runtime_crash_pub".to_string(),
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

    let mut runtime = CdcRuntime::new(
        RuntimeConfig::new(
            RuntimeSourceConfig::Postgres(source_cfg),
            FileCheckpoint::new(checkpoint_dir.path()),
            InMemorySchemaHistory::default(),
        )
        .with_max_buffer_size(256)
        .with_max_poll_wait_ms(150),
    )?;

    #[cfg(feature = "encryption")]
    if _enable_encryption_transform {
        use ahash::AHashMap as HashMap;

        let mut mask_rules = HashMap::new();
        mask_rules.insert(
            "payload".to_string(),
            MaskRule::Encrypt(SecretString::new("integration-key")),
        );
        runtime.add_transform(Box::new(
            MaskHashTransform::new(MaskHashConfig {
                mask_rules,
                default_rule: MaskRule::UnsaltedSha256,
            })
            .expect("valid mask configuration"),
        ));
    }

    runtime.start().await?;

    // Accumulate the replay across batches rather than asserting on one batch's length.
    //
    // At-least-once guarantees every uncommitted event comes back — not that it comes back
    // grouped the way the killed worker happened to receive it. Batches are cut on
    // `max_buffer_size`, `max_event_bytes` and free commit-barrier capacity, none of which are
    // stable between two independent polls, so requiring the first replayed batch to hold
    // exactly the worker's batch length couples this test to socket timing rather than to the
    // delivery contract. The property worth asserting is that nothing is lost.
    let mut replayed: Vec<rustcdc::Event> = Vec::new();
    let mut acknowledged = 0usize;
    for _ in 0..40 {
        let batch = runtime.poll_event_batch().await?;
        if batch.is_empty() {
            continue;
        }
        acknowledged += batch.len();
        replayed.extend(batch.events().iter().cloned());
        runtime.commit_ack(batch.ack_mode()).await?;
        if replayed.len() >= worker_batch_len {
            break;
        }
    }

    assert!(
        replayed.len() >= worker_batch_len,
        "the replay must return every event the killed worker had polled but not committed; \
         worker saw {worker_batch_len}, replay returned {}",
        replayed.len()
    );

    #[cfg(feature = "encryption")]
    if _enable_encryption_transform {
        // Rows only: a schema-change event carries no row payload, so there is nothing for
        // the encryption transform to have masked.
        for event in replayed.iter().filter(|event| !event.op.is_schema_change()) {
            let payload = event
                .after
                .as_ref()
                .and_then(|after| after.get("payload"))
                .and_then(|value| value.as_str())
                .ok_or_else(|| {
                    rustcdc::Error::StateError(
                        "expected encrypted payload string in replay batch".into(),
                    )
                })?;
            assert!(
                payload.starts_with("enc:"),
                "expected encrypted payload format, got: {payload}"
            );
        }
    }

    let reader_after = FileCheckpoint::read_only(checkpoint_dir.path());
    assert_eq!(
        reader_after.get_committed_count().await?,
        acknowledged as u64,
        "the durable count must equal what was actually acknowledged"
    );

    Ok(())
}

/// A process killed while it holds a streamed transaction loses nothing: the transaction was
/// never confirmed, so the slot streams it again from its start after the restart.
#[tokio::test]
async fn runtime_postgres_process_kill_mid_stream_loses_no_committed_row() -> rustcdc::Result<()> {
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping postgres mid-stream crash test (set CDC_RS_RUN_DOCKER_TESTS=1)");
        return Ok(());
    }
    let error = |error: &dyn std::error::Error| rustcdc::Error::SourceError(error.to_string());
    let container = GenericImage::new("postgres", matrix::full(matrix::Engine::Postgres))
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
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
            "logical_decoding_work_mem=64kB",
        ])
        .start()
        .await
        .map_err(|e| error(&e))?;
    let host = container
        .get_host()
        .await
        .map_err(|e| error(&e))?
        .to_string();
    let port = container
        .get_host_port_ipv4(5432.tcp())
        .await
        .map_err(|e| error(&e))?;
    let connect = || async {
        let (client, connection) = tokio_postgres::connect(
            &format!("host={host} port={port} user=postgres password=postgres dbname=cdc"),
            tokio_postgres::NoTls,
        )
        .await
        .map_err(|e| error(&e))?;
        tokio::spawn(connection);
        Ok::<_, rustcdc::Error>(client)
    };
    let admin = connect().await?;
    admin
        .batch_execute(
            "CREATE TABLE public.mid_stream (id BIGINT PRIMARY KEY, v TEXT);
             CREATE PUBLICATION mid_stream_pub FOR TABLE public.mid_stream;",
        )
        .await
        .map_err(|e| error(&e))?;
    let lsn_text: String = admin
        .query_one(
            "SELECT lsn::text FROM pg_create_logical_replication_slot('mid_stream_slot', 'pgoutput')",
            &[],
        )
        .await
        .map_err(|e| error(&e))?
        .get(0);
    let checkpoint_dir = tempfile::tempdir().map_err(rustcdc::Error::IoError)?;
    let mut seed = FileCheckpoint::new(checkpoint_dir.path());
    seed.save(
        &PostgresOffset {
            lsn: parse_pg_lsn(&lsn_text)?,
            slot_name: "mid_stream_slot".to_string(),
            incremental_snapshot: None,
            transaction: None,
        },
        0,
    )
    .await?;
    drop(seed);

    let writer = connect().await?;
    writer
        .batch_execute(
            "BEGIN;
             INSERT INTO public.mid_stream SELECT g, repeat('m', 200) FROM generate_series(1, 3000) g;",
        )
        .await
        .map_err(|e| error(&e))?;

    let marker_file = checkpoint_dir.path().join("worker-streaming.marker");
    let mut worker = spawn_crash_worker(
        &host,
        port,
        checkpoint_dir.path(),
        &marker_file,
        "mid_stream_slot",
        "mid_stream_pub",
        None,
        false,
        true,
        None,
    )?;
    wait_for_marker(&marker_file, Duration::from_secs(90))?;
    worker.kill().map_err(rustcdc::Error::IoError)?;
    let _ = worker.wait().map_err(rustcdc::Error::IoError)?;
    wait_for_slot_released(&admin, "mid_stream_slot").await?;

    writer
        .batch_execute("COMMIT")
        .await
        .map_err(|e| error(&e))?;

    let mut runtime = CdcRuntime::new(
        RuntimeConfig::new(
            RuntimeSourceConfig::Postgres(PostgresSourceConfig {
                host: host.clone(),
                port,
                user: "postgres".to_string(),
                password: "postgres".into(),
                database: "cdc".to_string(),
                replication_slot_name: "mid_stream_slot".to_string(),
                publication_name: "mid_stream_pub".to_string(),
                stream_poll_interval_ms: 50,
                max_events_per_poll: 1_000,
                transport: rustcdc::TransportConfig::plaintext(),
                ..PostgresSourceConfig::default()
            }),
            FileCheckpoint::new(checkpoint_dir.path()),
            InMemorySchemaHistory::default(),
        )
        .with_max_buffer_size(1_000)
        .with_max_poll_wait_ms(150),
    )?;
    runtime.start().await?;

    let mut ids = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(90);
    while ids.len() < 3000 && std::time::Instant::now() < deadline {
        let batch = runtime.poll_event_batch().await?;
        ids.extend(
            batch
                .events()
                .iter()
                .filter(|event| event.op == Operation::Insert)
                .filter_map(|event| {
                    event
                        .after
                        .as_ref()?
                        .get("id")?
                        .as_str()?
                        .parse::<i64>()
                        .ok()
                }),
        );
        runtime.commit_ack(batch.ack_mode()).await?;
    }
    ids.sort_unstable();
    assert_eq!(
        ids,
        (1..=3000).collect::<Vec<_>>(),
        "every committed row, once"
    );
    Ok(())
}

/// A crash after the first batch of a transaction larger than one batch loses none of it,
/// and delivers none of it twice.
///
/// The worker acknowledges its first batch, 256 events of a 3,000-row transaction, and is
/// killed. That acknowledgement checkpoints and confirms the slot, so the position it
/// writes decides what a restart can still read: at the transaction's end, the remaining
/// 2,744 rows are gone for good; before its BEGIN, PostgreSQL resends all of it, and the
/// checkpoint's in-transaction position says how much of it to drop.
#[tokio::test]
async fn runtime_postgres_process_kill_after_the_first_batch_of_a_large_transaction_loses_no_row()
-> rustcdc::Result<()> {
    kill_after_the_first_batch_of_a_large_transaction(true, None).await
}

/// The same, with the transaction larger than the decoder's buffer: its first events are
/// released before the decoder reads its commit, and acknowledging them checkpoints inside
/// the open transaction. A restart, which releases early as well, delivers only the rest.
#[tokio::test]
async fn runtime_postgres_process_kill_after_an_early_released_batch_of_a_large_transaction_loses_no_row()
-> rustcdc::Result<()> {
    kill_after_the_first_batch_of_a_large_transaction(true, Some(TRANSACTION_BUFFER_BYTES)).await
}

/// Small enough that the 3,000-row transaction outgrows it many times over: each of its
/// events estimates at about 180 bytes.
const TRANSACTION_BUFFER_BYTES: u64 = 16 * 1024;

/// The same, starting with no checkpoint while the slot already holds the transaction: the
/// stream begins at the slot's `confirmed_flush_lsn`, and that — not the WAL head, which is
/// past the transaction's commit record — is where its earlier events must resume.
#[tokio::test]
async fn runtime_postgres_process_kill_after_the_first_batch_of_a_backlogged_transaction_without_a_checkpoint_loses_no_row()
-> rustcdc::Result<()> {
    kill_after_the_first_batch_of_a_large_transaction(false, None).await
}

async fn kill_after_the_first_batch_of_a_large_transaction(
    seed_checkpoint: bool,
    transaction_buffer_bytes: Option<u64>,
) -> rustcdc::Result<()> {
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping postgres large-transaction crash test (set CDC_RS_RUN_DOCKER_TESTS=1)");
        return Ok(());
    }
    const ROWS: i64 = 3_000;
    let error = |error: &dyn std::error::Error| rustcdc::Error::SourceError(error.to_string());
    let container = GenericImage::new("postgres", matrix::full(matrix::Engine::Postgres))
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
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
        .map_err(|e| error(&e))?;
    let host = container
        .get_host()
        .await
        .map_err(|e| error(&e))?
        .to_string();
    let port = container
        .get_host_port_ipv4(5432.tcp())
        .await
        .map_err(|e| error(&e))?;
    let (admin, connection) = tokio_postgres::connect(
        &format!("host={host} port={port} user=postgres password=postgres dbname=cdc"),
        tokio_postgres::NoTls,
    )
    .await
    .map_err(|e| error(&e))?;
    tokio::spawn(connection);
    admin
        .batch_execute(
            "CREATE TABLE public.large_tx (id BIGINT PRIMARY KEY, v TEXT);
             CREATE PUBLICATION large_tx_pub FOR TABLE public.large_tx;",
        )
        .await
        .map_err(|e| error(&e))?;
    let lsn_text: String = admin
        .query_one(
            "SELECT lsn::text FROM pg_create_logical_replication_slot('large_tx_slot', 'pgoutput')",
            &[],
        )
        .await
        .map_err(|e| error(&e))?
        .get(0);
    let checkpoint_dir = tempfile::tempdir().map_err(rustcdc::Error::IoError)?;
    if seed_checkpoint {
        let mut seed = FileCheckpoint::new(checkpoint_dir.path());
        seed.save(
            &PostgresOffset {
                lsn: parse_pg_lsn(&lsn_text)?,
                slot_name: "large_tx_slot".to_string(),
                incremental_snapshot: None,
                transaction: None,
            },
            0,
        )
        .await?;
    }

    // One committed transaction, many times the worker's 256-event batch.
    admin
        .batch_execute(&format!(
            "INSERT INTO public.large_tx SELECT g, 'row ' || g FROM generate_series(1, {ROWS}) g;"
        ))
        .await
        .map_err(|e| error(&e))?;

    let marker_file = checkpoint_dir.path().join("worker-large-tx.marker");
    let mut command = crash_worker_command(
        &host,
        port,
        checkpoint_dir.path(),
        &marker_file,
        "large_tx_slot",
        "large_tx_pub",
        None,
        true,
        false,
        // Per batch, the library default: acknowledging the first batch writes the
        // checkpoint and confirms the slot, which is the write this test is about.
        None,
    )?;
    if let Some(limit) = transaction_buffer_bytes {
        command.env("CDC_RS_WORKER_TRANSACTION_BUFFER_BYTES", limit.to_string());
    }
    let mut worker = command.spawn().map_err(rustcdc::Error::IoError)?;
    wait_for_marker(&marker_file, Duration::from_secs(90))?;
    let acked = read_worker_batch_len(&marker_file)?;
    assert!(
        acked > 0 && (acked as i64) < ROWS,
        "the worker must acknowledge part of the transaction, not all of it: {acked}"
    );
    worker.kill().map_err(rustcdc::Error::IoError)?;
    let _ = worker.wait().map_err(rustcdc::Error::IoError)?;
    wait_for_slot_released(&admin, "large_tx_slot").await?;
    if transaction_buffer_bytes.is_some() {
        let marker = std::fs::read_to_string(&marker_file).map_err(rustcdc::Error::IoError)?;
        assert!(
            marker.contains(&format!("unknown_totals={acked}\n")),
            "every acknowledged event must have been released before the commit was read: \
             {marker}"
        );
    }

    let mut runtime = CdcRuntime::new(
        RuntimeConfig::new(
            RuntimeSourceConfig::Postgres(PostgresSourceConfig {
                host: host.clone(),
                port,
                user: "postgres".to_string(),
                password: "postgres".into(),
                database: "cdc".to_string(),
                replication_slot_name: "large_tx_slot".to_string(),
                publication_name: "large_tx_pub".to_string(),
                stream_poll_interval_ms: 50,
                max_events_per_poll: 1_000,
                transport: rustcdc::TransportConfig::plaintext(),
                transaction_buffer_bytes: transaction_buffer_bytes
                    .unwrap_or_else(PostgresSourceConfig::default_transaction_buffer_bytes),
                ..PostgresSourceConfig::default()
            }),
            FileCheckpoint::new(checkpoint_dir.path()),
            InMemorySchemaHistory::default(),
        )
        .with_max_buffer_size(1_000)
        .with_max_poll_wait_ms(150),
    )?;
    runtime.start().await?;

    let mut ids = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while (ids.len() as i64) < ROWS - acked as i64 && std::time::Instant::now() < deadline {
        let batch = runtime.poll_event_batch().await?;
        ids.extend(
            batch
                .events()
                .iter()
                .filter(|event| event.op == Operation::Insert)
                .filter_map(|event| {
                    event
                        .after
                        .as_ref()?
                        .get("id")?
                        .as_str()?
                        .parse::<i64>()
                        .ok()
                }),
        );
        runtime.commit_ack(batch.ack_mode()).await?;
    }
    // Let a duplicate that would follow have the chance to arrive.
    for _ in 0..5 {
        let batch = runtime.poll_event_batch().await?;
        ids.extend(batch.events().iter().filter_map(|event| {
            event
                .after
                .as_ref()?
                .get("id")?
                .as_str()?
                .parse::<i64>()
                .ok()
        }));
        runtime.commit_ack(batch.ack_mode()).await?;
    }
    // The worker acknowledged rows 1..=acked, in order: the restart owes exactly the rest.
    let expected: Vec<i64> = (acked as i64 + 1..=ROWS).collect();
    let missing = expected.iter().filter(|id| !ids.contains(id)).count();
    assert_eq!(
        missing, 0,
        "after the restart, {missing} of the transaction's rows never arrived; the first \
         batch's acknowledgement moved the checkpoint past them"
    );
    assert_eq!(
        ids,
        expected,
        "the restart must deliver each row the worker did not acknowledge, once, and none it \
         did: {} deliveries for {} rows",
        ids.len(),
        expected.len()
    );
    Ok(())
}

/// `PreserveTransactions` does not turn the buffer limit into a failure: the transaction is
/// released early and delivered, split where it outgrows `max_buffer_size` as that policy
/// documents.
#[tokio::test]
async fn runtime_postgres_preserve_transactions_past_the_buffer_limit_delivers_the_transaction()
-> rustcdc::Result<()> {
    let Some(outcome) = transaction_past_the_buffer_limit(
        rustcdc::WalTransport::StreamingReplication,
        rustcdc::TransactionBoundaryPolicy::PreserveTransactions,
    )
    .await?
    else {
        return Ok(());
    };
    assert_eq!(
        outcome,
        Ok(3_000),
        "every row of the transaction is delivered"
    );
    Ok(())
}

/// Under `sql_peek` every peek returns whole transactions, so one larger than the limit
/// cannot be fetched in parts: the stream fails, naming the limit and the transport that
/// can, even where the pipeline would allow an early release — rather than collecting the
/// whole transaction in memory.
#[tokio::test]
async fn runtime_postgres_sql_peek_transaction_past_the_buffer_limit_fails_with_the_limit_named()
-> rustcdc::Result<()> {
    let Some(outcome) = transaction_past_the_buffer_limit(
        rustcdc::WalTransport::SqlPeek,
        rustcdc::TransactionBoundaryPolicy::Split,
    )
    .await?
    else {
        return Ok(());
    };
    let message = outcome.expect_err("a peek cannot release a transaction in parts");
    assert!(message.contains("transaction_buffer_bytes"), "{message}");
    assert!(message.contains("streaming_replication"), "{message}");
    Ok(())
}

/// Standalone logical messages belong to no transaction, so under `sql_peek` they never add
/// up to one: a backlog of many small ones, together past the limit, is delivered whole —
/// after a transaction too, whose COMMIT ends what counts.
#[tokio::test]
async fn runtime_postgres_sql_peek_standalone_messages_do_not_count_as_one_transaction()
-> rustcdc::Result<()> {
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping postgres standalone-message test (set CDC_RS_RUN_DOCKER_TESTS=1)");
        return Ok(());
    }
    const MESSAGES: usize = 32;
    let error = |error: &dyn std::error::Error| rustcdc::Error::SourceError(error.to_string());
    let container = GenericImage::new("postgres", matrix::full(matrix::Engine::Postgres))
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_DB", "cdc")
        .with_cmd(vec!["postgres", "-c", "wal_level=logical"])
        .start()
        .await
        .map_err(|e| error(&e))?;
    let host = container
        .get_host()
        .await
        .map_err(|e| error(&e))?
        .to_string();
    let port = container
        .get_host_port_ipv4(5432.tcp())
        .await
        .map_err(|e| error(&e))?;
    let (admin, connection) = tokio_postgres::connect(
        &format!("host={host} port={port} user=postgres password=postgres dbname=cdc"),
        tokio_postgres::NoTls,
    )
    .await
    .map_err(|e| error(&e))?;
    tokio::spawn(connection);
    for statement in [
        "CREATE TABLE public.messages_tx (id BIGINT PRIMARY KEY)",
        "CREATE PUBLICATION messages_pub FOR TABLE public.messages_tx",
        "SELECT pg_create_logical_replication_slot('messages_slot', 'pgoutput')",
    ] {
        admin
            .batch_execute(statement)
            .await
            .map_err(|e| error(&e))?;
    }
    admin
        .batch_execute("INSERT INTO public.messages_tx VALUES (1)")
        .await
        .map_err(|e| error(&e))?;
    // Each about 1 KiB; together twice the 16 KiB limit.
    for _ in 0..MESSAGES {
        admin
            .batch_execute("SELECT pg_logical_emit_message(false, 'probe', repeat('x', 1024))")
            .await
            .map_err(|e| error(&e))?;
    }
    admin
        .batch_execute("INSERT INTO public.messages_tx VALUES (2)")
        .await
        .map_err(|e| error(&e))?;

    let checkpoint_dir = tempfile::tempdir().map_err(rustcdc::Error::IoError)?;
    let mut runtime = CdcRuntime::new(
        RuntimeConfig::new(
            RuntimeSourceConfig::Postgres(PostgresSourceConfig {
                host,
                port,
                user: "postgres".to_string(),
                password: "postgres".into(),
                database: "cdc".to_string(),
                replication_slot_name: "messages_slot".to_string(),
                publication_name: "messages_pub".to_string(),
                stream_poll_interval_ms: 50,
                transport: rustcdc::TransportConfig::plaintext(),
                transaction_buffer_bytes: TRANSACTION_BUFFER_BYTES,
                wal_transport: rustcdc::WalTransport::SqlPeek,
                capture_logical_messages: true,
                ..PostgresSourceConfig::default()
            }),
            FileCheckpoint::new(checkpoint_dir.path()),
            InMemorySchemaHistory::default(),
        )
        .with_max_poll_wait_ms(150),
    )?;
    runtime.start().await?;

    let (mut messages, mut rows) = (0, 0);
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while (messages < MESSAGES || rows < 2) && std::time::Instant::now() < deadline {
        let batch = runtime.poll_event_batch().await?;
        messages += batch
            .events()
            .iter()
            .filter(|event| event.op == Operation::Message)
            .count();
        rows += batch
            .events()
            .iter()
            .filter(|event| event.op == Operation::Insert)
            .count();
        runtime.commit_ack(batch.ack_mode()).await?;
    }
    assert_eq!(
        (messages, rows),
        (MESSAGES, 2),
        "every standalone message and both rows are delivered"
    );
    Ok(())
}

/// Run a 3,000-row transaction against a 16 KiB buffer. Returns the rows delivered, or the
/// terminal error the stream stopped with before releasing any row; `None` when container
/// tests are off.
async fn transaction_past_the_buffer_limit(
    wal_transport: rustcdc::WalTransport,
    boundary: rustcdc::TransactionBoundaryPolicy,
) -> rustcdc::Result<Option<std::result::Result<usize, String>>> {
    if std::env::var("CDC_RS_RUN_DOCKER_TESTS").as_deref() != Ok("1") {
        eprintln!(
            "skipping postgres transaction-buffer limit test (set CDC_RS_RUN_DOCKER_TESTS=1)"
        );
        return Ok(None);
    }
    let error = |error: &dyn std::error::Error| rustcdc::Error::SourceError(error.to_string());
    let container = GenericImage::new("postgres", matrix::full(matrix::Engine::Postgres))
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_DB", "cdc")
        .with_cmd(vec!["postgres", "-c", "wal_level=logical"])
        .start()
        .await
        .map_err(|e| error(&e))?;
    let host = container
        .get_host()
        .await
        .map_err(|e| error(&e))?
        .to_string();
    let port = container
        .get_host_port_ipv4(5432.tcp())
        .await
        .map_err(|e| error(&e))?;
    let (admin, connection) = tokio_postgres::connect(
        &format!("host={host} port={port} user=postgres password=postgres dbname=cdc"),
        tokio_postgres::NoTls,
    )
    .await
    .map_err(|e| error(&e))?;
    tokio::spawn(connection);
    // One statement each: a multi-statement string runs as one transaction, and a slot
    // cannot be created in a transaction that has written.
    for statement in [
        "CREATE TABLE public.whole_tx (id BIGINT PRIMARY KEY, v TEXT)",
        "CREATE PUBLICATION whole_tx_pub FOR TABLE public.whole_tx",
        "SELECT pg_create_logical_replication_slot('whole_tx_slot', 'pgoutput')",
        "INSERT INTO public.whole_tx SELECT g, 'row ' || g FROM generate_series(1, 3000) g",
    ] {
        admin
            .batch_execute(statement)
            .await
            .map_err(|e| error(&e))?;
    }

    let checkpoint_dir = tempfile::tempdir().map_err(rustcdc::Error::IoError)?;
    let mut runtime = CdcRuntime::new(
        RuntimeConfig::new(
            RuntimeSourceConfig::Postgres(PostgresSourceConfig {
                host,
                port,
                user: "postgres".to_string(),
                password: "postgres".into(),
                database: "cdc".to_string(),
                replication_slot_name: "whole_tx_slot".to_string(),
                publication_name: "whole_tx_pub".to_string(),
                stream_poll_interval_ms: 50,
                transport: rustcdc::TransportConfig::plaintext(),
                transaction_buffer_bytes: TRANSACTION_BUFFER_BYTES,
                wal_transport,
                ..PostgresSourceConfig::default()
            }),
            FileCheckpoint::new(checkpoint_dir.path()),
            InMemorySchemaHistory::default(),
        )
        .with_options(rustcdc::RuntimeOptions::new().with_transaction_boundary(boundary))
        .with_max_poll_wait_ms(150),
    )?;
    runtime.start().await?;

    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let mut rows = 0usize;
    loop {
        match runtime.poll_event_batch().await {
            Err(failure) => {
                let message = failure.to_string();
                assert_eq!(
                    rows, 0,
                    "no row may be released before a failure: {message}"
                );
                assert_eq!(
                    failure.kind(),
                    rustcdc::core::ErrorKind::Terminal,
                    "{message}"
                );
                return Ok(Some(Err(message)));
            }
            Ok(batch) => {
                rows += batch
                    .events()
                    .iter()
                    .filter(|event| event.op == Operation::Insert)
                    .count();
                runtime.commit_ack(batch.ack_mode()).await?;
                if rows >= 3_000 {
                    return Ok(Some(Ok(rows)));
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "the stream neither failed nor delivered the transaction: {rows} rows"
                );
            }
        }
    }
}

/// Block until PostgreSQL has released `slot`, or fail with a message that says why.
///
/// `Child::kill` + `Child::wait` reap the *local* process. They say nothing about the
/// server: PostgreSQL keeps a replication slot marked `active` until the walsender backend
/// notices its socket is gone, and until then every operation on that slot —
/// `pg_replication_slot_advance`, `pg_drop_replication_slot`, a fresh `START_REPLICATION` —
/// fails with SQLSTATE `55006`, *"replication slot is active for PID n"*.
///
/// The window is milliseconds on an idle developer machine and seconds on a loaded
/// two-core CI runner, which is why this raced only in CI. It surfaced as
/// `SourceError("db error")`, because that is what `tokio_postgres::Error` renders for any
/// server-side error — the detail lives in its `source()` chain, which the suite was
/// discarding.
async fn wait_for_slot_released(
    client: &tokio_postgres::Client,
    slot: &str,
) -> rustcdc::Result<()> {
    const ATTEMPTS: usize = 100;
    for _ in 0..ATTEMPTS {
        let row = client
            .query_opt(
                "SELECT active, active_pid FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .await
            .map_err(|error| rustcdc::Error::SourceError(rustcdc::render_error_chain(&error)))?;

        match row {
            // No such slot: nothing holds it, which is as released as it gets.
            None => return Ok(()),
            Some(row) if !row.get::<_, bool>(0) => return Ok(()),
            Some(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }

    Err(rustcdc::Error::SourceError(format!(
        "replication slot '{slot}' was still active {}s after the worker was killed; the \
         walsender has not noticed the dead client, so any operation on the slot would fail \
         with SQLSTATE 55006",
        ATTEMPTS / 10
    )))
}

#[allow(clippy::too_many_arguments)]
fn spawn_crash_worker(
    host: &str,
    port: u16,
    checkpoint_dir: &Path,
    marker_file: &Path,
    slot: &str,
    publication: &str,
    snapshot_table: Option<&str>,
    ack_first_batch: bool,
    until_streaming: bool,
    checkpoint_interval_ms: Option<u64>,
) -> rustcdc::Result<Child> {
    crash_worker_command(
        host,
        port,
        checkpoint_dir,
        marker_file,
        slot,
        publication,
        snapshot_table,
        ack_first_batch,
        until_streaming,
        checkpoint_interval_ms,
    )?
    .spawn()
    .map_err(rustcdc::Error::IoError)
}

#[allow(clippy::too_many_arguments)]
fn crash_worker_command(
    host: &str,
    port: u16,
    checkpoint_dir: &Path,
    marker_file: &Path,
    slot: &str,
    publication: &str,
    snapshot_table: Option<&str>,
    ack_first_batch: bool,
    until_streaming: bool,
    checkpoint_interval_ms: Option<u64>,
) -> rustcdc::Result<Command> {
    let worker_bin = resolve_worker_bin()?;

    let mut command = Command::new(worker_bin);
    command
        .env("CDC_RS_WORKER_HOST", host)
        .env("CDC_RS_WORKER_PORT", port.to_string())
        .env("CDC_RS_WORKER_USER", "postgres")
        .env("CDC_RS_WORKER_PASSWORD", "postgres")
        .env("CDC_RS_WORKER_DATABASE", "cdc")
        .env("CDC_RS_WORKER_SLOT", slot)
        .env("CDC_RS_WORKER_PUBLICATION", publication)
        .env("CDC_RS_WORKER_CHECKPOINT_DIR", checkpoint_dir)
        .env("CDC_RS_WORKER_MARKER_FILE", marker_file)
        .env(
            "CDC_RS_WORKER_ACK_FIRST_BATCH",
            if ack_first_batch { "1" } else { "0" },
        )
        .env(
            "CDC_RS_WORKER_UNTIL_STREAMING",
            if until_streaming { "1" } else { "0" },
        );
    if let Some(table) = snapshot_table {
        command.env("CDC_RS_WORKER_SNAPSHOT_TABLES", table);
    }
    if let Some(interval_ms) = checkpoint_interval_ms {
        command.env(
            "CDC_RS_WORKER_CHECKPOINT_INTERVAL_MS",
            interval_ms.to_string(),
        );
    }
    Ok(command)
}

fn resolve_worker_bin() -> rustcdc::Result<PathBuf> {
    resolve_crash_worker_bin("postgres_crash_worker", "postgres")
}

fn parse_pg_lsn(value: &str) -> rustcdc::Result<u64> {
    let (high, low) = value.split_once('/').ok_or_else(|| {
        rustcdc::Error::SourceError(format!("invalid postgres lsn format: {value}"))
    })?;
    let high = u64::from_str_radix(high, 16)
        .map_err(|error| rustcdc::Error::SourceError(format!("invalid lsn high bits: {error}")))?;
    let low = u64::from_str_radix(low, 16)
        .map_err(|error| rustcdc::Error::SourceError(format!("invalid lsn low bits: {error}")))?;
    Ok((high << 32) | low)
}
