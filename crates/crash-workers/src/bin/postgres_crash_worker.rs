#![forbid(unsafe_code)]

#[cfg(feature = "postgres")]
use std::{path::PathBuf, time::Duration};

#[cfg(feature = "postgres")]
use crash_workers::worker_common::{
    event_ids, optional_bool_env, optional_snapshot_tables, required_env, required_u16_env,
    write_marker_atomic,
};
#[cfg(feature = "postgres")]
use rustcdc::{
    CdcRuntime, PostgresSourceConfig, RuntimeConfig, RuntimeSourceConfig,
    checkpoint::FileCheckpoint, schema_history::InMemorySchemaHistory,
};

#[cfg(feature = "postgres")]
#[tokio::main(flavor = "current_thread")]
async fn main() -> rustcdc::Result<()> {
    let host = required_env("CDC_RS_WORKER_HOST")?;
    let port = required_u16_env("CDC_RS_WORKER_PORT")?;
    let user = required_env("CDC_RS_WORKER_USER")?;
    let password = required_env("CDC_RS_WORKER_PASSWORD")?;
    let database = required_env("CDC_RS_WORKER_DATABASE")?;
    let slot = required_env("CDC_RS_WORKER_SLOT")?;
    let publication = required_env("CDC_RS_WORKER_PUBLICATION")?;
    let checkpoint_dir = PathBuf::from(required_env("CDC_RS_WORKER_CHECKPOINT_DIR")?);
    let marker_file = PathBuf::from(required_env("CDC_RS_WORKER_MARKER_FILE")?);
    let ack_first_batch = optional_bool_env("CDC_RS_WORKER_ACK_FIRST_BATCH");
    // Signal once a transaction is being held before its commit, instead of on a batch.
    let until_streaming = optional_bool_env("CDC_RS_WORKER_UNTIL_STREAMING");
    let snapshot_tables = optional_snapshot_tables();

    let mut source_cfg = PostgresSourceConfig {
        host,
        port,
        user,
        password: password.into(),
        database,
        replication_slot_name: slot,
        publication_name: publication,
        conn_timeout_secs: 30,
        stream_poll_interval_ms: 50,
        max_events_per_poll: 1_000,
        // The harness points this worker at a throwaway container running `ssl = off`. A TLS
        // transport implies `sslmode=require`, so it would be refused outright rather than
        // silently downgraded to cleartext.
        transport: rustcdc::TransportConfig::plaintext(),
        ..PostgresSourceConfig::default()
    };
    if let Ok(limit) = std::env::var("CDC_RS_WORKER_TRANSACTION_BUFFER_BYTES") {
        source_cfg.transaction_buffer_bytes = limit.parse::<u64>().map_err(|error| {
            rustcdc::Error::ConfigError(format!("CDC_RS_WORKER_TRANSACTION_BUFFER_BYTES: {error}"))
        })?;
    }

    let mut runtime_config = RuntimeConfig::new(
        RuntimeSourceConfig::Postgres(source_cfg),
        FileCheckpoint::new(&checkpoint_dir),
        InMemorySchemaHistory::default(),
    )
    .with_max_buffer_size(256)
    .with_max_poll_wait_ms(150);
    if !snapshot_tables.is_empty() {
        runtime_config = runtime_config.with_snapshot_tables(snapshot_tables);
    }
    if let Ok(interval_ms) = std::env::var("CDC_RS_WORKER_CHECKPOINT_INTERVAL_MS") {
        let interval_ms = interval_ms.parse::<u64>().map_err(|error| {
            rustcdc::Error::ConfigError(format!("CDC_RS_WORKER_CHECKPOINT_INTERVAL_MS: {error}"))
        })?;
        runtime_config =
            runtime_config.with_checkpoint_interval(Duration::from_millis(interval_ms));
    }

    let mut runtime = CdcRuntime::new(runtime_config)?;

    runtime.start().await?;

    for _ in 0..80 {
        let batch = runtime.poll_event_batch().await?;
        if until_streaming {
            assert!(
                batch.is_empty(),
                "nothing is committed, so nothing may be released"
            );
            let held = runtime
                .admin_snapshot()
                .streamed_transactions
                .and_then(|streamed| streamed.largest);
            if let Some(open) = held {
                // The harness's marker format, with nothing released: the rows are held.
                write_marker_atomic(
                    &marker_file,
                    &format!("events=0\nacked=0\nids=\nheld_changes={}\n", open.changes),
                )?;
                loop {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
            }
            continue;
        }
        if !batch.is_empty() {
            if ack_first_batch {
                runtime.commit_ack(batch.ack_mode()).await?;
            }
            let ids = event_ids(&batch).join(",");
            // Events released before their transaction's commit carry no total.
            let unknown_totals = batch
                .events()
                .iter()
                .filter(|event| {
                    event
                        .transaction
                        .as_ref()
                        .is_some_and(|tx| tx.total_events.is_none())
                })
                .count();
            let payload = format!(
                "events={}\nacked={}\nids={}\nunknown_totals={unknown_totals}\n",
                batch.len(),
                if ack_first_batch { 1 } else { 0 },
                ids
            );
            write_marker_atomic(&marker_file, &payload)?;

            loop {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
        }
    }

    Err(rustcdc::Error::TimeoutError(
        "worker timed out waiting for stream events".into(),
    ))
}

#[cfg(not(feature = "postgres"))]
fn main() {
    eprintln!("postgres_crash_worker requires the 'postgres' feature");
}
