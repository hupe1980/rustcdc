//! What the runtime owes a pipeline that is interrupted: every row written while it was
//! stopped, failing, cancelled or reconnecting still arrives.
//!
//! The source here is an append-only log with the two properties that make recovery hard on
//! a real one: starting without a position begins at the **live head**, and a handle never
//! returns the same row twice. Whatever the runtime drops is therefore only recoverable
//! by reopening from the durable checkpoint, which is what these tests check it does.

use async_trait::async_trait;
use rustcdc::checkpoint::{Checkpoint, FileCheckpoint, GenericOffset, InMemoryCheckpoint};
use rustcdc::core::{ConnectionRetryPolicy, IdempotencyOptions};
use rustcdc::schema_history::InMemorySchemaHistory;
use rustcdc::source::{
    ConnectorCapabilities, HandoffResult, SnapshotEnd, SnapshotHandle, Source, StreamHandle,
};
use rustcdc::transform::AsyncTransform;
use rustcdc::{
    CdcRuntime, Error, Event, Offset, Operation, Result, RuntimeConfig, RuntimeOptions,
    RuntimeSourceConfig, SnapshotMetadata, SourceMetadata, TransactionBoundaryPolicy,
    TransactionMetadata,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;

const SOURCE: &str = "logdb";

/// The database: a change log, plus the rows a bulk snapshot reads.
#[derive(Default)]
struct Database {
    log: Mutex<Vec<Event>>,
    rows: Mutex<Vec<u64>>,
    /// Errors the next calls return, one each.
    poll_failures: AtomicUsize,
    connect_failures: AtomicUsize,
    /// Fail the snapshot once, after this many chunks.
    snapshot_failure_after: Mutex<Option<usize>>,
    streams_opened: AtomicUsize,
}

impl Database {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn write(&self, transaction: Option<(u64, u32)>) -> u64 {
        let mut log = self.log.lock().unwrap();
        let seq = log.len() as u64 + 1;
        let mut event = Event::builder("widgets", Operation::Insert)
            .source(SourceMetadata::new(SOURCE, seq.to_string(), 1_700_000_000))
            .schema("public")
            .after(serde_json::json!({ "id": seq }))
            .primary_key(["id"])
            .ts(1_700_000_000);
        if let Some((tx_id, index)) = transaction {
            event = event.transaction(TransactionMetadata::new(tx_id, index, None));
        }
        log.push(event.build());
        seq
    }

    fn head(&self) -> u64 {
        self.log.lock().unwrap().len() as u64
    }
}

fn take_failure(counter: &AtomicUsize) -> bool {
    counter
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
            left.checked_sub(1)
        })
        .is_ok()
}

struct LogSource(Arc<Database>);

struct LogStream {
    database: Arc<Database>,
    position: u64,
}

struct LogSnapshot {
    database: Arc<Database>,
    /// Last row returned.
    cursor: u64,
    chunks: usize,
    /// The log head when the snapshot's view was taken.
    watermark: u64,
}

#[async_trait]
impl Source for LogSource {
    async fn start_snapshot(&mut self, _tables: &[&str]) -> Result<Box<dyn SnapshotHandle>> {
        Ok(Box::new(LogSnapshot {
            database: Arc::clone(&self.0),
            cursor: 0,
            chunks: 0,
            watermark: self.0.head(),
        }))
    }

    async fn start_snapshot_from_checkpoint(
        &mut self,
        _tables: &[&str],
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn SnapshotHandle>> {
        let payload = resume_from.expect("a checkpoint").encode()?;
        let (cursor, watermark): (u64, u64) = serde_json::from_slice(&payload)?;
        Ok(Box::new(LogSnapshot {
            database: Arc::clone(&self.0),
            cursor,
            chunks: 0,
            watermark,
        }))
    }

    async fn start_stream(
        &mut self,
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn StreamHandle>> {
        let position = match resume_from {
            Some(offset) => serde_json::from_slice(&offset.encode()?)?,
            None => self.0.head(),
        };
        self.0.streams_opened.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(LogStream {
            database: Arc::clone(&self.0),
            position,
        }))
    }

    async fn perform_handoff(
        &mut self,
        snapshot: &mut dyn SnapshotHandle,
        _stream: &mut dyn StreamHandle,
    ) -> Result<HandoffResult> {
        snapshot.finish().await?;
        Ok(HandoffResult::default())
    }

    fn source_type(&self) -> &str {
        SOURCE
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities::none()
            .with_snapshot(true)
            .with_snapshot_checkpoint_resume(true)
            .with_handoff(true)
    }

    async fn connect(&self) -> Result<()> {
        if take_failure(&self.0.connect_failures) {
            return Err(Error::SourceError("connection refused".into()));
        }
        Ok(())
    }

    async fn close(&self) {}
}

#[async_trait]
impl StreamHandle for LogStream {
    async fn next_events(&mut self, _timeout_ms: u64) -> Result<Vec<Event>> {
        if take_failure(&self.database.poll_failures) {
            return Err(Error::SourceError("connection reset".into()));
        }
        let log = self.database.log.lock().unwrap();
        let events = log[self.position as usize..].to_vec();
        self.position = log.len() as u64;
        Ok(events)
    }

    async fn save_position(&self, checkpoint: &mut dyn Checkpoint) -> Result<()> {
        checkpoint
            .save(self.position_offset().unwrap().as_ref(), 0)
            .await
    }

    fn position_offset(&self) -> Option<Box<dyn Offset>> {
        Some(Box::new(GenericOffset::new(
            SOURCE,
            self.position.to_string().into_bytes(),
        )))
    }

    async fn confirm_lsn(&mut self, _lsn: u64) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl SnapshotHandle for LogSnapshot {
    async fn next_chunk(&mut self, _chunk_size: usize) -> Result<Vec<Event>> {
        {
            let mut failure = self.database.snapshot_failure_after.lock().unwrap();
            if *failure == Some(self.chunks) {
                *failure = None;
                return Err(Error::SourceError("connection reset".into()));
            }
        }
        self.chunks += 1;
        // Two rows a chunk, so a snapshot takes several polls.
        let rows: Vec<u64> = self
            .database
            .rows
            .lock()
            .unwrap()
            .iter()
            .copied()
            .filter(|id| *id > self.cursor)
            .take(2)
            .collect();
        self.cursor = rows.last().copied().unwrap_or(self.cursor);
        Ok(rows
            .into_iter()
            .map(|id| {
                Event::builder("widgets", Operation::Read)
                    .source(SourceMetadata::new(
                        SOURCE,
                        format!("row:{id}"),
                        1_700_000_000,
                    ))
                    .schema("public")
                    .after(serde_json::json!({ "id": id }))
                    .primary_key(["id"])
                    .snapshot(SnapshotMetadata::new("snapshot", 0, false))
                    .ts(1_700_000_000)
                    .build()
            })
            .collect())
    }

    async fn checkpoint(&self, checkpoint: &mut dyn Checkpoint, committed: u64) -> Result<()> {
        let payload = serde_json::to_vec(&(self.cursor, self.watermark))?;
        let offset = GenericOffset::new(format!("{SOURCE}_snapshot"), payload);
        checkpoint.save(&offset, committed).await
    }

    fn stream_start(&self) -> Option<Box<dyn Offset>> {
        Some(Box::new(GenericOffset::new(
            SOURCE,
            self.watermark.to_string().into_bytes(),
        )))
    }

    async fn finish(&mut self) -> Result<SnapshotEnd> {
        Ok(SnapshotEnd { snapshot_end_ts: 0 })
    }
}

/// Holds or fails the first batch it sees, then passes everything through.
#[derive(Debug, Default)]
struct FirstBatch {
    fail: bool,
    done: AtomicBool,
}

#[async_trait]
impl AsyncTransform for FirstBatch {
    async fn apply(&self, _event: &mut Event) -> Result<bool> {
        if !self.done.swap(true, Ordering::SeqCst) {
            if self.fail {
                return Err(Error::TransformError("enrichment unavailable".into()));
            }
            std::future::pending::<()>().await;
        }
        Ok(true)
    }

    fn name(&self) -> &str {
        "first_batch"
    }
}

fn config(checkpoint: impl Checkpoint + 'static) -> RuntimeConfig {
    RuntimeConfig::new(
        RuntimeSourceConfig::Disabled,
        checkpoint,
        InMemorySchemaHistory::default(),
    )
}

fn runtime(config: RuntimeConfig, database: &Arc<Database>) -> CdcRuntime {
    let mut runtime = CdcRuntime::new(config).expect("a valid configuration");
    runtime.register_source(Box::new(LogSource(Arc::clone(database))));
    runtime
}

fn ids(events: &[Event]) -> Vec<u64> {
    events
        .iter()
        .map(|event| event.after.as_ref().unwrap()["id"].as_u64().unwrap())
        .collect()
}

/// Poll and acknowledge until three polls in a row are empty.
async fn drain(runtime: &mut CdcRuntime) -> Result<Vec<u64>> {
    let mut collected = Vec::new();
    let mut quiet = 0;
    while quiet < 3 {
        let batch = runtime.poll_event_batch().await?;
        quiet = if batch.is_empty() { quiet + 1 } else { 0 };
        collected.extend(ids(batch.events()));
        runtime.commit_ack(batch.ack_mode()).await?;
    }
    Ok(collected)
}

fn fast_retry(max_retries: u32) -> RuntimeOptions {
    RuntimeOptions::default().with_connection_retry(
        ConnectionRetryPolicy::new()
            .with_max_retries(Some(max_retries))
            .with_initial_delay_ms(1)
            .with_max_delay_ms(1),
    )
}

/// A pipeline that started, saw nothing and stopped has still promised everything from its
/// start on. Restarting from the live head instead skips what was written in between.
#[tokio::test]
async fn rows_written_after_an_idle_first_run_arrive_on_the_next() -> Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let database = Database::new();
    database.write(None);

    let mut first = runtime(config(FileCheckpoint::new(directory.path())), &database);
    first.start().await?;
    assert!(drain(&mut first).await?.is_empty(), "nothing after start");
    first.stop().await?;
    drop(first);

    let written = database.write(None);

    let mut second = runtime(config(FileCheckpoint::new(directory.path())), &database);
    second.start().await?;
    assert_eq!(drain(&mut second).await?, [written]);
    Ok(())
}

/// The same promise after a bulk snapshot whose tables were empty: no row was committed, so
/// nothing but the handoff itself can record where the stream begins.
#[tokio::test]
async fn rows_written_after_an_empty_snapshot_arrive_on_the_next_run() -> Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let database = Database::new();
    let snapshotting = || {
        config(FileCheckpoint::new(directory.path()))
            .with_snapshot_tables(vec!["public.widgets".into()])
    };

    let mut first = runtime(snapshotting(), &database);
    first.start().await?;
    assert!(drain(&mut first).await?.is_empty());
    first.stop().await?;
    drop(first);

    let written = database.write(None);

    let mut second = runtime(snapshotting(), &database);
    second.start().await?;
    assert_eq!(drain(&mut second).await?, [written]);
    Ok(())
}

/// A failing transform halts the batch; the batch must not be gone when the caller retries.
#[tokio::test]
async fn a_batch_whose_transform_failed_is_delivered_by_a_later_poll() -> Result<()> {
    for idempotent in [false, true] {
        let database = Database::new();
        let mut config = config(InMemoryCheckpoint::default());
        if idempotent {
            config = config.with_idempotency(IdempotencyOptions::new(1_000)?);
        }
        let mut runtime = runtime(config, &database);
        runtime.add_async_transform(Box::new(FirstBatch {
            fail: true,
            ..Default::default()
        }));
        runtime.start().await?;
        database.write(None);
        database.write(None);

        runtime
            .poll_event_batch()
            .await
            .expect_err("the transform fails once");
        assert_eq!(
            drain(&mut runtime).await?,
            [1, 2],
            "idempotency guard configured: {idempotent}"
        );
    }
    Ok(())
}

/// Dropping a poll part-way — a `select!`, a timeout — costs a reopen, not the batch.
#[tokio::test]
async fn a_batch_in_a_cancelled_poll_is_delivered_by_a_later_poll() -> Result<()> {
    let database = Database::new();
    let mut runtime = runtime(
        config(InMemoryCheckpoint::default()).with_idempotency(IdempotencyOptions::new(1_000)?),
        &database,
    );
    runtime.add_async_transform(Box::new(FirstBatch::default()));
    runtime.start().await?;
    database.write(None);

    tokio::time::timeout(Duration::from_millis(50), runtime.poll_event_batch())
        .await
        .expect_err("the transform never returns the first time");
    assert_eq!(drain(&mut runtime).await?, [1]);
    Ok(())
}

/// Under `Halt` an invalid event stops the pipeline **at that event**: what came before it
/// is delivered, and it is still there to be fixed or quarantined afterwards.
#[tokio::test]
async fn a_validation_halt_keeps_the_events_around_the_invalid_one() -> Result<()> {
    let database = Database::new();
    let mut runtime = runtime(config(InMemoryCheckpoint::default()), &database);
    runtime.start().await?;
    for _ in 0..3 {
        database.write(None);
    }
    database.log.lock().unwrap()[1].table = String::new();

    let batch = runtime.poll_event_batch().await?;
    assert_eq!(ids(batch.events()), [1]);
    runtime.commit_ack(batch.ack_mode()).await?;

    for _ in 0..2 {
        runtime
            .poll_event_batch()
            .await
            .expect_err("the invalid event is never stepped over");
    }
    let left = runtime.force_stop().await?;
    assert_eq!(ids(&left), [2, 3]);
    Ok(())
}

/// Seeing *some* later transaction in the queue does not prove this one ended: the rest of
/// it may be queued in between.
#[tokio::test]
async fn a_batch_cut_inside_a_transaction_does_not_end_there() -> Result<()> {
    let database = Database::new();
    let mut runtime = runtime(
        config(InMemoryCheckpoint::default()).with_options(
            RuntimeOptions::default()
                .with_max_buffer_size(3)
                .with_transaction_boundary(TransactionBoundaryPolicy::PreserveTransactions),
        ),
        &database,
    );
    runtime.start().await?;
    database.write(Some((1, 0)));
    for index in 0..3 {
        database.write(Some((2, index)));
    }
    database.write(Some((3, 0)));

    let mut batches = Vec::new();
    for _ in 0..4 {
        let batch = runtime.poll_event_batch().await?;
        if !batch.is_empty() {
            batches.push(ids(batch.events()));
        }
        runtime.commit_ack(batch.ack_mode()).await?;
    }
    assert_eq!(batches[0], [1], "transaction 2 does not fit behind it");
    assert_eq!(batches[1], [2, 3, 4], "transaction 2 arrives whole");
    Ok(())
}

/// Stopping without acknowledging hands the batch back to the source. The next start reads
/// it again, and a memory of having seen it once must not suppress it.
#[tokio::test]
async fn an_unacknowledged_batch_is_redelivered_after_a_restart_of_the_same_runtime() -> Result<()>
{
    let database = Database::new();
    let mut runtime = runtime(
        config(InMemoryCheckpoint::default()).with_idempotency(IdempotencyOptions::new(1_000)?),
        &database,
    );
    runtime.start().await?;
    database.write(None);
    assert_eq!(ids(runtime.poll_event_batch().await?.events()), [1]);
    runtime.force_stop().await?;

    runtime.start().await?;
    assert_eq!(drain(&mut runtime).await?, [1]);
    Ok(())
}

/// Exhausting the retry budget reports an error. Polling again must try again — not report
/// an idle source forever because there is no stream left to ask.
#[tokio::test]
async fn polling_after_the_retry_budget_ran_out_reconnects() -> Result<()> {
    let database = Database::new();
    let mut runtime = runtime(
        config(InMemoryCheckpoint::default()).with_options(fast_retry(1)),
        &database,
    );
    runtime.start().await?;
    database.write(None);
    database.poll_failures.store(1, Ordering::SeqCst);
    database.connect_failures.store(2, Ordering::SeqCst);

    runtime
        .poll_event_batch()
        .await
        .expect_err("the budget is one retry");
    assert_eq!(drain(&mut runtime).await?, [1]);
    Ok(())
}

/// The retry policy covers the snapshot too, which is the longest window a connection has to
/// survive.
#[tokio::test]
async fn a_dropped_connection_during_a_snapshot_resumes_it() -> Result<()> {
    let database = Database::new();
    database.rows.lock().unwrap().extend(1..=6);
    let mut runtime = runtime(
        config(InMemoryCheckpoint::default())
            .with_snapshot_tables(vec!["public.widgets".into()])
            .with_options(fast_retry(3)),
        &database,
    );
    *database.snapshot_failure_after.lock().unwrap() = Some(2);
    runtime.start().await?;
    assert_eq!(drain(&mut runtime).await?, [1, 2, 3, 4, 5, 6]);
    Ok(())
}

/// A chunk larger than one delivery is acknowledged in parts. Its cursor covers all of it, so
/// writing that cursor with the first part skips the others if the process dies in between.
#[tokio::test]
async fn a_crash_between_two_parts_of_a_snapshot_chunk_loses_neither() -> Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let database = Database::new();
    database.rows.lock().unwrap().extend(1..=4);
    let one_row_a_batch = || {
        config(FileCheckpoint::new(directory.path()))
            .with_options(RuntimeOptions::default().with_max_event_bytes(1))
            .with_snapshot_tables(vec!["public.widgets".into()])
    };

    let mut first = runtime(one_row_a_batch(), &database);
    first.start().await?;
    let mut received = Vec::new();
    for _ in 0..3 {
        let batch = first.poll_event_batch().await?;
        received.extend(ids(batch.events()));
        first.commit_ack(batch.ack_mode()).await?;
    }
    assert_eq!(received, [1, 2, 3], "the second chunk is half delivered");
    drop(first);

    let mut second = runtime(one_row_a_batch(), &database);
    second.start().await?;
    received.extend(drain(&mut second).await?);
    received.dedup();
    assert_eq!(received, [1, 2, 3, 4]);
    Ok(())
}

/// A reconnect right after a snapshot finds a snapshot checkpoint, not a log position.
#[tokio::test]
async fn a_reconnect_directly_after_a_snapshot_continues_the_stream() -> Result<()> {
    let database = Database::new();
    database.rows.lock().unwrap().extend(100..=103);
    let mut runtime = runtime(
        config(InMemoryCheckpoint::default())
            .with_snapshot_tables(vec!["public.widgets".into()])
            .with_options(fast_retry(3)),
        &database,
    );
    runtime.start().await?;
    let written = database.write(None);
    database.poll_failures.store(1, Ordering::SeqCst);
    assert_eq!(
        drain(&mut runtime).await?,
        [100, 101, 102, 103, written],
        "the snapshot once, then the row written since"
    );
    Ok(())
}
