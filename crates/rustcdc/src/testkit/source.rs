use std::collections::HashSet;
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::checkpoint::{Checkpoint, InMemoryCheckpoint};
use crate::core::{
    CdcRuntime, Error, Event, Result, RuntimeConfig, RuntimeOptions, RuntimeSourceConfig,
};
use crate::schema_history::InMemorySchemaHistory;
use crate::source::Source;

/// How long a scenario waits for rows that were written.
const PATIENCE: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 10 });

/// What [`verify_source`] needs from the system under test.
#[async_trait]
pub trait SourceHarness: Send + Sync {
    /// A new source over the same data, as a restarted process would build it.
    fn source(&self) -> Box<dyn Source>;

    /// Write `rows` new rows and return a name for each, in commit order.
    async fn write(&mut self, rows: usize) -> Result<Vec<String>>;

    /// The name [`write`](Self::write) gave the row this event carries.
    fn name_of(&self, event: &Event) -> String;

    /// Tables to snapshot. Leave empty for a source that only streams.
    fn snapshot_tables(&self) -> Vec<String> {
        Vec::new()
    }
}

/// Run a source through the runtime and through the interruptions a pipeline meets.
///
/// Every scenario writes rows and requires each of them to arrive, in commit order. Repeated
/// rows are allowed, as at-least-once delivery allows them, except where a restart would
/// begin again from the start. The scenarios:
///
/// 1. rows written while the pipeline runs, with a usable envelope on every event;
/// 2. a pipeline that stopped before the first change, with rows written while it was down;
/// 3. a process that died with a batch delivered but not acknowledged;
/// 4. with [`snapshot_tables`](SourceHarness::snapshot_tables): a snapshot interrupted after
///    its first saved progress, with rows written since.
///
/// It cannot provoke what only your system can do: a lost connection, a truncated or rotated
/// log, a transaction larger than your buffer. Test those yourself. A cancelled poll needs no
/// test: the runtime opens the stream again from the checkpoint.
///
/// # Errors
///
/// Returns the first scenario that failed and the rows that were missing or out of order.
pub async fn verify_source(harness: &mut dyn SourceHarness) -> Result<()> {
    streams_rows(harness).await.map_err(scenario("streaming"))?;
    resumes_an_idle_start(harness)
        .await
        .map_err(scenario("restart before the first change"))?;
    redelivers_unacknowledged_rows(harness)
        .await
        .map_err(scenario("restart with an unacknowledged batch"))?;
    if !harness.snapshot_tables().is_empty() {
        resumes_a_snapshot(harness)
            .await
            .map_err(scenario("interrupted snapshot"))?;
    }
    Ok(())
}

fn scenario(name: &'static str) -> impl Fn(Error) -> Error {
    move |error| Error::StateError(format!("source conformance, {name}: {error}"))
}

async fn streams_rows(harness: &mut dyn SourceHarness) -> Result<()> {
    let store = InMemoryCheckpoint::default();
    let mut runtime = start(harness, &store, Vec::new()).await?;
    let written = harness.write(3).await?;
    let events = read(harness, &mut runtime, &written).await?;
    for event in &events {
        event.validate_or_error()?;
    }
    runtime.stop().await?;

    let mut restarted = start(harness, &store, Vec::new()).await?;
    let more = harness.write(1).await?;
    let events = read(harness, &mut restarted, &more).await?;
    if events
        .iter()
        .any(|event| harness.name_of(event) == written[0])
    {
        return Err(Error::StateError(format!(
            "row {} was acknowledged and delivered again after a restart: the resume position \
             does not advance",
            written[0]
        )));
    }
    restarted.stop().await.map(drop)
}

async fn resumes_an_idle_start(harness: &mut dyn SourceHarness) -> Result<()> {
    let store = InMemoryCheckpoint::default();
    let mut idle = start(harness, &store, Vec::new()).await?;
    let batch = idle.poll_event_batch().await?;
    idle.commit_ack(batch.ack_mode()).await?;
    idle.stop().await?;

    let written = harness.write(2).await?;
    let mut restarted = start(harness, &store, Vec::new()).await?;
    read(harness, &mut restarted, &written).await?;
    restarted.stop().await.map(drop)
}

async fn redelivers_unacknowledged_rows(harness: &mut dyn SourceHarness) -> Result<()> {
    let store = InMemoryCheckpoint::default();
    let mut doomed = start(harness, &store, Vec::new()).await?;
    let written = harness.write(4).await?;

    // One row a batch: the first is acknowledged, the second only delivered.
    let deadline = Instant::now() + PATIENCE;
    let mut acknowledged = None;
    let committed = loop {
        let batch = doomed.poll_event_batch().await?;
        let names: Vec<_> = batch.events().iter().map(|e| harness.name_of(e)).collect();
        match (names.is_empty(), acknowledged.take()) {
            (true, previous) => {
                acknowledged = previous;
                doomed.commit_ack(batch.ack_mode()).await?;
            }
            (false, None) => {
                doomed.commit_ack(batch.ack_mode()).await?;
                acknowledged = Some(names);
            }
            (false, Some(committed)) => break committed,
        }
        if Instant::now() > deadline {
            return Err(Error::StateError("fewer than two rows arrived".into()));
        }
    };
    drop(doomed);

    let owed: Vec<_> = written
        .iter()
        .filter(|name| !committed.contains(name))
        .cloned()
        .collect();
    let mut restarted = start(harness, &store, Vec::new()).await?;
    read(harness, &mut restarted, &owed).await?;
    restarted.stop().await.map(drop)
}

async fn resumes_a_snapshot(harness: &mut dyn SourceHarness) -> Result<()> {
    let store = InMemoryCheckpoint::default();
    let tables = harness.snapshot_tables();
    let mut expected = harness.write(5).await?;

    let mut doomed = start(harness, &store, tables.clone()).await?;
    let mut received = Vec::new();
    // Until the snapshot's own progress is durable: before that a restart takes it again.
    while store.load().await?.is_none() {
        let batch = doomed.poll_event_batch().await?;
        if batch.is_empty() {
            return Err(Error::StateError(
                "the snapshot ended without saving its progress".into(),
            ));
        }
        received.extend(batch.events().iter().map(|e| harness.name_of(e)));
        doomed.commit_ack(batch.ack_mode()).await?;
    }
    expected.extend(harness.write(2).await?);
    drop(doomed);

    let mut restarted = start(harness, &store, tables).await?;
    let deadline = Instant::now() + PATIENCE;
    while expected.iter().any(|name| !received.contains(name)) {
        if Instant::now() > deadline {
            return Err(missing(&expected, &received));
        }
        let batch = restarted.poll_event_batch().await?;
        received.extend(batch.events().iter().map(|e| harness.name_of(e)));
        restarted.commit_ack(batch.ack_mode()).await?;
    }
    restarted.stop().await.map(drop)
}

async fn start(
    harness: &dyn SourceHarness,
    store: &InMemoryCheckpoint,
    snapshot_tables: Vec<String>,
) -> Result<CdcRuntime> {
    // One event a batch, so that a scenario can stop between any two rows. The duplicate
    // window is off: it would hide a source that repeats itself.
    let options = RuntimeOptions::default()
        .with_max_event_bytes(1)
        .with_idempotency_disabled();
    let mut config = RuntimeConfig::new(
        RuntimeSourceConfig::Disabled,
        store.clone(),
        InMemorySchemaHistory::default(),
    )
    .with_options(options);
    if !snapshot_tables.is_empty() {
        config = config.with_snapshot_tables(snapshot_tables);
    }
    let mut runtime = CdcRuntime::new(config)?;
    runtime.register_source(harness.source());
    runtime.start().await?;
    Ok(runtime)
}

/// Poll and acknowledge until every row in `owed` arrived, and check their order.
async fn read(
    harness: &dyn SourceHarness,
    runtime: &mut CdcRuntime,
    owed: &[String],
) -> Result<Vec<Event>> {
    let deadline = Instant::now() + PATIENCE;
    let mut events = Vec::new();
    let mut names = Vec::new();
    while owed.iter().any(|name| !names.contains(name)) {
        if Instant::now() > deadline {
            return Err(missing(owed, &names));
        }
        let batch = runtime.poll_event_batch().await?;
        names.extend(batch.events().iter().map(|event| harness.name_of(event)));
        events.extend_from_slice(batch.events());
        runtime.commit_ack(batch.ack_mode()).await?;
    }
    let mut seen = HashSet::new();
    let order: Vec<_> = names
        .iter()
        .filter(|name| owed.contains(name) && seen.insert(*name))
        .collect();
    if !order.iter().copied().eq(owed) {
        return Err(Error::StateError(format!(
            "rows arrived out of commit order: wrote {owed:?}, received {order:?}"
        )));
    }
    Ok(events)
}

fn missing(owed: &[String], received: &[String]) -> Error {
    let lost: Vec<_> = owed
        .iter()
        .filter(|name| !received.contains(name))
        .collect();
    Error::StateError(format!(
        "rows {lost:?} were written and never arrived within {PATIENCE:?}"
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::checkpoint::GenericOffset;
    use crate::core::{Offset, Operation, SnapshotMetadata, SourceMetadata};
    use crate::source::{ConnectorCapabilities, SnapshotEnd, SnapshotHandle, StreamHandle};

    #[derive(Clone, Copy, PartialEq)]
    enum Defect {
        None,
        /// Ignores the checkpoint and starts at the head.
        ResumesAtHead,
        /// Ignores the checkpoint and starts at the beginning.
        ResumesAtStart,
        /// Does not say where the stream begins after a snapshot.
        SnapshotWithoutStart,
        Reorders,
    }

    #[derive(Clone)]
    struct Log {
        rows: Arc<Mutex<u64>>,
        defect: Defect,
        snapshots: bool,
    }

    struct Stream {
        log: Log,
        position: u64,
    }

    struct Snapshot {
        log: Log,
        cursor: u64,
        end: u64,
    }

    impl Log {
        fn head(&self) -> u64 {
            *self.rows.lock().unwrap()
        }

        fn event(op: Operation, id: u64) -> Event {
            Event::builder("rows", op)
                .source(SourceMetadata::new("log", id.to_string(), 1_700_000_000))
                .after(serde_json::json!({ "id": id }))
                .primary_key(["id"])
                .ts(1_700_000_000)
                .build()
        }
    }

    fn offset(position: u64) -> Box<dyn Offset> {
        Box::new(GenericOffset::new("log", position.to_string().into_bytes()))
    }

    #[async_trait]
    impl Source for Log {
        async fn start_stream(
            &mut self,
            resume_from: Option<&dyn Offset>,
        ) -> Result<Box<dyn StreamHandle>> {
            let position = match (resume_from, self.defect) {
                (None, _) | (_, Defect::ResumesAtHead) => self.head(),
                (_, Defect::ResumesAtStart) => 0,
                (Some(offset), _) => serde_json::from_slice(&offset.encode()?)?,
            };
            Ok(Box::new(Stream {
                log: self.clone(),
                position,
            }))
        }

        async fn start_snapshot(&mut self, _tables: &[&str]) -> Result<Box<dyn SnapshotHandle>> {
            Ok(Box::new(Snapshot {
                log: self.clone(),
                cursor: 0,
                end: self.head(),
            }))
        }

        async fn start_snapshot_from_checkpoint(
            &mut self,
            _tables: &[&str],
            resume_from: Option<&dyn Offset>,
        ) -> Result<Box<dyn SnapshotHandle>> {
            let payload = resume_from.expect("a checkpoint").encode()?;
            let (cursor, end) = serde_json::from_slice(&payload)?;
            Ok(Box::new(Snapshot {
                log: self.clone(),
                cursor,
                end,
            }))
        }

        fn source_type(&self) -> &str {
            "log"
        }

        fn capabilities(&self) -> ConnectorCapabilities {
            ConnectorCapabilities::none()
                .with_snapshot(true)
                .with_snapshot_checkpoint_resume(true)
                .with_handoff(true)
        }
    }

    #[async_trait]
    impl StreamHandle for Stream {
        async fn next_events(&mut self, _timeout_ms: u64) -> Result<Vec<Event>> {
            let from = self.position;
            let to = self.log.head();
            self.position = to;
            let mut events: Vec<_> = (from + 1..=to)
                .map(|id| Log::event(Operation::Insert, id))
                .collect();
            if self.log.defect == Defect::Reorders {
                events.reverse();
            }
            Ok(events)
        }

        fn position_offset(&self) -> Option<Box<dyn Offset>> {
            Some(offset(self.position))
        }
    }

    #[async_trait]
    impl SnapshotHandle for Snapshot {
        async fn next_chunk(&mut self, chunk_size: usize) -> Result<Vec<Event>> {
            let to = self.end.min(self.cursor + chunk_size.min(2) as u64);
            let events = (self.cursor + 1..=to)
                .map(|id| {
                    let mut event = Log::event(Operation::Read, id);
                    event.snapshot = Some(SnapshotMetadata::new("snapshot", 0, false));
                    event
                })
                .collect();
            self.cursor = to;
            Ok(events)
        }

        async fn checkpoint(
            &self,
            checkpoint: &mut dyn crate::checkpoint::Checkpoint,
            committed: u64,
        ) -> Result<()> {
            let payload = serde_json::to_vec(&(self.cursor, self.end))?;
            checkpoint
                .save(&GenericOffset::new("log_snapshot", payload), committed)
                .await
        }

        fn stream_start(&self) -> Option<Box<dyn Offset>> {
            (self.log.defect != Defect::SnapshotWithoutStart).then(|| offset(self.end))
        }

        async fn finish(&mut self) -> Result<SnapshotEnd> {
            Ok(SnapshotEnd { snapshot_end_ts: 0 })
        }
    }

    #[async_trait]
    impl SourceHarness for Log {
        fn source(&self) -> Box<dyn Source> {
            Box::new(self.clone())
        }

        async fn write(&mut self, rows: usize) -> Result<Vec<String>> {
            let mut head = self.rows.lock().unwrap();
            let first = *head + 1;
            *head += rows as u64;
            Ok((first..=*head).map(|id| id.to_string()).collect())
        }

        fn name_of(&self, event: &Event) -> String {
            event.after.as_ref().unwrap()["id"].to_string()
        }

        fn snapshot_tables(&self) -> Vec<String> {
            if self.snapshots {
                vec!["rows".into()]
            } else {
                Vec::new()
            }
        }
    }

    fn log(defect: Defect, snapshots: bool) -> Log {
        Log {
            rows: Arc::default(),
            defect,
            snapshots,
        }
    }

    #[tokio::test]
    async fn a_sound_source_passes_with_and_without_snapshots() {
        for snapshots in [false, true] {
            verify_source(&mut log(Defect::None, snapshots))
                .await
                .unwrap();
        }
    }

    /// Together, because two of them wait until the check runs out of patience.
    #[tokio::test]
    async fn each_planted_defect_is_named() {
        let cases = [
            (Defect::ResumesAtHead, "restart before the first change"),
            (Defect::ResumesAtStart, "does not advance"),
            (Defect::SnapshotWithoutStart, "interrupted snapshot"),
            (Defect::Reorders, "out of commit order"),
        ];
        let outcomes = cases.map(|(defect, expected)| async move {
            let error = verify_source(&mut log(defect, true))
                .await
                .expect_err(expected)
                .to_string();
            assert!(error.contains(expected), "expected {expected}: {error}");
        });
        futures_util::future::join_all(outcomes).await;
    }
}
