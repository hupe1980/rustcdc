//! OpenLineage: which source tables flow to which destinations, reported as it happens.
//!
//! Nothing here is on the commit path. The delivery path records flows into a per-batch
//! [`BatchFlows`]; after the batch is committed, [`Lineage::observe`] folds them into the
//! tracker and wakes a background task that sends at most one RUNNING event per interval
//! through a [`rustlineage::Client`], whose bounded queue drops rather than waits. A lineage
//! backend that is slow, down or refusing costs counted events, never a batch.

mod datasets;
pub(crate) use datasets::source_identity;
mod event;
pub(crate) mod tracker;

use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use jiff::Timestamp;
use rustlineage::{Client, Destination, EventType, Job, Prepared};
use serde_json::{Value, json};
use tokio::sync::Notify;
use uuid::Uuid;

use crate::config::schema::AppConfig;
use crate::error::AppError;

pub(crate) use tracker::{BatchFlows, Origin};

/// How long shutdown waits for queued lineage events to reach the backend.
const SHUTDOWN_DRAIN: Duration = Duration::from_secs(5);

/// The `producer` on every event: what wrote it, at which version.
const PRODUCER: &str = concat!(
    env!("CARGO_PKG_REPOSITORY"),
    "/tree/v",
    env!("CARGO_PKG_VERSION")
);

/// The run's lineage reporter. Cheap to clone; clones share one run.
#[derive(Clone)]
pub struct Lineage {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for Lineage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lineage")
            .field("run_id", &self.inner.run_id)
            .field("job", &self.inner.job.name)
            .finish_non_exhaustive()
    }
}

struct Inner {
    client: Client,
    run_id: Uuid,
    job: Job,
    interval: Duration,
    drain: Duration,
    tracker: Mutex<tracker::Tracker>,
    /// Fan-out child chains, for naming a chained child's outputs on the delivery path.
    child_chains: Arc<datasets::ChildChains>,
    changed: Arc<Notify>,
    phase: Mutex<Phase>,
    /// The tracker revision the last event carried.
    sent_revision: Mutex<u64>,
    /// What the backend was last sent, for `GET /lineage`.
    last_event: Mutex<Option<rustlineage::Event>>,
}

enum Phase {
    Pending,
    Running(tokio::task::JoinHandle<()>),
    Finished,
}

/// Delivery counters and tracker size, for `/metrics`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LineageStats {
    pub sent: u64,
    pub failed: u64,
    pub dropped: u64,
    pub flows: u64,
    pub flows_refused: u64,
}

fn config_error(message: String) -> AppError {
    crate::error::ConfigError::Invalid(message).into()
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Lineage {
    /// The reporter `[lineage]` asks for, or `None` when the section is absent.
    ///
    /// With `url` the client sends there; without it the client is configured the way every
    /// OpenLineage client is (`openlineage.yml`, `OPENLINEAGE_*`, else standard error), and
    /// what that chose is checked here, since the loader could not see it.
    pub fn from_config(config: &AppConfig) -> Result<Option<Self>, AppError> {
        let Some(lineage) = &config.lineage else {
            return Ok(None);
        };
        let client = match &lineage.url {
            Some(url) => {
                let mut builder = Client::builder().url(url);
                if let Some(api_key) = &lineage.api_key {
                    let key = api_key.resolve().map_err(|e| {
                        config_error(format!("lineage.api_key could not be resolved: {e}"))
                    })?;
                    builder = builder.api_key(rustlineage::SecretString::from(key));
                }
                builder.build()
            }
            None => Client::from_env(),
        }
        .map_err(|e| config_error(format!("lineage: {e}")))?;
        check_destination(config, &client)?;
        Self::with_client(config, client, Duration::from_secs(lineage.interval_secs)).map(Some)
    }

    pub(crate) fn with_client(
        config: &AppConfig,
        client: Client,
        interval: Duration,
    ) -> Result<Self, AppError> {
        let lineage = config
            .lineage
            .as_ref()
            .ok_or_else(|| config_error("lineage is not configured".into()))?;
        let naming =
            datasets::Naming::new(config).map_err(|e| config_error(format!("lineage: {e}")))?;
        let child_chains = naming.child_chains();
        Ok(Self {
            inner: Arc::new(Inner {
                child_chains,
                client,
                run_id: Uuid::now_v7(),
                job: event::job(lineage),
                interval,
                drain: SHUTDOWN_DRAIN,
                tracker: Mutex::new(tracker::Tracker::new(naming)),
                changed: Arc::new(Notify::new()),
                phase: Mutex::new(Phase::Pending),
                sent_revision: Mutex::new(0),
                last_event: Mutex::new(None),
            }),
        })
    }

    /// Bound shutdown's drain, so a test of a backend that never answers is not 5 s long.
    #[cfg(test)]
    pub(crate) fn drain_within(mut self, drain: Duration) -> Self {
        Arc::get_mut(&mut self.inner).expect("not yet shared").drain = drain;
        self
    }

    /// The pipeline is running: send START and begin reporting changes.
    pub fn start(&self) {
        let mut phase = lock(&self.inner.phase);
        if !matches!(*phase, Phase::Pending) {
            return;
        }
        self.inner.emit(EventType::Start, None);
        let emitter = tokio::spawn(emit_changes(
            Arc::downgrade(&self.inner),
            Arc::clone(&self.inner.changed),
            self.inner.interval,
        ));
        *phase = Phase::Running(emitter);
    }

    /// Fold a committed batch's flows in. Never waits on the backend and never fails.
    pub(crate) fn observe(&self, flows: BatchFlows) {
        if flows.is_empty() {
            return;
        }
        let changed = lock(&self.inner.tracker).merge(flows, Timestamp::now());
        if changed {
            self.inner.changed.notify_one();
        }
    }

    /// The pipeline stopped: send COMPLETE, or FAIL with `error`, and drain the queue.
    ///
    /// Bounded by [`SHUTDOWN_DRAIN`]; what is still queued then is lost and logged.
    pub async fn finish(&self, reason: &str, error: Option<&str>) {
        let previous = std::mem::replace(&mut *lock(&self.inner.phase), Phase::Finished);
        match previous {
            Phase::Running(emitter) => {
                emitter.abort();
                match error {
                    None => self.inner.emit(EventType::Complete, None),
                    Some(error) => {
                        let message = event::failure_message(reason, error);
                        self.inner.emit(EventType::Fail, Some(&message));
                    }
                }
            }
            // No run was started, so there is none to end.
            Phase::Pending => {}
            Phase::Finished => return,
        }
        let report = self.inner.client.shutdown(self.inner.drain).await;
        if !report.is_complete() {
            tracing::warn!(
                pending = report.pending,
                "lineage events still queued at shutdown were not delivered"
            );
        }
    }

    /// What each chained fan-out child behind `target` makes of `event`; empty when no
    /// child of the configuration has its own transforms.
    pub(crate) fn child_outcomes(
        &self,
        target: rustcdc::RouteTarget,
        event: &rustcdc::Event,
    ) -> datasets::ChildOutcomes {
        if self.inner.child_chains.is_empty() {
            return Vec::new();
        }
        self.inner.child_chains.outcomes(target, event)
    }

    pub fn stats(&self) -> LineageStats {
        let delivery = self.inner.client.stats();
        let tracker = lock(&self.inner.tracker);
        LineageStats {
            sent: delivery.sent,
            failed: delivery.failed,
            dropped: delivery.dropped,
            flows: tracker.flows.len() as u64,
            flows_refused: tracker.refused,
        }
    }

    /// The `GET /lineage` body: the event last sent and every flow seen.
    pub fn snapshot(&self) -> Value {
        let stats = self.stats();
        let event = lock(&self.inner.last_event).clone();
        let tracker = lock(&self.inner.tracker);
        let flows: Vec<Value> = tracker
            .flows
            .iter()
            .map(|(key, state)| {
                let columns = state.columns.identity().and_then(|shape| {
                    shape
                        .columns()
                        .map(|columns| columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>())
                });
                json!({
                    "source": key.input,
                    "destination": key.output,
                    "columns": columns,
                    "column_lineage": state.columns.as_str(),
                    "first_seen_at": state.first_seen.to_string(),
                    "last_seen_at": state.last_seen.to_string(),
                })
            })
            .collect();
        json!({
            "enabled": true,
            "job": { "namespace": self.inner.job.namespace, "name": self.inner.job.name },
            "run_id": self.inner.run_id,
            "destination": self.inner.client.destination().to_string(),
            "configured_by": self.inner.client.source().to_string(),
            "event": event,
            "flows": flows,
            "delivery": { "sent": stats.sent, "failed": stats.failed, "dropped": stats.dropped },
            "flows_refused": stats.flows_refused,
        })
    }
}

impl Inner {
    /// Build the snapshot event and queue it. Never waits.
    fn emit(&self, event_type: EventType, failure: Option<&str>) {
        let event = {
            let tracker = lock(&self.tracker);
            *lock(&self.sent_revision) = tracker.revision;
            event::run_event(event_type, self.run_id, &self.job, &tracker, failure)
                .with_producer(PRODUCER)
        };
        // Prepared here, so the event `GET /lineage` serves and the console copies is the one
        // sent, configured tags and all; sending a prepared event changes nothing in it.
        let event = match self.client.prepare(event) {
            Ok(Prepared::Ready(event)) => event,
            Ok(Prepared::Skipped(why)) => {
                tracing::debug!(reason = %why, "lineage event not sent");
                return;
            }
            Ok(_) => return,
            Err(e) => {
                tracing::warn!(error = %e, "lineage event not valid, not sent");
                return;
            }
        };
        *lock(&self.last_event) = Some(event.clone());
        match self.client.spawn_emit(event) {
            Ok(()) => {}
            // Counted by the client and logged there with backoff.
            Err(rustlineage::Error::QueueFull) => {}
            Err(e) => tracing::warn!(error = %e, "lineage event not queued"),
        }
    }

    fn has_unsent_changes(&self) -> bool {
        lock(&self.tracker).revision != *lock(&self.sent_revision)
    }
}

/// Refuse at startup what the loader could not see: a transport from `openlineage.yml` or
/// `OPENLINEAGE_*` that sends without TLS to a remote host, and one that writes to the
/// standard output a stdout sink writes change events to. `url` is checked at load.
fn check_destination(config: &AppConfig, client: &Client) -> Result<(), AppError> {
    let Some(lineage) = &config.lineage else {
        return Ok(());
    };
    let destination = client.destination();
    let configured_by = client.source();
    if lineage.url.is_none() && destination.plaintext() && !lineage.allow_insecure {
        return Err(config_error(format!(
            "lineage events would go to {destination} without TLS, as configured by \
             {configured_by}: they name every captured table, column and the database host. \
             Use TLS, or set lineage.allow_insecure = true"
        )));
    }
    let sinks = std::iter::once(&config.sink).chain(config.sinks.iter().map(|named| &named.sink));
    if is_stdout(&destination) && sinks.into_iter().any(sink_writes_stdout) {
        return Err(config_error(format!(
            "lineage events would go to {destination}, as configured by {configured_by}: the \
             standard output the stdout sink writes change events to. Send them elsewhere"
        )));
    }
    Ok(())
}

fn is_stdout(destination: &Destination) -> bool {
    match destination {
        Destination::File { path } => {
            matches!(
                path.to_str(),
                Some("/dev/stdout" | "/dev/fd/1" | "/proc/self/fd/1")
            )
        }
        Destination::Composite(children) => children.iter().any(is_stdout),
        _ => false,
    }
}

fn sink_writes_stdout(sink: &crate::config::schema::SinkConfig) -> bool {
    use crate::config::schema::SinkConfig;
    match sink {
        SinkConfig::Stdout(_) => true,
        SinkConfig::Fan(fan) => fan
            .sinks
            .iter()
            .any(|child| sink_writes_stdout(&child.sink)),
        _ => false,
    }
}

/// Sends RUNNING after a change, at most once per `interval`. Holds the run weakly, so a
/// dropped reporter ends it.
async fn emit_changes(run: Weak<Inner>, changed: Arc<Notify>, interval: Duration) {
    let mut last_sent = tokio::time::Instant::now();
    loop {
        changed.notified().await;
        tokio::time::sleep_until(last_sent + interval).await;
        let Some(run) = run.upgrade() else {
            return;
        };
        if run.has_unsent_changes() {
            run.emit(EventType::Running, None);
            last_sent = tokio::time::Instant::now();
        }
    }
}

/// A configuration through the real loader: a local PostgreSQL source, `body` for the rest.
#[cfg(test)]
pub(crate) fn test_config(body: &str) -> AppConfig {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("cdc.toml");
    std::fs::write(
        &path,
        format!(
            r#"
api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "app"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"

[source.postgres.transport]
mode = "plaintext"

[state]
dir = "{}"

{body}
"#,
            dir.path().join("state").display()
        ),
    )
    .expect("write config");
    crate::config::load(&path).expect("config loads")
}

/// A reporter for `config` whose events land in the returned recorder.
#[cfg(test)]
pub(crate) fn recording(config: &AppConfig) -> (Lineage, rustlineage::testing::Recorder) {
    let (client, recorder) = rustlineage::testing::client();
    let lineage = Lineage::with_client(config, client, Duration::from_millis(10))
        .expect("builds")
        .drain_within(Duration::from_millis(200));
    (lineage, recorder)
}

#[cfg(test)]
mod tests {
    use super::tracker::tests::{event, shape};
    use super::*;
    use rustcdc::RouteTarget;
    use rustlineage::testing::Recorder;

    fn config() -> AppConfig {
        test_config(
            r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "${schema}.${table}"

[lineage]
job = "orders-cdc"
description = "Orders from the shop database"
owners = ["team:payments"]
tags = { tier = "gold" }
"#,
        )
    }

    fn lineage(interval: Duration) -> (Lineage, Recorder) {
        let (client, recorder) = rustlineage::testing::client();
        let lineage = Lineage::with_client(&config(), client, interval).expect("builds");
        (lineage, recorder)
    }

    fn flows(tables: &[&str]) -> BatchFlows {
        let mut batch = BatchFlows::default();
        for table in tables {
            let shape = shape(table, &["id", "total"]);
            let event = event(table, Some(shape.clone()));
            batch.record(
                Origin::of(&event),
                RouteTarget::Default,
                &event,
                Some(&shape),
            );
        }
        batch
    }

    fn types(recorder: &Recorder) -> Vec<String> {
        recorder
            .events()
            .iter()
            .filter_map(|e| e.as_run().map(|r| r.event_type.as_str().to_string()))
            .collect()
    }

    #[tokio::test]
    async fn emits_start_running_complete() {
        let (lineage, recorder) = lineage(Duration::from_millis(20));
        lineage.start();
        lineage.observe(flows(&["orders", "customers"]));
        tokio::time::sleep(Duration::from_millis(100)).await;
        lineage.finish("clean_stop", None).await;

        assert_eq!(types(&recorder), ["START", "RUNNING", "COMPLETE"]);
        recorder.assert_valid();
        let events = recorder.events();
        let complete = events.last().and_then(|e| e.as_run()).expect("run event");
        assert_eq!(complete.inputs.len(), 2);
        assert_eq!(complete.outputs.len(), 2);
        assert_eq!(complete.inputs[0].namespace, "postgres://localhost:5432");
        assert!(
            complete
                .producer
                .starts_with("https://github.com/hupe1980/rustcdc/tree/v"),
            "{}",
            complete.producer
        );
        assert!(complete.job.facets.contains_key("jobType"));
        assert!(complete.job.facets.contains_key("ownership"));
        assert!(complete.run.facets.contains_key("processing_engine"));
        assert!(complete.outputs[0].facets.contains_key("columnLineage"));
        assert_eq!(lineage.stats().flows, 2);
    }

    #[tokio::test]
    async fn running_events_are_coalesced_and_complete() {
        let (lineage, recorder) = lineage(Duration::from_millis(200));
        lineage.start();
        // Three changes inside one interval: one RUNNING, carrying all three.
        lineage.observe(flows(&["a"]));
        lineage.observe(flows(&["b"]));
        lineage.observe(flows(&["c"]));
        // Repeats change nothing, so they send nothing.
        lineage.observe(flows(&["a"]));
        tokio::time::sleep(Duration::from_millis(500)).await;
        lineage.finish("clean_stop", None).await;

        assert_eq!(types(&recorder), ["START", "RUNNING", "COMPLETE"]);
        let events = recorder.events();
        let running = events[1].as_run().expect("run event");
        assert_eq!(running.inputs.len(), 3, "a complete snapshot, not a delta");
        recorder.assert_valid();
    }

    #[tokio::test]
    async fn fail_reports_the_scrubbed_error() {
        let (lineage, recorder) = lineage(Duration::from_millis(20));
        lineage.start();
        lineage
            .finish(
                "runtime_poll_error",
                Some("connect postgres://cdc:hunter2@db:5432/app refused"),
            )
            .await;
        assert_eq!(types(&recorder), ["START", "FAIL"]);
        let events = recorder.events();
        let fail = events[1].as_run().expect("run event");
        let message = fail
            .run
            .facets
            .get_raw("errorMessage")
            .expect("facet")
            .to_string();
        assert!(message.contains("runtime_poll_error: connect postgres://"));
        assert!(!message.contains("hunter2"));
        recorder.assert_valid();
    }

    #[tokio::test]
    async fn a_run_never_started_sends_nothing() {
        let (lineage, recorder) = lineage(Duration::from_millis(20));
        lineage.finish("startup_error", Some("boom")).await;
        assert!(recorder.events().is_empty());
    }

    /// A client as `openlineage.yml` at a path configures it, without touching the process
    /// environment.
    fn configured_by_file(yaml: &str) -> (tempfile::TempDir, Client) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("openlineage.yml");
        std::fs::write(&path, yaml).expect("write openlineage.yml");
        let client = Client::from_file(&path).expect("client from file");
        (dir, client)
    }

    const KAFKA_SINK: &str =
        "[sink]\ntype = \"kafka\"\nbrokers = \"localhost:9092\"\ntopic = \"cdc\"\n";

    /// The loader checks `url`; a transport from `openlineage.yml` is checked at startup,
    /// with the same rule and the same escape hatch.
    #[test]
    fn a_plaintext_transport_from_the_environment_is_refused_unless_allowed() {
        let (_dir, client) =
            configured_by_file("transport:\n  type: http\n  url: http://marquez.internal:5000\n");
        let config = test_config(&format!("{KAFKA_SINK}\n[lineage]\njob = \"j\"\n"));
        let error = check_destination(&config, &client)
            .expect_err("plaintext to a remote host")
            .to_string();
        assert!(error.contains("without TLS"), "{error}");
        assert!(
            error.contains("openlineage.yml"),
            "names where it was configured: {error}"
        );
        assert!(error.contains("lineage.allow_insecure"), "{error}");

        let allowed = test_config(&format!(
            "{KAFKA_SINK}\n[lineage]\njob = \"j\"\nallow_insecure = true\n"
        ));
        check_destination(&allowed, &client).expect("allowed explicitly");

        let (_dir, local) =
            configured_by_file("transport:\n  type: http\n  url: http://[::1]:5000\n");
        check_destination(&config, &local).expect("loopback is not plaintext on the wire");
    }

    /// The console fallback writes to standard error; a file transport at `/dev/stdout`
    /// would interleave lineage with a stdout sink's change events.
    #[test]
    fn a_transport_writing_to_stdout_is_refused_beside_a_stdout_sink() {
        let (_dir, client) =
            configured_by_file("transport:\n  type: file\n  log_file_path: /dev/stdout\n");
        let stdout = test_config("[sink]\ntype = \"stdout\"\n\n[lineage]\njob = \"j\"\n");
        let error = check_destination(&stdout, &client)
            .expect_err("lineage into the change stream")
            .to_string();
        assert!(error.contains("stdout sink"), "{error}");

        let fanned = test_config(
            "[sink]\ntype = \"fan_out\"\n\n[[sink.sinks]]\ntype = \"stdout\"\n\n[lineage]\njob = \"j\"\n",
        );
        check_destination(&fanned, &client).expect_err("a stdout child counts");

        let kafka = test_config(&format!("{KAFKA_SINK}\n[lineage]\njob = \"j\"\n"));
        check_destination(&kafka, &client).expect("no stdout sink to collide with");

        let (_dir, console) = configured_by_file("transport:\n  type: console\n");
        check_destination(&stdout, &console).expect("the console is standard error");
    }

    /// `GET /lineage` serves the event as the client prepared it, not as rustcdc built it:
    /// the client's own run tag is on it, and so is where events go.
    #[tokio::test]
    async fn the_served_event_is_the_prepared_one() {
        let (lineage, recorder) = lineage(Duration::from_millis(20));
        lineage.start();
        let served = lineage.snapshot();
        let tags = served["event"]["run"]["facets"]["tags"]["tags"]
            .as_array()
            .unwrap_or_else(|| panic!("run tags on the served event: {served}"));
        assert!(
            tags.iter()
                .any(|tag| tag["key"] == "openlineage_client_version"),
            "{tags:?}"
        );
        assert!(served["destination"].is_string(), "{served}");
        assert!(served["configured_by"].is_string(), "{served}");
        lineage.finish("clean_stop", None).await;
        let sent = serde_json::to_value(&recorder.events()[0]).expect("json");
        assert_eq!(sent, served["event"], "served and sent differ");
    }
}
