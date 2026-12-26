mod auth;
mod health;
pub use health::SlotStatus;
mod notify;
mod openapi;
mod probes;
mod prometheus;
mod rate_limit;
mod routes;
pub use routes::router;
mod signal_ingress;
mod signal_ledger;
mod signals;
mod tls;
#[cfg(feature = "ui")]
mod ui;

// The probe handlers live in `probes` but are referenced unqualified by `router()`
// and by the test modules, which is how they were written when they sat in this file.
use probes::{healthz, livez, readyz};

use auth::{AdminScope, AuthState, rate_limited_response, unauthorized_response};

use axum::{
    Json,
    extract::{ConnectInfo, State},
    http::HeaderMap,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use dashmap::DashMap;
use ed25519_dalek::{Signer, SigningKey};
use futures::FutureExt as _;
use jiff::Timestamp;
use krafka::Record;
use krafka::producer::{Acks, Producer};
use notify::*;
use prometheus::*;
use rate_limit::{AbuseLimitScope, AdminAbuseGuard, RATE_LIMIT_STALE_CLIENT_TTL};
use rustcdc::core::StallCause;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use signals::*;
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock, mpsc};
use tower_http::timeout::TimeoutLayer;

use crate::config::{
    AppConfig, schema::AdminNotificationKafkaConfig, schema::AdminProbeAuthMode,
    schema::AdminTlsConfig,
};
use crate::error::AppError;
use crate::redaction::redact_secrets;
use crate::runtime::metrics::RuntimeMetricsSnapshot;

// ─────────────────────────────────────────────────────────────────────────────
// Shared state that the main event loop writes and the admin handlers read.
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstanceState {
    Starting,
    Running,
    Stopping,
    Stopped,
    Error,
}

/// Admin API latency bounds in **microseconds**, exported as seconds.
///
/// A `/readyz` handler returns in tens of microseconds; millisecond bounds would put every
/// request in the first bucket and hide a probe 100x slower.
const ADMIN_API_LATENCY_HISTOGRAM_BUCKETS_US: [u64; 10] = [
    100, 500, 1_000, 5_000, 10_000, 50_000, 100_000, 500_000, 1_000_000, 5_000_000,
];

#[derive(Debug, Clone, Serialize)]
pub struct AdminStateData {
    pub state: InstanceState,
    #[serde(with = "crate::rfc3339::serde_auto_si")]
    pub started_at: Timestamp,
    #[serde(with = "crate::rfc3339::serde_auto_si::option")]
    pub first_ready_at: Option<Timestamp>,
    #[serde(with = "crate::rfc3339::serde_auto_si::option")]
    pub first_checkpoint_advanced_at: Option<Timestamp>,
    #[serde(with = "crate::rfc3339::serde_auto_si::option")]
    pub last_batch_at: Option<Timestamp>,
    pub events_processed: u64,
    pub batches_processed: u64,
    pub readiness_checks_total: u64,
    pub readiness_ready_total: u64,
    pub last_admin_api_latency_us: Option<u64>,
    /// Admin API requests per latency bucket, each counted in the first bucket that holds it;
    /// the renderer accumulates. Bounds: `ADMIN_API_LATENCY_HISTOGRAM_BUCKETS_US`.
    pub admin_api_latency_us_buckets: [u64; ADMIN_API_LATENCY_HISTOGRAM_BUCKETS_US.len()],
    pub admin_api_latency_us_sum: f64,
    pub admin_api_latency_us_count: u64,
    pub checkpoint_age_seconds: Option<f64>,
    pub restart_recovery_seconds: Option<f64>,
    /// Consecutive source poll errors currently accumulated.
    ///
    /// Reset to zero on every successful batch.  The `/readyz` endpoint returns
    /// `503 Service Unavailable` when this counter reaches
    /// `READYZ_SOURCE_CONSECUTIVE_ERROR_THRESHOLD` so that Kubernetes stops
    /// routing traffic to a pod that cannot read from the source database.
    pub source_consecutive_errors: u64,
    /// Instant at which `source_consecutive_errors` first reached
    /// `READYZ_SOURCE_CONSECUTIVE_ERROR_THRESHOLD`.  Reset when errors clear.
    /// Used by `/livez` to detect pipelines stuck in indefinite backoff.
    #[serde(skip)]
    pub degraded_since: Option<std::time::Instant>,
    /// The runtime's latest health verdict, as its stable label.
    ///
    /// Kept structured rather than only rendered into `runtime_metrics`: the probes below
    /// have to *act* on this, and a Prometheus text blob is not something to parse in a
    /// liveness handler.
    pub health_verdict: Option<String>,
    /// Which signal produced a `stalled` verdict, or `None` for any other verdict.
    pub health_stall_cause: Option<String>,
    /// Instant at which the runtime first reported the *current* stall.
    ///
    /// Reset whenever the verdict or its cause changes, so the elapsed time below always
    /// describes one continuous condition rather than an accumulation of unrelated ones.
    #[serde(skip)]
    pub stalled_since: Option<std::time::Instant>,
    /// Transactions the source is streaming before their commit, from the last poll.
    pub streamed_transactions: Option<rustcdc::StreamedTransactions>,
    /// The source's replication slot, from its last sample; `None` for a source without one.
    pub replication_slot: Option<SlotStatus>,
    pub admin_rate_limited_readyz_total: u64,
    pub admin_rate_limited_status_total: u64,
    pub admin_rate_limited_metrics_total: u64,
    pub last_terminal_reason_code: Option<String>,
    /// Records of the Kafka signal channel that were not a usable signal.
    pub signal_ingress_rejections_total: u64,
    /// On-demand snapshot requests the runtime refused, for any reason.
    pub snapshot_requests_refused_total: u64,
    /// Tables the runtime actually enqueued across all accepted requests.
    ///
    /// Not the same as the request count: one request carries many tables, and a table
    /// already in progress is a no-op that the runtime does not re-enqueue.
    pub snapshot_tables_enqueued_total: u64,
    /// Whether this pipeline can service an on-demand snapshot at all.
    ///
    /// Reported so an operator can find out *before* firing a signal rather than by
    /// reading an `ABORTED` notification afterwards — the request is asynchronous, so the
    /// `POST` answers `STARTED` either way. It is `false` for any pipeline with no
    /// `[incremental_snapshot]` section.
    pub snapshot_requests_available: bool,
    pub notification_log_enabled: bool,
    pub notification_kafka_enabled: bool,
    pub notification_channel_emitted_total: HashMap<String, u64>,
    pub notification_channel_emit_failures_total: HashMap<String, u64>,
    pub audit_entries_total: u64,
    pub audit_recent_entries: Vec<AuditTrailEntry>,
    /// Signal actions that panicked and were recovered.
    pub signal_worker_panics_total: u64,
    /// Ed25519 signing key loaded from `CDC_AUDIT_SIGNING_KEY_HEX` at startup.
    #[serde(skip)]
    pub(crate) audit_signing_key: Option<ed25519_dalek::SigningKey>,
    /// Whether source IPs are pseudonymised before signing (mirrors `AdminConfig::audit_ip_pseudonymise`).
    pub audit_ip_pseudonymise: bool,
    /// 16-byte pseudonymisation salt for audit trail IPs (never serialised or logged).
    #[serde(skip)]
    pub(crate) audit_ip_salt: [u8; 16],
    /// Pre-rendered Prometheus runtime-metrics text, rebuilt only when the
    /// batch generation counter advances. Skips re-allocation on
    /// admin scrapes that arrive between batch completions.
    #[serde(skip_serializing)]
    pub(crate) runtime_metrics: String,
    /// Generation counter incremented by `record_batch`; matches
    /// `runtime_metrics_generation` when the cached string is current.
    #[serde(skip)]
    pub(crate) runtime_metrics_generation: u64,
    /// Sanitised (secret-redacted) config JSON.
    pub config_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditTrailEntry {
    pub sequence: u64,
    #[serde(with = "crate::rfc3339::serde_auto_si")]
    pub at: Timestamp,
    pub action: String,
    pub result: String,
    pub detail: String,
    pub actor_source_ip: Option<String>,
    pub actor_token_id: Option<String>,
    pub prev_hash_hex: String,
    pub entry_hash_hex: String,
    /// Ed25519 signature over the canonical pipe-delimited entry string,
    /// present only when `CDC_AUDIT_SIGNING_KEY_HEX` is set at startup.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ed25519_signature_hex: Option<String>,
}

const AUDIT_TRAIL_MAX_ENTRIES: usize = 512;
/// Maximum byte length for the `detail` field of an audit trail entry.
///
/// Prevents a write-scope token holder from inflating the in-memory ring buffer
/// by submitting signals with arbitrarily long `message` payloads.
/// At 512 entries × 4 KiB per detail the ring buffer is bounded to ~2 MiB.
const AUDIT_DETAIL_MAX_BYTES: usize = 4096;
const SIGNAL_ACTION_QUEUE_CAPACITY: usize = 128;

/// The largest signal, over HTTP and from Kafka.
const SIGNAL_MAX_BYTES: usize = 1024 * 1024;

/// Number of consecutive source poll errors that must accumulate before `/readyz`
/// returns `503 Service Unavailable`.
///
/// Chosen to be low enough that Kubernetes' default liveness/readiness poll
/// interval (10 s) causes a pod to be removed from the load balancer well
/// before the circuit breaker escalation threshold (default 10).
const READYZ_SOURCE_CONSECUTIVE_ERROR_THRESHOLD: u64 = 3;

/// Non-blocking, async-safe append-only log writer.
///
/// Writes are serialised through a dedicated Tokio task that owns the
/// underlying `tokio::fs::File`, so callers on the hot path (async handlers)
/// never block a worker thread on filesystem I/O.
#[derive(Debug)]
struct AuditLogWriter {
    path: PathBuf,
    tx: tokio::sync::mpsc::Sender<Vec<u8>>,
    drop_counter: Arc<std::sync::atomic::AtomicU64>,
}

/// How long a signal waits for the event loop to apply it.
///
/// The loop applies commands between polls, so an answer normally takes one poll and one
/// delivery. The limit lets a blocked pipeline answer `ABORTED` instead of nothing.
const SNAPSHOT_REQUEST_TIMEOUT: Duration = Duration::from_secs(25);

impl AdminStateData {
    /// Latch the runtime's verdict, tracking how long the *current* stall has lasted.
    ///
    /// `stalled_since` restarts whenever the verdict or its cause changes, because the
    /// probes below ask "has this one condition persisted?" — not "how long has something
    /// been wrong?". A pipeline flapping between two different stalls is a different
    /// situation from one wedged in a single state, and only the second is a restart
    /// candidate.
    fn record_health_verdict(&mut self, health: &rustcdc::core::HealthVerdict) {
        let verdict = health.as_str();
        let cause = health.stall_cause().map(|cause| cause.as_str());

        let unchanged = self.health_verdict.as_deref() == Some(verdict)
            && self.health_stall_cause.as_deref() == cause;
        if !unchanged {
            self.stalled_since = cause.map(|_| std::time::Instant::now());
        }

        self.health_verdict = Some(verdict.to_owned());
        self.health_stall_cause = cause.map(str::to_owned);
    }

    /// How long the current stall has lasted, or `None` when not stalled.
    fn stalled_for(&self) -> Option<Duration> {
        self.stalled_since.map(|since| since.elapsed())
    }
}

impl AuditLogWriter {
    /// Capacity of the bounded write channel.
    /// At ~1 KB/entry this allows ~8 MiB of queued entries before drops begin.
    const CHANNEL_CAPACITY: usize = 8_192;

    fn open(path: &Path, config_field: &str) -> Result<Self, AppError> {
        // Open synchronously to surface permission / path errors immediately.
        let std_file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|e| {
                AppError::Other(format!(
                    "failed to open {config_field} {}: {e}",
                    path.display()
                ))
            })?;

        // Promote to async file and hand off to a dedicated writer task.
        // Bounded channel (8 192 entries) provides backpressure: when the
        // writer task falls behind under filesystem pressure, excess entries
        // are counted and dropped rather than causing unbounded heap growth.
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<u8>>(Self::CHANNEL_CAPACITY);
        let drop_counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let display_path = path.display().to_string();

        tokio::spawn(async move {
            use tokio::io::AsyncWriteExt as _;
            let mut file = tokio::fs::File::from_std(std_file);
            while let Some(bytes) = rx.recv().await {
                if let Err(e) = file.write_all(&bytes).await {
                    tracing::error!(
                        path = %display_path,
                        error = %e,
                        "audit log write failed"
                    );
                } else if let Err(e) = file.sync_data().await {
                    tracing::error!(
                        path = %display_path,
                        error = %e,
                        "audit log sync_data failed"
                    );
                }
            }
        });

        Ok(Self {
            path: path.to_path_buf(),
            tx,
            drop_counter,
        })
    }

    fn append_entry(&self, entry: &AuditTrailEntry) -> Result<(), AppError> {
        self.append_json_value(entry, "audit entry")
    }

    fn append_json_value<T: Serialize>(
        &self,
        value: &T,
        value_label: &str,
    ) -> Result<(), AppError> {
        let mut line = serde_json::to_vec(value)
            .map_err(|e| AppError::Other(format!("failed to serialize {value_label}: {e}")))?;
        line.push(b'\n');

        // `try_send`, so that a slow disk never stalls the caller.
        match self.tx.try_send(line) {
            Ok(()) => Ok(()),
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                self.drop_counter
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Err(AppError::Other(format!(
                    "{value_label} dropped: writing {} does not keep up",
                    self.path.display()
                )))
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                Err(AppError::Other(format!(
                    "audit log writer task has exited for {}",
                    self.path.display()
                )))
            }
        }
    }
}

#[derive(Clone)]
pub struct AdminState {
    pub data: Arc<RwLock<AdminStateData>>,
    abuse_guard: Arc<AdminAbuseGuard>,
    readiness_auth_mode: AdminProbeAuthMode,
    auth_state: Arc<AuthState>,
    audit_log: Option<Arc<AuditLogWriter>>,
    notification_log: Option<Arc<AuditLogWriter>>,
    notification_kafka: Option<Arc<KafkaNotificationPublisher>>,
    signal_action_tx: mpsc::Sender<SignalActionEnvelope>,
    /// The runtime's control handle, installed once the runtime exists.
    ///
    /// A `OnceLock` rather than a constructor argument because `AdminState` is built
    /// before `CdcRuntime` — the admin server must be answering `/healthz` while the
    /// source connection is still being established. Absent means "this process cannot
    /// snapshot", which any pipeline without `[incremental_snapshot]` legitimately is,
    /// and which the signal path reports rather than papers over.
    ///
    /// Every control operation on `CdcRuntime` takes `&mut self` and the event loop owns
    /// that borrow for its lifetime, so reaching the runtime from a handler needs a
    /// bridge. `RuntimeControl` is that bridge, defined upstream where the invariants
    /// live rather than hand-built here out of a request type and a oneshot reply.
    runtime_control: Arc<std::sync::OnceLock<rustcdc::core::RuntimeControl>>,
    /// Read at every scrape: a stalled pipeline commits no batch that could refresh the age.
    checkpoint_age_source: Arc<std::sync::OnceLock<crate::state::CheckpointAgeSource>>,
    /// Signals between their start and their outcome, by [`SignalActionEnvelope::key`].
    signal_inflight: Arc<DashMap<(String, String), ()>>,
    /// Kafka signal records that have an outcome. Durable, so their offsets can be committed
    /// after the command and not before it.
    signal_ledger: Arc<signal_ledger::ProcessedSignalLedger>,
    /// Aggregate audit-log drop counter sourced directly from the `AuditLogWriter`
    /// atomics — does not require holding the `RwLock<AdminStateData>` write lock.
    audit_log_drop_counter: Option<Arc<std::sync::atomic::AtomicU64>>,
    workers: AdminWorkers,
    /// Live notification fan-out for `/notifications/stream`.
    ///
    /// Bounded: a subscriber that falls behind is told how many events it missed
    /// (`RecvError::Lagged`) rather than being allowed to pin them in memory. The stream
    /// forwards that as an explicit `lagged` SSE event, so a slow client learns it has a
    /// gap instead of silently receiving an incomplete sequence.
    notification_broadcast: Arc<tokio::sync::broadcast::Sender<ControlNotification>>,
    /// The shapes `GET /schemas/{id}` resolves; filled by the delivery path.
    delivered_shapes: crate::runtime::row_shapes::DeliveredShapes,
    /// The run's OpenLineage reporter, when `[lineage]` is declared.
    lineage: Option<crate::lineage::Lineage>,
}

/// How many notifications a slow `/notifications/stream` subscriber may fall behind
/// before it is told it has lost events.
const NOTIFICATION_STREAM_BUFFER: usize = 256;

/// Interval between SSE keep-alive comments.
///
/// Load-bearing for anything behind a proxy: an idle `text/event-stream` with no traffic
/// is indistinguishable from a dead connection, and most proxies close it after 30–60 s.
const NOTIFICATION_STREAM_KEEPALIVE: Duration = Duration::from_secs(15);

/// How long each admin worker gets to observe the shutdown watch and return before it is
/// abandoned. Generous enough to cover a Kafka poll at its default timeout, short enough
/// that a wedged broker cannot hold the process open.
const ADMIN_WORKER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Lifecycle handle for the admin background workers.
///
/// The workers are `tokio::spawn` tasks on the ambient runtime, each selecting on a
/// shutdown watch, with their handles retained so [`AdminState::shutdown_workers`] can
/// stop them before the pipeline finalises. Otherwise the signal-action worker could
/// still be mutating `AdminStateData` while the exit counters are reported. In tests,
/// dropping the runtime cancels them.
#[derive(Clone)]
struct AdminWorkers {
    shutdown_tx: Arc<tokio::sync::watch::Sender<bool>>,
    handles: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    /// The signal-action worker, for liveness reporting only.
    ///
    /// An `AbortHandle` rather than a `JoinHandle` because the latter is owned by
    /// `handles` for shutdown, and `is_finished` is all liveness needs.
    signal_worker: Arc<std::sync::Mutex<Option<tokio::task::AbortHandle>>>,
}

impl AdminWorkers {
    fn new() -> Self {
        let (shutdown_tx, _) = tokio::sync::watch::channel(false);
        Self {
            shutdown_tx: Arc::new(shutdown_tx),
            handles: Arc::new(std::sync::Mutex::new(Vec::new())),
            signal_worker: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    fn subscribe(&self) -> tokio::sync::watch::Receiver<bool> {
        self.shutdown_tx.subscribe()
    }

    fn track(&self, handle: tokio::task::JoinHandle<()>) {
        if let Ok(mut handles) = self.handles.lock() {
            handles.push(handle);
        }
    }
}

impl AdminState {
    fn redacted_config_snapshot(config: &AppConfig) -> String {
        match serde_json::to_string_pretty(config) {
            Ok(json) => redact_secrets(&json),
            Err(error) => serde_json::json!({
                "api_version": "v1",
                "config_snapshot": "unavailable",
                "reason": format!("failed to serialize sanitized config: {error}"),
            })
            .to_string(),
        }
    }

    pub async fn new(config: &AppConfig) -> Result<Self, AppError> {
        let config_json = Self::redacted_config_snapshot(config);
        let auth_state = AuthState::from_config(&config.admin)?;
        let audit_log = config
            .admin
            .audit_log_file
            .as_ref()
            .map(|path| AuditLogWriter::open(path, "admin.audit_log_file"))
            .transpose()?
            .map(Arc::new);
        let notification_log = config
            .admin
            .notification_log_file
            .as_ref()
            .map(|path| AuditLogWriter::open(path, "admin.notification_log_file"))
            .transpose()?
            .map(Arc::new);
        let notification_kafka = if let Some(kafka_cfg) = &config.admin.notification_kafka {
            Some(build_kafka_notification_publisher(kafka_cfg).await?)
        } else {
            None
        };
        let (signal_action_tx, signal_action_rx) = mpsc::channel(SIGNAL_ACTION_QUEUE_CAPACITY);
        let signal_ledger = Arc::new(signal_ledger::ProcessedSignalLedger::open(
            &config.state.offset.dir,
        )?);
        let state = Self {
            data: Arc::new(RwLock::new(AdminStateData {
                state: InstanceState::Starting,
                started_at: Timestamp::now(),
                first_ready_at: None,
                first_checkpoint_advanced_at: None,
                last_batch_at: None,
                events_processed: 0,
                batches_processed: 0,
                readiness_checks_total: 0,
                readiness_ready_total: 0,
                last_admin_api_latency_us: None,
                admin_api_latency_us_buckets: [0u64; ADMIN_API_LATENCY_HISTOGRAM_BUCKETS_US.len()],
                admin_api_latency_us_sum: 0.0,
                admin_api_latency_us_count: 0,
                checkpoint_age_seconds: None,
                restart_recovery_seconds: None,
                source_consecutive_errors: 0,
                degraded_since: None,
                health_verdict: None,
                health_stall_cause: None,
                stalled_since: None,
                streamed_transactions: None,
                replication_slot: None,
                admin_rate_limited_readyz_total: 0,
                admin_rate_limited_status_total: 0,
                admin_rate_limited_metrics_total: 0,
                last_terminal_reason_code: None,
                signal_ingress_rejections_total: 0,
                snapshot_requests_refused_total: 0,
                snapshot_tables_enqueued_total: 0,
                snapshot_requests_available: false,
                notification_log_enabled: notification_log.is_some(),
                notification_kafka_enabled: notification_kafka.is_some(),
                notification_channel_emitted_total: HashMap::new(),
                notification_channel_emit_failures_total: HashMap::new(),
                audit_entries_total: 0,
                audit_recent_entries: Vec::new(),
                signal_worker_panics_total: 0,
                audit_signing_key: load_audit_signing_key(&config.admin)?,
                audit_ip_pseudonymise: config.admin.audit_ip_pseudonymise,
                audit_ip_salt: resolve_audit_ip_salt(&config.admin)?,
                runtime_metrics: String::new(),
                runtime_metrics_generation: 0,
                config_json,
            })),
            abuse_guard: Arc::new(AdminAbuseGuard::new(&config.admin)),
            readiness_auth_mode: config.admin.probe_auth_mode,
            auth_state: Arc::new(auth_state),
            audit_log_drop_counter: audit_log.as_ref().map(|w| Arc::clone(&w.drop_counter)),
            audit_log,
            notification_log,
            notification_kafka,
            signal_action_tx,
            runtime_control: Arc::new(std::sync::OnceLock::new()),
            checkpoint_age_source: Arc::new(std::sync::OnceLock::new()),
            signal_inflight: Arc::new(DashMap::new()),
            signal_ledger,
            workers: AdminWorkers::new(),
            delivered_shapes: Default::default(),
            lineage: crate::lineage::Lineage::from_config(config)?,
            notification_broadcast: Arc::new(
                tokio::sync::broadcast::channel(NOTIFICATION_STREAM_BUFFER).0,
            ),
        };
        state.spawn_signal_action_worker(signal_action_rx);
        state.spawn_rate_limit_sweep_worker();
        if let Some(kafka) = config.admin.signal_ingress_kafka.clone() {
            state.spawn_signal_ingress_worker(kafka);
        }
        Ok(state)
    }

    /// Stop the background workers and wait for them.
    ///
    /// One that overruns its time is aborted: a signal it was running keeps no outcome, so
    /// the Kafka channel runs it again in the next process.
    pub async fn shutdown_workers(&self) {
        // A send failure means every receiver is already gone, which is the state we want.
        let _ = self.workers.shutdown_tx.send(true);

        let handles: Vec<_> = match self.workers.handles.lock() {
            Ok(mut handles) => std::mem::take(&mut *handles),
            Err(_) => return,
        };

        for mut handle in handles {
            match tokio::time::timeout(ADMIN_WORKER_SHUTDOWN_TIMEOUT, &mut handle).await {
                Ok(Ok(())) => {}
                Ok(Err(join_error)) if join_error.is_cancelled() => {}
                Ok(Err(join_error)) => {
                    tracing::warn!(error = %join_error, "admin worker panicked before shutdown")
                }
                Err(_) => {
                    handle.abort();
                    tracing::warn!(
                        timeout_ms = ADMIN_WORKER_SHUTDOWN_TIMEOUT.as_millis(),
                        "admin worker did not stop in time; stopped it"
                    );
                }
            }
        }
    }

    /// Drop idle clients from the rate-limit maps, so that a flood of new addresses does not
    /// keep the maps full after it ended.
    fn spawn_rate_limit_sweep_worker(&self) {
        let abuse_guard = Arc::clone(&self.abuse_guard);
        let mut shutdown = self.workers.subscribe();
        self.workers.track(tokio::spawn(async move {
            let sweep_interval = RATE_LIMIT_STALE_CLIENT_TTL / 2;
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(sweep_interval) => abuse_guard.sweep_stale_entries(),
                    _ = shutdown.changed() => break,
                }
            }
        }));
    }

    /// Is the signal-action worker still running?
    ///
    /// `JoinHandle::is_finished` is the direct observation. Anything derived — a heartbeat
    /// timestamp, a queue depth — reports "no work happened recently", which a quiet
    /// control plane also reports. Those are different states and an operator needs to tell
    /// them apart.
    fn signal_worker_alive(&self) -> bool {
        self.workers
            .signal_worker
            .lock()
            .ok()
            .and_then(|handle| handle.as_ref().map(|h| !h.is_finished()))
            // No handle means the worker was never spawned, which only happens in
            // hand-built test states. Reporting "alive" there avoids a false alarm about a
            // worker that was never meant to exist.
            .unwrap_or(true)
    }

    fn spawn_signal_action_worker(&self, mut rx: mpsc::Receiver<SignalActionEnvelope>) {
        let worker_state = self.clone();
        let mut shutdown = self.workers.subscribe();
        let handle = tokio::spawn(async move {
            loop {
                let action = tokio::select! {
                    // A queued signal must not start once the process is stopping.
                    biased;
                    _ = shutdown.changed() => break,
                    action = rx.recv() => match action {
                        Some(action) => action,
                        None => break,
                    },
                };
                worker_state.process_queued_signal_action(action).await;
            }
        });
        // Tracked twice on purpose: `workers.handles` owns shutdown, and `signal_worker`
        // holds a second handle purely so liveness can be observed without draining the
        // shutdown list.
        if let Ok(mut slot) = self.workers.signal_worker.lock() {
            *slot = Some(handle.abort_handle());
        }
        self.workers.track(handle);
    }

    /// Hand the admin API the channel the event loop listens on for snapshot requests.
    ///
    /// Called once, after `CdcRuntime::start()` has confirmed the pipeline can actually
    /// service one. A second call is ignored: the first executor is the live one, and
    /// silently replacing it would leave requests queued on a receiver nobody polls.
    pub async fn attach_runtime_control(&self, control: rustcdc::core::RuntimeControl) {
        if self.runtime_control.set(control).is_err() {
            tracing::warn!("a runtime control handle is already attached; ignoring the second");
            return;
        }
        self.data.write().await.snapshot_requests_available = true;
    }

    /// Advertise the snapshot capability without a runtime behind it.
    ///
    /// `RuntimeControl` is not constructible outside rustcdc, so the signal-path tests
    /// assert the *dispatch* and reporting behaviour with the capability advertised and no
    /// runtime attached. The end-to-end path — a real runtime servicing a real request —
    /// is covered by `tests/integration_postgres.rs`, which is where it belongs.
    #[cfg(test)]
    async fn advertise_snapshot_capability(&self) {
        self.data.write().await.snapshot_requests_available = true;
    }

    /// Ask the running pipeline to snapshot `tables`, returning how many it enqueued.
    ///
    /// The error is a rendered string rather than a typed error because every caller puts
    /// it straight into an audit record and a notification payload, and the distinctions
    /// that matter to an operator ("no such table", "snapshots are not configured") are
    /// already in the message rustcdc produced.
    async fn request_incremental_snapshot(
        &self,
        tables: Vec<String>,
        conditions: BTreeMap<String, String>,
    ) -> Result<usize, String> {
        let outcome = self.dispatch_incremental_snapshot(tables, conditions).await;

        // Counted here rather than at each `return`, so a future early exit cannot escape
        // the accounting — a refusal that is not counted looks exactly like no request.
        let mut data = self.data.write().await;
        match &outcome {
            Ok(enqueued) => {
                data.snapshot_tables_enqueued_total = data
                    .snapshot_tables_enqueued_total
                    .saturating_add(*enqueued as u64);
            }
            Err(_) => {
                data.snapshot_requests_refused_total =
                    data.snapshot_requests_refused_total.saturating_add(1);
            }
        }

        outcome
    }

    /// Build the rustcdc request and hand it to the runtime.
    ///
    /// The per-request conditions override the configured `table_conditions` for the same table; a
    /// table with no override keeps its configured filter. rustcdc does that merge, so a request
    /// and a restart cannot disagree about a table's filter.
    async fn dispatch_incremental_snapshot(
        &self,
        tables: Vec<String>,
        conditions: BTreeMap<String, String>,
    ) -> Result<usize, String> {
        self.with_control("execute_snapshot", |control| async move {
            let mut request = rustcdc::source::SnapshotRequest::new(tables);
            for (table, condition) in conditions {
                request = request.with_condition(table, condition);
            }
            control.request_incremental_snapshot_filtered(request).await
        })
        .await
    }

    /// Live incremental-snapshot progress, or `None` when nothing is in flight.
    ///
    /// Non-blocking by construction: rustcdc republishes this snapshot every poll and
    /// `RuntimeControl::incremental_snapshot_state` reads the published copy, so a busy
    /// pipeline cannot starve it and a stalled one cannot hang it. It is stale by at most
    /// one poll, which is the right trade for a number an operator refreshes in a
    /// dashboard.
    ///
    /// Without it an operator who fires `execute_snapshot` learns how many tables were
    /// accepted and nothing after that, which for a multi-hour backfill is the entire
    /// operational experience.
    fn incremental_snapshot_progress(&self) -> Option<rustcdc::IncrementalSnapshotState> {
        self.runtime_control
            .get()
            .and_then(|control| control.incremental_snapshot_state())
    }

    /// Run a control operation against the runtime, with the shared budget and messaging.
    ///
    /// The timeout is ours, not rustcdc's: commands are applied between polls and answered once
    /// the checkpoint holds them, so a loop that has stopped turning or a state backend that is
    /// down leaves one waiting.
    async fn with_control<T, F, Fut>(&self, action: &str, call: F) -> Result<T, String>
    where
        F: FnOnce(rustcdc::core::RuntimeControl) -> Fut,
        Fut: std::future::Future<Output = rustcdc::core::Result<T>>,
    {
        let Some(control) = self.runtime_control.get() else {
            return Err(format!(
                "this pipeline cannot service '{action}': no [incremental_snapshot] section \
                 is configured, so there is no snapshot to act on. Configure \
                 incremental_snapshot.tables (it may be empty) and restart."
            ));
        };

        match tokio::time::timeout(SNAPSHOT_REQUEST_TIMEOUT, call(control.clone())).await {
            Ok(result) => result.map_err(|error| error.to_string()),
            Err(_) => Err(format!(
                "the pipeline did not store '{action}' within {}s; it may be blocked on the \
                 source, the sink or the state backend. Check /status and send the signal again \
                 under a new signal_id: repeating it is safe",
                SNAPSHOT_REQUEST_TIMEOUT.as_secs()
            )),
        }
    }

    /// Start a signal, or say why it cannot start.
    async fn execute_signal_action_envelope(
        &self,
        envelope: SignalActionEnvelope,
    ) -> SignalOutcome {
        let key = envelope.key();
        if self.signal_inflight.insert(key.clone(), ()).is_some() {
            return SignalOutcome::Accepted {
                state: "STARTED".to_string(),
                replay: true,
            };
        }
        let outcome = self.start_claimed_signal(envelope).await;
        if !matches!(&outcome, SignalOutcome::Accepted { state, replay: false } if state == "STARTED")
        {
            self.signal_inflight.remove(&key);
        }
        outcome
    }

    async fn start_claimed_signal(&self, envelope: SignalActionEnvelope) -> SignalOutcome {
        let previous = {
            let data = self.data.read().await;
            latest_signal_action_state(&data, &envelope.signal_id, envelope.action_type.as_str())
        };
        // `ABORTED` means it was not done, so the same id may try again.
        if let Some(state) = previous.filter(|state| state != "ABORTED" && is_terminal_state(state))
        {
            return SignalOutcome::Accepted {
                state,
                replay: true,
            };
        }

        let action_type = envelope.action_type;
        if matches!(action_type, SignalActionType::LogMarker) {
            self.report_signal_started(&envelope).await;
            self.report_signal_outcome(&envelope, Ok(serde_json::Value::Null))
                .await;
            return SignalOutcome::Accepted {
                state: action_type.terminal_state().to_string(),
                replay: false,
            };
        }

        // Before the start is reported: a signal without a place in the queue did not start.
        let place = match self.signal_action_tx.try_reserve() {
            Ok(place) => place,
            Err(mpsc::error::TrySendError::Full(())) => {
                return SignalOutcome::Refused {
                    error: "too many signals are waiting; send this one again later",
                };
            }
            Err(mpsc::error::TrySendError::Closed(())) => {
                return SignalOutcome::Refused {
                    error: "the pipeline is stopping; send this signal again after the restart",
                };
            }
        };
        self.report_signal_started(&envelope).await;
        place.send(envelope);
        SignalOutcome::Accepted {
            state: "STARTED".to_string(),
            replay: false,
        }
    }

    fn persist_audit_entry(&self, entry: &AuditTrailEntry) {
        let Some(audit_log) = &self.audit_log else {
            return;
        };

        if let Err(error) = audit_log.append_entry(entry) {
            tracing::error!(
                target: "rustcdc_audit",
                action = "audit_persist_failed",
                sequence = entry.sequence,
                error = %error,
                "failed to persist audit log entry"
            );
        }
    }

    /// The refusal of a client that spent its budget for `scope`.
    async fn rate_limited(
        &self,
        scope: AbuseLimitScope,
        endpoint: &str,
        headers: &HeaderMap,
        peer_addr: SocketAddr,
    ) -> Option<Response> {
        if self.abuse_guard.allow(scope, headers, Some(peer_addr)) {
            return None;
        }
        self.record_rate_limited_request(scope).await;
        Some(rate_limited_response(endpoint))
    }

    /// The refusal of a request that may not read: rate limited, or without the read token.
    async fn refuse_read(
        &self,
        scope: AbuseLimitScope,
        endpoint: &str,
        headers: &HeaderMap,
        peer_addr: SocketAddr,
    ) -> Option<Response> {
        if let Some(refusal) = self.rate_limited(scope, endpoint, headers, peer_addr).await {
            return Some(refusal);
        }
        self.auth_state
            .authorize(headers, AdminScope::Read)
            .is_none()
            .then(unauthorized_response)
    }

    fn authorize_readyz(&self, headers: &HeaderMap) -> bool {
        match self.readiness_auth_mode {
            AdminProbeAuthMode::RequireReadToken => self
                .auth_state
                .authorize(headers, AdminScope::Read)
                .is_some(),
            AdminProbeAuthMode::AllowUnauthenticatedLoopback => true,
        }
    }

    /// The complete `/metrics` body, assembled from every renderer that contributes to it.
    ///
    /// # Why this is a function rather than the handler's body
    ///
    /// Because the exposition is a **concatenation of independently-built blocks**, and
    /// the invariant that matters spans all of them: Prometheus and OpenMetrics both
    /// require exactly one `# HELP`/`# TYPE` header per metric family, and two blocks
    /// emitting the same family produce a document some parsers reject outright — taking
    /// every metric down, not just the duplicated one.
    ///
    /// `PrometheusTextEncoder` already guards this *within* one block. Nothing guarded it
    /// *across* blocks, because no test could reach the assembled document: the handler
    /// built it inline and every test called one renderer directly. Naming the seam is
    /// what lets `the_metrics_exposition_declares_each_family_once` stand on the real
    /// output rather than on a reconstruction of it that could drift from the handler.
    pub(crate) async fn metrics_exposition(&self) -> String {
        self.refresh_checkpoint_age().await;
        let snapshot_prom = snapshot_progress_prometheus(self.incremental_snapshot_progress());
        let data = self.data.read().await;
        let prom = runtime_metrics_prometheus(&data);
        let slo_prom = slo_prometheus(&data, self.signal_worker_alive());
        let audit_drop = self
            .audit_log_drop_counter
            .as_ref()
            .map(|c| c.load(std::sync::atomic::Ordering::Relaxed))
            .unwrap_or(0);
        let audit_prom = format!(
            "# HELP rustcdc_audit_log_drop_total Audit-log entries dropped because the write channel was full\n\
             # TYPE rustcdc_audit_log_drop_total counter\n\
             rustcdc_audit_log_drop_total {audit_drop}\n"
        );
        let lineage_prom = lineage_prometheus(self.lineage().map(crate::lineage::Lineage::stats));
        format!("{prom}{slo_prom}{audit_prom}{snapshot_prom}{lineage_prom}")
    }

    /// Convenience helper called by the main loop after every batch.
    pub(crate) async fn record_batch(
        &self,
        event_count: u64,
        runtime_metrics: RuntimeMetricsSnapshot,
        checkpoint_age_seconds: Option<f64>,
    ) {
        let mut d = self.data.write().await;
        d.last_batch_at = Some(Timestamp::now());
        d.events_processed += event_count;
        d.batches_processed += 1;
        // Defer `render_prometheus()` to the first scrape after this batch —
        // avoids allocation when the /metrics endpoint is not polled every batch.
        // The generation counter signals that `runtime_metrics` is stale.
        d.runtime_metrics_generation = d.batches_processed;
        // Latch the verdict *before* the snapshot is consumed by the renderer, so
        // `/livez` and `/readyz` can act on it. See `AdminStateData::health_verdict`.
        d.record_source_state(&runtime_metrics.runtime_admin);
        d.runtime_metrics = runtime_metrics.render_prometheus();
        d.checkpoint_age_seconds = checkpoint_age_seconds;
        d.last_terminal_reason_code = None;
        d.state = InstanceState::Running;
        // A successful batch delivery means the source is reachable again —
        // reset the consecutive-error counter so /readyz recovers immediately.
        d.source_consecutive_errors = 0;
        d.degraded_since = None;

        if d.first_checkpoint_advanced_at.is_none() {
            d.first_checkpoint_advanced_at = d.last_batch_at;
        }

        if d.first_ready_at.is_none() {
            let ready_at = Timestamp::now();
            d.first_ready_at = Some(ready_at);
            d.restart_recovery_seconds =
                Some(ready_at.duration_since(d.started_at).as_millis() as f64 / 1000.0);
        }
    }

    /// Record consecutive source poll errors for the `/readyz` health signal.
    ///
    /// Pass `0` to indicate recovery (called implicitly by `record_batch`).
    pub async fn record_source_consecutive_errors(&self, n: u64) {
        let mut d = self.data.write().await;
        let was_below = d.source_consecutive_errors < READYZ_SOURCE_CONSECUTIVE_ERROR_THRESHOLD;
        d.source_consecutive_errors = n;
        if n >= READYZ_SOURCE_CONSECUTIVE_ERROR_THRESHOLD && was_below {
            d.degraded_since = Some(std::time::Instant::now());
        } else if n < READYZ_SOURCE_CONSECUTIVE_ERROR_THRESHOLD {
            d.degraded_since = None;
        }
    }

    pub async fn set_state(&self, state: InstanceState) {
        let (previous, new_state, audit_entry) = {
            let mut d = self.data.write().await;
            let previous = d.state.clone();
            if matches!(state, InstanceState::Running) && d.first_ready_at.is_none() {
                let ready_at = Timestamp::now();
                d.first_ready_at = Some(ready_at);
                d.restart_recovery_seconds =
                    Some(ready_at.duration_since(d.started_at).as_millis() as f64 / 1000.0);
            }

            d.state = state;
            let new_state = d.state.clone();
            let audit_entry = append_audit_entry(
                &mut d,
                "admin_state_transition",
                "accepted",
                &format!("from={previous:?},to={new_state:?}"),
                None,
                None,
            );

            (previous, new_state, audit_entry)
        };

        self.persist_audit_entry(&audit_entry);
        tracing::info!(
            target: "rustcdc_audit",
            action = "admin_state_transition",
            from = ?previous,
            to = ?new_state,
            result = "accepted",
            "admin state transition"
        );
    }

    pub async fn record_shutdown_request_os_signal(&self) {
        let audit_entry = {
            let mut d = self.data.write().await;
            append_audit_entry(
                &mut d,
                "shutdown_requested",
                "accepted",
                "source=os_signal",
                None,
                None,
            )
        };
        self.persist_audit_entry(&audit_entry);
        tracing::info!(
            target: "rustcdc_audit",
            action = "shutdown_requested",
            source = "os_signal",
            result = "accepted",
            "admin shutdown request"
        );
    }

    async fn record_rate_limited_request(&self, scope: AbuseLimitScope) {
        let mut d = self.data.write().await;
        match scope {
            AbuseLimitScope::Readyz => {
                d.admin_rate_limited_readyz_total =
                    d.admin_rate_limited_readyz_total.saturating_add(1)
            }
            AbuseLimitScope::Status => {
                d.admin_rate_limited_status_total =
                    d.admin_rate_limited_status_total.saturating_add(1)
            }
            AbuseLimitScope::Metrics => {
                d.admin_rate_limited_metrics_total =
                    d.admin_rate_limited_metrics_total.saturating_add(1)
            }
        }
    }

    pub async fn record_readiness_probe(&self, ready: bool, latency: Duration) {
        let mut d = self.data.write().await;
        d.readiness_checks_total += 1;
        if ready {
            d.readiness_ready_total += 1;
        }
        let latency_us = latency.as_micros() as u64;
        d.last_admin_api_latency_us = Some(latency_us);
        observe_admin_api_latency_histogram(&mut d, latency_us);
    }

    pub async fn record_status_probe(&self, latency: Duration) {
        let mut d = self.data.write().await;
        let latency_us = latency.as_micros() as u64;
        d.last_admin_api_latency_us = Some(latency_us);
        observe_admin_api_latency_histogram(&mut d, latency_us);
    }

    pub async fn set_terminal_reason_code(&self, reason_code: &str) {
        self.data.write().await.last_terminal_reason_code = Some(reason_code.to_string());
    }

    fn persist_notification_event(&self, event: &serde_json::Value) -> Result<(), AppError> {
        let Some(notification_log) = &self.notification_log else {
            return Ok(());
        };

        notification_log.append_json_value(event, "notification event")
    }

    async fn publish_non_admin_notification(&self, notification: &ControlNotification) {
        if self.notification_log.is_some() {
            let event = notification_to_cloudevent_with_source(
                notification,
                "urn:cdc-server:notification-log",
            );
            match self.persist_notification_event(&event) {
                Ok(()) => {
                    self.record_notification_channel_result("file", 1, 0).await;
                }
                Err(error) => {
                    self.record_notification_channel_result("file", 0, 1).await;
                    tracing::error!(
                        target: "rustcdc_audit",
                        action = "notification_channel_emit_failed",
                        channel = "file",
                        signal_id = %notification.signal_id,
                        correlation_id = %notification.correlation_id,
                        action_type = %notification.action_type,
                        state = %notification.state,
                        error = %error,
                        "failed to persist notification event to file channel"
                    );
                }
            }
        }

        if let Some(notification_kafka) = &self.notification_kafka {
            let event = notification_to_cloudevent_with_source(
                notification,
                "urn:cdc-server:kafka-notifications",
            );
            match notification_kafka.send_event(&event).await {
                Ok(()) => {
                    self.record_notification_channel_result("kafka", 1, 0).await;
                }
                Err(error) => {
                    self.record_notification_channel_result("kafka", 0, 1).await;
                    tracing::error!(
                        target: "rustcdc_audit",
                        action = "notification_channel_emit_failed",
                        channel = "kafka",
                        signal_id = %notification.signal_id,
                        correlation_id = %notification.correlation_id,
                        action_type = %notification.action_type,
                        state = %notification.state,
                        error = %error,
                        "failed to emit notification event to kafka channel"
                    );
                }
            }
        }
    }

    async fn record_notification_channel_result(&self, channel: &str, emitted: u64, failures: u64) {
        let mut d = self.data.write().await;
        if emitted > 0 {
            let channel_total = d
                .notification_channel_emitted_total
                .entry(channel.to_string())
                .or_insert(0);
            *channel_total = channel_total.saturating_add(emitted);
        }
        if failures > 0 {
            let channel_failures = d
                .notification_channel_emit_failures_total
                .entry(channel.to_string())
                .or_insert(0);
            *channel_failures = channel_failures.saturating_add(failures);
        }
    }

    async fn append_signal_lifecycle_entry(
        &self,
        envelope: &SignalActionEnvelope,
        step: &str,
        result: &str,
        state: &str,
        additional_data: serde_json::Value,
    ) {
        let detail = bounded_lifecycle_detail(serde_json::json!({
            "signal_id": envelope.signal_id,
            "correlation_id": envelope.correlation_id,
            "action_type": envelope.action_type.as_str(),
            "state": state,
            "message": envelope.message,
            "traceparent": envelope.traceparent,
            "additional_data": additional_data,
        }));

        let (entry, notification) = {
            let mut data = self.data.write().await;
            let entry = append_audit_entry(
                &mut data,
                &format!("signal_{}_{step}", envelope.action_type.as_str()),
                result,
                &detail,
                Some(envelope.actor_source_ip.clone()),
                Some(envelope.actor_token_id.to_string()),
            );
            let notification = notification_from_audit_entry(&entry, data.started_at);
            (entry, notification)
        };

        self.persist_audit_entry(&entry);
        if let Some(notification) = notification {
            // `send` fails only when `/notifications/stream` has no subscriber.
            let _ = self.notification_broadcast.send(notification.clone());
            self.publish_non_admin_notification(&notification).await;
        }
    }

    async fn report_signal_started(&self, envelope: &SignalActionEnvelope) {
        self.append_signal_lifecycle_entry(
            envelope,
            "started",
            "accepted",
            "STARTED",
            envelope.additional_data.clone(),
        )
        .await;
    }

    async fn report_signal_outcome(
        &self,
        envelope: &SignalActionEnvelope,
        outcome: Result<serde_json::Value, String>,
    ) {
        let (state, detail) = match outcome {
            Ok(detail) => (envelope.action_type.terminal_state(), detail),
            Err(error) => ("ABORTED", serde_json::json!({ "error": error })),
        };
        let result = state.to_ascii_lowercase();
        self.append_signal_lifecycle_entry(
            envelope,
            &result,
            if state == "ABORTED" {
                "failed"
            } else {
                &result
            },
            state,
            merge_signal_detail(envelope.additional_data.clone(), detail),
        )
        .await;
    }

    /// Run a queued signal and report its outcome.
    ///
    /// The claim is released last and whatever happens: the Kafka channel reads its absence as
    /// "has an outcome", and a claim that stayed would refuse the id for the rest of the run.
    async fn process_queued_signal_action(&self, action: SignalActionEnvelope) {
        if matches!(action.action_type, SignalActionType::ExecuteSnapshot) {
            self.append_signal_lifecycle_entry(
                &action,
                "in_progress",
                "in_progress",
                "IN_PROGRESS",
                serde_json::Value::Null,
            )
            .await;
        }

        // Without this a panic ends the worker, and no signal runs until a restart.
        let outcome = match std::panic::AssertUnwindSafe(self.run_signal_action(&action))
            .catch_unwind()
            .await
        {
            Ok(outcome) => outcome,
            Err(panic) => {
                self.data.write().await.signal_worker_panics_total += 1;
                tracing::error!(
                    signal_id = %action.signal_id,
                    panic = %panic_message(&panic),
                    "a signal action panicked; this is a defect"
                );
                // The payload stays in the log: a read token sees the notification.
                Err("the server failed to run this signal; its log says why".to_string())
            }
        };
        self.report_signal_outcome(&action, outcome).await;
        self.signal_inflight.remove(&action.key());
    }

    /// Perform a queued signal action, returning detail to attach to its terminal record.
    async fn run_signal_action(
        &self,
        action: &SignalActionEnvelope,
    ) -> Result<serde_json::Value, String> {
        // A deliberate panic, so the worker's recovery path can be tested through the real
        // code rather than a restatement of it. There is no way to make a *real* action
        // panic on demand, and a recovery path that has never actually unwound is a
        // recovery path nobody has tested.
        #[cfg(test)]
        if action.message == PANIC_PROBE_MESSAGE {
            panic!("deliberate panic from the signal-action panic probe");
        }

        match action.action_type {
            SignalActionType::ExecuteSnapshot => {
                let enqueued = self
                    .request_incremental_snapshot(action.tables.clone(), action.conditions.clone())
                    .await?;
                tracing::info!(
                    target: "rustcdc_audit",
                    action = "signal_execute_snapshot",
                    signal_id = %action.signal_id,
                    enqueued,
                    tables = ?action.tables,
                    "incremental snapshot enqueued on the running pipeline"
                );
                Ok(serde_json::json!({
                    "tables": action.tables,
                    "tables_enqueued": enqueued,
                }))
            }
            // `LogMarker` is the marker; writing the audit entry *is* the work.
            SignalActionType::LogMarker => Ok(serde_json::Value::Null),

            // Real operations, routed through `RuntimeControl`. The live change stream is
            // untouched in every case: only chunk reading is
            // affected, so a backfill loading a production primary during business hours
            // can be held until the evening without stopping capture.
            SignalActionType::PauseSnapshot => {
                let already_paused = self
                    .with_control("pause_snapshot", |control| async move {
                        control.pause_incremental_snapshot().await
                    })
                    .await?;
                Ok(serde_json::json!({ "already_paused": already_paused }))
            }
            SignalActionType::ResumeSnapshot => {
                let was_paused = self
                    .with_control("resume_snapshot", |control| async move {
                        control.resume_incremental_snapshot().await
                    })
                    .await?;
                Ok(serde_json::json!({ "was_paused": was_paused }))
            }
            SignalActionType::StopSnapshot => {
                let tables_abandoned = self
                    .with_control("stop_snapshot", |control| async move {
                        control.stop_incremental_snapshot().await
                    })
                    .await?;
                Ok(serde_json::json!({ "tables_abandoned": tables_abandoned }))
            }
        }
    }
}

/// Fold execution detail into the caller's `additional_data`.
///
/// The operator's own payload is preserved: it is what correlates the signal with
/// whatever raised it, and overwriting it to report an outcome would trade one useful
/// field for another.
fn merge_signal_detail(caller: serde_json::Value, detail: serde_json::Value) -> serde_json::Value {
    match (caller, detail) {
        (caller, serde_json::Value::Null) => caller,
        (serde_json::Value::Object(mut caller), serde_json::Value::Object(detail)) => {
            for (key, value) in detail {
                caller.insert(key, value);
            }
            serde_json::Value::Object(caller)
        }
        (serde_json::Value::Null, detail) => detail,
        (caller, detail) => serde_json::json!({ "request": caller, "result": detail }),
    }
}

fn readiness_rate(data: &AdminStateData) -> f64 {
    if data.readiness_checks_total == 0 {
        1.0
    } else {
        data.readiness_ready_total as f64 / data.readiness_checks_total as f64
    }
}

fn observe_admin_api_latency_histogram(d: &mut AdminStateData, latency_us: u64) {
    d.admin_api_latency_us_sum += latency_us as f64;
    d.admin_api_latency_us_count += 1;
    for (i, &bound) in ADMIN_API_LATENCY_HISTOGRAM_BUCKETS_US.iter().enumerate() {
        if latency_us <= bound {
            d.admin_api_latency_us_buckets[i] += 1;
            break;
        }
    }
}

fn notification_channel_totals_json(totals: &HashMap<String, u64>) -> serde_json::Value {
    let mut ordered = serde_json::Map::new();
    let mut channels = totals.iter().collect::<Vec<_>>();
    channels.sort_by(|left, right| left.0.cmp(right.0));
    for (channel, total) in channels {
        ordered.insert(channel.clone(), serde_json::Value::from(*total));
    }
    serde_json::Value::Object(ordered)
}

fn notification_channel_metric_lines(
    metric_name: &str,
    help: &str,
    totals: &HashMap<String, u64>,
) -> String {
    let mut lines = String::new();
    lines.push_str(&format!("# HELP {metric_name} {help}\n"));
    lines.push_str(&format!("# TYPE {metric_name} counter\n"));

    let mut channels = totals.iter().collect::<Vec<_>>();
    channels.sort_by(|left, right| left.0.cmp(right.0));
    for (channel, total) in channels {
        lines.push_str(&format!("{metric_name}{{channel=\"{channel}\"}} {total}\n"));
    }

    lines
}

fn notification_channel_gauge_lines(
    metric_name: &str,
    help: &str,
    enabled: &HashMap<String, bool>,
) -> String {
    let mut lines = String::new();
    lines.push_str(&format!("# HELP {metric_name} {help}\n"));
    lines.push_str(&format!("# TYPE {metric_name} gauge\n"));

    let mut channels = enabled.iter().collect::<Vec<_>>();
    channels.sort_by(|left, right| left.0.cmp(right.0));
    for (channel, enabled) in channels {
        lines.push_str(&format!(
            "{metric_name}{{channel=\"{channel}\"}} {}\n",
            if *enabled { 1 } else { 0 }
        ));
    }

    lines
}

fn append_audit_entry(
    data: &mut AdminStateData,
    action: &str,
    result: &str,
    detail: &str,
    actor_source_ip: Option<String>,
    actor_token_id: Option<String>,
) -> AuditTrailEntry {
    // Truncate detail to prevent memory amplification from write-scope tokens with large
    // message payloads.
    //
    // Through `crate::text`, because this string embeds the caller's `message` and
    // `additional_data` verbatim and `serde_json` does not escape non-ASCII: a byte slice
    // panics when the budget lands inside a multi-byte character, and a panic in the
    // signal-action worker would stop every later asynchronous signal.
    let detail = crate::text::truncate_utf8(detail, AUDIT_DETAIL_MAX_BYTES, " [truncated]");
    let detail: &str = &detail;
    data.audit_entries_total = data.audit_entries_total.saturating_add(1);
    let sequence = data.audit_entries_total;
    let at = Timestamp::now();
    let prev_hash_hex = data
        .audit_recent_entries
        .last()
        .map(|entry| entry.entry_hash_hex.clone())
        .unwrap_or_else(|| "genesis".to_string());

    // Pseudonymise source IP before building the canonical string so the
    // signature covers the pseudonymised form — raw IPs are never written to
    // disk or held in the signed payload.
    let actor_source_ip = if data.audit_ip_pseudonymise {
        actor_source_ip.map(|ip| pseudonymise_ip(&ip, &data.audit_ip_salt))
    } else {
        actor_source_ip
    };

    let actor_source_ip_canonical = actor_source_ip.as_deref().unwrap_or("-");
    let actor_token_id_canonical = actor_token_id.as_deref().unwrap_or("-");
    let canonical = format!(
        "{}|{}|{}|{}|{}|{}|{}|{}",
        sequence,
        crate::rfc3339::millis_z(at),
        action,
        result,
        detail,
        actor_source_ip_canonical,
        actor_token_id_canonical,
        prev_hash_hex
    );
    let entry_hash_hex = hex::encode(Sha256::digest(canonical.as_bytes()));

    // Sign the canonical string with Ed25519 if a signing key is available.
    let ed25519_signature_hex = data.audit_signing_key.as_ref().map(|key| {
        let sig = key.sign(canonical.as_bytes());
        hex::encode(sig.to_bytes())
    });

    let entry = AuditTrailEntry {
        sequence,
        at,
        action: action.to_string(),
        result: result.to_string(),
        detail: detail.to_string(),
        actor_source_ip,
        actor_token_id,
        prev_hash_hex,
        entry_hash_hex,
        ed25519_signature_hex,
    };
    data.audit_recent_entries.push(entry.clone());

    if data.audit_recent_entries.len() > AUDIT_TRAIL_MAX_ENTRIES {
        let trim = data.audit_recent_entries.len() - AUDIT_TRAIL_MAX_ENTRIES;
        data.audit_recent_entries.drain(0..trim);
    }

    entry
}

/// The Ed25519 key signing audit-trail exports, if one is configured.
fn load_audit_signing_key(
    cfg: &crate::config::schema::AdminConfig,
) -> Result<Option<SigningKey>, AppError> {
    Ok(cfg
        .audit_signing_key_bytes()
        .map_err(AppError::Other)?
        .map(|bytes| SigningKey::from_bytes(&bytes)))
}

/// The audit IP pseudonymisation salt: the configured one, which keeps an address's
/// pseudonym stable across restarts, or a random one per process.
fn resolve_audit_ip_salt(cfg: &crate::config::schema::AdminConfig) -> Result<[u8; 16], AppError> {
    Ok(cfg
        .audit_ip_salt_bytes()
        .map_err(AppError::Other)?
        .unwrap_or_else(|| uuid::Uuid::new_v4().into_bytes()))
}

/// Pseudonymise an IP address for audit log storage.
///
/// Returns the first 8 bytes of `SHA-256(salt || ip)` as 16 lowercase hex chars.
/// The output is deterministic for a given (salt, ip) pair and is not reversible.
///
/// Labels that are not an address (`signal_ingress_kafka`) are returned unchanged: they identify a machine channel, not
/// a person, so hashing them would erase audit legibility without any privacy
/// gain.
fn pseudonymise_ip(ip: &str, salt: &[u8; 16]) -> String {
    if ip.parse::<std::net::IpAddr>().is_err() {
        return ip.to_string();
    }
    let mut hasher = Sha256::new();
    hasher.update(salt);
    hasher.update(ip.as_bytes());
    let hash = hasher.finalize();
    hex::encode(&hash[..8])
}

fn slo_reasons(data: &AdminStateData) -> Vec<String> {
    let mut reasons = Vec::new();
    match data.state {
        InstanceState::Starting => {
            reasons.push("pipeline starting; awaiting first ready batch".to_string())
        }
        InstanceState::Running => {}
        InstanceState::Stopping => reasons.push("shutdown requested".to_string()),
        InstanceState::Stopped => reasons.push("pipeline stopped".to_string()),
        InstanceState::Error => reasons.push("pipeline in error state".to_string()),
    }

    if let Some(age) = data.checkpoint_age_seconds
        && age > 300.0
        && data.health_verdict.as_deref() != Some("idle")
    {
        reasons.push(format!("checkpoint age {age:.3}s exceeds 300s threshold"));
    }

    if let Some(latency_us) = data.last_admin_api_latency_us {
        // 250 ms, in the microseconds the field carries.
        if latency_us > 250_000 {
            let latency_ms = latency_us as f64 / 1_000.0;
            reasons.push(format!(
                "admin API latency {latency_ms:.1}ms exceeds 250ms threshold"
            ));
        }
    }

    if readiness_rate(data) < 0.99 {
        reasons.push(format!(
            "readiness success rate {:.2}% below 99% threshold",
            readiness_rate(data) * 100.0
        ));
    }

    if let Some(recovery) = data.restart_recovery_seconds
        && recovery > 30.0
    {
        reasons.push(format!(
            "restart recovery {recovery:.3}s exceeds 30s threshold"
        ));
    }

    if data.signal_ingress_rejections_total > 0 {
        reasons.push(format!(
            "{} records on the Kafka signal topic were not usable signals",
            data.signal_ingress_rejections_total
        ));
    }

    let undelivered: u64 = data.notification_channel_emit_failures_total.values().sum();
    if undelivered > 0 {
        reasons.push(format!(
            "{undelivered} signal notifications could not be written to a notification channel"
        ));
    }

    reasons
}

/// The runtime's health verdict, for the top level of `/status`.
///
/// Deliberately not inside the `slo` object: a verdict is not a service-level indicator,
/// it is the headline answer, and §1 of the runbook opens by telling an operator to curl
/// this endpoint rather than scrape `/metrics` and grep a one-hot gauge for the single
/// field that says whether the pipeline is working.
///
/// `stall_cause` is the stable discriminant rather than the prose: it is what routes a
/// page and what `/readyz` reports. `stalled_for_seconds` is how long *this* condition
/// has held, which is what decides whether `/livez` is about to restart the pod.
pub(crate) fn health_json(data: &AdminStateData) -> serde_json::Value {
    let cause = data
        .health_stall_cause
        .as_deref()
        .and_then(stall_cause_from_label);
    serde_json::json!({
        "verdict": data.health_verdict,
        "stall_cause": data.health_stall_cause,
        "stalled_for_seconds": data.stalled_for().map(|elapsed| elapsed.as_secs_f64()),
        // Who can fix it and whether a restart would: the routing `/livez` acts on.
        "owner": cause.map(|cause| cause.owner().as_str()),
        "restart_helps": cause.map(|cause| cause.restart_helps()),
    })
}

pub(crate) fn source_json(data: &AdminStateData) -> serde_json::Value {
    serde_json::json!({
        "open_transaction": data
            .streamed_transactions
            .as_ref()
            .and_then(|streamed| streamed.largest.as_ref()),
        "slot": data.replication_slot,
    })
}

/// The cause a latched label names. The admin state keeps the stable label, not the enum.
pub(crate) fn stall_cause_from_label(label: &str) -> Option<StallCause> {
    StallCause::ALL
        .iter()
        .copied()
        .find(|cause| cause.as_str() == label)
}

pub(crate) fn slo_json(data: &AdminStateData) -> serde_json::Value {
    serde_json::json!({
        "readiness_checks_total": data.readiness_checks_total,
        "readiness_ready_total": data.readiness_ready_total,
        "readiness_rate": readiness_rate(data),
        "checkpoint_age_seconds": data.checkpoint_age_seconds,
        "admin_api_latency_us": data.last_admin_api_latency_us,
        "restart_recovery_seconds": data.restart_recovery_seconds,
        "snapshot_requests": {
            "available": data.snapshot_requests_available,
            "refused_total": data.snapshot_requests_refused_total,
            "tables_enqueued_total": data.snapshot_tables_enqueued_total,
        },
        "signal_ingress": {
            "rejections_total": data.signal_ingress_rejections_total,
        },
        "notification_channels": {
            "enabled": {
                "file": data.notification_log_enabled,
                "kafka": data.notification_kafka_enabled,
            },
            "emitted_total": notification_channel_totals_json(
                &data.notification_channel_emitted_total,
            ),
            "emit_failures_total": notification_channel_totals_json(
                &data.notification_channel_emit_failures_total,
            ),
        },
        "abuse": {
            "rate_limited_readyz_total": data.admin_rate_limited_readyz_total,
            "rate_limited_status_total": data.admin_rate_limited_status_total,
            "rate_limited_metrics_total": data.admin_rate_limited_metrics_total,
        },
        "last_terminal_reason_code": data.last_terminal_reason_code,
        "reasons": slo_reasons(data),
    })
}

pub(crate) fn runtime_metrics_prometheus(data: &AdminStateData) -> String {
    data.runtime_metrics.clone()
}

// ─────────────────────────────────────────────────────────────────────────────
// Handlers
// ─────────────────────────────────────────────────────────────────────────────

/// The running configuration, after files and variables were merged, with every credential
/// redacted. Read scope: it still names hosts, topics, tables and paths.
async fn config_authed(
    State(admin): State<AdminState>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    if let Some(refusal) = admin
        .refuse_read(AbuseLimitScope::Status, "config", &headers, peer_addr)
        .await
    {
        return refusal;
    }

    let start = std::time::Instant::now();
    let config_json = admin.data.read().await.config_json.clone();
    admin.record_status_probe(start.elapsed()).await;

    // Served as `application/json` from the stored string rather than re-parsed: it was
    // produced by `serde_json::to_string_pretty` and then redacted, so re-parsing would
    // cost an allocation to produce the same bytes.
    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "application/json; charset=utf-8",
        )],
        config_json,
    )
        .into_response()
}

async fn status_authed(
    State(admin): State<AdminState>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    if let Some(refusal) = admin
        .refuse_read(AbuseLimitScope::Status, "status", &headers, peer_addr)
        .await
    {
        return refusal;
    }

    let start = std::time::Instant::now();
    admin.refresh_checkpoint_age().await;
    let snapshot_progress = admin.incremental_snapshot_progress();
    let data = admin.data.read().await;
    let snapshot = serde_json::json!({
        "api_version": "v1",
        "state": data.state,
        // `state` says the runtime is running; `health` says whether it is working. The
        // pair is the point — `state = "running"` covers a quiet database and a dead
        // socket equally.
        "health": health_json(&data),
        // Through `rfc3339`, not `Timestamp`'s own `Serialize`: jiff drops trailing zeros.
        "started_at": crate::rfc3339::auto_si_z(data.started_at),
        "first_ready_at": data.first_ready_at.map(crate::rfc3339::auto_si_z),
        "first_checkpoint_advanced_at": data.first_checkpoint_advanced_at.map(crate::rfc3339::auto_si_z),
        "last_batch_at": data.last_batch_at.map(crate::rfc3339::auto_si_z),
        "events_processed": data.events_processed,
        "batches_processed": data.batches_processed,
        "slo": slo_json(&data),
        // Read from the runtime rather than from `AdminStateData`, because it is the
        // runtime's live view: per-table cursors, completion flags and row counters that
        // no admin-side counter could reconstruct. `None` when no snapshot is in flight.
        "incremental_snapshot": snapshot_progress,
        // A transaction the source is receiving before its commit: what an otherwise idle
        // pipeline is doing. Absent when none is open.
        "source": source_json(&data),
        "audit": {
            "entries_total": data.audit_entries_total,
            "recent_entries": data.audit_recent_entries,
        },
    });
    drop(data);
    admin.record_status_probe(start.elapsed()).await;
    Json(snapshot).into_response()
}

async fn metrics(
    State(admin): State<AdminState>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    if let Some(refusal) = admin
        .refuse_read(AbuseLimitScope::Metrics, "metrics", &headers, peer_addr)
        .await
    {
        return refusal;
    }

    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4",
        )],
        admin.metrics_exposition().await,
    )
        .into_response()
}

// ─────────────────────────────────────────────────────────────────────────────
// Router
// ─────────────────────────────────────────────────────────────────────────────

/// Turn a panic in any admin handler into a `500`, logged, instead of a dropped socket.
///
/// Defence in depth for the control plane, not a substitute for not panicking. Without
/// it, a panicking handler unwinds into tokio, which aborts that task: the client sees a
/// connection reset with **no status and no body**, and nothing is written to the log —
/// so the failure looks like a network problem and is diagnosed as one.
///
/// A handler panic should surface as a `500` with a stack trace in the log, not as an
/// unexplained reset.
///
/// The panic payload is deliberately **not** returned to the caller: a panic message can
/// carry file paths and fragments of internal state, and the admin API is reachable by any
/// read-scoped token. It goes to the log, where it is already trusted with more than that.
fn panic_guard()
-> tower_http::catch_panic::CatchPanicLayer<fn(Box<dyn std::any::Any + Send + 'static>) -> Response>
{
    fn on_panic(panic: Box<dyn std::any::Any + Send + 'static>) -> Response {
        let detail = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&'static str>().copied())
            .unwrap_or("<non-string panic payload>");

        tracing::error!(
            target: "rustcdc_audit",
            action = "admin_handler_panic",
            detail = %detail,
            "an admin API handler panicked; returning 500. This is a defect — the \
             handler should have produced an error response"
        );

        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({
                "api_version": "v1",
                "error": "internal server error",
            })),
        )
            .into_response()
    }

    tower_http::catch_panic::CatchPanicLayer::custom(on_panic as fn(_) -> _)
}

/// Serve the admin API's OpenAPI 3.1 document.
///
/// Unauthenticated on purpose: it describes the *shape* of the API, not its state, and
/// requiring a credential to discover how to authenticate is a loop. It contains no
/// configuration, no secrets and nothing about this instance beyond the crate version.
async fn openapi_document(
    State(admin): State<AdminState>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    // Unauthenticated, not unmetered: the process answering is also running the pipeline.
    if let Some(refusal) = admin
        .rate_limited(AbuseLimitScope::Status, "openapi", &headers, peer_addr)
        .await
    {
        return refusal;
    }

    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        axum::body::Body::from(openapi::cached_document()),
    )
        .into_response()
}

/// Message that makes a signal action panic, for the worker-recovery test.
#[cfg(test)]
pub(super) const PANIC_PROBE_MESSAGE: &str = "__panic_probe__";

/// Render a caught panic payload as text.
///
/// `Box<dyn Any>` carries a `&str` for `panic!("literal")` and a `String` for a formatted
/// one; anything else is opaque. Losing the message would make the audit record useless
/// for the one thing it is for.
fn panic_message(payload: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "<non-string panic payload>".to_string()
    }
}

/// Spawn the admin HTTP server as a background tokio task.
///
/// Returns a `JoinHandle`; the server runs until the process exits.
pub async fn serve(
    bind_addr: &str,
    timeout_ms: u64,
    tls: Option<&AdminTlsConfig>,
    console: bool,
    state: AdminState,
) -> Result<tokio::task::JoinHandle<()>, AppError> {
    let addr: std::net::SocketAddr = bind_addr
        .parse()
        .map_err(|e| AppError::Other(format!("invalid admin bind address '{bind_addr}': {e}")))?;

    let app = router(state, console).layer(TimeoutLayer::with_status_code(
        StatusCode::REQUEST_TIMEOUT,
        Duration::from_millis(timeout_ms),
    ));
    let handle = if let Some(tls) = tls {
        let server_config = tls::build_tls_server_config(tls)?;
        let rustls_config =
            axum_server::tls_rustls::RustlsConfig::from_config(Arc::new(server_config));

        tracing::info!(admin_addr = %addr, "admin HTTPS server listening");

        tokio::spawn(async move {
            if let Err(e) = axum_server::bind_rustls(addr, rustls_config)
                .serve(app.into_make_service_with_connect_info::<SocketAddr>())
                .await
            {
                tracing::error!(error = %e, "admin HTTPS server error");
            }
        })
    } else {
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| AppError::Other(format!("failed to bind admin server to {addr}: {e}")))?;

        tracing::info!(admin_addr = %addr, "admin HTTP server listening");

        tokio::spawn(async move {
            if let Err(e) = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
            {
                tracing::error!(error = %e, "admin HTTP server error");
            }
        })
    };

    Ok(handle)
}

#[cfg(test)]
mod auth_tests;
#[cfg(test)]
mod metrics_tests;
#[cfg(test)]
mod probe_tests;
#[cfg(test)]
mod signal_ingress_tests;
#[cfg(test)]
mod signal_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod wire_format_tests;
