//! Runtime orchestration for embedded CDC operation.

use std::{collections::VecDeque, sync::Arc};

use futures_util::{StreamExt, stream, stream::BoxStream};
use serde::{Deserialize, Serialize};

use crate::{
    checkpoint::GenericOffset,
    ddl_capture::{DdlDialect, parse_ddl_statement},
    schema_history::{SchemaHistory, SchemaHistoryRetention},
    sink::{BoxedSink, SinkAdapter},
    source::{
        ConnectorCapabilities, HandoffResult, IncrementalSnapshotConfig, SnapshotHandle,
        StreamHandle,
    },
    transform::TransformPipeline,
};

#[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlserver"))]
use crate::source::Source;

#[cfg(feature = "sqlserver")]
use crate::source::{SqlServerConnection, SqlServerSourceConfig};
#[cfg(feature = "mysql")]
use crate::{
    checkpoint::MysqlOffset,
    source::{MysqlConnection, MysqlSourceConfig},
};
#[cfg(feature = "postgres")]
use crate::{
    checkpoint::PostgresOffset,
    source::{PostgresConnection, PostgresSourceConfig},
};

#[cfg(feature = "mysql")]
use super::runtime_offsets::parse_mysql_stream_offset;
#[cfg(any(feature = "postgres", test))]
use super::runtime_offsets::parse_postgres_lsn;
use super::runtime_utils::{normalize_source_timestamp_ms, now_millis};
use super::{
    Error, Event, EventIdempotencyGuard, EventTracer, Fingerprints, MetricsCollector,
    NoOpEventTracer, NoOpMetricsCollector, Offset, Result,
};

mod runtime_commit;

const DEFAULT_RUNTIME_IDEMPOTENCY_CAPACITY: usize = 100_000;
const DEFAULT_SCHEMA_HISTORY_MAX_VERSIONS_PER_TABLE: usize = 256;

/// Explicit observability configuration for runtime construction.
#[derive(Clone)]
#[non_exhaustive]
pub struct RuntimeObservability {
    /// Metrics collector used by runtime operations.
    pub metrics: Arc<dyn MetricsCollector>,
    /// Tracer used for runtime-level events.
    pub tracer: Arc<dyn EventTracer>,
}

impl Default for RuntimeObservability {
    fn default() -> Self {
        Self {
            metrics: Arc::new(NoOpMetricsCollector),
            tracer: Arc::new(NoOpEventTracer),
        }
    }
}

impl RuntimeObservability {
    /// Override the metrics collector.
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsCollector>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Override the tracer.
    pub fn with_tracer(mut self, tracer: Arc<dyn EventTracer>) -> Self {
        self.tracer = tracer;
        self
    }
}

/// Explicit runtime tuning and operational options.
#[derive(Clone)]
#[non_exhaustive]
pub struct RuntimeOptions {
    /// Observability configuration for runtime instrumentation.
    pub observability: RuntimeObservability,
    /// Maximum number of in-memory buffered events.
    pub max_buffer_size: usize,
    /// Poll wait budget in milliseconds.
    pub max_poll_wait_ms: u64,
    /// Explicit stall threshold for [`HealthVerdict`], in milliseconds.
    ///
    /// `None` derives it from the poll budget: `max_poll_wait_ms × 6`, with a 30-second
    /// floor so scheduling jitter cannot trip it. That default is right for the common
    /// case and wrong in one direction — a large poll budget scales it up with no way
    /// back down. At `max_poll_wait_ms = 60_000` the derived threshold is six minutes, so
    /// a pipeline could be wedged for six minutes before anything said so, and nothing
    /// could shorten it.
    ///
    /// Set this to state the detection window directly. It is also what to raise when a
    /// source's normal poll latency is genuinely long and the derived value is too tight.
    ///
    /// # The trade-off, in one sentence
    ///
    /// This is the window before `Stalled` is reported, so a value close to the real poll
    /// interval turns normal scheduling variance into a page — and an alert that fires on
    /// healthy pipelines is one operators learn to ignore, which costs more than the
    /// slower detection did. [`CdcRuntime::new`] rejects anything below
    /// [`HEALTH_MIN_CONFIGURABLE_STALL_MS`] and anything at or below `max_poll_wait_ms`,
    /// because a threshold inside the poll budget fires on a poll that is merely slow.
    pub health_stall_threshold_ms: Option<u64>,
    /// Runtime behavior when transform execution fails.
    pub transform_error_policy: TransformErrorPolicy,
    /// Runtime behavior when source confirmation fails after durable checkpoint commit.
    pub post_commit_source_confirm_policy: PostCommitSourceConfirmPolicy,
    /// Optional runtime-level sink-side duplicate suppression guard.
    pub idempotency: Option<IdempotencyOptions>,
    /// Whether to enforce canonical event-envelope validation before buffering.
    pub validate_events: bool,
    /// What to do with an event that fails envelope validation at runtime ingress.
    pub validation_error_policy: ValidationErrorPolicy,
    /// Optional schema-history retention policy applied after DDL persistence.
    pub schema_history_retention: Option<SchemaHistoryRetention>,
    /// Optional retry policy applied when a recoverable source error occurs during streaming.
    ///
    /// When `None`, recoverable source errors surface immediately to the caller.
    /// When `Some`, the runtime retries the failing poll with exponential backoff before
    /// surfacing the error.
    pub connection_retry: Option<ConnectionRetryPolicy>,
    /// Optional callback invoked when an event is discarded due to a transform error
    /// under [`TransformErrorPolicy::Skip`].
    ///
    /// The handler receives the original (pre-transform) [`Event`] and the
    /// [`Error`](crate::core::Error) that caused the skip. Use this to route discarded
    /// events to a dead-letter queue, external error store, or alerting system.
    ///
    /// # Hard constraints
    ///
    /// **The callback is invoked synchronously inside the runtime poll loop.**
    /// It **must not block** (no `std::thread::sleep`, no synchronous I/O, no
    /// blocking locks) and **must not panic**. A blocking handler will stall
    /// the entire CDC pipeline for as long as the call takes.
    ///
    /// If you need to write to a slow external system, enqueue the event into
    /// an internal channel or `VecDeque` inside the callback and drain it from
    /// a separate thread or async task.
    pub dead_letter_handler:
        Option<std::sync::Arc<dyn Fn(Event, crate::core::Error) + Send + Sync>>,
    /// Optional upper bound on serialized event bytes per batch.
    ///
    /// When set, the runtime will not flush a batch whose total serialized size
    /// exceeds this value. Set to `None` (the default) to disable byte-level
    /// throttling and rely only on `max_buffer_size`.
    pub max_event_bytes: Option<usize>,
    /// Timeout applied to sink close during orderly runtime shutdown.
    ///
    /// When a sink is registered via [`CdcRuntime::register_sink`], this
    /// timeout is enforced automatically during [`CdcRuntime::stop`],
    /// [`CdcRuntime::force_stop`], and [`CdcRuntime::drain_and_stop`].
    ///
    /// If the sink does not close within `sink_close_timeout_ms` milliseconds,
    /// the shutdown path surfaces [`crate::core::Error::TimeoutError`] to the
    /// operator rather than blocking indefinitely.
    ///
    /// Set to `None` (default) to leave close duration unbounded.
    pub sink_close_timeout_ms: Option<u64>,
    /// Whether a delivered batch may end in the middle of a source transaction.
    ///
    /// Defaults to [`TransactionBoundaryPolicy::Split`], which matches the behaviour
    /// of every comparable CDC library. See the enum docs for when to change it.
    pub transaction_boundary: TransactionBoundaryPolicy,
    /// How long an acknowledged position may wait in memory before it is written to the
    /// checkpoint store and confirmed to the source.
    ///
    /// `ZERO` (the default) writes on every [`CdcRuntime::commit_ack`]: when it returns,
    /// the position is durable. Otherwise `commit_ack` accepts the position in memory, and
    /// the write happens once the interval has passed — checked on the next commit or poll
    /// — or once [`checkpoint_max_events`](Self::checkpoint_max_events) events have been
    /// accepted, and always in [`CdcRuntime::stop`].
    ///
    /// **The cost:** a crash replays what was acknowledged since the last write — up to one
    /// interval or `checkpoint_max_events` events — so a sink sees them twice. The source
    /// is only ever told a position that is durable, so nothing is lost. A durable write
    /// per batch is the largest cost on a high-throughput path; Debezium waits 60 s.
    pub checkpoint_interval: std::time::Duration,
    /// Accepted events after which the checkpoint is written even within
    /// [`checkpoint_interval`](Self::checkpoint_interval). Bounds the replay after a crash
    /// in events as the interval bounds it in time. Default 100 000.
    pub checkpoint_max_events: u64,
}

/// Whether a delivered batch may end in the middle of a source transaction.
///
/// The runtime cuts batches on `max_buffer_size`, `max_event_bytes` and the commit
/// barrier's free capacity — none of which know anything about transactions. A cut
/// that lands inside one means the sink sees rows 1–3 of a five-row transaction,
/// commits them, and only later receives rows 4–5. Between those two commits the
/// sink holds a state that never existed in the source database.
///
/// For most sinks that is fine and is the reason the default is [`Split`]: it keeps
/// latency low and memory bounded. It is *not* fine for a sink that must apply each
/// source transaction atomically — a ledger, a materialized view with cross-row
/// invariants, or any consumer that publishes "the database as of transaction N".
///
/// [`Split`]: TransactionBoundaryPolicy::Split
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum TransactionBoundaryPolicy {
    /// Cut batches wherever the buffer limits fall (default).
    ///
    /// Lowest latency and strictly bounded memory. A transaction of any size is
    /// delivered across as many batches as needed.
    #[default]
    Split,
    /// Never end a delivered batch in the middle of a source transaction.
    ///
    /// The runtime trims the trailing partial transaction off each batch and delivers
    /// it with the next one, so every batch ends on a transaction boundary.
    ///
    /// # The one case this cannot honour
    ///
    /// A single transaction larger than `max_buffer_size` does not fit in any batch.
    /// Trimming it would produce an empty batch forever — a silent, permanent stall,
    /// which is strictly worse than the split it is trying to avoid. The runtime
    /// therefore delivers such a transaction split, and logs a WARN naming the
    /// transaction id and `max_buffer_size`. Raise `max_buffer_size` above the
    /// largest transaction the source produces if the guarantee must hold absolutely.
    ///
    /// Events with no transaction metadata (snapshot rows, and connectors that do not
    /// report transaction boundaries) are treated as their own boundary and are never
    /// trimmed.
    PreserveTransactions,
}

impl Default for RuntimeOptions {
    fn default() -> Self {
        Self {
            observability: RuntimeObservability::default(),
            max_buffer_size: 10_000,
            max_poll_wait_ms: 5_000,
            health_stall_threshold_ms: None,
            transform_error_policy: TransformErrorPolicy::Halt,
            validation_error_policy: ValidationErrorPolicy::Halt,
            // Correctness-first default: fail fast if source confirmation fails
            // after durable checkpoint commit so operators see divergence immediately.
            post_commit_source_confirm_policy: PostCommitSourceConfirmPolicy::FailFast,
            idempotency: Some(IdempotencyOptions {
                capacity: DEFAULT_RUNTIME_IDEMPOTENCY_CAPACITY,
                ttl_ms: None,
            }),
            validate_events: true,
            // Correctness-first + operability default: keep bounded schema history
            // to prevent unbounded growth in long-lived DDL-heavy deployments.
            schema_history_retention: Some(
                SchemaHistoryRetention::keep_last(DEFAULT_SCHEMA_HISTORY_MAX_VERSIONS_PER_TABLE)
                    .expect("default schema history retention policy must be valid"),
            ),
            connection_retry: Some(ConnectionRetryPolicy::default()),
            dead_letter_handler: None,
            max_event_bytes: None,
            sink_close_timeout_ms: None,
            transaction_boundary: TransactionBoundaryPolicy::Split,
            checkpoint_interval: std::time::Duration::ZERO,
            checkpoint_max_events: DEFAULT_CHECKPOINT_MAX_EVENTS,
        }
    }
}

/// Default for [`RuntimeOptions::checkpoint_max_events`].
pub const DEFAULT_CHECKPOINT_MAX_EVENTS: u64 = 100_000;

impl RuntimeOptions {
    /// Runtime options with every setting at its default.
    ///
    /// `RuntimeOptions` is `#[non_exhaustive]`, so struct-literal syntax is unavailable
    /// outside this crate. Start here (or from [`RuntimeOptions::default`], which is
    /// equivalent) and chain the `with_*` builders.
    ///
    /// ```
    /// use rustcdc::RuntimeOptions;
    ///
    /// let options = RuntimeOptions::new().with_max_buffer_size(4096);
    /// ```
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Replace the observability configuration.
    pub fn with_observability(mut self, observability: RuntimeObservability) -> Self {
        self.observability = observability;
        self
    }

    /// Override the maximum buffer size.
    pub fn with_max_buffer_size(mut self, max_buffer_size: usize) -> Self {
        self.max_buffer_size = max_buffer_size;
        self
    }

    /// Override the poll wait budget in milliseconds.
    pub fn with_max_poll_wait_ms(mut self, max_poll_wait_ms: u64) -> Self {
        self.max_poll_wait_ms = max_poll_wait_ms;
        self
    }

    /// Set the stall threshold explicitly instead of deriving it from the poll budget.
    ///
    /// See [`health_stall_threshold_ms`](RuntimeOptions::health_stall_threshold_ms) for
    /// the trade-off; the value is checked by [`CdcRuntime::new`].
    pub fn with_health_stall_threshold_ms(mut self, threshold_ms: u64) -> Self {
        self.health_stall_threshold_ms = Some(threshold_ms);
        self
    }

    /// Configure transform failure behavior.
    pub fn with_transform_error_policy(mut self, policy: TransformErrorPolicy) -> Self {
        self.transform_error_policy = policy;
        self
    }

    /// Configure post-commit source confirmation behavior.
    pub fn with_post_commit_source_confirm_policy(
        mut self,
        policy: PostCommitSourceConfirmPolicy,
    ) -> Self {
        self.post_commit_source_confirm_policy = policy;
        self
    }

    /// Write the checkpoint at most once per `interval` instead of on every commit.
    ///
    /// See [`checkpoint_interval`](RuntimeOptions::checkpoint_interval) for what a crash
    /// replays in exchange.
    pub fn with_checkpoint_interval(mut self, interval: std::time::Duration) -> Self {
        self.checkpoint_interval = interval;
        self
    }

    /// Write the checkpoint once this many events are accepted, whatever the interval.
    pub fn with_checkpoint_max_events(mut self, max_events: u64) -> Self {
        self.checkpoint_max_events = max_events;
        self
    }

    /// Configure runtime-level duplicate suppression for source events.
    ///
    /// Duplicate detection runs before transform stages, so dedupe decisions
    /// are stable even when downstream transforms are nondeterministic.
    pub fn with_idempotency(mut self, idempotency: IdempotencyOptions) -> Self {
        self.idempotency = Some(idempotency);
        self
    }

    /// Explicitly disable runtime-level duplicate suppression.
    pub fn with_idempotency_disabled(mut self) -> Self {
        self.idempotency = None;
        self
    }

    /// Enable or disable canonical event-envelope validation at runtime ingress.
    pub fn with_event_validation(mut self, enabled: bool) -> Self {
        self.validate_events = enabled;
        self
    }

    /// Choose what happens to an event that fails envelope validation.
    pub fn with_validation_error_policy(mut self, policy: ValidationErrorPolicy) -> Self {
        self.validation_error_policy = policy;
        self
    }

    /// Apply retention automatically after each persisted schema-history mutation.
    pub fn with_schema_history_retention(mut self, retention: SchemaHistoryRetention) -> Self {
        self.schema_history_retention = Some(retention);
        self
    }

    /// Configure automatic retry with exponential backoff for recoverable source errors.
    ///
    /// Without a retry policy every recoverable source error surfaces immediately
    /// to the caller. With a policy the runtime retries the failing stream poll
    /// up to `max_retries` times, sleeping between attempts, before propagating.
    pub fn with_connection_retry(mut self, policy: ConnectionRetryPolicy) -> Self {
        self.connection_retry = Some(policy);
        self
    }

    /// Set an upper bound on serialized event bytes per batch.
    ///
    /// The runtime will not flush a batch whose total serialized size exceeds
    /// this value. Pass `None` to remove the limit (the default).
    pub fn with_max_event_bytes(mut self, max_bytes: impl Into<Option<usize>>) -> Self {
        self.max_event_bytes = max_bytes.into();
        self
    }

    /// Register a dead-letter handler invoked when an event is skipped under
    /// [`TransformErrorPolicy::Skip`].
    ///
    /// The handler receives the original (pre-transform) [`Event`] and the
    /// [`Error`](crate::core::Error) that caused the skip. Use this to route
    /// discarded events to a DLQ, external error store, or alerting system.
    ///
    /// # Hard constraints
    ///
    /// **The handler runs synchronously in the runtime poll loop.** It must not
    /// block (no `sleep`, no synchronous I/O, no blocking locks) and must not
    /// panic. Buffer the event into an internal channel and drain asynchronously
    /// if you need slow I/O, or use [`RuntimeOptions::with_dead_letter_handler_async`]
    /// to automatically spawn the handler as a detached Tokio task.
    pub fn with_dead_letter_handler(
        mut self,
        handler: impl Fn(Event, Error) + Send + Sync + 'static,
    ) -> Self {
        self.dead_letter_handler = Some(std::sync::Arc::new(handler));
        self
    }

    /// Register an **async** dead-letter handler invoked when an event is skipped
    /// under [`TransformErrorPolicy::Skip`].
    ///
    /// Unlike [`with_dead_letter_handler`](Self::with_dead_letter_handler), this
    /// variant spawns the handler as a **detached [`tokio::task`]** so the async
    /// future can await slow I/O (network writes, channel sends, file appends)
    /// without blocking the CDC poll loop.
    ///
    /// # Ordering
    ///
    /// Because each invocation is spawned as an independent task, handler calls
    /// for different events may execute concurrently and may complete out-of-order
    /// relative to each other. If strict ordering matters, use a bounded channel
    /// inside the handler and drain it sequentially from a single background task.
    ///
    /// # Panics
    ///
    /// The spawned task is detached (`tokio::spawn`); a panic inside the handler
    /// future will abort only that task, not the CDC runtime.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// use rustcdc::{core::RuntimeOptions, TransformErrorPolicy};
    ///
    /// let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    /// let options = RuntimeOptions::default()
    ///     .with_transform_error_policy(TransformErrorPolicy::Skip)
    ///     .with_dead_letter_handler_async(move |event, error| {
    ///         let tx = tx.clone();
    ///         async move {
    ///             // Can await here safely — runs in a separate task.
    ///             let _ = tx.send((event, error));
    ///         }
    ///     });
    /// // Drive rx in a background task to drain the DLQ.
    /// ```
    pub fn with_dead_letter_handler_async<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(Event, Error) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        self.dead_letter_handler = Some(std::sync::Arc::new(move |event, error| {
            tokio::spawn(handler(event, error));
        }));
        self
    }

    /// Set a timeout for sink close during orderly runtime shutdown.
    ///
    /// When set, the shutdown path should call [`crate::sink::SinkAdapter::close_with_timeout`]
    /// with this value so a hung sink (e.g. a Kafka producer waiting for broker
    /// acknowledgement) cannot prevent the process from exiting. Returns
    /// [`Error::TimeoutError`] if the deadline is exceeded.
    ///
    /// Pass `None` to leave the close duration unbounded (the default).
    pub fn with_sink_close_timeout_ms(mut self, timeout_ms: impl Into<Option<u64>>) -> Self {
        self.sink_close_timeout_ms = timeout_ms.into();
        self
    }

    /// Choose whether a delivered batch may end mid-transaction.
    ///
    /// ```
    /// use rustcdc::{RuntimeOptions, TransactionBoundaryPolicy};
    ///
    /// // A sink that must apply each source transaction atomically.
    /// let options = RuntimeOptions::new()
    ///     .with_transaction_boundary(TransactionBoundaryPolicy::PreserveTransactions);
    /// ```
    #[must_use]
    pub fn with_transaction_boundary(mut self, policy: TransactionBoundaryPolicy) -> Self {
        self.transaction_boundary = policy;
        self
    }
}

/// Runtime-level idempotency guard configuration.
///
/// # Both constructors return `Result`, so the chain needs a `?` per step
///
/// `capacity` and `ttl_ms` are validated where they are set rather than at
/// `CdcRuntime::new`, because a zero for either silently disables the guard rather than
/// configuring it — a window of zero suppresses nothing, and a TTL of zero expires every
/// fingerprint before the next event. That makes both methods fallible, which means the
/// natural-looking chain does **not** compile:
///
/// ```compile_fail
/// use rustcdc::IdempotencyOptions;
/// # fn main() -> rustcdc::Result<()> {
/// // error[E0599]: no method named `with_ttl_ms` found for enum `Result`
/// let options = IdempotencyOptions::new(100_000).with_ttl_ms(60_000);
/// # Ok(()) }
/// ```
///
/// Write it with a `?` after each step:
///
/// ```
/// use rustcdc::IdempotencyOptions;
/// # fn main() -> rustcdc::Result<()> {
/// let options = IdempotencyOptions::new(100_000)?.with_ttl_ms(60_000)?;
/// assert_eq!(options.capacity, 100_000);
/// assert_eq!(options.ttl_ms, Some(60_000));
/// # Ok(()) }
/// ```
///
/// Outside a `Result`-returning function, unwrap the constant once:
///
/// ```
/// use rustcdc::IdempotencyOptions;
///
/// let options = IdempotencyOptions::new(100_000)
///     .and_then(|options| options.with_ttl_ms(60_000))
///     .expect("literal capacity and TTL are both non-zero");
/// # let _ = options;
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdempotencyOptions {
    /// Maximum fingerprints retained in the sliding window.
    ///
    /// Sized for the replay distance of the deployment, not for the event rate: once the
    /// window fills, duplicates older than it stop being suppressed. Evictions are
    /// counted in `RuntimeAdminSnapshot::idempotency_evictions`.
    ///
    /// Raising it costs memory and nothing else. The fingerprint is 128 bits wide, so the
    /// birthday bound stays unreachable at any window a process can hold — which is what
    /// makes "size it for replay distance" the whole rule rather than a trade-off against
    /// collision risk.
    pub capacity: usize,
    /// Optional fingerprint lifetime in milliseconds.
    ///
    /// `None` keeps a fingerprint until capacity evicts it. A TTL admits an expected
    /// long-tail replay after a retention window while still suppressing immediate
    /// duplicates.
    pub ttl_ms: Option<u64>,
}

impl IdempotencyOptions {
    /// Build options with the given window capacity and no TTL.
    ///
    /// Returns a `Result`, so chaining [`with_ttl_ms`](Self::with_ttl_ms) onto it needs a
    /// `?` in between — see the type-level docs.
    ///
    /// ```
    /// use rustcdc::IdempotencyOptions;
    /// # fn main() -> rustcdc::Result<()> {
    /// let options = IdempotencyOptions::new(100_000)?.with_ttl_ms(60_000)?;
    /// # let _ = options;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConfigError`] if `capacity` is zero. A zero-capacity window
    /// suppresses nothing, so accepting it would present a disabled guard as an enabled
    /// one.
    pub fn new(capacity: usize) -> Result<Self> {
        if capacity == 0 {
            return Err(Error::ConfigError(
                "idempotency capacity must be greater than zero".into(),
            ));
        }
        Ok(Self {
            capacity,
            ttl_ms: None,
        })
    }

    /// Set a fingerprint lifetime in milliseconds.
    ///
    /// Takes and returns `Self`, but is called on the `Ok` value of
    /// [`new`](Self::new) — `IdempotencyOptions::new(n)?.with_ttl_ms(ms)?`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConfigError`] if `ttl_ms` is zero. A zero TTL expires every
    /// fingerprint before the next event, disabling the guard rather than tuning it.
    pub fn with_ttl_ms(mut self, ttl_ms: u64) -> Result<Self> {
        if ttl_ms == 0 {
            return Err(Error::ConfigError(
                "idempotency ttl_ms must be greater than zero".into(),
            ));
        }
        self.ttl_ms = Some(ttl_ms);
        Ok(self)
    }
}

/// Retry policy for recoverable source connection errors.
///
/// When a stream poll fails with a recoverable [`Error::SourceError`], the runtime
/// retries up to `max_retries` times (or indefinitely when `None`) using truncated
/// exponential backoff clamped to `max_delay_ms`.
///
/// # Example
/// ```
/// use rustcdc::core::ConnectionRetryPolicy;
///
/// // Build with the typed constructor
/// let policy = ConnectionRetryPolicy::new()
///     .with_max_retries(Some(5))
///     .with_initial_delay_ms(300)
///     .with_max_delay_ms(10_000);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectionRetryPolicy {
    /// Maximum number of consecutive retries before the error is surfaced.
    /// `None` means retry indefinitely.
    pub max_retries: Option<u32>,
    /// Initial retry delay in milliseconds.
    pub initial_delay_ms: u64,
    /// Maximum retry delay cap in milliseconds (exponential backoff clamp).
    pub max_delay_ms: u64,
}

impl Default for ConnectionRetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: Some(5),
            initial_delay_ms: 300,
            max_delay_ms: 10_000,
        }
    }
}

impl ConnectionRetryPolicy {
    /// Construct a `ConnectionRetryPolicy` starting from the default values.
    ///
    /// This is the canonical constructor when struct-literal syntax is not
    /// available (e.g. outside the crate due to `#[non_exhaustive]`).
    ///
    /// ```
    /// use rustcdc::core::ConnectionRetryPolicy;
    ///
    /// let policy = ConnectionRetryPolicy::new()
    ///     .with_max_retries(Some(10))
    ///     .with_initial_delay_ms(500)
    ///     .with_max_delay_ms(30_000);
    /// ```
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the maximum number of retries (`None` = retry indefinitely).
    pub fn with_max_retries(mut self, n: Option<u32>) -> Self {
        self.max_retries = n;
        self
    }

    /// Set the initial delay between retries in milliseconds.
    pub fn with_initial_delay_ms(mut self, ms: u64) -> Self {
        self.initial_delay_ms = ms;
        self
    }

    /// Set the maximum delay cap for exponential backoff in milliseconds.
    pub fn with_max_delay_ms(mut self, ms: u64) -> Self {
        self.max_delay_ms = ms;
        self
    }

    /// Validate the policy fields, returning an error for obviously wrong configurations.
    ///
    /// Constraints:
    /// - `initial_delay_ms` must be greater than zero.
    /// - `max_delay_ms` must be ≥ `initial_delay_ms` (the backoff cap cannot be
    ///   lower than the starting delay or the cap is meaningless).
    pub fn validate(self) -> Result<Self> {
        if self.initial_delay_ms == 0 {
            return Err(Error::ConfigError(
                "connection_retry.initial_delay_ms must be greater than zero".into(),
            ));
        }
        if self.max_delay_ms < self.initial_delay_ms {
            return Err(Error::ConfigError(format!(
                "connection_retry.max_delay_ms ({}) must be ≥ initial_delay_ms ({})",
                self.max_delay_ms, self.initial_delay_ms
            )));
        }
        Ok(self)
    }
}

/// Source configuration for runtime construction.
///
/// `#[non_exhaustive]`: this enum gains a variant with every connector the crate
/// adds, which makes it the single most certain future source of breakage for an
/// embedder that matches on it exhaustively. Add a `_` arm.
#[derive(Clone)]
#[non_exhaustive]
#[allow(
    clippy::large_enum_variant,
    reason = "built once per runtime and moved a handful of times; boxing would change \
              every variant's public payload type for no measurable gain"
)]
pub enum RuntimeSourceConfig {
    #[cfg(feature = "postgres")]
    /// PostgreSQL logical replication via pgoutput.
    Postgres(PostgresSourceConfig),
    #[cfg(feature = "mysql")]
    /// MySQL binlog replication.
    Mysql(MysqlSourceConfig),
    #[cfg(feature = "mariadb")]
    /// MariaDB binlog replication. Shares the MySQL transport with MariaDB source
    /// identity, so checkpoints land in their own namespace and GTID formats do not mix.
    MariaDb(crate::source::MariaDbSourceConfig),
    #[cfg(feature = "sqlserver")]
    /// SQL Server CDC capture tables.
    SqlServer(SqlServerSourceConfig),
    /// No source. The runtime accepts injected events and exercises the full
    /// buffer/commit path, which is what the tests and examples use.
    Disabled,
}

impl RuntimeSourceConfig {
    /// Construct a disabled source configuration.
    pub const fn disabled() -> Self {
        Self::Disabled
    }

    /// Construct a PostgreSQL source configuration.
    #[cfg(feature = "postgres")]
    pub fn postgres(source: PostgresSourceConfig) -> Self {
        Self::Postgres(source)
    }

    /// Construct a MySQL source configuration.
    #[cfg(feature = "mysql")]
    pub fn mysql(source: MysqlSourceConfig) -> Self {
        Self::Mysql(source)
    }

    /// Construct a MariaDB source configuration.
    #[cfg(feature = "mariadb")]
    pub fn mariadb(source: crate::source::MariaDbSourceConfig) -> Self {
        Self::MariaDb(source)
    }

    /// Construct a SQL Server source configuration.
    #[cfg(feature = "sqlserver")]
    pub fn sqlserver(source: SqlServerSourceConfig) -> Self {
        Self::SqlServer(source)
    }

    /// Connector identifier when a real source is configured.
    ///
    /// For MySQL and MariaDB, this reflects the `server_flavor` field in the
    /// config, so `RuntimeSourceConfig::Mysql(config_with_mariadb_flavor)` and
    /// `RuntimeSourceConfig::MariaDb(...)` both return `Some("mariadb")`.
    pub fn source_type(&self) -> Option<&'static str> {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(_) => Some("postgres"),
            #[cfg(feature = "mysql")]
            Self::Mysql(config) => Some(config.source_type()),
            #[cfg(feature = "mariadb")]
            Self::MariaDb(_) => Some("mariadb"),
            #[cfg(feature = "sqlserver")]
            Self::SqlServer(_) => Some("sqlserver"),
            Self::Disabled => None,
        }
    }

    /// Capabilities advertised by the selected source connector.
    pub fn capabilities(&self) -> ConnectorCapabilities {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(_) => Self::postgres_connector_capabilities(),
            #[cfg(feature = "mysql")]
            Self::Mysql(_) => Self::mysql_connector_capabilities(),
            #[cfg(feature = "mariadb")]
            Self::MariaDb(_) => Self::mysql_connector_capabilities(),
            #[cfg(feature = "sqlserver")]
            Self::SqlServer(_) => Self::sqlserver_connector_capabilities(),
            Self::Disabled => ConnectorCapabilities::none(),
        }
    }

    /// Capabilities for the MySQL and MariaDB connectors.
    ///
    /// Both connectors capture `TRUNCATE TABLE` from the binlog `QueryEvent`
    /// and emit `Operation::Truncate` events, so `truncate` is always `true`.
    #[cfg(any(feature = "mysql", feature = "mariadb"))]
    const fn mysql_connector_capabilities() -> ConnectorCapabilities {
        ConnectorCapabilities {
            snapshot: true,
            snapshot_checkpoint_resume: true,
            handoff: true,
            ddl_capture: true,
            heartbeat: true,
            tls: cfg!(feature = "tls"),
            schema_introspection: true,
            truncate: true,
            incremental_snapshot: true,
        }
    }

    #[cfg(feature = "sqlserver")]
    const fn sqlserver_connector_capabilities() -> ConnectorCapabilities {
        ConnectorCapabilities {
            snapshot: true,
            snapshot_checkpoint_resume: true,
            handoff: true,
            ddl_capture: true,
            heartbeat: false,
            tls: cfg!(feature = "tls"),
            schema_introspection: true,
            truncate: false,
            incremental_snapshot: true,
        }
    }

    #[cfg(feature = "postgres")]
    const fn postgres_connector_capabilities() -> ConnectorCapabilities {
        ConnectorCapabilities {
            snapshot: true,
            snapshot_checkpoint_resume: true,
            handoff: true,
            ddl_capture: true,
            heartbeat: true,
            tls: cfg!(feature = "tls"),
            schema_introspection: true,
            truncate: true,
            incremental_snapshot: true,
        }
    }
}

/// Runtime lifecycle states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RuntimeState {
    /// Constructed but never started.
    ///
    /// Note this does **not** mean "running with nothing to do" — for that, and for the
    /// distinction from a stalled connector, read
    /// [`RuntimeAdminSnapshot::health`] instead. `RuntimeState` alone cannot tell a quiet
    /// database from a hung socket: both report `Running`.
    Idle,
    /// Started and polling.
    Running,
    /// A shutdown is in progress.
    Stopping,
    /// Stopped. May be started again.
    Stopped,
}

/// Derived health verdict — what an operator actually needs to page on.
///
/// [`RuntimeState`] alone cannot answer the question that matters during an incident.
/// A connector streaming normally from a quiet database and one hung on a dead socket
/// both report `state = running` with flat counters and `readiness = true`; the two are
/// indistinguishable, so "no events for 10 minutes" is either completely fine or a
/// production outage and the operator cannot tell which.
///
/// This composes the three signals that *do* distinguish them — poll recency,
/// polled-versus-committed divergence, and source-side lag growth — into one verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
#[non_exhaustive]
pub enum HealthVerdict {
    /// Running and making progress: the poll loop is turning and events have arrived
    /// within the health threshold.
    Healthy,
    /// Running correctly with nothing to do — the source genuinely has no changes.
    ///
    /// Distinguished from [`Stalled`](HealthVerdict::Stalled) by the poll loop still
    /// completing on schedule, and from [`Healthy`](HealthVerdict::Healthy) by no event
    /// having been delivered within the health threshold.
    ///
    /// Reachable at any point in a run, not only before the first event: a pipeline that
    /// delivered a million rows this morning and has been quiet since lunch is `Idle`.
    Idle,
    /// Running, but something is wrong and progress has stopped or is degrading.
    ///
    /// Carries two things, and the split matters. `cause` is a stable, low-cardinality
    /// discriminant an alert can route on and a consumer can compare; `reason` is prose
    /// for a human, and **contains measurements that change on every evaluation** —
    /// elapsed milliseconds, event counts, log positions.
    ///
    /// Compare `cause`, never `reason`. `PartialEq` on the whole variant is a
    /// `String` comparison of that prose, so two evaluations one tick apart of the
    /// *same* ongoing stall are never equal. Every "log only when the verdict changes"
    /// guard written against the whole value therefore fires on every tick, which is
    /// how a single stalled pipeline turns into ten warnings a second, forever.
    /// [`stall_cause`](HealthVerdict::stall_cause) is the accessor for that comparison.
    Stalled {
        /// Which signal fired. Stable across evaluations of the same ongoing stall.
        cause: StallCause,
        /// Human-readable description, including the measurements that fired the check.
        ///
        /// Not stable across evaluations — see the variant docs.
        reason: String,
    },
    /// Not running: never started, stopping, or stopped.
    NotRunning,
}

/// Which signal produced a [`HealthVerdict::Stalled`].
///
/// A stable discriminant, deliberately separate from the human-readable reason string:
/// alert routing, dashboards and "has this changed?" comparisons all need a value that
/// does not move while the underlying condition is unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StallCause {
    /// The source invalidated the replication slot, discarding the log between the last
    /// confirmed position and now.
    ///
    /// Set when a poll or [`start`](CdcRuntime::start) fails with
    /// [`SourceErrorKind::SlotInvalidated`](crate::core::SourceErrorKind::SlotInvalidated),
    /// and never cleared within a run. Checked before every other cause, and before
    /// [`HealthVerdict::NotRunning`], because it explains all of them: a runtime that cannot
    /// read its source stops polling and stops delivering. A restart cannot recreate the
    /// discarded log; recovering is a new slot and a re-snapshot, which does not replay the
    /// deletes made in the gap.
    SourcePositionLost,
    /// A position was durably checkpointed but could not be confirmed to the source.
    ///
    /// The source keeps replaying committed events and retains its log — WAL on a
    /// PostgreSQL primary — until it clears. This is the one that ends in a full disk.
    UnconfirmedSourcePosition,
    /// [`poll_event_batch`](CdcRuntime::poll_event_batch) has stopped returning.
    ///
    /// Either a poll is blocked inside the source or the caller has stopped polling.
    /// **Not** source idleness: a quiet source still returns empty batches on schedule,
    /// and those keep this signal fresh.
    PollLoopNotTurning,
    /// Events were delivered but not acknowledged, and no commit has happened recently.
    ///
    /// A *consumer* stall: the source and the poll loop are both fine and the embedder
    /// has stopped calling [`commit_ack`](CdcRuntime::commit_ack).
    ConsumerNotAcknowledging,
    /// The embedder is retrying a batch its destination keeps refusing.
    ///
    /// Reported by [`record_delivery_failure`](CdcRuntime::record_delivery_failure) and
    /// cleared by the next successful [`commit_ack`](CdcRuntime::commit_ack). While it holds,
    /// the poll loop is not turning and nothing is being acknowledged — both *because* of the
    /// delivery — so it takes precedence over [`PollLoopNotTurning`](Self::PollLoopNotTurning)
    /// and [`ConsumerNotAcknowledging`](Self::ConsumerNotAcknowledging), which would route the
    /// page to the wrong place. A restart does not fix a destination that refuses writes.
    DeliveryFailing,
}

impl StallCause {
    /// Every cause, in the order [`derive_health`](CdcRuntime::admin_snapshot) checks them.
    ///
    /// For routing tables and alert-rule checks that must cover each cause. A test with an
    /// exhaustive `match` keeps it complete.
    pub const ALL: &'static [StallCause] = &[
        Self::SourcePositionLost,
        Self::UnconfirmedSourcePosition,
        Self::DeliveryFailing,
        Self::PollLoopNotTurning,
        Self::ConsumerNotAcknowledging,
    ];

    /// Short stable label for metrics, dashboards and log fields.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::SourcePositionLost => "source_position_lost",
            Self::UnconfirmedSourcePosition => "unconfirmed_source_position",
            Self::PollLoopNotTurning => "poll_loop_not_turning",
            Self::ConsumerNotAcknowledging => "consumer_not_acknowledging",
            Self::DeliveryFailing => "delivery_failing",
        }
    }

    /// Whose problem it is: where a page about this stall should go.
    pub fn owner(&self) -> StallOwner {
        match self {
            Self::SourcePositionLost | Self::UnconfirmedSourcePosition => StallOwner::Source,
            Self::DeliveryFailing | Self::ConsumerNotAcknowledging => StallOwner::Destination,
            Self::PollLoopNotTurning => StallOwner::Rustcdc,
        }
    }

    /// Whether restarting the process can clear it. Only a poll loop that stopped turning:
    /// a restart recreates no lost log, confirms no position and fixes no destination.
    pub fn restart_helps(&self) -> bool {
        match self {
            Self::PollLoopNotTurning => true,
            Self::SourcePositionLost
            | Self::UnconfirmedSourcePosition
            | Self::DeliveryFailing
            | Self::ConsumerNotAcknowledging => false,
        }
    }
}

/// Who can fix a [`StallCause`]: the routing target, as a stable value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StallOwner {
    /// The source database and whoever runs it.
    Source,
    /// The destination the events are delivered to, or the code acknowledging them.
    Destination,
    /// This process.
    Rustcdc,
}

impl StallOwner {
    /// Short stable label, as `/status` and alert routing use it.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Destination => "destination",
            Self::Rustcdc => "rustcdc",
        }
    }
}

/// Transactions the source is receiving while they run, held until they commit.
///
/// PostgreSQL 14+ streams a large transaction before its commit (pgoutput v2); rustcdc
/// holds it and releases its rows only at the commit. This is what an operator sees in
/// the meantime instead of a bare idle verdict. Information, not a fault: nothing routes on it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct StreamedTransactions {
    /// Transactions open now.
    pub open: u64,
    /// Bytes held in memory across them.
    pub bytes_in_memory: u64,
    /// Bytes held in spill files across them.
    pub bytes_on_disk: u64,
    /// The open transaction with the most changes, if any is open.
    pub largest: Option<OpenTransaction>,
}

/// One transaction being received before its commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct OpenTransaction {
    /// The source's transaction id.
    pub xid: u64,
    /// Row changes and transactional messages received so far.
    pub changes: u64,
    /// Bytes held for it.
    pub bytes: u64,
    /// Whether it is held in a spill file rather than in memory.
    pub spilled: bool,
    /// When its first part arrived, as Unix milliseconds.
    pub started_at_ms: u64,
}

impl StreamedTransactions {
    /// Totals and the largest open transaction, as a connector reports them.
    pub fn new(
        open: u64,
        bytes_in_memory: u64,
        bytes_on_disk: u64,
        largest: Option<OpenTransaction>,
    ) -> Self {
        Self {
            open,
            bytes_in_memory,
            bytes_on_disk,
            largest,
        }
    }
}

impl OpenTransaction {
    /// One open transaction, as a connector reports it.
    pub fn new(xid: u64, changes: u64, bytes: u64, spilled: bool, started_at_ms: u64) -> Self {
        Self {
            xid,
            changes,
            bytes,
            spilled,
            started_at_ms,
        }
    }
}

/// PostgreSQL's `pg_replication_slots.wal_status`: how safe the slot's retained WAL is.
///
/// The progression is `Reserved` → `Extended` → `Unreserved` → `Lost`. `Unreserved` is the
/// last state in which the slot can still be saved: the WAL it needs is past
/// `max_slot_wal_keep_size` and is removed at the next checkpoint unless the pipeline
/// catches up first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SlotWalStatus {
    /// Within `max_wal_size`.
    Reserved,
    /// Past `max_wal_size`, still retained for the slot.
    Extended,
    /// Past `max_slot_wal_keep_size`: lost at the next checkpoint unless consumed.
    Unreserved,
    /// The WAL the slot needs has been removed. Terminal.
    Lost,
}

impl SlotWalStatus {
    /// Every state, in the order a slot moves through them.
    pub const ALL: &'static [SlotWalStatus] =
        &[Self::Reserved, Self::Extended, Self::Unreserved, Self::Lost];

    /// The spelling PostgreSQL uses in `pg_replication_slots.wal_status`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Reserved => "reserved",
            Self::Extended => "extended",
            Self::Unreserved => "unreserved",
            Self::Lost => "lost",
        }
    }

    /// Parse PostgreSQL's spelling. An unknown value is `None` rather than a guess, so a
    /// state a future server adds is reported as unknown instead of as a wrong known one.
    pub fn from_pg(value: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|status| status.as_str() == value)
    }
}

impl std::fmt::Display for SlotWalStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What decoding for this slot has cost the PostgreSQL primary, from
/// `pg_stat_replication_slots`: cumulative since the server last reset the slot's statistics.
///
/// A transaction that outgrows `logical_decoding_work_mem` is either spilled to the primary's
/// disk or, when the connector streams in-progress transactions, streamed. A counter the
/// server's row lacks or spells in a way this crate does not read is `None`, never zero.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SlotDecodingStats {
    /// Transactions spilled to the primary's disk (`spill_txns`).
    pub spill_transactions: Option<u64>,
    /// Bytes of decoded transactions spilled to the primary's disk (`spill_bytes`).
    pub spill_bytes: Option<u64>,
    /// In-progress transactions streamed to the connector (`stream_txns`).
    pub stream_transactions: Option<u64>,
    /// Bytes of in-progress transactions streamed (`stream_bytes`).
    pub stream_bytes: Option<u64>,
    /// Times decoding outgrew `logical_decoding_work_mem` (`mem_exceeded_count`,
    /// PostgreSQL 19+). `None` before 19.
    pub memory_exceeded: Option<u64>,
}

impl SlotDecodingStats {
    /// Counters as a connector read them; for test doubles of a [`StreamHandle`](crate::source::StreamHandle).
    pub fn new(
        spill_transactions: Option<u64>,
        spill_bytes: Option<u64>,
        stream_transactions: Option<u64>,
        stream_bytes: Option<u64>,
        memory_exceeded: Option<u64>,
    ) -> Self {
        Self {
            spill_transactions,
            spill_bytes,
            stream_transactions,
            stream_bytes,
            memory_exceeded,
        }
    }
}

/// A delivery failure the embedder reported, outstanding until the next commit.
#[derive(Debug, Clone)]
pub(crate) struct DeliveryFailure {
    pub(crate) since_ms: u64,
    pub(crate) attempts: u64,
    pub(crate) last_error: String,
}

impl std::fmt::Display for StallCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl HealthVerdict {
    /// Whether this verdict warrants operator attention.
    ///
    /// [`Idle`](HealthVerdict::Idle) is deliberately **not** alertable: a quiet database
    /// is the single most common cause of "no events", and paging on it trains operators
    /// to ignore the alert.
    pub fn is_alertable(&self) -> bool {
        matches!(self, Self::Stalled { .. })
    }

    /// Short stable label for metrics and dashboards.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Idle => "idle",
            Self::Stalled { .. } => "stalled",
            Self::NotRunning => "not_running",
        }
    }

    /// The stall signal that fired, or `None` for any other verdict.
    pub fn stall_cause(&self) -> Option<StallCause> {
        match self {
            Self::Stalled { cause, .. } => Some(*cause),
            _ => None,
        }
    }

    /// A stable identity for "is this the same verdict as before?".
    ///
    /// This is what a change-detecting caller — a log-on-transition guard, a state
    /// machine, a dashboard annotation — must compare, rather than the verdict itself.
    /// `PartialEq` on [`Stalled`](HealthVerdict::Stalled) includes the `reason` prose,
    /// which embeds elapsed milliseconds and therefore differs on every evaluation of
    /// one continuous stall.
    ///
    /// ```
    /// # use rustcdc::core::{HealthVerdict, StallCause};
    /// let first = HealthVerdict::Stalled {
    ///     cause: StallCause::PollLoopNotTurning,
    ///     reason: "no poll has returned for 32279ms".into(),
    /// };
    /// let a_tick_later = HealthVerdict::Stalled {
    ///     cause: StallCause::PollLoopNotTurning,
    ///     reason: "no poll has returned for 32381ms".into(),
    /// };
    ///
    /// assert_ne!(first, a_tick_later, "the prose moved");
    /// assert_eq!(first.change_key(), a_tick_later.change_key(), "the condition did not");
    /// ```
    pub fn change_key(&self) -> (&'static str, Option<StallCause>) {
        (self.as_str(), self.stall_cause())
    }
}

impl std::fmt::Display for RuntimeState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Idle => "idle",
            Self::Running => "running",
            Self::Stopping => "stopping",
            Self::Stopped => "stopped",
        })
    }
}

/// Embeddable admin snapshot for runtime introspection.
///
/// This struct is `#[non_exhaustive]`: new fields may be added in minor releases.
/// Use `..` in struct patterns and do not rely on exhaustive construction.
///
/// # Wire compatibility
///
/// Every additive field — the `Option`s, the collections and the counters — carries
/// `#[serde(default)]`, so a snapshot serialised by an older build still deserialises
/// here. `#[non_exhaustive]` promises additive change is non-breaking, and without those
/// defaults the `Deserialize` impl did not keep that promise: serde requires a field
/// unless it is told otherwise, `Option` included, so every field added to this struct
/// broke every stored, proxied or replayed snapshot with a missing-field error.
///
/// The identity fields (`state`, `capabilities`, `health`) are deliberately still
/// required. A snapshot that cannot say what state the runtime was in is not a snapshot
/// with a missing field, it is the wrong document, and defaulting it would turn a parse
/// error into a plausible-looking lie.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RuntimeAdminSnapshot {
    /// Connector type name (e.g. `"postgres"`, `"mysql"`). `None` when source is disabled.
    #[serde(default)]
    pub source_type: Option<String>,
    /// Current lifecycle state: `"idle"`, `"running"`, `"stopping"`, or `"stopped"`.
    pub state: String,
    /// `true` when the runtime is ready to serve events (Running + healthy source).
    pub readiness: bool,
    /// `true` when the runtime process is alive (not permanently failed).
    pub liveness: bool,
    /// Set of capabilities reported by the active connector.
    pub capabilities: ConnectorCapabilities,
    /// Number of events currently held in the in-memory event buffer.
    #[serde(default)]
    pub buffer_depth: usize,
    /// Number of events delivered to the caller but not yet acknowledged via `commit_ack`.
    #[serde(default)]
    pub in_flight_events: usize,
    /// `true` while a snapshot phase is active (initial bulk copy in progress).
    pub snapshot_active: bool,
    /// Live per-table incremental-snapshot progress, or `None` when none is in flight.
    ///
    /// Carries the snapshot id and, per table, the keyset cursor, completion flag and row
    /// and chunk counters — which is what turns "the runtime accepted 3 tables" into an
    /// answer to *how far along is it?* for a backfill that runs for hours.
    ///
    /// Read from the live driver, not from a persisted checkpoint, so it is current as of
    /// this snapshot rather than as of the last commit.
    #[serde(default)]
    pub incremental_snapshot: Option<crate::source::IncrementalSnapshotState>,
    /// `true` while a CDC change-stream connection is open.
    pub stream_active: bool,
    /// `true` once the snapshot-to-stream handoff has been completed at least once.
    pub handoff_complete: bool,
    /// Cumulative count of events polled from the source since `start()`. Never resets.
    #[serde(default)]
    pub total_events_polled: u64,
    /// Cumulative count of events committed (acknowledged) since `start()`. Never resets.
    #[serde(default)]
    pub total_events_committed: u64,
    /// Cumulative count of events suppressed by the idempotency guard since `start()`. Never resets.
    #[serde(default)]
    pub total_events_deduplicated: u64,
    /// Fingerprints the idempotency guard evicted because its window filled.
    ///
    /// Growing steadily means the window is too small for this deployment's replay
    /// distance: older duplicates stop being suppressed. Delivery stays at-least-once,
    /// but a sink relying on the guard will begin seeing repeats. Raise
    /// `IdempotencyOptions::capacity`. `None` when the guard is disabled.
    #[serde(default)]
    pub idempotency_evictions: Option<u64>,
    /// Events the idempotency guard passed through because it could not identify them.
    ///
    /// These come from tables with no primary key on connectors that supply no
    /// intra-transaction sequencing. The guard deliberately does not deduplicate them
    /// — dropping a distinct row is unrecoverable, whereas a duplicate is the
    /// documented at-least-once contract. `None` when the guard is disabled.
    #[serde(default)]
    pub idempotency_unidentifiable_passthrough: Option<u64>,
    /// Events permanently dropped by [`TransformErrorPolicy::Skip`].
    ///
    /// **Any non-zero value means data was lost.** A skipped event is dropped *and* the
    /// checkpoint advances past it, so it is never replayed. Alert on any increase.
    #[serde(default)]
    pub total_events_skipped: u64,
    /// Transform rules that have never matched anything since `start()`.
    ///
    /// A masking rule that never fires means a column is shipping in clear text; a
    /// routing rule that never fires means events are going to the default destination.
    /// Neither errors, so this is the only signal. **Non-empty is only meaningful after
    /// real traffic** — every rule is unmatched before the first event.
    ///
    /// See [`UnmatchedRule`](crate::transform::UnmatchedRule).
    #[serde(default)]
    pub unmatched_transform_rules: Vec<crate::transform::UnmatchedRule>,
    /// Derived health verdict.
    ///
    /// Use this for alerting rather than composing `state`, counters and timestamps by
    /// hand — `state` alone cannot distinguish a healthy idle connector from a stalled
    /// one. See [`HealthVerdict::is_alertable`].
    pub health: HealthVerdict,
    /// Unix epoch milliseconds when `start()` was last called. `None` before first start.
    #[serde(default)]
    pub started_at_ms: Option<u64>,
    /// Unix epoch milliseconds of the last returned `poll_event_batch` call, whether or
    /// not it produced events. `None` if never polled.
    ///
    /// This is the "is the poll loop turning?" signal, and the one
    /// [`HealthVerdict::Stalled`] check 2 measures. Pair it with
    /// [`last_delivery_at_ms`](Self::last_delivery_at_ms): a fresh poll timestamp and a
    /// stale delivery timestamp is a quiet source, which is
    /// [`HealthVerdict::Idle`] and not a fault.
    #[serde(default)]
    pub last_poll_at_ms: Option<u64>,
    /// Unix epoch milliseconds of the last `poll_event_batch` call that handed over at
    /// least one event. `None` if no event has been delivered in this run.
    ///
    /// Measured on the local clock at delivery, so it is comparable with
    /// [`last_poll_at_ms`](Self::last_poll_at_ms) and unaffected by source clock skew.
    /// This is what separates [`HealthVerdict::Healthy`] from [`HealthVerdict::Idle`].
    #[serde(default)]
    pub last_delivery_at_ms: Option<u64>,
    /// Unix epoch milliseconds of the last successful `commit_ack` call. `None` if never committed.
    #[serde(default)]
    pub last_commit_at_ms: Option<u64>,
    /// Age of the last durable checkpoint in milliseconds (None if never committed).
    #[serde(default)]
    pub checkpoint_age_ms: Option<u64>,
    /// Estimated replication lag from source in milliseconds (None if not available).
    #[serde(default)]
    pub replication_lag_ms: Option<u64>,
    /// Replication slot WAL lag in bytes (`pg_current_wal_lsn - confirmed_flush_lsn`).
    ///
    /// Only populated for PostgreSQL sources after the first idle-advance call.
    /// `None` means the lag has not yet been measured (the slot may still be behind).
    /// `Some(0)` means the slot is fully caught up to the current WAL write position.
    #[serde(default)]
    pub replication_slot_lag_bytes: Option<u64>,
    /// The replication slot's `wal_status`, from the last sample of the slot.
    ///
    /// Kept across a reconnect, and reported [`SlotWalStatus::Lost`] once the source has
    /// refused the slot as invalidated. `None` for sources without a slot and before the
    /// first sample.
    #[serde(default)]
    pub replication_slot_wal_status: Option<SlotWalStatus>,
    /// The replication slot's `safe_wal_size` in bytes: how much more WAL can be written
    /// before the slot is endangered. Negative once the slot is
    /// [`Unreserved`](SlotWalStatus::Unreserved); `None` when the server does not limit
    /// slot WAL (`max_slot_wal_keep_size = -1`) or nothing has been sampled.
    #[serde(default)]
    pub replication_slot_safe_wal_size_bytes: Option<i64>,
    /// What decoding for the slot has cost the source server, from the last sample: see
    /// [`SlotDecodingStats`]. Kept across a reconnect; `None` for sources without a slot.
    #[serde(default)]
    pub replication_slot_decoding: Option<SlotDecodingStats>,
    /// Transactions the source is receiving before their commit, when it streams them.
    ///
    /// `None` for a connector or protocol that does not stream in-progress transactions.
    pub streamed_transactions: Option<StreamedTransactions>,
}

/// Opaque token representing an in-flight batch prefix that may be committed.
///
/// Dropping an `AckToken` without passing it to [`CdcRuntime::commit_ack`] will
/// stall checkpoint progress indefinitely. The `#[must_use]` attribute ensures
/// the compiler emits a warning if the token is silently discarded.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "AckToken must be passed to CdcRuntime::commit_ack(); dropping it silently stalls the commit barrier"]
pub struct AckToken {
    delivery_id: u64,
    event_count: usize,
    /// Bumped by every successful commit against this delivery, so a token can be
    /// spent exactly once. See [`CdcRuntime::commit_ack`].
    epoch: u64,
}

impl AckToken {
    /// Number of events covered by this token.
    pub const fn len(&self) -> usize {
        self.event_count
    }

    /// Whether the token covers zero events.
    pub const fn is_empty(&self) -> bool {
        self.event_count == 0
    }

    /// Narrow this token to its first `accepted_count` events.
    ///
    /// Use this when a sink accepted part of a batch and not the rest: committing the
    /// narrowed token advances the checkpoint exactly as far as the sink actually got.
    ///
    /// # There is no remainder token
    ///
    /// A remainder token would be a loaded gun: acknowledging it claims events the caller
    /// has, by construction, just declined to process, and the checkpoint advances past
    /// them.
    ///
    /// The uncommitted tail is **redelivered** by the next
    /// [`CdcRuntime::poll_event_batch`] with a fresh token, which is the only way to
    /// get one. Nothing is lost by not holding it.
    ///
    /// # Errors
    ///
    /// Returns [`Error::CheckpointError`] unless `1 <= accepted_count <= self.len()`.
    pub fn accept_prefix(self, accepted_count: usize) -> Result<Self> {
        if accepted_count == 0 || accepted_count > self.event_count {
            return Err(Error::CheckpointError(format!(
                "ack token prefix must be between 1 and the token length ({}), got {accepted_count}",
                self.event_count
            )));
        }

        Ok(Self {
            delivery_id: self.delivery_id,
            event_count: accepted_count,
            epoch: self.epoch,
        })
    }
}

/// Describes whether an [`EventBatch`] requires an explicit checkpoint commit.
///
/// `commit_ack()` on [`CdcRuntime`] accepts either `AckMode` or an [`AckToken`]
/// directly (via [`From<AckToken>`]).
///
/// # Contract
///
/// | Variant | When returned | What caller must do |
/// |---|---|---|
/// | `Required(token)` | Non-empty batch with at-least-once delivery active | Call `runtime.commit_ack(mode)` or `runtime.commit_ack(token)`; omitting it stalls the commit barrier and blocks further checkpoint progress. |
/// | `NotRequired` | Empty batch, or source configured without at-least-once delivery (e.g. `RuntimeSourceConfig::Disabled`) | No action needed — omitting the call is safe and correct. |
///
/// # Example
///
/// ```no_run
/// # use rustcdc::{CdcRuntime, AckMode};
/// # async fn example(runtime: &mut CdcRuntime) -> rustcdc::Result<()> {
/// let batch = runtime.poll_event_batch().await?;
/// // Process events ...
/// // Then commit regardless of whether the batch was empty:
/// runtime.commit_ack(batch.ack_mode()).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "AckMode::Required must be passed to CdcRuntime::commit_ack(); ignoring it stalls the commit barrier"]
#[non_exhaustive]
pub enum AckMode {
    /// The batch must be acknowledged; `token` carries the delivery reference.
    Required(AckToken),
    /// No acknowledgement is needed for this batch.
    NotRequired,
}

impl AckMode {
    /// Return the inner token if acknowledgement is required.
    pub fn token(self) -> Option<AckToken> {
        match self {
            Self::Required(token) => Some(token),
            Self::NotRequired => None,
        }
    }

    /// Return `true` when the batch must be acknowledged.
    pub fn is_required(&self) -> bool {
        matches!(self, Self::Required(_))
    }
}

impl From<AckToken> for AckMode {
    fn from(token: AckToken) -> Self {
        Self::Required(token)
    }
}

impl From<Option<AckToken>> for AckMode {
    fn from(opt: Option<AckToken>) -> Self {
        match opt {
            Some(token) => Self::Required(token),
            None => Self::NotRequired,
        }
    }
}

/// A batch of CDC events delivered from [`CdcRuntime::poll_event_batch`].
///
/// Internally the events vector is reference-counted so that the runtime can
/// keep a copy in `pending_delivery` for replay without an O(n) clone per
/// delivery.  All public accessors expose the same slice/vec API as before.
///
/// Implements [`IntoIterator`] for both owned and borrowed use:
/// ```no_run
/// # use rustcdc::CdcRuntime;
/// # async fn example(runtime: &mut CdcRuntime) -> rustcdc::Result<()> {
/// let batch = runtime.poll_event_batch().await?;
/// for event in &batch {           // borrow
///     println!("{}", event.table);
/// }
/// let mode = batch.ack_mode();
/// runtime.commit_ack(mode).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialEq)]
#[must_use = "poll_event_batch() returns an EventBatch that must be acknowledged via commit_ack()"]
pub struct EventBatch {
    events: Arc<Vec<Event>>,
    /// Index of the first event in this batch within `events`.
    ///
    /// A redelivered batch is the *uncommitted suffix* of an in-flight delivery. Taking
    /// that suffix by cloning would deep-copy the slice on every re-poll; sharing the
    /// `Arc` and carrying an offset makes redelivery allocation-free. `benches/cdc_perf.rs`
    /// benchmarks this trade-off.
    offset: usize,
    ack_token: Option<AckToken>,
}

impl EventBatch {
    fn empty() -> Self {
        Self {
            events: Arc::new(Vec::new()),
            offset: 0,
            ack_token: None,
        }
    }

    /// Borrow the delivered events.
    pub fn events(&self) -> &[Event] {
        &self.events[self.offset..]
    }

    /// Consume the batch and return its events.
    ///
    /// Zero-copy when this batch covers the whole buffer and the runtime has already
    /// dropped its internal reference (via `commit_ack`); otherwise the events are
    /// cloned out of the shared buffer.
    pub fn into_events(self) -> Vec<Event> {
        if self.offset == 0 {
            Arc::try_unwrap(self.events).unwrap_or_else(|arc| (*arc).clone())
        } else {
            self.events[self.offset..].to_vec()
        }
    }

    /// Return the acknowledgement mode for this batch.
    ///
    /// - [`AckMode::Required`] — the batch contains events and at-least-once delivery is
    ///   active. You **must** call `runtime.commit_ack(batch.ack_mode())` to advance the
    ///   commit barrier. Omitting the call stalls checkpoint progress indefinitely.
    /// - [`AckMode::NotRequired`] — the batch is empty, or the source is configured without
    ///   at-least-once delivery. Calling `commit_ack` is a safe no-op in this case.
    ///
    /// Passing the return value directly to `commit_ack` is always correct:
    /// ```no_run
    /// # use rustcdc::CdcRuntime;
    /// # async fn example(runtime: &mut CdcRuntime) -> rustcdc::Result<()> {
    /// let batch = runtime.poll_event_batch().await?;
    /// runtime.commit_ack(batch.ack_mode()).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn ack_mode(&self) -> AckMode {
        match &self.ack_token {
            Some(token) => AckMode::Required(token.clone()),
            None => AckMode::NotRequired,
        }
    }

    /// Number of events in the batch.
    pub fn len(&self) -> usize {
        self.events.len() - self.offset
    }

    /// Whether the batch is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the smallest `ts` (milliseconds since epoch) across all events in this batch.
    ///
    /// Returns `None` when the batch is empty.
    pub fn oldest_event_source_timestamp_ms(&self) -> Option<u64> {
        self.events().iter().map(|e| e.ts).min()
    }

    /// Returns the largest `ts` (milliseconds since epoch) across all events in this batch.
    ///
    /// Returns `None` when the batch is empty.
    pub fn latest_event_source_timestamp_ms(&self) -> Option<u64> {
        self.events().iter().map(|e| e.ts).max()
    }

    /// Returns `true` if any event in this batch carries a key-only pre-image.
    ///
    /// Use this to decide whether to fetch full pre-images from the source before
    /// computing row diffs. When this returns `true`, at least one UPDATE or DELETE
    /// event in the batch carries only primary-key columns in `before`.
    pub fn has_key_only_befores(&self) -> bool {
        self.events().iter().any(|e| e.before.is_key_only())
    }

    /// Returns an iterator over references to events in this batch.
    ///
    /// Equivalent to `batch.events().iter()`.
    pub fn iter(&self) -> std::slice::Iter<'_, Event> {
        self.events().iter()
    }

    /// Returns a deduplicated, sorted list of table names present in this batch.
    ///
    /// Useful for routing decisions, per-table metrics, and conditional sink selection.
    ///
    /// ```no_run
    /// # use rustcdc::CdcRuntime;
    /// # async fn example(runtime: &mut CdcRuntime) -> rustcdc::Result<()> {
    /// let batch = runtime.poll_event_batch().await?;
    /// for table in batch.tables() {
    ///     println!("batch contains events for table: {table}");
    /// }
    /// # runtime.commit_ack(batch.ack_mode()).await
    /// # }
    /// ```
    pub fn tables(&self) -> Vec<&str> {
        let mut tables: Vec<&str> = self.events().iter().map(|e| e.table.as_str()).collect();
        tables.sort_unstable();
        tables.dedup();
        tables
    }

    /// Returns a deduplicated, sorted list of fully-qualified table names
    /// (`"schema.table"` or `"table"` when no schema is set).
    ///
    /// Useful when routing events to Kafka topics or per-table sinks where
    /// tables from different schemas must be distinguished.
    pub fn qualified_tables(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .events
            .iter()
            .map(|e| e.qualified_table_name())
            .collect();
        names.sort_unstable();
        names.dedup();
        names
    }

    /// Number of events in this batch that belong to the given table.
    ///
    /// The `table` parameter is matched against the unqualified `event.table` field.
    /// Use [`qualified_tables`](Self::qualified_tables) and filter `event.qualified_table_name()`
    /// when schema disambiguation is needed.
    pub fn event_count_for_table(&self, table: &str) -> usize {
        self.events().iter().filter(|e| e.table == table).count()
    }
}

impl<'a> IntoIterator for &'a EventBatch {
    type Item = &'a Event;
    type IntoIter = std::slice::Iter<'a, Event>;

    fn into_iter(self) -> Self::IntoIter {
        self.events().iter()
    }
}

impl IntoIterator for EventBatch {
    type Item = Event;
    type IntoIter = std::vec::IntoIter<Event>;

    fn into_iter(self) -> Self::IntoIter {
        Arc::try_unwrap(self.events)
            .unwrap_or_else(|arc| (*arc).clone())
            .into_iter()
    }
}

#[derive(Clone)]
struct PendingDelivery {
    delivery_id: u64,
    events: Arc<Vec<Event>>,
    /// Number of events from the front of `events` that have already been committed.
    committed_prefix: usize,
    /// Incremented by every successful commit against this delivery.
    ///
    /// `AckToken` is `Clone`, and `EventBatch::ack_mode(&self)` hands out a fresh copy
    /// on every call, so nothing in the type system stopped a caller from committing
    /// the same token twice. The second commit matched the delivery id, saw a shorter
    /// remaining prefix, and advanced the checkpoint over the *next* N events — events
    /// the caller had never seen. Silent data loss, from an ordinary double-ack.
    ack_epoch: u64,
}

/// Behavior when a transform stage returns an error for an event.
///
/// Controls how the runtime handles transformation failures during event processing.
/// This is a critical operational toggle for balancing reliability (halt on corruption)
/// against availability (skip and continue on transient errors).
///
/// **Default:** `Halt` — Fail-safe by default; embedders must explicitly opt-in to skip behavior.
///
/// # Variants
///
/// - **`Halt`** (default): Stop polling and immediately return an error to the caller.
///   Use this when data integrity is non-negotiable (e.g., fraud detection pipelines).
///   Errors are surfaced as `[`Error::TransformError`] with transform stage context.
///
/// - **`Skip`**: Log a warning and silently skip the failed event, continuing to the next event.
///   Use this for best-effort enrichment (e.g., adding geo-location tags). Dropped events
///   are counted in metrics (`transform_error_skipped_count`).
///
/// # Observability
///
/// Both policies emit structured logs and runtime error telemetry through
/// `MetricsCollector::record_error`, differing only in downstream runtime behavior.
///
/// # Example Configuration
///
/// ```ignore
/// # Halt on any transform error (production default)
/// config.with_transform_error_policy(TransformErrorPolicy::Halt)
///
/// # Skip failing events (dev/testing or lenient pipelines)
/// config.with_transform_error_policy(TransformErrorPolicy::Skip)
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TransformErrorPolicy {
    /// Surface the error to the caller and stop. The default, and the safe choice.
    Halt,
    /// Drop the failing event and continue.
    ///
    /// **This loses data.** A skipped event never reaches the commit barrier, so it gets
    /// no offset — but the events after it do, and the checkpoint persists the last
    /// accepted offset, which is *past* the skipped one. It is therefore never replayed.
    ///
    /// Selecting this requires a `dead_letter_handler`, so the loss is a deliberate,
    /// captured routing decision rather than a `warn!` line, and every skip increments
    /// `RuntimeAdminSnapshot::total_events_skipped`. Alert on any increase.
    Skip,
}

/// What the runtime does with an event that fails envelope validation at ingress.
///
/// Validation runs *before* a sink ever sees the event, so without a policy a permanently
/// invalid event never reaches the dead-letter handler: the poll returns `Err` and the
/// pipeline stops. The source's durable position cannot advance past an event that was
/// never accepted, so a restart replays the same record and stops again — an
/// unrecoverable loop whose only exits are data loss or disabling validation entirely.
///
/// [`Quarantine`](ValidationErrorPolicy::Quarantine) closes that: the offending event is
/// routed to the dead-letter handler and the pipeline advances past it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum ValidationErrorPolicy {
    /// Surface the error to the caller and stop. The default, and the safe choice.
    ///
    /// Correct when an invalid envelope means a connector bug you want to catch loudly.
    /// It does mean a single permanently-invalid record halts the pipeline for good.
    #[default]
    Halt,
    /// Route the failing event to the dead-letter handler and continue.
    ///
    /// **This loses the event from the stream.** It never reaches the commit barrier, so
    /// it gets no offset — but the events after it do, and the checkpoint persists the
    /// last accepted offset, which is *past* the quarantined one. It is therefore never
    /// replayed.
    ///
    /// Selecting this requires a `dead_letter_handler`, so the loss is a deliberate,
    /// captured routing decision rather than a `warn!` line, and every quarantine
    /// increments `RuntimeAdminSnapshot::total_events_skipped`. Alert on any increase.
    Quarantine,
}

impl ValidationErrorPolicy {
    /// Human-readable description of the policy.
    pub fn description(&self) -> &'static str {
        match self {
            Self::Halt => "halt on envelope validation error and return to caller",
            Self::Quarantine => "route invalid event to the dead-letter handler and continue",
        }
    }
}

impl TransformErrorPolicy {
    /// Human-readable description of the policy.
    pub fn description(&self) -> &'static str {
        match self {
            Self::Halt => "halt on transform error and return to caller",
            Self::Skip => "skip failing event, log warning, and continue",
        }
    }
}

impl std::fmt::Display for TransformErrorPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.description())
    }
}

/// Behavior when source confirmation fails after checkpoint durability is already guaranteed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PostCommitSourceConfirmPolicy {
    /// Keep ack successful once checkpoint commit is durable and emit warning telemetry.
    Continue,
    /// Return an error even though checkpoint durability already succeeded.
    FailFast,
}

impl PostCommitSourceConfirmPolicy {
    /// Human-readable description of the policy.
    pub fn description(&self) -> &'static str {
        match self {
            Self::Continue => "keep ack successful and emit warning",
            Self::FailFast => "return error after durable commit on confirmation failure",
        }
    }
}

impl std::fmt::Display for PostCommitSourceConfirmPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.description())
    }
}

/// Runtime configuration for embedded execution.
pub struct RuntimeConfig {
    /// Source configuration used by the runtime.
    pub source: RuntimeSourceConfig,
    /// Snapshot table list used on first run when no checkpoint exists.
    pub snapshot_tables: Vec<String>,
    /// Optional incremental (non-blocking) snapshot configuration.
    ///
    /// When set, runtime startup initializes stream ingestion through the connector's
    /// watermark-based incremental snapshot handle instead of the classic
    /// snapshot + handoff path.
    pub incremental_snapshot: Option<IncrementalSnapshotConfig>,
    /// Checkpoint backend owned by the runtime.
    pub checkpoint: Box<dyn crate::checkpoint::Checkpoint>,
    /// Schema history backend owned by the runtime.
    pub schema_history: Box<dyn SchemaHistory>,
    /// Explicit runtime options including observability and tuning defaults.
    pub options: RuntimeOptions,
}

impl RuntimeConfig {
    /// Create a config boxing the provided checkpoint and schema history implementations.
    pub fn new<C, H>(source: RuntimeSourceConfig, checkpoint: C, schema_history: H) -> Self
    where
        C: crate::checkpoint::Checkpoint + 'static,
        H: SchemaHistory + 'static,
    {
        Self {
            source,
            snapshot_tables: Vec::new(),
            incremental_snapshot: None,
            checkpoint: Box::new(checkpoint),
            schema_history: Box::new(schema_history),
            options: RuntimeOptions::default(),
        }
    }

    /// Replace the full runtime options surface.
    pub fn with_options(mut self, options: RuntimeOptions) -> Self {
        self.options = options;
        self
    }

    /// Replace the observability configuration.
    pub fn with_observability(mut self, observability: RuntimeObservability) -> Self {
        self.options = self.options.with_observability(observability);
        self
    }

    /// Override the metrics collector.
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsCollector>) -> Self {
        self.options.observability.metrics = metrics;
        self
    }

    /// Override the tracer.
    pub fn with_tracer(mut self, tracer: Arc<dyn EventTracer>) -> Self {
        self.options.observability.tracer = tracer;
        self
    }

    /// Override the maximum buffer size.
    pub fn with_max_buffer_size(mut self, max_buffer_size: usize) -> Self {
        self.options = self.options.with_max_buffer_size(max_buffer_size);
        self
    }

    /// Override the poll wait budget in milliseconds.
    pub fn with_max_poll_wait_ms(mut self, max_poll_wait_ms: u64) -> Self {
        self.options = self.options.with_max_poll_wait_ms(max_poll_wait_ms);
        self
    }

    /// Write the checkpoint at most once per `interval`; see
    /// [`RuntimeOptions::checkpoint_interval`].
    pub fn with_checkpoint_interval(mut self, interval: std::time::Duration) -> Self {
        self.options = self.options.with_checkpoint_interval(interval);
        self
    }

    /// Write the checkpoint once this many events are accepted; see
    /// [`RuntimeOptions::checkpoint_max_events`].
    pub fn with_checkpoint_max_events(mut self, max_events: u64) -> Self {
        self.options = self.options.with_checkpoint_max_events(max_events);
        self
    }

    /// Configure transform failure behavior. **Defaults to [`TransformErrorPolicy::Halt`].**
    ///
    /// # Operational Guidance
    ///
    /// - **Production:** Use `Halt` (default) to fail fast on data corruption.
    /// - **Staging/Testing:** Use `Skip` for tolerant evaluation (e.g., optional enrichment).
    /// - **Change at Runtime:** Policy is set at config time; to change behavior, recreate runtime.
    ///
    /// # Error Context
    ///
    /// Errors during transform execution include the transform's name and the event ID,
    /// enabling quick diagnosis. All failed events are logged regardless of policy.
    pub fn with_validation_error_policy(mut self, policy: ValidationErrorPolicy) -> Self {
        self.options = self.options.with_validation_error_policy(policy);
        self
    }

    /// Runtime behaviour when a transform stage returns an error.
    pub fn with_transform_error_policy(mut self, policy: TransformErrorPolicy) -> Self {
        self.options = self.options.with_transform_error_policy(policy);
        self
    }

    /// Configure post-commit source confirmation behavior.
    pub fn with_post_commit_source_confirm_policy(
        mut self,
        policy: PostCommitSourceConfirmPolicy,
    ) -> Self {
        self.options = self.options.with_post_commit_source_confirm_policy(policy);
        self
    }

    /// Configure runtime-level idempotency guard options.
    ///
    /// Duplicate detection runs before transform stages, so dedupe decisions
    /// are stable even when downstream transforms are nondeterministic.
    pub fn with_idempotency(mut self, idempotency: IdempotencyOptions) -> Self {
        self.options = self.options.with_idempotency(idempotency);
        self
    }

    /// Explicitly disable runtime-level duplicate suppression.
    pub fn with_idempotency_disabled(mut self) -> Self {
        self.options = self.options.with_idempotency_disabled();
        self
    }

    /// Enable or disable canonical event-envelope validation at runtime ingress.
    pub fn with_event_validation(mut self, enabled: bool) -> Self {
        self.options = self.options.with_event_validation(enabled);
        self
    }

    /// Configure runtime-managed schema-history retention after DDL persistence.
    pub fn with_schema_history_retention(mut self, retention: SchemaHistoryRetention) -> Self {
        self.options = self.options.with_schema_history_retention(retention);
        self
    }

    /// Configure snapshot tables for initial snapshot mode.
    pub fn with_snapshot_tables(mut self, snapshot_tables: Vec<String>) -> Self {
        self.snapshot_tables = snapshot_tables;
        self
    }

    /// Configure runtime startup to use incremental (non-blocking) snapshot mode.
    ///
    /// This supersedes the classic `with_snapshot_tables` bootstrapping path.
    /// Do not set both at once.
    pub fn with_incremental_snapshot(mut self, config: IncrementalSnapshotConfig) -> Self {
        self.incremental_snapshot = Some(config);
        self
    }
}

enum RuntimeSource {
    // Boxed, so `CdcRuntime` does not carry the largest connector's footprint regardless of
    // which one is configured — inline, the MySQL variant alone put 632 bytes into every
    // `CdcRuntime` and into every future that holds one across an await. This crate already
    // boxes futures on the poll path to keep them off the stack; paying for a connector
    // that is not even in use undoes that.
    #[cfg(feature = "postgres")]
    Postgres(Box<PostgresConnection>),
    #[cfg(feature = "mysql")]
    Mysql(Box<MysqlConnection>),
    #[cfg(feature = "sqlserver")]
    SqlServer(Box<SqlServerConnection>),
    Disabled,
    /// A source supplied by the embedder via [`CdcRuntime::register_source`].
    Custom(Box<dyn crate::source::Source>),
}

impl RuntimeSource {
    async fn connect(&self) -> Result<()> {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(source) => source.connect().await,
            #[cfg(feature = "mysql")]
            Self::Mysql(source) => source.connect().await,
            #[cfg(feature = "sqlserver")]
            Self::SqlServer(source) => source.connect().await,
            Self::Disabled => Err(Error::ConfigError(
                "runtime source is disabled in this build".into(),
            )),
            Self::Custom(source) => source.connect().await,
        }
    }

    async fn close(&self) {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(source) => source.close().await,
            #[cfg(feature = "mysql")]
            Self::Mysql(source) => source.close().await,
            #[cfg(feature = "sqlserver")]
            Self::SqlServer(source) => source.close().await,
            Self::Disabled => {}
            Self::Custom(source) => source.close().await,
        }
    }

    #[allow(unused_variables)]
    async fn start_snapshot(&mut self, tables: &[String]) -> Result<Box<dyn SnapshotHandle>> {
        let refs = tables.iter().map(String::as_str).collect::<Vec<_>>();
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(source) => source.start_snapshot(&refs).await,
            #[cfg(feature = "mysql")]
            Self::Mysql(source) => source.start_snapshot(&refs).await,
            #[cfg(feature = "sqlserver")]
            Self::SqlServer(source) => source.start_snapshot(&refs).await,
            Self::Disabled => Err(Error::ConfigError(
                "runtime source is disabled in this build".into(),
            )),
            Self::Custom(source) => source.start_snapshot(&refs).await,
        }
    }

    #[allow(unused_variables)]
    async fn start_snapshot_from_checkpoint(
        &mut self,
        tables: &[String],
        resume_from: &dyn Offset,
    ) -> Result<Box<dyn SnapshotHandle>> {
        let refs = tables.iter().map(String::as_str).collect::<Vec<_>>();
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(source) => {
                source
                    .start_snapshot_from_checkpoint(&refs, Some(resume_from))
                    .await
            }
            #[cfg(feature = "mysql")]
            Self::Mysql(source) => {
                source
                    .start_snapshot_from_checkpoint(&refs, Some(resume_from))
                    .await
            }
            #[cfg(feature = "sqlserver")]
            Self::SqlServer(source) => {
                source
                    .start_snapshot_from_checkpoint(&refs, Some(resume_from))
                    .await
            }
            Self::Disabled => Err(Error::ConfigError(
                "runtime source is disabled in this build".into(),
            )),
            Self::Custom(source) => {
                source
                    .start_snapshot_from_checkpoint(&refs, Some(resume_from))
                    .await
            }
        }
    }

    #[allow(unused_variables)]
    async fn start_stream(
        &mut self,
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn StreamHandle>> {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(source) => source.start_stream(resume_from).await,
            #[cfg(feature = "mysql")]
            Self::Mysql(source) => source.start_stream(resume_from).await,
            #[cfg(feature = "sqlserver")]
            Self::SqlServer(source) => source.start_stream(resume_from).await,
            Self::Disabled => Err(Error::ConfigError(
                "runtime source is disabled in this build".into(),
            )),
            Self::Custom(source) => source.start_stream(resume_from).await,
        }
    }

    #[allow(unused_variables)]
    async fn start_incremental_snapshot(
        &mut self,
        config: IncrementalSnapshotConfig,
        resume_from: Option<&dyn Offset>,
    ) -> Result<Box<dyn StreamHandle>> {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(source) => source.start_incremental_snapshot(config, resume_from).await,
            #[cfg(feature = "mysql")]
            Self::Mysql(source) => source.start_incremental_snapshot(config, resume_from).await,
            #[cfg(feature = "sqlserver")]
            Self::SqlServer(source) => source.start_incremental_snapshot(config, resume_from).await,
            Self::Disabled => Err(Error::ConfigError(
                "runtime source is disabled in this build".into(),
            )),
            Self::Custom(_) => Err(Error::ConfigError(
                "incremental snapshot startup is not available for a custom source. \
                 The DBLog watermark algorithm needs connector-native watermark queries \
                 that the Source trait does not expose; use snapshot_tables for a \
                 blocking initial snapshot instead."
                    .into(),
            )),
        }
    }

    #[allow(unused_variables)]
    async fn perform_handoff(
        &mut self,
        snapshot: &mut dyn SnapshotHandle,
        stream: &mut dyn StreamHandle,
    ) -> Result<HandoffResult> {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(source) => source.perform_handoff(snapshot, stream).await,
            #[cfg(feature = "mysql")]
            Self::Mysql(source) => source.perform_handoff(snapshot, stream).await,
            #[cfg(feature = "sqlserver")]
            Self::SqlServer(source) => source.perform_handoff(snapshot, stream).await,
            Self::Disabled => Err(Error::ConfigError(
                "runtime source is disabled in this build".into(),
            )),
            Self::Custom(source) => source.perform_handoff(snapshot, stream).await,
        }
    }
}

/// Embedded runtime for source orchestration.
pub struct CdcRuntime {
    config: RuntimeConfig,
    state: RuntimeState,
    injected_events: VecDeque<Event>,
    pending_source_events: VecDeque<Event>,
    next_delivery_id: u64,
    pending_delivery: Option<PendingDelivery>,
    /// Events covered by the durable (or deferred) checkpoint, over every run.
    committed_events: u64,
    source: RuntimeSource,
    snapshot: Option<Box<dyn SnapshotHandle>>,
    stream: Option<Box<dyn StreamHandle>>,
    handoff_complete: bool,
    /// The open handles may have moved past events nobody received, so the next read opens
    /// the source again from the durable checkpoint.
    reopen_source: bool,
    /// The stream position the durable checkpoint covers, as far as a poll without events has
    /// looked; see `checkpoint_quiet_position`.
    quiet_position: Option<crate::checkpoint::StoredCheckpointRecord>,
    started_at_ms: Option<u64>,
    last_poll_at_ms: Option<u64>,
    /// Local clock at the last poll that handed over at least one event.
    ///
    /// Deliberately distinct from `last_poll_at_ms` (every poll) and from
    /// `last_source_event_ts_ms` (the *source's* own timestamp, which is subject to clock
    /// skew and is absent on sources that do not stamp events). Health uses this one to
    /// separate `Healthy` from `Idle`, because "have events arrived recently" has to be
    /// measured on the clock that also produces `now_ms`.
    last_delivery_at_ms: Option<u64>,
    last_source_event_ts_ms: Option<u64>,
    last_commit_at_ms: Option<u64>,
    /// Set while the embedder reports that a batch is failing to deliver. See
    /// [`StallCause::DeliveryFailing`].
    delivery_failure: Option<DeliveryFailure>,
    /// Why the source refused the replication slot as invalidated, once it has. See
    /// [`StallCause::SourcePositionLost`].
    source_position_lost: Option<String>,
    /// Last sampled slot state, kept across a reconnect: the stream that sampled it is
    /// dropped exactly when the state matters.
    last_slot_wal_status: Option<SlotWalStatus>,
    last_slot_safe_wal_size_bytes: Option<i64>,
    last_slot_decoding: Option<SlotDecodingStats>,
    total_events_polled: u64,
    total_events_committed: u64,
    total_events_deduplicated: u64,
    /// Events dropped by [`TransformErrorPolicy::Skip`].
    ///
    /// The docs promised a `transform_error_skipped_count` metric that did not exist
    /// anywhere in the crate, so an operator following them built an alert on a metric
    /// that was never emitted. Skipped events are unrecoverable (the checkpoint advances
    /// past them), which makes this the one counter that must not be missing.
    total_events_skipped: u64,
    last_checkpoint_saved_at_ms: Option<u64>,
    transform_pipeline: TransformPipeline,
    idempotency_guard: Option<EventIdempotencyGuard>,
    /// Events read but not delivered yet, which the guard must not remember if they are lost.
    queued_fingerprints: Fingerprints,
    /// Registered sink that is closed (with the configured timeout) during
    /// [`stop`](CdcRuntime::stop), [`force_stop`](CdcRuntime::force_stop), and
    /// [`drain_and_stop`](CdcRuntime::drain_and_stop).
    ///
    /// Wrapped in `Mutex` so that `CdcRuntime` remains `Sync` (required by
    /// `BoxStream::boxed` used in the poll path).
    registered_sink: Option<std::sync::Mutex<BoxedSink>>,
    /// Control-channel endpoint backing [`CdcRuntime::control_handle`].
    control: control::ControlEndpoint,
    /// LSN that was durably checkpointed but which the source refused to confirm.
    ///
    /// A failed `confirm_lsn` leaves the source replaying events the runtime has
    /// already committed. The idempotency guard then suppresses every one of them —
    /// they were fingerprinted on the first pass — so the poll loop returns empty
    /// forever while liveness and readiness both report healthy. That is a silent,
    /// unbounded stall, and on PostgreSQL it accumulates WAL on the primary.
    ///
    /// Retaining the LSN lets the next poll retry the confirmation before dedup runs,
    /// which is what breaks the loop. If it cannot be confirmed, the runtime reports
    /// not-ready and fails loud rather than idling.
    pending_confirmation_lsn: Option<u64>,
    /// Source position of a checkpoint written into a transaction that has not committed yet;
    /// see [`CdcRuntime::confirm_external_commit`]. Never told to the source before it has.
    awaiting_external_commit: Option<u64>,
    /// Consecutive polls that produced events but had every one suppressed by the
    /// idempotency guard while `pending_confirmation_lsn` was set.
    unconfirmed_stall_polls: u32,
    /// What `commit_ack` accepted but has not yet made durable; see
    /// [`RuntimeOptions::checkpoint_interval`].
    deferred: DeferredCheckpoint,
    /// The row-shape id the schema history last holds, per `schema.table`; see
    /// [`record_row_shape`](CdcRuntime::record_row_shape).
    recorded_shapes: std::collections::HashMap<String, String>,
}

/// The accepted-but-not-durable tail of the commit path.
///
/// Only the latest checkpoint write is kept: each one supersedes the one before, so writing
/// the last is the same as writing them all.
struct DeferredCheckpoint {
    save: Option<(Box<dyn Offset>, u64)>,
    /// Source position to confirm once `save` is durable — never before.
    confirmation_lsn: Option<u64>,
    events: u64,
    last_durable_at: tokio::time::Instant,
}

impl DeferredCheckpoint {
    fn new() -> Self {
        Self {
            save: None,
            confirmation_lsn: None,
            events: 0,
            last_durable_at: tokio::time::Instant::now(),
        }
    }

    fn is_empty(&self) -> bool {
        self.save.is_none() && self.confirmation_lsn.is_none()
    }
}

/// Consecutive fully-suppressed polls tolerated before a stalled, unconfirmed
/// source position is escalated from a warning to a hard error.
pub(crate) const UNCONFIRMED_STALL_POLL_LIMIT: u32 = 3;

/// Multiple of `max_poll_wait_ms` after which a non-completing poll is a stall.
///
/// Generous on purpose: a slow-but-working poll must never be reported as stalled, or
/// the verdict becomes noise and operators stop trusting it.
const HEALTH_POLL_STALL_MULTIPLIER: u64 = 6;

/// Floor for the *derived* stall threshold, so a very small `max_poll_wait_ms` cannot
/// produce a threshold short enough to fire on normal scheduling jitter.
const HEALTH_MIN_POLL_STALL_MS: u64 = 30_000;

/// Floor for an *explicitly configured* stall threshold.
///
/// Lower than the derived floor on purpose. An operator who names a number has made a
/// judgement about their own source's latency, and a high-throughput pipeline with a
/// sub-second poll interval can legitimately want five-second detection. The floor that
/// remains is only there to reject values no deployment can satisfy: below this, the
/// verdict is measuring the health-check interval rather than the pipeline.
pub const HEALTH_MIN_CONFIGURABLE_STALL_MS: u64 = 1_000;

impl CdcRuntime {
    fn observability(&self) -> &RuntimeObservability {
        &self.config.options.observability
    }

    fn record_runtime_error(&self, context: &str, error: &Error) {
        self.observability().metrics.record_error(error, context);
    }

    /// Latch [`StallCause::SourcePositionLost`] from an error, if it says the slot is gone.
    fn note_source_position_lost(&mut self, error: &Error) {
        if error.source_kind() == Some(crate::core::SourceErrorKind::SlotInvalidated) {
            self.source_position_lost = Some(error.report().to_string());
            self.last_slot_wal_status = Some(SlotWalStatus::Lost);
        }
    }

    /// Copy the stream's slot sample onto the runtime, which outlives the stream.
    fn capture_slot_state(&mut self) {
        let Some(stream) = self.stream.as_ref() else {
            return;
        };
        if let Some(status) = stream.replication_slot_wal_status() {
            self.last_slot_wal_status = Some(status);
            self.last_slot_safe_wal_size_bytes = stream.replication_slot_safe_wal_size_bytes();
            self.last_slot_decoding = stream.replication_slot_decoding();
        }
    }

    fn record_replication_lag_metric(&self) {
        if let Some(lag_ms) = self.estimate_replication_lag_ms() {
            let lag_events = self.injected_events.len().saturating_add(
                self.pending_delivery
                    .as_ref()
                    .map_or(0, |pending| pending.events.len()),
            ) as u64;
            self.observability()
                .metrics
                .record_replication_lag_ms(lag_ms, lag_events);
        }

        // Record slot lag bytes if available from the last idle-advance cycle.
        if let Some(lag_bytes) = self
            .stream
            .as_ref()
            .and_then(|s| s.replication_slot_lag_bytes())
        {
            self.observability()
                .metrics
                .record_replication_slot_lag_bytes(lag_bytes);
        }
    }

    fn event_trace_id(event: &Event) -> String {
        format!(
            "{}:{}:{}:{}",
            event.source.source_name, event.table, event.source.offset, event.ts
        )
    }

    /// Create a new runtime.
    pub fn new(config: RuntimeConfig) -> Result<Self> {
        if config.options.max_buffer_size == 0 {
            return Err(Error::ConfigError(
                "max_buffer_size must be greater than zero".into(),
            ));
        }

        // An explicit stall threshold is checked here, at construction, rather than left
        // to fire as a mystery page at 3am. Both bounds reject the same failure from
        // opposite ends: a threshold that reports a healthy pipeline as stalled.
        if let Some(threshold_ms) = config.options.health_stall_threshold_ms {
            if threshold_ms < HEALTH_MIN_CONFIGURABLE_STALL_MS {
                return Err(Error::ConfigError(format!(
                    "health_stall_threshold_ms ({threshold_ms}) is below the {HEALTH_MIN_CONFIGURABLE_STALL_MS}ms \
                     minimum; below that the verdict measures the health-check interval rather than the pipeline, \
                     and Stalled is the verdict that pages someone"
                )));
            }
            if threshold_ms <= config.options.max_poll_wait_ms {
                return Err(Error::ConfigError(format!(
                    "health_stall_threshold_ms ({threshold_ms}) must be greater than max_poll_wait_ms ({}); \
                     a threshold inside the poll budget reports a poll that is merely slow as a stalled pipeline",
                    config.options.max_poll_wait_ms
                )));
            }
        }

        if !config.snapshot_tables.is_empty() && config.incremental_snapshot.is_some() {
            return Err(Error::ConfigError(
                "snapshot_tables and incremental_snapshot are mutually exclusive — use one or the other, not both".into(),
            ));
        }

        // `Skip` without somewhere to put the skipped events is silent data loss.
        //
        // A skipped event never reaches the commit barrier, so it never gets an offset
        // — but the events *after* it do, and `commit` persists the last accepted
        // offset, which is past the skipped one. The event is therefore never replayed
        // on restart: it is gone permanently. Out of the box the only trace was a
        // `warn!` log line.
        //
        // Requiring a dead-letter handler makes that a deliberate, captured routing
        // decision rather than an invisible one.
        if matches!(
            config.options.transform_error_policy,
            TransformErrorPolicy::Skip
        ) && config.options.dead_letter_handler.is_none()
        {
            return Err(Error::ConfigError(
                "TransformErrorPolicy::Skip requires a dead-letter handler. A skipped event \
                 is dropped *and* the checkpoint advances past it, so it is never replayed — \
                 without a handler the event is lost permanently with only a log line. \
                 Configure RuntimeOptions::with_dead_letter_handler(...) to capture skipped \
                 events, or use TransformErrorPolicy::Halt to stop on transform errors."
                    .into(),
            ));
        }

        // Same reasoning as `TransformErrorPolicy::Skip` above: the checkpoint advances
        // past a quarantined event, so without a handler it is lost permanently.
        if matches!(
            config.options.validation_error_policy,
            ValidationErrorPolicy::Quarantine
        ) && config.options.dead_letter_handler.is_none()
        {
            return Err(Error::ConfigError(
                "ValidationErrorPolicy::Quarantine requires a dead-letter handler. An \
                 invalid event is dropped *and* the checkpoint advances past it, so it is \
                 never replayed — without a handler the event is lost permanently with only \
                 a log line. Configure RuntimeOptions::with_dead_letter_handler(...) to \
                 capture quarantined events, or use ValidationErrorPolicy::Halt to stop on \
                 validation errors."
                    .into(),
            ));
        }

        let capabilities = config.source.capabilities();
        // Skip capability checks for Disabled sources (used in tests with mock sources).
        if !matches!(config.source, RuntimeSourceConfig::Disabled) {
            if !config.snapshot_tables.is_empty() && !capabilities.snapshot {
                return Err(Error::ConfigError(
                    "configured source does not support snapshot mode".into(),
                ));
            }
            if !config.snapshot_tables.is_empty() && !capabilities.handoff {
                return Err(Error::ConfigError(
                    "configured source does not support snapshot-to-stream handoff".into(),
                ));
            }
        }

        // Validate the retry policy early so callers get a clear error at construction
        // time rather than a subtle misconfiguration silently surviving into the poll loop.
        if let Some(retry) = config.options.connection_retry {
            retry.validate()?;
        }

        let source = Self::build_source(&config)?;
        let idempotency_guard = Self::build_idempotency_guard(&config.options)?;
        Ok(Self {
            committed_events: 0,
            config,
            state: RuntimeState::Idle,
            injected_events: VecDeque::new(),
            pending_source_events: VecDeque::new(),
            next_delivery_id: 1,
            pending_delivery: None,
            source,
            snapshot: None,
            stream: None,
            handoff_complete: false,
            reopen_source: false,
            quiet_position: None,
            started_at_ms: None,
            last_poll_at_ms: None,
            last_delivery_at_ms: None,
            last_source_event_ts_ms: None,
            last_commit_at_ms: None,
            delivery_failure: None,
            source_position_lost: None,
            last_slot_wal_status: None,
            last_slot_safe_wal_size_bytes: None,
            last_slot_decoding: None,
            total_events_polled: 0,
            total_events_committed: 0,
            total_events_deduplicated: 0,
            total_events_skipped: 0,
            last_checkpoint_saved_at_ms: None,
            pending_confirmation_lsn: None,
            awaiting_external_commit: None,
            unconfirmed_stall_polls: 0,
            deferred: DeferredCheckpoint::new(),
            recorded_shapes: std::collections::HashMap::new(),
            transform_pipeline: TransformPipeline::default(),
            idempotency_guard,
            queued_fingerprints: Fingerprints::default(),
            registered_sink: None,
            control: control::ControlEndpoint::new(),
        })
    }

    fn build_idempotency_guard(options: &RuntimeOptions) -> Result<Option<EventIdempotencyGuard>> {
        let Some(idempotency) = options.idempotency else {
            return Ok(None);
        };

        let guard = EventIdempotencyGuard::new(idempotency.capacity)?;
        let guard = if let Some(ttl_ms) = idempotency.ttl_ms {
            guard.with_ttl_ms(ttl_ms)?
        } else {
            guard
        };

        Ok(Some(guard))
    }

    fn build_source(config: &RuntimeConfig) -> Result<RuntimeSource> {
        match &config.source {
            #[cfg(feature = "postgres")]
            RuntimeSourceConfig::Postgres(source) => Ok(RuntimeSource::Postgres(Box::new(
                PostgresConnection::new(source.clone()),
            ))),
            #[cfg(feature = "mysql")]
            RuntimeSourceConfig::Mysql(source) => Ok(RuntimeSource::Mysql(Box::new(
                MysqlConnection::new(source.clone()),
            ))),
            #[cfg(feature = "mariadb")]
            RuntimeSourceConfig::MariaDb(source) => Ok(RuntimeSource::Mysql(Box::new(
                MysqlConnection::new(source.clone().into_inner()),
            ))),
            #[cfg(feature = "sqlserver")]
            RuntimeSourceConfig::SqlServer(source) => Ok(RuntimeSource::SqlServer(Box::new(
                SqlServerConnection::new(source.clone()),
            ))),
            RuntimeSourceConfig::Disabled => Ok(RuntimeSource::Disabled),
        }
    }

    /// Add a **synchronous** transform stage applied to polled events.
    ///
    /// Prefer this. Every transform this crate ships is synchronous, and the sync path
    /// avoids a boxed future per event on the hottest path in the library.
    pub fn add_transform(&mut self, transform: Box<dyn crate::transform::Transform>) {
        self.transform_pipeline.add_transform(transform);
    }

    /// Add an **async** transform stage applied to polled events.
    ///
    /// For a stage that genuinely must `await` — a WASM sandbox, a network enrichment
    /// lookup. See [`crate::transform::AsyncTransform`].
    pub fn add_async_transform(&mut self, transform: Box<dyn crate::transform::AsyncTransform>) {
        self.transform_pipeline.add_async_transform(transform);
    }

    /// Give the runtime the sink it should deliver to.
    ///
    /// A registered sink is driven by [`run_to_completion`](CdcRuntime::run_to_completion)
    /// and closed — with [`RuntimeOptions::sink_close_timeout_ms`] if one is configured
    /// — by [`stop`](CdcRuntime::stop), [`force_stop`](CdcRuntime::force_stop) and
    /// [`drain_and_stop`](CdcRuntime::drain_and_stop).
    ///
    /// Registering is not required. Driving [`poll_event_batch`](CdcRuntime::poll_event_batch)
    /// and [`commit_ack`](CdcRuntime::commit_ack) yourself stays fully supported, and is
    /// the right choice when the write has to be coordinated with something the runtime
    /// cannot see — your own transaction, a two-phase commit, a fan-out with per-branch
    /// error handling.
    ///
    /// Replaces any previously registered sink. The replaced sink is **dropped**
    /// without being closed — call `close` on it first if graceful close matters.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use rustcdc::{CdcRuntime, sink::StdoutSink};
    /// # use rustcdc::CancellationToken;
    /// # async fn example(runtime: &mut CdcRuntime) -> rustcdc::Result<()> {
    /// runtime.register_sink(StdoutSink::new());
    /// runtime.start().await?;
    /// runtime.run_to_completion(CancellationToken::new()).await?;
    /// runtime.stop().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn register_sink<S: crate::sink::SinkAdapter + 'static>(&mut self, sink: S) {
        self.registered_sink = Some(std::sync::Mutex::new(BoxedSink::new(sink)));
    }

    /// Drive the runtime from a source this crate does not ship.
    ///
    /// Replaces whatever source the [`RuntimeConfig`] selected. Everything the runtime
    /// provides — the commit barrier, checkpointing, transforms, the idempotency
    /// guard, health verdicts, metrics — applies unchanged to a third-party
    /// [`Source`](crate::source::Source).
    ///
    /// Call this **before** [`CdcRuntime::start`]; the source is connected during
    /// `start()`.
    ///
    /// # Checkpoint offsets
    ///
    /// The runtime derives the checkpoint offset from the delivered event for the
    /// connectors it knows. For a custom source it persists `Event::source.offset` verbatim
    /// under [`Source::source_type`](crate::source::Source::source_type), so that field must
    /// be a complete, resumable position — the same string your `start_stream(resume_from)`
    /// is able to resume from.
    ///
    /// Implement [`StreamHandle::position_offset`](crate::source::StreamHandle::position_offset)
    /// if a stream started without a position begins at the live head of the log. The runtime
    /// saves it before the first read; without it, a run that commits nothing leaves no
    /// record of where it began, and the next one skips what was written in between.
    pub fn register_source(&mut self, source: Box<dyn crate::source::Source>) {
        self.source = RuntimeSource::Custom(source);
    }

    /// Replace the runtime source with a mock for testing.
    #[cfg(test)]
    pub(crate) fn inject_mock_source(&mut self, source: Box<dyn crate::source::Source>) {
        self.register_source(source);
    }
}

mod control;
mod runtime_admin;
mod runtime_lifecycle;
mod runtime_poll;
mod runtime_shapes;
mod runtime_source;

pub use control::RuntimeControl;
pub use runtime_admin::write_runtime_metrics_prometheus;

#[cfg(test)]
mod tests {
    use super::{HEALTH_MIN_CONFIGURABLE_STALL_MS, HEALTH_MIN_POLL_STALL_MS, StallCause};
    use crate::core::{BeforeImage, ValidationErrorPolicy};
    #[cfg(feature = "encryption")]
    use ahash::AHashMap as HashMap;
    use async_trait::async_trait;
    use futures_util::StreamExt;
    use serde_json::json;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    #[cfg(feature = "encryption")]
    use crate::transform::{MaskHashConfig, MaskHashTransform, MaskRule};
    use crate::{
        checkpoint::{Checkpoint, InMemoryCheckpoint},
        core::{
            EVENT_ENVELOPE_VERSION, Event, EventTracer, HealthVerdict, MetricsCollector,
            NoOpEventTracer, NoOpMetricsCollector, Operation, SnapshotMetadata, SourceMetadata,
        },
        ddl_capture::DdlDialect,
        schema_history::{InMemorySchemaHistory, SchemaHistoryRetention},
        transform::Transform,
    };

    #[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlserver"))]
    use crate::checkpoint::FileCheckpoint;

    use super::{
        AckMode, CdcRuntime, ConnectionRetryPolicy, EventBatch, IdempotencyOptions, RuntimeConfig,
        RuntimeObservability, RuntimeSourceConfig, RuntimeState, SlotDecodingStats, SlotWalStatus,
        TransformErrorPolicy,
    };
    use crate::core::Error;

    #[cfg(feature = "postgres")]
    use super::{PostCommitSourceConfirmPolicy, RuntimeSource};

    fn event() -> Event {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or_default();
        Event {
            before: BeforeImage::Unavailable,
            after: Some(json!({"id": 1})),
            op: Operation::Read,
            source: SourceMetadata {
                source_name: "mock".into(),
                offset: "1".into(),
                timestamp: now,
            },
            ts: now,
            schema: Some("public".into()),
            table: "users".into(),
            primary_key: Some(vec!["id".into()]),
            snapshot: None,
            transaction: None,
            envelope_version: EVENT_ENVELOPE_VERSION,
            shape: None,
            unavailable_columns: Vec::new(),
        }
    }

    #[derive(Debug, Default)]
    struct RecordingMetricsState {
        event_processed_calls: usize,
        checkpoint_commits: usize,
        replication_lag_calls: usize,
        error_contexts: Vec<String>,
    }

    #[derive(Clone)]
    struct RecordingMetrics {
        state: Arc<Mutex<RecordingMetricsState>>,
    }

    impl RecordingMetrics {
        fn new(state: Arc<Mutex<RecordingMetricsState>>) -> Self {
            Self { state }
        }
    }

    impl MetricsCollector for RecordingMetrics {
        fn record_event_processed(&self, _op: Operation, _latency_ms: u64) {
            let mut state = self
                .state
                .lock()
                .expect("recording metrics mutex should not be poisoned");
            state.event_processed_calls += 1;
        }

        fn record_checkpoint_committed(&self, _event_count: u64, _latency_ms: u64) {
            let mut state = self
                .state
                .lock()
                .expect("recording metrics mutex should not be poisoned");
            state.checkpoint_commits += 1;
        }

        fn record_replication_lag_ms(&self, _lag_ms: u64, _lag_events: u64) {
            let mut state = self
                .state
                .lock()
                .expect("recording metrics mutex should not be poisoned");
            state.replication_lag_calls += 1;
        }

        fn record_replication_slot_lag_bytes(&self, _lag_bytes: u64) {}

        fn record_error(&self, _error: &crate::core::Error, context: &str) {
            let mut state = self
                .state
                .lock()
                .expect("recording metrics mutex should not be poisoned");
            state.error_contexts.push(context.to_string());
        }
    }

    #[derive(Debug, Default)]
    struct RecordingTracerState {
        event_starts: Vec<String>,
        event_ends: Vec<(String, String)>,
        checkpoint_states: Vec<String>,
    }

    #[derive(Clone)]
    struct RecordingTracer {
        state: Arc<Mutex<RecordingTracerState>>,
    }

    impl RecordingTracer {
        fn new(state: Arc<Mutex<RecordingTracerState>>) -> Self {
            Self { state }
        }
    }

    impl EventTracer for RecordingTracer {
        fn trace_event_start(&self, event_id: &str) {
            let mut state = self
                .state
                .lock()
                .expect("recording tracer mutex should not be poisoned");
            state.event_starts.push(event_id.to_string());
        }

        fn trace_event_end(&self, event_id: &str, status: &str) {
            let mut state = self
                .state
                .lock()
                .expect("recording tracer mutex should not be poisoned");
            state
                .event_ends
                .push((event_id.to_string(), status.to_string()));
        }

        fn trace_checkpoint_barrier(&self, state_label: &str) {
            let mut state = self
                .state
                .lock()
                .expect("recording tracer mutex should not be poisoned");
            state.checkpoint_states.push(state_label.to_string());
        }
    }

    #[test]
    fn runtime_config_defaults_to_explicit_noop_observability() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);

        let default_metrics: Arc<dyn MetricsCollector> = Arc::new(NoOpMetricsCollector);
        let default_tracer: Arc<dyn EventTracer> = Arc::new(NoOpEventTracer);

        assert_eq!(
            Arc::strong_count(&config.options.observability.metrics),
            Arc::strong_count(&default_metrics)
        );
        assert_eq!(
            Arc::strong_count(&config.options.observability.tracer),
            Arc::strong_count(&default_tracer)
        );
        assert_eq!(config.options.max_buffer_size, 10_000);
        assert_eq!(config.options.max_poll_wait_ms, 5_000);
        assert_eq!(
            config.options.transform_error_policy,
            TransformErrorPolicy::Halt
        );
        let idempotency = config
            .options
            .idempotency
            .expect("default idempotency enabled");
        assert_eq!(
            idempotency.capacity,
            super::DEFAULT_RUNTIME_IDEMPOTENCY_CAPACITY
        );
        assert!(idempotency.ttl_ms.is_none());
    }

    #[test]
    fn runtime_config_can_disable_default_idempotency() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_idempotency_disabled();

        assert!(config.options.idempotency.is_none());
    }

    #[test]
    fn runtime_config_can_replace_observability_explicitly() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let observability = RuntimeObservability::default()
            .with_metrics(Arc::new(NoOpMetricsCollector))
            .with_tracer(Arc::new(NoOpEventTracer));
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_observability(observability.clone());

        assert!(Arc::ptr_eq(
            &config.options.observability.metrics,
            &observability.metrics
        ));
        assert!(Arc::ptr_eq(
            &config.options.observability.tracer,
            &observability.tracer
        ));
    }

    #[test]
    fn runtime_source_capabilities_are_exposed_programmatically() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let runtime = CdcRuntime::new(config).unwrap();
        let caps = runtime.source_capabilities();

        assert!(!caps.snapshot);
        assert!(!caps.snapshot_checkpoint_resume);
        assert!(!caps.handoff);
        assert!(!caps.ddl_capture);
        assert!(!caps.heartbeat);
        assert!(!caps.tls);
        assert!(!caps.schema_introspection);
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn postgres_runtime_source_capabilities_report_ddl_capture() {
        let caps = RuntimeSourceConfig::Postgres(crate::source::PostgresSourceConfig::default())
            .capabilities();

        assert!(caps.snapshot);
        assert!(caps.snapshot_checkpoint_resume);
        assert!(caps.handoff);
        assert!(caps.ddl_capture);
        assert!(caps.heartbeat);
        assert!(caps.schema_introspection);
    }

    #[cfg(feature = "mysql")]
    #[test]
    fn mysql_runtime_source_capabilities_report_ddl_capture() {
        let caps =
            RuntimeSourceConfig::Mysql(crate::source::MysqlSourceConfig::default()).capabilities();

        assert!(caps.snapshot);
        assert!(caps.snapshot_checkpoint_resume);
        assert!(caps.handoff);
        assert!(caps.ddl_capture);
        assert!(caps.heartbeat);
        assert!(caps.schema_introspection);
        assert!(
            caps.truncate,
            "MySQL connector must report truncate support (binlog QueryEvent)"
        );
    }

    #[cfg(feature = "sqlserver")]
    #[test]
    fn sqlserver_runtime_source_capabilities_report_ddl_capture() {
        let caps = RuntimeSourceConfig::SqlServer(crate::source::SqlServerSourceConfig::default())
            .capabilities();

        assert!(caps.snapshot);
        assert!(caps.snapshot_checkpoint_resume);
        assert!(caps.handoff);
        assert!(caps.ddl_capture);
        assert!(!caps.heartbeat);
        assert!(caps.schema_introspection);
        assert!(!caps.truncate);
    }

    #[test]
    fn runtime_admin_snapshot_exposes_capabilities_and_health_flags() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let runtime = CdcRuntime::new(config).unwrap();

        let admin = runtime.admin_snapshot();
        assert_eq!(admin.state, "idle");
        assert!(!admin.readiness);
        assert!(admin.liveness);
        assert!(!admin.capabilities.snapshot);
        assert_eq!(admin.total_events_polled, 0);
        assert_eq!(admin.total_events_committed, 0);
    }

    #[tokio::test]
    async fn runtime_admin_json_and_prometheus_outputs_include_runtime_state() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.inject_mock_source(Box::new(MockSource::with_snapshot(Vec::new(), Vec::new())));

        runtime.start().await.unwrap();
        runtime.enqueue_event(event()).unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();

        let json = runtime.admin_snapshot_json().unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed["state"], "running");
        assert_eq!(parsed["readiness"], true);
        assert_eq!(parsed["total_events_polled"], 1);
        assert_eq!(parsed["total_events_committed"], 1);

        let prometheus = runtime.admin_metrics_prometheus();
        assert!(prometheus.contains("rustcdc_runtime_readiness"));
        assert!(prometheus.contains("rustcdc_runtime_events_polled_total"));
        assert!(prometheus.contains("source_type=\""));
        assert!(prometheus.contains("} 1"));
        assert!(prometheus.contains("capability=\"snapshot\""));
    }

    #[test]
    fn runtime_allows_snapshot_tables_on_disabled_source_for_testing() {
        // Disabled sources are placeholder sources used in tests with mock sources.
        // They don't enforce capability constraints since the mock will be injected after construction.
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_snapshot_tables(vec!["public.users".to_string()]);

        let result = CdcRuntime::new(config);
        // Disabled sources allow snapshot_tables; capability checks are skipped for them.
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn runtime_rejects_double_start() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.start().await.unwrap();
        assert!(runtime.start().await.is_err());
    }

    #[tokio::test]
    async fn runtime_enqueue_poll_commit_stop_cycle() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();

        assert_eq!(runtime.state(), RuntimeState::Idle);
        runtime.enqueue_event(event()).unwrap();

        let events = runtime.poll_event_batch().await.unwrap_err();
        assert!(matches!(events, crate::core::Error::StateError(_)));

        runtime.state = RuntimeState::Running;
        let batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch.len(), 1);

        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            1
        );
        runtime.state = RuntimeState::Stopped;
    }

    #[tokio::test]
    async fn runtime_start_hydrates_committed_count_from_checkpoint() {
        let checkpoint = InMemoryCheckpoint::default();

        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(
            RuntimeSourceConfig::Disabled,
            checkpoint.clone(),
            schema_history,
        )
        .with_idempotency_disabled();
        let mut first_runtime = CdcRuntime::new(config).unwrap();

        first_runtime.start().await.unwrap();
        first_runtime.enqueue_event(event()).unwrap();
        first_runtime.enqueue_event(event()).unwrap();

        let first_batch = first_runtime.poll_event_batch().await.unwrap();
        assert_eq!(first_batch.len(), 2);
        first_runtime
            .commit_ack(first_batch.ack_mode())
            .await
            .unwrap();
        assert_eq!(checkpoint.get_committed_count().await.unwrap(), 2);

        first_runtime.stop().await.unwrap();

        let second_schema_history = InMemorySchemaHistory::default();
        let second_config = RuntimeConfig::new(
            RuntimeSourceConfig::Disabled,
            checkpoint.clone(),
            second_schema_history,
        )
        .with_idempotency_disabled();
        let mut second_runtime = CdcRuntime::new(second_config).unwrap();

        second_runtime.start().await.unwrap();
        second_runtime.enqueue_event(event()).unwrap();

        let second_batch = second_runtime.poll_event_batch().await.unwrap();
        assert_eq!(second_batch.len(), 1);
        second_runtime
            .commit_ack(second_batch.ack_mode())
            .await
            .unwrap();

        assert_eq!(checkpoint.get_committed_count().await.unwrap(), 3);
    }

    // ─── Transaction-boundary policy ─────────────────────────────────────────

    use super::{RuntimeOptions, TransactionBoundaryPolicy};
    use crate::core::TransactionMetadata;

    fn tx_event(tx_id: u64, event_index: u32, offset: &str) -> Event {
        let mut event = event();
        event.op = Operation::Insert;
        event.source.offset = offset.to_string();
        event.transaction = Some(TransactionMetadata {
            tx_id,
            total_events: None,
            event_index,
            log_order: None,
        });
        event
    }

    fn transaction_boundary_runtime(
        policy: TransactionBoundaryPolicy,
        max_buffer_size: usize,
    ) -> CdcRuntime {
        let config = RuntimeConfig::new(
            RuntimeSourceConfig::Disabled,
            InMemoryCheckpoint::default(),
            crate::schema_history::InMemorySchemaHistory::default(),
        )
        .with_idempotency_disabled()
        .with_options(
            RuntimeOptions::new()
                .with_max_buffer_size(max_buffer_size)
                .with_transaction_boundary(policy),
        );
        CdcRuntime::new(config).unwrap()
    }

    /// Simulate the cut `flush_pending_source_events` makes: take `cut` events off
    /// the queue, leave the rest, then apply the boundary policy.
    fn cut_and_trim(
        runtime: &mut CdcRuntime,
        queued: Vec<Event>,
        cut: usize,
    ) -> (Vec<String>, Vec<String>) {
        runtime.pending_source_events.extend(queued);
        let mut chunk: Vec<Event> = (0..cut)
            .filter_map(|_| runtime.pending_source_events.pop_front())
            .collect();
        runtime.trim_to_transaction_boundary(&mut chunk);

        let delivered = chunk
            .iter()
            .map(|event| event.source.offset.clone())
            .collect();
        let requeued = runtime
            .pending_source_events
            .iter()
            .map(|event| event.source.offset.clone())
            .collect();
        (delivered, requeued)
    }

    #[test]
    fn split_is_the_default_policy() {
        assert_eq!(
            RuntimeOptions::default().transaction_boundary,
            TransactionBoundaryPolicy::Split,
            "changing the default would silently alter batch shapes for every embedder"
        );
    }

    #[test]
    fn split_policy_cuts_batches_mid_transaction() {
        // Baseline: the default deliberately splits, so the guarantee added by
        // `PreserveTransactions` is measured against a real difference, not a no-op.
        let mut runtime = transaction_boundary_runtime(TransactionBoundaryPolicy::Split, 16);
        let queued = vec![
            tx_event(7, 0, "o0"),
            tx_event(7, 1, "o1"),
            tx_event(8, 0, "o2"),
            tx_event(8, 1, "o3"),
        ];

        let (delivered, requeued) = cut_and_trim(&mut runtime, queued, 3);
        assert_eq!(delivered, vec!["o0", "o1", "o2"], "the cut is not adjusted");
        assert_eq!(requeued, vec!["o3"]);
    }

    #[test]
    fn preserve_transactions_trims_a_trailing_partial_transaction() {
        // The cut at 3 lands inside tx 8, so the batch must be trimmed back to the
        // tx 7 / tx 8 boundary and the partial transaction returned to the queue.
        let mut runtime =
            transaction_boundary_runtime(TransactionBoundaryPolicy::PreserveTransactions, 16);
        let queued = vec![
            tx_event(7, 0, "o0"),
            tx_event(7, 1, "o1"),
            tx_event(8, 0, "o2"),
            tx_event(8, 1, "o3"),
        ];

        let (delivered, requeued) = cut_and_trim(&mut runtime, queued, 3);
        assert_eq!(
            delivered,
            vec!["o0", "o1"],
            "batch must end on the boundary"
        );
        assert_eq!(
            requeued,
            vec!["o2", "o3"],
            "trimmed events must be requeued in their original order, none dropped"
        );
    }

    #[test]
    fn preserve_transactions_leaves_a_batch_that_already_ends_on_a_boundary() {
        let mut runtime =
            transaction_boundary_runtime(TransactionBoundaryPolicy::PreserveTransactions, 16);
        let queued = vec![
            tx_event(7, 0, "o0"),
            tx_event(7, 1, "o1"),
            tx_event(8, 0, "o2"),
        ];

        let (delivered, requeued) = cut_and_trim(&mut runtime, queued, 2);
        assert_eq!(delivered, vec!["o0", "o1"]);
        assert_eq!(requeued, vec!["o2"]);
    }

    #[test]
    fn a_transaction_larger_than_the_buffer_is_delivered_split_rather_than_stalling() {
        // Holding this back would produce an empty batch forever — a silent permanent
        // stall, strictly worse than the split the policy exists to avoid. The escape
        // hatch is `max_buffer_size`: once one unfinished transaction fills the batch,
        // it ships split with a WARN.
        let mut runtime =
            transaction_boundary_runtime(TransactionBoundaryPolicy::PreserveTransactions, 2);
        let queued = (0..4)
            .map(|index| tx_event(9, index, &format!("o{index}")))
            .collect();

        let (delivered, _) = cut_and_trim(&mut runtime, queued, 2);
        assert_eq!(
            delivered,
            vec!["o0", "o1"],
            "a transaction that cannot fit in one batch must still make progress"
        );
    }

    #[test]
    fn a_transaction_whose_rest_has_not_arrived_yet_is_held_back() {
        // The queue behind the cut is empty, which means "the rest has not arrived", not "there is
        // no rest". A streaming source meets this whenever a transaction spans two polls.
        let mut runtime =
            transaction_boundary_runtime(TransactionBoundaryPolicy::PreserveTransactions, 16);
        let queued = vec![tx_event(11, 0, "o0"), tx_event(11, 1, "o1")];

        let (delivered, requeued) = cut_and_trim(&mut runtime, queued, 2);
        assert!(
            delivered.is_empty(),
            "a transaction with no observed end must not be delivered, got {delivered:?}"
        );
        assert_eq!(
            requeued,
            vec!["o0", "o1"],
            "the withheld events must stay queued, in order, for the next batch"
        );
    }

    #[test]
    fn a_transaction_that_declares_its_size_is_delivered_once_complete() {
        // `total_events` is the only end-of-transaction signal available when nothing is
        // queued behind the cut. A source that fills it in must not be made to wait.
        let mut runtime =
            transaction_boundary_runtime(TransactionBoundaryPolicy::PreserveTransactions, 16);
        let mut first = tx_event(12, 0, "o0");
        let mut second = tx_event(12, 1, "o1");
        if let Some(tx) = first.transaction.as_mut() {
            tx.total_events = Some(2);
        }
        if let Some(tx) = second.transaction.as_mut() {
            tx.total_events = Some(2);
        }

        let (delivered, requeued) = cut_and_trim(&mut runtime, vec![first, second], 2);
        assert_eq!(
            delivered,
            vec!["o0", "o1"],
            "a declared-complete transaction must ship immediately"
        );
        assert!(requeued.is_empty());
    }

    #[test]
    fn an_event_without_transaction_metadata_is_its_own_boundary() {
        // Snapshot rows and connectors that do not report transactions must never be
        // withheld — waiting for an end that will never be signalled is a wedge.
        let mut runtime =
            transaction_boundary_runtime(TransactionBoundaryPolicy::PreserveTransactions, 16);
        let mut plain = tx_event(13, 0, "o0");
        plain.transaction = None;

        let (delivered, _) = cut_and_trim(&mut runtime, vec![plain], 1);
        assert_eq!(delivered, vec!["o0"]);
    }

    #[test]
    fn preserve_transactions_leaves_events_without_transaction_metadata_alone() {
        // Snapshot rows and connectors that report no transaction boundaries must not
        // be trimmed — otherwise every event looks like "the same (absent) transaction"
        // and the batch would be trimmed to nothing.
        let mut runtime =
            transaction_boundary_runtime(TransactionBoundaryPolicy::PreserveTransactions, 16);
        let queued = (0..4)
            .map(|index| {
                let mut e = event();
                e.source.offset = format!("o{index}");
                e
            })
            .collect();

        let (delivered, requeued) = cut_and_trim(&mut runtime, queued, 2);
        assert_eq!(delivered, vec!["o0", "o1"]);
        assert_eq!(requeued, vec!["o2", "o3"]);
    }

    #[tokio::test]
    async fn runtime_observability_emits_delivery_commit_and_barrier_signals() {
        let metrics_state = Arc::new(Mutex::new(RecordingMetricsState::default()));
        let tracer_state = Arc::new(Mutex::new(RecordingTracerState::default()));
        let observability = RuntimeObservability::default()
            .with_metrics(Arc::new(RecordingMetrics::new(Arc::clone(&metrics_state))))
            .with_tracer(Arc::new(RecordingTracer::new(Arc::clone(&tracer_state))));

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_observability(observability)
            .with_idempotency_disabled();
        let mut runtime = CdcRuntime::new(config).unwrap();

        runtime.start().await.unwrap();
        runtime.enqueue_event(event()).unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();

        let metrics = metrics_state
            .lock()
            .expect("recording metrics mutex should not be poisoned");
        assert_eq!(metrics.event_processed_calls, 1);
        assert_eq!(metrics.checkpoint_commits, 1);
        assert!(metrics.replication_lag_calls >= 1);
        drop(metrics);

        let tracer = tracer_state
            .lock()
            .expect("recording tracer mutex should not be poisoned");
        assert_eq!(tracer.event_starts.len(), 1);
        assert_eq!(tracer.event_ends.len(), 1);
        assert_eq!(tracer.event_ends[0].1, "committed");
        assert!(tracer.checkpoint_states.iter().any(|state| state == "open"));
        assert!(
            tracer
                .checkpoint_states
                .iter()
                .any(|state| state == "accepting")
        );
        assert!(
            tracer
                .checkpoint_states
                .iter()
                .any(|state| state == "flushing")
        );
        assert!(
            tracer
                .checkpoint_states
                .iter()
                .any(|state| state == "committed")
        );
    }

    #[tokio::test]
    async fn runtime_observability_records_poll_state_errors() {
        let metrics_state = Arc::new(Mutex::new(RecordingMetricsState::default()));
        let observability = RuntimeObservability::default()
            .with_metrics(Arc::new(RecordingMetrics::new(Arc::clone(&metrics_state))))
            .with_tracer(Arc::new(NoOpEventTracer));

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_observability(observability)
            .with_idempotency_disabled();
        let mut runtime = CdcRuntime::new(config).unwrap();

        let error = runtime.poll_event_batch().await.unwrap_err();
        assert!(matches!(error, crate::core::Error::StateError(_)));

        let metrics = metrics_state
            .lock()
            .expect("recording metrics mutex should not be poisoned");
        assert!(
            metrics
                .error_contexts
                .iter()
                .any(|context| context == "runtime.poll.state")
        );
    }

    #[tokio::test]
    async fn runtime_rejects_reusing_ack_token() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.state = RuntimeState::Running;
        runtime.enqueue_event(event()).unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        let AckMode::Required(token) = batch.ack_mode() else {
            panic!("expected ack token")
        };
        runtime.commit_ack(token.clone()).await.unwrap();

        let error = runtime.commit_ack(token).await.unwrap_err();
        assert!(matches!(error, crate::core::Error::CheckpointError(_)));
    }

    #[derive(Debug)]
    struct FailTransform;
    #[derive(Debug)]
    struct NonDeterministicTransform;

    impl Transform for FailTransform {
        fn apply(&self, _event: &mut Event) -> crate::core::Result<bool> {
            Err(crate::core::Error::TransformError("boom".into()))
        }

        fn name(&self) -> &str {
            "fail_transform"
        }
    }

    impl Transform for NonDeterministicTransform {
        fn apply(&self, event: &mut Event) -> crate::core::Result<bool> {
            static NEXT_NONCE: AtomicU64 = AtomicU64::new(1);
            let nonce = NEXT_NONCE.fetch_add(1, Ordering::Relaxed);

            if let Some(serde_json::Value::Object(after)) = &mut event.after {
                after.insert("nondeterministic_nonce".into(), serde_json::json!(nonce));
            }

            Ok(true)
        }

        fn name(&self) -> &str {
            "non_deterministic_transform"
        }
    }

    #[tokio::test]
    async fn transform_error_policy_halt_returns_error() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_transform_error_policy(TransformErrorPolicy::Halt);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.add_transform(Box::new(FailTransform));

        let error = runtime.apply_transforms(vec![event()]).await.unwrap_err();
        assert!(
            matches!(error.root_cause(), crate::core::Error::TransformError(_)),
            "the transform failure must reach the caller with its cause intact; got: {error:?}"
        );
        assert!(error.to_string().contains("fail_transform"));
    }

    /// The gap this closes: envelope validation runs upstream of every sink, so under the
    /// default `Halt` a permanently-invalid event could reach no dead-letter handler *and*
    /// could not be skipped — the source position never advances past an event that was
    /// never accepted, so a restart replays it and halts again, forever.
    #[tokio::test]
    async fn validation_error_policy_quarantine_routes_to_dead_letter_and_advances() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let captured = Arc::new(AtomicUsize::new(0));
        let sink = Arc::clone(&captured);

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let mut config =
            RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
                .with_validation_error_policy(ValidationErrorPolicy::Quarantine);
        config.options = config
            .options
            .with_dead_letter_handler(move |_event, _error| {
                sink.fetch_add(1, Ordering::Relaxed);
            });
        let mut runtime = CdcRuntime::new(config).unwrap();

        // An INSERT carrying a before-image violates the envelope contract.
        let mut invalid = event();
        invalid.op = Operation::Insert;
        invalid.before = BeforeImage::full(json!({"id": 1}));

        let batch = runtime
            .validate_and_deliver(vec![invalid, event()])
            .unwrap();

        assert_eq!(
            captured.load(Ordering::Relaxed),
            1,
            "quarantined exactly once"
        );
        assert_eq!(
            batch.len(),
            1,
            "the valid event is still delivered; the pipeline advanced past the invalid one"
        );
        assert_eq!(runtime.admin_snapshot().total_events_skipped, 1);
    }

    /// The default stays `Halt`: an invalid envelope is a connector bug worth stopping for,
    /// and quarantining by default would turn one into silent, unreviewed data loss.
    #[tokio::test]
    async fn validation_errors_halt_by_default() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();

        let mut invalid = event();
        invalid.op = Operation::Insert;
        invalid.before = BeforeImage::full(json!({"id": 1}));

        let error = runtime
            .validate_and_deliver(vec![invalid])
            .expect_err("an invalid envelope must halt under the default policy");
        assert!(matches!(
            error.root_cause(),
            crate::core::Error::ValidationError(_)
        ));
    }

    /// Quarantine without a dead-letter handler is silent data loss, and is rejected —
    /// the same rule `TransformErrorPolicy::Skip` follows, for the same reason.
    #[tokio::test]
    async fn validation_error_policy_quarantine_requires_a_dead_letter_handler() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_validation_error_policy(ValidationErrorPolicy::Quarantine);

        let error = match CdcRuntime::new(config) {
            Err(error) => error,
            Ok(_) => panic!("Quarantine without a dead-letter handler must be rejected"),
        };
        let message = error.to_string();
        assert!(message.contains("dead-letter handler"), "{message}");
        assert!(message.contains("never replayed"), "{message}");
    }

    /// `Skip` without a dead-letter handler is silent data loss, and is rejected.
    ///
    /// A skipped event never reaches the commit barrier, so it gets no offset — but the
    /// events after it do, and `commit` persists the last accepted offset, which is past
    /// the skipped one. The event is therefore never replayed on restart. Out of the box
    /// the only trace was a `warn!` line.
    #[tokio::test]
    async fn transform_error_policy_skip_requires_a_dead_letter_handler() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_transform_error_policy(TransformErrorPolicy::Skip);

        let error = match CdcRuntime::new(config) {
            Err(error) => error,
            Ok(_) => panic!("Skip without a dead-letter handler must be rejected"),
        };
        let message = error.to_string();
        assert!(message.contains("dead-letter handler"), "{message}");
        assert!(message.contains("never replayed"), "{message}");
    }

    #[tokio::test]
    async fn transform_error_policy_skip_routes_to_dead_letter_and_counts() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let captured = Arc::new(AtomicUsize::new(0));
        let sink = Arc::clone(&captured);

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let mut config =
            RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
                .with_transform_error_policy(TransformErrorPolicy::Skip);
        config.options = config
            .options
            .with_dead_letter_handler(move |_event, _error| {
                sink.fetch_add(1, Ordering::Relaxed);
            });

        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.add_transform(Box::new(FailTransform));

        let events = runtime.apply_transforms(vec![event()]).await.unwrap();
        assert!(
            events.is_empty(),
            "the failing event is dropped from the batch"
        );
        assert_eq!(
            captured.load(Ordering::Relaxed),
            1,
            "the skipped event must reach the dead-letter handler"
        );
        assert_eq!(
            runtime.admin_snapshot().total_events_skipped,
            1,
            "skipped events must be counted — any non-zero value means data was lost"
        );
    }

    /// A stage that is misconfigured fails on every event: skipping them one by one would
    /// skip the table.
    #[tokio::test]
    async fn transform_error_policy_skip_halts_on_a_configuration_error() {
        #[derive(Debug)]
        struct Misconfigured;

        impl Transform for Misconfigured {
            fn apply(&self, _event: &mut Event) -> crate::core::Result<bool> {
                Err(Error::ConfigError("no such rule".into()).context("stage 1"))
            }

            fn name(&self) -> &str {
                "misconfigured"
            }
        }

        let mut config = RuntimeConfig::new(
            RuntimeSourceConfig::Disabled,
            InMemoryCheckpoint::default(),
            InMemorySchemaHistory::default(),
        )
        .with_transform_error_policy(TransformErrorPolicy::Skip);
        config.options = config
            .options
            .with_dead_letter_handler(|_, _| panic!("no event is at fault"));
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.add_transform(Box::new(Misconfigured));

        let error = runtime.apply_transforms(vec![event()]).await.unwrap_err();
        assert!(matches!(error.root_cause(), Error::ConfigError(_)));
        assert_eq!(runtime.admin_snapshot().total_events_skipped, 0);
    }

    // ─── Mock source infrastructure ─────────────────────────────────────────

    use std::collections::VecDeque as TestDeque;

    struct MockStreamHandle {
        batches: TestDeque<Vec<Event>>,
        confirmed_lsns: Arc<Mutex<Vec<u64>>>,
        /// Shared so a test can clear it mid-run, simulating the source recovering.
        confirm_lsn_error: Arc<Mutex<Option<String>>>,
        /// When `Some`, replay this batch on every `next_events` call until `confirm_lsn` succeeds:
        /// a PostgreSQL replication slot stuck at a fixed position because
        /// `pg_replication_slot_advance` was never called.
        replay_batch: Option<Vec<Event>>,
    }

    impl MockStreamHandle {
        fn new(
            batches: Vec<Vec<Event>>,
            confirmed_lsns: Arc<Mutex<Vec<u64>>>,
            confirm_lsn_error: Arc<Mutex<Option<String>>>,
        ) -> Self {
            Self {
                batches: batches.into_iter().collect(),
                confirmed_lsns,
                confirm_lsn_error,
                replay_batch: None,
            }
        }

        fn with_replay_batch(mut self, batch: Vec<Event>) -> Self {
            self.replay_batch = Some(batch);
            self
        }
    }

    #[async_trait::async_trait]
    impl crate::source::StreamHandle for MockStreamHandle {
        async fn next_events(&mut self, _timeout_ms: u64) -> crate::core::Result<Vec<Event>> {
            // If replay mode is active, return the fixed batch on every call
            // regardless of whether the queue has been drained.  This mirrors
            // `pg_logical_slot_peek_binary_changes` semantics: the slot does not
            // advance until `pg_replication_slot_advance` is called (confirm_lsn).
            if let Some(batch) = &self.replay_batch {
                return Ok(batch.clone());
            }
            Ok(self.batches.pop_front().unwrap_or_default())
        }

        async fn save_position(
            &self,
            _checkpoint: &mut dyn crate::checkpoint::Checkpoint,
        ) -> crate::core::Result<()> {
            Ok(())
        }

        async fn confirm_lsn(&mut self, lsn: u64) -> crate::core::Result<()> {
            let configured_error = self
                .confirm_lsn_error
                .lock()
                .map(|guard| guard.clone())
                .unwrap_or_default();
            if let Some(message) = configured_error {
                return Err(crate::core::Error::SourceError(message));
            }
            // Successful confirmation clears replay mode — the slot has advanced.
            self.replay_batch = None;
            self.confirmed_lsns
                .lock()
                .map_err(|_| {
                    crate::core::Error::StateError("mock confirm_lsn mutex poisoned".into())
                })?
                .push(lsn);
            Ok(())
        }

        fn confirms_at_once(&self) -> bool {
            self.replay_batch.is_some()
        }
    }

    struct MockSnapshotHandle {
        chunks: TestDeque<Vec<Event>>,
        done: bool,
        checkpoint_error: Option<String>,
        checkpoint_payload: Option<Vec<u8>>,
        checkpoint_source_type: String,
    }

    impl MockSnapshotHandle {
        fn new(
            chunks: Vec<Vec<Event>>,
            checkpoint_error: Option<String>,
            checkpoint_payload: Option<Vec<u8>>,
            checkpoint_source_type: String,
        ) -> Self {
            Self {
                chunks: chunks.into_iter().collect(),
                done: false,
                checkpoint_error,
                checkpoint_payload,
                checkpoint_source_type,
            }
        }
    }

    #[async_trait::async_trait]
    impl crate::source::SnapshotHandle for MockSnapshotHandle {
        async fn next_chunk(&mut self, _chunk_size: usize) -> crate::core::Result<Vec<Event>> {
            if let Some(chunk) = self.chunks.pop_front() {
                Ok(chunk)
            } else {
                self.done = true;
                Ok(vec![])
            }
        }

        async fn checkpoint(
            &self,
            checkpoint: &mut dyn crate::checkpoint::Checkpoint,
            committed_event_count: u64,
        ) -> crate::core::Result<()> {
            if let Some(message) = &self.checkpoint_error {
                return Err(crate::core::Error::CheckpointError(message.clone()));
            }
            if let Some(payload) = &self.checkpoint_payload {
                checkpoint
                    .save(
                        &crate::checkpoint::GenericOffset::new(
                            &self.checkpoint_source_type,
                            payload.clone(),
                        ),
                        committed_event_count,
                    )
                    .await?;
            }
            Ok(())
        }

        fn stream_start(&self) -> Option<Box<dyn crate::core::Offset>> {
            let source_type = self.checkpoint_source_type.strip_suffix("_snapshot")?;
            Some(Box::new(crate::checkpoint::GenericOffset::new(
                source_type,
                b"1".to_vec(),
            )))
        }

        async fn finish(&mut self) -> crate::core::Result<crate::source::SnapshotEnd> {
            self.done = true;
            Ok(crate::source::SnapshotEnd { snapshot_end_ts: 1 })
        }
    }

    struct MockSource {
        stream_batches: Vec<Vec<Event>>,
        snapshot_chunks: Vec<Vec<Event>>,
        confirmed_lsns: Arc<Mutex<Vec<u64>>>,
        last_snapshot_resume_source: Arc<Mutex<Option<String>>>,
        last_snapshot_resume_payload: Arc<Mutex<Option<Vec<u8>>>>,
        last_stream_resume_source: Arc<Mutex<Option<String>>>,
        confirm_lsn_error: Arc<Mutex<Option<String>>>,
        snapshot_checkpoint_error: Option<String>,
        snapshot_checkpoint_payload: Option<Vec<u8>>,
        snapshot_checkpoint_source_type: String,
        /// When set, `start_stream` produces a handle that replays this batch on every
        /// `next_events` call until `confirm_lsn` succeeds, like a stuck replication slot.
        replay_batch: Option<Vec<Event>>,
    }

    impl MockSource {
        fn stream_only(batches: Vec<Vec<Event>>) -> Self {
            Self {
                stream_batches: batches,
                snapshot_chunks: vec![],
                confirmed_lsns: Arc::new(Mutex::new(Vec::new())),
                last_snapshot_resume_source: Arc::new(Mutex::new(None)),
                last_snapshot_resume_payload: Arc::new(Mutex::new(None)),
                last_stream_resume_source: Arc::new(Mutex::new(None)),
                confirm_lsn_error: Arc::new(Mutex::new(None)),
                snapshot_checkpoint_error: None,
                snapshot_checkpoint_payload: None,
                snapshot_checkpoint_source_type: "mock_snapshot".to_string(),
                replay_batch: None,
            }
        }

        fn with_snapshot(
            snapshot_chunks: Vec<Vec<Event>>,
            stream_batches: Vec<Vec<Event>>,
        ) -> Self {
            Self {
                stream_batches,
                snapshot_chunks,
                confirmed_lsns: Arc::new(Mutex::new(Vec::new())),
                last_snapshot_resume_source: Arc::new(Mutex::new(None)),
                last_snapshot_resume_payload: Arc::new(Mutex::new(None)),
                last_stream_resume_source: Arc::new(Mutex::new(None)),
                confirm_lsn_error: Arc::new(Mutex::new(None)),
                snapshot_checkpoint_error: None,
                snapshot_checkpoint_payload: None,
                snapshot_checkpoint_source_type: "mock_snapshot".to_string(),
                replay_batch: None,
            }
        }

        #[cfg(feature = "postgres")]
        fn with_confirm_lsn_error(self, message: impl Into<String>) -> Self {
            *self.confirm_lsn_error.lock().unwrap() = Some(message.into());
            self
        }

        /// Handle for clearing the simulated failure mid-run.
        #[cfg(feature = "postgres")]
        fn confirm_lsn_error_handle(&self) -> Arc<Mutex<Option<String>>> {
            Arc::clone(&self.confirm_lsn_error)
        }

        /// Configure the mock stream to replay a fixed batch on every `next_events` call until
        /// `confirm_lsn` succeeds, like a replication slot whose advance query failed.
        #[cfg(feature = "postgres")]
        fn with_replay_stream(mut self, batch: Vec<Event>) -> Self {
            // Set the replay_batch field; start_stream wires this into
            // MockStreamHandle::with_replay_batch so that every next_events
            // call returns the same batch until confirm_lsn succeeds.
            self.replay_batch = Some(batch);
            self
        }

        fn with_snapshot_checkpoint_error(mut self, message: impl Into<String>) -> Self {
            self.snapshot_checkpoint_error = Some(message.into());
            self
        }

        fn with_snapshot_checkpoint_payload(mut self, payload: Vec<u8>) -> Self {
            self.snapshot_checkpoint_payload = Some(payload);
            self
        }

        #[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlserver"))]
        fn with_snapshot_checkpoint_source_type(mut self, source_type: impl Into<String>) -> Self {
            self.snapshot_checkpoint_source_type = source_type.into();
            self
        }

        #[cfg(feature = "postgres")]
        fn confirmed_lsns(&self) -> Arc<Mutex<Vec<u64>>> {
            Arc::clone(&self.confirmed_lsns)
        }

        #[cfg(any(feature = "mysql", feature = "postgres", feature = "sqlserver"))]
        fn last_stream_resume_source(&self) -> Arc<Mutex<Option<String>>> {
            Arc::clone(&self.last_stream_resume_source)
        }

        #[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlserver"))]
        fn last_snapshot_resume_source(&self) -> Arc<Mutex<Option<String>>> {
            Arc::clone(&self.last_snapshot_resume_source)
        }

        #[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlserver"))]
        fn last_snapshot_resume_payload(&self) -> Arc<Mutex<Option<Vec<u8>>>> {
            Arc::clone(&self.last_snapshot_resume_payload)
        }
    }
    #[async_trait::async_trait]
    impl crate::source::Source for MockSource {
        async fn start_snapshot(
            &mut self,
            _tables: &[&str],
        ) -> crate::core::Result<Box<dyn crate::source::SnapshotHandle>> {
            Ok(Box::new(MockSnapshotHandle::new(
                self.snapshot_chunks.clone(),
                self.snapshot_checkpoint_error.clone(),
                self.snapshot_checkpoint_payload.clone(),
                self.snapshot_checkpoint_source_type.clone(),
            )))
        }

        async fn start_snapshot_from_checkpoint(
            &mut self,
            _tables: &[&str],
            resume_from: Option<&dyn crate::core::Offset>,
        ) -> crate::core::Result<Box<dyn crate::source::SnapshotHandle>> {
            let resume_source = resume_from.map(|offset| offset.source_type().to_string());
            let resumed_type = resume_source.clone();
            let resume_payload = if let Some(offset) = resume_from {
                Some(offset.encode()?)
            } else {
                None
            };

            *self.last_snapshot_resume_source.lock().map_err(|_| {
                crate::core::Error::StateError(
                    "mock snapshot resume source mutex should not be poisoned".into(),
                )
            })? = resume_source;
            *self.last_snapshot_resume_payload.lock().map_err(|_| {
                crate::core::Error::StateError(
                    "mock snapshot resume payload mutex should not be poisoned".into(),
                )
            })? = resume_payload;

            Ok(Box::new(MockSnapshotHandle::new(
                self.snapshot_chunks.clone(),
                self.snapshot_checkpoint_error.clone(),
                self.snapshot_checkpoint_payload.clone(),
                resumed_type.unwrap_or_else(|| self.snapshot_checkpoint_source_type.clone()),
            )))
        }

        async fn start_stream(
            &mut self,
            resume_from: Option<&dyn crate::core::Offset>,
        ) -> crate::core::Result<Box<dyn crate::source::StreamHandle>> {
            let resume_source = resume_from.map(|offset| offset.source_type().to_string());
            *self.last_stream_resume_source.lock().map_err(|_| {
                crate::core::Error::StateError(
                    "mock resume source mutex should not be poisoned".into(),
                )
            })? = resume_source;

            let mut handle = MockStreamHandle::new(
                self.stream_batches.clone(),
                Arc::clone(&self.confirmed_lsns),
                Arc::clone(&self.confirm_lsn_error),
            );
            if let Some(batch) = &self.replay_batch {
                handle = handle.with_replay_batch(batch.clone());
            }
            Ok(Box::new(handle))
        }

        async fn perform_handoff(
            &mut self,
            _snapshot: &mut dyn crate::source::SnapshotHandle,
            _stream: &mut dyn crate::source::StreamHandle,
        ) -> crate::core::Result<crate::source::HandoffResult> {
            Ok(crate::source::HandoffResult {
                snapshot_end_ts: Some(1),
                stream_start_ts: Some(2),
                overlap_events_dropped: None,
                stream_watermark_gap: None,
            })
        }

        fn source_type(&self) -> &str {
            "mock"
        }

        fn capabilities(&self) -> crate::source::ConnectorCapabilities {
            crate::source::ConnectorCapabilities {
                snapshot: true,
                snapshot_checkpoint_resume: true,
                handoff: true,
                ddl_capture: false,
                heartbeat: false,
                tls: false,
                schema_introspection: true,
                truncate: false,
                incremental_snapshot: false,
            }
        }
    }

    /// A checkpoint written into the sink's transaction, as the Kafka state topic does under
    /// `effectively_once`.
    #[cfg(feature = "postgres")]
    #[derive(Default)]
    struct TransactionalCheckpoint {
        inner: InMemoryCheckpoint,
        joined: bool,
    }

    #[cfg(feature = "postgres")]
    #[async_trait]
    impl Checkpoint for TransactionalCheckpoint {
        async fn save(
            &mut self,
            offset: &dyn crate::core::Offset,
            committed_event_count: u64,
        ) -> crate::core::Result<()> {
            self.joined = true;
            self.inner.save(offset, committed_event_count).await
        }
        async fn load(&self) -> crate::core::Result<Option<Box<dyn crate::core::Offset>>> {
            self.inner.load().await
        }
        async fn get_committed_count(&self) -> crate::core::Result<u64> {
            self.inner.get_committed_count().await
        }
        fn awaits_external_commit(&self) -> bool {
            self.joined
        }
        async fn external_commit_succeeded(&mut self) -> crate::core::Result<()> {
            self.joined = false;
            Ok(())
        }
    }

    /// PostgreSQL recycles WAL up to the confirmed position. Confirming it while the
    /// transaction holding both the batch and its checkpoint can still abort leaves the batch
    /// neither delivered nor readable again.
    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn the_source_is_confirmed_only_after_the_sinks_transaction_commits() {
        for interval in [
            std::time::Duration::ZERO,
            std::time::Duration::from_secs(3600),
        ] {
            let mut batch = event();
            batch.source.source_name = "postgres".into();
            batch.source.offset = "16/001A0000".into();
            let source = MockSource::stream_only(vec![vec![batch]]);
            let confirmed = source.confirmed_lsns();
            let config = RuntimeConfig::new(
                RuntimeSourceConfig::Disabled,
                TransactionalCheckpoint::default(),
                InMemorySchemaHistory::default(),
            )
            .with_checkpoint_interval(interval);
            let mut runtime = CdcRuntime::new(config).unwrap();
            runtime.inject_mock_source(Box::new(source));
            runtime.start().await.unwrap();

            let batch = runtime.poll_event_batch().await.unwrap();
            assert_eq!(batch.len(), 1);
            runtime.commit_ack(batch.ack_mode()).await.unwrap();
            // Under an interval the write itself is still owed.
            if interval.is_zero() {
                let _ = runtime.poll_event_batch().await.unwrap();
            } else {
                runtime.flush_checkpoint().await.unwrap();
            }
            assert!(
                confirmed.lock().unwrap().is_empty(),
                "confirmed while the transaction could still abort"
            );

            runtime.confirm_external_commit().await.unwrap();
            assert_eq!(confirmed.lock().unwrap().len(), 1);
        }
    }

    fn make_runtime_with_mock_source(
        source: MockSource,
        snapshot_tables: Vec<String>,
    ) -> CdcRuntime {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = crate::schema_history::InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_snapshot_tables(snapshot_tables)
            // Keep mock source cycle tests focused on ack/redelivery semantics.
            .with_idempotency_disabled();
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.inject_mock_source(Box::new(source));
        runtime
    }

    #[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlserver"))]
    fn make_file_checkpoint_runtime_with_mock_source(
        source_config: RuntimeSourceConfig,
        checkpoint_dir: &std::path::Path,
        source: MockSource,
        snapshot_tables: Vec<String>,
    ) -> CdcRuntime {
        let checkpoint = FileCheckpoint::new(checkpoint_dir);
        let schema_history = crate::schema_history::InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(source_config, checkpoint, schema_history)
            .with_snapshot_tables(snapshot_tables)
            .with_idempotency_disabled();
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.inject_mock_source(Box::new(source));
        runtime
    }

    // ─── Mock source cycle tests ─────────────────────────────────────────────

    #[tokio::test]
    async fn mock_source_stream_only_full_cycle() {
        let batch = vec![event(), event(), event()];
        let mut runtime =
            make_runtime_with_mock_source(MockSource::stream_only(vec![batch.clone()]), vec![]);

        // Inject a checkpoint so runtime skips snapshot and goes directly to stream.
        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"stream-offset".to_vec()),
                0,
            )
            .await
            .unwrap();

        runtime.start().await.unwrap();
        assert_eq!(runtime.state(), RuntimeState::Running);

        let batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch.len(), 3);

        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            3
        );

        runtime.stop().await.unwrap();
        assert_eq!(runtime.state(), RuntimeState::Stopped);
    }

    #[tokio::test]
    async fn snapshot_commit_preserves_structured_snapshot_checkpoint_payload() {
        let mut snapshot_event = event();
        snapshot_event.snapshot = Some(SnapshotMetadata {
            snapshot_id: "snap-1".into(),
            chunk_index: 0,
            is_last_chunk: true,
        });
        snapshot_event.source.offset = "users:cursor:0".into();

        let expected_payload = serde_json::to_vec(&serde_json::json!({
            "snapshot_id": "snap-1",
            "table": "users",
            "cursor": [0]
        }))
        .unwrap();

        let source = MockSource::with_snapshot(vec![vec![snapshot_event]], vec![])
            .with_snapshot_checkpoint_payload(expected_payload.clone());
        let mut runtime = make_runtime_with_mock_source(source, vec!["public.users".into()]);

        runtime.start().await.unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        let AckMode::Required(token) = batch.ack_mode() else {
            panic!("expected ack token")
        };
        runtime.commit_ack(token).await.unwrap();

        let loaded = runtime.config.checkpoint.load().await.unwrap().unwrap();
        assert_eq!(loaded.source_type(), "mock_snapshot");
        assert_eq!(loaded.encode().unwrap(), expected_payload);
        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn mock_source_oversized_stream_batch_is_staged_and_drained() {
        let oversized_batch = vec![event(), event(), event(), event(), event()];
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = crate::schema_history::InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_max_buffer_size(2)
            .with_idempotency_disabled();
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.inject_mock_source(Box::new(MockSource::stream_only(vec![oversized_batch])));

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"stream-offset".to_vec()),
                0,
            )
            .await
            .unwrap();

        runtime.start().await.unwrap();

        let batch1 = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch1.len(), 2);
        runtime.commit_ack(batch1.ack_mode()).await.unwrap();

        let batch2 = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch2.len(), 2);
        runtime.commit_ack(batch2.ack_mode()).await.unwrap();

        let batch3 = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch3.len(), 1);
        runtime.commit_ack(batch3.ack_mode()).await.unwrap();

        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            5
        );
    }

    #[tokio::test]
    async fn runtime_idempotency_guard_suppresses_duplicate_delivery() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let idempotency = IdempotencyOptions::new(128).unwrap();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_idempotency(idempotency);
        let mut runtime = CdcRuntime::new(config).unwrap();

        runtime.start().await.unwrap();
        runtime.enqueue_event(event()).unwrap();
        runtime.enqueue_event(event()).unwrap();

        let batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch.len(), 1);

        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        let admin = runtime.admin_snapshot();
        assert_eq!(admin.total_events_deduplicated, 1);
    }

    #[tokio::test]
    async fn runtime_idempotency_deduplicates_before_nondeterministic_transform() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let idempotency = IdempotencyOptions::new(128).unwrap();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_idempotency(idempotency);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.add_transform(Box::new(NonDeterministicTransform));

        runtime.start().await.unwrap();
        runtime.enqueue_event(event()).unwrap();
        runtime.enqueue_event(event()).unwrap();

        let batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch.len(), 1);

        let nonce = batch.events()[0].after.as_ref().unwrap()["nondeterministic_nonce"]
            .as_u64()
            .unwrap();
        assert_eq!(nonce, 1);

        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        let admin = runtime.admin_snapshot();
        assert_eq!(admin.total_events_deduplicated, 1);
    }

    #[cfg(feature = "encryption")]
    #[tokio::test]
    async fn runtime_idempotency_deduplicates_before_encryption_transform() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let idempotency = IdempotencyOptions::new(128).unwrap();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_idempotency(idempotency);
        let mut runtime = CdcRuntime::new(config).unwrap();

        let mut rules = HashMap::new();
        rules.insert(
            "email".to_string(),
            MaskRule::Encrypt(crate::core::SecretString::new("state-of-the-art-test-key")),
        );
        runtime.add_transform(Box::new(
            MaskHashTransform::new(MaskHashConfig {
                mask_rules: rules,
                default_rule: MaskRule::UnsaltedSha256,
            })
            .unwrap(),
        ));

        runtime.start().await.unwrap();
        let mut row = event();
        row.after = Some(json!({"id": 1, "email": "a@example.com"}));
        runtime.enqueue_event(row.clone()).unwrap();
        runtime.enqueue_event(row).unwrap();

        let batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch.len(), 1);

        let encrypted = batch.events()[0].after.as_ref().unwrap()["email"]
            .as_str()
            .expect("encrypted payload should be string");
        assert!(encrypted.starts_with("enc:"));

        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        let admin = runtime.admin_snapshot();
        assert_eq!(admin.total_events_deduplicated, 1);
    }

    #[tokio::test]
    async fn mock_source_snapshot_then_stream_handoff() {
        let snap_events = vec![event(), event()];
        let stream_events = vec![event()];
        let mut runtime = make_runtime_with_mock_source(
            MockSource::with_snapshot(vec![snap_events], vec![stream_events]),
            vec!["users".to_string()],
        );

        runtime.start().await.unwrap();
        assert_eq!(runtime.state(), RuntimeState::Running);

        // Snapshot chunk.
        let chunk = runtime.poll_event_batch().await.unwrap();
        assert_eq!(chunk.len(), 2);
        runtime.commit_ack(chunk.ack_mode()).await.unwrap();

        // Handoff (snapshot done, stream continues).
        let stream_chunk = runtime.poll_event_batch().await.unwrap();
        assert_eq!(stream_chunk.len(), 1);
        runtime.commit_ack(stream_chunk.ack_mode()).await.unwrap();

        runtime.stop().await.unwrap();
        assert_eq!(runtime.state(), RuntimeState::Stopped);
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn postgres_snapshot_checkpoint_starts_with_resume_offset() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(
            RuntimeSourceConfig::Postgres(crate::source::PostgresSourceConfig::default()),
            checkpoint,
            schema_history,
        )
        .with_snapshot_tables(vec!["users".to_string()])
        .with_idempotency_disabled();
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.inject_mock_source(Box::new(MockSource::with_snapshot(
            vec![vec![event()]],
            vec![vec![event()]],
        )));

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new(
                    "postgres_snapshot",
                    br#"{"snapshot_id":"s","snapshot_start_ts":1,"snapshot_end_ts":0,"snapshot_watermark":42,"current_table":0,"next_chunk_index":0,"tables":[]}"#.to_vec(),
                ),
                0,
            )
            .await
            .unwrap();

        runtime.start().await.unwrap();
        assert_eq!(runtime.state(), RuntimeState::Running);
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn postgres_runtime_source_capabilities_report_resumable_snapshot_checkpoints() {
        let postgres = crate::source::PostgresSourceConfig {
            user: "cdc".into(),
            password: crate::core::SecretString::new("cdc"),
            database: "cdc".into(),
            replication_slot_name: "slot_cdc".into(),
            publication_name: "pub_cdc".into(),
            ..Default::default()
        };

        let caps = RuntimeSourceConfig::Postgres(postgres).capabilities();
        assert!(caps.snapshot);
        assert!(caps.snapshot_checkpoint_resume);
    }

    #[cfg(feature = "mysql")]
    #[tokio::test]
    async fn mysql_snapshot_checkpoint_resumes_stream_from_mysql_offset() {
        let mut snapshot_event = event();
        snapshot_event.snapshot = Some(crate::core::SnapshotMetadata {
            snapshot_id: "snap-1".into(),
            chunk_index: 0,
            is_last_chunk: false,
        });

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(
            RuntimeSourceConfig::Mysql(crate::source::MysqlSourceConfig::default()),
            checkpoint,
            schema_history,
        )
        .with_snapshot_tables(vec!["users".to_string()]);
        let mut runtime = CdcRuntime::new(config).unwrap();
        let source = MockSource::with_snapshot(vec![vec![snapshot_event]], vec![vec![event()]]);
        let resume_source = source.last_stream_resume_source();
        runtime.inject_mock_source(Box::new(source));

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new(
                    "mysql_snapshot",
                    br#"{"snapshot_id":"s","snapshot_start_ts":1,"binlog_file":"mysql-bin.000123","binlog_pos":789,"gtid":"uuid:8-9","current_table":0,"next_chunk_index":0,"tables":[]}"#.to_vec(),
                ),
                0,
            )
            .await
            .unwrap();

        runtime.start().await.unwrap();
        let first = runtime.poll_event_batch().await.unwrap();
        assert_eq!(first.len(), 1);

        let resume_source = resume_source
            .lock()
            .expect("resume source mutex should not be poisoned")
            .clone();
        assert_eq!(resume_source.as_deref(), Some("mysql"));
    }

    #[cfg(feature = "mariadb")]
    #[tokio::test]
    async fn mariadb_snapshot_checkpoint_resumes_stream_from_mariadb_offset() {
        let mut snapshot_event = event();
        snapshot_event.snapshot = Some(crate::core::SnapshotMetadata {
            snapshot_id: "snap-1".into(),
            chunk_index: 0,
            is_last_chunk: false,
        });

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(
            RuntimeSourceConfig::MariaDb(crate::source::MariaDbSourceConfig::default()),
            checkpoint,
            schema_history,
        )
        .with_snapshot_tables(vec!["users".to_string()]);
        let mut runtime = CdcRuntime::new(config).unwrap();
        let source = MockSource::with_snapshot(vec![vec![snapshot_event]], vec![vec![event()]]);
        let resume_source = source.last_stream_resume_source();
        runtime.inject_mock_source(Box::new(source));

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new(
                    "mariadb_snapshot",
                    br#"{"snapshot_id":"s","snapshot_start_ts":1,"binlog_file":"mariadb-bin.000123","binlog_pos":789,"gtid":"uuid:8-9","current_table":0,"next_chunk_index":0,"tables":[]}"#.to_vec(),
                ),
                0,
            )
            .await
            .unwrap();

        runtime.start().await.unwrap();
        let first = runtime.poll_event_batch().await.unwrap();
        assert_eq!(first.len(), 1);

        let resume_source = resume_source
            .lock()
            .expect("resume source mutex should not be poisoned")
            .clone();
        assert_eq!(resume_source.as_deref(), Some("mariadb"));
    }

    #[cfg(any(
        feature = "postgres",
        feature = "mysql",
        feature = "mariadb",
        feature = "sqlserver"
    ))]
    fn snapshot_checkpoint_payload_for_source(snapshot_source_type: &str) -> Vec<u8> {
        match snapshot_source_type {
            "postgres_snapshot" => br#"{"snapshot_id":"snap","snapshot_start_ts":1,"snapshot_end_ts":0,"snapshot_watermark":4242,"current_table":0,"next_chunk_index":1,"tables":[]}"#.to_vec(),
            "mysql_snapshot" => br#"{"snapshot_id":"snap","snapshot_start_ts":1,"binlog_file":"mysql-bin.000123","binlog_pos":789,"gtid":"uuid:8-9","current_table":0,"next_chunk_index":1,"tables":[]}"#.to_vec(),
            "mariadb_snapshot" => br#"{"snapshot_id":"snap","snapshot_start_ts":1,"binlog_file":"mariadb-bin.000123","binlog_pos":789,"gtid":"uuid:8-9","current_table":0,"next_chunk_index":1,"tables":[]}"#.to_vec(),
            "sqlserver_snapshot" => br#"{"snapshot_id":"snap","lsn_start":[0,0,0,42,0,0,1,155,0,16],"current_table":0,"next_chunk_index":1,"tables":[]}"#.to_vec(),
            other => panic!("unsupported snapshot source type in test fixture: {other}"),
        }
    }

    #[cfg(any(
        feature = "postgres",
        feature = "mysql",
        feature = "mariadb",
        feature = "sqlserver"
    ))]
    async fn assert_runtime_snapshot_resume_through_commit_ack(
        source_config: RuntimeSourceConfig,
        snapshot_source_type: &str,
    ) {
        let expected_stream_source = snapshot_source_type
            .strip_suffix("_snapshot")
            .expect("snapshot source type should end with '_snapshot'")
            .to_string();

        let mut snapshot_event = event();
        snapshot_event.snapshot = Some(SnapshotMetadata {
            snapshot_id: "snap".into(),
            chunk_index: 0,
            is_last_chunk: true,
        });
        snapshot_event.source.offset = "table:cursor:0".into();

        let expected_payload = snapshot_checkpoint_payload_for_source(snapshot_source_type);
        let checkpoint_dir = tempfile::tempdir().expect("tempdir should be created");

        let source_first = MockSource::with_snapshot(vec![vec![snapshot_event]], vec![])
            .with_snapshot_checkpoint_payload(expected_payload.clone())
            .with_snapshot_checkpoint_source_type(snapshot_source_type);
        let mut runtime = make_file_checkpoint_runtime_with_mock_source(
            source_config.clone(),
            checkpoint_dir.path(),
            source_first,
            vec!["users".to_string()],
        );

        runtime.start().await.unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch.len(), 1);
        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        drop(runtime);

        let checkpoint = FileCheckpoint::new(checkpoint_dir.path());
        let persisted = checkpoint
            .load()
            .await
            .unwrap()
            .expect("snapshot checkpoint should persist after commit_ack");
        assert_eq!(persisted.source_type(), snapshot_source_type);
        let persisted_payload: serde_json::Value =
            serde_json::from_slice(&persisted.encode().unwrap()).unwrap();
        let expected_payload_json: serde_json::Value =
            serde_json::from_slice(&expected_payload).unwrap();
        assert_eq!(persisted_payload, expected_payload_json);
        assert_eq!(checkpoint.get_committed_count().await.unwrap(), 1);
        // Release the inspection handle before the "restarted" runtime opens its own:
        // one instance per checkpoint directory is the enforced contract.
        drop(checkpoint);

        let source_resume = MockSource::with_snapshot(vec![], vec![]);
        let snapshot_resume_source = source_resume.last_snapshot_resume_source();
        let snapshot_resume_payload = source_resume.last_snapshot_resume_payload();
        let stream_resume_source = source_resume.last_stream_resume_source();

        let mut resumed_runtime = make_file_checkpoint_runtime_with_mock_source(
            source_config,
            checkpoint_dir.path(),
            source_resume,
            vec!["users".to_string()],
        );

        resumed_runtime.start().await.unwrap();

        let resumed_snapshot_source = snapshot_resume_source
            .lock()
            .expect("snapshot resume source mutex should not be poisoned")
            .clone();
        assert_eq!(
            resumed_snapshot_source.as_deref(),
            Some(snapshot_source_type)
        );

        let resumed_snapshot_payload = snapshot_resume_payload
            .lock()
            .expect("snapshot resume payload mutex should not be poisoned")
            .clone();
        let resumed_snapshot_payload =
            resumed_snapshot_payload.expect("snapshot resume payload should be present");
        let resumed_snapshot_payload: serde_json::Value =
            serde_json::from_slice(&resumed_snapshot_payload).unwrap();
        let expected_payload_json: serde_json::Value =
            serde_json::from_slice(&expected_payload).unwrap();
        assert_eq!(resumed_snapshot_payload, expected_payload_json);

        let resumed_stream_source = stream_resume_source
            .lock()
            .expect("stream resume source mutex should not be poisoned")
            .clone();
        assert_eq!(
            resumed_stream_source.as_deref(),
            Some(expected_stream_source.as_str())
        );
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn postgres_snapshot_checkpoint_commit_ack_survives_restart_and_resumes_runtime() {
        assert_runtime_snapshot_resume_through_commit_ack(
            RuntimeSourceConfig::Postgres(crate::source::PostgresSourceConfig::default()),
            "postgres_snapshot",
        )
        .await;
    }

    #[cfg(feature = "mysql")]
    #[tokio::test]
    async fn mysql_snapshot_checkpoint_commit_ack_survives_restart_and_resumes_runtime() {
        assert_runtime_snapshot_resume_through_commit_ack(
            RuntimeSourceConfig::Mysql(crate::source::MysqlSourceConfig::default()),
            "mysql_snapshot",
        )
        .await;
    }

    #[cfg(feature = "mariadb")]
    #[tokio::test]
    async fn mariadb_snapshot_checkpoint_commit_ack_survives_restart_and_resumes_runtime() {
        assert_runtime_snapshot_resume_through_commit_ack(
            RuntimeSourceConfig::MariaDb(crate::source::MariaDbSourceConfig::default()),
            "mariadb_snapshot",
        )
        .await;
    }

    #[cfg(feature = "sqlserver")]
    #[tokio::test]
    async fn sqlserver_snapshot_checkpoint_commit_ack_survives_restart_and_resumes_runtime() {
        assert_runtime_snapshot_resume_through_commit_ack(
            RuntimeSourceConfig::SqlServer(crate::source::SqlServerSourceConfig::default()),
            "sqlserver_snapshot",
        )
        .await;
    }

    #[tokio::test]
    async fn stop_rejects_uncommitted_events_by_default() {
        let mut runtime =
            make_runtime_with_mock_source(MockSource::stream_only(vec![vec![event()]]), vec![]);

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"offset".to_vec()),
                0,
            )
            .await
            .unwrap();

        runtime.start().await.unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        assert!(!batch.is_empty());

        let error = runtime.stop().await.unwrap_err();
        assert!(matches!(error, crate::core::Error::StateError(_)));
        assert_eq!(runtime.state(), RuntimeState::Running);

        let drained = runtime.force_stop().await.unwrap();
        assert_eq!(drained.len(), batch.len());
        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            0
        );
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn commit_ack_confirms_postgres_lsn_when_available() {
        let mut event = event();
        event.source.source_name = "postgres".into();
        event.source.offset = "16/B374D848".into();

        let source = MockSource::stream_only(vec![vec![event]]);
        let confirmed = source.confirmed_lsns();
        let mut runtime = make_runtime_with_mock_source(source, vec![]);

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"offset".to_vec()),
                0,
            )
            .await
            .unwrap();

        runtime.start().await.unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();

        let lsns = confirmed
            .lock()
            .expect("confirmed lsn mutex should not be poisoned")
            .clone();
        assert_eq!(lsns, vec![0x16_00000000 + 0xB374D848]);
    }

    // ─── Checkpoint cadence ──────────────────────────────────────────────────

    /// A checkpoint store whose writes can be made to fail, to show the source is not told
    /// a position that did not become durable.
    #[cfg(feature = "postgres")]
    struct SwitchableCheckpoint {
        lose_after_save: bool,
        lost: Arc<std::sync::atomic::AtomicBool>,
        inner: InMemoryCheckpoint,
        failing: Arc<std::sync::atomic::AtomicBool>,
    }

    #[cfg(feature = "postgres")]
    #[async_trait]
    impl Checkpoint for SwitchableCheckpoint {
        fn ensure_active(&self) -> crate::core::Result<()> {
            if self.lost.load(Ordering::SeqCst) {
                return Err(Error::StateError("ownership lost".into()));
            }
            Ok(())
        }

        async fn save(
            &mut self,
            offset: &dyn crate::core::Offset,
            committed_event_count: u64,
        ) -> crate::core::Result<()> {
            if self.failing.load(Ordering::SeqCst) {
                return Err(Error::CheckpointError("simulated store outage".into()));
            }
            self.inner.save(offset, committed_event_count).await?;
            if self.lose_after_save {
                self.lost.store(true, Ordering::SeqCst);
            }
            Ok(())
        }

        async fn load(&self) -> crate::core::Result<Option<Box<dyn crate::core::Offset>>> {
            self.inner.load().await
        }

        async fn get_committed_count(&self) -> crate::core::Result<u64> {
            self.inner.get_committed_count().await
        }
    }

    #[cfg(feature = "postgres")]
    fn postgres_event(lsn: &str) -> Event {
        let mut event = event();
        event.source.source_name = "postgres".into();
        event.source.offset = lsn.into();
        event
    }

    /// A stream-mode runtime over one-event batches at the given LSNs, with the cadence
    /// set; returns it with its confirmed-LSN log and the store's failure switch.
    #[cfg(feature = "postgres")]
    async fn cadence_runtime(
        lsns: &[&str],
        interval: std::time::Duration,
        max_events: u64,
    ) -> (
        CdcRuntime,
        Arc<Mutex<Vec<u64>>>,
        Arc<std::sync::atomic::AtomicBool>,
    ) {
        let source =
            MockSource::stream_only(lsns.iter().map(|lsn| vec![postgres_event(lsn)]).collect());
        let confirmed = source.confirmed_lsns();
        let failing = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let checkpoint = SwitchableCheckpoint {
            lose_after_save: false,
            lost: Arc::default(),
            inner: InMemoryCheckpoint::default(),
            failing: Arc::clone(&failing),
        };
        let config = RuntimeConfig::new(
            RuntimeSourceConfig::Disabled,
            checkpoint,
            crate::schema_history::InMemorySchemaHistory::default(),
        )
        .with_idempotency_disabled()
        .with_checkpoint_interval(interval)
        .with_checkpoint_max_events(max_events);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.inject_mock_source(Box::new(source));
        // A stored position, so the runtime streams rather than snapshots.
        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"o".to_vec()),
                0,
            )
            .await
            .unwrap();
        runtime.start().await.unwrap();
        (runtime, confirmed, failing)
    }

    #[cfg(feature = "postgres")]
    async fn durable_count(runtime: &CdcRuntime) -> u64 {
        runtime
            .config
            .checkpoint
            .get_committed_count()
            .await
            .unwrap()
    }

    /// A stream at a shared position, delivering whatever is queued.
    #[cfg(feature = "postgres")]
    struct MovingStream {
        lsn: Arc<AtomicU64>,
        events: Arc<Mutex<TestDeque<Event>>>,
        confirmed: Arc<Mutex<Vec<u64>>>,
        at_once: bool,
    }

    #[cfg(feature = "postgres")]
    #[async_trait::async_trait]
    impl crate::source::StreamHandle for MovingStream {
        fn confirms_at_once(&self) -> bool {
            self.at_once
        }

        async fn next_events(&mut self, _timeout_ms: u64) -> crate::core::Result<Vec<Event>> {
            Ok(self
                .events
                .lock()
                .unwrap()
                .pop_front()
                .into_iter()
                .collect())
        }

        async fn save_position(
            &self,
            _checkpoint: &mut dyn crate::checkpoint::Checkpoint,
        ) -> crate::core::Result<()> {
            Ok(())
        }

        fn position_offset(&self) -> Option<Box<dyn crate::core::Offset>> {
            Some(Box::new(crate::checkpoint::PostgresOffset::new(
                self.lsn.load(Ordering::SeqCst),
                "slot",
            )))
        }

        async fn confirm_lsn(&mut self, lsn: u64) -> crate::core::Result<()> {
            self.confirmed.lock().unwrap().push(lsn);
            Ok(())
        }
    }

    /// The log moves past quiet tables. Without a checkpoint that follows it, retention
    /// overtakes the last delivered event and the next start is refused.
    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn a_quiet_stream_makes_its_position_durable_and_only_when_nothing_is_owed() {
        let (mut runtime, _, _) = cadence_runtime(&[], std::time::Duration::ZERO, 10).await;
        let lsn = Arc::new(AtomicU64::new(100));
        let events: Arc<Mutex<TestDeque<Event>>> = Arc::default();
        let confirmed: Arc<Mutex<Vec<u64>>> = Arc::default();
        runtime.stream = Some(Box::new(MovingStream {
            lsn: Arc::clone(&lsn),
            events: Arc::clone(&events),
            confirmed: Arc::clone(&confirmed),
            at_once: false,
        }));
        runtime.quiet_position = Some(
            crate::checkpoint::StoredCheckpointRecord::from_offset(
                &crate::checkpoint::PostgresOffset::new(100, "slot"),
                0,
            )
            .unwrap(),
        );
        async fn stored(runtime: &CdcRuntime) -> String {
            let offset = runtime.config.checkpoint.load().await.unwrap().unwrap();
            String::from_utf8(offset.encode().unwrap()).unwrap()
        }
        let interval = std::time::Duration::from_secs(30);

        // Where it opened is what the checkpoint already says, perhaps in more detail.
        tokio::time::advance(interval).await;
        assert!(runtime.poll_event_batch().await.unwrap().is_empty());
        assert_eq!(stored(&runtime).await, "o");

        lsn.store(200, Ordering::SeqCst);
        assert!(runtime.poll_event_batch().await.unwrap().is_empty());
        assert!(stored(&runtime).await.contains("200"));
        assert_eq!(*confirmed.lock().unwrap(), vec![200], "after it is durable");

        // Not more often than the interval.
        lsn.store(300, Ordering::SeqCst);
        assert!(runtime.poll_event_batch().await.unwrap().is_empty());
        assert!(stored(&runtime).await.contains("200"));

        // An event in the consumer's hands: the position covers it, so it is not written.
        events.lock().unwrap().push_back(postgres_event("0/190"));
        tokio::time::advance(interval).await;
        let batch = runtime.poll_event_batch().await.unwrap();
        assert!(!batch.is_empty());
        lsn.store(500, Ordering::SeqCst);
        assert!(!runtime.poll_event_batch().await.unwrap().is_empty());
        runtime.checkpoint_quiet_position().await.unwrap();
        assert!(stored(&runtime).await.contains("200"));

        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        tokio::time::advance(interval).await;
        assert!(runtime.poll_event_batch().await.unwrap().is_empty());
        assert!(stored(&runtime).await.contains("500"));
    }

    /// A slot read with `pg_logical_slot_peek_*` returns the same window until it is told, so a
    /// window in which nothing passes the filter must not cost an interval.
    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn a_window_without_captured_changes_is_confirmed_at_once() {
        let (mut runtime, _, _) = cadence_runtime(&[], std::time::Duration::ZERO, 10).await;
        let lsn = Arc::new(AtomicU64::new(100));
        let confirmed: Arc<Mutex<Vec<u64>>> = Arc::default();
        runtime.stream = Some(Box::new(MovingStream {
            lsn: Arc::clone(&lsn),
            events: Arc::default(),
            confirmed: Arc::clone(&confirmed),
            at_once: true,
        }));
        for window in [200, 300, 400] {
            lsn.store(window, Ordering::SeqCst);
            assert!(runtime.poll_event_batch().await.unwrap().is_empty());
        }
        assert_eq!(*confirmed.lock().unwrap(), vec![200, 300, 400]);
    }

    /// A stream with an incremental snapshot whose position never moves: an idle database.
    #[cfg(feature = "postgres")]
    struct IdleSnapshotStream(Arc<Mutex<crate::source::IncrementalSnapshotState>>);

    #[cfg(feature = "postgres")]
    #[async_trait::async_trait]
    impl crate::source::StreamHandle for IdleSnapshotStream {
        async fn next_events(&mut self, _timeout_ms: u64) -> crate::core::Result<Vec<Event>> {
            Ok(Vec::new())
        }
        async fn save_position(
            &self,
            _checkpoint: &mut dyn crate::checkpoint::Checkpoint,
        ) -> crate::core::Result<()> {
            Ok(())
        }
        async fn confirm_lsn(&mut self, _lsn: u64) -> crate::core::Result<()> {
            Ok(())
        }
        fn position_offset(&self) -> Option<Box<dyn crate::core::Offset>> {
            Some(Box::new(
                crate::checkpoint::PostgresOffset::new(100, "slot")
                    .with_incremental_snapshot(Some(self.0.lock().unwrap().clone())),
            ))
        }
        fn offset_with_snapshot_progress(
            &self,
            stored: &dyn crate::core::Offset,
        ) -> crate::core::Result<Option<Box<dyn crate::core::Offset>>> {
            let offset = crate::checkpoint::PostgresOffset::from_bytes(&stored.encode()?)?
                .with_incremental_snapshot(Some(self.0.lock().unwrap().clone()));
            Ok(Some(Box::new(offset)))
        }
        async fn set_snapshot_paused(&mut self, paused: bool) -> crate::core::Result<bool> {
            Ok(std::mem::replace(
                &mut self.0.lock().unwrap().paused,
                paused,
            ))
        }
    }

    /// A runtime over an idle database, whose checkpoint lies inside a transaction.
    #[cfg(feature = "postgres")]
    async fn idle_snapshot_runtime(dir: &std::path::Path) -> CdcRuntime {
        let (mut runtime, _, _) = cadence_runtime(&[], std::time::Duration::ZERO, 10).await;
        let mut checkpoint = crate::checkpoint::FileCheckpoint::new(dir);
        let state = crate::source::IncrementalSnapshotState::default();
        checkpoint
            .save(
                &crate::checkpoint::PostgresOffset::new(100, "slot")
                    .with_incremental_snapshot(Some(state.clone()))
                    .with_transaction(Some(crate::checkpoint::TransactionResume {
                        tx_id: Some(7),
                        delivered: 2,
                        filter: "f".into(),
                    })),
                0,
            )
            .await
            .unwrap();
        runtime.config.checkpoint = Box::new(checkpoint);
        let stream = IdleSnapshotStream(Arc::new(Mutex::new(state)));
        runtime.quiet_position =
            crate::source::StreamHandle::position_offset(&stream).map(|position| {
                crate::checkpoint::StoredCheckpointRecord::from_offset(position.as_ref(), 0)
                    .unwrap()
            });
        runtime.stream = Some(Box::new(stream));
        runtime
    }

    #[cfg(feature = "postgres")]
    async fn stored_postgres(runtime: &CdcRuntime) -> crate::checkpoint::PostgresOffset {
        let offset = runtime.config.checkpoint.load().await.unwrap().unwrap();
        crate::checkpoint::PostgresOffset::from_bytes(&offset.encode().unwrap()).unwrap()
    }

    /// Pausing a snapshot changes the checkpoint of a database nobody writes to, at a position
    /// that cannot move. The store must not take that for a conflict.
    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn an_idle_database_stores_a_changed_snapshot_at_the_same_position() {
        let dir = tempfile::tempdir().unwrap();
        let mut runtime = idle_snapshot_runtime(dir.path()).await;
        runtime.pause_incremental_snapshot().await.unwrap();
        tokio::time::advance(std::time::Duration::from_secs(31)).await;
        let _ = runtime.poll_event_batch().await.unwrap();
        let stored = stored_postgres(&runtime).await;
        assert!(stored.incremental_snapshot.unwrap().paused);
        assert_eq!(stored.lsn, 100);
        assert_eq!(stored.transaction.unwrap().delivered, 2);
    }

    /// The answer to a control operation is a promise about a restart, not about this process.
    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn a_control_operation_is_answered_once_the_checkpoint_holds_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut runtime = idle_snapshot_runtime(dir.path()).await;
        let control = runtime.control_handle();
        let answer = tokio::spawn(async move { control.pause_incremental_snapshot().await });
        tokio::task::yield_now().await;
        let _ = runtime.poll_event_batch().await.unwrap();
        assert!(!answer.await.unwrap().unwrap(), "it was not paused before");
        let stored = stored_postgres(&runtime).await;
        assert!(stored.incremental_snapshot.unwrap().paused);
        assert_eq!(
            stored.transaction.unwrap().delivered,
            2,
            "the position is kept"
        );
    }

    /// A store that is down delays the answer. It neither fails the pipeline nor is it hidden.
    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn a_control_operation_waits_for_a_store_that_is_down() {
        let dir = tempfile::tempdir().unwrap();
        let mut runtime = idle_snapshot_runtime(dir.path()).await;
        let stored = runtime.config.checkpoint.load().await.unwrap().unwrap();
        let failing = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut store = SwitchableCheckpoint {
            inner: InMemoryCheckpoint::default(),
            failing: Arc::clone(&failing),
            lost: Arc::default(),
            lose_after_save: false,
        };
        store.save(stored.as_ref(), 0).await.unwrap();
        runtime.config.checkpoint = Box::new(store);
        failing.store(true, Ordering::SeqCst);

        let control = runtime.control_handle();
        let answer = tokio::spawn(async move { control.pause_incremental_snapshot().await });
        tokio::task::yield_now().await;
        let _ = runtime.poll_event_batch().await.unwrap();
        tokio::task::yield_now().await;
        assert!(!answer.is_finished(), "nothing holds the pause yet");

        failing.store(false, Ordering::SeqCst);
        let _ = runtime.poll_event_batch().await.unwrap();
        answer.await.unwrap().unwrap();
        let stored = stored_postgres(&runtime).await;
        assert!(stored.incremental_snapshot.unwrap().paused);
    }

    /// A reopened source knows only the checkpoint, so a change that never reached it is gone
    /// and its caller must hear that.
    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn a_control_operation_lost_with_the_stream_is_answered_with_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let mut runtime = idle_snapshot_runtime(dir.path()).await;
        runtime.config.checkpoint = Box::new(SwitchableCheckpoint {
            inner: InMemoryCheckpoint::default(),
            failing: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            lost: Arc::default(),
            lose_after_save: false,
        });
        let control = runtime.control_handle();
        let answer = tokio::spawn(async move { control.pause_incremental_snapshot().await });
        tokio::task::yield_now().await;
        let _ = runtime.poll_event_batch().await.unwrap();
        runtime.reopen_source = true;
        let _ = runtime.poll_event_batch().await;
        let error = answer.await.unwrap().unwrap_err().to_string();
        assert!(error.contains("send it again"), "{error}");
    }

    /// Pausing through `&mut` and stopping in good order must not start the snapshot again.
    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn stopping_stores_a_pause() {
        let dir = tempfile::tempdir().unwrap();
        let mut runtime = idle_snapshot_runtime(dir.path()).await;
        runtime.pause_incremental_snapshot().await.unwrap();
        runtime.stop().await.unwrap();
        let stored = stored_postgres(&runtime).await;
        assert!(stored.incremental_snapshot.unwrap().paused);
    }
    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn unknown_save_blocks_confirmation() {
        for persisted in [false, true] {
            let (mut runtime, confirmed, _) =
                cadence_runtime(&["0/10", "0/20"], std::time::Duration::ZERO, 10).await;
            runtime.config.checkpoint = Box::new(SwitchableCheckpoint {
                inner: InMemoryCheckpoint::default(),
                failing: Arc::new(std::sync::atomic::AtomicBool::new(!persisted)),
                lost: Arc::default(),
                lose_after_save: persisted,
            });
            let batch = runtime.poll_event_batch().await.unwrap();
            assert!(runtime.commit_ack(batch.ack_mode()).await.is_err());
            assert!(confirmed.lock().unwrap().is_empty());
        }
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn ownership_loss_stops_poll_and_confirmation_retry() {
        let (mut runtime, confirmed, lost) =
            cadence_runtime(&["0/10", "0/20"], std::time::Duration::ZERO, 10).await;
        runtime.config.checkpoint = Box::new(SwitchableCheckpoint {
            lose_after_save: false,
            inner: InMemoryCheckpoint::default(),
            failing: Arc::default(),
            lost: lost.clone(),
        });
        runtime.pending_confirmation_lsn = Some(16);
        lost.store(true, Ordering::SeqCst);
        let poll = runtime.poll_event_batch().await;
        assert!(confirmed.lock().unwrap().is_empty());
        assert!(poll.is_err());
        runtime.pending_confirmation_lsn = None;
        assert!(runtime.poll_event_batch().await.is_err());
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn an_acknowledged_position_waits_for_the_interval_then_is_written_and_confirmed() {
        let (mut runtime, confirmed, _) = cadence_runtime(
            &["0/10", "0/20"],
            std::time::Duration::from_secs(1),
            100_000,
        )
        .await;

        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        assert_eq!(
            durable_count(&runtime).await,
            0,
            "accepted, not yet written"
        );
        assert!(
            confirmed.lock().unwrap().is_empty(),
            "nothing confirmed before durable"
        );

        // The interval runs out while nothing is committed: the next poll writes it.
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        let batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(durable_count(&runtime).await, 1);
        assert_eq!(*confirmed.lock().unwrap(), vec![0x10]);

        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        assert_eq!(durable_count(&runtime).await, 1, "a new interval has begun");

        // Stopping writes what is owed and tells the source.
        runtime.stop().await.unwrap();
        assert_eq!(durable_count(&runtime).await, 2);
        assert_eq!(*confirmed.lock().unwrap(), vec![0x10, 0x20]);
    }

    /// Such a stream has nothing new to give until it is told.
    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn a_stream_that_reads_from_the_confirmed_position_is_told_at_once() {
        let (mut runtime, confirmed, _) =
            cadence_runtime(&[], std::time::Duration::from_secs(3600), 100_000).await;
        let stream = MockStreamHandle::new(Vec::new(), Arc::clone(&confirmed), Arc::default());
        runtime.stream = Some(Box::new(
            stream.with_replay_batch(vec![postgres_event("0/10")]),
        ));

        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        assert_eq!(durable_count(&runtime).await, 1);
        assert_eq!(*confirmed.lock().unwrap(), vec![0x10]);
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn the_event_cap_writes_within_the_interval() {
        let (mut runtime, confirmed, _) =
            cadence_runtime(&["0/10", "0/20"], std::time::Duration::from_secs(3600), 2).await;

        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        assert_eq!(durable_count(&runtime).await, 0);

        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        assert_eq!(
            durable_count(&runtime).await,
            2,
            "the second event reaches the cap"
        );
        assert_eq!(
            *confirmed.lock().unwrap(),
            vec![0x20],
            "only the latest is confirmed"
        );
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn the_source_is_not_told_a_position_whose_write_failed() {
        let (mut runtime, confirmed, failing) =
            cadence_runtime(&["0/10"], std::time::Duration::from_secs(1), 100_000).await;

        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();

        failing.store(true, Ordering::SeqCst);
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        assert!(
            runtime.poll_event_batch().await.is_err(),
            "the write failure surfaces"
        );
        assert!(confirmed.lock().unwrap().is_empty());

        // The store recovers: the position was kept, and the retry writes and confirms it.
        failing.store(false, Ordering::SeqCst);
        let _empty = runtime.poll_event_batch().await.unwrap();
        assert_eq!(durable_count(&runtime).await, 1);
        assert_eq!(*confirmed.lock().unwrap(), vec![0x10]);
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn force_stop_still_writes_what_was_acknowledged() {
        let (mut runtime, confirmed, _) =
            cadence_runtime(&["0/10"], std::time::Duration::from_secs(3600), 100_000).await;

        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        runtime.force_stop().await.unwrap();
        assert_eq!(durable_count(&runtime).await, 1);
        assert_eq!(*confirmed.lock().unwrap(), vec![0x10]);
    }

    /// What an earlier run still owed belongs to that run: written after a restart, it would move
    /// a checkpoint the source was just reopened from.
    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn a_restart_forgets_what_the_last_run_could_not_write() {
        let (mut runtime, confirmed, failing) =
            cadence_runtime(&["0/10"], std::time::Duration::from_secs(3600), 100_000).await;
        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        failing.store(true, Ordering::SeqCst);
        runtime.force_stop().await.unwrap();

        failing.store(false, Ordering::SeqCst);
        runtime.start().await.unwrap();
        runtime.flush_checkpoint().await.unwrap();
        assert_eq!(durable_count(&runtime).await, 0);
        assert!(confirmed.lock().unwrap().is_empty());
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn commit_ack_fails_when_confirm_lsn_fails_post_commit_by_default() {
        let mut event = event();
        event.source.source_name = "postgres".into();
        event.source.offset = "16/B374D848".into();

        let mut runtime = make_runtime_with_mock_source(
            MockSource::stream_only(vec![vec![event]])
                .with_confirm_lsn_error("simulated confirm_lsn failure"),
            vec![],
        );

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"offset".to_vec()),
                0,
            )
            .await
            .unwrap();

        runtime.start().await.unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        let error = runtime.commit_ack(batch.ack_mode()).await.expect_err(
            "default fail-fast policy should return an error after durable checkpoint commit",
        );

        assert!(matches!(
            error,
            crate::core::Error::PostCommitConfirmFailed {
                checkpoint_safe: true,
                ..
            }
        ));

        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            1
        );
        assert_eq!(runtime.admin_snapshot().in_flight_events, 0);
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn commit_ack_can_continue_when_confirm_lsn_fails_post_commit() {
        let mut event = event();
        event.source.source_name = "postgres".into();
        event.source.offset = "16/B374D848".into();

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_post_commit_source_confirm_policy(PostCommitSourceConfirmPolicy::Continue);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.source = RuntimeSource::Custom(Box::new(
            MockSource::stream_only(vec![vec![event]])
                .with_confirm_lsn_error("simulated confirm_lsn failure"),
        ));

        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            0
        );

        runtime.start().await.unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        runtime
            .commit_ack(batch.ack_mode())
            .await
            .expect("continue policy should keep ack successful after durable checkpoint commit");

        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            1
        );
        assert_eq!(runtime.admin_snapshot().in_flight_events, 0);
    }

    /// When `confirm_lsn` fails after a durable commit under the default `FailFast` policy, the
    /// slot is not advanced and the source replays the same events. With the idempotency guard they
    /// would all be suppressed, and the slot would stay where it is without anybody knowing.
    ///
    /// So the first attempt must surface `PostCommitConfirmFailed`, and without the guard a second
    /// `poll_event_batch` returns the same events: the source is live, not stuck.
    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn bug5_confirm_lsn_failure_surfaces_error_for_caller_to_handle() {
        let mut evt = event();
        evt.source.source_name = "postgres".into();
        evt.source.offset = "16/001A0000".into();

        // Use replay mode: same batch returned on every poll until confirm_lsn succeeds.
        // Idempotency guard disabled so the test can inspect raw replay behaviour.
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_idempotency_disabled();
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.source = RuntimeSource::Custom(Box::new(
            MockSource::stream_only(vec![])
                .with_replay_stream(vec![evt.clone()])
                .with_confirm_lsn_error("simulated slot advance failure"),
        ));

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"offset".to_vec()),
                0,
            )
            .await
            .unwrap();
        runtime.start().await.unwrap();

        // First poll: events delivered.
        let batch1 = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch1.len(), 1, "first poll should deliver the event");

        // Commit fails because confirm_lsn fails; slot not advanced.
        let err = runtime
            .commit_ack(batch1.ack_mode())
            .await
            .expect_err("FailFast policy must surface PostCommitConfirmFailed");
        assert!(
            matches!(
                err,
                crate::core::Error::PostCommitConfirmFailed {
                    checkpoint_safe: true,
                    ..
                }
            ),
            "expected PostCommitConfirmFailed, got {err:?}"
        );

        // The checkpoint WAS durably committed (checkpoint_safe = true).
        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            1,
            "checkpoint must be durable even though confirm_lsn failed"
        );

        // Second poll: slot still at old position → same event replayed.
        // Without idempotency guard this is visible as a non-empty batch.
        let batch2 = runtime.poll_event_batch().await.unwrap();
        assert_eq!(
            batch2.len(),
            1,
            "replayed batch must be visible when idempotency guard is disabled"
        );
    }

    /// A `confirm_lsn` failure must never become a *silent* stall.
    ///
    /// Otherwise the source keeps replaying already-committed events, the idempotency
    /// guard suppresses all of them (they were fingerprinted on the first pass), and
    /// every poll returns `EventBatch::empty()` while liveness and readiness both report
    /// healthy — an unbounded no-progress loop that accumulates WAL on the PostgreSQL
    /// primary with no error, no metric, and no log above `debug`.
    ///
    /// So the runtime retains the unconfirmed LSN, retries it before dedup runs on
    /// each poll, reports `readiness: false` while it is outstanding, and escalates to
    /// a hard `Unrecoverable` error once the no-progress loop is demonstrated.
    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn confirm_lsn_failure_escalates_instead_of_stalling_silently() {
        let mut evt = event();
        evt.source.source_name = "postgres".into();
        evt.source.offset = "16/001A0000".into();

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        // Default options: FailFast + idempotency guard enabled.
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.source = RuntimeSource::Custom(Box::new(
            MockSource::stream_only(vec![])
                .with_replay_stream(vec![evt.clone()])
                .with_confirm_lsn_error("simulated slot advance failure"),
        ));

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"offset".to_vec()),
                0,
            )
            .await
            .unwrap();
        runtime.start().await.unwrap();

        // First poll: events delivered (not yet seen by idempotency guard).
        let batch1 = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch1.len(), 1);

        // Commit fails: confirm_lsn failure → PostCommitConfirmFailed, slot not advanced.
        let err = runtime.commit_ack(batch1.ack_mode()).await.unwrap_err();
        assert!(matches!(
            err,
            crate::core::Error::PostCommitConfirmFailed { .. }
        ));

        // The unconfirmed position must be retained and surfaced as not-ready. This is
        // the signal that was entirely missing before: an operator polling health saw
        // `readiness: true` throughout the stall.
        assert!(
            !runtime.admin_snapshot().readiness,
            "a durably committed but unconfirmed source position must report not-ready"
        );

        // Subsequent polls replay the same events and the guard suppresses them. That
        // is tolerated briefly (the confirmation is retried each poll), but it must not
        // be tolerated indefinitely.
        let mut escalated = None;
        for _ in 0..super::UNCONFIRMED_STALL_POLL_LIMIT + 1 {
            match runtime.poll_event_batch().await {
                Ok(batch) => assert!(
                    batch.is_empty(),
                    "replayed events are suppressed while the position is unconfirmed"
                ),
                Err(error) => {
                    escalated = Some(error);
                    break;
                }
            }
        }

        let error = escalated.expect(
            "a persistent no-progress loop must escalate to a hard error, not idle forever",
        );
        assert!(
            matches!(error, crate::core::Error::Unrecoverable(_)),
            "expected Unrecoverable, got {error:?}"
        );
        let message = error.to_string();
        assert!(
            message.contains("not making progress"),
            "the error must name the failure mode: {message}"
        );
        assert!(
            message.contains("Operator action required"),
            "the error must tell the operator what to do: {message}"
        );
    }

    /// Connector-emitted schema-change events must land in the durable schema history.
    ///
    /// The connectors synthesize `Operation::SchemaChange` events directly rather than
    /// calling `capture_ddl_statement`, so the runtime records them where every
    /// connector's events converge — otherwise no production path populates the history.
    #[tokio::test]
    async fn connector_schema_change_events_populate_the_schema_history() {
        use crate::core::Operation;

        let mut ddl_event = event();
        ddl_event.op = Operation::SchemaChange;
        ddl_event.table = "users".into();
        ddl_event.before = BeforeImage::Unavailable;
        // Shape matches what the connectors actually emit: the synthesized
        // schema-change payload carries `result_schema` alongside the statement.
        ddl_event.after = Some(serde_json::json!({
            "ddl_type": "CREATE_TABLE",
            "schema": "public",
            "table": "users",
            "statement": "CREATE TABLE users (id BIGINT PRIMARY KEY, email TEXT)",
            "result_schema": {
                "schema": "public",
                "table": "users",
                "columns": [
                    {"name": "id", "data_type": "BIGINT", "nullable": false,
                     "constraints": ["PRIMARY KEY"]},
                    {"name": "email", "data_type": "TEXT", "nullable": true,
                     "constraints": []},
                ],
                "primary_keys": ["id"],
                "version": 0,
            },
        }));

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.start().await.unwrap();

        assert!(
            runtime
                .config
                .schema_history
                .latest_schema("public.users")
                .await
                .unwrap()
                .is_none(),
            "history must start empty"
        );

        runtime.enqueue_event(ddl_event).unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(
            batch.len(),
            1,
            "the schema-change event still reaches the consumer"
        );

        let recorded = runtime
            .config
            .schema_history
            .latest_schema("public.users")
            .await
            .unwrap();
        assert!(
            recorded.is_some(),
            "a connector-emitted schema change must be recorded in the schema history"
        );
    }

    /// `max_event_bytes` must actually bound the batch.
    ///
    /// Declared, defaulted, settable and documented as a flush limit, it is worthless
    /// unless something reads it: an operator setting it to protect a downstream with a
    /// hard message-size limit would get no protection and no warning.
    #[tokio::test]
    async fn max_event_bytes_bounds_the_delivered_batch() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let mut config =
            RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        // Small enough that only a couple of events fit per batch.
        config.options.max_event_bytes = Some(600);
        config.options.max_buffer_size = 100;

        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.start().await.unwrap();

        for index in 0..20 {
            let mut event = event();
            event.source.offset = format!("offset-{index}");
            event.after = Some(serde_json::json!({ "id": index, "blob": "x".repeat(200) }));
            runtime.enqueue_event(event).unwrap();
        }

        let batch = runtime.poll_event_batch().await.unwrap();
        assert!(
            !batch.is_empty(),
            "the byte budget must not stall delivery entirely"
        );
        assert!(
            batch.len() < 20,
            "the byte budget must cut the batch below the event-count limit, got {}",
            batch.len()
        );
    }

    /// A single event larger than the whole budget must still be delivered.
    ///
    /// Refusing would stall the pipeline permanently on one oversized row, with no way
    /// for the caller to make progress.
    #[tokio::test]
    async fn max_event_bytes_still_delivers_a_single_oversized_event() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let mut config =
            RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        config.options.max_event_bytes = Some(16);

        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.start().await.unwrap();

        let mut oversized = event();
        oversized.after = Some(serde_json::json!({ "blob": "x".repeat(10_000) }));
        runtime.enqueue_event(oversized).unwrap();

        let batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(
            batch.len(),
            1,
            "an event larger than the entire budget must still be delivered"
        );
    }

    type Written = Arc<std::sync::Mutex<Vec<(Vec<u8>, u64)>>>;

    /// A store whose every second write fails.
    struct EverySecondWriteFails {
        inner: InMemoryCheckpoint,
        written: Written,
        attempts: usize,
    }

    #[async_trait]
    impl crate::checkpoint::Checkpoint for EverySecondWriteFails {
        async fn save(
            &mut self,
            offset: &dyn crate::core::Offset,
            count: u64,
        ) -> crate::core::Result<()> {
            self.attempts += 1;
            if self.attempts % 2 == 1 {
                return Err(Error::CheckpointError("store unavailable".into()));
            }
            self.written.lock().unwrap().push((offset.encode()?, count));
            self.inner.save(offset, count).await
        }

        async fn load(&self) -> crate::core::Result<Option<Box<dyn crate::core::Offset>>> {
            self.inner.load().await
        }

        async fn get_committed_count(&self) -> crate::core::Result<u64> {
            self.inner.get_committed_count().await
        }
    }

    /// However a batch is acknowledged, each write holds the position of the last event
    /// acknowledged so far, and a failed write changes nothing.
    #[tokio::test]
    async fn every_acknowledged_prefix_writes_the_position_of_its_last_event() {
        const EVENTS: usize = 6;
        // Each bit says whether the batch is cut behind that event.
        for cuts in 0_u32..1 << (EVENTS - 1) {
            let written = Arc::new(std::sync::Mutex::new(Vec::new()));
            let checkpoint = EverySecondWriteFails {
                inner: InMemoryCheckpoint::default(),
                written: Arc::clone(&written),
                attempts: 0,
            };
            let mut runtime = CdcRuntime::new(RuntimeConfig::new(
                RuntimeSourceConfig::Disabled,
                checkpoint,
                InMemorySchemaHistory::default(),
            ))
            .unwrap();
            runtime.start().await.unwrap();
            for index in 0..EVENTS {
                let mut event = event();
                event.source.offset = format!("position-{index}");
                runtime.enqueue_event(event).unwrap();
            }

            let mut expected = Vec::new();
            let mut start = 0;
            for end in 1..=EVENTS {
                if end < EVENTS && cuts & (1 << (end - 1)) == 0 {
                    continue;
                }
                let prefix = |batch: EventBatch| match batch.ack_mode() {
                    AckMode::Required(token) => token.accept_prefix(end - start),
                    AckMode::NotRequired => panic!("an empty batch"),
                };
                let batch = runtime.poll_event_batch().await.unwrap();
                assert_eq!(batch.len(), EVENTS - start);
                runtime
                    .commit_ack(prefix(batch).unwrap())
                    .await
                    .unwrap_err();
                assert_eq!(*written.lock().unwrap(), expected);
                let batch = runtime.poll_event_batch().await.unwrap();
                assert_eq!(
                    batch.len(),
                    EVENTS - start,
                    "a failed write accepts nothing"
                );
                runtime.commit_ack(prefix(batch).unwrap()).await.unwrap();
                expected.push((format!("position-{}", end - 1).into_bytes(), end as u64));
                assert_eq!(*written.lock().unwrap(), expected);
                start = end;
            }
            runtime.stop().await.unwrap();
        }
    }

    /// Backpressure must be its own `ErrorKind`, not `Terminal`.
    ///
    /// `Terminal` is documented as "a permanent problem that retrying will not resolve",
    /// so an embedder following the crate's own retry guidance would shut the pipeline
    /// down on routine flow control.
    #[tokio::test]
    async fn buffer_full_reports_backpressure_not_terminal() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let mut config =
            RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        config.options.max_buffer_size = 2;

        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.start().await.unwrap();

        // Enqueue without acknowledging until the runtime pushes back.
        let error = loop {
            if let Err(error) = runtime.enqueue_event(event()) {
                break error;
            }
            match runtime.poll_event_batch().await {
                Ok(batch) if batch.is_empty() => {
                    panic!("runtime yielded nothing and never pushed back")
                }
                Ok(_) => continue,
                Err(error) => break error,
            }
        };
        assert_eq!(
            error.kind(),
            crate::core::ErrorKind::Backpressure,
            "backpressure must not be classified Terminal: {error:?}"
        );
        assert!(
            !error.is_recoverable(),
            "backpressure is not a transient source condition either"
        );
        let message = error.to_string();
        assert!(
            message.contains("acknowledge"),
            "the error must tell the caller how to clear it: {message}"
        );
    }

    /// Redelivery after a partial ack must expose exactly the uncommitted suffix.
    ///
    /// `EventBatch` now shares the delivery's buffer and carries an offset instead of
    /// deep-cloning the suffix on every re-poll. That makes redelivery allocation-free,
    /// but it also means `events()`, `len()` and `into_events()` must all respect the
    /// offset — getting any of them wrong would re-deliver already-committed events.
    #[tokio::test]
    async fn run_to_completion_flushes_the_sink_before_acknowledging() {
        // The ordering this method exists to own. Acknowledging before the flush
        // advances the durable checkpoint past events the sink never accepted, and a
        // crash in that gap loses them with no error anywhere.
        use crate::sink::MemorySinkAdapter;

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.register_sink(MemorySinkAdapter::new("mem"));
        runtime.start().await.unwrap();

        for index in 0..3 {
            let mut event = event();
            event.source.offset = format!("offset-{index}");
            runtime.enqueue_event(event).unwrap();
        }

        // The token cancels once the queue has drained, so the loop terminates.
        let shutdown = tokio_util::sync::CancellationToken::new();
        let stopper = shutdown.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            stopper.cancel();
        });

        let delivered = runtime.run_to_completion(shutdown).await.unwrap();
        assert_eq!(delivered, 3, "every enqueued event reaches the sink");

        let admin = runtime.admin_snapshot();
        assert_eq!(
            admin.total_events_committed, 3,
            "the checkpoint advanced only after the sink flushed"
        );

        let drained = runtime.stop().await.unwrap();
        assert!(drained.is_empty(), "nothing may be left uncommitted");
    }

    #[tokio::test]
    async fn run_to_completion_without_a_sink_says_so() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.start().await.unwrap();

        let error = runtime
            .run_to_completion(tokio_util::sync::CancellationToken::new())
            .await
            .expect_err("no sink registered");
        assert!(
            error.to_string().contains("register_sink"),
            "the error must name the remedy, got: {error}"
        );
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn the_checkpoint_uses_the_connectors_resume_position_not_the_events_own() {
        // An event's offset identifies the *change*; the resume position is the first
        // position **not** consumed. For PostgreSQL those differ, because logical decoding
        // filters at transaction granularity: resuming from a change LSN replays that whole
        // transaction on every restart. This asserts the runtime asks the connector rather
        // than reusing the event's offset.
        use crate::checkpoint::PostgresOffset;

        struct ResumeAwareStream;

        #[async_trait::async_trait]
        impl crate::source::StreamHandle for ResumeAwareStream {
            async fn next_events(&mut self, _timeout_ms: u64) -> crate::core::Result<Vec<Event>> {
                Ok(Vec::new())
            }
            async fn save_position(
                &self,
                _checkpoint: &mut dyn crate::checkpoint::Checkpoint,
            ) -> crate::core::Result<()> {
                Ok(())
            }
            async fn confirm_lsn(&mut self, _lsn: u64) -> crate::core::Result<()> {
                Ok(())
            }
            fn resume_offset_for(&self, _event: &Event) -> Option<String> {
                // Past the commit record, where the change's own LSN is not.
                Some("0/200".to_string())
            }
        }

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let source = crate::source::PostgresSourceConfig {
            replication_slot_name: "slot".into(),
            ..Default::default()
        };
        let config = RuntimeConfig::new(
            RuntimeSourceConfig::Postgres(source),
            checkpoint,
            schema_history,
        );
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.state = RuntimeState::Running;
        runtime.stream = Some(Box::new(ResumeAwareStream));

        let mut event = event();
        event.source.source_name = "postgres".into();
        event.source.offset = "0/100".into(); // the change's own LSN
        runtime.enqueue_event(event).unwrap();

        let batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch.len(), 1);
        runtime.commit_ack(batch.ack_mode()).await.unwrap();

        let stored = runtime
            .config
            .checkpoint
            .load()
            .await
            .unwrap()
            .expect("a checkpoint was written");
        let offset = PostgresOffset::from_bytes(&stored.encode().unwrap()).unwrap();
        assert_eq!(
            offset.lsn, 0x200,
            "the checkpoint must record the connector's resume position (0/200), not the \
             change's own LSN (0/100)"
        );
    }

    /// The PostgreSQL case above proved the override is honoured for the connector the
    /// runtime knows. This proves it for the one it does not — which is where the trait
    /// documentation's promise actually had to be taken on faith.
    #[tokio::test]
    async fn a_custom_sources_resume_position_reaches_the_checkpoint() {
        // `build_checkpoint_offset` must consult `resume_offset_for` on the generic path,
        // not read `event.source.offset` directly: that hook is how a log filtering at
        // transaction granularity avoids a guaranteed duplicate per restart, and
        // discarding its answer is invisible from the outside.
        struct CustomResumeStream;

        #[async_trait::async_trait]
        impl crate::source::StreamHandle for CustomResumeStream {
            async fn next_events(&mut self, _timeout_ms: u64) -> crate::core::Result<Vec<Event>> {
                Ok(Vec::new())
            }
            async fn save_position(
                &self,
                _checkpoint: &mut dyn crate::checkpoint::Checkpoint,
            ) -> crate::core::Result<()> {
                Ok(())
            }
            async fn confirm_lsn(&mut self, _lsn: u64) -> crate::core::Result<()> {
                Ok(())
            }
            fn resume_offset_for(&self, _event: &Event) -> Option<String> {
                Some("boundary-200".to_string())
            }
        }

        let config = RuntimeConfig::new(
            RuntimeSourceConfig::Disabled,
            InMemoryCheckpoint::default(),
            InMemorySchemaHistory::default(),
        );
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.state = RuntimeState::Running;
        runtime.stream = Some(Box::new(CustomResumeStream));

        let mut event = event();
        event.source.source_name = "my-connector".into();
        event.source.offset = "change-100".into();
        runtime.enqueue_event(event).unwrap();

        let batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch.len(), 1);
        runtime.commit_ack(batch.ack_mode()).await.unwrap();

        let stored = runtime
            .config
            .checkpoint
            .load()
            .await
            .unwrap()
            .expect("a checkpoint was written");
        assert_eq!(
            String::from_utf8(stored.encode().unwrap()).unwrap(),
            "boundary-200",
            "the checkpoint must record the handle's resume position verbatim, not the \
             change's own offset"
        );
    }

    /// A caller that timed out has reported a failure, which must stay true.
    #[tokio::test]
    async fn a_control_command_whose_caller_gave_up_is_not_applied() {
        struct PauseCounter(Arc<Mutex<u32>>);

        #[async_trait::async_trait]
        impl crate::source::StreamHandle for PauseCounter {
            async fn next_events(&mut self, _timeout_ms: u64) -> crate::core::Result<Vec<Event>> {
                Ok(Vec::new())
            }
            async fn save_position(
                &self,
                _checkpoint: &mut dyn crate::checkpoint::Checkpoint,
            ) -> crate::core::Result<()> {
                Ok(())
            }
            async fn confirm_lsn(&mut self, _lsn: u64) -> crate::core::Result<()> {
                Ok(())
            }
            async fn set_snapshot_paused(&mut self, _paused: bool) -> crate::core::Result<bool> {
                *self.0.lock().expect("count lock") += 1;
                Ok(false)
            }
        }

        let applied = Arc::new(Mutex::new(0));
        let mut runtime = CdcRuntime::new(RuntimeConfig::new(
            RuntimeSourceConfig::Disabled,
            InMemoryCheckpoint::default(),
            InMemorySchemaHistory::default(),
        ))
        .unwrap();
        let control = runtime.control_handle();
        runtime.start().await.unwrap();
        runtime.stream = Some(Box::new(PauseCounter(Arc::clone(&applied))));

        let wait = std::time::Duration::from_millis(20);
        tokio::time::timeout(wait, control.pause_incremental_snapshot())
            .await
            .expect_err("nothing polls yet, so the caller gives up");
        let _batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(
            *applied.lock().unwrap(),
            0,
            "an abandoned command was applied"
        );
    }

    #[tokio::test]
    async fn a_control_handle_drives_the_runtime_from_another_task() {
        // The problem this solves: an event loop holds `&mut CdcRuntime` for its lifetime,
        // so an admin endpoint cannot reach the runtime at all without a channel. This
        // asserts the command really is applied by the poll loop and the reply comes back.
        use crate::source::{IncrementalSnapshotState, IncrementalSnapshotTableState};

        struct SnapshotStream {
            state: Arc<Mutex<IncrementalSnapshotState>>,
        }

        #[async_trait::async_trait]
        impl crate::source::StreamHandle for SnapshotStream {
            async fn next_events(&mut self, _timeout_ms: u64) -> crate::core::Result<Vec<Event>> {
                Ok(Vec::new())
            }
            async fn save_position(
                &self,
                _checkpoint: &mut dyn crate::checkpoint::Checkpoint,
            ) -> crate::core::Result<()> {
                Ok(())
            }
            async fn confirm_lsn(&mut self, _lsn: u64) -> crate::core::Result<()> {
                Ok(())
            }
            fn incremental_snapshot_state(&self) -> Option<IncrementalSnapshotState> {
                Some(self.state.lock().expect("state lock").clone())
            }
            async fn set_snapshot_paused(&mut self, paused: bool) -> crate::core::Result<bool> {
                let mut state = self.state.lock().expect("state lock");
                let previous = state.paused;
                state.paused = paused;
                Ok(previous)
            }
            async fn stop_snapshot(&mut self) -> crate::core::Result<usize> {
                let mut state = self.state.lock().expect("state lock");
                let abandoned = state.tables.iter().filter(|t| !t.is_complete).count();
                state.tables.clear();
                Ok(abandoned)
            }
        }

        let shared = Arc::new(Mutex::new(IncrementalSnapshotState {
            snapshot_id: "snap-1".into(),
            paused: false,
            stopped: false,
            generation: 0,
            tables: vec![IncrementalSnapshotTableState {
                table: "public.orders".into(),
                rows_emitted: 42,
                ..Default::default()
            }],
        }));

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        let control = runtime.control_handle();
        runtime.start().await.unwrap();
        runtime.stream = Some(Box::new(SnapshotStream {
            state: Arc::clone(&shared),
        }));

        // Nothing has been published until a poll completes.
        assert!(control.incremental_snapshot_state().is_none());
        assert!(control.is_connected());

        // The command is queued from another task and applied by the poll loop.
        let issuer = control.clone();
        let pause = tokio::spawn(async move { issuer.pause_incremental_snapshot().await });

        // Drive the loop until the command has been serviced.
        let mut was_paused = None;
        for _ in 0..50 {
            let _ = runtime.poll_event_batch().await.unwrap();
            if pause.is_finished() {
                was_paused = Some(pause.await.expect("task joins").expect("command applied"));
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            was_paused,
            Some(false),
            "pause must report the previous state and must have been applied"
        );
        assert!(shared.lock().unwrap().paused, "the driver really paused");

        // Progress is readable through `&self`, without touching the runtime.
        let progress = control
            .incremental_snapshot_state()
            .expect("published after a poll");
        assert_eq!(progress.snapshot_id, "snap-1");
        assert_eq!(progress.rows_emitted(), 42);
        assert_eq!(progress.tables_remaining(), 1);
        assert!(progress.paused);
    }

    #[tokio::test]
    async fn a_control_command_fails_fast_once_the_runtime_is_gone() {
        // Better than hanging forever: an admin endpoint gets an actionable error instead
        // of a request that never returns.
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let runtime = CdcRuntime::new(config).unwrap();
        let control = runtime.control_handle();
        assert!(control.is_connected());

        drop(runtime);

        assert!(!control.is_connected());
        let error = control
            .pause_incremental_snapshot()
            .await
            .expect_err("no runtime to service the command");
        assert!(
            error.to_string().contains("dropped"),
            "the error must name the cause, got: {error}"
        );
    }

    #[tokio::test]
    async fn an_ack_token_cannot_be_committed_twice() {
        // `AckToken` is `Clone` and `EventBatch::ack_mode(&self)` mints a fresh copy on
        // every call, so nothing stopped a caller from committing the same token twice.
        // The second commit matched the delivery id, saw a shorter remaining prefix, and
        // advanced the checkpoint over the *next* events — which the caller had never
        // been handed. Silent, permanent data loss from an ordinary double-ack.
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.start().await.unwrap();
        for index in 0..4 {
            let mut event = event();
            event.source.offset = format!("offset-{index}");
            runtime.enqueue_event(event).unwrap();
        }

        let batch = runtime.poll_event_batch().await.unwrap();
        let AckMode::Required(token) = batch.ack_mode() else {
            panic!("expected an ack token")
        };
        let prefix = token.accept_prefix(2).unwrap();
        let replayed = prefix.clone();
        runtime.commit_ack(prefix).await.unwrap();

        let error = runtime
            .commit_ack(replayed)
            .await
            .expect_err("a spent ack token must be refused");
        assert!(
            error.to_string().contains("already been committed"),
            "the error must name the cause, got: {error}"
        );

        let redelivered = runtime.poll_event_batch().await.unwrap();
        assert_eq!(
            redelivered.events()[0].source.offset,
            "offset-2",
            "the refused commit must not have advanced past the uncommitted tail"
        );
    }

    #[tokio::test]
    async fn redelivered_batch_view_excludes_committed_prefix() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.start().await.unwrap();

        for index in 0..5 {
            let mut event = event();
            event.source.offset = format!("offset-{index}");
            runtime.enqueue_event(event).unwrap();
        }

        let batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch.len(), 5);

        // Commit only the first two.
        let AckMode::Required(token) = batch.ack_mode() else {
            panic!("expected an ack token")
        };
        let first_two = token.accept_prefix(2).unwrap();
        runtime.commit_ack(first_two).await.unwrap();

        let redelivered = runtime.poll_event_batch().await.unwrap();
        assert_eq!(
            redelivered.len(),
            3,
            "only the uncommitted suffix redelivers"
        );
        assert_eq!(redelivered.events().len(), 3, "events() honours the offset");
        assert_eq!(
            redelivered.events()[0].source.offset,
            "offset-2",
            "redelivery must resume after the committed prefix"
        );

        let owned = redelivered.into_events();
        assert_eq!(owned.len(), 3, "into_events() honours the offset");
        assert_eq!(owned[0].source.offset, "offset-2");
        assert_eq!(owned[2].source.offset, "offset-4");
    }

    /// The health verdict must separate "quiet source" from "stuck pipeline".
    ///
    /// `RuntimeState` cannot: a connector streaming from an idle database and one hung
    /// on a dead socket both report `state = running` with flat counters. An operator
    /// seeing "no events for 10 minutes" could not tell which, so the signal was
    /// unusable for alerting.
    #[tokio::test]
    async fn health_verdict_distinguishes_idle_from_stalled() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();

        // Not started.
        assert_eq!(runtime.admin_snapshot().health, HealthVerdict::NotRunning);
        assert!(!runtime.admin_snapshot().health.is_alertable());

        runtime.start().await.unwrap();

        // Running, nothing to do: idle, and deliberately NOT alertable. Paging on a
        // quiet database is what trains operators to ignore the alert.
        let idle = runtime.admin_snapshot().health;
        assert_eq!(idle, HealthVerdict::Idle);
        assert!(
            !idle.is_alertable(),
            "a quiet source must not page anyone: {idle:?}"
        );

        // Events flowing and committed: healthy.
        runtime.enqueue_event(event()).unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        assert_eq!(runtime.admin_snapshot().health, HealthVerdict::Healthy);

        // Stopped.
        runtime.stop().await.unwrap();
        assert_eq!(runtime.admin_snapshot().health, HealthVerdict::NotRunning);
    }

    /// A source that goes quiet after delivering events is `Idle`, never `Stalled`.
    ///
    /// This is the regression that made the whole verdict untrustworthy. `last_poll_at_ms`
    /// was written only on the path that handed over at least one event, so on an idle
    /// source — where every poll legitimately returns empty — it froze at the last event
    /// while the poll loop kept turning perfectly. Thirty seconds of quiet was then
    /// reported as `Stalled { "the poll loop is blocked, not idle" }`: the alertable
    /// verdict, with a reason that stated the exact opposite of what was happening.
    ///
    /// Two things are asserted here, because fixing only the first leaves the feature
    /// half-built: empty polls keep the poll timestamp fresh, *and* a quiet source falls
    /// through to `Idle` rather than being pinned to `Healthy` by one long-past event.
    #[tokio::test]
    async fn health_verdict_reports_a_quiet_source_as_idle_not_stalled() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.start().await.unwrap();

        runtime.enqueue_event(event()).unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();
        assert_eq!(runtime.admin_snapshot().health, HealthVerdict::Healthy);

        // Backdate both timestamps by a full minute — well past the 30s stall threshold —
        // so the next poll's effect on each is unambiguous at millisecond resolution.
        // Wall-clock sleeps would make this slow and flaky; the fields are what the
        // health check reads, so moving them *is* the passage of time.
        let long_ago = runtime.last_poll_at_ms.expect("a poll has happened") - 60_000;
        runtime.last_poll_at_ms = Some(long_ago);
        runtime.last_delivery_at_ms = Some(long_ago);

        // An idle source: this poll legitimately returns an empty batch.
        let empty = runtime.poll_event_batch().await.unwrap();
        assert!(
            empty.is_empty(),
            "a disabled source has nothing to hand over"
        );

        // The poll happened, so the poll timestamp must have moved — written only on the
        // path that delivers events, an idle source would leave it frozen at the last
        // event while the loop kept turning.
        let polled_at = runtime.last_poll_at_ms.expect("polls have happened");
        assert!(
            polled_at > long_ago,
            "an empty poll must still record a poll: {polled_at} is not later than {long_ago}",
        );
        assert_eq!(
            runtime.last_delivery_at_ms,
            Some(long_ago),
            "an empty poll must NOT count as a delivery; the two signals stay separate",
        );

        // Now ask for the verdict at a moment well past the stall threshold since the
        // last *event*, but current as of the last *poll*.
        let now_ms = polled_at + 1;
        assert!(
            now_ms.saturating_sub(long_ago) > HEALTH_MIN_POLL_STALL_MS,
            "the source must be quiet for longer than the stall threshold",
        );

        let verdict = runtime.derive_health(now_ms);
        assert_eq!(
            verdict,
            HealthVerdict::Idle,
            "a quiet source with a live poll loop is idle, not stalled: {verdict:?}",
        );
        assert!(
            !verdict.is_alertable(),
            "a quiet database must never page anyone",
        );

        // …and the moment the poll loop itself stops turning, it is stalled.
        runtime.last_poll_at_ms = Some(long_ago);
        let verdict = runtime.derive_health(now_ms);
        let HealthVerdict::Stalled { cause, reason } = &verdict else {
            panic!("a poll loop that stopped turning must be stalled, got {verdict:?}");
        };
        assert_eq!(*cause, StallCause::PollLoopNotTurning);
        assert!(
            reason.contains("no poll has returned"),
            "the reason must name the signal that fired: {reason}",
        );
        assert!(
            verdict.is_alertable(),
            "a genuinely stalled poll loop must page",
        );
    }

    /// A runtime that is `Running` but never polled at all is stalled, not idle.
    ///
    /// With `last_poll_at_ms` at `None` the poll-loop check simply did not run, so an
    /// embedder that started the runtime and then never called `poll_event_batch` —
    /// a wedged supervisor, a task that panicked before its loop — reported `Idle`
    /// indefinitely. `started_at_ms` is the reference point when no poll has happened yet.
    #[tokio::test]
    async fn health_verdict_reports_a_runtime_that_was_never_polled() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.start().await.unwrap();

        let started_at = runtime.started_at_ms.expect("start() stamps this");
        assert!(runtime.last_poll_at_ms.is_none(), "no poll has been made");

        // Just after start: nothing to report yet.
        assert_eq!(runtime.derive_health(started_at + 10), HealthVerdict::Idle);

        let now_ms = started_at + HEALTH_MIN_POLL_STALL_MS + 1_000;
        let verdict = runtime.derive_health(now_ms);
        let HealthVerdict::Stalled { cause, reason } = &verdict else {
            panic!("a runtime nobody polls must be stalled, got {verdict:?}");
        };
        assert_eq!(*cause, StallCause::PollLoopNotTurning);
        assert!(
            reason.contains("no poll has been made since the runtime started"),
            "the reason must distinguish 'never polled' from 'stopped polling': {reason}",
        );
    }

    /// The stall threshold can be named explicitly, and bad values are rejected at build.
    ///
    /// The derived threshold is `max_poll_wait_ms × 6` with a 30s floor, which scales up
    /// with the poll budget and has no way back down: at `max_poll_wait_ms = 60_000` a
    /// pipeline could be wedged for six minutes before anything said so. An operator has
    /// to be able to state the detection window they need.
    ///
    /// Both rejections guard the same failure from opposite ends — a threshold that
    /// reports a *healthy* pipeline as stalled, which is the verdict that pages someone.
    #[tokio::test]
    async fn the_health_stall_threshold_can_be_set_and_is_validated() {
        fn config_with(poll_wait_ms: u64, threshold_ms: Option<u64>) -> RuntimeConfig {
            let mut config = RuntimeConfig::new(
                RuntimeSourceConfig::Disabled,
                InMemoryCheckpoint::default(),
                InMemorySchemaHistory::default(),
            );
            config.options.max_poll_wait_ms = poll_wait_ms;
            config.options.health_stall_threshold_ms = threshold_ms;
            config
        }

        // Below the floor: the verdict would be measuring the health-check interval.
        let Err(error) = CdcRuntime::new(config_with(
            5_000,
            Some(HEALTH_MIN_CONFIGURABLE_STALL_MS - 1),
        )) else {
            panic!("a sub-minimum threshold must be rejected");
        };
        assert!(
            error.to_string().contains("health_stall_threshold_ms"),
            "the error must name the setting: {error}"
        );

        // Inside the poll budget: a merely-slow poll would read as a stalled pipeline.
        let Err(error) = CdcRuntime::new(config_with(60_000, Some(30_000))) else {
            panic!("a threshold inside the poll budget must be rejected");
        };
        assert!(
            error.to_string().contains("max_poll_wait_ms"),
            "the error must explain the relationship: {error}"
        );

        // A long poll budget with a deliberately tighter window than the derived six
        // minutes — the case the setting exists for.
        let mut runtime = CdcRuntime::new(config_with(60_000, Some(90_000))).unwrap();
        runtime.start().await.unwrap();
        runtime.enqueue_event(event()).unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();

        let polled_at = runtime.last_poll_at_ms.unwrap();
        // Past the configured 90s window, but far inside the 360s the default would have
        // derived from this poll budget.
        runtime.last_poll_at_ms = Some(polled_at - 100_000);
        let verdict = runtime.derive_health(polled_at);
        let HealthVerdict::Stalled { cause, reason } = &verdict else {
            panic!("the configured threshold must be the one that applies, got {verdict:?}");
        };
        assert_eq!(*cause, StallCause::PollLoopNotTurning);
        assert!(
            reason.contains("threshold 90000ms"),
            "the reason must quote the threshold actually in force: {reason}"
        );

        // …and the default still derives, so nothing changes for anyone who sets nothing.
        let runtime = CdcRuntime::new(config_with(60_000, None)).unwrap();
        assert!(runtime.config.options.health_stall_threshold_ms.is_none());
    }

    /// A batch the embedder keeps failing to deliver is its own stall, and it outranks the
    /// two causes its symptoms resemble. While a batch is held for retry nothing polls and
    /// nothing commits, so without the report the verdict was `PollLoopNotTurning` — which
    /// `/livez` restarts on, and a restart cannot fix a destination that refuses writes.
    #[tokio::test]
    async fn health_verdict_names_a_failing_delivery_rather_than_its_symptoms() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let mut config =
            RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        config.options.max_poll_wait_ms = 1;
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.start().await.unwrap();

        runtime.enqueue_event(event()).unwrap();
        let held = runtime.poll_event_batch().await.unwrap();
        let polled_at = runtime.last_poll_at_ms.unwrap();
        // Ten minutes of no poll and no commit: without a report, a poll-loop stall.
        runtime.last_poll_at_ms = Some(polled_at - 600_000);
        runtime.last_commit_at_ms = Some(polled_at - 600_000);
        let unreported = runtime.derive_health(polled_at);
        assert!(
            matches!(&unreported, HealthVerdict::Stalled { cause, .. } if *cause == StallCause::PollLoopNotTurning),
            "the control: unreported, the symptoms read as a poll stall: {unreported:?}"
        );

        // Reported, but only just: inside the threshold it is neither cause.
        runtime.record_delivery_failure(&"no leader for cdc.app.orders__ddl_events-0");
        let fresh = runtime.derive_health(polled_at);
        assert!(
            !matches!(fresh, HealthVerdict::Stalled { .. }),
            "a fresh failure is explained by the retry, not a stall: {fresh:?}"
        );

        // Past the threshold it is the stall, and the reason carries the destination's words.
        runtime.record_delivery_failure(&"no leader for cdc.app.orders__ddl_events-0");
        let failing_since = runtime.delivery_failure.as_ref().unwrap().since_ms;
        let verdict = runtime.derive_health(failing_since + 600_000);
        let HealthVerdict::Stalled { cause, reason } = &verdict else {
            panic!("a delivery failing for ten minutes is a stall, got {verdict:?}");
        };
        assert_eq!(*cause, StallCause::DeliveryFailing);
        assert!(reason.contains("2 time(s)"), "{reason}");
        assert!(reason.contains("__ddl_events-0"), "{reason}");

        // A successful commit clears it; the old poll gap is then reported for what it is.
        runtime.commit_ack(held.ack_mode()).await.unwrap();
        assert!(runtime.delivery_failure.is_none());
        let after_commit = runtime.derive_health(failing_since + 600_000);
        assert!(
            !matches!(&after_commit, HealthVerdict::Stalled { cause, .. } if *cause == StallCause::DeliveryFailing),
            "a commit must clear the delivery failure: {after_commit:?}"
        );
    }

    /// `StallCause::ALL` lists every variant: the `match` below stops compiling when one is
    /// added, and the count then fails until `ALL` gains it.
    #[test]
    fn stall_cause_all_lists_every_variant() {
        let named = |cause: StallCause| match cause {
            StallCause::SourcePositionLost
            | StallCause::UnconfirmedSourcePosition
            | StallCause::DeliveryFailing
            | StallCause::PollLoopNotTurning
            | StallCause::ConsumerNotAcknowledging => cause.as_str(),
        };
        let labels: std::collections::BTreeSet<_> =
            StallCause::ALL.iter().map(|c| named(*c)).collect();
        assert_eq!(
            labels.len(),
            5,
            "ALL must hold each variant once: {labels:?}"
        );
    }

    /// Each cause routes to one owner, and only a poll loop that stopped turning is helped by a
    /// restart — the answer `/livez` acts on and the operator console words.
    #[test]
    fn every_stall_cause_names_its_owner_and_whether_a_restart_helps() {
        let routing: Vec<_> = StallCause::ALL
            .iter()
            .map(|cause| {
                (
                    cause.as_str(),
                    cause.owner().as_str(),
                    cause.restart_helps(),
                )
            })
            .collect();
        assert_eq!(
            routing,
            [
                ("source_position_lost", "source", false),
                ("unconfirmed_source_position", "source", false),
                ("delivery_failing", "destination", false),
                ("poll_loop_not_turning", "rustcdc", true),
                ("consumer_not_acknowledging", "destination", false),
            ]
        );
    }

    /// A consumer that stops acknowledging is a stall, and must say so.
    ///
    /// This is the case that looks identical to source idleness in the raw counters:
    /// the source is fine, the poll loop is fine, and nothing is committing.
    #[tokio::test]
    async fn health_verdict_reports_a_consumer_that_stopped_acknowledging() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let mut config =
            RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        config.options.max_poll_wait_ms = 1;

        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.start().await.unwrap();

        runtime.enqueue_event(event()).unwrap();
        let _delivered = runtime.poll_event_batch().await.unwrap();
        // Deliberately no commit_ack.

        // A pipeline that last committed long ago, and was handed this batch just now, is
        // quiet rather than stuck.
        let long_ago = Some(super::now_millis().saturating_sub(10 * 60 * 1000));
        runtime.last_commit_at_ms = long_ago;
        assert_eq!(runtime.admin_snapshot().health, HealthVerdict::Healthy);
        runtime.last_commit_at_ms = None;
        assert_eq!(runtime.admin_snapshot().health, HealthVerdict::Healthy);

        // The same batch, still unacknowledged ten minutes later.
        runtime.last_delivery_at_ms = long_ago;

        let health = runtime.admin_snapshot().health;
        match &health {
            HealthVerdict::Stalled { cause, reason } => {
                assert_eq!(*cause, StallCause::ConsumerNotAcknowledging);
                assert!(
                    reason.contains("commit_ack"),
                    "the reason must name the remedy: {reason}"
                );
                assert!(
                    reason.contains("none acknowledged"),
                    "the reason must name the condition: {reason}"
                );
            }
            other => panic!("expected a stall verdict, got {other:?}"),
        }
        assert!(health.is_alertable());
    }

    /// An unconfirmed committed position must dominate the verdict.
    ///
    /// It is the most severe condition — the source retains its log (WAL on a
    /// PostgreSQL primary) until it clears — so it must be reported even when other
    /// signals look fine.
    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn health_verdict_reports_an_unconfirmed_source_position() {
        let mut evt = event();
        evt.source.source_name = "postgres".into();
        evt.source.offset = "16/001A0000".into();

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.source = RuntimeSource::Custom(Box::new(
            MockSource::stream_only(vec![])
                .with_replay_stream(vec![evt])
                .with_confirm_lsn_error("simulated slot advance failure"),
        ));
        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"offset".to_vec()),
                0,
            )
            .await
            .unwrap();
        runtime.start().await.unwrap();

        let batch = runtime.poll_event_batch().await.unwrap();
        let _ = runtime.commit_ack(batch.ack_mode()).await;

        let health = runtime.admin_snapshot().health;
        match &health {
            HealthVerdict::Stalled { cause, reason } => {
                assert_eq!(*cause, StallCause::UnconfirmedSourcePosition);
                assert!(
                    reason.contains("could not be confirmed"),
                    "the reason must name the unconfirmed position: {reason}"
                );
            }
            other => panic!("expected a stall verdict, got {other:?}"),
        }
    }

    /// The Prometheus surface must expose exactly one active health verdict.
    #[tokio::test]
    async fn prometheus_output_exposes_the_health_verdict() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.start().await.unwrap();

        let text = runtime.admin_metrics_prometheus();
        let active = text
            .lines()
            .filter(|line| line.starts_with("rustcdc_runtime_health{") && line.ends_with(" 1"))
            .count();
        assert_eq!(
            active, 1,
            "exactly one verdict must be active so an alert rule is unambiguous:\n{text}"
        );
        assert!(
            text.contains("rustcdc_runtime_events_skipped_total"),
            "the skipped-event counter must be exposed: any non-zero value means data loss"
        );
    }

    /// Startup must not refuse to run merely because retention is unconfigured.
    #[tokio::test]
    async fn start_succeeds_without_a_schema_history_retention_policy() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut config = config;
        config.options.schema_history_retention = None;
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime
            .start()
            .await
            .expect("missing retention must warn, not block startup");
    }

    /// The happy path of the same mechanism: once the source accepts the confirmation,
    /// the runtime clears the pending position and returns to ready.
    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn recovered_confirm_lsn_clears_the_pending_position_and_restores_readiness() {
        let mut evt = event();
        evt.source.source_name = "postgres".into();
        evt.source.offset = "16/001A0000".into();

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();
        let source = MockSource::stream_only(vec![])
            .with_replay_stream(vec![evt.clone()])
            .with_confirm_lsn_error("simulated slot advance failure");
        let failure_handle = source.confirm_lsn_error_handle();
        runtime.source = RuntimeSource::Custom(Box::new(source));

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"offset".to_vec()),
                0,
            )
            .await
            .unwrap();
        runtime.start().await.unwrap();

        let batch = runtime.poll_event_batch().await.unwrap();
        let _ = runtime.commit_ack(batch.ack_mode()).await;
        assert!(runtime.pending_confirmation_lsn.is_some());
        assert!(!runtime.admin_snapshot().readiness);

        // Source recovers: the next poll's retry succeeds.
        *failure_handle.lock().unwrap() = None;
        let _replayed = runtime.poll_event_batch().await.unwrap();

        assert!(
            runtime.pending_confirmation_lsn.is_none(),
            "a successful retry must clear the pending position"
        );
        assert!(
            runtime.admin_snapshot().readiness,
            "readiness must recover once the position is confirmed"
        );
    }

    #[tokio::test]
    async fn commit_ack_fails_when_snapshot_checkpoint_fails_pre_commit() {
        let mut snapshot_event = event();
        snapshot_event.snapshot = Some(SnapshotMetadata {
            snapshot_id: "snap-1".into(),
            chunk_index: 0,
            is_last_chunk: false,
        });

        let mut runtime = make_runtime_with_mock_source(
            MockSource::with_snapshot(vec![vec![snapshot_event]], vec![])
                .with_snapshot_checkpoint_error("simulated snapshot checkpoint failure"),
            vec!["users".to_string()],
        );

        runtime.start().await.unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        let error = runtime
            .commit_ack(batch.ack_mode())
            .await
            .expect_err("ack should fail before durable commit when snapshot checkpoint fails");

        assert!(matches!(error, crate::core::Error::CheckpointError(_)));

        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            0
        );
        assert_eq!(runtime.admin_snapshot().in_flight_events, 1);
    }

    #[tokio::test]
    async fn mock_source_poll_event_batch_redelivers_until_acknowledged() {
        let mut runtime = make_runtime_with_mock_source(
            MockSource::stream_only(vec![vec![event(), event()]]),
            vec![],
        );

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"offset".to_vec()),
                0,
            )
            .await
            .unwrap();

        runtime.start().await.unwrap();

        let first = runtime.poll_event_batch().await.unwrap();
        let AckMode::Required(first_token) = first.ack_mode() else {
            panic!("expected first ack token")
        };
        let second = runtime.poll_event_batch().await.unwrap();
        let AckMode::Required(second_token) = second.ack_mode() else {
            panic!("expected second ack token")
        };

        assert_eq!(first.events(), second.events());
        assert_eq!(first_token, second_token);

        runtime.commit_ack(first_token).await.unwrap();
        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            2
        );
    }

    #[tokio::test]
    async fn mock_source_commit_ack_supports_partial_ack_and_retry() {
        let mut runtime = make_runtime_with_mock_source(
            MockSource::stream_only(vec![vec![event(), event(), event()]]),
            vec![],
        );

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"offset".to_vec()),
                0,
            )
            .await
            .unwrap();

        runtime.start().await.unwrap();

        let batch = runtime.poll_event_batch().await.unwrap();
        let AckMode::Required(token) = batch.ack_mode() else {
            panic!("expected ack token")
        };
        let accepted = token.accept_prefix(2).unwrap();

        runtime.commit_ack(accepted).await.unwrap();
        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            2
        );

        let retried = runtime.poll_event_batch().await.unwrap();
        assert_eq!(retried.len(), 1);

        runtime.commit_ack(retried.ack_mode()).await.unwrap();
        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            3
        );
    }

    #[tokio::test]
    async fn runtime_event_batches_stream_yields_non_empty_batches() {
        let mut runtime =
            make_runtime_with_mock_source(MockSource::stream_only(vec![vec![event()]]), vec![]);

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"offset".to_vec()),
                0,
            )
            .await
            .unwrap();

        runtime.start().await.unwrap();

        let batch = {
            let mut batches = runtime.event_batches();
            batches.next().await.unwrap().unwrap()
        };

        assert_eq!(batch.len(), 1);
        runtime.commit_ack(batch.ack_mode()).await.unwrap();
    }

    #[tokio::test]
    async fn mock_source_state_transitions_are_valid() {
        let mut runtime = make_runtime_with_mock_source(MockSource::stream_only(vec![]), vec![]);

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"offset".to_vec()),
                0,
            )
            .await
            .unwrap();

        assert_eq!(runtime.state(), RuntimeState::Idle);
        runtime.start().await.unwrap();
        assert_eq!(runtime.state(), RuntimeState::Running);
        assert!(runtime.start().await.is_err()); // double-start fails
        runtime.stop().await.unwrap();
        assert_eq!(runtime.state(), RuntimeState::Stopped);
        // Restart from Stopped is allowed.
        runtime.start().await.unwrap();
        assert_eq!(runtime.state(), RuntimeState::Running);
        runtime.stop().await.unwrap();
    }

    #[test]
    fn parse_postgres_lsn_accepts_valid_hex() {
        let parsed = super::parse_postgres_lsn("16/B374D848").unwrap();
        assert_eq!(parsed, 0x16_00000000 + 0xB374D848);
    }

    #[test]
    fn parse_postgres_lsn_rejects_invalid_inputs() {
        assert!(super::parse_postgres_lsn("missing-slash").is_err());
        assert!(super::parse_postgres_lsn("GG/1").is_err());
        assert!(super::parse_postgres_lsn("1/GG").is_err());
    }

    #[cfg(feature = "mysql")]
    #[test]
    fn parse_mysql_stream_offset_supports_gtid_suffix() {
        let parsed = super::parse_mysql_stream_offset("binlog.000001:123#gtid=uuid:1-20").unwrap();
        assert_eq!(parsed.0, "binlog.000001");
        assert_eq!(parsed.1, 123);
        assert_eq!(parsed.2, "uuid:1-20");
    }

    #[cfg(feature = "mysql")]
    #[tokio::test]
    async fn mysql_checkpoint_offset_preserves_gtid_from_event_offset() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(
            RuntimeSourceConfig::Mysql(crate::source::MysqlSourceConfig::default()),
            checkpoint,
            schema_history,
        );
        let mut runtime = CdcRuntime::new(config).unwrap();
        let mut ev = event();
        ev.source.source_name = "mysql".into();
        ev.source.offset = "binlog.000002:432#gtid=uuid:3-9".into();
        runtime.inject_mock_source(Box::new(MockSource::stream_only(vec![vec![ev]])));

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new(
                    "mysql",
                    br#"{"gtid":"","binlog_file":"binlog.000001","binlog_pos":4}"#.to_vec(),
                ),
                0,
            )
            .await
            .unwrap();

        runtime.start().await.unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();

        let saved = runtime
            .config
            .checkpoint
            .load()
            .await
            .unwrap()
            .expect("mysql checkpoint should be present");
        let decoded = crate::checkpoint::MysqlOffset::from_bytes(&saved.encode().unwrap()).unwrap();
        assert_eq!(decoded.gtid, "uuid:3-9");
        assert_eq!(decoded.binlog_file, "binlog.000002");
        assert_eq!(decoded.binlog_pos, 432);
    }

    #[cfg(feature = "mariadb")]
    #[tokio::test]
    async fn mariadb_checkpoint_offset_preserves_gtid_from_event_offset() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(
            RuntimeSourceConfig::MariaDb(crate::source::MariaDbSourceConfig::default()),
            checkpoint,
            schema_history,
        );
        let mut runtime = CdcRuntime::new(config).unwrap();
        let mut ev = event();
        ev.source.source_name = "mariadb".into();
        ev.source.offset = "mariadb-bin.000002:432#gtid=uuid:3-9".into();
        runtime.inject_mock_source(Box::new(MockSource::stream_only(vec![vec![ev]])));

        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new(
                    "mariadb",
                    br#"{"gtid":"","binlog_file":"mariadb-bin.000001","binlog_pos":4}"#.to_vec(),
                ),
                0,
            )
            .await
            .unwrap();

        runtime.start().await.unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();

        let saved = runtime
            .config
            .checkpoint
            .load()
            .await
            .unwrap()
            .expect("mariadb checkpoint should be present");
        assert_eq!(saved.source_type(), "mariadb");
        let decoded = crate::checkpoint::MysqlOffset::from_bytes(&saved.encode().unwrap()).unwrap();
        assert_eq!(decoded.gtid, "uuid:3-9");
        assert_eq!(decoded.binlog_file, "mariadb-bin.000002");
        assert_eq!(decoded.binlog_pos, 432);
    }

    #[tokio::test]
    async fn disabled_runtime_source_constructor_is_empty() {
        let source = RuntimeSourceConfig::disabled();
        assert_eq!(source.source_type(), None);
        assert!(!source.capabilities().snapshot);
    }

    #[cfg(feature = "mariadb")]
    #[tokio::test]
    async fn mariadb_runtime_source_constructor_keeps_mariadb_identity() {
        let source = RuntimeSourceConfig::mariadb(crate::source::MariaDbSourceConfig::default());
        assert_eq!(source.source_type(), Some("mariadb"));
        assert!(source.capabilities().snapshot);
    }

    #[tokio::test]
    async fn stop_on_idle_runtime_is_idempotent() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();

        let drained_first = runtime.stop().await.unwrap();
        let drained_second = runtime.stop().await.unwrap();
        assert!(drained_first.is_empty());
        assert!(drained_second.is_empty());
        assert_eq!(runtime.state(), RuntimeState::Stopped);
    }

    #[tokio::test]
    async fn admin_snapshot_tracks_checkpoint_age() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();

        // Before any checkpoint, age should be None.
        let admin = runtime.admin_snapshot();
        assert!(admin.checkpoint_age_ms.is_none());

        // After commit, checkpoint_age_ms should be set.
        runtime.start().await.unwrap();
        runtime.enqueue_event(event()).unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();

        let admin = runtime.admin_snapshot();
        assert!(admin.checkpoint_age_ms.is_some());
        assert!(admin.checkpoint_age_ms.unwrap() < 100); // Should be recently committed.
    }

    #[tokio::test]
    async fn admin_snapshot_tracks_replication_lag() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();

        // Before any poll, lag should be None.
        let admin = runtime.admin_snapshot();
        assert!(admin.replication_lag_ms.is_none());

        // After poll, lag should be set (estimated from last poll time).
        runtime.start().await.unwrap();
        runtime.enqueue_event(event()).unwrap();
        let _batch = runtime.poll_event_batch().await.unwrap();

        let admin = runtime.admin_snapshot();
        assert!(admin.replication_lag_ms.is_some());
        assert!(admin.replication_lag_ms.unwrap() < 100); // Should be recent.
    }

    #[tokio::test]
    async fn admin_snapshot_lag_normalizes_seconds_source_timestamps() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();

        runtime.start().await.unwrap();
        let mut ev = event();
        ev.source.timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_secs())
            .unwrap_or_default();
        runtime.enqueue_event(ev).unwrap();
        let _batch = runtime.poll_event_batch().await.unwrap();

        let admin = runtime.admin_snapshot();
        assert!(admin.replication_lag_ms.is_some());
        assert!(admin.replication_lag_ms.unwrap() < 1_500);
    }

    #[tokio::test]
    async fn admin_metrics_prometheus_includes_checkpoint_age_and_lag() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();

        runtime.start().await.unwrap();
        runtime.enqueue_event(event()).unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();

        let prometheus = runtime.admin_metrics_prometheus();
        assert!(prometheus.contains("rustcdc_runtime_checkpoint_age_ms"));
        assert!(prometheus.contains("rustcdc_runtime_replication_lag_ms"));
    }

    /// A masking rule that never fires must reach the metrics endpoint, not just a log.
    ///
    /// A rule with zero hits means a column is shipping in clear text, which must page an
    /// operator rather than wait for them to call an accessor at shutdown.
    #[tokio::test]
    async fn unmatched_transform_rules_reach_the_admin_surface() {
        use crate::transform::{MaskHashConfig, MaskHashTransform, MaskRule};

        let mut rules: ahash::AHashMap<String, MaskRule> = ahash::AHashMap::new();
        rules.insert("payload".into(), MaskRule::Redact("***".into()));
        rules.insert("paylaod".into(), MaskRule::Redact("***".into())); // typo

        let config = RuntimeConfig::new(
            RuntimeSourceConfig::Disabled,
            InMemoryCheckpoint::default(),
            InMemorySchemaHistory::default(),
        );
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.add_transform(Box::new(
            MaskHashTransform::new(MaskHashConfig {
                mask_rules: rules,
                default_rule: MaskRule::Passthrough,
            })
            .unwrap(),
        ));
        runtime.start().await.unwrap();

        // Before traffic every rule is unmatched, which says nothing — but it must not be
        // reported as if it did, or the metric fires on every cold start.
        let mut event = event();
        event.after = Some(serde_json::json!({"payload": "secret"}));
        runtime.enqueue_event(event).unwrap();
        let _ = runtime.poll_event_batch().await.unwrap();

        let admin = runtime.admin_snapshot();
        let reported: Vec<&str> = admin
            .unmatched_transform_rules
            .iter()
            .map(|rule| rule.rule.as_str())
            .collect();
        assert_eq!(
            reported,
            vec!["paylaod"],
            "only the rule that never matched must be reported"
        );

        let prometheus = runtime.admin_metrics_prometheus();
        assert!(
            prometheus.contains(
                "rustcdc_transform_rules_unmatched{source_type=\"unknown\",\
                 transform=\"mask_hash\",kind=\"mask\",rule=\"paylaod\"} 1"
            ),
            "the unmatched rule must be a labelled series an alert can match on:\n{prometheus}"
        );
    }

    /// A rule identifier containing a quote must not break the whole scrape.
    #[tokio::test]
    async fn prometheus_label_values_are_escaped() {
        use crate::transform::{
            FilterField, FilterOperator, FilterProjectionConfig, FilterProjectionTransform,
            FilterRule,
        };

        // `FilterRule::describe` renders the value with `{:?}`, so the label value
        // contains double quotes. Unescaped, they terminate the label early and the
        // exposition body becomes unparseable — taking every metric on the endpoint down,
        // not just this one.
        let config = RuntimeConfig::new(
            RuntimeSourceConfig::Disabled,
            InMemoryCheckpoint::default(),
            InMemorySchemaHistory::default(),
        );
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.add_transform(Box::new(
            FilterProjectionTransform::new(FilterProjectionConfig {
                filters: vec![FilterRule::new(
                    FilterField::Table,
                    FilterOperator::Eq,
                    "never\\matches",
                )],
                ..FilterProjectionConfig::default()
            })
            .unwrap(),
        ));
        runtime.start().await.unwrap();
        runtime.enqueue_event(event()).unwrap();
        let _ = runtime.poll_event_batch().await.unwrap();

        let prometheus = runtime.admin_metrics_prometheus();
        let line = prometheus
            .lines()
            .find(|line| line.starts_with("rustcdc_transform_rules_unmatched{"))
            .expect("the unmatched filter rule must be reported");
        assert!(
            line.ends_with("} 1"),
            "the series must be well-formed: {line}"
        );
        assert_eq!(
            line,
            concat!(
                r#"rustcdc_transform_rules_unmatched{source_type="unknown","#,
                r#"transform="filter_projection",kind="filter","#,
                // `describe` renders the value with `{:?}`, so the rule text is
                // `table eq "never\\matches"`. Prometheus escaping then doubles each
                // backslash and backslash-escapes each quote.
                r#"rule="table eq \"never\\\\matches\""} 1"#
            ),
            "quotes and backslashes inside a rule must be escaped so the exposition body \
             stays parseable"
        );
    }

    #[tokio::test]
    async fn admin_snapshot_json_serializes_all_fields() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();

        runtime.start().await.unwrap();
        runtime.enqueue_event(event()).unwrap();
        let batch = runtime.poll_event_batch().await.unwrap();
        runtime.commit_ack(batch.ack_mode()).await.unwrap();

        let json = runtime.admin_snapshot_json().unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();

        assert!(parsed.get("checkpoint_age_ms").is_some());
        assert!(parsed.get("replication_lag_ms").is_some());
        assert_eq!(parsed["state"], "running");
        assert!(parsed["checkpoint_age_ms"].is_number());
    }

    #[tokio::test]
    async fn capture_ddl_statement_records_schema_history_and_enqueues_event() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();

        runtime.start().await.unwrap();

        let event = runtime
            .capture_ddl_statement(
                DdlDialect::Postgres,
                "CREATE TABLE public.users (id INT PRIMARY KEY, name TEXT NOT NULL)",
                "postgres",
                "0/16B6A70".to_string(),
                1,
            )
            .await
            .unwrap()
            .expect("ddl should be captured");

        assert_eq!(event.op, Operation::SchemaChange);
        assert_eq!(event.table, "users__ddl_events");

        let schema = runtime
            .config
            .schema_history
            .latest_schema("public.users")
            .await
            .unwrap()
            .expect("schema should be persisted");
        assert_eq!(schema.table, "users");

        let batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch.events()[0].op, Operation::SchemaChange);
    }

    #[tokio::test]
    async fn capture_alter_ddl_applies_schema_diff_without_erasing_schema_history() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();

        runtime.start().await.unwrap();

        runtime
            .capture_ddl_statement(
                DdlDialect::Postgres,
                "CREATE TABLE public.users (id INT PRIMARY KEY, name TEXT NOT NULL)",
                "postgres",
                "0/16B6A70".to_string(),
                1,
            )
            .await
            .unwrap();

        let event = runtime
            .capture_ddl_statement(
                DdlDialect::Postgres,
                "ALTER TABLE public.users ADD COLUMN email TEXT, RENAME COLUMN name TO full_name",
                "postgres",
                "0/16B6A71".to_string(),
                2,
            )
            .await
            .unwrap()
            .expect("alter ddl should be captured");

        let after = event
            .after
            .as_ref()
            .and_then(|value| value.as_object())
            .unwrap();
        assert!(after.get("result_schema").is_none());
        assert_eq!(after.get("schema_version"), Some(&serde_json::json!(2)));

        let schema = runtime
            .config
            .schema_history
            .latest_schema("public.users")
            .await
            .unwrap()
            .expect("alter should preserve schema history");
        assert_eq!(schema.version, 2);
        assert!(schema.columns.iter().any(|column| column.name == "email"));
        assert!(
            schema
                .columns
                .iter()
                .any(|column| column.name == "full_name")
        );
        assert!(!schema.columns.iter().any(|column| column.name == "name"));
    }

    #[tokio::test]
    async fn capture_ddl_statement_applies_runtime_schema_history_retention_policy() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let retention = SchemaHistoryRetention::keep_last(2).unwrap();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
            .with_schema_history_retention(retention);
        let mut runtime = CdcRuntime::new(config).unwrap();

        runtime.start().await.unwrap();

        runtime
            .capture_ddl_statement(
                DdlDialect::Postgres,
                "CREATE TABLE public.users (id INT PRIMARY KEY, name TEXT NOT NULL)",
                "postgres",
                "0/16B6A70".to_string(),
                1,
            )
            .await
            .unwrap();
        runtime
            .capture_ddl_statement(
                DdlDialect::Postgres,
                "ALTER TABLE public.users ADD COLUMN email TEXT",
                "postgres",
                "0/16B6A71".to_string(),
                2,
            )
            .await
            .unwrap();
        runtime
            .capture_ddl_statement(
                DdlDialect::Postgres,
                "ALTER TABLE public.users ADD COLUMN phone TEXT",
                "postgres",
                "0/16B6A72".to_string(),
                3,
            )
            .await
            .unwrap();

        let v1 = runtime
            .config
            .schema_history
            .get_schema_at_version("public.users", 1)
            .await
            .unwrap();
        let latest = runtime
            .config
            .schema_history
            .latest_schema("public.users")
            .await
            .unwrap()
            .unwrap();

        assert!(v1.is_none(), "retention should prune oldest schema version");
        assert_eq!(latest.version, 3);
        assert!(latest.columns.iter().any(|column| column.name == "phone"));
    }

    #[tokio::test]
    async fn capture_alter_ddl_rejects_unsupported_schema_diff_clauses() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let config = RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        let mut runtime = CdcRuntime::new(config).unwrap();

        runtime.start().await.unwrap();

        runtime
            .capture_ddl_statement(
                DdlDialect::Postgres,
                "CREATE TABLE public.users (id INT PRIMARY KEY, name TEXT NOT NULL)",
                "postgres",
                "0/16B6A70".to_string(),
                1,
            )
            .await
            .unwrap();

        let error = runtime
            .capture_ddl_statement(
                DdlDialect::Postgres,
                "ALTER TABLE public.users ADD COLUMN email TEXT, REPLICA IDENTITY FULL",
                "postgres",
                "0/16B6A71".to_string(),
                2,
            )
            .await
            .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("unsupported clause 'REPLICA IDENTITY FULL'")
        );

        let schema = runtime
            .config
            .schema_history
            .latest_schema("public.users")
            .await
            .unwrap()
            .expect("schema should remain at create-table version");
        assert_eq!(schema.version, 1);

        let batch = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch.events()[0].op, Operation::SchemaChange);
    }

    // ─── A lost replication slot ─────────────────────────────────────────────

    /// One step of a scripted stream: a batch, or an error.
    enum Step {
        Events(Vec<Event>),
        Fail(Error),
    }

    /// A stream that plays its steps, then returns empty batches, reporting a fixed slot
    /// `wal_status`.
    struct SlotScriptStream {
        steps: std::collections::VecDeque<Step>,
        wal_status: Option<SlotWalStatus>,
    }

    #[async_trait]
    impl crate::source::StreamHandle for SlotScriptStream {
        async fn next_events(&mut self, _timeout_ms: u64) -> crate::core::Result<Vec<Event>> {
            match self.steps.pop_front() {
                Some(Step::Events(events)) => Ok(events),
                Some(Step::Fail(error)) => Err(error),
                None => Ok(Vec::new()),
            }
        }

        async fn save_position(
            &self,
            _checkpoint: &mut dyn crate::checkpoint::Checkpoint,
        ) -> crate::core::Result<()> {
            Ok(())
        }

        async fn confirm_lsn(&mut self, _lsn: u64) -> crate::core::Result<()> {
            Ok(())
        }

        fn replication_slot_wal_status(&self) -> Option<SlotWalStatus> {
            self.wal_status
        }

        fn replication_slot_safe_wal_size_bytes(&self) -> Option<i64> {
            self.wal_status.map(|_| -4096)
        }

        fn replication_slot_decoding(&self) -> Option<SlotDecodingStats> {
            self.wal_status.map(|_| {
                SlotDecodingStats::new(Some(1), Some(6_880_000), Some(2), Some(4096), Some(104))
            })
        }
    }

    /// A source whose `connect` and `start_stream` results are scripted per call. Once a
    /// script runs out, `connect` succeeds and `start_stream` yields an empty stream.
    #[derive(Default)]
    struct SlotScriptSource {
        connects: std::sync::Mutex<std::collections::VecDeque<Error>>,
        starts: std::sync::Mutex<
            std::collections::VecDeque<std::result::Result<SlotScriptStream, Error>>,
        >,
        connect_calls: Arc<std::sync::atomic::AtomicU32>,
        start_calls: Arc<std::sync::atomic::AtomicU32>,
    }

    impl SlotScriptSource {
        /// The next reconnect's `connect` fails with `error`.
        fn reconnect_fails(self, error: Error) -> Self {
            self.connects.lock().unwrap().push_back(error);
            self
        }

        fn then_stream(self, steps: Vec<Step>, wal_status: Option<SlotWalStatus>) -> Self {
            self.starts.lock().unwrap().push_back(Ok(SlotScriptStream {
                steps: steps.into_iter().collect(),
                wal_status,
            }));
            self
        }

        fn then_start_fails(self, error: Error) -> Self {
            self.starts.lock().unwrap().push_back(Err(error));
            self
        }
    }

    #[async_trait]
    impl crate::source::Source for SlotScriptSource {
        async fn connect(&self) -> crate::core::Result<()> {
            let call = self
                .connect_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            // The first connect is `start()`'s; the script covers reconnects.
            if call == 0 {
                return Ok(());
            }
            match self.connects.lock().unwrap().pop_front() {
                Some(error) => Err(error),
                None => Ok(()),
            }
        }

        async fn start_snapshot(
            &mut self,
            _tables: &[&str],
        ) -> crate::core::Result<Box<dyn crate::source::SnapshotHandle>> {
            unreachable!("no snapshot here")
        }

        async fn start_stream(
            &mut self,
            _resume_from: Option<&dyn crate::core::Offset>,
        ) -> crate::core::Result<Box<dyn crate::source::StreamHandle>> {
            self.start_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            match self.starts.lock().unwrap().pop_front() {
                Some(Ok(stream)) => Ok(Box::new(stream)),
                Some(Err(error)) => Err(error),
                None => Ok(Box::new(SlotScriptStream {
                    steps: Default::default(),
                    wal_status: None,
                })),
            }
        }

        async fn perform_handoff(
            &mut self,
            _snapshot: &mut dyn crate::source::SnapshotHandle,
            _stream: &mut dyn crate::source::StreamHandle,
        ) -> crate::core::Result<crate::source::HandoffResult> {
            unreachable!("no handoff here")
        }

        fn source_type(&self) -> &str {
            "mock"
        }
    }

    fn slot_lost() -> Error {
        Error::source_error(
            crate::core::SourceErrorKind::SlotInvalidated,
            "postgres invalidated replication slot 'cdc' (invalidation_reason = wal_removed)",
        )
    }

    fn transient() -> Error {
        Error::SourceError("simulated TCP reset by peer".into())
    }

    /// A runtime with fast reconnects and up to `max_retries` attempts.
    fn slot_runtime(source: SlotScriptSource, max_retries: u32) -> CdcRuntime {
        let mut config = RuntimeConfig::new(
            RuntimeSourceConfig::Disabled,
            InMemoryCheckpoint::default(),
            InMemorySchemaHistory::default(),
        )
        .with_idempotency_disabled();
        config.options.max_poll_wait_ms = 10;
        config.options.connection_retry = Some(ConnectionRetryPolicy {
            max_retries: Some(max_retries),
            initial_delay_ms: 1,
            max_delay_ms: 2,
        });
        let mut runtime = CdcRuntime::new(config).unwrap();
        runtime.inject_mock_source(Box::new(source));
        runtime
    }

    /// Poll until a poll fails, or `limit` polls have passed.
    async fn poll_until_error(runtime: &mut CdcRuntime, limit: usize) -> Option<Error> {
        for _ in 0..limit {
            if let Err(error) = runtime.poll_event_batch().await {
                return Some(error);
            }
        }
        None
    }

    #[tokio::test]
    async fn source_position_lost_outranks_a_stale_poll_loop() {
        let source = SlotScriptSource::default().then_stream(
            vec![Step::Fail(slot_lost())],
            Some(SlotWalStatus::Unreserved),
        );
        let mut runtime = slot_runtime(source, 3);
        runtime.start().await.unwrap();

        let error = poll_until_error(&mut runtime, 3)
            .await
            .expect("the poll fails");
        assert_eq!(
            error.source_kind(),
            Some(crate::core::SourceErrorKind::SlotInvalidated)
        );

        // A parked process stops polling, so the poll gap grows without bound; the verdict
        // must still name the slot, which is what routes the page to the database team.
        let much_later = runtime.last_poll_at_ms.unwrap() + 3_600_000;
        let verdict = runtime.derive_health(much_later);
        assert_eq!(
            verdict.stall_cause(),
            Some(StallCause::SourcePositionLost),
            "{verdict:?}"
        );
        assert!(!runtime.admin_snapshot().readiness);
    }

    #[tokio::test]
    async fn a_start_that_finds_the_slot_invalidated_reports_source_position_lost() {
        let source = SlotScriptSource::default().then_start_fails(slot_lost());
        let mut runtime = slot_runtime(source, 3);

        let error = runtime.start().await.expect_err("the start fails");
        assert_eq!(
            error.source_kind(),
            Some(crate::core::SourceErrorKind::SlotInvalidated)
        );
        let snapshot = runtime.admin_snapshot();
        assert_eq!(
            snapshot.health.stall_cause(),
            Some(StallCause::SourcePositionLost),
            "a runtime that could not start because the slot is lost must say so, not \
             report not_running: {:?}",
            snapshot.health
        );
        assert_eq!(
            snapshot.replication_slot_wal_status,
            Some(SlotWalStatus::Lost)
        );
    }

    #[tokio::test]
    async fn a_non_recoverable_restart_error_is_returned_with_its_kind() {
        // The stream drops; the restart finds the slot invalidated. Retrying cannot help,
        // and ten attempts of exponential backoff would hide the page behind a reconnect
        // loop. It must come back at once, its kind intact.
        let source = SlotScriptSource::default()
            .then_stream(vec![Step::Fail(transient())], None)
            .then_start_fails(slot_lost());
        let starts = Arc::clone(&source.start_calls);
        let mut runtime = slot_runtime(source, 10);
        runtime.start().await.unwrap();

        let error = poll_until_error(&mut runtime, 3)
            .await
            .expect("the restart error surfaces");
        assert_eq!(
            error.source_kind(),
            Some(crate::core::SourceErrorKind::SlotInvalidated),
            "{error}"
        );
        assert_eq!(
            starts.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "one start and one restart; the restart must not be retried"
        );

        // The same through a reconnect whose `connect` refuses the slot.
        let source = SlotScriptSource::default()
            .then_stream(vec![Step::Fail(transient())], None)
            .reconnect_fails(slot_lost());
        let connects = Arc::clone(&source.connect_calls);
        let mut runtime = slot_runtime(source, 10);
        runtime.start().await.unwrap();
        let error = poll_until_error(&mut runtime, 3).await.expect("surfaces");
        assert_eq!(
            error.source_kind(),
            Some(crate::core::SourceErrorKind::SlotInvalidated),
            "{error}"
        );
        assert_eq!(connects.load(std::sync::atomic::Ordering::SeqCst), 2);

        // Control: a transient restart failure is still retried, and the stream comes back.
        let source = SlotScriptSource::default()
            .then_stream(vec![Step::Fail(transient())], None)
            .then_start_fails(transient())
            .then_stream(vec![Step::Events(vec![event()])], None);
        let mut runtime = slot_runtime(source, 10);
        runtime.start().await.unwrap();
        let batch = runtime
            .poll_event_batch()
            .await
            .expect("retried to success");
        assert_eq!(batch.len(), 1);
    }

    #[tokio::test]
    async fn a_deferred_secret_failure_on_reconnect_is_retried() {
        // A secret resolved at connect time — an IAM token minted per connection — can fail
        // once and succeed on the next attempt. It surfaces as a `ConfigError`, and treating
        // that as final would turn a token-service blip into an outage.
        let source = SlotScriptSource::default()
            .then_stream(vec![Step::Fail(transient())], None)
            .reconnect_fails(Error::ConfigError(
                "failed to resolve the postgres password from its provider".into(),
            ))
            .then_stream(vec![Step::Events(vec![event()])], None);
        let mut runtime = slot_runtime(source, 10);
        runtime.start().await.unwrap();

        let batch = runtime
            .poll_event_batch()
            .await
            .expect("a failed secret resolution must be retried");
        assert_eq!(batch.len(), 1);
    }

    #[tokio::test]
    async fn the_last_slot_state_survives_a_dropped_stream() {
        // The stream that sampled `unreserved` is dropped exactly when the warning matters:
        // while the pipeline reconnects. The runtime keeps the last sample, and reports
        // `lost` once the source refuses the slot.
        let source = SlotScriptSource::default()
            .then_stream(
                vec![Step::Events(Vec::new()), Step::Fail(transient())],
                Some(SlotWalStatus::Unreserved),
            )
            .then_start_fails(transient())
            .then_start_fails(transient())
            .then_start_fails(slot_lost());
        let mut runtime = slot_runtime(source, 10);
        runtime.start().await.unwrap();

        let first = runtime.poll_event_batch().await.expect("first poll reads");
        assert!(first.is_empty());
        assert_eq!(
            runtime.admin_snapshot().replication_slot_wal_status,
            Some(SlotWalStatus::Unreserved)
        );
        assert_eq!(
            runtime
                .admin_snapshot()
                .replication_slot_safe_wal_size_bytes,
            Some(-4096)
        );

        let error = poll_until_error(&mut runtime, 3).await.expect("surfaces");
        assert_eq!(
            error.source_kind(),
            Some(crate::core::SourceErrorKind::SlotInvalidated)
        );
        let snapshot = runtime.admin_snapshot();
        assert!(!snapshot.stream_active, "the stream was dropped");
        assert_eq!(
            snapshot.replication_slot_wal_status,
            Some(SlotWalStatus::Lost)
        );
    }

    #[tokio::test]
    async fn the_slot_state_is_rendered_one_hot_with_its_safe_size() {
        let source = SlotScriptSource::default().then_stream(
            vec![Step::Events(Vec::new())],
            Some(SlotWalStatus::Unreserved),
        );
        let mut runtime = slot_runtime(source, 3);
        runtime.start().await.unwrap();
        let polled = runtime.poll_event_batch().await.unwrap();
        assert!(polled.is_empty());

        let out = runtime.admin_metrics_prometheus();
        for status in SlotWalStatus::ALL {
            let value = u8::from(*status == SlotWalStatus::Unreserved);
            let line = format!(
                "rustcdc_replication_slot_wal_status{{source_type=\"unknown\",status=\"{status}\"}} {value}"
            );
            assert!(out.contains(&line), "missing `{line}`:\n{out}");
        }
        assert!(
            out.contains(
                "rustcdc_replication_slot_safe_wal_size_bytes{source_type=\"unknown\"} -4096"
            ),
            "{out}"
        );
    }

    #[tokio::test]
    async fn the_decoding_counters_reach_the_admin_snapshot_and_metrics() {
        let source = SlotScriptSource::default().then_stream(
            vec![Step::Events(Vec::new())],
            Some(SlotWalStatus::Reserved),
        );
        let mut runtime = slot_runtime(source, 3);
        runtime.start().await.unwrap();
        assert!(runtime.poll_event_batch().await.unwrap().is_empty());

        assert_eq!(
            runtime.admin_snapshot().replication_slot_decoding,
            Some(SlotDecodingStats::new(
                Some(1),
                Some(6_880_000),
                Some(2),
                Some(4096),
                Some(104)
            ))
        );
        let out = runtime.admin_metrics_prometheus();
        for line in [
            "rustcdc_replication_slot_spill_transactions_total{source_type=\"unknown\"} 1",
            "rustcdc_replication_slot_spill_bytes_total{source_type=\"unknown\"} 6880000",
            "rustcdc_replication_slot_stream_transactions_total{source_type=\"unknown\"} 2",
            "rustcdc_replication_slot_stream_bytes_total{source_type=\"unknown\"} 4096",
            "rustcdc_replication_slot_memory_exceeded_total{source_type=\"unknown\"} 104",
        ] {
            assert!(out.contains(line), "missing `{line}`:\n{out}");
        }

        // A source without a slot: no counters, and not a zero that reads as "never spilled".
        let source = SlotScriptSource::default().then_stream(vec![Step::Events(Vec::new())], None);
        let mut runtime = slot_runtime(source, 3);
        runtime.start().await.unwrap();
        assert!(runtime.poll_event_batch().await.unwrap().is_empty());
        assert_eq!(runtime.admin_snapshot().replication_slot_decoding, None);
        assert!(
            !runtime
                .admin_metrics_prometheus()
                .contains("rustcdc_replication_slot_spill"),
        );
    }

    #[tokio::test]
    async fn a_dropped_stream_keeps_the_last_sample_while_reconnecting() {
        // Between the drop and the verdict, the last sampled state is what is reported.
        let source = SlotScriptSource::default()
            .then_stream(
                vec![Step::Fail(transient())],
                Some(SlotWalStatus::Unreserved),
            )
            .then_start_fails(transient())
            .then_start_fails(transient());
        let mut runtime = slot_runtime(source, 1);
        runtime.start().await.unwrap();

        let _ = poll_until_error(&mut runtime, 3).await;
        let snapshot = runtime.admin_snapshot();
        assert!(!snapshot.stream_active);
        assert_eq!(
            snapshot.replication_slot_wal_status,
            Some(SlotWalStatus::Unreserved)
        );
    }

    // ─── Reconnect recovery test ─────────────────────────────────────────────

    /// Verifies that a recoverable `SourceError` from a live stream triggers
    /// the reconnect-and-resume path: the runtime must close the old stream,
    /// call `start_stream` again, and continue delivering events — without
    /// surfacing the transient error to the caller.
    #[tokio::test]
    async fn recoverable_stream_error_triggers_reconnect_and_resumes_delivery() {
        reconnect_resumes_from_the_acknowledged_position(false).await;
    }

    /// The same, when the first reconnect attempt fails and the next poll reconnects: the
    /// position acknowledged before the error is still written before the stream resumes.
    #[tokio::test]
    async fn a_reconnect_after_a_failed_connect_resumes_from_the_acknowledged_position() {
        reconnect_resumes_from_the_acknowledged_position(true).await;
    }

    async fn reconnect_resumes_from_the_acknowledged_position(fail_first_reconnect: bool) {
        use std::collections::VecDeque;
        use std::sync::atomic::{AtomicU32, Ordering as AOrdering};

        // ── Mini StreamHandle ─────────────────────────────────────────────
        // Returns queued event batches, then optionally emits one recoverable
        // error, then returns empty batches indefinitely.
        struct FailOnceStream {
            events: VecDeque<Vec<Event>>,
            error_pending: bool,
        }

        #[async_trait]
        impl crate::source::StreamHandle for FailOnceStream {
            async fn next_events(&mut self, _timeout_ms: u64) -> crate::core::Result<Vec<Event>> {
                if let Some(batch) = self.events.pop_front() {
                    return Ok(batch);
                }
                if self.error_pending {
                    self.error_pending = false;
                    return Err(crate::core::Error::SourceError(
                        "simulated TCP reset by peer".into(),
                    ));
                }
                Ok(vec![])
            }

            async fn save_position(
                &self,
                _checkpoint: &mut dyn crate::checkpoint::Checkpoint,
            ) -> crate::core::Result<()> {
                Ok(())
            }

            async fn confirm_lsn(&mut self, _lsn: u64) -> crate::core::Result<()> {
                Ok(())
            }
        }

        // ── Mini Source ───────────────────────────────────────────────────
        // Counts `start_stream` invocations so the test can verify reconnect
        // happened. First stream: 1 event then a recoverable error.
        // Second stream (after reconnect): 2 events.
        struct ReconnectableSource {
            call_count: Arc<AtomicU32>,
            connect_failures: Arc<AtomicU32>,
        }

        #[async_trait]
        impl crate::source::Source for ReconnectableSource {
            async fn start_snapshot(
                &mut self,
                _tables: &[&str],
            ) -> crate::core::Result<Box<dyn crate::source::SnapshotHandle>> {
                unreachable!("reconnect test does not use snapshot")
            }

            async fn start_stream(
                &mut self,
                _resume_from: Option<&dyn crate::core::Offset>,
            ) -> crate::core::Result<Box<dyn crate::source::StreamHandle>> {
                let call = self.call_count.fetch_add(1, AOrdering::SeqCst);
                let (events, error_pending) = if call == 0 {
                    // First stream: yield one event, then fail with recoverable error.
                    (vec![vec![event()]], true)
                } else {
                    // Reconnected stream: yield two events normally.
                    (vec![vec![event(), event()]], false)
                };
                Ok(Box::new(FailOnceStream {
                    events: events.into_iter().collect(),
                    error_pending,
                }))
            }

            async fn perform_handoff(
                &mut self,
                _snapshot: &mut dyn crate::source::SnapshotHandle,
                _stream: &mut dyn crate::source::StreamHandle,
            ) -> crate::core::Result<crate::source::HandoffResult> {
                unreachable!("no handoff in reconnect test")
            }

            fn source_type(&self) -> &str {
                "mock"
            }

            async fn connect(&self) -> crate::core::Result<()> {
                let left = self.connect_failures.load(AOrdering::SeqCst);
                if left == 0 {
                    return Ok(());
                }
                self.connect_failures.store(left - 1, AOrdering::SeqCst);
                Err(crate::core::Error::SourceError(
                    "simulated connection refused".into(),
                ))
            }
        }

        // ── Setup ─────────────────────────────────────────────────────────
        let call_count = Arc::new(AtomicU32::new(0));
        let connect_failures = Arc::new(AtomicU32::new(0));
        let source = ReconnectableSource {
            call_count: Arc::clone(&call_count),
            connect_failures: Arc::clone(&connect_failures),
        };

        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = crate::schema_history::InMemorySchemaHistory::default();

        let mut config =
            RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history)
                .with_idempotency_disabled();
        // Use aggressive retry timing so the test completes quickly.
        config.options.connection_retry = Some(ConnectionRetryPolicy {
            max_retries: Some(3),
            initial_delay_ms: 1,
            max_delay_ms: 10,
        });
        // Under an interval, so the acknowledged event is still only in memory when the
        // stream fails: the reconnect must resume after it, not from the last write.
        config.options.checkpoint_interval = std::time::Duration::from_secs(3600);

        let mut runtime: CdcRuntime = CdcRuntime::new(config).unwrap();
        runtime.inject_mock_source(Box::new(source));

        // Pre-populate a checkpoint offset so the runtime enters stream mode
        // directly rather than starting a full snapshot phase.
        runtime
            .config
            .checkpoint
            .save(
                &crate::checkpoint::GenericOffset::new("mock", b"stream-offset-0".to_vec()),
                0,
            )
            .await
            .unwrap();

        runtime.start().await.unwrap();
        if fail_first_reconnect {
            connect_failures.store(1, AOrdering::SeqCst);
        }

        // ── First poll: delivers 1 event from the first stream ────────────
        let batch1 = runtime.poll_event_batch().await.unwrap();
        assert_eq!(batch1.len(), 1, "first batch should have 1 event");
        runtime.commit_ack(batch1.ack_mode()).await.unwrap();

        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            0
        );

        // ── Second poll: first stream raises a recoverable error,  ────────
        //    the runtime reconnects, and the second stream delivers 2 events.
        let batch2 = runtime.poll_event_batch().await.unwrap();
        assert_eq!(
            runtime
                .config
                .checkpoint
                .get_committed_count()
                .await
                .unwrap(),
            1,
            "the reconnect wrote the acknowledged position before resuming from it"
        );
        assert_eq!(
            batch2.len(),
            2,
            "reconnected stream should deliver the remaining 2 events"
        );

        // ── Invariant: start_stream must have been called exactly twice ───
        assert_eq!(
            call_count.load(AOrdering::SeqCst),
            2,
            "source.start_stream must be invoked once on initial connect \
             and once more after the recoverable error triggers reconnect"
        );

        runtime.force_stop().await.unwrap();
    }

    // ─── ConnectionRetryPolicy validation ────────────────────────────────

    #[test]
    fn connection_retry_policy_default_is_valid() {
        assert!(ConnectionRetryPolicy::default().validate().is_ok());
    }

    #[test]
    fn connection_retry_policy_rejects_zero_initial_delay() {
        let policy = ConnectionRetryPolicy {
            initial_delay_ms: 0,
            max_delay_ms: 10_000,
            max_retries: Some(5),
        };
        let err = policy.validate().unwrap_err();
        assert!(
            matches!(err, crate::core::Error::ConfigError(_)),
            "expected ConfigError, got {err:?}"
        );
        assert!(
            err.to_string().contains("initial_delay_ms"),
            "error message should mention initial_delay_ms"
        );
    }

    #[test]
    fn connection_retry_policy_rejects_max_delay_below_initial() {
        let policy = ConnectionRetryPolicy {
            initial_delay_ms: 500,
            max_delay_ms: 100, // less than initial
            max_retries: Some(3),
        };
        let err = policy.validate().unwrap_err();
        assert!(
            matches!(err, crate::core::Error::ConfigError(_)),
            "expected ConfigError, got {err:?}"
        );
        assert!(
            err.to_string().contains("max_delay_ms"),
            "error message should mention max_delay_ms"
        );
    }

    #[test]
    fn connection_retry_policy_allows_equal_initial_and_max_delay() {
        // initial == max is valid (no exponential growth, fixed delay)
        let policy = ConnectionRetryPolicy {
            initial_delay_ms: 300,
            max_delay_ms: 300,
            max_retries: None,
        };
        assert!(policy.validate().is_ok());
    }

    #[test]
    fn runtime_new_rejects_invalid_connection_retry_policy() {
        let checkpoint = InMemoryCheckpoint::default();
        let schema_history = InMemorySchemaHistory::default();
        let mut config =
            RuntimeConfig::new(RuntimeSourceConfig::Disabled, checkpoint, schema_history);
        config.options.connection_retry = Some(ConnectionRetryPolicy {
            initial_delay_ms: 0,
            max_delay_ms: 10_000,
            max_retries: Some(3),
        });
        let err = CdcRuntime::new(config)
            .err()
            .expect("CdcRuntime::new should reject an invalid retry policy");
        assert!(
            matches!(err, crate::core::Error::ConfigError(_)),
            "expected ConfigError, got {err:?}"
        );
    }

    // ── EventBatch accessor tests ─────────────────────────────────────────────

    fn make_batch_events() -> Arc<Vec<Event>> {
        use crate::core::{EVENT_ENVELOPE_VERSION, Event, Operation, SourceMetadata};
        use serde_json::json;
        Arc::new(vec![
            Event {
                table: "orders".into(),
                schema: Some("public".into()),
                op: Operation::Insert,
                after: Some(json!({"id": 1})),
                ts: 1,
                source: SourceMetadata {
                    source_name: "pg".into(),
                    offset: "1".into(),
                    timestamp: 1,
                },
                envelope_version: EVENT_ENVELOPE_VERSION,
                shape: None,
                ..Event::default()
            },
            Event {
                table: "orders".into(),
                schema: Some("public".into()),
                op: Operation::Update,
                before: BeforeImage::full(json!({"id": 2})),
                after: Some(json!({"id": 2, "name": "bob"})),
                ts: 2,
                source: SourceMetadata {
                    source_name: "pg".into(),
                    offset: "2".into(),
                    timestamp: 2,
                },
                envelope_version: EVENT_ENVELOPE_VERSION,
                shape: None,
                ..Event::default()
            },
            Event {
                table: "users".into(),
                schema: Some("auth".into()),
                op: Operation::Insert,
                after: Some(json!({"id": 10})),
                ts: 3,
                source: SourceMetadata {
                    source_name: "pg".into(),
                    offset: "3".into(),
                    timestamp: 3,
                },
                envelope_version: EVENT_ENVELOPE_VERSION,
                shape: None,
                ..Event::default()
            },
        ])
    }

    #[test]
    fn event_batch_tables_returns_sorted_deduplicated_names() {
        let batch = EventBatch {
            events: make_batch_events(),
            offset: 0,
            ack_token: None,
        };
        let tables = batch.tables();
        assert_eq!(tables, vec!["orders", "users"]);
    }

    #[test]
    fn event_batch_qualified_tables_includes_schema() {
        let batch = EventBatch {
            events: make_batch_events(),
            offset: 0,
            ack_token: None,
        };
        let tables = batch.qualified_tables();
        assert_eq!(tables, vec!["auth.users", "public.orders"]);
    }

    #[test]
    fn event_batch_event_count_for_table() {
        let batch = EventBatch {
            events: make_batch_events(),
            offset: 0,
            ack_token: None,
        };
        assert_eq!(batch.event_count_for_table("orders"), 2);
        assert_eq!(batch.event_count_for_table("users"), 1);
        assert_eq!(batch.event_count_for_table("nonexistent"), 0);
    }

    #[test]
    fn event_batch_iter_and_into_iter_yield_same_events() {
        let events = make_batch_events();
        let batch = EventBatch {
            events: events.clone(),
            offset: 0,
            ack_token: None,
        };
        let via_iter: Vec<&Event> = batch.iter().collect();
        let via_into_iter: Vec<Event> = EventBatch {
            events,
            offset: 0,
            ack_token: None,
        }
        .into_iter()
        .collect();
        assert_eq!(via_iter.len(), via_into_iter.len());
        for (borrowed, owned) in via_iter.iter().zip(via_into_iter.iter()) {
            assert_eq!(*borrowed, owned);
        }
    }
}
