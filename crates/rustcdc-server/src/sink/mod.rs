mod http;
mod iceberg;
mod kafka;
mod resume;
mod snowflake;
mod zerobus;

use std::time::Duration;

use futures::future::BoxFuture;
use rustcdc::sink::BoxedSink;

use crate::pipeline::transform::{ChildChain, RuleChain};
pub use http::HttpSink;
pub use iceberg::IcebergSink;
pub(crate) use iceberg::table_name as iceberg_table_name;

/// Parse the JSON Schema configured under `key`, for the configuration's validation.
pub(crate) fn iceberg_json_schema(key: &str, text: &str) -> Result<(), String> {
    iceberg::json_schema::EventSchema::parse(key, text).map(drop)
}

/// How many reasons a row can be dead-lettered for.
pub(crate) const DEAD_LETTER_REASONS: usize = iceberg::Reason::ALL.len();

/// The dead-letter reasons as their stable label values, in counter order.
pub(crate) fn dead_letter_reasons() -> impl Iterator<Item = &'static str> {
    iceberg::Reason::ALL.iter().map(|reason| reason.as_str())
}
pub(crate) use kafka::enforce_durable_confirmation;
pub use kafka::{KafkaSink, KafkaTransactionHandle};
pub(crate) use kafka::{TopicWrite, kafka_builder, validate_kafka_producer};
pub use rustcdc::sink::{FanOutChild, FanOutSinkAdapter as FanOutSink, FileJsonlSink, StdoutSink};
pub use snowflake::SnowflakeSink;
pub use zerobus::ZerobusSink;

use crate::codec::{BuiltCodec, build as build_codec};
use crate::{
    config::schema::{SinkConfig, StdoutSinkConfig},
    error::AppError,
};
use bytes::Bytes;
use rustcdc::{codec::AsyncCodec as _, core::Event, sink::SinkAdapter};

pub const HTTP_BATCH_SIZE_BUCKETS: [u64; 11] = [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024];
pub const HTTP_RETRY_DELAY_MS_BUCKETS: [u64; 11] =
    [1, 5, 10, 25, 50, 100, 250, 500, 1_000, 2_000, 5_000];
pub const HTTP_BATCH_RETRY_DURATION_MS_BUCKETS: [u64; 9] =
    [100, 250, 500, 1_000, 2_000, 5_000, 10_000, 30_000, 60_000];

// ─────────────────────────────────────────────────────────────────────────────
// SinkDeliveryMetrics / SinkDeliveryGuarantee
// ─────────────────────────────────────────────────────────────────────────────
//
// SinkDeliveryMetrics is a cdc-server-local struct carrying HTTP- and
// Iceberg-specific extended counters for the Prometheus scrape path.
// rustcdc::SinkDeliveryMetrics covers the generic events_sent/errored/retried
// aggregate and is used in the SinkAdapter trait.

#[derive(Debug, Clone, Copy, Default)]
pub struct SinkDeliveryMetrics {
    pub retries_total: u64,
    pub http_requests_total: u64,
    pub http_batch_size_samples_total: u64,
    pub http_batch_size_bucket_counts: [u64; HTTP_BATCH_SIZE_BUCKETS.len()],
    pub http_batch_oldest_event_age_ms_last: u64,
    pub http_pending_events: u64,
    pub http_pending_bytes: u64,
    pub http_pending_bytes_high_watermark: u64,
    pub http_retry_delay_samples_total: u64,
    pub http_retry_delay_bucket_counts: [u64; HTTP_RETRY_DELAY_MS_BUCKETS.len()],
    pub http_batch_retry_duration_samples_total: u64,
    pub http_batch_retry_duration_bucket_counts: [u64; HTTP_BATCH_RETRY_DURATION_MS_BUCKETS.len()],
    pub http_batch_retry_duration_ms_total: u64,
    pub http_batch_retry_duration_ms_last: u64,
    pub retryable_status_429_total: u64,
    pub retryable_status_5xx_total: u64,
    pub retryable_error_timeout_total: u64,
    pub retryable_error_other_total: u64,
    pub terminal_status_4xx_total: u64,
    pub terminal_status_other_total: u64,
    pub terminal_error_timeout_total: u64,
    pub terminal_error_other_total: u64,
    /// Data files written to object storage that no snapshot ever referenced, because
    /// the commit failed terminally.
    ///
    /// The Iceberg sink has always counted these; nothing exported them, so the
    /// `RUSTCDCIcebergOrphanedDataFiles` alert referenced a metric that did not exist
    /// and could never fire. Orphaned files cost storage silently and forever.
    pub iceberg_orphaned_data_files_total: u64,
    /// Committed Iceberg dead-letter rows, by reason (`dead_letter_reasons` order).
    pub iceberg_dead_letter_rows_total: [u64; DEAD_LETTER_REASONS],
    /// SASL/OAUTHBEARER token fetches performed by the Kafka producer.
    ///
    /// Counted only when an `[.oidc]` provider is configured — a static token is
    /// never fetched.
    pub kafka_oauth_token_fetches_total: u64,
    /// OAUTHBEARER token fetches that returned an error.
    ///
    /// This is the signal a misconfigured `token_endpoint` produces. Without it an
    /// OAuth round-trip failing on every connection is indistinguishable from the
    /// broker being unreachable — both surface as connection failures and neither
    /// names the identity provider.
    pub kafka_oauth_token_fetch_failures_total: u64,
    /// Expiry of the currently cached OAUTHBEARER token, in milliseconds since the
    /// Unix epoch. `0` means none has been fetched yet, or the provider returned no
    /// `expires_in`.
    pub kafka_oauth_token_expiry_epoch_ms: u64,
    /// Tombstones published after a delete.
    ///
    /// The signal that `tombstones_on_delete` is actually doing something. Read it as a
    /// rate, not a level: zero is the normal state of a pipeline whose tables are not
    /// being deleted from, so it is not alertable on its own — that is what
    /// [`kafka_unkeyed_deletes_total`](Self::kafka_unkeyed_deletes_total) is for.
    pub kafka_tombstones_total: u64,
    /// Deletes that could not be tombstoned because the event carried no row key.
    ///
    /// Unambiguous where the counter above is not: every increment is a key that a
    /// compacted topic will never reclaim, and the cause is always the same — the table
    /// has no primary key. Such a table cannot be consumed from a compacted topic at all,
    /// because every one of its events shares the qualified-table-name key.
    ///
    /// Truncate and schema-change events are *not* counted here. They legitimately carry
    /// no row key and nothing is wrong with them; folding them in would make the counter
    /// fire on healthy pipelines and there would be nothing to do about it.
    pub kafka_unkeyed_deletes_total: u64,
    /// Rows appended to a Snowpipe Streaming channel.
    pub snowflake_rows_appended_total: u64,
    /// Rows dropped on resume because the destination's committed position (Snowflake's
    /// offset token, an Iceberg snapshot marker) already covered them.
    ///
    /// Non-zero after a crash between a committed flush and the checkpoint write, which is
    /// the window this sink's exactly-once handling exists for. Persistently non-zero means
    /// the checkpoint is not advancing.
    pub rows_skipped_on_resume_total: u64,
    /// Channel opens, including reopens after a stale continuation token.
    ///
    /// A steadily climbing count means another writer is using the same channel name — the
    /// two fence each other in a loop and neither makes progress.
    pub snowflake_channel_reopens_total: u64,
    /// Total time `flush` spent waiting for Snowflake to commit.
    ///
    /// This is the sink's dominant latency and it is *deliberate*: returning before the
    /// commit would let the checkpoint advance past rows a channel reopen discards.
    pub snowflake_commit_wait_ms_total: u64,
    /// Records queued to a Zerobus ingest stream.
    pub zerobus_records_ingested_total: u64,
    /// Total time `flush` spent waiting for Databricks to acknowledge durability.
    ///
    /// The sink's dominant latency, and deliberate: returning earlier would let the
    /// checkpoint advance past records a process exit would lose.
    pub zerobus_ack_wait_ms_total: u64,
    /// Zerobus stream opens, including reconnections by the SDK's recovery path.
    ///
    /// A steadily climbing count means the stream keeps dropping; each reopen re-sends
    /// unacknowledged records, so it is also a duplicate source.
    pub zerobus_stream_opens_total: u64,
}

impl SinkDeliveryMetrics {
    /// Combine two sinks' counters into one pipeline-level figure.
    ///
    /// Cumulative counters add; high-water marks and `*_max` take the larger; `*_last`
    /// gauges take the other side's value when it has one, because a zero there means
    /// "this sink has never observed the quantity", not "the quantity is zero".
    ///
    /// Used both for fan-out children and for a router with several routes, so a
    /// `[[pipeline.routes]]` deployment reports one number per family rather than
    /// whichever sink happened to be sampled.
    pub fn merge(&mut self, other: &Self) {
        fn add(target: &mut u64, value: u64) {
            *target = target.saturating_add(value);
        }
        fn add_all<const N: usize>(target: &mut [u64; N], value: &[u64; N]) {
            for (slot, sample) in target.iter_mut().zip(value.iter()) {
                *slot = slot.saturating_add(*sample);
            }
        }
        fn latest(target: &mut u64, value: u64) {
            if value != 0 {
                *target = value;
            }
        }

        add(&mut self.retries_total, other.retries_total);
        add(&mut self.http_requests_total, other.http_requests_total);
        add(
            &mut self.http_batch_size_samples_total,
            other.http_batch_size_samples_total,
        );
        add_all(
            &mut self.http_batch_size_bucket_counts,
            &other.http_batch_size_bucket_counts,
        );
        latest(
            &mut self.http_batch_oldest_event_age_ms_last,
            other.http_batch_oldest_event_age_ms_last,
        );
        add(&mut self.http_pending_events, other.http_pending_events);
        add(&mut self.http_pending_bytes, other.http_pending_bytes);
        self.http_pending_bytes_high_watermark = self
            .http_pending_bytes_high_watermark
            .max(other.http_pending_bytes_high_watermark);
        add(
            &mut self.http_retry_delay_samples_total,
            other.http_retry_delay_samples_total,
        );
        add_all(
            &mut self.http_retry_delay_bucket_counts,
            &other.http_retry_delay_bucket_counts,
        );
        add(
            &mut self.http_batch_retry_duration_samples_total,
            other.http_batch_retry_duration_samples_total,
        );
        add_all(
            &mut self.http_batch_retry_duration_bucket_counts,
            &other.http_batch_retry_duration_bucket_counts,
        );
        add(
            &mut self.http_batch_retry_duration_ms_total,
            other.http_batch_retry_duration_ms_total,
        );
        latest(
            &mut self.http_batch_retry_duration_ms_last,
            other.http_batch_retry_duration_ms_last,
        );
        add(
            &mut self.retryable_status_429_total,
            other.retryable_status_429_total,
        );
        add(
            &mut self.retryable_status_5xx_total,
            other.retryable_status_5xx_total,
        );
        add(
            &mut self.retryable_error_timeout_total,
            other.retryable_error_timeout_total,
        );
        add(
            &mut self.retryable_error_other_total,
            other.retryable_error_other_total,
        );
        add(
            &mut self.terminal_status_4xx_total,
            other.terminal_status_4xx_total,
        );
        add(
            &mut self.terminal_status_other_total,
            other.terminal_status_other_total,
        );
        add(
            &mut self.terminal_error_timeout_total,
            other.terminal_error_timeout_total,
        );
        add(
            &mut self.terminal_error_other_total,
            other.terminal_error_other_total,
        );
        add(
            &mut self.iceberg_orphaned_data_files_total,
            other.iceberg_orphaned_data_files_total,
        );
        for (total, value) in self
            .iceberg_dead_letter_rows_total
            .iter_mut()
            .zip(other.iceberg_dead_letter_rows_total)
        {
            add(total, value);
        }
        add(
            &mut self.kafka_oauth_token_fetches_total,
            other.kafka_oauth_token_fetches_total,
        );
        add(
            &mut self.kafka_oauth_token_fetch_failures_total,
            other.kafka_oauth_token_fetch_failures_total,
        );
        latest(
            &mut self.kafka_oauth_token_expiry_epoch_ms,
            other.kafka_oauth_token_expiry_epoch_ms,
        );
        add(
            &mut self.kafka_tombstones_total,
            other.kafka_tombstones_total,
        );
        add(
            &mut self.kafka_unkeyed_deletes_total,
            other.kafka_unkeyed_deletes_total,
        );
        add(
            &mut self.snowflake_rows_appended_total,
            other.snowflake_rows_appended_total,
        );
        add(
            &mut self.rows_skipped_on_resume_total,
            other.rows_skipped_on_resume_total,
        );
        add(
            &mut self.snowflake_channel_reopens_total,
            other.snowflake_channel_reopens_total,
        );
        add(
            &mut self.snowflake_commit_wait_ms_total,
            other.snowflake_commit_wait_ms_total,
        );
        add(
            &mut self.zerobus_records_ingested_total,
            other.zerobus_records_ingested_total,
        );
        add(
            &mut self.zerobus_ack_wait_ms_total,
            other.zerobus_ack_wait_ms_total,
        );
        add(
            &mut self.zerobus_stream_opens_total,
            other.zerobus_stream_opens_total,
        );
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// SinkMetricsHandle / SinkMetricsRegistry
// ─────────────────────────────────────────────────────────────────────────────
//
// `BoxedSink` exposes only the four generic fields of `SinkAdapter::delivery_metrics()`, so
// nothing else a sink reports can be read back once the binding is inside the router. The
// handle is taken on the way in, and the binding publishes into it at each flush. A batch ends
// with a flush, so the run loop's samples before and after it land on published values.

/// A published snapshot of one sink binding's extended counters.
#[derive(Debug, Clone, Default)]
pub struct SinkMetricsHandle(std::sync::Arc<std::sync::Mutex<SinkDeliveryMetrics>>);

impl SinkMetricsHandle {
    fn publish(&self, metrics: SinkDeliveryMetrics) {
        // A poisoned lock means some other thread panicked mid-publish. Metrics are not
        // worth propagating a panic for; the previous snapshot stays visible.
        if let Ok(mut slot) = self.0.lock() {
            *slot = metrics;
        }
    }

    /// The most recently published snapshot.
    pub fn snapshot(&self) -> SinkDeliveryMetrics {
        self.0.lock().map(|slot| *slot).unwrap_or_default()
    }
}

/// Every binding in one pipeline, so the scrape path can total them.
#[derive(Debug, Clone, Default)]
pub struct SinkMetricsRegistry {
    handles: Vec<SinkMetricsHandle>,
}

impl SinkMetricsRegistry {
    pub fn register(&mut self, handle: SinkMetricsHandle) {
        self.handles.push(handle);
    }

    /// The pipeline-wide total across every registered binding.
    pub fn snapshot(&self) -> SinkDeliveryMetrics {
        let mut total = SinkDeliveryMetrics::default();
        for handle in &self.handles {
            total.merge(&handle.snapshot());
        }
        total
    }
}

// Re-export rustcdc's SinkDeliveryGuarantee so callers don't need two imports.
pub use rustcdc::sink::SinkDeliveryGuarantee;

pub enum BuiltSink {
    Stdout(Box<StdoutSink>),
    FileJsonl(Box<FileJsonlSink>),
    Http(Box<HttpSink>),
    Kafka(Box<KafkaSink>),
    Iceberg(Box<IcebergSink>),
    Snowflake(Box<SnowflakeSink>),
    Zerobus(Box<ZerobusSink>),
    /// Fan-out, plus a handle onto each child's published counters.
    ///
    /// `FanOutSinkAdapter` erases its children to `BoxedSink`, so the parent cannot ask
    /// them for extended metrics. The handles are collected while the children are still
    /// concrete; the parent's `delivery_metrics()` merges them.
    Fan(Box<FanOutSink>, Vec<SinkMetricsHandle>),
}

/// What a sink needs from the rest of the configuration in order to be built.
///
/// Started as a bare `max_event_bytes` parameter and grew a second field the moment a
/// Kafka topic could be a template: preflighting one needs the tables the *pipeline*
/// names, which no `SinkConfig` carries. Threading a second positional argument through
/// `build`, `build_binding` and every fan-out child is how the two get passed in the
/// wrong order; a named struct cannot be.
/// The fan-out child chains a build produced, shared by every context cloned from one.
pub type ChildChains = std::sync::Arc<
    std::sync::Mutex<
        Vec<(
            String,
            std::sync::Arc<crate::pipeline::transform::RuleChain>,
        )>,
    >,
>;

#[derive(Debug, Clone)]
pub struct SinkBuildContext {
    /// `runtime.max_event_bytes`, enforced against the payload the transport will send.
    pub max_event_bytes: usize,

    /// What this sink will be sent, for preflighting a templated Kafka topic: one probe
    /// per concrete table the configuration names and per operation, already through the
    /// transforms ahead of this sink. Glob patterns are excluded — they are not topics
    /// anyone can describe.
    ///
    /// Empty is legitimate and common: a stream-only pipeline names no tables up front.
    pub preflight: crate::pipeline::transform::PreflightProbes,

    /// Where the sink sits in the configuration (`sink`, `sinks.warehouse`), for labels.
    pub path: String,

    /// Every fan-out child chain built so far, labelled with its configuration path, so
    /// their never-matched rules are reported with the pipeline's.
    pub child_chains: ChildChains,

    /// The durable checkpoint, for a sink whose destination records its own position
    /// relative to it (Snowflake, Iceberg). A context built outside a pipeline gets a fresh
    /// one at 0.
    pub durable_checkpoint: crate::state::DurableCheckpoint,

    /// What only this pipeline reads from its source (`postgres://db:5432/app/cdc_slot`):
    /// with `path`, the default name an Iceberg sink writes its snapshots under.
    pub source_identity: String,

    /// What the pipeline does between source and sink, as a hash: its transforms, routes and
    /// sinks, and the release running them. A sink that skips what its destination holds does so
    /// only for a position recorded under the same one, since a change that goes there now may
    /// have gone elsewhere, or been dropped, before.
    pub pipeline: u64,
}

impl SinkBuildContext {
    /// A context with no known tables — for a sink built outside a pipeline.
    pub fn new(max_event_bytes: usize) -> Self {
        Self {
            max_event_bytes,
            preflight: Default::default(),
            path: "sink".to_string(),
            child_chains: ChildChains::default(),
            durable_checkpoint: crate::state::DurableCheckpoint::default(),
            source_identity: "rustcdc".to_string(),
            pipeline: 0,
        }
    }

    pub fn with_source_identity(mut self, identity: impl Into<String>) -> Self {
        self.source_identity = identity.into();
        self
    }

    pub fn with_pipeline(mut self, pipeline: u64) -> Self {
        self.pipeline = pipeline;
        self
    }

    /// The name a sink records its position under when the configuration gives none: unique
    /// per pipeline through the source, and per sink through the path.
    pub fn default_writer_id(&self) -> String {
        format!("{}#{}", self.source_identity, self.path)
    }

    pub fn with_durable_checkpoint(mut self, durable: crate::state::DurableCheckpoint) -> Self {
        self.durable_checkpoint = durable;
        self
    }

    pub fn with_preflight(mut self, probes: crate::pipeline::transform::PreflightProbes) -> Self {
        self.preflight = probes;
        self
    }

    pub fn with_path(mut self, path: impl Into<String>) -> Self {
        self.path = path.into();
        self
    }

    pub fn with_child_chains(mut self, chains: ChildChains) -> Self {
        self.child_chains = chains;
        self
    }

    /// Everything in `config` that names a concrete table, deduplicated.
    ///
    /// Three sources, and they are deliberately unioned rather than ranked:
    ///
    /// * `snapshot_tables` — the blocking bootstrap list, always concrete;
    /// * `incremental_snapshot.tables` — the DBLog backfill list, always concrete;
    /// * the source's `table_include_list` — **glob patterns**, so only the entries with
    ///   no metacharacter are usable. `public.*` is a pattern, not a table, and
    ///   rendering it into `cdc.public.*` would fail preflight against a topic that was
    ///   never supposed to exist.
    ///
    /// Any of the three can be empty, and all three being empty is the normal shape of a
    /// stream-only pipeline. Preflight says so rather than silently checking nothing.
    pub fn known_tables_from_config(
        config: &crate::config::schema::AppConfig,
    ) -> Vec<crate::topic::QualifiedTable> {
        let incremental = config
            .incremental_snapshot
            .as_ref()
            .map(|inc| inc.tables.as_slice())
            .unwrap_or_default();

        let mut tables: Vec<crate::topic::QualifiedTable> = config
            .snapshot_tables
            .iter()
            .chain(incremental)
            .chain(config.source.driver.table_include_list())
            .filter_map(|entry| crate::topic::QualifiedTable::parse_concrete(entry))
            .collect();

        tables.sort();
        tables.dedup();
        tables
    }
}

/// Build the concrete sink from the application configuration.
///
/// The context carries `max_event_bytes` for transports that produce the transmitted
/// bytes themselves — Snowflake is the first: its NDJSON row *is* the JSON, so it
/// enforces the limit on the bytes it is about to send rather than on a second rendering
/// made purely to measure and thrown away — and the pipeline's table set for the Kafka
/// sink's topic preflight.
fn build<'a>(
    config: &'a SinkConfig,
    ctx: &'a SinkBuildContext,
) -> BoxFuture<'a, Result<BuiltSink, AppError>> {
    Box::pin(async move {
        match config {
            SinkConfig::Stdout(StdoutSinkConfig {}) => {
                Ok(BuiltSink::Stdout(Box::new(StdoutSink::new())))
            }
            SinkConfig::FileJsonl(cfg) => {
                let sink = FileJsonlSink::open_with(
                    &cfg.path,
                    rustcdc::sink::FileJsonlSinkConfig {
                        rotate_size_bytes: cfg.rotate_size_bytes,
                        fsync_every: cfg.fsync_every,
                    },
                )
                .map_err(|e| {
                    AppError::Other(format!(
                        "failed to open JSONL sink at {}: {e}",
                        cfg.path.display()
                    ))
                })?;
                Ok(BuiltSink::FileJsonl(Box::new(sink)))
            }
            SinkConfig::Http(cfg) => {
                let sink = HttpSink::new(cfg)
                    .map_err(|e| AppError::Other(format!("failed to build HTTP sink: {e}")))?;
                Ok(BuiltSink::Http(Box::new(sink)))
            }
            SinkConfig::Snowflake(cfg) => {
                let sink = SnowflakeSink::new(
                    cfg,
                    ctx.max_event_bytes,
                    ctx.durable_checkpoint.clone(),
                    ctx.pipeline,
                )
                .await?;
                Ok(BuiltSink::Snowflake(Box::new(sink)))
            }
            SinkConfig::Zerobus(cfg) => {
                let sink = ZerobusSink::new(cfg, ctx.max_event_bytes).await?;
                Ok(BuiltSink::Zerobus(Box::new(sink)))
            }
            SinkConfig::Kafka(cfg) => {
                let sink = KafkaSink::new(cfg)
                    .await
                    .map_err(|e| AppError::Other(format!("failed to build Kafka sink: {e}")))?
                    .with_preflight_tables(kafka_preflight_tables(config, &ctx.preflight));
                Ok(BuiltSink::Kafka(Box::new(sink)))
            }
            SinkConfig::Iceberg(cfg) => {
                let writer = iceberg::Writer {
                    id: cfg
                        .writer_id
                        .clone()
                        .unwrap_or_else(|| ctx.default_writer_id()),
                    durable: ctx.durable_checkpoint.clone(),
                    pipeline: ctx.pipeline,
                };
                let sink = IcebergSink::open(cfg, writer)
                    .await
                    .map_err(|e| AppError::Other(format!("failed to build Iceberg sink: {e}")))?;
                Ok(BuiltSink::Iceberg(Box::new(sink)))
            }
            SinkConfig::Fan(cfg) => {
                if cfg.sinks.is_empty() {
                    return Err(AppError::Other(
                        "fan-out sink requires at least one child sink in `sinks`".to_string(),
                    ));
                }
                let mut children: Vec<FanOutChild> = Vec::with_capacity(cfg.sinks.len());
                let mut child_metrics: Vec<SinkMetricsHandle> = Vec::with_capacity(cfg.sinks.len());
                for (i, child_cfg) in cfg.sinks.iter().enumerate() {
                    let path = format!("{}.sinks[{i}]", ctx.path);
                    let chain = std::sync::Arc::new(
                        RuleChain::compile(child_cfg.transforms.clone())
                            .map_err(|e| AppError::Other(format!("{path}.transforms: {e}")))?,
                    );
                    let child_ctx = ctx
                        .clone()
                        .with_preflight(ctx.preflight.through(&chain))
                        .with_path(path.clone());
                    let child = build_binding(&child_cfg.sink, &child_ctx)
                        .await
                        .map_err(|e| {
                            AppError::Other(format!(
                                "failed to build fan-out child sink [{i}]: {e}"
                            ))
                        })?;
                    child_metrics.push(child.metrics_handle());
                    let child = FanOutChild::new(BoxedSink::new(child));
                    children.push(if chain.is_empty() {
                        child
                    } else {
                        ctx.child_chains
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .push((path, std::sync::Arc::clone(&chain)));
                        child.with_transform(ChildChain(chain))
                    });
                }
                let fan = FanOutSink::from_children(children)
                    .map_err(|e| AppError::Other(format!("failed to build fan-out sink: {e}")))?;
                Ok(BuiltSink::Fan(Box::new(fan), child_metrics))
            }
        }
    })
}

/// A configured sink binding: codec + transport.
///
/// The codec encodes events into key + value bytes; the transport delivers them.
pub struct SinkBinding {
    pub codec: BuiltCodec,
    pub transport: BuiltSink,
    /// `runtime.max_event_bytes`, enforced against the payload the transport will
    /// actually send.
    ///
    /// Measuring a separate JSON encode would cost 13.9 µs per event before the codec
    /// encodes it again, and for Avro or Protobuf would measure a rendering that is never
    /// transmitted — rejecting events that fit, and impossible to calibrate against a
    /// broker's `max.message.bytes`.
    pub max_event_bytes: usize,
    /// Where this binding publishes its extended counters so the scrape path can read
    /// them after the binding disappears into a `BoxedSink`.
    ///
    /// See the module-level note on [`SinkMetricsHandle`] for why the router cannot ask
    /// for them directly.
    metrics: SinkMetricsHandle,
}

impl SinkBinding {
    /// A share in this binding's Kafka transaction, when the transport has one.
    pub fn transaction_handle(&self) -> Option<KafkaTransactionHandle> {
        self.transport.transaction_handle()
    }

    /// A read handle onto this binding's extended counters.
    ///
    /// Must be taken before the binding is boxed into the router; afterwards the concrete
    /// transport is unreachable.
    pub fn metrics_handle(&self) -> SinkMetricsHandle {
        self.metrics.clone()
    }

    /// Publish the transport's current counters to the handle.
    ///
    /// Called on flush, close and preflight rather than per event: the run loop samples
    /// the registry at batch boundaries, and a batch ends with a flush, so every sample
    /// it takes lands on a freshly published value. Publishing per event would put a
    /// mutex and a ~450-byte copy on the hot path to gain accuracy nothing reads.
    fn publish_metrics(&self) {
        self.metrics.publish(self.transport.delivery_metrics());
    }

    /// Encode and deliver a single event.
    ///
    /// Three cases, decided by the transport's *capability* rather than a list of variant
    /// names:
    ///
    /// * the transport takes pre-encoded bytes (Kafka, HTTP) — the codec runs here, and the
    ///   limit measures exactly what goes on the wire;
    /// * the transport produces the transmitted bytes itself *and* enforces the limit on
    ///   them (Snowflake, whose NDJSON row is the JSON) — nothing is encoded here at all;
    /// * the transport owns its own serialisation and cannot report a size (stdout, JSONL,
    ///   Iceberg, fan-out) — the event's JSON is the honest approximation, and it costs an
    ///   encode that is thrown away.
    pub async fn send_event(&mut self, event: &Event) -> Result<(), AppError> {
        if self.transport.takes_encoded_bytes() {
            let delivery = self.codec.delivery();
            if delivery.skip_schema_changes && event.op == rustcdc::Operation::SchemaChange {
                return Ok(());
            }
            if delivery.split_key_changes
                && let Some((delete, insert)) =
                    rustcdc::codec::split_key_change(event).map_err(AppError::Runtime)?
            {
                // Both are encoded and measured before either is sent, so that a row which
                // cannot be sent does not cost the one under its old key.
                let old = self.encode(&delete, delivery).await?;
                let new = self.encode(&insert, delivery).await?;
                self.transmit(&delete, old).await?;
                return self.transmit(&insert, new).await.map_err(|error| {
                    if !error.is_dead_letterable() {
                        return error;
                    }
                    // Set aside, the event would be lost: its old row is gone already.
                    AppError::Runtime(rustcdc::core::Error::Unrecoverable(format!(
                        "the destination took the delete of a row of '{}' under its old key and \
                         rejected the row under its new key: {error}. Correct what it rejects \
                         and start again; the change is then sent again whole.",
                        event.qualified_table_name()
                    )))
                });
            }
            let encoded = self.encode(event, delivery).await?;
            return self.transmit(event, encoded).await;
        }

        if !self.transport.enforces_own_size_limit() {
            enforce_size_limit(
                serde_json::to_vec(event)
                    .map_err(|e| {
                        AppError::Other(format!("failed to serialize event for size check: {e}"))
                    })?
                    .len(),
                self.max_event_bytes,
            )?;
        }
        self.transport
            .send_event_direct(event)
            .await
            .map_err(AppError::Runtime)
    }

    /// Encode one event with the codec and check its size.
    async fn encode(
        &mut self,
        event: &Event,
        delivery: rustcdc::codec::CodecDelivery,
    ) -> Result<EncodedEvent, AppError> {
        let output = self
            .codec
            .encode_async(event)
            .await
            .map_err(AppError::Runtime)?;
        // Kept separate from the message key below, because they answer different
        // questions. `row_key` is "does this event name a row?" — `None` for a
        // truncate, a schema change, or any table without a primary key. The message
        // key is "which partition?", which every event needs an answer to — unless the
        // format says a keyless event goes out unkeyed.
        let row_key = output.key.map(Bytes::from);
        let key = match &row_key {
            Some(key) => Some(key.clone()),
            None if delivery.unkeyed_when_keyless => None,
            // Keyless events (table without a primary key): partition by the qualified
            // table name so per-table ordering survives. An *empty* key would be hashed
            // like any other key (Java semantics), pinning every keyless event across
            // all tables to one murmur2("") partition.
            None => Some(Bytes::from(event.qualified_table_name().into_bytes())),
        };
        let value = Bytes::from(output.value);
        // Exact: these are the bytes going on the wire, and measuring them costs
        // nothing because they already exist.
        enforce_size_limit(
            key.as_ref().map_or(0, Bytes::len) + value.len(),
            self.max_event_bytes,
        )?;
        Ok(EncodedEvent {
            row_key,
            key,
            value,
        })
    }

    /// Hand an encoded event to the transport.
    async fn transmit(&mut self, event: &Event, encoded: EncodedEvent) -> Result<(), AppError> {
        let EncodedEvent {
            row_key,
            key,
            value,
        } = encoded;
        self.transport
            .send_encoded(event, key, value)
            .await
            .map_err(AppError::Runtime)?;
        // After the delete, never before: the tombstone shares the delete's key and
        // therefore its partition, so submission order is delivery order and a
        // consumer can never see the key removed before it sees why.
        self.transport
            .send_delete_tombstone(event, row_key.as_ref())
            .await
            .map_err(AppError::Runtime)
    }
}

/// What the codec made of one event.
struct EncodedEvent {
    /// The key of the row the event names, if it names one.
    row_key: Option<Bytes>,
    /// The message key.
    key: Option<Bytes>,
    value: Bytes,
}

/// `SinkAdapter` implementation for [`SinkBinding`].
///
/// This allows `SinkBinding` to be wrapped in a `BoxedSink` and used as a
/// child of `FanOutSinkAdapter` or `TableRouter<BoxedSink>`.
impl SinkAdapter for SinkBinding {
    fn name(&self) -> &str {
        self.transport.name()
    }

    async fn send(&mut self, event: &Event) -> rustcdc::core::Result<()> {
        self.send_event(event)
            .await
            .map_err(rustcdc::core::Error::from)
    }

    async fn flush(&mut self) -> rustcdc::core::Result<()> {
        let result = self.transport.flush().await;
        // Published even when the flush failed: a failed flush is precisely when the
        // status-class counters this exports have just moved.
        self.publish_metrics();
        result
    }

    async fn close(&mut self) -> rustcdc::core::Result<()> {
        let result = self.transport.close().await;
        self.publish_metrics();
        result
    }

    fn delivery_guarantee(&self) -> rustcdc::sink::SinkDeliveryGuarantee {
        self.transport.delivery_guarantee()
    }

    fn idempotent_delivery_capable(&self) -> bool {
        self.transport.idempotent_delivery_capable()
    }

    fn queue_depth(&self) -> Option<usize> {
        self.transport.queue_depth()
    }

    fn flush_tick_interval(&self) -> Option<std::time::Duration> {
        self.transport.flush_tick_interval()
    }

    fn transactional_checkpoint_barrier_capable(&self) -> bool {
        self.transport.transactional_checkpoint_barrier_capable()
    }

    async fn begin_batch(&mut self) -> rustcdc::core::Result<()> {
        self.transport.begin_batch().await
    }

    fn end_batch(&mut self) {
        self.transport.end_batch();
    }

    fn reshapes_events(&self) -> bool {
        matches!(&self.transport, BuiltSink::Fan(fan, _) if fan.reshapes_events())
    }

    async fn begin_checkpoint_barrier(&mut self) -> rustcdc::core::Result<()> {
        self.transport.begin_checkpoint_barrier().await
    }

    async fn commit_checkpoint_barrier(&mut self) -> rustcdc::core::Result<()> {
        self.transport.commit_checkpoint_barrier().await
    }

    async fn abort_checkpoint_barrier(&mut self) -> rustcdc::core::Result<()> {
        self.transport.abort_checkpoint_barrier().await
    }

    async fn preflight_check(&mut self) -> rustcdc::core::Result<()> {
        let result = self
            .transport
            .preflight_check()
            .await
            .map_err(rustcdc::core::Error::from);
        // Seeds the handle before the first batch, so the run loop's first
        // `delivery_before` sample is a real reading rather than a default.
        self.publish_metrics();
        result
    }

    fn is_closed(&self) -> bool {
        self.transport.is_closed()
    }

    fn delivery_metrics(&self) -> Option<rustcdc::sink::SinkDeliveryMetrics> {
        let local = self.transport.delivery_metrics();
        Some(rustcdc::sink::SinkDeliveryMetrics {
            events_sent: local.http_requests_total,
            events_errored: local
                .terminal_status_4xx_total
                .saturating_add(local.terminal_status_other_total)
                .saturating_add(local.terminal_error_timeout_total)
                .saturating_add(local.terminal_error_other_total),
            events_retried: local.retries_total,
            last_delivered_offset: None,
        })
    }
}

/// Reject an event whose encoded payload exceeds `runtime.max_event_bytes`.
fn enforce_size_limit(size: usize, max_event_bytes: usize) -> Result<(), AppError> {
    if size > max_event_bytes {
        return Err(AppError::EventTooLarge(format!(
            "encoded event payload size {size} exceeds runtime.max_event_bytes \
             {max_event_bytes}"
        )));
    }
    Ok(())
}

/// The topics a Kafka sink will be asked for: every row table, and the schema-event tables
/// unless its codec has no record for a schema change.
fn kafka_preflight_tables(
    config: &SinkConfig,
    probes: &crate::pipeline::transform::PreflightProbes,
) -> Vec<crate::topic::QualifiedTable> {
    let mut tables = probes.row_tables();
    if !config.codec_skips_schema_changes() {
        tables.extend(probes.schema_event_tables());
    }
    tables.sort();
    tables.dedup();
    tables
}

/// Build a [`SinkBinding`] (codec + transport) from configuration.
pub fn build_binding<'a>(
    config: &'a SinkConfig,
    ctx: &'a SinkBuildContext,
) -> BoxFuture<'a, Result<SinkBinding, AppError>> {
    Box::pin(async move {
        let codec = build_codec_from_sink_config(config)
            .await
            .map_err(|e| AppError::Other(format!("failed to build codec: {e}")))?;
        let transport = build(config, ctx).await?;
        let binding = SinkBinding {
            codec,
            transport,
            max_event_bytes: ctx.max_event_bytes,
            metrics: SinkMetricsHandle::default(),
        };
        binding.publish_metrics();
        Ok(binding)
    })
}

/// Build the sink's codec.
///
/// The `topic` argument is what a registry-backed codec turns into its subject name
/// under the topic-derived strategies. A **templated** topic is not a topic — handing
/// `cdc.${schema}.${table}` to the registry would register every schema under that
/// literal string. Config validation rejects that combination outright
/// (`KafkaSinkConfig::validate_subject_naming`), so the only templated configs that
/// reach here use `record_name`, which ignores the topic entirely. Passing the empty
/// string rather than the template makes that structural: if the check above is ever
/// weakened, the subject becomes obviously wrong rather than subtly wrong.
async fn build_codec_from_sink_config(config: &SinkConfig) -> Result<BuiltCodec, String> {
    match config {
        SinkConfig::Kafka(cfg) => {
            let topic = match cfg.topic_template()?.is_templated() {
                true => "",
                false => cfg.topic.as_str(),
            };
            build_codec(cfg.codec.as_ref(), topic).await
        }
        SinkConfig::Http(cfg) => build_codec(cfg.codec.as_ref(), "").await,
        _ => build_codec(None, "").await,
    }
}

impl BuiltSink {
    /// Validate sink connectivity before the pipeline is marked ready.
    ///
    /// Kafka: verifies the target topic exists via a temporary AdminClient.
    /// HTTP:  sends a HEAD request to the configured endpoint URL.
    /// Iceberg: refuses a table that was rolled back behind the checkpoint.
    /// Others: no-op (always `Ok`).
    pub async fn preflight_check(&mut self) -> Result<(), AppError> {
        match self {
            BuiltSink::Kafka(sink) => sink.preflight_check().await,
            BuiltSink::Http(sink) => Box::pin(sink.preflight_check()).await,
            BuiltSink::Snowflake(sink) => Box::pin(sink.preflight()).await,
            BuiltSink::Iceberg(sink) => sink.preflight().map_err(AppError::Runtime),
            BuiltSink::Zerobus(sink) => Box::pin(sink.preflight()).await,
            BuiltSink::Fan(sink, _) => Box::pin(sink.preflight_check())
                .await
                .map_err(AppError::Runtime),
            _ => Ok(()),
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            BuiltSink::Stdout(_) => "stdout",
            BuiltSink::FileJsonl(_) => "file_jsonl",
            BuiltSink::Http(_) => "http",
            BuiltSink::Kafka(_) => "kafka",
            BuiltSink::Iceberg(_) => "iceberg",
            BuiltSink::Snowflake(_) => "snowflake",
            BuiltSink::Zerobus(_) => "zerobus",
            BuiltSink::Fan(..) => "fan_out",
        }
    }

    /// Does this transport want the codec's output rather than the event?
    pub fn takes_encoded_bytes(&self) -> bool {
        matches!(self, BuiltSink::Kafka(_) | BuiltSink::Http(_))
    }

    /// Does this transport enforce `runtime.max_event_bytes` on the bytes it sends?
    ///
    /// True only where the transport *is* the encoder, so it can measure the real payload.
    /// Everything else is measured here against the event's JSON, which for Avro or
    /// Protobuf is a rendering that never leaves the process.
    pub fn enforces_own_size_limit(&self) -> bool {
        matches!(self, BuiltSink::Snowflake(_) | BuiltSink::Zerobus(_))
    }

    /// Deliver pre-encoded bytes to transport sinks (Kafka, HTTP).
    ///
    /// `event` travels alongside the bytes it encodes to because the *destination* can
    /// depend on it: a Kafka `topic` carrying `${schema}` / `${table}` is resolved per
    /// record. It is not re-encoded here — the codec already ran, and the bytes are what
    /// goes on the wire. HTTP ignores it; its URL is fixed.
    ///
    /// The alternative — resolving the topic in `send_event` and passing a string — puts
    /// the template, the character policy and the resolution cache one layer above the
    /// sink that owns them, and leaves `BuiltSink::Http` taking a topic it has no use for.
    pub async fn send_encoded(
        &mut self,
        event: &Event,
        key: Option<Bytes>,
        value: Bytes,
    ) -> rustcdc::core::Result<()> {
        match self {
            BuiltSink::Kafka(sink) => {
                let topic = sink.topic_for(event)?;
                sink.send_encoded(event, &topic, key, value).await
            }
            BuiltSink::Http(sink) => sink.send_json_vec(value.to_vec()).await,
            _ => Err(rustcdc::core::Error::StateError(
                "this sink type requires event dispatch, not encoded bytes".to_string(),
            )),
        }
    }

    /// Follow a delivered delete with a tombstone, where the transport has the concept.
    ///
    /// Kafka only, and deliberately asked of the transport rather than decided here.
    /// Whether a tombstone is wanted depends on `sink.kafka.tombstones_on_delete`, which
    /// no other sink has — and on what a tombstone *means*, which no other sink has
    /// either. A null value in a JSONL file or an Iceberg table is not a deletion marker,
    /// it is a malformed row.
    ///
    /// `row_key` is the codec's key, **not** the message key `send_encoded` was given:
    /// the fallback that names a table where a row key is missing must not be tombstoned.
    /// See [`KafkaSink::send_delete_tombstone`].
    pub async fn send_delete_tombstone(
        &mut self,
        event: &Event,
        row_key: Option<&Bytes>,
    ) -> rustcdc::core::Result<()> {
        match self {
            BuiltSink::Kafka(sink) => sink.send_delete_tombstone(event, row_key).await,
            _ => Ok(()),
        }
    }

    /// Deliver a decoded event to schema-owning sinks (Stdout, FileJsonl, Iceberg, Fan).
    pub async fn send_event_direct(&mut self, event: &Event) -> rustcdc::core::Result<()> {
        match self {
            BuiltSink::Stdout(sink) => sink.send(event).await,
            BuiltSink::FileJsonl(sink) => sink.send(event).await,
            BuiltSink::Iceberg(sink) => sink.send(event).await,
            // Snowflake takes the structured event: the pipe owns the column mapping, and
            // the row goes on the wire as one NDJSON line.
            BuiltSink::Snowflake(sink) => sink.append_event(event).await,
            BuiltSink::Zerobus(sink) => sink.append_event(event).await,
            BuiltSink::Fan(sink, _) => Box::pin(sink.send(event)).await,
            _ => Err(rustcdc::core::Error::StateError(
                "this sink type requires pre-encoded bytes, not a raw event".to_string(),
            )),
        }
    }

    pub async fn flush(&mut self) -> rustcdc::core::Result<()> {
        match self {
            BuiltSink::Stdout(sink) => sink.flush().await,
            BuiltSink::FileJsonl(sink) => sink.flush().await,
            BuiltSink::Http(sink) => sink.flush().await,
            BuiltSink::Kafka(sink) => sink.flush().await,
            BuiltSink::Iceberg(sink) => sink.flush().await,
            BuiltSink::Snowflake(sink) => sink.flush().await,
            BuiltSink::Zerobus(sink) => sink.flush_pending().await,
            BuiltSink::Fan(sink, _) => Box::pin(sink.flush()).await,
        }
    }

    pub async fn close(&mut self) -> rustcdc::core::Result<()> {
        match self {
            BuiltSink::Stdout(sink) => sink.close().await,
            BuiltSink::FileJsonl(sink) => sink.close().await,
            BuiltSink::Http(sink) => sink.close().await,
            BuiltSink::Kafka(sink) => sink.close().await,
            BuiltSink::Iceberg(sink) => sink.close().await,
            BuiltSink::Snowflake(sink) => sink.close().await,
            BuiltSink::Zerobus(sink) => sink.close().await,
            BuiltSink::Fan(sink, _) => Box::pin(sink.close()).await,
        }
    }

    pub fn queue_depth(&self) -> Option<usize> {
        match self {
            BuiltSink::FileJsonl(sink) => Some(sink.queue_depth()),
            BuiltSink::Http(sink) => Some(sink.pending_events()),
            BuiltSink::Snowflake(sink) => Some(sink.pending_rows()),
            BuiltSink::Zerobus(sink) => Some(sink.pending_records()),
            BuiltSink::Fan(sink, _) => sink.queue_depth(),
            _ => None,
        }
    }

    pub fn flush_tick_interval(&self) -> Option<Duration> {
        match self {
            BuiltSink::Http(sink) => Some(sink.flush_tick_interval()),
            BuiltSink::Snowflake(sink) => Some(sink.flush_tick_interval()),
            BuiltSink::Zerobus(sink) => Some(sink.flush_tick_interval()),
            BuiltSink::Fan(sink, _) => sink.flush_tick_interval(),
            _ => None,
        }
    }

    pub fn delivery_metrics(&self) -> SinkDeliveryMetrics {
        match self {
            BuiltSink::Http(sink) => {
                let accounting = sink.delivery_metrics();
                SinkDeliveryMetrics {
                    retries_total: accounting.retried,
                    http_requests_total: accounting.http_requests_total,
                    http_batch_size_samples_total: accounting.http_batch_size_samples_total,
                    http_batch_size_bucket_counts: accounting.http_batch_size_bucket_counts,
                    http_batch_oldest_event_age_ms_last: accounting
                        .http_batch_oldest_event_age_ms_last,
                    http_pending_events: sink.pending_events() as u64,
                    http_pending_bytes: sink.pending_bytes(),
                    http_pending_bytes_high_watermark: accounting.http_pending_bytes_high_watermark,
                    http_retry_delay_samples_total: accounting.http_retry_delay_samples_total,
                    http_retry_delay_bucket_counts: accounting.http_retry_delay_bucket_counts,
                    http_batch_retry_duration_samples_total: accounting
                        .http_batch_retry_duration_samples_total,
                    http_batch_retry_duration_bucket_counts: accounting
                        .http_batch_retry_duration_bucket_counts,
                    http_batch_retry_duration_ms_total: accounting
                        .http_batch_retry_duration_ms_total,
                    http_batch_retry_duration_ms_last: accounting.http_batch_retry_duration_ms_last,
                    retryable_status_429_total: accounting.retryable_status_429,
                    retryable_status_5xx_total: accounting.retryable_status_5xx,
                    retryable_error_timeout_total: accounting.retryable_error_timeout,
                    retryable_error_other_total: accounting.retryable_error_other,
                    terminal_status_4xx_total: accounting.terminal_status_4xx,
                    terminal_status_other_total: accounting.terminal_status_other,
                    terminal_error_timeout_total: accounting.terminal_error_timeout,
                    terminal_error_other_total: accounting.terminal_error_other,
                    iceberg_orphaned_data_files_total: 0,
                    iceberg_dead_letter_rows_total: [0; DEAD_LETTER_REASONS],
                    kafka_oauth_token_fetches_total: 0,
                    kafka_oauth_token_fetch_failures_total: 0,
                    kafka_oauth_token_expiry_epoch_ms: 0,
                    kafka_tombstones_total: 0,
                    kafka_unkeyed_deletes_total: 0,
                    snowflake_rows_appended_total: 0,
                    rows_skipped_on_resume_total: 0,
                    snowflake_channel_reopens_total: 0,
                    snowflake_commit_wait_ms_total: 0,
                    zerobus_records_ingested_total: 0,
                    zerobus_ack_wait_ms_total: 0,
                    zerobus_stream_opens_total: 0,
                }
            }
            BuiltSink::Iceberg(sink) => SinkDeliveryMetrics {
                iceberg_orphaned_data_files_total: sink.orphaned_data_files_total(),
                iceberg_dead_letter_rows_total: sink.dead_letter_rows(),
                rows_skipped_on_resume_total: sink.rows_skipped(),
                ..SinkDeliveryMetrics::default()
            },
            BuiltSink::Snowflake(sink) => {
                let accounting = sink.accounting();
                SinkDeliveryMetrics {
                    snowflake_rows_appended_total: accounting.rows_appended,
                    rows_skipped_on_resume_total: sink.rows_skipped(),
                    snowflake_channel_reopens_total: accounting.channel_reopens,
                    snowflake_commit_wait_ms_total: accounting.commit_wait_ms_total,
                    retries_total: accounting.retries,
                    ..SinkDeliveryMetrics::default()
                }
            }
            BuiltSink::Zerobus(sink) => {
                let accounting = sink.accounting();
                SinkDeliveryMetrics {
                    zerobus_records_ingested_total: accounting.records_ingested,
                    zerobus_ack_wait_ms_total: accounting.ack_wait_ms_total,
                    zerobus_stream_opens_total: accounting.stream_opens,
                    ..SinkDeliveryMetrics::default()
                }
            }
            BuiltSink::Kafka(sink) => {
                let connection = sink.connection_metrics();
                SinkDeliveryMetrics {
                    kafka_oauth_token_fetches_total: connection.oauth_token_fetches,
                    kafka_oauth_token_fetch_failures_total: connection.oauth_token_fetch_failures,
                    kafka_oauth_token_expiry_epoch_ms: connection.oauth_token_expiry_epoch_ms,
                    kafka_tombstones_total: sink.tombstones_total(),
                    kafka_unkeyed_deletes_total: sink.unkeyed_deletes_total(),
                    ..SinkDeliveryMetrics::default()
                }
            }
            // Each child publishes on its own flush — `FanOutSinkAdapter` forwards
            // `flush()` to every child, and each child is a `SinkBinding` — so merging
            // the handles here reports the fan-out's real totals rather than zeros.
            BuiltSink::Fan(_, child_metrics) => {
                let mut total = SinkDeliveryMetrics::default();
                for handle in child_metrics {
                    total.merge(&handle.snapshot());
                }
                total
            }
            _ => SinkDeliveryMetrics::default(),
        }
    }

    pub fn delivery_guarantee(&self) -> SinkDeliveryGuarantee {
        match self {
            BuiltSink::Stdout(_) => SinkDeliveryGuarantee::AtLeastOnce,
            BuiltSink::FileJsonl(_) => SinkDeliveryGuarantee::AtLeastOnce,
            BuiltSink::Http(_) => SinkDeliveryGuarantee::AtLeastOnce,
            BuiltSink::Kafka(sink) => sink.delivery_guarantee(),
            // Each snapshot carries the writer's position, and a restart skips what the table
            // has — see `sink/iceberg.rs`.
            BuiltSink::Iceberg(_) => SinkDeliveryGuarantee::EffectivelyOnce,
            // The channel's committed offset token, plus a `flush` that waits for it, plus
            // resume filtering — see `sink/snowflake.rs`.
            BuiltSink::Snowflake(_) => SinkDeliveryGuarantee::EffectivelyOnce,
            // Not `EffectivelyOnce`: Zerobus streams are ephemeral, so there is no durable
            // offset to resume from. The ack rules out loss, not duplicates.
            BuiltSink::Zerobus(_) => SinkDeliveryGuarantee::AtLeastOnce,
            BuiltSink::Fan(sink, _) => sink.delivery_guarantee(),
        }
    }

    pub fn idempotent_delivery_capable(&self) -> bool {
        match self {
            BuiltSink::Kafka(_) | BuiltSink::Snowflake(_) | BuiltSink::Iceberg(_) => true,
            BuiltSink::Fan(sink, _) => sink.idempotent_delivery_capable(),
            _ => false,
        }
    }

    pub fn transactional_checkpoint_barrier_capable(&self) -> bool {
        match self {
            BuiltSink::Kafka(sink) => sink.transactional_checkpoint_barrier_capable(),
            BuiltSink::Fan(sink, _) => sink.transactional_checkpoint_barrier_capable(),
            _ => false,
        }
    }

    /// A share in this sink's Kafka transaction, when it has one.
    ///
    /// Fan-out is deliberately excluded: its children are erased to `BoxedSink`, so there
    /// is no way to reach a child's producer, and a transaction spanning several sinks is
    /// not something this design offers. `effectively_once` over fan-out is rejected at
    /// load rather than silently degraded.
    pub fn transaction_handle(&self) -> Option<KafkaTransactionHandle> {
        match self {
            BuiltSink::Kafka(sink) => sink.transaction_handle(),
            _ => None,
        }
    }

    pub async fn begin_batch(&mut self) -> rustcdc::core::Result<()> {
        match self {
            // At-least-once transports with nothing to reconcile.
            BuiltSink::Stdout(_) | BuiltSink::FileJsonl(_) | BuiltSink::Kafka(_) => Ok(()),
            BuiltSink::Zerobus(sink) => sink.begin_batch().await,
            BuiltSink::Http(sink) => sink.begin_batch().await,
            BuiltSink::Iceberg(sink) => sink.begin_batch().await,
            BuiltSink::Snowflake(sink) => sink.begin_batch().await,
            BuiltSink::Fan(sink, _) => Box::pin(sink.begin_batch()).await,
        }
    }

    pub fn end_batch(&mut self) {
        match self {
            BuiltSink::Stdout(_) | BuiltSink::FileJsonl(_) | BuiltSink::Kafka(_) => {}
            BuiltSink::Zerobus(sink) => sink.end_batch(),
            BuiltSink::Http(sink) => sink.end_batch(),
            BuiltSink::Iceberg(sink) => sink.end_batch(),
            BuiltSink::Snowflake(sink) => sink.end_batch(),
            BuiltSink::Fan(sink, _) => sink.end_batch(),
        }
    }

    pub async fn begin_checkpoint_barrier(&mut self) -> rustcdc::core::Result<()> {
        match self {
            BuiltSink::Kafka(sink) => sink.begin_checkpoint_barrier().await,
            BuiltSink::Fan(sink, _) => Box::pin(sink.begin_checkpoint_barrier()).await,
            _ => Ok(()),
        }
    }

    pub async fn commit_checkpoint_barrier(&mut self) -> rustcdc::core::Result<()> {
        match self {
            BuiltSink::Kafka(sink) => sink.commit_checkpoint_barrier().await,
            BuiltSink::Fan(sink, _) => Box::pin(sink.commit_checkpoint_barrier()).await,
            _ => Ok(()),
        }
    }

    pub async fn abort_checkpoint_barrier(&mut self) -> rustcdc::core::Result<()> {
        match self {
            BuiltSink::Kafka(sink) => sink.abort_checkpoint_barrier().await,
            BuiltSink::Fan(sink, _) => Box::pin(sink.abort_checkpoint_barrier()).await,
            _ => Ok(()),
        }
    }

    pub fn is_closed(&self) -> bool {
        match self {
            BuiltSink::Stdout(sink) => sink.is_closed(),
            BuiltSink::FileJsonl(sink) => sink.is_closed(),
            BuiltSink::Http(sink) => sink.is_closed(),
            BuiltSink::Kafka(sink) => sink.is_closed(),
            BuiltSink::Iceberg(sink) => sink.is_closed(),
            BuiltSink::Snowflake(sink) => sink.is_closed(),
            BuiltSink::Zerobus(sink) => sink.is_closed(),
            BuiltSink::Fan(sink, _) => sink.is_closed(),
        }
    }
}

#[cfg(test)]
mod size_limit_tests {
    use crate::config::codec::CodecConfig;
    use crate::config::sink::{HttpSinkConfig, SinkConfig};
    use rustcdc::codec::AsyncCodec;
    use rustcdc::core::{Event, Operation, SourceMetadata};

    fn wide_event() -> Event {
        Event::builder("orders", Operation::Insert)
            .after(serde_json::json!({
                "id": 1,
                "status": "shipped",
                "customer": "a customer name of unremarkable length",
                "notes": "free text that JSON spends key names on and a binary codec does not",
            }))
            .source(SourceMetadata::new("postgres", "0/16B6A70", 1))
            .ts(1)
            .schema("public")
            .primary_key(["id"])
            .build()
    }

    fn http_sink(codec: Option<CodecConfig>) -> SinkConfig {
        let mut cfg: HttpSinkConfig = serde_json::from_value(serde_json::json!({
            "url": "https://api.example.com/events",
        }))
        .expect("http sink config");
        cfg.codec = codec;
        SinkConfig::Http(cfg)
    }

    /// The limit measures the bytes the transport sends, so the *same* event can pass
    /// under one codec and fail under another — which is what lets an operator calibrate
    /// `max_event_bytes` against a broker's `max.message.bytes`.
    #[tokio::test]
    async fn the_limit_measures_the_encoded_payload_not_a_json_rendering() {
        let event = wide_event();

        let json_binding =
            super::build_binding(&http_sink(None), &super::SinkBuildContext::new(usize::MAX))
                .await
                .expect("json binding");
        let json_len = json_binding
            .codec
            .encode_async(&event)
            .await
            .expect("json encode")
            .value
            .len();

        // A limit set just under the JSON size must reject under the JSON codec.
        let mut tight = super::build_binding(
            &http_sink(None),
            &super::SinkBuildContext::new(json_len - 1),
        )
        .await
        .expect("json binding");
        let err = tight
            .send_event(&event)
            .await
            .expect_err("JSON payload exceeds the limit");
        assert!(
            err.to_string().contains("encoded event payload size"),
            "the error must describe the encoded payload: {err}"
        );

        // And accept it when the limit clears the encoded size. The key is included in
        // the measurement, so allow for it.
        let mut loose = super::build_binding(
            &http_sink(None),
            &super::SinkBuildContext::new(json_len * 2),
        )
        .await
        .expect("json binding");
        loose
            .send_event(&event)
            .await
            .expect("payload within the limit must be accepted");
    }
}
