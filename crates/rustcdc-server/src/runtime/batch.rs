use futures::{StreamExt, TryStreamExt};

use crate::cli::CheckpointParityMode;
use crate::config::schema::DeliveryContract;
use crate::error::{AppError, ConfigError};
use crate::pipeline::transform;
use rustcdc::sink::SinkAdapter;

use super::metrics::{
    CorrectnessSample, LATENCY_HISTOGRAM_BUCKETS_US, observe_latency_histogram_bucket,
};

#[derive(Debug, Default)]
pub struct BatchPrepareStats {
    pub(crate) transform_ops_total: u64,
    pub(crate) transform_latency_us_total: u64,
    pub(crate) transform_latency_us_last: u64,
    pub(crate) transform_latency_us_buckets: [u64; LATENCY_HISTOGRAM_BUCKETS_US.len()],
    pub(crate) prepare_ops_total: u64,
    pub(crate) prepare_latency_us_total: u64,
    pub(crate) prepare_latency_us_last: u64,
    pub(crate) prepare_latency_us_buckets: [u64; LATENCY_HISTOGRAM_BUCKETS_US.len()],
    /// Events whose transforms failed and were dead-lettered during this batch.
    pub(crate) dlq_events_total: u64,
}

#[derive(Debug, Default)]
pub struct SinkDeliveryStats {
    /// Events quarantined to the dead-letter queue during this batch.
    pub(crate) dlq_events_total: u64,
    pub(crate) sink_send_ops_total: u64,
    pub(crate) sink_send_latency_us_total: u64,
    pub(crate) sink_send_latency_us_last: u64,
    pub(crate) sink_send_latency_us_buckets: [u64; LATENCY_HISTOGRAM_BUCKETS_US.len()],
    pub(crate) sink_flush_ops_total: u64,
    pub(crate) sink_flush_latency_us_total: u64,
    pub(crate) sink_flush_latency_us_last: u64,
    pub(crate) sink_flush_latency_us_buckets: [u64; LATENCY_HISTOGRAM_BUCKETS_US.len()],
}

#[derive(Debug, Default)]
pub struct BatchProcessingStats {
    pub(crate) prepare: BatchPrepareStats,
    pub(crate) delivery: SinkDeliveryStats,
    pub(crate) committed_correctness_samples: Vec<CorrectnessSample>,
    /// Where the delivered rows came from and went; folded into lineage after the commit.
    pub(crate) lineage_flows: crate::lineage::BatchFlows,
    pub(crate) checkpoint_parity_requested: bool,
    pub(crate) checkpoint_parity_effective: bool,
    pub(crate) runtime_ack_commit_executed: bool,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct CheckpointParityPlan {
    pub(crate) requested: bool,
    pub(crate) effective: bool,
}

pub(crate) fn checkpoint_parity_plan(
    mode: CheckpointParityMode,
    sink: &crate::pipeline::router::TableRouter,
) -> CheckpointParityPlan {
    let sink_supports_barrier = sink.transactional_checkpoint_barrier_capable();
    match mode {
        CheckpointParityMode::Auto => CheckpointParityPlan {
            requested: sink_supports_barrier,
            effective: sink_supports_barrier,
        },
        CheckpointParityMode::Enabled => CheckpointParityPlan {
            requested: true,
            effective: sink_supports_barrier,
        },
        CheckpointParityMode::Disabled => CheckpointParityPlan {
            requested: false,
            effective: false,
        },
    }
}

/// Validate that `checkpoint_parity_mode` is compatible with `delivery_contract`
/// and the sink's capabilities.  Must be called once at startup, before the
/// batch loop begins.
///
/// # Errors
///
/// Returns `Err` when `delivery_contract = effectively_once`,
/// `checkpoint_parity_mode = enabled`, and the sink does not support
/// transactional checkpoint barriers.  Silently degrading in this scenario
/// would violate the operator's expressed delivery guarantee.
pub(crate) fn validate_parity_contract(
    mode: CheckpointParityMode,
    sink: &crate::pipeline::router::TableRouter,
    delivery_contract: DeliveryContract,
) -> Result<(), AppError> {
    if mode == CheckpointParityMode::Enabled
        && !sink.transactional_checkpoint_barrier_capable()
        && delivery_contract == DeliveryContract::EffectivelyOnce
    {
        return Err(AppError::Config(Box::new(ConfigError::Invalid(
            "checkpoint_parity_mode = enabled requires a sink that supports \
             transactional checkpoint barriers for effectively_once delivery, \
             but the configured sink does not.  Either use a Kafka sink, \
             set checkpoint_parity_mode = auto, or downgrade the delivery \
             contract."
                .to_string(),
        ))));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)] // internal wiring of long-lived pipeline components
pub async fn process_batch_events(
    sink: &mut crate::pipeline::router::TableRouter,
    events: impl IntoIterator<Item = rustcdc::core::Event>,
    transform_pipeline: &transform::TransformPipeline,
    prepare_parallelism: usize,
    flush_interval: usize,
    sink_delivery_queue_capacity: usize,
    sink_send_timeout_ms: u64,
    sink_flush_timeout_ms: u64,
    dlq: Option<&tokio::sync::Mutex<crate::dlq::DeadLetterQueue>>,
) -> Result<BatchProcessingStats, AppError> {
    struct EventPrepareResult {
        /// The transformed event and its correctness fingerprint, or `None` when a
        /// transform dropped the event.
        prepared: Option<Delivery>,
        /// The event as it arrived and the error, when a transform failed on it under
        /// `transform_error_policy = "dead_letter"`.
        transform_failure: Option<(rustcdc::core::Event, rustcdc::core::Error)>,
        transform_latency_us: u64,
        prepare_latency_us: u64,
    }

    // The sample travels *with* the event and is collected only after a successful send,
    // so `rustcdc_data_events_total` and the duplicate/reorder rates never count an event
    // the consumer dead-lettered.
    type Delivery = (
        rustcdc::core::Event,
        CorrectnessSample,
        Option<std::sync::Arc<rustcdc::RowShape>>,
        Option<crate::lineage::Origin>,
    );
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Delivery>(sink_delivery_queue_capacity.max(1));

    // `move` + the explicit `drop(tx)` below are load-bearing. The consumer's exit
    // condition is `rx.recv() == None`, which only happens once every sender is
    // gone. Capturing `tx` by reference (the pre-`move` behaviour) left the
    // original sender alive in this function's scope for as long as
    // `try_join!` ran — and `try_join!` was waiting on the consumer, which was
    // waiting on `recv()`. The result was a deadlock on every batch: all events
    // of the first batch were delivered, then the pipeline hung forever with no
    // checkpoint written and no error logged.
    // Captured before the consumer borrows the sink for the batch.
    let sink_name = sink.name().to_string();
    let dead_letter_transform_failures = transform_pipeline.dead_letters_failures();
    let producer = async move {
        let mut per_event_results = futures::stream::iter(events.into_iter().map(|event| async {
            let prepare_started = std::time::Instant::now();

            // Before the transforms, which may rename the table or drop the shape.
            let origin = transform_pipeline
                .lineage()
                .map(|_| crate::lineage::Origin::of(&event));
            let transform_started = std::time::Instant::now();
            // Under `dead_letter` the failing event has to be recorded after the rules
            // consumed it, so a copy is kept while they run: the cost of the policy.
            let arrived = dead_letter_transform_failures.then(|| event.clone());
            let (transformed, transform_failure) = match transform_pipeline.apply(event).await {
                Ok(transformed) => (transformed, None),
                Err(error) => match arrived {
                    Some(arrived) => (None, Some((arrived, error))),
                    None => return Err(error.into()),
                },
            };
            let transform_latency_us = transform_started.elapsed().as_micros() as u64;
            let prepared = transformed.map(|mut event| {
                let sample = CorrectnessSample::from_event(&event);
                let shape = transform_pipeline.row_shapes().prepare(&mut event);
                (event, sample, shape, origin)
            });

            Ok::<EventPrepareResult, AppError>(EventPrepareResult {
                prepared,
                transform_failure,
                transform_latency_us,
                prepare_latency_us: prepare_started.elapsed().as_micros() as u64,
            })
        }))
        .buffered(prepare_parallelism.max(1));

        let mut stats = BatchPrepareStats::default();
        while let Some(event_result) = per_event_results.try_next().await? {
            stats.transform_ops_total = stats.transform_ops_total.saturating_add(1);
            stats.transform_latency_us_total = stats
                .transform_latency_us_total
                .saturating_add(event_result.transform_latency_us);
            stats.transform_latency_us_last = event_result.transform_latency_us;
            observe_latency_histogram_bucket(
                &mut stats.transform_latency_us_buckets,
                event_result.transform_latency_us,
            );

            stats.prepare_ops_total = stats.prepare_ops_total.saturating_add(1);
            stats.prepare_latency_us_total = stats
                .prepare_latency_us_total
                .saturating_add(event_result.prepare_latency_us);
            stats.prepare_latency_us_last = event_result.prepare_latency_us;
            observe_latency_histogram_bucket(
                &mut stats.prepare_latency_us_buckets,
                event_result.prepare_latency_us,
            );

            if let Some((event, error)) = event_result.transform_failure {
                dead_letter_transform_failure(dlq, &sink_name, &event, error.into()).await?;
                stats.dlq_events_total = stats.dlq_events_total.saturating_add(1);
            }

            if let Some(delivery) = event_result.prepared {
                tx.send(delivery).await.map_err(|_| {
                    AppError::Other("sink delivery queue closed unexpectedly".to_string())
                })?;
            }
        }

        // Close the delivery channel so the consumer's `recv()` observes
        // end-of-batch and exits. A completed future inside `try_join!` is not
        // dropped until the join resolves, so relying on the future's drop to
        // release the sender would deadlock — the drop must be explicit.
        drop(tx);

        Ok::<BatchPrepareStats, AppError>(stats)
    };

    let consumer = async {
        let mut stats = SinkDeliveryStats::default();
        let mut committed_correctness_samples = Vec::new();
        let mut lineage_flows = crate::lineage::BatchFlows::default();
        let mut buffered_since_flush = 0usize;
        let flush_interval = flush_interval.max(1);
        let mut flush_ticker = sink.flush_tick_interval().map(tokio::time::interval);
        if let Some(ticker) = flush_ticker.as_mut() {
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        }

        loop {
            let maybe_event = if let Some(ticker) = flush_ticker.as_mut() {
                tokio::select! {
                    event = rx.recv() => event,
                    _ = ticker.tick() => {
                        if buffered_since_flush > 0 {
                            let sink_flush_started = std::time::Instant::now();
                            flush_sink_with_timeout(sink, sink_flush_timeout_ms).await?;
                            let sink_flush_latency_us = sink_flush_started.elapsed().as_micros() as u64;
                            record_sink_flush(&mut stats, sink_flush_latency_us);
                            buffered_since_flush = 0;
                        }
                        continue;
                    }
                }
            } else {
                rx.recv().await
            };

            let Some((event, correctness_sample, shape, origin)) = maybe_event else {
                break;
            };

            let sink_send_started = std::time::Instant::now();
            // `event` is borrowed for the send and still owned here for the dead-letter
            // path, so neither needs a copy: a clone would deep-walk the payload for every
            // event to serve a branch that fires only for undeliverable records.
            match send_event_with_timeout(sink, &event, sink_send_timeout_ms).await {
                Ok(()) => {}
                // A *recoverable* failure is the batch's problem, not the event's — the
                // caller retries the whole batch under the recovery policy. Only a
                // permanently undeliverable event is a candidate for quarantine;
                // dead-lettering a transient failure would discard good data because a
                // broker was briefly unavailable.
                Err(err) if err.is_recoverable() => return Err(err),
                // A fan-out child's own transforms failed. The fan-out runs every child's
                // chain before sending to any, so no sink holds this event.
                Err(err) if err.is_transform_error() => {
                    if !dead_letter_transform_failures {
                        return Err(err);
                    }
                    dead_letter_transform_failure(dlq, sink.name(), &event, err).await?;
                    stats.dlq_events_total = stats.dlq_events_total.saturating_add(1);
                    continue;
                }
                // Permanent, but *not* the record's fault — bad credentials, a missing
                // topic, a revoked ACL. Quarantining these would drain the entire change
                // stream into the DLQ one event at a time while reporting success. Halt
                // instead, and let the operator see the real cause.
                Err(err) if !err.is_dead_letterable() => {
                    tracing::error!(
                        error = %err,
                        "sink failure is permanent but not attributable to this event; \
                         halting rather than quarantining the stream"
                    );
                    return Err(err);
                }
                Err(err) => {
                    let Some(dlq) = dlq else {
                        // No dead-letter target configured: halt, which is the safe
                        // default. Advancing past an undelivered event is data loss and
                        // must be something the operator asked for.
                        return Err(err);
                    };

                    let record = crate::dlq::DeadLetterRecord::new(sink.name(), &event, &err);
                    tracing::warn!(
                        target: "rustcdc_audit",
                        action = "dead_letter",
                        table = %record.table,
                        source_offset = %record.source_offset,
                        error = %err,
                        "event is permanently undeliverable; quarantining and advancing"
                    );
                    // A DLQ write failure is fatal by design. Continuing would advance
                    // the checkpoint past an event that was neither delivered nor
                    // recorded — the silent loss this whole mechanism exists to prevent.
                    dlq.lock().await.write(&record).await?;
                    stats.dlq_events_total = stats.dlq_events_total.saturating_add(1);
                    continue;
                }
            }

            // Reached only on a successful send, so a quarantined event contributes no
            // correctness sample — it never became part of the stream the KPI describes.
            committed_correctness_samples.push(correctness_sample);
            if let Some(shape) = &shape {
                transform_pipeline.row_shapes().delivered(shape);
            }
            // An unrouted row the router dropped has no target, and no flow.
            if let Some(origin) = origin
                && let Some(target) = sink.target_for(&event)
            {
                let children = transform_pipeline
                    .lineage()
                    .map(|lineage| lineage.child_outcomes(target, &event))
                    .unwrap_or_default();
                lineage_flows.record_through(origin, target, &event, shape.as_ref(), children);
            }

            let sink_send_latency_us = sink_send_started.elapsed().as_micros() as u64;
            stats.sink_send_ops_total = stats.sink_send_ops_total.saturating_add(1);
            stats.sink_send_latency_us_total = stats
                .sink_send_latency_us_total
                .saturating_add(sink_send_latency_us);
            stats.sink_send_latency_us_last = sink_send_latency_us;
            observe_latency_histogram_bucket(
                &mut stats.sink_send_latency_us_buckets,
                sink_send_latency_us,
            );

            buffered_since_flush += 1;
            if buffered_since_flush >= flush_interval {
                let sink_flush_started = std::time::Instant::now();
                flush_sink_with_timeout(sink, sink_flush_timeout_ms).await?;

                let sink_flush_latency_us = sink_flush_started.elapsed().as_micros() as u64;
                record_sink_flush(&mut stats, sink_flush_latency_us);
                buffered_since_flush = 0;
            }
        }

        if buffered_since_flush > 0 {
            let sink_flush_started = std::time::Instant::now();
            flush_sink_with_timeout(sink, sink_flush_timeout_ms).await?;

            let sink_flush_latency_us = sink_flush_started.elapsed().as_micros() as u64;
            record_sink_flush(&mut stats, sink_flush_latency_us);
        }

        Ok::<_, AppError>((stats, committed_correctness_samples, lineage_flows))
    };

    let (prepare_stats, (delivery_stats, committed_correctness_samples, lineage_flows)) =
        tokio::try_join!(producer, consumer)?;

    Ok(BatchProcessingStats {
        prepare: prepare_stats,
        delivery: delivery_stats,
        committed_correctness_samples,
        lineage_flows,
        checkpoint_parity_requested: false,
        checkpoint_parity_effective: false,
        runtime_ack_commit_executed: false,
    })
}

/// Record a transform failure under `transform_error_policy = "dead_letter"`: position and
/// error, never the row. Without a target the failure halts; the loader refuses that
/// configuration, so reaching it means a caller built the loop without one.
async fn dead_letter_transform_failure(
    dlq: Option<&tokio::sync::Mutex<crate::dlq::DeadLetterQueue>>,
    sink: &str,
    event: &rustcdc::core::Event,
    error: AppError,
) -> Result<(), AppError> {
    let Some(dlq) = dlq else {
        return Err(error);
    };
    let record = crate::dlq::DeadLetterRecord::transform_failure(sink, event, &error);
    tracing::warn!(
        target: "rustcdc_audit",
        action = "dead_letter",
        stage = "transform",
        table = %record.table,
        source_offset = %record.source_offset,
        error = %error,
        "a transform failed on this event; recording its position and advancing"
    );
    // Fatal by design, as for a sink failure: advancing past an event that was neither
    // delivered nor recorded is the silent loss this exists to prevent.
    dlq.lock().await.write(&record).await
}

#[allow(clippy::too_many_arguments)] // internal wiring of long-lived pipeline components
pub(crate) async fn process_batch_events_with_optional_checkpoint_barrier(
    sink: &mut crate::pipeline::router::TableRouter,
    events: impl IntoIterator<Item = rustcdc::core::Event>,
    transform_pipeline: &transform::TransformPipeline,
    prepare_parallelism: usize,
    flush_interval: usize,
    sink_delivery_queue_capacity: usize,
    sink_send_timeout_ms: u64,
    sink_flush_timeout_ms: u64,
    checkpoint_parity_mode: CheckpointParityMode,
    dlq: Option<&tokio::sync::Mutex<crate::dlq::DeadLetterQueue>>,
) -> Result<BatchProcessingStats, AppError> {
    let plan = checkpoint_parity_plan(checkpoint_parity_mode, sink);

    if !plan.requested {
        let mut stats = process_batch_events(
            sink,
            events,
            transform_pipeline,
            prepare_parallelism,
            flush_interval,
            sink_delivery_queue_capacity,
            sink_send_timeout_ms,
            sink_flush_timeout_ms,
            dlq,
        )
        .await?;
        stats.checkpoint_parity_requested = false;
        stats.checkpoint_parity_effective = false;
        stats.runtime_ack_commit_executed = false;
        return Ok(stats);
    }

    if !plan.effective {
        tracing::warn!(
            sink = sink.name(),
            "checkpoint parity requested, but sink does not support transactional checkpoint barriers"
        );
        let mut stats = process_batch_events(
            sink,
            events,
            transform_pipeline,
            prepare_parallelism,
            flush_interval,
            sink_delivery_queue_capacity,
            sink_send_timeout_ms,
            sink_flush_timeout_ms,
            dlq,
        )
        .await?;
        stats.checkpoint_parity_requested = true;
        stats.checkpoint_parity_effective = false;
        stats.runtime_ack_commit_executed = false;
        return Ok(stats);
    }

    sink.begin_checkpoint_barrier()
        .await
        .map_err(AppError::from)?;

    match process_batch_events(
        sink,
        events,
        transform_pipeline,
        prepare_parallelism,
        flush_interval,
        sink_delivery_queue_capacity,
        sink_send_timeout_ms,
        sink_flush_timeout_ms,
        dlq,
    )
    .await
    {
        Ok(mut stats) => match sink.commit_checkpoint_barrier().await {
            Ok(()) => {
                stats.checkpoint_parity_requested = true;
                stats.checkpoint_parity_effective = true;
                stats.runtime_ack_commit_executed = false;
                Ok(stats)
            }
            Err(commit_err) => {
                if let Err(abort_err) = sink.abort_checkpoint_barrier().await {
                    tracing::warn!(
                        error = %abort_err,
                        "transactional checkpoint barrier abort failed after commit failure"
                    );
                }
                Err(AppError::from(commit_err))
            }
        },
        Err(err) => {
            if let Err(abort_err) = sink.abort_checkpoint_barrier().await {
                tracing::warn!(
                    error = %abort_err,
                    "transactional checkpoint barrier abort failed after batch delivery error"
                );
            }
            Err(err)
        }
    }
}

fn record_sink_flush(stats: &mut SinkDeliveryStats, sink_flush_latency_us: u64) {
    stats.sink_flush_ops_total = stats.sink_flush_ops_total.saturating_add(1);
    stats.sink_flush_latency_us_total = stats
        .sink_flush_latency_us_total
        .saturating_add(sink_flush_latency_us);
    stats.sink_flush_latency_us_last = sink_flush_latency_us;
    observe_latency_histogram_bucket(
        &mut stats.sink_flush_latency_us_buckets,
        sink_flush_latency_us,
    );
}

async fn send_event_with_timeout(
    sink: &mut crate::pipeline::router::TableRouter,
    event: &rustcdc::core::Event,
    sink_send_timeout_ms: u64,
) -> Result<(), AppError> {
    // The size limit is enforced by `SinkBinding` against the *encoded* payload — see
    // `crate::sink::SinkBinding::max_event_bytes`, so a non-JSON codec is measured by
    // the bytes it transmits.
    let mut send = std::pin::pin!(sink.send(event));
    // Most sends complete on their first poll; only one that waits is given a timer.
    let outcome = match futures::poll!(send.as_mut()) {
        std::task::Poll::Ready(result) => Ok(result),
        std::task::Poll::Pending => {
            tokio::time::timeout(std::time::Duration::from_millis(sink_send_timeout_ms), send).await
        }
    };
    match outcome {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => Err(AppError::Runtime(err)),
        Err(_) => Err(AppError::SinkTimeout(format!(
            "sink send for {} ({}) timed out after {sink_send_timeout_ms} ms; the destination \
             accepted nothing for it in that time",
            event.qualified_table_name(),
            event.op
        ))),
    }
}

pub(crate) async fn flush_sink_with_timeout(
    sink: &mut crate::pipeline::router::TableRouter,
    sink_flush_timeout_ms: u64,
) -> Result<(), AppError> {
    match tokio::time::timeout(
        std::time::Duration::from_millis(sink_flush_timeout_ms),
        sink.flush(),
    )
    .await
    {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => Err(AppError::from(err)),
        Err(_) => Err(AppError::SinkTimeout(format!(
            "sink flush operation timed out after {sink_flush_timeout_ms} ms"
        ))),
    }
}

#[cfg(test)]
mod tests {
    /// A send that times out names what it was sending: with a topic template and many
    /// tables, a bare timeout does not say which table's destination is refusing writes.
    #[tokio::test]
    async fn a_send_timeout_names_the_table_and_operation() {
        // Accepts the connection and never answers: the send neither succeeds nor fails.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let sink = serde_json::from_value(serde_json::json!({
            "type": "http",
            "url": format!("http://{addr}/events"),
            "batch_max_events": 1,
            "max_retries": 0,
        }))
        .expect("http sink config");
        let binding =
            crate::sink::build_binding(&sink, &crate::sink::SinkBuildContext::new(1 << 20))
                .await
                .expect("http binding");
        let mut router = crate::pipeline::router::single(binding);
        let event = rustcdc::core::Event::builder("orders", rustcdc::core::Operation::Update)
            .after(serde_json::json!({ "id": 1 }))
            .schema("app")
            .primary_key(["id"])
            .build();

        let error = super::send_event_with_timeout(&mut router, &event, 100)
            .await
            .expect_err("a destination that never answers must time out");
        let message = error.to_string();
        assert!(
            message.contains("app.orders"),
            "the table must be named: {message}"
        );
        assert!(
            message.contains("update"),
            "the operation must be named: {message}"
        );
    }

    use super::process_batch_events;
    use crate::config::schema::{SinkConfig, StdoutSinkConfig, TransformRuntimeConfig};
    use crate::pipeline::transform::TransformPipeline;
    use rustcdc::core::{Event, Operation, SourceMetadata};
    use serde_json::json;

    fn sample_event(id: u64) -> Event {
        Event::builder("users", Operation::Insert)
            .after(json!({"id": id, "name": "batch"}))
            .source(SourceMetadata::new(
                "postgres",
                format!("0/AA{id:04X}"),
                id + 1,
            ))
            .ts(id + 1)
            .schema("public")
            .primary_key(["id"])
            .build()
    }

    /// The consumer half of the prepare/deliver pipeline exits only when the delivery channel closes. If the
    /// producer does not drop its sender on completion, `try_join!` waits on a
    /// consumer that waits on `recv()` — forever, for every batch, empty or not.
    #[tokio::test]
    async fn process_batch_events_completes_for_empty_and_nonempty_batches() {
        let binding = crate::sink::build_binding(
            &SinkConfig::Stdout(StdoutSinkConfig::default()),
            &crate::sink::SinkBuildContext::new(1 << 20),
        )
        .await
        .expect("stdout binding");
        let mut router = crate::pipeline::router::single(binding);
        let pipeline = TransformPipeline::from_config(TransformRuntimeConfig::default(), vec![])
            .expect("pipeline");

        for events in [Vec::new(), vec![sample_event(1), sample_event(2)]] {
            let batch_len = events.len();
            let stats = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                process_batch_events(
                    &mut router,
                    events,
                    &pipeline,
                    4,     // prepare_parallelism
                    1,     // flush_interval (demo posture: flush every event)
                    1024,  // sink_delivery_queue_capacity
                    1_000, // sink_send_timeout_ms
                    1_000, // sink_flush_timeout_ms
                    None,  // no dead-letter quarantine in this test
                ),
            )
            .await
            .unwrap_or_else(|_| panic!("process_batch_events deadlocked (batch_len={batch_len})"))
            .expect("batch must succeed");
            assert_eq!(stats.delivery.sink_send_ops_total, batch_len as u64);
        }
    }

    /// Under `row_shape = "id"` the sink receives only the id, and the delivered shape
    /// resolves afterwards.
    #[tokio::test]
    async fn compact_mode_is_applied_at_delivery_and_the_shape_resolves() {
        use crate::config::schema::{FileJsonlSinkConfig, RowShapeDelivery};
        use crate::runtime::row_shapes::{DeliveredShapes, RowShapeDeliveryPlan};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("out.jsonl");
        let binding = crate::sink::build_binding(
            &SinkConfig::FileJsonl(FileJsonlSinkConfig {
                path: path.clone(),
                rotate_size_bytes: 0,
                fsync_every: 1,
            }),
            &crate::sink::SinkBuildContext::new(1 << 20),
        )
        .await
        .expect("file binding");
        let mut router = crate::pipeline::router::single(binding);
        let delivered = DeliveredShapes::default();
        let pipeline = TransformPipeline::from_config(TransformRuntimeConfig::default(), vec![])
            .expect("pipeline")
            .with_row_shapes(RowShapeDeliveryPlan::new(
                RowShapeDelivery::Id,
                delivered.clone(),
            ));
        let shape = std::sync::Arc::new(
            rustcdc::RowShape::new(
                "public",
                "users",
                vec![
                    rustcdc::ShapeColumn::new("id", "bigint", false),
                    rustcdc::ShapeColumn::new("name", "text", true),
                ],
                vec!["id".into()],
            )
            .unwrap(),
        );
        let mut event = sample_event(1);
        event.shape = Some(std::sync::Arc::clone(&shape));

        process_batch_events(
            &mut router,
            vec![event],
            &pipeline,
            1,
            1,
            16,
            1_000,
            1_000,
            None,
        )
        .await
        .expect("batch must succeed");

        let written = std::fs::read_to_string(&path).expect("sink output");
        let line: serde_json::Value =
            serde_json::from_str(written.lines().next().expect("one line")).unwrap();
        assert_eq!(line["shape"]["id"], shape.id());
        assert!(
            line["shape"].get("columns").is_none(),
            "compact mode delivers the id only: {line}"
        );
        assert_eq!(delivered.get(shape.id()).as_deref(), Some(shape.as_ref()));
    }

    /// Column identity is claimed for a flow exactly when every delivered column is the
    /// captured column, untouched: a pass-through keeps all, a projection keeps what it
    /// kept, a mask keeps none.
    #[tokio::test]
    async fn column_lineage_only_where_the_shape_survived() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = crate::lineage::test_config(&format!(
            r#"
[sink]
type = "file_jsonl"
path = "{}"

[lineage]
job = "orders-cdc"

[[pipeline.transforms]]
name = "mask_customers"
[pipeline.transforms.when]
tables = ["customers"]
[[pipeline.transforms.actions]]
type = "mask"
[pipeline.transforms.actions.rules]
email = {{ type = "redact" }}

[[pipeline.transforms]]
name = "project_items"
[pipeline.transforms.when]
tables = ["items"]
[[pipeline.transforms.actions]]
type = "field_mapping"
remove = ["secret"]
"#,
            dir.path().join("out.jsonl").display()
        ));
        let (lineage, _recorder) = crate::lineage::recording(&config);
        let pipeline = TransformPipeline::from_config(
            config.pipeline.transform_runtime.clone(),
            config.pipeline.transforms.clone(),
        )
        .expect("pipeline")
        .with_lineage(Some(lineage.clone()));
        let mut router = crate::pipeline::binding::build_router(&config)
            .await
            .expect("router")
            .router;

        let events = ["orders", "customers", "items"].map(|table| {
            let mut event = Event::builder(table, Operation::Insert)
                .after(json!({"id": 1, "email": "a@example.com", "secret": "s"}))
                .source(SourceMetadata::new("postgres", "0/1", 1))
                .ts(1)
                .schema("public")
                .primary_key(["id"])
                .build();
            event.shape = rustcdc::RowShape::new(
                "public",
                table,
                ["id", "email", "secret"]
                    .map(|name| rustcdc::ShapeColumn::new(name, "text", false))
                    .to_vec(),
                vec!["id".into()],
            )
            .map(std::sync::Arc::new);
            event
        });
        let stats =
            process_batch_events(&mut router, events, &pipeline, 1, 1, 16, 1_000, 1_000, None)
                .await
                .expect("batch");
        lineage.observe(stats.lineage_flows);

        let snapshot = lineage.snapshot();
        let columns = |table: &str| {
            snapshot["flows"]
                .as_array()
                .expect("flows")
                .iter()
                .find(|flow| flow["source"]["name"] == format!("app.public.{table}"))
                .map(|flow| flow["columns"].clone())
                .unwrap_or_else(|| panic!("no flow from {table}: {snapshot}"))
        };
        assert_eq!(columns("orders"), json!(["id", "email", "secret"]));
        assert_eq!(
            columns("items"),
            json!(["id", "email"]),
            "a projection keeps what it kept"
        );
        assert_eq!(
            columns("customers"),
            json!(null),
            "a masked column is not an identity"
        );
        let claim = |table: &str| {
            snapshot["flows"]
                .as_array()
                .expect("flows")
                .iter()
                .find(|flow| flow["source"]["name"] == format!("app.public.{table}"))
                .map(|flow| flow["column_lineage"].clone())
        };
        assert_eq!(claim("customers"), Some(json!("rewritten")));
        assert_eq!(claim("items"), Some(json!("identity")));
    }
}
