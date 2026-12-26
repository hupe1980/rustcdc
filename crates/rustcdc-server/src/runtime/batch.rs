use std::borrow::Cow;

use futures::StreamExt;

use crate::error::AppError;
use crate::pipeline::transform;
use rustcdc::core::Event;
use rustcdc::sink::SinkAdapter;

use super::metrics::{
    DeliveredEvents, LATENCY_HISTOGRAM_BUCKETS_US, observe_latency_histogram_bucket,
};

/// Fast native transforms can finish in less than a microsecond. Preserve the
/// fractions across batches and convert only when exporting a snapshot.
#[derive(Debug, Default)]
pub(crate) struct StageTiming {
    pub(crate) count: u64,
    pub(crate) elapsed: std::time::Duration,
    pub(crate) last_us: u64,
    pub(crate) buckets: [u64; LATENCY_HISTOGRAM_BUCKETS_US.len()],
}

impl StageTiming {
    pub(crate) fn record(&mut self, elapsed: std::time::Duration) {
        self.count = self.count.saturating_add(1);
        self.elapsed = self.elapsed.saturating_add(elapsed);
        self.last_us = elapsed.as_micros() as u64;
        observe_latency_histogram_bucket(&mut self.buckets, self.last_us);
    }

    pub(crate) fn merge(&mut self, batch: &Self) {
        if batch.count == 0 {
            return;
        }
        self.count = self.count.saturating_add(batch.count);
        self.elapsed = self.elapsed.saturating_add(batch.elapsed);
        self.last_us = batch.last_us;
        for (sum, count) in self.buckets.iter_mut().zip(batch.buckets) {
            *sum = sum.saturating_add(count);
        }
    }
}

#[derive(Debug, Default)]
pub struct BatchPrepareStats {
    pub(crate) transform: StageTiming,
    pub(crate) preparation: StageTiming,
    pub(crate) dlq_events_total: u64,
}

#[derive(Debug, Default)]
pub struct SinkDeliveryStats {
    pub(crate) send: StageTiming,
    pub(crate) flush: StageTiming,
    pub(crate) dlq_events_total: u64,
}

#[derive(Debug, Default)]
pub struct BatchProcessingStats {
    pub(crate) prepare: BatchPrepareStats,
    pub(crate) delivery: SinkDeliveryStats,
    /// What the sink accepted; counted after the commit.
    pub(crate) delivered: DeliveredEvents,
    /// Where the delivered rows came from and went; folded into lineage after the commit.
    pub(crate) lineage_flows: crate::lineage::BatchFlows,
}

/// One event after the transforms, ready for the sink.
struct Prepared<'e> {
    /// The event to send, or `None` when a transform dropped it or failed on it.
    event: Option<Cow<'e, Event>>,
    shape: Option<std::sync::Arc<rustcdc::RowShape>>,
    origin: Option<crate::lineage::Origin>,
    transform_failure: Option<rustcdc::core::Error>,
    transform_latency: std::time::Duration,
    prepare_latency: std::time::Duration,
}

async fn prepare<'e>(
    transform_pipeline: &transform::TransformPipeline,
    arrived: &'e Event,
) -> Prepared<'e> {
    let started = std::time::Instant::now();
    // Before the transforms, which may rename the table or drop the shape.
    let origin = transform_pipeline
        .lineage()
        .map(|_| crate::lineage::Origin::of(arrived));
    let transform_started = std::time::Instant::now();
    let transformed = transform_pipeline.apply(arrived).await;
    let transform_latency = transform_started.elapsed();
    let (mut event, transform_failure) = match transformed {
        Ok(event) => (event, None),
        Err(error) => (None, Some(error)),
    };
    let shape = event
        .as_mut()
        .and_then(|event| transform_pipeline.row_shapes().prepare(event));
    Prepared {
        event,
        shape,
        origin,
        transform_failure,
        transform_latency,
        prepare_latency: started.elapsed(),
    }
}

/// Transform and send every event of a batch in order, then flush once.
///
/// The flush is the round trip a batch pays, so there is one of it. The checkpoint that
/// follows is per batch as well, and an earlier flush would make nothing safe to skip.
pub async fn process_batch_events(
    sink: &mut crate::pipeline::router::TableRouter,
    events: &[Event],
    transform_pipeline: &transform::TransformPipeline,
    sink_send_timeout_ms: u64,
    sink_flush_timeout_ms: u64,
    dlq: Option<&tokio::sync::Mutex<crate::dlq::DeadLetterQueue>>,
) -> Result<BatchProcessingStats, AppError> {
    // Before the first send: after an attempt that did not reach `end_batch` below, this is
    // what tells the sinks that the same events come again.
    within_flush_timeout(sink.begin_batch(), "begin", sink_flush_timeout_ms).await?;

    let dead_letter_transform_failures = transform_pipeline.dead_letters_failures();
    let mut stats = BatchProcessingStats::default();
    let mut prepared = futures::stream::iter(events)
        .map(|arrived| async move { (arrived, prepare(transform_pipeline, arrived).await) })
        .buffered(transform_pipeline.concurrency());

    // Also after a rejection: the child of a fan-out that took the event holds it until then.
    let mut flush_owed = false;
    while let Some((arrived, prepared)) = prepared.next().await {
        let Prepared {
            event,
            shape,
            origin,
            transform_failure,
            transform_latency,
            prepare_latency,
        } = prepared;
        if let Some(error) = transform_failure {
            // A rule that is wrong fails on every event of the table: recording them one by
            // one would empty the table into the dead-letter file.
            if !dead_letter_transform_failures
                || matches!(error.root_cause(), rustcdc::core::Error::ConfigError(_))
            {
                return Err(error.into());
            }
            dead_letter_transform_failure(dlq, sink.name(), arrived, error.into()).await?;
            stats.prepare.dlq_events_total += 1;
        }
        stats.prepare.transform.record(transform_latency);
        stats.prepare.preparation.record(prepare_latency);
        let Some(event) = event else {
            continue;
        };

        let send_started = std::time::Instant::now();
        flush_owed = true;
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
                stats.delivery.dlq_events_total += 1;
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
                // Without a dead-letter target: halt. Advancing past an undelivered event is
                // data loss and must be something the operator asked for.
                let Some(dlq) = dlq else {
                    return Err(err);
                };
                let record = crate::dlq::DeadLetterRecord::for_sink(
                    sink.name(),
                    &event,
                    &err,
                    sink.route_for(&event)
                        .is_some_and(SinkAdapter::reshapes_events),
                );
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
                stats.delivery.dlq_events_total += 1;
                continue;
            }
        }

        stats.delivered.record(&event);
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
            stats
                .lineage_flows
                .record_through(origin, target, &event, shape.as_ref(), children);
        }
        stats.delivery.send.record(send_started.elapsed());
    }

    if flush_owed {
        let flush_started = std::time::Instant::now();
        flush_sink_with_timeout(sink, sink_flush_timeout_ms).await?;
        stats.delivery.flush.record(flush_started.elapsed());
    }
    sink.end_batch();
    Ok(stats)
}

/// Record a transform failure under `transform_error_policy = "dead_letter"`: position and
/// error, never the row. Without a target the failure halts; the loader refuses that
/// configuration, so reaching it means a caller built the loop without one.
async fn dead_letter_transform_failure(
    dlq: Option<&tokio::sync::Mutex<crate::dlq::DeadLetterQueue>>,
    sink: &str,
    event: &Event,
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

/// Deliver one batch of a command that keeps no checkpoint, in a transaction of its own when
/// the sink has them. Nothing is quarantined: whoever runs the command should see the failure.
pub(crate) async fn process_batch_without_checkpoint(
    sink: &mut crate::pipeline::router::TableRouter,
    events: &[Event],
    transform_pipeline: &transform::TransformPipeline,
    runtime: &crate::config::schema::RuntimeTuningConfig,
) -> Result<BatchProcessingStats, AppError> {
    let transactional = sink.transactional_checkpoint_barrier_capable();
    if transactional {
        sink.begin_checkpoint_barrier().await?;
    }
    let mut delivered = process_batch_events(
        sink,
        events,
        transform_pipeline,
        runtime.sink_send_timeout_ms,
        runtime.sink_flush_timeout_ms,
        None,
    )
    .await;
    if transactional {
        if delivered.is_ok()
            && let Err(error) = sink.commit_checkpoint_barrier().await
        {
            delivered = Err(error.into());
        }
        if delivered.is_err()
            && let Err(error) = sink.abort_checkpoint_barrier().await
        {
            tracing::warn!(error = %error, "could not abort the sink's transaction");
        }
    }
    delivered
}

async fn send_event_with_timeout(
    sink: &mut crate::pipeline::router::TableRouter,
    event: &Event,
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
    within_flush_timeout(sink.flush(), "flush", sink_flush_timeout_ms).await
}

async fn within_flush_timeout(
    call: impl Future<Output = rustcdc::core::Result<()>>,
    operation: &str,
    timeout_ms: u64,
) -> Result<(), AppError> {
    tokio::time::timeout(std::time::Duration::from_millis(timeout_ms), call)
        .await
        .map_err(|_| {
            AppError::SinkTimeout(format!(
                "sink {operation} operation timed out after {timeout_ms} ms"
            ))
        })?
        .map_err(AppError::from)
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

    /// A batch is flushed once however many events it holds, and not at all when it sent none.
    #[tokio::test]
    async fn a_batch_is_flushed_once() {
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
            let stats = process_batch_events(&mut router, &events, &pipeline, 1_000, 1_000, None)
                .await
                .expect("batch must succeed");
            assert_eq!(stats.delivery.send.count, events.len() as u64);
            assert_eq!(
                stats.delivery.flush.count,
                u64::from(!events.is_empty()),
                "{} events",
                events.len()
            );
        }
    }

    /// A fan-out child that rejects every event of a batch says nothing about its sibling, which
    /// holds the rows until it is flushed. The checkpoint that follows must not pass them.
    #[tokio::test]
    async fn a_batch_of_dead_letters_still_flushes_what_a_sibling_holds() {
        use rustcdc::sink::{BoxedSink, FanOutSinkAdapter, SinkAdapter};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        struct Child {
            rejects: bool,
            flushed: Arc<AtomicUsize>,
        }
        impl SinkAdapter for Child {
            fn name(&self) -> &str {
                "child"
            }
            async fn send(&mut self, _: &Event) -> rustcdc::core::Result<()> {
                if self.rejects {
                    return Err(rustcdc::core::Error::ValidationError(vec![
                        "no topic".into(),
                    ]));
                }
                Ok(())
            }
            async fn flush(&mut self) -> rustcdc::core::Result<()> {
                self.flushed.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            async fn close(&mut self) -> rustcdc::core::Result<()> {
                Ok(())
            }
        }
        let flushed = Arc::new(AtomicUsize::new(0));
        let children = [true, false].map(|rejects| {
            BoxedSink::new(Child {
                rejects,
                flushed: Arc::clone(&flushed),
            })
        });
        let mut router = crate::pipeline::router::TableRouter::builder("pipeline")
            .default(BoxedSink::new(
                FanOutSinkAdapter::new(children.into()).unwrap(),
            ))
            .build_unchecked();
        let dir = tempfile::tempdir().unwrap();
        let dlq = crate::dlq::DeadLetterQueue::build(&crate::config::dlq::DlqConfig {
            enabled: true,
            target: crate::config::dlq::DlqTarget::File(crate::config::dlq::FileDlqConfig {
                path: dir.path().join("dlq.jsonl").display().to_string(),
                max_bytes: 1 << 20,
            }),
        })
        .await
        .unwrap()
        .unwrap();
        let pipeline = TransformPipeline::from_config(TransformRuntimeConfig::default(), vec![])
            .expect("pipeline");
        let stats = process_batch_events(
            &mut router,
            &[sample_event(1)],
            &pipeline,
            1_000,
            1_000,
            Some(&tokio::sync::Mutex::new(dlq)),
        )
        .await
        .expect("quarantined");
        assert_eq!(stats.delivery.dlq_events_total, 1);
        assert_eq!(
            flushed.load(Ordering::Relaxed),
            2,
            "both children are flushed"
        );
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

        process_batch_events(&mut router, &[event], &pipeline, 1_000, 1_000, None)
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
        let stats = process_batch_events(&mut router, &events, &pipeline, 1_000, 1_000, None)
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
