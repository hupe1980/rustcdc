//! What one event costs in the encoder, the transforms and the batch path.
//!
//! The batch path is the server's own `process_batch_events`, with a file as its destination.
//! Results depend on the machine, so compare them with a baseline from the same one:
//!
//! ```text
//! cargo xtask bench -p rustcdc-server --bench throughput -- --save-baseline main
//! cargo xtask bench -p rustcdc-server --bench throughput -- --baseline main
//! ```

use std::hint::black_box;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use rustcdc::core::{Event, Operation, SourceMetadata};
use rustcdc_server::config::schema::{SinkConfig, TransformRuleConfig};
use rustcdc_server::pipeline::transform::TransformPipeline;

/// A representative `Update`: before + after, five columns, ~520 B encoded.
fn representative_event(id: u64) -> Event {
    Event::builder("orders", Operation::Update)
        .before(serde_json::json!({
            "id": id,
            "customer_id": id % 1000,
            "status": "pending",
            "total_cents": 1234 + id,
            "note": "a representative free-text column of moderate length",
        }))
        .after(serde_json::json!({
            "id": id,
            "customer_id": id % 1000,
            "status": "shipped",
            "total_cents": 1234 + id,
            "note": "a representative free-text column of moderate length",
        }))
        .source(SourceMetadata::new(
            "postgres",
            format!("0/{:08X}", 0x1000000 + id),
            id,
        ))
        .ts(1_700_000_000_000 + id)
        .schema("public")
        .primary_key(["id"])
        .build()
}

fn events(count: u64) -> Vec<Event> {
    (0..count).map(representative_event).collect()
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("bench runtime")
}

/// A mask rule that actually matches, so the "with a rule" figure includes rule execution
/// rather than only the matcher's rejection path.
fn mask_rule() -> TransformRuleConfig {
    serde_json::from_value(serde_json::json!({
        "name": "bench_mask",
        "when": { "tables": ["orders"] },
        "actions": [{
            "type": "mask",
            "rules": { "note": { "type": "redact", "placeholder": "***" } }
        }]
    }))
    .expect("bench mask rule")
}

/// The JSON of one event, which the codec renders once.
fn bench_encode(c: &mut Criterion) {
    let events = events(1_000);
    let mut group = c.benchmark_group("encode");
    group.throughput(Throughput::Elements(1_000));
    group.bench_function("json", |b| {
        b.iter(|| {
            for event in &events {
                black_box(serde_json::to_vec(black_box(event)).expect("encode"));
            }
        });
    });
    group.finish();
}

/// Without a rule the stage must be close to free; the difference is what one rule costs.
fn bench_transform_stage(c: &mut Criterion) {
    const EVENTS: u64 = 1_000;

    let rt = runtime();
    let mut group = c.benchmark_group("transform");
    group.throughput(Throughput::Elements(EVENTS));

    for (label, rules) in [
        ("no_rules", Vec::new()),
        ("one_mask_rule", vec![mask_rule()]),
    ] {
        let pipeline = TransformPipeline::from_config(Default::default(), rules)
            .expect("transform pipeline builds");
        let batch = events(EVENTS);

        group.bench_function(label, |b| {
            // By reference, as the run loop does it: with rules the copy they work on is part
            // of what a rule costs, and without rules there is none.
            b.to_async(&rt).iter(|| async {
                for event in &batch {
                    let out = pipeline.apply(event).await.expect("transform");
                    black_box(out);
                }
            });
        });
    }

    group.finish();
}

/// A whole batch into a JSON Lines file, including the write and the sync to disk.
fn bench_pipeline_batch(c: &mut Criterion) {
    const EVENTS: u64 = 1_000;

    let rt = runtime();
    let mut group = c.benchmark_group("pipeline");
    group.throughput(Throughput::Elements(EVENTS));
    group.sample_size(20);

    let transform =
        TransformPipeline::from_config(Default::default(), Vec::new()).expect("pipeline builds");

    group.bench_function("file_jsonl", |b| {
        b.to_async(&rt).iter_batched(
            || {
                // A fresh sink per iteration: appending to one growing file would
                // measure the file system's behaviour at increasing sizes rather
                // than the pipeline's.
                let dir = tempfile::tempdir().expect("tempdir");
                let path = dir.path().join("events.jsonl");
                let config: SinkConfig = serde_json::from_value(serde_json::json!({
                    "type": "file_jsonl",
                    "path": path,
                }))
                .expect("file_jsonl sink config");
                (dir, config, events(EVENTS))
            },
            |(dir, config, batch)| {
                let transform = &transform;
                async move {
                    let binding = rustcdc_server::sink::build_binding(
                        &config,
                        &rustcdc_server::sink::SinkBuildContext::new(1 << 20),
                    )
                    .await
                    .expect("sink binding");
                    let mut router = rustcdc_server::pipeline::router::single(binding);

                    let stats = rustcdc_server::runtime::batch::process_batch_events(
                        &mut router,
                        &batch,
                        transform,
                        30_000,
                        30_000,
                        None,
                    )
                    .await
                    .expect("batch delivered");

                    black_box(stats);
                    drop(dir);
                }
            },
            criterion::BatchSize::PerIteration,
        );
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_encode,
    bench_transform_stage,
    bench_pipeline_batch
);
criterion_main!(benches);
