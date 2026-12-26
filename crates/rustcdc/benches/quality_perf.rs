use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use rustcdc::transform::{Transform, TransformPipeline};
use rustcdc::{Event, Operation, SourceMetadata};
use serde_json::json;
use std::hint::black_box;
use tokio::runtime::Builder;

fn build_transform_pipeline() -> TransformPipeline {
    let mut pipeline = TransformPipeline::default();
    pipeline.add_transform(Box::new(AddTagTransform));
    pipeline.add_transform(Box::new(NormalizeNameTransform));
    pipeline
}

fn build_event(id: u64) -> Event {
    Event::builder("users".to_string(), Operation::Read)
        .after(json!({"id": id, "name": format!("user-{id}"), "email": format!("user-{id}@example.com")}),)
        .source(SourceMetadata::new("bench".to_string(), id.to_string(), id + 1))
        .ts(id + 1)
        .schema("public".to_string())
        .primary_key(["id"])
        .build()
}
fn run_pipeline_batch(
    runtime: &tokio::runtime::Runtime,
    pipeline: &mut TransformPipeline,
    size: u64,
) {
    for idx in 1..=size {
        let event = build_event(idx);
        let _ = runtime
            .block_on(pipeline.apply(event))
            .expect("apply transform pipeline")
            .expect("event should not be filtered");
    }
}

#[derive(Debug)]
struct AddTagTransform;

impl Transform for AddTagTransform {
    fn apply(&self, event: &mut Event) -> rustcdc::Result<bool> {
        if let Some(after) = event.after.as_mut().and_then(|value| value.as_object_mut()) {
            after.insert("bench_tag".to_string(), json!("quality"));
        }
        Ok(true)
    }

    fn name(&self) -> &str {
        "add_tag"
    }
}

#[derive(Debug)]
struct NormalizeNameTransform;

impl Transform for NormalizeNameTransform {
    fn apply(&self, event: &mut Event) -> rustcdc::Result<bool> {
        if let Some(after) = event.after.as_mut().and_then(|value| value.as_object_mut())
            && let Some(serde_json::Value::String(name)) = after.get_mut("name")
        {
            name.make_ascii_uppercase();
        }
        Ok(true)
    }

    fn name(&self) -> &str {
        "normalize_name"
    }
}

fn bench_event_json_roundtrip(c: &mut Criterion) {
    let payload = build_event(1);
    c.bench_function("quality_perf/event_json_roundtrip", |b| {
        b.iter(|| {
            let encoded = black_box(&payload).to_json().expect("serialize event");
            Event::from_json(&encoded).expect("deserialize event")
        })
    });
}

fn bench_transform_pipeline(c: &mut Criterion) {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");

    let pipeline = build_transform_pipeline();

    c.bench_function("quality_perf/transform_pipeline_two_stages", |b| {
        b.iter(|| {
            let event = build_event(black_box(100));
            runtime
                .block_on(pipeline.apply(event))
                .expect("apply transform pipeline")
        })
    });
}

fn bench_stream_1k_events(c: &mut Criterion) {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");
    let mut pipeline = build_transform_pipeline();

    let mut group = c.benchmark_group("quality_perf/stream_events");
    group.throughput(Throughput::Elements(1_000));
    group.bench_function("stream_1k_events", |b| {
        b.iter(|| run_pipeline_batch(&runtime, &mut pipeline, black_box(1_000)))
    });
    group.finish();
}

fn bench_quality_gate_targets(c: &mut Criterion) {
    let mut group = c.benchmark_group("quality_perf/quality_gates");
    // Use the same sampling parameters as the main benchmark suite so that
    // per-measurement confidence intervals are tight enough to support the
    // ±5 % regression gate. The former values (20 samples / 5 s) produced
    // wide intervals that caused spurious CI failures from machine-load drift.
    group.sample_size(30);
    group.measurement_time(std::time::Duration::from_secs(8));

    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");
    let mut pipeline = build_transform_pipeline();
    group.bench_function("stream_1k_events_target", |b| {
        b.iter(|| run_pipeline_batch(&runtime, &mut pipeline, 1_000))
    });

    group.finish();
}

fn bench_full_quality_suite(c: &mut Criterion) {
    bench_stream_1k_events(c);
    bench_quality_gate_targets(c);
}

fn bench_utility(c: &mut Criterion) {
    bench_event_json_roundtrip(c);
    bench_transform_pipeline(c);
}

criterion_group!(quality_perf, bench_full_quality_suite, bench_utility);
criterion_main!(quality_perf);
