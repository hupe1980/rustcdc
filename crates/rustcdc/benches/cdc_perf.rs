use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use rustcdc::transform::{Transform, TransformPipeline};
use rustcdc::{Event, Operation, SourceMetadata, WasmConfig, WasmRuntime};
use serde_json::json;
use std::hint::black_box;
use std::sync::Arc;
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
        let transformed = runtime
            .block_on(pipeline.apply(event))
            .expect("apply transform pipeline");
        assert!(transformed.is_some(), "event should not be filtered");
    }
}

#[derive(Debug)]
struct AddTagTransform;

impl Transform for AddTagTransform {
    fn apply(&self, event: &mut Event) -> rustcdc::Result<bool> {
        if let Some(after) = event.after.as_mut().and_then(|value| value.as_object_mut()) {
            after.insert("bench_tag".to_string(), json!("benchmark"));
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
        if let Some(name) = event
            .after
            .as_mut()
            .and_then(|value| value.as_object_mut())
            .and_then(|row| row.get_mut("name"))
            .and_then(|value| value.as_str().map(ToOwned::to_owned))
            && let Some(after) = event.after.as_mut().and_then(|value| value.as_object_mut())
        {
            after.insert("name".to_string(), json!(name.to_ascii_uppercase()));
        }
        Ok(true)
    }

    fn name(&self) -> &str {
        "normalize_name"
    }
}

fn bench_event_json_roundtrip(c: &mut Criterion) {
    let payload = build_event(1);
    c.bench_function("cdc_perf/event_json_roundtrip", |b| {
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

    c.bench_function("cdc_perf/transform_pipeline_two_stages", |b| {
        b.iter(|| {
            let event = build_event(black_box(100));
            let transformed = runtime
                .block_on(pipeline.apply(event))
                .expect("apply transform pipeline");
            black_box(transformed)
        })
    });

    // The shape the runtime actually drives. `apply_transforms` runs a whole delivery
    // through each stage in turn rather than each event through the whole pipeline.
    //
    // Both variants construct their events outside the timed region and process the same count,
    // so the difference between them is the transform path.
    let batch_size = 1_000_u64;
    let mut group = c.benchmark_group("cdc_perf/transform_pipeline_batch");
    group.throughput(Throughput::Elements(batch_size));

    group.bench_function("batched_1k_events", |b| {
        b.iter_batched(
            || (1..=batch_size).map(build_event).collect::<Vec<Event>>(),
            |mut events| {
                runtime
                    .block_on(pipeline.apply_batch(&mut events))
                    .expect("apply transform batch");
                black_box(events)
            },
            criterion::BatchSize::SmallInput,
        )
    });

    group.bench_function("per_event_1k_events", |b| {
        b.iter_batched(
            || (1..=batch_size).map(build_event).collect::<Vec<Event>>(),
            |events| {
                let kept: Vec<Event> = events
                    .into_iter()
                    .filter_map(|event| {
                        runtime
                            .block_on(pipeline.apply(event))
                            .expect("apply transform pipeline")
                    })
                    .collect();
                black_box(kept)
            },
            criterion::BatchSize::SmallInput,
        )
    });
    group.finish();
}

fn bench_stream_1k_events(c: &mut Criterion) {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");
    let mut pipeline = build_transform_pipeline();

    let mut group = c.benchmark_group("cdc_perf/stream_events");
    group.throughput(Throughput::Elements(1_000));
    group.bench_function("stream_1k_events", |b| {
        b.iter(|| run_pipeline_batch(&runtime, &mut pipeline, black_box(1_000)))
    });
    group.finish();
}

fn bench_event_buffering(c: &mut Criterion) {
    use std::collections::VecDeque;

    c.bench_function("cdc_perf/event_buffer_push_pop_1k", |b| {
        b.iter(|| {
            let mut buffered = VecDeque::with_capacity(1_000);
            for idx in 1..=1_000_u64 {
                buffered.push_back(build_event(idx));
            }

            let mut delivered = Vec::with_capacity(buffered.len());
            while let Some(event) = buffered.pop_front() {
                delivered.push(event);
            }

            black_box(delivered)
        })
    });
}

fn bench_partial_redelivery_clone_guardrails(c: &mut Criterion) {
    let events: Arc<[Event]> = Arc::from((1..=5_000_u64).map(build_event).collect::<Vec<_>>());

    let mut group = c.benchmark_group("cdc_perf/partial_redelivery_guardrails");
    group.throughput(Throughput::Elements(5_000));

    group.bench_function("shared_backing_slice_view", |b| {
        b.iter(|| {
            let mut total_rows = 0usize;
            for prefix in 0..1_000_usize {
                let view = &events[prefix..];
                total_rows = total_rows.saturating_add(view.len());
            }
            black_box(total_rows)
        })
    });

    group.bench_function("clone_slice_baseline", |b| {
        b.iter(|| {
            let mut total_rows = 0usize;
            for prefix in 0..1_000_usize {
                let cloned = events[prefix..].to_vec();
                total_rows = total_rows.saturating_add(cloned.len());
            }
            black_box(total_rows)
        })
    });

    group.finish();
}

fn bench_quality_gate_targets(c: &mut Criterion) {
    let mut group = c.benchmark_group("cdc_perf/quality_gates");
    group.sample_size(10);
    group.measurement_time(std::time::Duration::from_secs(3));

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
    bench_event_buffering(c);
    bench_partial_redelivery_clone_guardrails(c);
    bench_quality_gate_targets(c);
}

fn bench_utility(c: &mut Criterion) {
    bench_event_json_roundtrip(c);
    bench_transform_pipeline(c);
}

/// Compile a WAT text fixture to an in-memory WASM module bytes.
fn compile_wat(name: &str) -> Vec<u8> {
    let wat_path = std::path::Path::new("fixtures/wasm").join(name);
    let wat_src = std::fs::read_to_string(&wat_path)
        .unwrap_or_else(|_| panic!("read wat fixture: {}", wat_path.display()));
    wat::parse_str(&wat_src).expect("compile wat fixture")
}

/// Write WASM bytes to a tempfile and return the path.
/// The file must outlive the benchmark; callers keep it alive via a named binding.
fn wasm_tempfile(wasm: &[u8]) -> tempfile::NamedTempFile {
    let file = tempfile::Builder::new()
        .suffix(".wasm")
        .tempfile()
        .expect("create temp wasm file");
    std::fs::write(file.path(), wasm).expect("write wasm fixture");
    file
}

/// Benchmark the WASM pass-through transform (event in → same event out).
/// Documents per-invocation overhead against the <1ms target in site/content/docs/wasm-transform-sdk.md.
fn bench_wasm_transform_pass_through(c: &mut Criterion) {
    let wasm_bytes = compile_wat("pass_through.wat");
    let wasm_file = wasm_tempfile(&wasm_bytes);

    let rt = Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");

    let runtime = wasm_runtime(wasm_file.path());

    let event = build_event(1);

    let mut group = c.benchmark_group("cdc_perf/wasm_transform");
    group.throughput(Throughput::Elements(1));
    group.bench_function("pass_through_single_event", |b| {
        b.iter(|| {
            rt.block_on(runtime.transform(black_box(&event)))
                .expect("wasm transform")
        })
    });

    // 100-event batch: measures per-batch overhead and wasmtime epoch reset amortisation.
    let events: Vec<Event> = (1..=100).map(build_event).collect();
    group.throughput(Throughput::Elements(100));
    group.bench_function("pass_through_100_events", |b| {
        b.iter(|| {
            for e in black_box(&events) {
                rt.block_on(runtime.transform(e)).expect("wasm transform");
            }
        })
    });

    group.finish();
    // Keep the tempfile alive until after the benchmark.
    let _ = wasm_file;
}

/// These measure what a call costs, not where the budget ends. The budget is elapsed time,
/// so on a busy machine a guest the scheduler parks for 50 ms would end the whole run.
fn wasm_runtime(module: &std::path::Path) -> WasmRuntime {
    WasmRuntime::new_with_config(WasmConfig {
        module_path: module.to_path_buf(),
        timeout_ms: 60_000,
        ..WasmConfig::default()
    })
    .expect("create wasm runtime")
}

/// Benchmark the WASM filter-all transform (every event is dropped).
/// Measures the fast-path overhead of a WASM transform that returns None.
fn bench_wasm_transform_filter_all(c: &mut Criterion) {
    let wasm_bytes = compile_wat("filter_out_all.wat");
    let wasm_file = wasm_tempfile(&wasm_bytes);

    let rt = Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");

    let runtime = wasm_runtime(wasm_file.path());

    let event = build_event(1);

    c.bench_function("cdc_perf/wasm_filter_all_single_event", |b| {
        b.iter(|| {
            rt.block_on(runtime.transform(black_box(&event)))
                .expect("wasm transform filter")
        })
    });

    let _ = wasm_file;
}

fn bench_wasm_suite(c: &mut Criterion) {
    bench_wasm_transform_pass_through(c);
    bench_wasm_transform_filter_all(c);
}

criterion_group!(
    cdc_perf,
    bench_full_quality_suite,
    bench_utility,
    bench_wasm_suite
);
criterion_main!(cdc_perf);
