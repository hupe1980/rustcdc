//! WASM transform integration tests.
//!
//! These tests exercise the full WASM transform pipeline from WAT source
//! through the ABI v2 contract: alloc/dealloc, the `rustcdc_abi_version()` probe,
//! pass-through, event-drop, field mutation, and rejection of invalid ABI
//! modules.  The `wat` crate compiles WAT directly to WASM bytes at test time
//! so no pre-built `.wasm` artifacts are needed.

use std::borrow::Cow;
use std::path::PathBuf;

use rustcdc::core::{Event, Operation, SourceMetadata};
use serde_json::json;
use tempfile::TempDir;

use rustcdc_server::config::schema::{
    TransformRuleConfig, TransformRuntimeConfig, TransformRuntimeMode, WasmTransformConfig,
};
use rustcdc_server::pipeline::transform::TransformPipeline;

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

fn sample_event() -> Event {
    Event::builder("orders", Operation::Insert)
        .after(json!({
            "id": 1,
            "name": "alice",
            "amount": 99.50
        }))
        .source(SourceMetadata::new("postgres", "0/1", 1_000_000))
        .ts(1_000_001)
        .schema("public")
        .primary_key(["id"])
        .build()
}

/// Compile WAT source to a `.wasm` file and return its path.
fn compile_wasm(dir: &TempDir, name: &str, wat: &str) -> PathBuf {
    let bytes = wat::parse_str(wat).expect("valid WAT source");
    let path = dir.path().join(name);
    std::fs::write(&path, bytes).expect("write wasm");
    path
}

/// Passthrough WAT: copies input to output offset 65536 using a byte loop.
fn passthrough_wat(memory_pages: u32) -> String {
    format!(
        r#"(module
          (memory (export "memory") {memory_pages} {memory_pages})
          (global $heap (mut i32) (i32.const 8))
          (func (export "alloc") (param $size i32) (result i32)
            (local $ptr i32)
            global.get $heap
            local.tee $ptr
            local.get $size
            i32.add
            global.set $heap
            local.get $ptr)
          (func (export "dealloc") (param i32) (param i32))
          (func (export "rustcdc_abi_version") (result i32) i32.const 2)
          (func $copy_bytes (param $dst i32) (param $src i32) (param $n i32)
            (local $i i32)
            i32.const 0
            local.set $i
            (block $brk
              (loop $lp
                local.get $i
                local.get $n
                i32.ge_u
                br_if $brk
                local.get $dst
                local.get $i
                i32.add
                local.get $src
                local.get $i
                i32.add
                i32.load8_u
                i32.store8
                local.get $i
                i32.const 1
                i32.add
                local.set $i
                br $lp)))
          (func (export "transform") (param $ptr i32) (param $len i32) (result i64)
            i32.const 65536
            local.get $ptr
            local.get $len
            call $copy_bytes
            i32.const 65536
            i64.extend_i32_u
            i64.const 32
            i64.shl
            local.get $len
            i64.extend_i32_u
            i64.or))"#
    )
}

fn drop_wat() -> &'static str {
    r#"(module
          (memory (export "memory") 1 1)
          (global $heap (mut i32) (i32.const 8))
          (func (export "alloc") (param $size i32) (result i32)
            (local $ptr i32)
            global.get $heap
            local.tee $ptr
            local.get $size
            i32.add
            global.set $heap
            local.get $ptr)
          (func (export "dealloc") (param i32) (param i32))
          (func (export "rustcdc_abi_version") (result i32) i32.const 2)
          (func (export "transform") (param i32) (param i32) (result i64)
            i64.const 0))"#
}

fn wasm_cfg(path: PathBuf) -> TransformRuntimeConfig {
    TransformRuntimeConfig {
        mode: TransformRuntimeMode::Wasm,
        wasm: WasmTransformConfig {
            module_path: Some(path),
            max_memory_bytes: 256 * 1024,
            max_event_bytes: 64 * 1024,
            instance_pool_size: 2,
            ..WasmTransformConfig::default()
        },
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Pass-through
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn wasm_passthrough_preserves_all_event_fields() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = compile_wasm(&dir, "passthrough.wasm", &passthrough_wat(2));

    let pipeline =
        TransformPipeline::from_config(wasm_cfg(path), vec![]).expect("pipeline from config");

    let event = sample_event();
    let output = pipeline
        .apply(&event)
        .await
        .expect("apply")
        .expect("event not dropped");

    assert_eq!(output.table, event.table);
    assert_eq!(output.schema, event.schema);
    assert_eq!(output.ts, event.ts);
    assert_eq!(output.after, event.after);
    assert_eq!(output.op, event.op);
}

// ─────────────────────────────────────────────────────────────────────────────
// Event drop (return 0)
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn wasm_drop_transform_returns_none() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = compile_wasm(&dir, "drop.wasm", drop_wat());

    let pipeline = TransformPipeline::from_config(wasm_cfg(path), vec![]).expect("pipeline");

    let arrived = sample_event();
    let result = pipeline.apply(&arrived).await.expect("apply");
    assert!(result.is_none(), "drop transform must return None");
}

// ─────────────────────────────────────────────────────────────────────────────
// Field mutation (table rename via JSON manipulation in WASM)
// ─────────────────────────────────────────────────────────────────────────────

/// A module carrying a **data segment** must load.
///
/// wasmtime evaluates the store's epoch deadline while initialising data segments, and a fresh
/// `Store` starts at deadline `0`, so arming the deadline after `linker.instantiate(..)` rejects
/// every module a real Rust, AssemblyScript or TinyGo build produces with `wasm trap: interrupt`.
/// The other WAT fixtures carry no data segment and would not notice.
#[tokio::test]
async fn wasm_transform_can_mutate_event_table_name() {
    // This test uses a Rust-like approach: compile a WAT module that reads the
    // incoming JSON, replaces the table field value, and writes new JSON.
    // Rather than implementing a full JSON parser in WAT (which would be
    // hundreds of lines), we pre-write a known replacement JSON into the module
    // data section and return it unconditionally — the test verifies that a
    // WASM module can return _different_ content from its input.
    let dir = tempfile::tempdir().expect("tempdir");

    // Build a replacement event with the table renamed to "renamed_orders".
    let mut replacement_event = sample_event();
    replacement_event.table = "renamed_orders".to_string();
    let replacement_json = serde_json::to_vec(&replacement_event).expect("serialize");
    let json_len = replacement_json.len();

    // Encode as a WAT data segment that we load into memory at offset 65536.
    // The transform function ignores the input and returns this fixed payload.
    let data_hex: String = replacement_json
        .iter()
        .map(|b| format!("\\{b:02x}"))
        .collect();

    let wat_src = format!(
        r#"(module
          (memory (export "memory") 2 2)
          (data (i32.const 65536) "{data_hex}")
          (global $heap (mut i32) (i32.const 8))
          (func (export "alloc") (param $size i32) (result i32)
            (local $ptr i32)
            global.get $heap
            local.tee $ptr
            local.get $size
            i32.add
            global.set $heap
            local.get $ptr)
          (func (export "dealloc") (param i32) (param i32))
          (func (export "rustcdc_abi_version") (result i32) i32.const 2)
          (func (export "transform") (param i32) (param i32) (result i64)
            i32.const 65536
            i64.extend_i32_u
            i64.const 32
            i64.shl
            i64.const {json_len}
            i64.or))"#
    );

    let path = compile_wasm(&dir, "mutate.wasm", &wat_src);

    let pipeline = TransformPipeline::from_config(wasm_cfg(path), vec![]).expect("pipeline");

    let arrived = sample_event();
    let output = pipeline
        .apply(&arrived)
        .await
        .expect("apply")
        .expect("event not dropped");

    assert_eq!(
        output.table, "renamed_orders",
        "WASM transform must be able to rename the event table"
    );
}

/// The instance **pool** must also accept data-segment modules: every slot is instantiated on its
/// own, so this drives several concurrently.
#[tokio::test]
async fn wasm_pool_slots_accept_a_data_segment_module() {
    let dir = tempfile::tempdir().expect("tempdir");
    let module_path = compile_wasm(
        &dir,
        "pool_data.wasm",
        r#"
        (module
          (memory (export "memory") 2 2)
          (data (i32.const 1024) "rodata-like-any-real-toolchain-emits")
          (global $heap (mut i32) (i32.const 8))
          (func (export "alloc") (param $size i32) (result i32)
            (local $ptr i32)
            global.get $heap
            local.tee $ptr
            local.get $size
            i32.add
            global.set $heap
            local.get $ptr)
          (func (export "dealloc") (param i32) (param i32))
          (func (export "rustcdc_abi_version") (result i32) i32.const 2)
          (func (export "transform") (param $ptr i32) (param $len i32) (result i64)
            i32.const 65536
            local.get $ptr
            local.get $len
            memory.copy
            i32.const 65536
            i64.extend_i32_u
            i64.const 32
            i64.shl
            local.get $len
            i64.extend_i32_u
            i64.or))
        "#,
    );

    let mut cfg = wasm_cfg(module_path);
    cfg.wasm.instance_pool_size = 4;
    let pipeline = TransformPipeline::from_config(cfg, vec![]).expect("pool must instantiate");

    for i in 0..20u64 {
        let mut event = sample_event();
        event.ts += i;
        let out = pipeline.apply(&event).await.expect("apply").expect("kept");
        assert_eq!(out.after, event.after);
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// ABI validation — rejects modules without alloc/dealloc
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn wasm_pipeline_rejects_module_missing_alloc_export() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = compile_wasm(
        &dir,
        "no_alloc.wasm",
        r#"(module
          (memory (export "memory") 1 1)
          (func (export "transform") (param i32) (param i32) (result i64)
            i64.const 0))"#,
    );

    let err = TransformPipeline::from_config(wasm_cfg(path), vec![])
        .expect_err("must reject missing alloc");
    assert!(
        err.to_string().contains("alloc"),
        "error must mention missing 'alloc': {err}"
    );
}

#[tokio::test]
async fn wasm_pipeline_rejects_module_missing_dealloc_export() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = compile_wasm(
        &dir,
        "no_dealloc.wasm",
        r#"(module
          (memory (export "memory") 1 1)
          (func (export "alloc") (param i32) (result i32) i32.const 8)
          (func (export "transform") (param i32) (param i32) (result i64)
            i64.const 0))"#,
    );

    let err = TransformPipeline::from_config(wasm_cfg(path), vec![])
        .expect_err("must reject missing dealloc");
    assert!(
        err.to_string().contains("dealloc"),
        "error must mention missing 'dealloc': {err}"
    );
}

#[tokio::test]
async fn wasm_pipeline_rejects_module_missing_rustcdc_abi_version() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = compile_wasm(
        &dir,
        "no_abi_version.wasm",
        r#"(module
          (memory (export "memory") 1 1)
          (global $heap (mut i32) (i32.const 8))
          (func (export "alloc") (param $size i32) (result i32)
            (local $ptr i32)
            global.get $heap
            local.tee $ptr
            local.get $size
            i32.add
            global.set $heap
            local.get $ptr)
          (func (export "dealloc") (param i32) (param i32))
          (func (export "transform") (param i32) (param i32) (result i64)
            i64.const 0))"#,
    );

    let err = TransformPipeline::from_config(wasm_cfg(path), vec![])
        .expect_err("must reject missing rustcdc_abi_version");
    assert!(
        err.to_string().contains("rustcdc_abi_version"),
        "error must mention missing 'rustcdc_abi_version': {err}"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// ABI version mismatch rejection
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn wasm_pipeline_rejects_wrong_abi_version() {
    let dir = tempfile::tempdir().expect("tempdir");
    // Report ABI version 99 — host requires version 2.
    let path = compile_wasm(
        &dir,
        "wrong_abi.wasm",
        r#"(module
          (memory (export "memory") 1 1)
          (global $heap (mut i32) (i32.const 8))
          (func (export "alloc") (param $size i32) (result i32)
            (local $ptr i32)
            global.get $heap
            local.tee $ptr
            local.get $size
            i32.add
            global.set $heap
            local.get $ptr)
          (func (export "dealloc") (param i32) (param i32))
          (func (export "rustcdc_abi_version") (result i32) i32.const 99)
          (func (export "transform") (param i32) (param i32) (result i64) i64.const 0))"#,
    );

    let err = TransformPipeline::from_config(wasm_cfg(path), vec![])
        .expect_err("must reject ABI version mismatch");
    assert!(
        err.to_string().contains("ABI version"),
        "error must mention ABI version: {err}"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Concurrent pool invocations
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn wasm_pool_handles_concurrent_invocations() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = compile_wasm(&dir, "pool.wasm", &passthrough_wat(2));

    let cfg = TransformRuntimeConfig {
        mode: TransformRuntimeMode::Wasm,
        wasm: WasmTransformConfig {
            module_path: Some(path),
            max_memory_bytes: 256 * 1024,
            max_event_bytes: 64 * 1024,
            instance_pool_size: 4,
            ..WasmTransformConfig::default()
        },
    };

    let pipeline =
        std::sync::Arc::new(TransformPipeline::from_config(cfg, vec![]).expect("pipeline"));

    let handles: Vec<_> = (0..20)
        .map(|i| {
            let p = std::sync::Arc::clone(&pipeline);
            // ts must stay non-zero: the pipeline validates the envelope after
            // every WASM transform, and `ts == 0` violates the event contract.
            let mut event = sample_event();
            event.ts = i + 1;
            tokio::spawn(async move { p.apply(&event).await.map(|kept| kept.map(Cow::into_owned)) })
        })
        .collect();

    for handle in handles {
        let result = handle.await.expect("task panicked");
        let event = result.expect("apply error").expect("event dropped");
        assert_eq!(event.table, "orders");
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Native pipeline with transform rules
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn native_pipeline_filter_rule_drops_delete_events() {
    use rustcdc_server::config::schema::{TransformActionConfig, TransformWhenConfig};

    // Rule: for ALL events, keep only inserts/updates — drops deletes.
    let rules = vec![TransformRuleConfig {
        name: "drop_deletes".to_string(),
        when: TransformWhenConfig::default(), // matches all events
        actions: vec![TransformActionConfig::Filter {
            include_tables: vec![],                                        // all tables
            include_schemas: vec![],                                       // all schemas
            include_ops: vec!["insert".to_string(), "update".to_string()], // only keep these
            exclude_ops: Vec::new(),
        }],
    }];

    let cfg = TransformRuntimeConfig {
        mode: TransformRuntimeMode::Native,
        wasm: WasmTransformConfig::default(),
    };

    let pipeline = TransformPipeline::from_config(cfg, rules).expect("pipeline");

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();

    // Delete event must be dropped (not in include_ops).
    let mut delete_event = sample_event();
    delete_event.op = Operation::Delete;
    let dropped = rt.block_on(pipeline.apply(&delete_event)).expect("apply");
    assert!(dropped.is_none(), "filter rule must drop delete event");

    // Insert event must pass through.
    let arrived = sample_event();
    let kept = rt
        .block_on(pipeline.apply(&arrived))
        .expect("apply")
        .expect("insert should be kept");
    assert_eq!(kept.table, "orders");
}

// ─────────────────────────────────────────────────────────────────────────────
// Limits, and what one bad event leaves behind
// ─────────────────────────────────────────────────────────────────────────────

/// A module whose `transform` body is `body`, over a bump allocator that never frees.
fn module_wat(pages: u32, extra: &str, body: &str) -> String {
    format!(
        r#"(module
          (memory (export "memory") {pages})
          (global $heap (mut i32) (i32.const 8))
          {extra}
          (func (export "alloc") (param $size i32) (result i32)
            (local $ptr i32)
            global.get $heap
            local.tee $ptr
            local.get $size
            i32.add
            global.set $heap
            local.get $ptr)
          (func (export "dealloc") (param i32) (param i32))
          (func (export "rustcdc_abi_version") (result i32) i32.const 2)
          (func (export "transform") (param $ptr i32) (param $len i32) (result i64)
            {body}))"#
    )
}

/// Returns its input in place.
const ECHO: &str = "(i64.or (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32)) \
                    (i64.extend_i32_u (local.get $len)))";

fn defaults(path: PathBuf) -> TransformRuntimeConfig {
    TransformRuntimeConfig {
        mode: TransformRuntimeMode::Wasm,
        wasm: WasmTransformConfig {
            module_path: Some(path),
            // Another test here keeps every core busy, which can outlast the default limit.
            timeout_ms: 10_000,
            ..WasmTransformConfig::default()
        },
    }
}

/// `rustc --target wasm32-unknown-unknown` declares 17 pages for the smallest module: a
/// 1 MiB shadow stack and a page of data.
#[tokio::test]
async fn a_default_built_rust_module_loads_under_the_default_limits() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = compile_wasm(&dir, "m.wasm", &module_wat(17, "", ECHO));
    let pipeline = TransformPipeline::from_config(defaults(path), vec![]).expect("loads");
    let arrived = sample_event();
    let out = pipeline.apply(&arrived).await.expect("apply");
    assert_eq!(out.expect("kept").after, sample_event().after);
}

/// The event limit is its own setting, and names itself when it refuses.
#[tokio::test]
async fn an_event_over_max_event_bytes_is_refused_before_the_guest_runs() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = compile_wasm(&dir, "m.wasm", &module_wat(17, "", ECHO));
    let mut cfg = defaults(path);
    cfg.wasm.max_event_bytes = 1024;
    let pipeline = TransformPipeline::from_config(cfg, vec![]).expect("loads");
    let mut event = sample_event();
    event.after = Some(json!({"id": 1, "blob": "x".repeat(2048)}));
    let error = pipeline.apply(&event).await.expect_err("too large");
    assert!(error.to_string().contains("max_event_bytes"), "{error}");
}

/// The guest marks itself broken before it traps, as a poisoned lock or a half-finished
/// allocation would leave it. A healthy event after it must not meet that state.
#[tokio::test]
async fn a_trap_does_not_leave_a_broken_guest_for_the_next_event() {
    let dir = tempfile::tempdir().expect("tempdir");
    let body = format!(
        "(if (global.get $broken) (then unreachable))
         (if (i32.gt_u (local.get $len) (i32.const 2000))
           (then (global.set $broken (i32.const 1)) unreachable))
         {ECHO}"
    );
    let wat = module_wat(17, "(global $broken (mut i32) (i32.const 0))", &body);
    let path = compile_wasm(&dir, "m.wasm", &wat);
    let pipeline = TransformPipeline::from_config(defaults(path), vec![]).expect("loads");

    let mut poison = sample_event();
    poison.after = Some(json!({"id": 1, "blob": "x".repeat(4000)}));
    pipeline.apply(&poison).await.expect_err("the guest traps");
    pipeline
        .apply(&sample_event())
        .await
        .expect("a healthy event after a trap")
        .expect("kept");
}

/// A guest that never frees runs out of its own memory; that costs one event, not every
/// event after it.
#[tokio::test]
async fn a_guest_that_exhausts_its_memory_recovers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = compile_wasm(&dir, "m.wasm", &module_wat(17, "", ECHO));
    let pipeline = TransformPipeline::from_config(defaults(path), vec![]).expect("loads");
    let mut event = sample_event();
    event.after = Some(json!({"id": 1, "blob": "x".repeat(300_000)}));
    let mut failures = 0;
    for _ in 0..20 {
        failures += u32::from(pipeline.apply(&event).await.is_err());
    }
    // Three such events fit in 17 pages, so every fourth meets a full guest.
    assert!((1..=5).contains(&failures), "{failures} of 20 failed");
}

/// Tables and further memories live outside linear memory, so the memory limit alone does
/// not bound them.
#[tokio::test]
async fn a_guest_cannot_allocate_around_the_memory_limit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let grows_table = module_wat(
        17,
        "(table $t 0 funcref)",
        "(if (i32.ne (table.grow $t (ref.null func) (i32.const 10000000)) (i32.const -1))
           (then unreachable))
         i64.const 0",
    );
    let path = compile_wasm(&dir, "table.wasm", &grows_table);
    let pipeline = TransformPipeline::from_config(defaults(path), vec![]).expect("loads");
    let arrived = sample_event();
    let out = pipeline.apply(&arrived).await;
    assert!(out.expect("table.grow is refused, not granted").is_none());

    let path = compile_wasm(
        &dir,
        "memories.wasm",
        &module_wat(17, "(memory 100) (memory 100)", "i64.const 0"),
    );
    TransformPipeline::from_config(defaults(path), vec![])
        .expect_err("a module may define one memory");

    // `start` runs while the module loads.
    let grows_at_start = module_wat(
        17,
        "(func $s (if (i32.ne (memory.grow (i32.const 1000)) (i32.const -1)) (then unreachable)))
         (start $s)",
        "i64.const 0",
    );
    let path = compile_wasm(&dir, "start.wasm", &grows_at_start);
    TransformPipeline::from_config(defaults(path), vec![])
        .expect("the start function meets the same limit as every later call");
}

/// Runs on its own thread so that a guest that is never interrupted fails the test instead
/// of hanging it.
#[test]
fn an_endless_guest_times_out_on_a_current_thread_runtime() {
    let (done, waited) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = compile_wasm(
            &dir,
            "spin.wasm",
            &module_wat(17, "", "(loop $l (br $l)) i64.const 0"),
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let error = runtime.block_on(async {
            let mut cfg = defaults(path);
            cfg.wasm.timeout_ms = 200;
            let pipeline = TransformPipeline::from_config(cfg, vec![]).expect("loads");
            pipeline.apply(&sample_event()).await.expect_err("timeout")
        });
        let _ = done.send(error);
    });
    let error = waited
        .recv_timeout(std::time::Duration::from_secs(20))
        .expect("the guest was never interrupted");
    assert!(
        matches!(error, rustcdc::Error::TimeoutError(_)),
        "an interrupted guest is a timeout: {error:?}"
    );
}

#[tokio::test]
async fn an_output_length_beyond_guest_memory_is_an_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = compile_wasm(
        &dir,
        "m.wasm",
        &module_wat(
            17,
            "",
            "i64.const 0x0000000800000000 i64.const 0x7fffffff i64.or",
        ),
    );
    let pipeline = TransformPipeline::from_config(defaults(path), vec![]).expect("loads");
    pipeline
        .apply(&sample_event())
        .await
        .expect_err("out of bounds");
}

#[tokio::test]
async fn a_fuel_yield_interval_is_usable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = compile_wasm(&dir, "m.wasm", &module_wat(17, "", ECHO));
    let mut cfg = defaults(path);
    cfg.wasm.fuel_yield_interval = Some(10_000);
    let pipeline = TransformPipeline::from_config(cfg, vec![]).expect("loads");
    let arrived = sample_event();
    let out = pipeline.apply(&arrived).await.expect("apply");
    assert_eq!(out.expect("kept").after, sample_event().after);
}

/// The delivery loop is one task, so it has to keep the whole pool busy by itself: a batch
/// delivered through it runs as many guests at once as there are instances.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_keeps_every_instance_of_the_pool_busy() {
    let dir = tempfile::tempdir().expect("tempdir");
    let body = format!(
        "(local $i i32)
         (loop $l
           (i32.store (i32.const 0) (i32.add (i32.load (i32.const 0)) (local.get $i)))
           (br_if $l (i32.lt_u
             (local.tee $i (i32.add (local.get $i) (i32.const 1))) (i32.const 40000000))))
         {ECHO}"
    );
    let path = compile_wasm(&dir, "spin.wasm", &module_wat(17, "", &body));
    let mut cfg = defaults(path);
    cfg.wasm.instance_pool_size = 4;
    cfg.wasm.timeout_ms = 30_000;
    let pipeline = TransformPipeline::from_config(cfg, vec![]).expect("loads");
    let binding = rustcdc_server::sink::build_binding(
        &rustcdc_server::config::schema::SinkConfig::Stdout(Default::default()),
        &rustcdc_server::sink::SinkBuildContext::new(1 << 20),
    )
    .await
    .expect("stdout binding");
    let mut router = rustcdc_server::pipeline::router::single(binding);
    let events = vec![sample_event(); 8];
    let stats = rustcdc_server::runtime::batch::process_batch_events(
        &mut router,
        &events,
        &pipeline,
        30_000,
        30_000,
        None,
    )
    .await;
    stats.expect("delivered");
    let peak = pipeline
        .wasm_metrics()
        .expect("wasm mode")
        .instance_pool_peak_in_use;
    assert_eq!(peak, 4, "guests at once");
}
