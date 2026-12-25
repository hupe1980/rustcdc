+++
title = "WASM transform SDK"
description = "The contract between rustcdc and a WebAssembly transform: imports, exports, the packed return value, memory ownership, limits, errors and ABI versions."
weight = 70
+++

A rustcdc WASM transform is a WebAssembly module that receives each event as JSON and returns a rewritten
event, or `0` to drop it. This page is the ABI contract. The [WASM transforms guide](@/docs/transforms.md)
walks through writing a module, and the
[conformance contract](@/docs/wasm-conformance-contract.md) is the checklist.

## What may a module import?

Only these functions of module `env`. The host accepts the calls and ignores them; `get_metric` returns 0.

- `log(level: i32, ptr: i32, len: i32)`
- `get_metric(ptr: i32) -> i64`
- `record_metric(ptr: i32, value: i64)`

Any other import, WASI included, fails the load.

## What must a module export?

| Export | Contract |
|---|---|
| `memory` | One linear memory |
| `rustcdc_abi_version() -> i32` | Returns `2` |
| `alloc(size: i32) -> i32` | Never returns 0 |
| `dealloc(ptr: i32, size: i32)` | Releases `[ptr .. ptr+size)` |
| `transform(event_ptr: i32, event_len: i32) -> i64` | See below |
| `init(config_ptr: i32, config_len: i32) -> i32`, optional | Called once per instance before its first event. Gets a JSON object with `timeout_ms`, `max_memory_bytes`, `max_event_bytes` and `memory_limit_mb`. Anything but `0` fails the load |
| `shutdown() -> i32`, optional | Called on every idle instance when the host stops the transform |

A missing export or another ABI version fails the load.

## What does `transform` return?

| Value | Meaning |
|---|---|
| `0` | Drop the event |
| `(out_ptr << 32) \| out_len` | The transformed event, as `Event` JSON. Both parts must be greater than 0 |

## Who allocates and frees memory?

The guest allocates, and the host decides when to free:

1. Host calls `alloc(event_len)` and writes the event there.
2. Host calls `transform(input_ptr, event_len)`.
3. Host calls `dealloc(input_ptr, event_len)`.
4. If the result is not 0, host reads the output and calls `dealloc(out_ptr, out_len)`.

The output must therefore not share the input's allocation.

## Which limits does the sandbox enforce?

| Limit | `WasmConfig` field | Default | When exceeded |
|---|---|---|---|
| Elapsed time per call | `timeout_ms` | 50 ms | `Error::TimeoutError`. Waiting for a free instance does not count |
| Linear memory per instance | `max_memory_bytes` | 16 MiB (8 MiB in the server) | Growth fails inside the guest. A module that needs more to start fails the load |
| Input JSON | `max_event_bytes` | 1 MiB | The event is refused before the call |
| Tables | | 4, of 100,000 elements each | The load fails |

There is no file, network or clock access. A trap, a bad pointer or undecodable output is an
`Error::TransformError`. After any failed call the instance is replaced by a new one with fresh memory and a
new `init`, so keep no state between events.

The guest holds the input, the parsed event and the output at once: keep `max_event_bytes` well below
`max_memory_bytes`. `fuel_async_yield_interval` (off by default) lets a CPU-bound guest yield to the async
executor about every *n* instructions; the time limit holds either way.

The benchmark `bench_wasm_transform_pass_through` targets less than 1 ms per event for a pass-through module.
Throughput, and the overhead against a native transform, are not measured.

## How do I run a module from Rust?

Add `WasmTransform` to the runtime with `add_async_transform`, or call `WasmRuntime` yourself (feature
`wasm`). `WasmRuntime::transform` takes `&self`: up to `instance_pool_size` calls run at once, each in its own
task.

```rust
# #[cfg(feature = "wasm")]
# async fn example(events: Vec<rustcdc::Event>) -> rustcdc::Result<()> {
use std::sync::Arc;
use rustcdc::{WasmConfig, WasmRuntime};

let runtime = Arc::new(WasmRuntime::new_with_config(WasmConfig {
    module_path: "transform.wasm".into(),
    instance_pool_size: 4,
    ..WasmConfig::default()
})?);

let mut calls = Vec::new();
for event in events {
    let runtime = Arc::clone(&runtime);
    calls.push(tokio::spawn(async move { runtime.transform(&event).await }));
}
# let _ = calls;
# Ok(())
# }
```

`new_with_config` compiles the module and runs `init` on every instance, so a module that cannot run fails
there with an `Error::ConfigError`. `metrics()` returns counters for calls, errors, dropped events, timeouts
and the pool's peak use. The signatures are on
[docs.rs](https://docs.rs/rustcdc/latest/rustcdc/wasm/index.html).

*Limit:* `WasmTransform` removes the row's [`shape`](@/docs/schema-evolution.md#every-row-carries-its-shape),
because the host cannot see what the module changed.

## A minimal guest in Rust

It shows the exports only: the bump allocator never frees, and `transform` drops every event. A working
module is in the [guide](@/docs/transforms.md#2-writing-a-transform-in-rust). `#[unsafe(no_mangle)]` is the
Rust 2024 spelling; write `#[no_mangle]` in earlier editions.

```rust
use std::sync::atomic::{AtomicI32, Ordering};

static HEAP: AtomicI32 = AtomicI32::new(8); // address 0 is reserved

#[unsafe(no_mangle)]
pub extern "C" fn rustcdc_abi_version() -> i32 { 2 }

#[unsafe(no_mangle)]
pub extern "C" fn alloc(len: i32) -> i32 {
    HEAP.fetch_add(len, Ordering::Relaxed)
}

#[unsafe(no_mangle)]
pub extern "C" fn dealloc(_ptr: i32, _len: i32) {} // no-op for bump allocator

#[unsafe(no_mangle)]
pub extern "C" fn init(_config_ptr: i32, _config_len: i32) -> i32 { 0 }

#[unsafe(no_mangle)]
pub extern "C" fn transform(event_ptr: i32, event_len: i32) -> i64 {
    // 1. Read input bytes from [event_ptr .. event_ptr+event_len).
    // 2. Parse, transform, serialise output.
    // 3. Allocate output buffer via alloc(out_len).
    // 4. Write output bytes into buffer.
    // 5. Return packed: (out_ptr as i64) << 32 | (out_len as i64)
    //    or 0 to drop the event.
    let _ = (event_ptr, event_len);
    0 // drop the event (example: filter everything)
}

#[unsafe(no_mangle)]
pub extern "C" fn shutdown() -> i32 { 0 }
```

## How do I compile it?

Set `crate-type = ["cdylib"]` in the guest's `[lib]` section, then:

```bash
rustup target add wasm32-unknown-unknown
cargo build --release --target wasm32-unknown-unknown
```

## How is the ABI versioned?

The host accepts version **2** only. Another value fails the load:

```text
WASM module reports ABI version 1 but host requires 2. Rebuild the module against the rustcdc WASM ABI documentation.
```

| Rule | Policy |
|---|---|
| When the ABI may break | Only in a minor or major release, never a patch |
| Overlap | A new version is accepted alongside the current one for at least one minor release, and a module on the older one loads with a `WARN` |
| Removal | In the next major release after that overlap |
