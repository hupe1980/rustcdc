+++
title = "WASM transform SDK"
description = "The rustcdc WASM transform ABI: host imports, required guest exports, the packed return value, memory ownership, time and memory limits, and ABI versioning."
weight = 70
+++

A rustcdc WASM transform is a WebAssembly module that exports `memory`, `alloc`, `dealloc`,
`transform` and `rustcdc_abi_version` (returning `2`), receives each event as JSON, and returns
a rewritten event or `0` to drop it. The host runs it sandboxed, with a per-event time budget
(default 50 ms) and a linear-memory ceiling (default 16 MiB). This page is the contract; the
[WASM transforms guide](@/docs/transforms.md) walks through writing one.

## What may a module import?
Only these host functions, all in module `env`:

- `log(level: i32, ptr: i32, len: i32)`
- `get_metric(ptr: i32) -> i64`
- `record_metric(ptr: i32, value: i64)`

Any import outside this set is rejected at load time by static analysis.

## What must a module export?

**Required:**
- `memory`
- `alloc(size: i32) -> i32` — allocate `size` bytes; must never return 0 (address 0 is reserved)
- `dealloc(ptr: i32, size: i32)` — release the region `[ptr .. ptr+size)`
- `transform(event_ptr: i32, event_len: i32) -> i64` — see return semantics below
- `rustcdc_abi_version() -> i32` — must return `2`

**Optional:**
- `init(config_ptr: i32, config_len: i32) -> i32`
- `shutdown() -> i32`

Missing required exports or a wrong `rustcdc_abi_version` return value are hard errors at load time.

## What does `transform` return?

The return value is a packed `i64`:

| Value | Meaning |
|---|---|
| `0` | Drop the event (filter-out). No output memory is allocated. |
| `(out_ptr << 32) \| out_len` | Transformed event. High 32 bits: output pointer. Low 32 bits: output byte length. |

- `out_ptr` must be > 0 (address 0 is reserved).
- `out_len` must be > 0 when a non-zero packed value is returned.
- The bytes at `[out_ptr .. out_ptr+out_len)` must deserialise into canonical `Event` JSON.
- The host calls `dealloc(out_ptr, out_len)` after reading the output.

## Who allocates and frees memory?

1. Host calls `alloc(event_len)` → gets `input_ptr`.
2. Host writes serialised `Event` JSON into `[input_ptr .. input_ptr+event_len)`.
3. Host calls `transform(input_ptr, event_len)` → gets packed `i64`.
4. Host calls `dealloc(input_ptr, event_len)` unconditionally.
5. If packed ≠ 0, host reads output, then calls `dealloc(out_ptr, out_len)`.

## Which limits does the sandbox enforce?

- No WASI, no file or network access. Static import scanning rejects any import outside the
  three `env.*` functions above.
- Event format in both directions: canonical `Event` JSON.
- Time: `WasmConfig.timeout_ms` per invocation, default 50 ms. Exceeding it returns
  `Error::TimeoutError` and counts in `timeout_total`.
- Memory: `WasmConfig.memory_limit_mb` per instance, default 16 MiB, enforced on the guest's
  linear memory. An event whose JSON is larger than the limit is refused before the call.
- A trap, a bad pointer or output that does not decode returns `Error::TransformError`.
- `WasmConfig.fuel_async_yield_interval` (default off) makes a CPU-bound guest yield to the
  Tokio executor every *n* instructions; the time limit applies either way.

Per-event latency is benchmarked by `bench_wasm_transform_pass_through` in
`crates/rustcdc/benches/cdc_perf.rs` against a 1 ms target. Overhead relative to a native
transform and throughput per instance are not measured.

## How do I run transforms in parallel?

`WasmRuntime::transform` takes `&mut self`, so one runtime transforms one event at a time,
whatever its `instance_pool_size`. For parallelism, build one runtime per shard and dispatch
across them; each has its own linear memory and its own limits. The server does this for you:
`wasm.instance_pool_size` there builds that many single-instance runtimes.

```rust
# #[cfg(feature = "wasm")]
# fn example(config: rustcdc::WasmConfig, shards: usize) -> rustcdc::Result<()> {
use rustcdc::WasmRuntime;

// Compile once, share the bytes; one runtime instance per logical shard.
let pool: Vec<WasmRuntime> = (0..shards)
    .map(|_| WasmRuntime::new_with_config(config.clone()))
    .collect::<rustcdc::Result<Vec<_>>>()?;

// Dispatch: pick an instance by thread-local index or round-robin.
# let _ = pool;
# Ok(())
# }
```

## Rust API reference
Implemented in [`src/wasm/runtime.rs`](https://github.com/hupe1980/rustcdc/blob/main/crates/rustcdc/src/wasm/runtime.rs):
- `WasmRuntime`
  - `new(wasm_module_path: &str) -> Result<Self>`
  - `new_with_config(config: WasmConfig) -> Result<Self>`
  - `async fn init(&mut self) -> Result<()>` — instantiates the module; `transform` calls it on first use
  - `async fn transform(&mut self, event: &Event) -> Result<TransformResult>`
  - `async fn shutdown(&mut self) -> Result<()>`
  - `config(&self) -> &WasmConfig`
  - `module_size_bytes(&self) -> usize`
  - `metrics(&self) -> WasmRuntimeMetrics` — point-in-time counter snapshot
- `WasmRuntimeMetrics`
  - `instance_pool_size: usize` — number of WASM instances in the pool (static after construction)
  - `transform_total: u64` — total invocations attempted since init
  - `transform_error_total: u64` — total invocations that returned an error
  - `filtered_total: u64` — total events dropped (filtered) by the module
  - `timeout_total: u64` — total invocations that exceeded the configured timeout
- `TransformResult`
  - `Ok(Box<Event>)` — transformed event
  - `Filtered` — event was dropped by the module (normal outcome)
- `WasmConfig`
  - `module_path: PathBuf`
  - `timeout_ms: u64` — default 50
  - `memory_limit_mb: u64` — default 16
  - `instance_pool_size: usize` — default 1
  - `fuel_async_yield_interval: Option<u64>` — default `None`

## A minimal guest in Rust

> [!NOTE]
> `#[unsafe(no_mangle)]` is the **Rust 2024** spelling, which this page is compiled
> against. On edition 2021 and earlier, write `#[no_mangle]` — the attribute is
> otherwise identical. The edition of your guest crate is what decides, not rustcdc's.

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

```bash
rustup target add wasm32-unknown-unknown
cargo build --release --target wasm32-unknown-unknown
```

## What is out of scope?

- WASI.
- Calling one module from another.

## How is the ABI versioned?

A module declares its ABI with `rustcdc_abi_version()`. The current, and only accepted, version
is **2**; any other value fails the load with an `Error::ConfigError` naming both numbers.

| Rule | Policy |
|---|---|
| When the ABI may break | Only in a minor or major crate release, never a patch |
| Overlap | A new ABI version is first accepted alongside the current one, for at least one minor release, and a module on the older version loads with a `WARN` |
| Removal | The older version is rejected only in the next major release after that overlap |
| Announcement | `CHANGELOG.md` and the `WARN` at load |

To check which version a compiled module declares:

```bash
wasm-objdump -x your_transform.wasm | grep rustcdc_abi_version
```

A mismatch reads:

```text
WASM module reports ABI version 1 but host requires 2. Rebuild the module against the rustcdc WASM ABI documentation.
```
