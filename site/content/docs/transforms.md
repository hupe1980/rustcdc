+++
title = "WASM transforms"
description = "Write, test and deploy a WebAssembly transform for the rustcdc server in Rust or AssemblyScript, and test your rules and routes with rustcdc test."
weight = 40
+++

A WASM transform is your own code, compiled to WebAssembly, that the rustcdc server runs on every event. It
receives the event as JSON and returns a rewritten event, or `0` to drop it. It runs in a sandbox without
file, network or clock access, within a time and memory limit per event.

> [!NOTE]
> Masking, field mapping, filtering, routing and the transactional outbox are **native rules** in TOML; see
> [Pipeline](@/docs/configuration.md#5-pipeline-pipeline). Use WASM for logic they cannot express.

## 1. How transforms work

The module is compiled at startup and instantiated `instance_pool_size` times, which bounds how many events
are transformed at once. `runtime.prepare_parallelism` sets how many the pipeline offers. More instances than
CPU cores do not help.

A module must not rely on state it kept from an earlier event: instances share nothing, and one is discarded
when a call on it fails.

### ABI v2 required exports

```text
rustcdc_abi_version() → i32           must return 2
alloc(size: i32) → i32                never returns 0
dealloc(ptr: i32, size: i32)
transform(ptr: i32, len: i32) → i64   0 drops the event, else (out_ptr << 32) | out_len
```

The module may import only `env.log`, `env.get_metric` and `env.record_metric`, and the host ignores calls to
them. The full contract is in the [WASM transform SDK](@/docs/wasm-transform-sdk.md).

## 2. Writing a transform in Rust

```bash
rustup target add wasm32-unknown-unknown
cargo new --lib rustcdc-transform
cd rustcdc-transform
```

`Cargo.toml`:

```toml
[package]
name    = "rustcdc-transform"
version = "0.1.0"
edition = "2021"

[lib]
crate-type = ["cdylib"]

[dependencies]
serde_json = "1"

[profile.release]
opt-level = "z"
lto       = true
strip     = true
```

`src/lib.rs`:

```rust
use std::alloc::Layout;

fn layout(size: i32) -> Layout {
    Layout::from_size_align(size as usize, 1).unwrap()
}

#[no_mangle]
pub extern "C" fn rustcdc_abi_version() -> i32 {
    2
}

#[no_mangle]
pub extern "C" fn alloc(size: i32) -> i32 {
    unsafe { std::alloc::alloc(layout(size)) as i32 }
}

#[no_mangle]
pub extern "C" fn dealloc(ptr: i32, size: i32) {
    unsafe { std::alloc::dealloc(ptr as *mut u8, layout(size)) }
}

#[no_mangle]
pub extern "C" fn transform(ptr: i32, len: i32) -> i64 {
    let input = unsafe { std::slice::from_raw_parts(ptr as *const u8, len as usize) };

    // Panic on failure: the host reports it. Returning 0 would drop the event silently.
    let event = serde_json::from_slice(input).expect("event JSON");
    let Some(event) = apply_transform(event) else {
        return 0;
    };
    let output = serde_json::to_vec(&event).expect("serialise the event");

    let out_ptr = alloc(output.len() as i32);
    assert!(out_ptr != 0, "out of memory");
    unsafe {
        std::ptr::copy_nonoverlapping(output.as_ptr(), out_ptr as *mut u8, output.len());
    }
    (out_ptr as i64) << 32 | output.len() as i64
}

/// Your logic. `None` drops the event.
fn apply_transform(mut event: serde_json::Value) -> Option<serde_json::Value> {
    if event["table"] == "sessions" {
        return None;
    }
    // Put new fields inside the row: the host ignores unknown top-level fields.
    if let Some(after) = event["after"].as_object_mut() {
        after.insert("_processed_by".to_string(), "my-transform-v1".into());
    }
    Some(event)
}
```

```bash
cargo build --release --target wasm32-unknown-unknown
cp target/wasm32-unknown-unknown/release/rustcdc_transform.wasm transform.wasm
```

## 3. Writing a transform in AssemblyScript

```bash
npm init -y
npm install --save-dev assemblyscript
npm install assemblyscript-json
mkdir assembly
```

`assembly/index.ts`, a filter:

```typescript
import { JSON } from "assemblyscript-json/assembly";

export function rustcdc_abi_version(): i32 {
  return 2;
}

export function alloc(size: i32): i32 {
  return heap.alloc(size) as i32;
}

export function dealloc(ptr: i32, size: i32): void {
  heap.free(ptr);
}

export function transform(ptr: i32, len: i32): i64 {
  const event = <JSON.Obj>JSON.parse(String.UTF8.decodeUnsafe(ptr, len));

  // Your logic. This drops one table and passes the rest through.
  const table = event.getString("table");
  if (table !== null && table.valueOf() == "sessions") return 0;

  // The host frees the input and the output, so the output needs its own allocation.
  const output = heap.alloc(len);
  memory.copy(output, ptr, len);
  return ((output as i64) << 32) | (len as i64);
}
```

```bash
npx asc assembly/index.ts --outFile transform.wasm --optimize --use abort=
```

`--use abort=` removes the `env.abort` import, which the host refuses.

*Limit:* `stringify()` in `assemblyscript-json` does not escape control characters such as a newline, so its
output can be invalid JSON. Use Rust, or another serializer, for a transform that changes the event.

## 4. Transform patterns

These go into `apply_transform` of the Rust example. The output must be a complete event: keep every envelope
field, and keep `op`, `before` and `after` consistent.

| Rule | Otherwise |
|---|---|
| Keep the columns named in `primary_key` | The event is a transform error. A changed value is **not** detected, and gives the row another key |
| Forward `unavailable_columns` and `before_unavailable_columns`, and do not give those columns a value | A sink writes over data that did not change; see [partial row images](@/docs/concepts.md#partial-row-images-unchanged-toast) |

An event that breaks the envelope is handled by `transform_error_policy`: `halt` stops the pipeline.
`dead_letter` records the row's position in `[dlq]`, **without the row**, and goes on.

### Redact a column

Cover both images: an update or delete carries the old value in `before`.

```rust
for image in ["before", "after"] {
    if let Some(email) = event[image].get_mut("email") {
        *email = "***".into();
    }
}
```

### Add a derived field

Column values arrive as text, so parse them first:

```rust
let number = |name: &str| event["after"][name].as_str()?.parse::<f64>().ok();
if let (Some(quantity), Some(price)) = (number("quantity"), number("unit_price")) {
    event["after"]["total"] = (quantity * price).to_string().into();
}
```

### Route events by operation

```rust
match event["op"].as_str() {
    Some("truncate") => return None,
    Some("delete") => event["table"] = "orders_deleted".into(),
    _ => {}
}
```

### Flatten a JSON column

A `json` or `jsonb` column is a string holding the document:

```rust
if let Some(after) = event["after"].as_object_mut() {
    if let Some(serde_json::Value::String(raw)) = after.remove("metadata") {
        if let Ok(serde_json::Value::Object(nested)) = serde_json::from_str(&raw) {
            for (key, value) in nested {
                after.insert(format!("meta_{key}"), value);
            }
        }
    }
}
```

## 5. Testing transforms

### Checking the configuration with `rustcdc test`

`rustcdc test` runs example events through the configured rules and routes and compares what each destination
would receive. It resolves no secret, opens no connection and writes nothing, so it can run in a pull request.

```toml
# tests.toml
[[tests]]
name = "a card number never reaches the warehouse"

  [tests.event]
  table       = "public.customers"
  op          = "insert"
  primary_key = ["id"]
  after       = { id = "1", card = "4111-1111-1111-1111", tier = "pro" }

  [[tests.expect]]
  sink   = "sinks.warehouse"
  after  = { id = "1", tier = "pro" }
  masked = ["card"]
  exact  = true

[[tests]]
name = "audit rows are not published"
event   = { table = "public.audit_log", op = "insert", primary_key = ["id"], after = { id = "1" } }
dropped = true
```

```bash
rustcdc test tests.toml --config-file cdc.toml          # --json for a machine-readable report
```

An **event** has `table` (`schema.table`), `op`, and as its source sends them `primary_key`, `after`,
`before` or `before_key`, and `unavailable` (columns of `after` that were not sent).

**`expect`** lists every arrival, in the order the destinations are configured. `sink` names a destination by
its place in the config file: `sink`, `sinks.<name>`, or `sinks.<name>.sinks[0]` for a fan-out child. Write
`dropped = true` when nothing should arrive.

| Key | Holds when |
|---|---|
| `table`, `op`, `primary_key` | The event arrives with exactly this |
| `after`, `before` | These columns arrive with these values. Others are ignored unless `exact` |
| `masked` | The column's value in `event` arrives nowhere, under any name or inside another value |
| `present`, `absent` | The column arrives in either image, or in neither |
| `null`, `unavailable` | The column arrives as an explicit null, or marked as not sent |
| `exact = true` | `after` has no column beyond those in `after`, `present`, `masked` and `null` |

| Exit code | `outcome` | Meaning |
|---|---|---|
| 0 | `pass` | Every test passed |
| 1 | `mismatch` | Something arrives elsewhere or as something else |
| 2 | `invalid` | The config file or the test file cannot be used |
| 3 | `unsupported` | The config runs a WebAssembly module, which an offline run does not |

Limits:

- Topic names, formats and the destination's schema are not covered; use
  [`doctor` and `dry-run`](@/docs/operations.md#7-dry-run).
- A keyed mask runs with a stand-in key: test that a column is `masked`, not which digest arrives.
- `masked` finds a value under four characters only as a whole. Use an unmistakable example.
- `RUSTCDC_` environment variables are not applied.
- One run takes at most 1 MiB of tests, 1,000 tests and 10,000 deliveries (tests times the destinations of
  the widest fan-out).

A report never prints a row's value.

### Unit testing (Rust)

`apply_transform` is plain Rust, so test it with `cargo test`:

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drops_sessions_and_stamps_the_rest() {
        let event = |table: &str| serde_json::json!({
            "op": "insert", "schema": "public", "table": table, "after": { "id": "1" }
        });
        assert!(apply_transform(event("sessions")).is_none());
        let output = apply_transform(event("orders")).unwrap();
        assert_eq!(output["after"]["_processed_by"], "my-transform-v1");
    }
}
```

### Integration testing with `rustcdc dry-run`

Configure the module as in [Deploying transforms](#6-deploying-transforms) with `[sink] type = "stdout"`, then
send synthetic events through the pipeline:

```bash
rustcdc dry-run --config-file cdc.toml --event-count 20
```

### Measuring a transform

Run the pipeline and watch `/metrics`; `rustcdc replay` does not apply transforms.

| `rustcdc_runtime_transform_wasm_…` | Shows |
|---|---|
| `invocations_total` | Calls |
| `filtered_total` | Events the module dropped |
| `timeout_total` | Calls over the time limit |
| `instance_pool_peak_in_use` | How much of the pool is used |

## 6. Deploying transforms

```toml
[pipeline.transform_runtime]
mode = "wasm"

  [pipeline.transform_runtime.wasm]
  module_path          = "/etc/rustcdc/transform.wasm"
  timeout_ms           = 50
  max_memory_bytes     = 8388608    # 8 MiB
  max_event_bytes      = 1048576    # 1 MiB
  instance_pool_size   = 4          # default 1
  # fuel_yield_interval = 10000     # yield to other tasks about every N instructions; off by default
```

Set `max_memory_bytes` to several times the largest event: a Rust module needs a little over 1 MiB before it
allocates anything, then holds the input, the parsed event and the output at once.

### Kubernetes ConfigMap + volume

```bash
kubectl create configmap rustcdc-transform \
  --from-file=transform.wasm=./transform.wasm \
  --dry-run=client -o yaml | kubectl apply -f -
```

```yaml
volumes:
  - name: transform
    configMap:
      name: rustcdc-transform

volumeMounts:
  - name: transform
    mountPath: /etc/rustcdc/transform.wasm
    subPath: transform.wasm
    readOnly: true
```

A ConfigMap holds at most 1 MiB; build a larger module into the image. The module is loaded at startup, so
after an update run `kubectl rollout restart deployment/rustcdc`.

## 7. Troubleshooting

### Why is the module rejected at startup?

| Error | Fix |
|---|---|
| `WASM module missing required export '…'` | Add the [export](#abi-v2-required-exports) |
| `WASM module reports ABI version 1 but host requires 2` | Implement ABI v2 |
| An import outside the three `env` functions | Remove it. In AssemblyScript build with `--use abort=` |

### Why are events missing at the sink?

The transform probably returned `0`, which `rustcdc_runtime_transform_wasm_filtered_total` counts. The module
has no output channel, so feed the missing event to a [unit test](#unit-testing-rust).

### Why does the transform time out?

`WASM transform exceeded timeout (50 ms)` counts elapsed time from the start of the call, not the wait for a
free instance. A host short of CPU makes a fast module time out: add CPU, raise `timeout_ms`, or make the
module faster.

### Why does the module run out of memory?

It shows as a trap, or as `WASM alloc returned invalid pointer 0`. Raise `max_memory_bytes`, and check that
the module frees what it allocates.

### Why is an event refused as too large?

`event of 2097152 bytes exceeds the WASM transform's max_event_bytes (1048576)`: raise `max_event_bytes`, and
`max_memory_bytes` with it.
