+++
title = "WASM conformance contract"
description = "Check a WebAssembly transform before you ship it: the exports, imports, return codes, memory rules and limits a module must meet to run in rustcdc."
weight = 80
+++

A WASM module is a conformant rustcdc transform when it meets every rule in this checklist. The
[WASM transform SDK](@/docs/wasm-transform-sdk.md) explains each one.

## Which exports are required?

- `memory`, exactly one
- `alloc(i32) -> i32`
- `dealloc(i32, i32)`
- `transform(i32, i32) -> i64`
- `rustcdc_abi_version() -> i32`, returning `2`

`init(i32, i32) -> i32` and `shutdown() -> i32` are optional, and return `0` for success.

## Which imports are allowed?

Only `env.log`, `env.get_metric` and `env.record_metric`. Any other import fails the load.

## Which return codes are valid?

`transform` returns `0` to drop the event, or `(out_ptr << 32) | out_len` with both parts greater than 0. The
output is a complete `Event` as JSON, in readable linear memory.

## Who owns which memory?

- `alloc` never returns 0.
- The host calls `dealloc(input_ptr, input_len)` after `transform` returns, then reads the output, then calls
  `dealloc(out_ptr, out_len)`. The output must not share the input's allocation.

## Which limits must the module run within?

| Limit | Library default | Server default |
|---|---|---|
| Memory | 16 MiB | 8 MiB |
| Event size | 1 MiB | 1 MiB |
| Time per event | 50 ms | 50 ms |

After a timeout or trap the host replaces the instance and runs `init` again, so a module must not depend on
state from an earlier event.

## How do I verify a module?

Load it with `WasmRuntime::new_with_config`, which checks exports, imports and the ABI version, then transform
events your pipeline carries, one of them near the size limit. The reference modules are in
[`crates/rustcdc/fixtures/wasm`](https://github.com/hupe1980/rustcdc/tree/main/crates/rustcdc/fixtures/wasm),
and [`wasm_conformance_contract.rs`](https://github.com/hupe1980/rustcdc/blob/main/crates/rustcdc/tests/wasm_conformance_contract.rs)
shows checks to copy.
