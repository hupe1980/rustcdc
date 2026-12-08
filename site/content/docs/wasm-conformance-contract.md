+++
title = "WASM conformance contract"
description = "The checklist a third-party rustcdc WASM transform must pass: exports, allowed imports, return codes, memory ownership, limits and the conformance tests."
weight = 80
+++

A WASM module is a conformant rustcdc transform when it exports the ABI v2 functions with the
right signatures, imports nothing beyond `env.log`, `env.get_metric` and `env.record_metric`,
honours the return-code and memory-ownership rules below, and produces canonical `Event` JSON.
The [WASM transform SDK](@/docs/wasm-transform-sdk.md) explains each rule; this page is the
checklist.

## Which exports are required?

- `memory`
- `alloc(i32) -> i32`
- `dealloc(i32, i32)`
- `transform(i32, i32) -> i64`
- `rustcdc_abi_version() -> i32` — must return `2`

Optional: `init(i32, i32) -> i32` and `shutdown() -> i32`.

A missing required export or a wrong `rustcdc_abi_version` fails the load.

## Which return codes are valid?

`transform` returns a packed `i64`:

| Value | Meaning |
|---|---|
| `0` | Event dropped (filter-out) |
| `(out_ptr << 32) \| out_len` | Transformed event; `out_ptr > 0`, `out_len > 0` |

A non-zero value with `out_ptr == 0` or `out_len <= 0` is an error. `init` and `shutdown` return
`0` for success; any other value fails the lifecycle call.

## Who owns which memory?

- `alloc` never returns 0; address 0 is reserved.
- The guest keeps the output region valid until the host has read it.
- The host calls `dealloc(input_ptr, input_len)` after `transform` returns, and
  `dealloc(out_ptr, out_len)` after reading a non-zero result.

## Which imports are allowed?

Only `env.log`, `env.get_metric` and `env.record_metric`. Any other import fails the load.

## What must the data look like?

- Input and successful output are canonical `Event` JSON.
- The output pointer and length address a readable region of linear memory.

Output that does not decode is an error.

## Which limits must the module run within?

- The memory cap the host sets (`WasmConfig.memory_limit_mb`, default 16 MiB).
- The per-event time budget (`WasmConfig.timeout_ms`, default 50 ms).
- No file or network access.

A timeout or trap is returned as an error for that event; it does not affect the host.

## How do I verify a module?

```bash
cargo test -p rustcdc --all-features --test wasm_conformance_contract
cargo test -p rustcdc --all-features --lib wasm::runtime::tests
```

Reference modules: `crates/rustcdc/fixtures/wasm/pass_through.wat`, `filter_out_all.wat` and
`data_segment.wat`; the tests are in `crates/rustcdc/tests/wasm_conformance_contract.rs`. Run
the same checks against your module in your own project.
