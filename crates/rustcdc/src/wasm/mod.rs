//! WASM transform runtime foundation.

mod runtime;
pub mod transform;

pub use runtime::{
    DEFAULT_WASM_MAX_EVENT_BYTES, DEFAULT_WASM_MAX_MEMORY_BYTES, DEFAULT_WASM_TIMEOUT_MS,
    TransformResult, WasmConfig, WasmRuntime, WasmRuntimeMetrics,
};
pub use transform::WasmTransform;
