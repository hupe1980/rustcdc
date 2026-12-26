//! [`AsyncTransform`]-trait adapter for `WasmRuntime`.

use async_trait::async_trait;

use crate::{
    core::{Event, Result},
    transform::AsyncTransform,
    wasm::{TransformResult, WasmConfig, WasmRuntime},
};

/// A transform stage that runs each event through a WASM module.
///
/// # Example
///
/// ```rust,no_run
/// use rustcdc::transform::TransformPipeline;
/// use rustcdc::wasm::{WasmConfig, WasmTransform};
///
/// # fn example() -> rustcdc::Result<()> {
/// let transform = WasmTransform::new(WasmConfig {
///     module_path: "my_transform.wasm".into(),
///     ..WasmConfig::default()
/// })?;
/// let mut pipeline = TransformPipeline::default();
/// pipeline.add_async_transform(Box::new(transform));
/// # Ok(())
/// # }
/// ```
pub struct WasmTransform {
    runtime: WasmRuntime,
    /// The module's file name, for error messages and tracing spans.
    name: String,
}

impl WasmTransform {
    /// Load the module and build its instances.
    ///
    /// # Errors
    ///
    /// As [`WasmRuntime::new_with_config`].
    pub fn new(config: WasmConfig) -> Result<Self> {
        let name = config
            .module_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("wasm")
            .to_string();
        Ok(Self {
            runtime: WasmRuntime::new_with_config(config)?,
            name,
        })
    }

    /// The runtime behind this stage, for its metrics and shutdown.
    pub fn runtime(&self) -> &WasmRuntime {
        &self.runtime
    }
}

impl std::fmt::Debug for WasmTransform {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WasmTransform")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl AsyncTransform for WasmTransform {
    async fn apply(&self, event: &mut Event) -> Result<bool> {
        match self.runtime.transform(event).await? {
            TransformResult::Ok(transformed) => {
                let order = event.transaction.as_ref().and_then(|tx| tx.log_order);
                *event = *transformed;
                // Not part of the event the module sees.
                if let Some(transaction) = &mut event.transaction {
                    transaction.log_order = order;
                }
                // A module can rewrite any value under any name; no name comparison sees it.
                event.shape = None;
                Ok(true)
            }
            TransformResult::Filtered => Ok(false),
        }
    }

    fn name(&self) -> &str {
        &self.name
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::*;
    use crate::core::{Operation, RowShape, ShapeColumn, SourceMetadata};

    /// Returns the event JSON it was given, byte for byte: column names unchanged, so only
    /// the adapter's own removal can drop the shape.
    const PASS_THROUGH_WAT: &str = r#"
        (module
          (memory (export "memory") 2 2)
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
    "#;

    fn pass_through() -> (tempfile::TempDir, WasmTransform) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pass_through.wasm");
        std::fs::write(&path, wat::parse_str(PASS_THROUGH_WAT).unwrap()).unwrap();
        let transform = WasmTransform::new(WasmConfig {
            module_path: path,
            ..WasmConfig::default()
        })
        .unwrap();
        (dir, transform)
    }

    fn shaped(offset: &str) -> Event {
        let shape = RowShape::new(
            "app",
            "items",
            vec![ShapeColumn::new("id", "bigint", false)],
            vec!["id".into()],
        )
        .unwrap();
        Event::builder("items", Operation::Insert)
            .schema("app")
            .after(json!({"id": 1}))
            .primary_key(["id"])
            .source(SourceMetadata::new("test", offset, 1))
            .shape(Arc::new(shape))
            .build()
    }

    #[tokio::test]
    async fn a_module_s_output_carries_no_shape() {
        let (_dir, transform) = pass_through();
        let mut event = shaped("1");
        assert!(transform.apply(&mut event).await.unwrap());
        assert_eq!(
            event.after,
            Some(json!({"id": 1})),
            "the module passed the row through"
        );
        assert!(
            event.shape.is_none(),
            "a module's output is not the table's row"
        );
    }
}
