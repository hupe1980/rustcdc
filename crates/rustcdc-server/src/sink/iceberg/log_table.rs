//! The event log table: every event as JSON beside its metadata.

use std::sync::Arc;

use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use rustcdc::{
    core::{Error as RtError, Event},
    fingerprint_event_stable,
};

use super::typed::{Row, Value};

pub(super) fn schema() -> iceberg::Result<Schema> {
    use PrimitiveType::{Boolean, String as Str, Timestamptz};
    let field = |id, name, ty, required| {
        Arc::new(if required {
            NestedField::required(id, name, Type::Primitive(ty))
        } else {
            NestedField::optional(id, name, Type::Primitive(ty))
        })
    };
    Schema::builder()
        .with_fields(vec![
            field(1, "event_json", Str, true),
            field(2, "schema_name", Str, false),
            field(3, "table_name", Str, true),
            field(4, "operation", Str, true),
            field(5, "event_ts", Timestamptz, true),
            field(6, "source_name", Str, true),
            field(7, "source_offset", Str, true),
            field(8, "source_ts", Timestamptz, true),
            field(9, "fingerprint_hex", Str, true),
            // `false` when the source could not supply every column of `after` (PostgreSQL
            // unchanged TOAST): a cheap columnar predicate for data-quality queries.
            field(10, "has_complete_after_image", Boolean, true),
        ])
        .build()
}

pub(super) fn row(event: &Event) -> rustcdc::core::Result<Row> {
    let event_json = serde_json::to_string(event).map_err(|e| {
        RtError::SerializationError(format!("iceberg event serialization failed: {e}"))
    })?;
    let fingerprint =
        fingerprint_event_stable(event).map_err(|e| RtError::SerializationError(e.to_string()))?;
    let text = |s: &str| Value::String(s.to_string());
    let mut row = Row::from([
        ("event_json".to_string(), Value::String(event_json)),
        ("table_name".to_string(), text(&event.table)),
        ("operation".to_string(), text(&super::operation(event))),
        (
            "event_ts".to_string(),
            Value::Timestamptz(super::micros(event.ts)),
        ),
        ("source_name".to_string(), text(&event.source.source_name)),
        ("source_offset".to_string(), text(&event.source.offset)),
        (
            "source_ts".to_string(),
            Value::Timestamptz(super::micros(event.source.timestamp)),
        ),
        ("fingerprint_hex".to_string(), Value::String(fingerprint)),
        (
            "has_complete_after_image".to_string(),
            Value::Bool(event.has_complete_after_image()),
        ),
    ]);
    if let Some(schema) = &event.schema {
        row.insert("schema_name".to_string(), text(schema));
    }
    Ok(row)
}
