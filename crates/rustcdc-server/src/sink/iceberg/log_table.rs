//! The event log table: its schema, the Arrow batch written into it, and the check that an
//! existing table is one this sink can write correctly.

use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, RecordBatch, StringArray, TimestampMicrosecondArray};
use iceberg::arrow::{UTC_TIME_ZONE, schema_to_arrow_schema};
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use rustcdc::{
    core::{Error as RtError, Event},
    fingerprint_event_stable,
};

use crate::config::schema::IcebergSchemaMode;

/// The property a table declares encryption with. This sink has no KMS, and on a format
/// version 1 or 2 table iceberg-rust loads such a table and writes plaintext into it.
const ENCRYPTION_KEY_ID: &str = "encryption.key-id";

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
            field(1, "event_json", Str, false),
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

/// Refuse a table this sink would write wrongly, naming the table and what is wrong.
pub(super) fn check(table: &Table) -> rustcdc::core::Result<()> {
    let name = table.identifier();
    let metadata = table.metadata();
    if metadata.properties().contains_key(ENCRYPTION_KEY_ID) {
        return Err(RtError::ConfigError(format!(
            "iceberg table {name} sets {ENCRYPTION_KEY_ID}; this sink cannot encrypt data \
             files and refuses to write plaintext into a table declared encrypted"
        )));
    }

    let expected = schema().map_err(super::map_iceberg_error)?;
    let actual = metadata.current_schema();
    let describe = |f: &NestedField| {
        format!(
            "{} {} {}",
            f.name,
            f.field_type,
            if f.required { "required" } else { "optional" }
        )
    };
    for want in expected.as_struct().fields() {
        match actual.field_by_id(want.id) {
            Some(have)
                if have.name == want.name
                    && have.field_type == want.field_type
                    && have.required == want.required => {}
            Some(have) => {
                return Err(RtError::ConfigError(format!(
                    "iceberg table {name} is not the rustcdc event log: field {} is `{}`, \
                     expected `{}`",
                    want.id,
                    describe(have),
                    describe(want)
                )));
            }
            None => {
                return Err(RtError::ConfigError(format!(
                    "iceberg table {name} is not the rustcdc event log: field {} (`{}`) is missing",
                    want.id,
                    describe(want)
                )));
            }
        }
    }
    if let Some(extra) = actual
        .as_struct()
        .fields()
        .iter()
        .find(|f| expected.field_by_id(f.id).is_none())
    {
        return Err(RtError::ConfigError(format!(
            "iceberg table {name} is not the rustcdc event log: it has field {} (`{}`), which \
             the event log does not",
            extra.id,
            describe(extra)
        )));
    }
    Ok(())
}

pub(super) fn record_batch(
    events: &[Event],
    schema_mode: IcebergSchemaMode,
) -> rustcdc::core::Result<RecordBatch> {
    let arrow_schema = Arc::new(
        schema()
            .and_then(|s| schema_to_arrow_schema(&s))
            .map_err(super::map_iceberg_error)?,
    );
    let micros = |ms: u64| i64::try_from(ms.saturating_mul(1_000)).unwrap_or(i64::MAX);
    let timestamps = |values: Vec<i64>| {
        Arc::new(TimestampMicrosecondArray::from(values).with_timezone(UTC_TIME_ZONE)) as ArrayRef
    };

    let mut event_json = Vec::with_capacity(events.len());
    let mut fingerprint = Vec::with_capacity(events.len());
    for event in events {
        event_json.push(match schema_mode {
            IcebergSchemaMode::Normalized => None,
            IcebergSchemaMode::NormalizedWithRaw => {
                Some(serde_json::to_string(event).map_err(|e| {
                    RtError::SerializationError(format!("iceberg event serialization failed: {e}"))
                })?)
            }
        });
        fingerprint.push(
            fingerprint_event_stable(event)
                .map_err(|e| RtError::SerializationError(e.to_string()))?,
        );
    }
    let strings = |f: &dyn Fn(&Event) -> String| {
        Arc::new(events.iter().map(f).map(Some).collect::<StringArray>()) as ArrayRef
    };

    RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(StringArray::from(event_json)),
            Arc::new(StringArray::from(
                events.iter().map(|e| e.schema.clone()).collect::<Vec<_>>(),
            )),
            strings(&|e| e.table.clone()),
            strings(&|e| format!("{:?}", e.op).to_lowercase()),
            timestamps(events.iter().map(|e| micros(e.ts)).collect()),
            strings(&|e| e.source.source_name.clone()),
            strings(&|e| e.source.offset.clone()),
            timestamps(events.iter().map(|e| micros(e.source.timestamp)).collect()),
            Arc::new(StringArray::from(fingerprint)),
            Arc::new(BooleanArray::from(
                events
                    .iter()
                    .map(Event::has_complete_after_image)
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .map_err(|e| RtError::StateError(format!("failed to build record batch: {e}")))
}
