//! The dead-letter table: a row the sink could not type, with why, where it came from and
//! the event as it was delivered.

use std::sync::Arc;

use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use rustcdc::core::{Error as RtError, Event};

use super::typed::{Row, Value};

/// Why a row was dead-lettered. A closed set: queries and alerts key on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Reason {
    /// Neither a row shape nor a configured JSON Schema types the event.
    NoShape,
    /// The event carries no row: a truncate, a schema change, a message, a delete without
    /// a pre-image.
    NoRow,
    /// The source withheld a column's value; writing NULL would claim a value it never had.
    UnavailableColumns,
    /// A value does not convert exactly to its column's type.
    ValueMismatch,
    /// A required column has no value.
    MissingRequired,
    /// The event has a field its JSON Schema does not declare.
    UnknownField,
    /// The table's column has another type than the event's, or names a change column.
    ColumnConflict,
}

impl Reason {
    pub(crate) const ALL: [Self; 7] = [
        Self::NoShape,
        Self::NoRow,
        Self::UnavailableColumns,
        Self::ValueMismatch,
        Self::MissingRequired,
        Self::UnknownField,
        Self::ColumnConflict,
    ];

    /// Its place in [`Reason::ALL`], the order counters are kept in.
    pub(crate) fn index(self) -> usize {
        self as usize
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::NoShape => "no_shape",
            Self::NoRow => "no_row",
            Self::UnavailableColumns => "unavailable_columns",
            Self::ValueMismatch => "value_mismatch",
            Self::MissingRequired => "missing_required",
            Self::UnknownField => "unknown_field",
            Self::ColumnConflict => "column_conflict",
        }
    }
}

/// A row refused by its table: the reason, and what exactly is wrong.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub(crate) reason: Reason,
    pub(crate) detail: String,
}

impl Refusal {
    pub(crate) fn new(reason: Reason, detail: impl Into<String>) -> Self {
        Self {
            reason,
            detail: detail.into(),
        }
    }
}

pub(super) fn schema() -> iceberg::Result<Schema> {
    use PrimitiveType::{String as Str, Timestamptz};
    let field = |id, name, ty| Arc::new(NestedField::required(id, name, Type::Primitive(ty)));
    Schema::builder()
        .with_fields(vec![
            field(1, "reason", Str),
            field(2, "detail", Str),
            field(3, "target_table", Str),
            field(4, "source_table", Str),
            field(5, "operation", Str),
            field(6, "event_ts", Timestamptz),
            field(7, "source_offset", Str),
            field(8, "event_json", Str),
        ])
        .build()
}

/// The dead-letter row for `event`, refused by `target`. The event is serialised as the
/// sink received it: after every transform, masking included.
pub(super) fn row(event: &Event, target: &str, refusal: &Refusal) -> rustcdc::core::Result<Row> {
    let event_json = serde_json::to_string(event).map_err(|e| {
        RtError::SerializationError(format!("dead-letter event serialisation: {e}"))
    })?;
    let text = |s: &str| Value::String(s.to_string());
    Ok(Row::from([
        ("reason".to_string(), text(refusal.reason.as_str())),
        ("detail".to_string(), text(&refusal.detail)),
        ("target_table".to_string(), text(target)),
        (
            "source_table".to_string(),
            text(&event.qualified_table_name()),
        ),
        ("operation".to_string(), text(&super::operation(event))),
        (
            "event_ts".to_string(),
            Value::Timestamptz(super::micros(event.ts)),
        ),
        ("source_offset".to_string(), text(&event.source.offset)),
        ("event_json".to_string(), Value::String(event_json)),
    ]))
}

#[cfg(test)]
mod tests {
    use super::Reason;

    /// Alerts and queries key on the reason, so the published table is the closed set.
    #[test]
    fn the_reasons_in_the_docs_are_the_closed_set() {
        let page = include_str!("../../../../../site/content/docs/iceberg.md");
        let documented: Vec<&str> = page
            .lines()
            .skip_while(|line| !line.starts_with("| Reason | When |"))
            .skip(2)
            .take_while(|line| line.starts_with('|'))
            .filter_map(|line| line.strip_prefix("| `")?.split_once('`'))
            .map(|(reason, _)| reason)
            .collect();
        let all: Vec<&str> = Reason::ALL.iter().map(|r| r.as_str()).collect();
        assert_eq!(documented, all);
    }

    #[test]
    fn a_reasons_index_is_its_place_in_all() {
        for (place, reason) in Reason::ALL.iter().enumerate() {
            assert_eq!(reason.index(), place, "{reason:?}");
        }
    }
}
