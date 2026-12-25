//! Field mapping transform for copy/rename/set/remove operations.

use serde_json::{Map, Value};

use crate::core::{Error, Event, Operation, Result};

use super::Transform;

#[derive(Debug, Clone, Default, PartialEq)]
/// Copy, rename, inject, and remove fields by dotted path.
///
/// Rules run in the order copy, rename, set, remove, on both row images. Renaming a
/// primary-key column to another top-level name renames it in [`Event::primary_key`] too.
///
/// A value the source could not supply ([`Event::unavailable_columns`]) stays unknown under
/// its new name: copying or renaming it lists the destination column as unavailable. Writing
/// a field *inside* an unavailable column does nothing, since the rest of it is unknown.
pub struct FieldMappingConfig {
    /// Copy value from source path to destination path.
    pub copy: Vec<(String, String)>,
    /// Move value from source path to destination path.
    pub rename: Vec<(String, String)>,
    /// Set a literal value at destination path.
    pub set_literals: Vec<(String, Value)>,
    /// Remove a field path.
    pub remove: Vec<String>,
    /// Return an error when a copy, rename or remove path is missing from a complete row.
    ///
    /// A key-only pre-image, a schema change and a logical message are not complete rows, and
    /// a column the source reported as unavailable is not missing.
    pub strict: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PathRule {
    raw: String,
    parts: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MoveRule {
    from_raw: String,
    to_raw: String,
    from: Vec<String>,
    to: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
struct SetRule {
    to_raw: String,
    to: Vec<String>,
    value: Value,
}

#[derive(Debug, Clone, PartialEq)]
/// Applies [`FieldMappingConfig`] to event payloads.
pub struct FieldMappingTransform {
    /// Mapping configuration.
    pub config: FieldMappingConfig,
    copy_rules: Vec<MoveRule>,
    rename_rules: Vec<MoveRule>,
    set_rules: Vec<SetRule>,
    remove_rules: Vec<PathRule>,
}

impl FieldMappingTransform {
    /// Build a transform, validating the mapping up front.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConfigError`] for a malformed
    /// path or a mapping that would collide.
    pub fn new(config: FieldMappingConfig) -> Result<Self> {
        let copy_rules = config
            .copy
            .iter()
            .map(|(from, to)| {
                Ok(MoveRule {
                    from_raw: from.clone(),
                    to_raw: to.clone(),
                    from: parse_path(from)?,
                    to: parse_path(to)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let rename_rules = config
            .rename
            .iter()
            .map(|(from, to)| {
                Ok(MoveRule {
                    from_raw: from.clone(),
                    to_raw: to.clone(),
                    from: parse_path(from)?,
                    to: parse_path(to)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let set_rules = config
            .set_literals
            .iter()
            .map(|(to, value)| {
                Ok(SetRule {
                    to_raw: to.clone(),
                    to: parse_path(to)?,
                    value: value.clone(),
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let remove_rules = config
            .remove
            .iter()
            .map(|path| {
                Ok(PathRule {
                    raw: path.clone(),
                    parts: parse_path(path)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(Self {
            config,
            copy_rules,
            rename_rules,
            set_rules,
            remove_rules,
        })
    }

    /// Apply the rules to one row image; returns whether a copy, rename or literal rewrote a
    /// column (a removal alone does not count — the shape guard narrows for it).
    ///
    /// An event without the image stays without it: a synthetic payload would contradict
    /// the operation.
    fn apply_image(
        &self,
        row: Option<&mut Value>,
        unavailable: &mut Vec<String>,
        strict: bool,
    ) -> Result<bool> {
        let Some(row) = row else {
            return Ok(false);
        };
        if !row.is_object() {
            return Err(Error::TransformError(
                "field_mapping requires object payloads".into(),
            ));
        }
        let mut image = Image { row, unavailable };
        let mut rewrote = !self.set_rules.is_empty();
        let missing = |rule: &str, path: &str| {
            Error::TransformError(format!("field_mapping {rule} path missing: {path}"))
        };

        for rule in &self.copy_rules {
            let field = image.read(&rule.from);
            if strict && matches!(field, Field::Missing) {
                return Err(missing("copy source", &rule.from_raw));
            }
            rewrote |= image.write(&rule.to, &rule.to_raw, field)?;
        }
        for rule in &self.rename_rules {
            let field = image.take(&rule.from);
            if strict && matches!(field, Field::Missing) {
                return Err(missing("rename source", &rule.from_raw));
            }
            rewrote |= image.write(&rule.to, &rule.to_raw, field)?;
        }
        for rule in &self.set_rules {
            image.write(&rule.to, &rule.to_raw, Field::Value(rule.value.clone()))?;
        }
        for rule in &self.remove_rules {
            let field = image.take(&rule.parts);
            if strict && matches!(field, Field::Missing) {
                return Err(missing("remove", &rule.raw));
            }
        }
        Ok(rewrote)
    }

    /// Rename key columns with their fields.
    ///
    /// Not when the destination is already part of the key: two key columns cannot become
    /// one, and leaving the key alone lets the key guard refuse the event.
    fn rename_key(&self, key: &mut [String]) {
        for rule in &self.rename_rules {
            if let ([from], [to]) = (rule.from.as_slice(), rule.to.as_slice())
                && !key.contains(to)
                && let Some(column) = key.iter_mut().find(|column| *column == from)
            {
                column.clone_from(to);
            }
        }
    }
}

/// What a row image says about one path.
enum Field {
    Value(Value),
    /// Its column is one the source could not supply.
    Unavailable,
    Missing,
}

/// A row and the columns the source could not supply for it, changed together so that no
/// rule can leave one describing the other's past.
struct Image<'a> {
    row: &'a mut Value,
    unavailable: &'a mut Vec<String>,
}

impl Image<'_> {
    fn is_unavailable(&self, parts: &[String]) -> bool {
        parts
            .first()
            .is_some_and(|column| self.unavailable.contains(column))
    }

    fn absent(&self, parts: &[String]) -> Field {
        if self.is_unavailable(parts) {
            Field::Unavailable
        } else {
            Field::Missing
        }
    }

    fn read(&self, parts: &[String]) -> Field {
        match get_path(self.row, parts) {
            Some(value) => Field::Value(value.clone()),
            None => self.absent(parts),
        }
    }

    fn take(&mut self, parts: &[String]) -> Field {
        match remove_path(self.row, parts) {
            Some(value) => Field::Value(value),
            None => {
                let field = self.absent(parts);
                if let [column] = parts {
                    self.unavailable.retain(|listed| listed != column);
                }
                field
            }
        }
    }

    /// Write `field` at `parts`; returns whether the row changed.
    fn write(&mut self, parts: &[String], raw: &str, field: Field) -> Result<bool> {
        match (field, parts) {
            (Field::Missing, _) => Ok(false),
            (Field::Value(value), [column]) => {
                self.unavailable.retain(|listed| listed != column);
                set_path(self.row, parts, value)?;
                Ok(true)
            }
            // The column would hold this field and lose the ones nobody can see. A single
            // unavailable column is handled by the other arms.
            (_, [_, _, ..]) if self.is_unavailable(parts) => Ok(false),
            (Field::Value(value), _) => {
                set_path(self.row, parts, value).map_err(|error| {
                    Error::TransformError(format!("field_mapping cannot write {raw}: {error}"))
                })?;
                Ok(true)
            }
            (Field::Unavailable, [column]) => {
                if !self.unavailable.contains(column) {
                    self.unavailable.push(column.clone());
                }
                Ok(remove_path(self.row, parts).is_some())
            }
            // One unknown field of a column whose others are known: there is no way to say
            // so, and the field is left out.
            (Field::Unavailable, _) => Ok(false),
        }
    }
}

impl Transform for FieldMappingTransform {
    fn apply(&self, event: &mut Event) -> Result<bool> {
        let strict =
            self.config.strict && !matches!(event.op, Operation::SchemaChange | Operation::Message);

        let rewrote_before = if let Some((row, unavailable)) = event.before.full_parts_mut() {
            self.apply_image(Some(row), unavailable, strict)?
        } else {
            self.apply_image(event.before.row_mut(), &mut Vec::new(), false)?
        };
        let rewrote_after =
            self.apply_image(event.after.as_mut(), &mut event.unavailable_columns, strict)?;
        if let Some(key) = event.primary_key.as_deref_mut() {
            self.rename_key(key);
        }
        // A renamed, copied or overwritten column no longer carries what the shape declares
        // under that name — even where the column names happen to match a narrowing.
        if rewrote_before || rewrote_after {
            event.shape = None;
        }
        Ok(true)
    }

    fn name(&self) -> &str {
        "field_mapping"
    }
}

fn parse_path(path: &str) -> Result<Vec<String>> {
    let parts: Vec<String> = path
        .split('.')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(str::to_string)
        .collect();

    if parts.is_empty() {
        return Err(Error::ConfigError(format!(
            "field path must not be empty: {path:?}"
        )));
    }

    Ok(parts)
}

fn get_path<'a>(root: &'a Value, parts: &[String]) -> Option<&'a Value> {
    let mut current = root;
    for part in parts {
        match current {
            Value::Object(object) => {
                current = object.get(part)?;
            }
            _ => return None,
        }
    }
    Some(current)
}

fn set_path(root: &mut Value, parts: &[String], value: Value) -> Result<()> {
    let (last, parents) = parts
        .split_last()
        .ok_or_else(|| Error::ConfigError("path must not be empty".into()))?;

    let mut current = root;
    for part in parents {
        match current {
            Value::Object(object) => {
                if !object.contains_key(part) {
                    object.insert(part.clone(), Value::Object(Map::new()));
                }

                current = object.get_mut(part).ok_or_else(|| {
                    Error::TransformError(format!("failed to access path segment: {part}"))
                })?;

                if !current.is_object() {
                    return Err(Error::TransformError(format!(
                        "path segment is not an object: {part}"
                    )));
                }
            }
            _ => {
                return Err(Error::TransformError(
                    "cannot set nested path on non-object payload".into(),
                ));
            }
        }
    }

    match current {
        Value::Object(object) => {
            object.insert(last.clone(), value);
            Ok(())
        }
        _ => Err(Error::TransformError(
            "cannot set field on non-object payload".into(),
        )),
    }
}

fn remove_path(root: &mut Value, parts: &[String]) -> Option<Value> {
    let (last, parents) = parts.split_last()?;

    let mut current = root;
    for part in parents {
        current = match current {
            Value::Object(object) => object.get_mut(part)?,
            _ => return None,
        };
    }

    match current {
        Value::Object(object) => object.remove(last),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use crate::core::BeforeImage;
    use serde_json::json;

    use crate::core::{EVENT_ENVELOPE_VERSION, Event, Operation, SourceMetadata};
    use crate::transform::Transform;

    use super::{FieldMappingConfig, FieldMappingTransform};

    fn event() -> Event {
        Event {
            before: BeforeImage::full(json!({
                "user": {"name": "old", "email": "old@example.com"},
                "legacy": true
            })),
            after: Some(json!({
                "id": 1,
                "user": {"name": "alice", "email": "alice@example.com"},
                "legacy": true
            })),
            op: Operation::Insert,
            source: SourceMetadata {
                source_name: "test".into(),
                offset: "1".into(),
                timestamp: 1,
            },
            ts: 1,
            schema: Some("public".into()),
            table: "users".into(),
            primary_key: Some(vec!["id".into()]),
            snapshot: None,
            transaction: None,
            envelope_version: EVENT_ENVELOPE_VERSION,
            shape: None,
            unavailable_columns: Vec::new(),
        }
    }

    #[tokio::test]
    async fn copy_rule_copies_nested_field() {
        let transform = FieldMappingTransform::new(FieldMappingConfig {
            copy: vec![("user.email".into(), "email".into())],
            ..FieldMappingConfig::default()
        })
        .unwrap();

        let mut event = event();
        assert!(transform.apply(&mut event).unwrap());
        assert_eq!(event.after.unwrap()["email"], "alice@example.com");
    }

    #[tokio::test]
    async fn rename_rule_moves_field() {
        let transform = FieldMappingTransform::new(FieldMappingConfig {
            rename: vec![("user.name".into(), "user.full_name".into())],
            ..FieldMappingConfig::default()
        })
        .unwrap();

        let mut event = event();
        assert!(transform.apply(&mut event).unwrap());
        let after = event.after.unwrap();
        assert_eq!(after["user"]["full_name"], "alice");
        assert!(after["user"].get("name").is_none());
    }

    #[tokio::test]
    async fn set_literal_creates_missing_path() {
        let transform = FieldMappingTransform::new(FieldMappingConfig {
            set_literals: vec![("meta.source".into(), json!("mysql"))],
            ..FieldMappingConfig::default()
        })
        .unwrap();

        let mut event = event();
        assert!(transform.apply(&mut event).unwrap());
        assert_eq!(event.after.unwrap()["meta"]["source"], "mysql");
    }

    #[tokio::test]
    async fn remove_rule_deletes_field() {
        let transform = FieldMappingTransform::new(FieldMappingConfig {
            remove: vec!["legacy".into()],
            ..FieldMappingConfig::default()
        })
        .unwrap();

        let mut event = event();
        assert!(transform.apply(&mut event).unwrap());
        assert!(event.after.unwrap().get("legacy").is_none());
    }

    #[tokio::test]
    async fn strict_mode_errors_on_missing_source_or_remove() {
        let transform = FieldMappingTransform::new(FieldMappingConfig {
            copy: vec![("missing".into(), "out".into())],
            strict: true,
            ..FieldMappingConfig::default()
        })
        .unwrap();

        let mut first_event = event();
        assert!(transform.apply(&mut first_event).is_err());

        let transform = FieldMappingTransform::new(FieldMappingConfig {
            remove: vec!["missing".into()],
            strict: true,
            ..FieldMappingConfig::default()
        })
        .unwrap();

        let mut second_event = event();
        assert!(transform.apply(&mut second_event).is_err());
    }

    #[tokio::test]
    async fn mapping_is_deterministic() {
        let transform = FieldMappingTransform::new(FieldMappingConfig {
            copy: vec![("user.email".into(), "email".into())],
            rename: vec![("user.name".into(), "user.full_name".into())],
            set_literals: vec![("meta.version".into(), json!(1))],
            remove: vec!["legacy".into()],
            strict: true,
        })
        .unwrap();

        let mut first = event();
        let mut second = event();
        assert!(transform.apply(&mut first).unwrap());
        assert!(transform.apply(&mut second).unwrap());

        assert_eq!(first.after, second.after);
        assert_eq!(first.before, second.before);
    }

    #[test]
    fn invalid_path_is_rejected() {
        let error = FieldMappingTransform::new(FieldMappingConfig {
            copy: vec![("".into(), "dest".into())],
            ..FieldMappingConfig::default()
        });

        assert!(error.is_err());
    }

    // ── Truncate / no-payload events ──────────────────────────────────────────

    #[tokio::test]
    async fn truncate_event_passes_through_without_phantom_payloads() {
        // set_literals are configured but the event has no before/after.
        // The transform must NOT create phantom `Some({...})` payloads.
        let transform = FieldMappingTransform::new(FieldMappingConfig {
            set_literals: vec![("meta.source".into(), json!("mysql"))],
            ..FieldMappingConfig::default()
        })
        .unwrap();

        let mut e = Event {
            before: BeforeImage::Unavailable,
            after: None,
            op: Operation::Truncate,
            source: SourceMetadata {
                source_name: "test".into(),
                offset: "1".into(),
                timestamp: 1,
            },
            ts: 1,
            schema: Some("public".into()),
            table: "users".into(),
            primary_key: None,
            snapshot: None,
            transaction: None,
            envelope_version: EVENT_ENVELOPE_VERSION,
            shape: None,
            unavailable_columns: Vec::new(),
        };
        assert!(transform.apply(&mut e).unwrap());
        assert!(
            e.before.is_unavailable(),
            "before must remain None for Truncate"
        );
        assert!(e.after.is_none(), "after must remain None for Truncate");
    }

    #[tokio::test]
    async fn delete_event_after_remains_none_with_set_literals() {
        // Delete events have after = None; set_literal must not create a phantom after.
        let transform = FieldMappingTransform::new(FieldMappingConfig {
            set_literals: vec![("_source".into(), json!("cdc"))],
            ..FieldMappingConfig::default()
        })
        .unwrap();

        let mut e = Event {
            before: BeforeImage::full(json!({"id": 5})),
            after: None,
            op: Operation::Delete,
            source: SourceMetadata {
                source_name: "test".into(),
                offset: "2".into(),
                timestamp: 2,
            },
            ts: 2,
            schema: None,
            table: "orders".into(),
            primary_key: Some(vec!["id".into()]),
            snapshot: None,
            transaction: None,
            envelope_version: EVENT_ENVELOPE_VERSION,
            shape: None,
            unavailable_columns: Vec::new(),
        };
        assert!(transform.apply(&mut e).unwrap());
        assert!(e.after.is_none(), "after must remain None for Delete");
        // set_literal IS applied to the before payload (it's present).
        assert_eq!(e.before.row().unwrap()["_source"], "cdc");
    }

    #[tokio::test]
    async fn a_rename_carries_the_unavailable_marker_to_the_new_column_name() {
        // `unavailable_columns` names a column the *source* could not supply — a
        // PostgreSQL unchanged-TOAST value — and a sink reads it as "leave this column
        // alone". A rename that moves the payload key but leaves the marker behind
        // describes a column that no longer exists under that name; the renamed column
        // then looks merely absent, which is exactly the overwrite the marker prevents.
        let transform = FieldMappingTransform::new(FieldMappingConfig {
            rename: vec![("body".into(), "content".into())],
            ..FieldMappingConfig::default()
        })
        .unwrap();

        let mut event = event();
        event.op = Operation::Update;
        event.unavailable_columns = vec!["body".into()];
        event.before = BeforeImage::full_with_holes(
            event
                .before
                .row()
                .cloned()
                .expect("fixture has a before-image"),
            ["body"],
        );

        assert!(transform.apply(&mut event).unwrap());
        assert_eq!(event.unavailable_columns, vec!["content".to_string()]);
        assert_eq!(
            event.before.unavailable_columns(),
            vec!["content".to_string()]
        );
    }

    #[tokio::test]
    async fn giving_an_unavailable_column_a_value_clears_its_marker() {
        // An event may not both carry a column and declare it unavailable —
        // `Event::validate` rejects that, and the dangerous reading (trust the payload)
        // is the one a sink takes. A literal or a copy into that column resolves the
        // contradiction in the only direction that is true: it now has a value.
        let transform = FieldMappingTransform::new(FieldMappingConfig {
            set_literals: vec![("body".into(), serde_json::json!("redacted"))],
            copy: vec![("id".into(), "shadow_id".into())],
            ..FieldMappingConfig::default()
        })
        .unwrap();

        let mut event = event();
        event.op = Operation::Update;
        event.unavailable_columns = vec!["body".into(), "shadow_id".into()];

        assert!(transform.apply(&mut event).unwrap());
        assert!(event.unavailable_columns.is_empty());
        event
            .validate()
            .expect("the event must not contradict itself");
    }

    #[tokio::test]
    async fn removing_a_column_drops_its_unavailable_marker() {
        let transform = FieldMappingTransform::new(FieldMappingConfig {
            remove: vec!["body".into()],
            ..FieldMappingConfig::default()
        })
        .unwrap();

        let mut event = event();
        event.op = Operation::Update;
        event.unavailable_columns = vec!["body".into(), "other".into()];

        assert!(transform.apply(&mut event).unwrap());
        assert_eq!(event.unavailable_columns, vec!["other".to_string()]);
    }

    fn mapped(config: FieldMappingConfig, after: serde_json::Value, holes: &[&str]) -> Event {
        let mut event = event();
        event.op = Operation::Update;
        event.before = crate::core::BeforeImage::Unavailable;
        event.after = Some(after);
        event.unavailable_columns = holes.iter().map(ToString::to_string).collect();
        assert!(
            FieldMappingTransform::new(config)
                .unwrap()
                .apply(&mut event)
                .unwrap()
        );
        event.validate().expect("the event contradicts itself");
        event
    }

    #[test]
    fn an_unavailable_source_makes_its_destination_unavailable() {
        for (from, to, holes) in [
            ("body", "copy", vec!["body", "copy"]),
            // A field inside an unavailable column is as unknown as the column.
            ("body.title", "copy", vec!["body", "copy"]),
            // The destination held another value, which the copy would have replaced.
            ("body", "id2", vec!["body", "id2"]),
        ] {
            let event = mapped(
                FieldMappingConfig {
                    copy: vec![(from.into(), to.into())],
                    strict: true,
                    ..FieldMappingConfig::default()
                },
                json!({"id": 1, "id2": 2}),
                &["body"],
            );
            assert_eq!(event.unavailable_columns, holes, "{from} -> {to}");
        }
    }

    #[test]
    fn nothing_is_written_inside_an_unavailable_column() {
        let event = mapped(
            FieldMappingConfig {
                set_literals: vec![("meta.source".into(), json!("cdc"))],
                ..FieldMappingConfig::default()
            },
            json!({"id": 1}),
            &["meta"],
        );
        assert_eq!(event.after, Some(json!({"id": 1})));
        assert_eq!(event.unavailable_columns, ["meta"]);
    }

    #[test]
    fn a_rename_moves_a_key_column_but_never_merges_two() {
        let rename = |to: &str| {
            let mut event = event();
            event.after = Some(json!({"id": 1, "tenant": 7}));
            event.primary_key = Some(vec!["tenant".into(), "id".into()]);
            FieldMappingTransform::new(FieldMappingConfig {
                rename: vec![("id".into(), to.into())],
                ..FieldMappingConfig::default()
            })
            .unwrap()
            .apply(&mut event)
            .unwrap();
            event
        };
        assert_eq!(
            rename("order_id").primary_key_values(),
            Some(json!({"tenant": 7, "order_id": 1}))
        );
        assert!(!rename("tenant").has_resolvable_key());
    }

    #[tokio::test]
    async fn a_nested_path_never_touches_a_column_marker() {
        // `user.email` addresses a field inside a column's value. Whether the *column*
        // was supplied is a different question, and rewriting the marker on this would
        // be wrong in both directions.
        let transform = FieldMappingTransform::new(FieldMappingConfig {
            rename: vec![("user.email".into(), "user.mail".into())],
            ..FieldMappingConfig::default()
        })
        .unwrap();

        let mut event = event();
        event.op = Operation::Update;
        event.unavailable_columns = vec!["user".into()];

        assert!(transform.apply(&mut event).unwrap());
        assert_eq!(event.unavailable_columns, vec!["user".to_string()]);
    }
}
