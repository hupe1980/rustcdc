//! JSON Schema → typed columns, for events that carry no row shape (an outbox's domain
//! events).
//!
//! A closed vocabulary: the keywords that decide a column's type, plus annotation and
//! validation keywords, which are accepted and not enforced — this types values, it does not
//! validate them. Anything else is refused at load, `$ref` anywhere included: nothing is
//! ever fetched.

use base64::Engine as _;
use iceberg::spec::PrimitiveType;

use super::typed::{self, MAX_DECIMAL_PRECISION, Value};

/// Keywords that never change a column's type.
const ANNOTATIONS: &[&str] = &[
    "$schema",
    "$id",
    "$comment",
    "title",
    "description",
    "default",
    "examples",
    "deprecated",
    "readOnly",
    "writeOnly",
];
const VALIDATIONS: &[&str] = &[
    "enum",
    "const",
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "minLength",
    "maxLength",
    "pattern",
    "minProperties",
    "maxProperties",
    "contentMediaType",
];

/// What JSON a column accepts, and how it becomes its Iceberg value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Accepts {
    Integer,
    Number,
    Boolean,
    Text,
    /// A string or a number, held exactly at this scale.
    Decimal(u32),
    DateTime,
    Date,
    Time,
    Base64,
    /// An object or array, written as its JSON text.
    Json(&'static str),
}

/// One property of the schema, as a column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Property {
    pub(crate) name: String,
    pub(crate) ty: PrimitiveType,
    pub(crate) required: bool,
    accepts: Accepts,
}

/// A parsed event schema: its properties in declared order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EventSchema {
    pub(crate) properties: Vec<Property>,
}

impl EventSchema {
    /// Parse the schema configured under `key`. The error names the key and the property.
    pub(crate) fn parse(key: &str, text: &str) -> Result<Self, String> {
        let at = |what: String| format!("json_schemas.\"{key}\": {what}");
        let doc: serde_json::Value =
            serde_json::from_str(text).map_err(|e| at(format!("is not JSON: {e}")))?;
        if let Some(path) = find_ref(&doc, String::new()) {
            return Err(at(format!(
                "uses $ref at {path}; references are not followed. Inline the definition"
            )));
        }
        let object = doc
            .as_object()
            .ok_or_else(|| at("is not a JSON Schema object".to_string()))?;
        for (keyword, value) in object {
            match keyword.as_str() {
                "type" if value == "object" => {}
                "type" => {
                    return Err(at(format!(
                        "type is {value}; an event schema is \"object\""
                    )));
                }
                "properties" | "required" => {}
                "additionalProperties" if value == false => {}
                "additionalProperties" => {
                    return Err(at(
                        "additionalProperties may only be false: a field the schema does not \
                         declare has no column, and its event is dead-lettered"
                            .to_string(),
                    ));
                }
                k if ANNOTATIONS.contains(&k) || VALIDATIONS.contains(&k) => {}
                other => return Err(at(format!("keyword {other:?} is not supported"))),
            }
        }
        if object.get("type").is_none() {
            return Err(at("must declare \"type\": \"object\"".to_string()));
        }
        let required: Vec<&str> = match object.get("required") {
            None => Vec::new(),
            Some(list) => list
                .as_array()
                .and_then(|items| items.iter().map(serde_json::Value::as_str).collect())
                .ok_or_else(|| at("required must be an array of property names".to_string()))?,
        };
        let declared = match object.get("properties") {
            None => &serde_json::Map::new(),
            Some(serde_json::Value::Object(map)) => map,
            Some(_) => return Err(at("properties must be an object".to_string())),
        };
        if let Some(missing) = required.iter().find(|name| !declared.contains_key(**name)) {
            return Err(at(format!(
                "requires {missing:?}, which properties does not declare"
            )));
        }
        let mut properties = Vec::with_capacity(declared.len());
        for (name, schema) in declared {
            let (accepts, nullable) =
                property(schema).map_err(|what| at(format!("property {name:?}: {what}")))?;
            properties.push(Property {
                name: name.clone(),
                ty: accepts.iceberg_type(),
                required: required.contains(&name.as_str()) && !nullable,
                accepts,
            });
        }
        Ok(Self { properties })
    }

    pub(crate) fn property(&self, name: &str) -> Option<&Property> {
        self.properties.iter().find(|p| p.name == name)
    }
}

impl Property {
    /// The value of `json` in this column, exactly.
    pub(super) fn value(&self, json: &serde_json::Value) -> Result<Value, String> {
        use serde_json::Value as J;
        let mismatch = || format!("a JSON {} is not a {}", typed::kind(json), self.ty);
        let text = || json.as_str().ok_or_else(mismatch);
        match self.accepts {
            Accepts::Integer => match json {
                J::Number(n) => n
                    .as_i64()
                    .or_else(|| {
                        n.as_f64()
                            .filter(|f| f.fract() == 0.0 && f.abs() < 9_007_199_254_740_992.0)
                            .map(|f| f as i64)
                    })
                    .map(Value::Long)
                    .ok_or_else(|| format!("{n} is not a 64-bit integer")),
                _ => Err(mismatch()),
            },
            Accepts::Number => json.as_f64().map(Value::Double).ok_or_else(mismatch),
            Accepts::Boolean => json.as_bool().map(Value::Bool).ok_or_else(mismatch),
            Accepts::Text => Ok(Value::String(text()?.to_string())),
            Accepts::Decimal(scale) => {
                let digits = match json {
                    J::String(s) => s.clone(),
                    // A JSON number with a fraction has been read as a double, which keeps 15
                    // decimal digits; past those it may no longer be the number that was sent.
                    J::Number(n) if n.as_f64().is_some_and(|f| n.is_f64() && !exact(f)) => {
                        return Err(format!(
                            "{n} has more digits than a JSON number carries exactly; send a \
                             decimal as a string"
                        ));
                    }
                    J::Number(n) => n.to_string(),
                    _ => return Err(mismatch()),
                };
                typed::parse_decimal(&digits, MAX_DECIMAL_PRECISION, scale)
                    .map(Value::Decimal)
                    .ok_or_else(|| format!("{digits:?} is not a {}", self.ty))
            }
            Accepts::DateTime | Accepts::Date | Accepts::Time | Accepts::Base64 => {
                let text = text()?;
                let parsed = match self.accepts {
                    Accepts::DateTime => match typed::parse_datetime(text) {
                        Some((micros, Some(offset))) => {
                            Some(Value::Timestamptz(micros - offset * 1_000_000))
                        }
                        _ => None,
                    },
                    Accepts::Date => typed::parse_date(text).map(Value::Date),
                    // A time of day with a zone other than UTC has no zone-free equivalent.
                    Accepts::Time => ["Z", "+00:00"]
                        .iter()
                        .find_map(|utc| text.strip_suffix(utc))
                        .or(Some(text))
                        .and_then(typed::parse_time)
                        .map(Value::Time),
                    _ => base64::engine::general_purpose::STANDARD
                        .decode(text)
                        .ok()
                        .map(Value::Binary),
                };
                parsed.ok_or_else(|| format!("{text:?} is not a {}", self.ty))
            }
            Accepts::Json(kind) if typed::kind(json) == kind => Ok(Value::String(json.to_string())),
            Accepts::Json(_) => Err(mismatch()),
        }
    }
}

/// Whether `number` is short enough to be the decimal it was written as.
fn exact(number: f64) -> bool {
    let text = format!("{number:e}");
    let digits = text.split('e').next().unwrap_or_default();
    number.abs() < 1e15 && digits.bytes().filter(u8::is_ascii_digit).count() <= 15
}

impl Accepts {
    fn iceberg_type(self) -> PrimitiveType {
        match self {
            Self::Integer => PrimitiveType::Long,
            Self::Number => PrimitiveType::Double,
            Self::Boolean => PrimitiveType::Boolean,
            Self::Text | Self::Json(_) => PrimitiveType::String,
            Self::Decimal(scale) => PrimitiveType::Decimal {
                precision: MAX_DECIMAL_PRECISION,
                scale,
            },
            Self::DateTime => PrimitiveType::Timestamptz,
            Self::Date => PrimitiveType::Date,
            Self::Time => PrimitiveType::Time,
            Self::Base64 => PrimitiveType::Binary,
        }
    }
}

/// A property's column kind, and whether it admits null.
fn property(schema: &serde_json::Value) -> Result<(Accepts, bool), String> {
    let object = schema
        .as_object()
        .ok_or_else(|| "is not a schema object".to_string())?;
    let unsupported = object.keys().find(|keyword| {
        !matches!(
            keyword.as_str(),
            "type" | "format" | "multipleOf" | "contentEncoding"
        ) && !ANNOTATIONS.contains(&keyword.as_str())
            && !VALIDATIONS.contains(&keyword.as_str())
    });
    let (ty, nullable) = match object.get("type") {
        Some(serde_json::Value::String(ty)) => (ty.as_str(), false),
        Some(serde_json::Value::Array(types)) => {
            let names: Vec<&str> = types.iter().filter_map(serde_json::Value::as_str).collect();
            match names.as_slice() {
                [ty, "null"] | ["null", ty] if names.len() == types.len() => (*ty, true),
                _ => return Err("type may list one type and \"null\"".to_string()),
            }
        }
        _ => {
            return Err(match unsupported {
                Some(keyword) => format!("keyword {keyword:?} is not supported"),
                None => "declares no \"type\"".to_string(),
            });
        }
    };
    let format = object.get("format").and_then(serde_json::Value::as_str);
    // Nested structure is written as its JSON text, so what is inside it does not matter.
    if matches!(ty, "object" | "array") {
        return Ok((
            Accepts::Json(if ty == "object" { "object" } else { "array" }),
            nullable,
        ));
    }
    if let Some(keyword) = unsupported {
        return Err(format!("keyword {keyword:?} is not supported"));
    }
    let accepts = match (ty, format) {
        ("string" | "number", Some("decimal")) => {
            let step = object.get("multipleOf").ok_or_else(|| {
                "format \"decimal\" needs multipleOf naming the scale (0.01 for two places)"
                    .to_string()
            })?;
            Accepts::Decimal(
                scale_of(step)
                    .ok_or_else(|| format!("multipleOf {step} is not a power of ten at most 1"))?,
            )
        }
        ("integer", _) => Accepts::Integer,
        ("number", _) => Accepts::Number,
        ("boolean", _) => Accepts::Boolean,
        ("string", Some("date-time")) => Accepts::DateTime,
        ("string", Some("date")) => Accepts::Date,
        ("string", Some("time")) => Accepts::Time,
        ("string", _) => match object
            .get("contentEncoding")
            .and_then(serde_json::Value::as_str)
        {
            Some("base64") => Accepts::Base64,
            Some(other) => {
                return Err(format!(
                    "contentEncoding {other:?} is not supported; base64 is"
                ));
            }
            None => Accepts::Text,
        },
        (other, _) => return Err(format!("type {other:?} is not a JSON Schema type")),
    };
    if object.contains_key("contentEncoding") && accepts != Accepts::Base64 {
        return Err("contentEncoding applies to a string".to_string());
    }
    Ok((accepts, nullable))
}

/// `1` → 0, `0.1` → 1, `0.01` → 2, … as written in the schema.
fn scale_of(step: &serde_json::Value) -> Option<u32> {
    let text = step.as_number()?.to_string();
    if text == "1" || text == "1.0" {
        return Some(0);
    }
    if let Some(exponent) = text.strip_prefix("1e-") {
        return exponent
            .parse()
            .ok()
            .filter(|s| *s <= MAX_DECIMAL_PRECISION);
    }
    let zeros = text.strip_prefix("0.")?.strip_suffix('1')?;
    zeros
        .bytes()
        .all(|b| b == b'0')
        .then(|| u32::try_from(zeros.len() + 1).ok())
        .flatten()
        .filter(|s| *s <= MAX_DECIMAL_PRECISION)
}

/// The JSON pointer of the first `$ref` in `doc`.
fn find_ref(doc: &serde_json::Value, path: String) -> Option<String> {
    match doc {
        serde_json::Value::Object(map) => map.iter().find_map(|(key, value)| {
            let here = format!("{path}/{key}");
            if key == "$ref" {
                Some(here)
            } else {
                find_ref(value, here)
            }
        }),
        serde_json::Value::Array(items) => items
            .iter()
            .enumerate()
            .find_map(|(i, value)| find_ref(value, format!("{path}/{i}"))),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn order_placed() -> EventSchema {
        EventSchema::parse(
            "order.placed",
            &json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "required": ["amount", "placed_at"],
                "properties": {
                    "amount": { "type": "string", "format": "decimal", "multipleOf": 0.01 },
                    "placed_at": { "type": "string", "format": "date-time" },
                    "quantity": { "type": "integer", "minimum": 1 },
                    "gift": { "type": ["boolean", "null"] },
                    "lines": { "type": "array", "items": { "type": "object" } },
                    "note": { "type": "string", "maxLength": 200 }
                }
            })
            .to_string(),
        )
        .expect("parses")
    }

    #[test]
    fn properties_become_typed_columns() {
        let schema = order_placed();
        let ty = |name| schema.property(name).map(|p| (p.ty.clone(), p.required));
        assert_eq!(
            ty("amount"),
            Some((
                PrimitiveType::Decimal {
                    precision: 38,
                    scale: 2
                },
                true
            ))
        );
        assert_eq!(ty("placed_at"), Some((PrimitiveType::Timestamptz, true)));
        assert_eq!(ty("quantity"), Some((PrimitiveType::Long, false)));
        assert_eq!(ty("gift"), Some((PrimitiveType::Boolean, false)));
        assert_eq!(ty("lines"), Some((PrimitiveType::String, false)));
    }

    #[test]
    fn values_convert_exactly_or_say_why_not() {
        let schema = order_placed();
        let value = |name, json| schema.property(name).expect("declared").value(&json);
        assert_eq!(value("amount", json!("12.30")), Ok(Value::Decimal(1230)));
        assert_eq!(value("amount", json!(12.3)), Ok(Value::Decimal(1230)));
        assert!(
            value("amount", json!(123456789012345678.25)).is_err(),
            "the double nearest it is another number"
        );
        assert!(value("amount", json!(100000000000000001.5)).is_err());
        assert!(value("amount", json!("1.005")).is_err(), "never rounded");
        assert!(value("amount", json!("abc")).is_err());
        assert_eq!(
            value("placed_at", json!("2026-07-20T12:34:56.789+02:00")),
            Ok(Value::Timestamptz(1_784_543_696_789_000))
        );
        assert!(value("placed_at", json!("2026-07-20T12:34:56")).is_err());
        assert_eq!(value("quantity", json!(3)), Ok(Value::Long(3)));
        assert!(value("quantity", json!("3")).is_err());
        assert!(value("quantity", json!(1.5)).is_err());
        assert_eq!(
            value("lines", json!([{"sku": "a"}])),
            Ok(Value::String(r#"[{"sku":"a"}]"#.to_string()))
        );
    }

    #[test]
    fn a_json_schema_with_an_unsupported_keyword_is_refused() {
        let refused = |schema: serde_json::Value| {
            EventSchema::parse("order.placed", &schema.to_string()).expect_err("refused")
        };
        let error = refused(json!({
            "type": "object",
            "properties": { "amount": { "$ref": "https://example.com/money.json" } }
        }));
        assert!(
            error.contains("order.placed") && error.contains("/properties/amount/$ref"),
            "{error}"
        );
        let error = refused(json!({
            "type": "object",
            "properties": { "amount": { "oneOf": [{ "type": "string" }] } }
        }));
        assert!(
            error.contains("\"amount\"") && error.contains("oneOf"),
            "{error}"
        );
        assert!(
            refused(json!({ "type": "object", "additionalProperties": true }))
                .contains("additionalProperties")
        );
        assert!(refused(json!({ "type": "object", "required": ["x"] })).contains("\"x\""));
        assert!(
            refused(json!({ "type": "object", "properties": { "n": {} } })).contains("no \"type\"")
        );
        assert!(
            refused(json!({ "type": "object", "properties": {
                "n": { "type": "string", "format": "decimal", "multipleOf": 0.05 }
            }}))
            .contains("power of ten")
        );
    }

    #[test]
    fn multiple_of_names_the_scale() {
        for (step, scale) in [
            (json!(1), 0),
            (json!(0.1), 1),
            (json!(0.01), 2),
            (json!(1e-7), 7),
        ] {
            assert_eq!(scale_of(&step), Some(scale), "{step}");
        }
        assert_eq!(scale_of(&json!(0.05)), None);
        assert_eq!(scale_of(&json!(10)), None);
    }
}
