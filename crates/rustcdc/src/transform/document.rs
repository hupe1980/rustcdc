//! Opening the text of a JSON column without changing its numbers.
//!
//! `serde_json` holds a number with a fraction, or one past 64 bits, as a double. Money and long
//! identifiers do not fit one. Its `arbitrary_precision` feature would hold them, but a library
//! that turns it on changes how every crate in the program reads numbers.

use std::fmt;

use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
use serde_json::{Map, Value, value::RawValue};

/// As deep as `serde_json` itself goes.
const MAX_DEPTH: usize = 128;

/// The value of a JSON document. A number a 64-bit integer or a double would change arrives as
/// its text, as a `NUMERIC` column does. `None` when the text is no JSON document.
pub(super) fn parse(text: &str) -> Option<Value> {
    if may_not_fit(text) {
        exact(serde_json::from_str(text).ok()?, 0)
    } else {
        serde_json::from_str(text).ok()
    }
}

/// Whether a number in `text` could have more digits or a larger exponent than a double holds.
/// Digits in a string count too, which only costs the slower path.
fn may_not_fit(text: &str) -> bool {
    let mut digits = 0;
    for byte in text.bytes() {
        match byte {
            b'0'..=b'9' => digits += 1,
            b'.' | b'-' | b'+' => {}
            b'e' | b'E' if digits > 0 => return true,
            _ => digits = 0,
        }
        if digits > 15 {
            return true;
        }
    }
    false
}

fn exact(raw: &RawValue, depth: usize) -> Option<Value> {
    if depth > MAX_DEPTH {
        return None;
    }
    match open(raw)? {
        Opened::Object(members) => members
            .into_iter()
            .map(|(key, member)| Some((key, exact(member, depth + 1)?)))
            .collect::<Option<Map<_, _>>>()
            .map(Value::Object),
        Opened::Array(items) => items
            .into_iter()
            .map(|item| exact(item, depth + 1))
            .collect::<Option<Vec<_>>>()
            .map(Value::Array),
        Opened::Scalar(text) => match serde_json::from_str(text) {
            Ok(Value::Number(number)) if number.is_f64() && !same(text, number.as_f64()?) => {
                Some(Value::String(text.to_string()))
            }
            Ok(value) => Some(value),
            // Valid JSON whose exponent no double has.
            Err(_) if !text.starts_with('"') => Some(Value::String(text.to_string())),
            Err(_) => None,
        },
    }
}

/// Whether `number` is the decimal `text` writes.
fn same(text: &str, number: f64) -> bool {
    decimal(text) == decimal(&format!("{number:e}"))
}

/// The significant digits of a number and the exponent of the last one.
fn decimal(text: &str) -> (String, i64) {
    let text = text.trim_start_matches('-');
    let (number, exponent) = text.split_once(['e', 'E']).unwrap_or((text, "0"));
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let all = format!("{whole}{fraction}");
    let digits = all.trim_end_matches('0');
    let dropped = (all.len() - digits.len()) as i64;
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return (String::new(), 0);
    }
    let exponent = exponent.parse().unwrap_or(i64::MAX / 2);
    (
        digits.to_string(),
        exponent - fraction.len() as i64 + dropped,
    )
}

/// One level of a document. What lies below it is still text.
pub(super) enum Opened<'a> {
    /// In the order written, a repeated key included.
    Object(Vec<(String, &'a RawValue)>),
    Array(Vec<&'a RawValue>),
    Scalar(&'a str),
}

pub(super) fn open(raw: &RawValue) -> Option<Opened<'_>> {
    let text = raw.get();
    match text.as_bytes().first()? {
        b'{' => {
            let Members(members) = serde_json::from_str(text).ok()?;
            Some(Opened::Object(members))
        }
        b'[' => serde_json::from_str(text).ok().map(Opened::Array),
        _ => Some(Opened::Scalar(text)),
    }
}

struct Members<'a>(Vec<(String, &'a RawValue)>);

impl<'de: 'a, 'a> Deserialize<'de> for Members<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Collect;
        impl<'de> Visitor<'de> for Collect {
            type Value = Members<'de>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut members = Vec::new();
                while let Some(member) = map.next_entry()? {
                    members.push(member);
                }
                Ok(Members(members))
            }
        }
        deserializer.deserialize_map(Collect)
    }
}

/// Rewrite the document in `raw`. `replace` is asked about every node, from the outside in, with
/// its path below `path`: `Some` is the text that takes its place, `None` leaves it, and then its
/// children are asked. `None` when nothing was replaced; what was not is copied as written.
pub(super) fn rewrite<E>(
    raw: &RawValue,
    path: &mut String,
    replace: &mut impl FnMut(&str, &RawValue) -> Result<Option<String>, E>,
) -> Result<Option<String>, E> {
    if let Some(text) = replace(path, raw)? {
        return Ok(Some(text));
    }
    let (brackets, children): (_, Vec<(String, Option<String>, &RawValue)>) = match open(raw) {
        Some(Opened::Object(members)) => (
            ('{', '}'),
            members
                .into_iter()
                .map(|(key, member)| {
                    let written = Value::String(key.clone()).to_string();
                    (key, Some(written), member)
                })
                .collect(),
        ),
        Some(Opened::Array(items)) => (
            ('[', ']'),
            items
                .into_iter()
                .enumerate()
                .map(|(index, item)| (index.to_string(), None, item))
                .collect(),
        ),
        _ => return Ok(None),
    };
    let mut changed = false;
    let mut out = String::from(brackets.0);
    for (index, (step, key, child)) in children.into_iter().enumerate() {
        let parent = path.len();
        path.push('.');
        path.push_str(&step);
        let rewritten = rewrite(child, path, replace)?;
        path.truncate(parent);
        changed |= rewritten.is_some();
        if index > 0 {
            out.push(',');
        }
        if let Some(key) = key {
            out.push_str(&key);
            out.push(':');
        }
        out.push_str(rewritten.as_deref().unwrap_or(child.get()));
    }
    out.push(brackets.1);
    Ok(changed.then_some(out))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// The slow path and `serde_json` agree wherever a double holds the number.
    #[test]
    fn a_number_a_double_would_change_arrives_as_its_text() {
        for (text, expected) in [
            ("1.5", json!(1.5)),
            ("1.50", json!(1.5)),
            ("-0.30000000000000004", json!(-0.30000000000000004)),
            ("18446744073709551615", json!(u64::MAX)),
            ("-9223372036854775808", json!(i64::MIN)),
            ("1e3", json!(1000.0)),
            ("0.000", json!(0.0)),
            ("18446744073709551616", json!("18446744073709551616")),
            (
                "12345678901234567890.123456789",
                json!("12345678901234567890.123456789"),
            ),
            ("1e400", json!("1e400")),
        ] {
            let document = format!(r#"{{"a":[{text}],"b":"0123456789012345678"}}"#);
            assert_eq!(
                parse(&document),
                Some(json!({"a": [expected], "b": "0123456789012345678"})),
                "{text}"
            );
        }
        assert_eq!(parse(r#"{"a":12345678901234567890.5"#), None);
        assert_eq!(parse("{a@x,b@y}"), None);
    }

    #[test]
    fn a_document_nested_past_the_limit_is_refused() {
        let nested = |levels: usize| format!("{}1.5e2{}", "[".repeat(levels), "]".repeat(levels));
        assert!(parse(&nested(100)).is_some());
        assert_eq!(parse(&nested(100_000)), None);
    }
}
