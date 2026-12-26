//! Debezium-compatible change-event JSON for PostgreSQL rows (**experimental**).
//!
//! [`DebeziumJsonCodec`] writes what Debezium's PostgreSQL connector writes with schemas
//! disabled, typing every value from the row's own [`RowShape`], so consumers written against
//! Debezium read rustcdc's records unchanged. The target is **Debezium 3.6.0.Final**, pinned by
//! a golden corpus in `fixtures/debezium_json/`.
//!
//! Behind the `debezium-json` feature and outside the 1.0 compatibility promise: it tracks
//! another project's format. What it maps, what differs from Debezium and what it refuses is on
//! the [Debezium-compatible JSON](https://hupe1980.github.io/rustcdc/docs/debezium-json/) page.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::Serialize;
use serde::ser::SerializeMap;
use serde_json::{Number, Value, json};

use crate::codec::{Codec, CodecDelivery, CodecOutput};
use crate::core::{BeforeImage, Error, Event, Operation, Result, RowShape, ShapeColumn};

/// Debezium's default placeholder for a value the source did not send.
pub const DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER: &str = "__debezium_unavailable_value";

/// How `numeric` and `money` values are written; Debezium's `decimal.handling.mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum DecimalHandlingMode {
    /// The exact decimal as a JSON string (default).
    #[default]
    String,
    /// A JSON number, rounded to the nearest `f64`.
    Double,
}

/// Encodes PostgreSQL row events as Debezium change-event JSON. See the module docs.
///
/// ```
/// # #[cfg(feature = "debezium-json")] {
/// use rustcdc::codec::{Codec, DebeziumJsonCodec};
///
/// let codec = DebeziumJsonCodec::new("inventory", "postgres");
/// assert!(codec.delivery().unkeyed_when_keyless);
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct DebeziumJsonCodec {
    name: String,
    database: String,
    decimal: DecimalHandlingMode,
    placeholder: String,
}

impl DebeziumJsonCodec {
    /// A codec whose `source.name` is `name` (Debezium's `topic.prefix`) and whose
    /// `source.db` is `database`.
    pub fn new(name: impl Into<String>, database: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            database: database.into(),
            decimal: DecimalHandlingMode::default(),
            placeholder: DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER.to_string(),
        }
    }

    /// Set `decimal.handling.mode`.
    #[must_use]
    pub fn with_decimal_handling_mode(mut self, mode: DecimalHandlingMode) -> Self {
        self.decimal = mode;
        self
    }

    /// Set the placeholder written for an unchanged TOASTed value.
    #[must_use]
    pub fn with_unavailable_value_placeholder(mut self, placeholder: impl Into<String>) -> Self {
        self.placeholder = placeholder.into();
        self
    }

    fn key(&self, event: &Event) -> Result<Option<Value>> {
        match event.op {
            Operation::Message => {
                let prefix = message_field(event, "prefix")?;
                Ok(Some(json!({ "prefix": prefix })))
            }
            Operation::Truncate | Operation::SchemaChange => Ok(None),
            _ => {
                let Some(keys) = event.primary_key.as_deref().filter(|keys| !keys.is_empty())
                else {
                    return Ok(None);
                };
                let shape = shape_of(event)?;
                let row = match event.op {
                    Operation::Delete => event.before.row(),
                    _ => event.after.as_ref().or_else(|| event.before.row()),
                };
                let Some(row) = row.and_then(Value::as_object) else {
                    return Ok(None);
                };
                let mut key = Ordered::default();
                for name in keys {
                    let column = column(shape, name, event)?;
                    let value = row.get(name).ok_or_else(|| {
                        encode_error(
                            event,
                            format!("key column `{name}` is missing from the row"),
                        )
                    })?;
                    key.push(name, self.value(column, value, event)?);
                }
                Ok(Some(serde_json::to_value(key)?))
            }
        }
    }

    fn row(
        &self,
        event: &Event,
        row: &serde_json::Map<String, Value>,
        unavailable: &[String],
    ) -> Result<Value> {
        let shape = shape_of(event)?;
        let mut out = Ordered::default();
        for column in columns(shape, event)? {
            let value = if unavailable.iter().any(|name| name == &column.name) {
                self.placeholder_for(column, event)?
            } else {
                match row.get(&column.name) {
                    Some(value) => self.value(column, value, event)?,
                    // A key-only pre-image: Debezium writes every other column as null.
                    None => Value::Null,
                }
            };
            out.push(&column.name, value);
        }
        Ok(serde_json::to_value(out)?)
    }

    fn before(&self, event: &Event) -> Result<Value> {
        match &event.before {
            BeforeImage::Unavailable => Ok(Value::Null),
            BeforeImage::KeyOnly { key } => self.row(event, object(key, event)?, &[]),
            BeforeImage::Full {
                row,
                unavailable_columns,
            } => self.row(event, object(row, event)?, unavailable_columns),
        }
    }

    fn after(&self, event: &Event) -> Result<Value> {
        match &event.after {
            None => Ok(Value::Null),
            Some(row) => self.row(event, object(row, event)?, &event.unavailable_columns),
        }
    }

    fn source(&self, event: &Event) -> Value {
        let snapshot = event.snapshot.is_some();
        let ts_ms = if event.source.timestamp == 0 {
            event.ts
        } else {
            event.source.timestamp
        };
        let lsn = (!snapshot)
            .then(|| parse_lsn(&event.source.offset))
            .flatten();
        let mut source = Ordered::default();
        source.push(
            "version",
            Value::String(concat!("rustcdc-", env!("CARGO_PKG_VERSION")).to_string()),
        );
        source.push("connector", json!("postgresql"));
        source.push("name", json!(self.name));
        source.push("ts_ms", json!(ts_ms));
        source.push("snapshot", json!(if snapshot { "true" } else { "false" }));
        source.push("db", json!(self.database));
        source.push("sequence", Value::Null);
        source.push("ts_us", json!(ts_ms.saturating_mul(1_000)));
        source.push("ts_ns", json!(ts_ms.saturating_mul(1_000_000)));
        let (schema, table) = match event.op {
            Operation::Message => (String::new(), String::new()),
            _ => (
                event.schema.clone().unwrap_or_default(),
                event.table.clone(),
            ),
        };
        source.push("schema", json!(schema));
        source.push("table", json!(table));
        let tx_id = (!snapshot)
            .then(|| event.transaction.as_ref().map(|tx| tx.tx_id))
            .flatten();
        source.push("txId", json!(tx_id));
        source.push("lsn", json!(lsn));
        source.push("xmin", Value::Null);
        source.push("origin", Value::Null);
        source.push("origin_lsn", Value::Null);
        serde_json::to_value(source).unwrap_or(Value::Null)
    }

    fn envelope(&self, event: &Event) -> Result<Value> {
        let (ts_ms, ts_us, ts_ns) = processing_time();
        let mut value = Ordered::default();
        if event.op == Operation::Message {
            let content = message_field(event, "content")?;
            let content = match message_field(event, "content_encoding")?.as_str() {
                "base64" => content,
                _ => BASE64.encode(content.as_bytes()),
            };
            value.push("op", json!("m"));
            value.push("ts_ms", json!(ts_ms));
            value.push("source", self.source(event));
            value.push("transaction", Value::Null);
            value.push(
                "message",
                json!({ "prefix": message_field(event, "prefix")?, "content": content }),
            );
            return Ok(serde_json::to_value(value)?);
        }
        let op = match event.op {
            Operation::Insert => "c",
            Operation::Update => "u",
            Operation::Delete => "d",
            Operation::Read => "r",
            Operation::Truncate => "t",
            other => {
                return Err(encode_error(
                    event,
                    format!("Debezium has no record for a `{other}` event"),
                ));
            }
        };
        let (before, after) = match event.op {
            Operation::Truncate => (Value::Null, Value::Null),
            _ => (self.before(event)?, self.after(event)?),
        };
        value.push("before", before);
        value.push("after", after);
        value.push("source", self.source(event));
        value.push("transaction", Value::Null);
        value.push("op", json!(op));
        value.push("ts_ms", json!(ts_ms));
        value.push("ts_us", json!(ts_us));
        value.push("ts_ns", json!(ts_ns));
        Ok(serde_json::to_value(value)?)
    }

    /// One column value, typed from its declared type.
    fn value(&self, column: &ShapeColumn, value: &Value, event: &Event) -> Result<Value> {
        let text = match value {
            Value::Null => return Ok(Value::Null),
            Value::String(text) => text.as_str(),
            other => {
                return Err(encode_error(
                    event,
                    format!(
                        "column `{}` holds {other}, not the source's text form",
                        column.name
                    ),
                ));
            }
        };
        let declared = DeclaredType::parse(&column.data_type);
        let typed = match declared.element {
            Some(element) => self.array(element, text),
            None => self.scalar(&declared, text),
        };
        typed.map_err(|reason| {
            encode_error(
                event,
                format!("column `{}` ({}): {reason}", column.name, column.data_type),
            )
        })
    }

    fn scalar(
        &self,
        declared: &DeclaredType<'_>,
        text: &str,
    ) -> std::result::Result<Value, String> {
        Ok(match declared.base {
            "smallint" | "integer" | "bigint" => Value::Number(
                text.parse::<i64>()
                    .map_err(|e| format!("not an integer: {e}"))?
                    .into(),
            ),
            "oid" => Value::Number(
                text.parse::<u32>()
                    .map_err(|e| format!("not an oid: {e}"))?
                    .into(),
            ),
            "real" | "double precision" => float(text)?,
            "numeric" => match (self.decimal, text) {
                (DecimalHandlingMode::String, "NaN") => json!("NAN"),
                (DecimalHandlingMode::String, _) => json!(text),
                (DecimalHandlingMode::Double, _) => float(text)?,
            },
            "money" => {
                let decimal = money(text)?;
                match self.decimal {
                    DecimalHandlingMode::String => json!(decimal),
                    DecimalHandlingMode::Double => float(&decimal)?,
                }
            }
            "boolean" => match text {
                "t" => Value::Bool(true),
                "f" => Value::Bool(false),
                _ => return Err("not a boolean".to_string()),
            },
            "date" => json!(date_days(text)?),
            "timestamp with time zone" => json!(timestamptz(text)?),
            "timestamp without time zone" => json!(timestamp(text, declared.precision)?),
            "time without time zone" => {
                let micros = time_micros(text)?;
                match declared.precision {
                    Some(p) if p <= 3 => json!(micros / 1_000),
                    _ => json!(micros),
                }
            }
            "time with time zone" => json!(timetz(text)?),
            "interval" => json!(interval_micros(text)?),
            "bytea" => json!(BASE64.encode(bytea(text)?)),
            "point" => point(text)?,
            // An extension's type carries its schema when that is not on the search path.
            unsupported
                if UNSUPPORTED.contains(&unsupported.rsplit('.').next().unwrap_or_default()) =>
            {
                return Err(format!(
                    "Debezium does not write `{unsupported}` as text, and this codec does not \
                     reproduce its form"
                ));
            }
            // json, jsonb, uuid, text, character varying, character, enums, inet, cidr,
            // macaddr, xml, ranges: Debezium writes the text form. A type this codec does not
            // know, such as a composite, is indistinguishable from an enum here and is written
            // the same way.
            _ => json!(text),
        })
    }

    fn array(&self, element: &str, text: &str) -> std::result::Result<Value, String> {
        let element_type = DeclaredType::parse(element);
        if !ARRAY_ELEMENTS.contains(&element_type.base) {
            return Err(format!(
                "arrays of `{element}` are not reproduced by this codec"
            ));
        }
        let parsed = parse_array(text)?;
        let Array::Flat(items) = parsed else {
            // Debezium cannot represent a multi-dimensional array: one null per outer item.
            let Array::Nested(outer) = parsed else {
                unreachable!()
            };
            return Ok(Value::Array(vec![Value::Null; outer]));
        };
        if element_type.base == "numeric" && items.iter().any(|item| item.as_deref() == Some("NaN"))
        {
            return Ok(Value::Null);
        }
        items
            .into_iter()
            .map(|item| match item {
                None => Ok(Value::Null),
                Some(item) => self.scalar(&element_type, &item),
            })
            .collect::<std::result::Result<Vec<_>, _>>()
            .map(Value::Array)
    }

    /// Debezium's typed placeholder for an unchanged TOASTed column.
    fn placeholder_for(&self, column: &ShapeColumn, event: &Event) -> Result<Value> {
        let declared = DeclaredType::parse(&column.data_type);
        Ok(match (declared.base, declared.element) {
            (_, Some(element)) => match DeclaredType::parse(element).base {
                "smallint" | "integer" | "bigint" => Value::Array(
                    self.placeholder
                        .bytes()
                        .map(|byte| Value::Number(byte.into()))
                        .collect(),
                ),
                "text" | "character varying" | "character" => {
                    json!([self.placeholder])
                }
                other => {
                    return Err(encode_error(
                        event,
                        format!(
                            "column `{}`: no Debezium placeholder is reproduced for an \
                             unchanged `{other}[]`",
                            column.name
                        ),
                    ));
                }
            },
            ("bytea", None) => json!(BASE64.encode(self.placeholder.as_bytes())),
            _ => json!(self.placeholder),
        })
    }
}

impl Codec for DebeziumJsonCodec {
    fn encode(&self, event: &Event) -> Result<CodecOutput> {
        let key = self
            .key(event)?
            .map(|key| serde_json::to_vec(&key))
            .transpose()?;
        let value = serde_json::to_vec(&self.envelope(event)?)?;
        Ok(CodecOutput::new(key, value, "application/json"))
    }

    fn content_type(&self) -> &'static str {
        "application/json"
    }

    fn delivery(&self) -> CodecDelivery {
        CodecDelivery {
            unkeyed_when_keyless: true,
            split_key_changes: true,
            skip_schema_changes: true,
        }
    }
}

/// Built-in types whose Debezium form is not their text, and which this codec does not
/// reproduce: refused rather than written as text a consumer would misread.
const UNSUPPORTED: &[&str] = &[
    "line",
    "lseg",
    "box",
    "path",
    "polygon",
    "circle",
    "geometry",
    "geography",
    "hstore",
    "bit",
    "bit varying",
    "tsvector",
    "tsquery",
    "vector",
    "halfvec",
    "sparsevec",
];

/// Array element types whose Debezium form the corpus pins.
const ARRAY_ELEMENTS: &[&str] = &[
    "text",
    "character varying",
    "character",
    "smallint",
    "integer",
    "bigint",
    "numeric",
    "boolean",
    "date",
    "uuid",
];

/// A declared type split into its base name, its precision and, for an array, its element.
struct DeclaredType<'a> {
    base: &'a str,
    precision: Option<u32>,
    element: Option<&'a str>,
}

impl<'a> DeclaredType<'a> {
    /// `numeric(12,4)` → `numeric`; `timestamp(3) without time zone` → base
    /// `timestamp without time zone`, precision 3; `integer[]` → element `integer`.
    fn parse(declared: &'a str) -> DeclaredType<'a> {
        if let Some(element) = declared.strip_suffix("[]") {
            return DeclaredType {
                base: declared,
                precision: None,
                element: Some(element),
            };
        }
        let Some(open) = declared.find('(') else {
            return DeclaredType {
                base: declared,
                precision: None,
                element: None,
            };
        };
        let close = declared[open..]
            .find(')')
            .map_or(declared.len(), |i| open + i);
        let precision = declared[open + 1..close]
            .split(',')
            .next()
            .and_then(|p| p.trim().parse().ok());
        let base = match &declared[close + 1..] {
            " without time zone" if declared.starts_with("timestamp") => {
                "timestamp without time zone"
            }
            " with time zone" if declared.starts_with("timestamp") => "timestamp with time zone",
            " without time zone" if declared.starts_with("time") => "time without time zone",
            " with time zone" if declared.starts_with("time") => "time with time zone",
            _ => declared[..open].trim_end(),
        };
        DeclaredType {
            base,
            precision,
            element: None,
        }
    }
}

/// A JSON object that keeps its keys in insertion order, as Debezium writes them.
#[derive(Default)]
struct Ordered(Vec<(String, Value)>);

impl Ordered {
    fn push(&mut self, key: &str, value: Value) {
        self.0.push((key.to_string(), value));
    }
}

impl Serialize for Ordered {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in &self.0 {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

fn encode_error(event: &Event, reason: String) -> Error {
    Error::SerializationError(format!(
        "debezium_json cannot encode the {} event of {}: {reason}",
        event.op,
        event.qualified_table_name()
    ))
}

fn shape_of(event: &Event) -> Result<&RowShape> {
    event.shape.as_deref().ok_or_else(|| {
        encode_error(
            event,
            "the row carries no shape, so its values cannot be typed; a transform that \
             reshapes rows, or `row_shape = \"id\"`, removes it"
                .to_string(),
        )
    })
}

fn columns<'a>(shape: &'a RowShape, event: &Event) -> Result<&'a [ShapeColumn]> {
    shape.columns().ok_or_else(|| {
        encode_error(
            event,
            "the row carries only its shape's id, not its columns".to_string(),
        )
    })
}

fn column<'a>(shape: &'a RowShape, name: &str, event: &Event) -> Result<&'a ShapeColumn> {
    columns(shape, event)?
        .iter()
        .find(|column| column.name == name)
        .ok_or_else(|| encode_error(event, format!("column `{name}` is not in the row's shape")))
}

fn object<'a>(row: &'a Value, event: &Event) -> Result<&'a serde_json::Map<String, Value>> {
    row.as_object()
        .ok_or_else(|| encode_error(event, "the row image is not an object".to_string()))
}

fn message_field(event: &Event, field: &str) -> Result<String> {
    event
        .after
        .as_ref()
        .and_then(|after| after.get(field))
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| encode_error(event, format!("the message has no `{field}`")))
}

fn processing_time() -> (u64, u64, u128) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    (
        u64::try_from(now.as_millis()).unwrap_or(u64::MAX),
        u64::try_from(now.as_micros()).unwrap_or(u64::MAX),
        now.as_nanos(),
    )
}

/// `0/16B6A70` → 23816816.
fn parse_lsn(offset: &str) -> Option<u64> {
    let (high, low) = offset.split_once('/')?;
    let high = u64::from_str_radix(high, 16).ok()?;
    let low = u64::from_str_radix(low, 16).ok()?;
    Some((high << 32) | low)
}

/// Debezium writes `NaN` and the infinities of `real` and `double precision` as strings.
fn float(text: &str) -> std::result::Result<Value, String> {
    match text {
        "NaN" | "Infinity" | "-Infinity" => Ok(json!(text)),
        _ => text
            .parse::<f64>()
            .ok()
            .and_then(Number::from_f64)
            .map(Value::Number)
            .ok_or_else(|| "not a number".to_string()),
    }
}

/// `$1,234.56` / `-$99.99` → `1234.56` / `-99.99`.
///
/// PostgreSQL writes `money` in `lc_monetary`'s format. Only the C/English form, a `$`
/// and `,` grouping, is read; anything else fails rather than being guessed at.
fn money(text: &str) -> std::result::Result<String, String> {
    let (negative, rest) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let digits: String = rest
        .strip_prefix('$')
        .ok_or_else(|| "money is read only in the C locale's `$1,234.56` form".to_string())?
        .chars()
        .filter(|&c| c != ',')
        .collect();
    if digits.is_empty() || !digits.chars().all(|c| c.is_ascii_digit() || c == '.') {
        return Err("money is read only in the C locale's `$1,234.56` form".to_string());
    }
    Ok(if negative {
        format!("-{digits}")
    } else {
        digits
    })
}

/// Days from 1970-01-01 to a proleptic Gregorian date (Howard Hinnant's algorithm).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year - era * 400;
    let mp = (i64::from(month) + 9) % 12;
    let doy = (153 * mp + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// `YYYY-MM-DD` (DateStyle ISO), returning (days since epoch, rest of the text).
fn parse_date(text: &str) -> std::result::Result<(i64, &str), String> {
    let bad = || "not an ISO date".to_string();
    // Only ASCII is sliced by byte index; anything else is not this format.
    if !text.is_ascii() || text.len() < 10 || text.ends_with(" BC") {
        return Err(bad());
    }
    let year: i64 = text[..4].parse().map_err(|_| bad())?;
    let month: u32 = text[5..7].parse().map_err(|_| bad())?;
    let day: u32 = text[8..10].parse().map_err(|_| bad())?;
    if &text[4..5] != "-" || &text[7..8] != "-" || !(1..=12).contains(&month) || day == 0 {
        return Err(bad());
    }
    Ok((days_from_civil(year, month, day), &text[10..]))
}

fn date_days(text: &str) -> std::result::Result<i64, String> {
    // Debezium's values for the infinities, as 3.6.0 writes them.
    match text {
        "infinity" => Ok(-2_147_472_692),
        "-infinity" => Ok(-2_147_472_691),
        _ => match parse_date(text)? {
            (days, "") => Ok(days),
            _ => Err("not an ISO date".to_string()),
        },
    }
}

/// `HH:MM:SS[.ffffff]` → microseconds since midnight, and the rest of the text.
fn parse_time(text: &str) -> std::result::Result<(i64, &str), String> {
    let bad = || "not an ISO time".to_string();
    if !text.is_ascii() || text.len() < 8 || &text[2..3] != ":" || &text[5..6] != ":" {
        return Err(bad());
    }
    let hours: i64 = text[..2].parse().map_err(|_| bad())?;
    let minutes: i64 = text[3..5].parse().map_err(|_| bad())?;
    let seconds: i64 = text[6..8].parse().map_err(|_| bad())?;
    let mut rest = &text[8..];
    let mut micros = 0;
    if let Some(fraction) = rest.strip_prefix('.') {
        let len = fraction
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(fraction.len());
        if len == 0 || len > 6 {
            return Err(bad());
        }
        micros = fraction[..len].parse::<i64>().map_err(|_| bad())? * 10_i64.pow(6 - len as u32);
        rest = &fraction[len..];
    }
    Ok((
        ((hours * 60 + minutes) * 60 + seconds) * 1_000_000 + micros,
        rest,
    ))
}

/// `+HH[:MM[:SS]]` → seconds east of UTC.
fn parse_offset(text: &str) -> std::result::Result<i64, String> {
    let bad = || "not a UTC offset".to_string();
    let (sign, rest) = match text.as_bytes().first() {
        Some(b'+') => (1, &text[1..]),
        Some(b'-') => (-1, &text[1..]),
        _ => return Err(bad()),
    };
    let mut seconds = 0;
    for (i, part) in rest.split(':').enumerate() {
        if i > 2 || part.len() != 2 {
            return Err(bad());
        }
        let part: i64 = part.parse().map_err(|_| bad())?;
        seconds += part * [3_600, 60, 1][i];
    }
    Ok(sign * seconds)
}

const MICROS_PER_DAY: i64 = 86_400_000_000;

fn timestamptz(text: &str) -> std::result::Result<String, String> {
    if text == "infinity" || text == "-infinity" {
        return Ok(text.to_string());
    }
    let (days, rest) = parse_date(text)?;
    let rest = rest.strip_prefix(' ').ok_or("not an ISO timestamp")?;
    let (micros, rest) = parse_time(rest)?;
    let utc = days * MICROS_PER_DAY + micros - parse_offset(rest)? * 1_000_000;
    let (days, micros) = (
        utc.div_euclid(MICROS_PER_DAY),
        utc.rem_euclid(MICROS_PER_DAY),
    );
    let (year, month, day) = civil_from_days(days);
    let seconds = micros / 1_000_000;
    Ok(format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:06}Z",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60,
        micros % 1_000_000
    ))
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// Epoch microseconds, or milliseconds for a precision of 3 or less: Debezium's adaptive
/// `MicroTimestamp` and `Timestamp`.
fn timestamp(text: &str, precision: Option<u32>) -> std::result::Result<i64, String> {
    let millis = precision.is_some_and(|p| p <= 3);
    // Debezium's values for the infinities, as 3.6.0 writes them.
    let micros = match text {
        "infinity" => 9_223_372_036_825_200_000,
        "-infinity" => -9_223_372_036_832_400_000,
        _ => {
            let (days, rest) = parse_date(text)?;
            let rest = rest.strip_prefix(' ').ok_or("not an ISO timestamp")?;
            match parse_time(rest)? {
                (micros, "") => days * MICROS_PER_DAY + micros,
                _ => return Err("not an ISO timestamp".to_string()),
            }
        }
    };
    Ok(if millis { micros / 1_000 } else { micros })
}

fn time_micros(text: &str) -> std::result::Result<i64, String> {
    match parse_time(text)? {
        (micros, "") => Ok(micros),
        _ => Err("not an ISO time".to_string()),
    }
}

/// `13:14:15.5+02` → `11:14:15.5Z`: Debezium's `ZonedTime`, the fraction as written.
fn timetz(text: &str) -> std::result::Result<String, String> {
    let (micros, rest) = parse_time(text)?;
    let fraction = text[8..text.len() - rest.len()].to_string();
    let utc = (micros / 1_000_000 - parse_offset(rest)?).rem_euclid(86_400);
    Ok(format!(
        "{:02}:{:02}:{:02}{fraction}Z",
        utc / 3_600,
        utc / 60 % 60,
        utc % 60
    ))
}

/// PostgreSQL's `postgres` interval style → microseconds, with Debezium's 365.25-day
/// year and 30.4375-day month.
fn interval_micros(text: &str) -> std::result::Result<i64, String> {
    // 30.4375 days, in seconds, is whole: 2 629 800.
    const MONTH_MICROS: i128 = 2_629_800_000_000;
    let bad = || "not an interval in the `postgres` style".to_string();
    let mut total: i128 = 0;
    let mut words = text.split_whitespace().peekable();
    while let Some(word) = words.next() {
        if word.contains(':') {
            let (negative, clock) = match word.strip_prefix('-') {
                Some(clock) => (true, clock),
                None => (false, word.strip_prefix('+').unwrap_or(word)),
            };
            let (micros, rest) = parse_time(clock)?;
            if !rest.is_empty() {
                return Err(bad());
            }
            total += i128::from(if negative { -micros } else { micros });
            continue;
        }
        let count: i128 = word.parse().map_err(|_| bad())?;
        let unit = words.next().ok_or_else(bad)?;
        total += count
            * match unit.trim_end_matches('s') {
                "year" => 12 * MONTH_MICROS,
                "mon" => MONTH_MICROS,
                "day" => i128::from(MICROS_PER_DAY),
                _ => return Err(bad()),
            };
    }
    i64::try_from(total).map_err(|_| "interval out of range".to_string())
}

/// `(1.5,2)` → Debezium's `Point`: the coordinates and a little-endian WKB point.
fn point(text: &str) -> std::result::Result<Value, String> {
    let bad = || "not a point".to_string();
    let (x, y) = text
        .strip_prefix('(')
        .and_then(|rest| rest.strip_suffix(')'))
        .and_then(|inner| inner.split_once(','))
        .ok_or_else(bad)?;
    let x: f64 = x.trim().parse().map_err(|_| bad())?;
    let y: f64 = y.trim().parse().map_err(|_| bad())?;
    let mut wkb = vec![1u8];
    wkb.extend_from_slice(&1u32.to_le_bytes());
    wkb.extend_from_slice(&x.to_le_bytes());
    wkb.extend_from_slice(&y.to_le_bytes());
    Ok(json!({ "x": x, "y": y, "wkb": BASE64.encode(wkb), "srid": null }))
}

/// `\x00ff10` → bytes. Only `bytea_output = hex` is read.
fn bytea(text: &str) -> std::result::Result<Vec<u8>, String> {
    let hex = text
        .strip_prefix("\\x")
        .ok_or("bytea is read only in the `hex` output format")?;
    if !hex.is_ascii() || hex.len() % 2 != 0 {
        return Err("not an even run of hex digits".to_string());
    }
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).map_err(|e| e.to_string()))
        .collect()
}

enum Array {
    /// The elements, `None` for `NULL`.
    Flat(Vec<Option<String>>),
    /// A multi-dimensional array, with its number of outer elements.
    Nested(usize),
}

/// A PostgreSQL array literal: `{a,"b c",NULL}`, `{{1,2},{3,4}}`.
fn parse_array(text: &str) -> std::result::Result<Array, String> {
    let bad = || "not an array literal".to_string();
    let inner = text
        .strip_prefix('{')
        .and_then(|rest| rest.strip_suffix('}'))
        .ok_or_else(bad)?;
    if inner.starts_with('{') {
        let mut depth = 0usize;
        let mut outer = 0usize;
        let mut quoted = false;
        let mut escaped = false;
        for c in inner.chars() {
            match (quoted, escaped, c) {
                (_, true, _) => escaped = false,
                (true, false, '\\') => escaped = true,
                (_, false, '"') => quoted = !quoted,
                (false, false, '{') => {
                    if depth == 0 {
                        outer += 1;
                    }
                    depth += 1;
                }
                (false, false, '}') => depth = depth.checked_sub(1).ok_or_else(bad)?,
                _ => {}
            }
        }
        return Ok(Array::Nested(outer));
    }
    let mut items = Vec::new();
    if inner.is_empty() {
        return Ok(Array::Flat(items));
    }
    let mut chars = inner.chars().peekable();
    loop {
        let item = if chars.peek() == Some(&'"') {
            chars.next();
            let mut item = String::new();
            loop {
                match chars.next().ok_or_else(bad)? {
                    '\\' => item.push(chars.next().ok_or_else(bad)?),
                    '"' => break,
                    c => item.push(c),
                }
            }
            Some(item)
        } else {
            let mut item = String::new();
            while let Some(&c) = chars.peek() {
                if c == ',' {
                    break;
                }
                item.push(c);
                chars.next();
            }
            (!item.eq_ignore_ascii_case("NULL")).then_some(item)
        };
        items.push(item);
        match chars.next() {
            None => break,
            Some(',') => {}
            Some(_) => return Err(bad()),
        }
    }
    Ok(Array::Flat(items))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn array_literals_parse_quoting_nulls_and_nesting() {
        let Array::Flat(items) =
            parse_array(r#"{NULL,"","NULL","with space","back\\slash",plain}"#).unwrap()
        else {
            panic!("flat");
        };
        assert_eq!(
            items,
            [
                None,
                Some(String::new()),
                Some("NULL".into()),
                Some("with space".into()),
                Some("back\\slash".into()),
                Some("plain".into())
            ]
        );
        assert!(matches!(
            parse_array("{{1,2},{3,4},{5,6}}").unwrap(),
            Array::Nested(3)
        ));
        assert!(matches!(parse_array("{}").unwrap(), Array::Flat(v) if v.is_empty()));
    }

    #[test]
    fn declared_types_split_into_base_precision_and_element() {
        let t = DeclaredType::parse("timestamp(3) without time zone");
        assert_eq!(
            (t.base, t.precision),
            ("timestamp without time zone", Some(3))
        );
        assert_eq!(DeclaredType::parse("numeric(12,4)").base, "numeric");
        assert_eq!(DeclaredType::parse("integer[]").element, Some("integer"));
        assert_eq!(
            DeclaredType::parse("character varying(20)").base,
            "character varying"
        );
    }

    fn shaped(op: Operation, columns: &[(&str, &str)]) -> crate::core::EventBuilder {
        let shape = RowShape::new(
            "public",
            "t",
            columns
                .iter()
                .map(|(name, ty)| ShapeColumn::new(*name, *ty, true))
                .collect(),
            vec!["id".to_string()],
        )
        .expect("columns");
        Event::builder("t", op)
            .schema("public")
            .primary_key(["id"])
            .shape(std::sync::Arc::new(shape))
    }

    fn after_of(event: &Event, field: &str) -> Value {
        let value: Value = serde_json::from_slice(
            &DebeziumJsonCodec::new("n", "db")
                .encode(event)
                .unwrap()
                .value,
        )
        .unwrap();
        value[field].clone()
    }

    /// A pre-image of the key alone is written with every other column `null`, as Debezium
    /// writes a delete under `DEFAULT` identity. The corpus cannot reach this: rustcdc's
    /// PostgreSQL pre-images already carry the nulls.
    #[test]
    fn a_key_only_before_image_writes_every_other_column_as_null() {
        let event = shaped(Operation::Delete, &[("id", "integer"), ("name", "text")])
            .before_key_only(json!({ "id": "7" }))
            .build();
        assert_eq!(after_of(&event, "before"), json!({ "id": 7, "name": null }));
    }

    #[test]
    fn a_type_debezium_writes_otherwise_fails_the_event_naming_the_column() {
        let event = shaped(
            Operation::Insert,
            &[("id", "integer"), ("shape", "polygon")],
        )
        .after(json!({ "id": "1", "shape": "((0,0),(1,1),(1,0))" }))
        .build();
        let error = DebeziumJsonCodec::new("n", "db")
            .encode(&event)
            .unwrap_err();
        assert!(error.to_string().contains("`shape` (polygon)"), "{error}");
    }

    /// Debezium writes `oid` as int64 and the vector types under schemas of their own.
    #[test]
    fn oid_is_a_number_and_a_vector_is_refused() {
        let encode = |ty: &str, text: &str| {
            let event = shaped(Operation::Insert, &[("id", "integer"), ("v", ty)])
                .after(json!({ "id": "1", "v": text }))
                .build();
            DebeziumJsonCodec::new("n", "db").encode(&event).map(|o| {
                let value: Value = serde_json::from_slice(&o.value).unwrap();
                value["after"]["v"].clone()
            })
        };
        assert_eq!(
            encode("oid", "4294967295").unwrap(),
            json!(4_294_967_295_u64)
        );
        for ty in ["vector(3)", "halfvec(3)", "sparsevec(3)"] {
            let error = encode(ty, "[1,2,3]").expect_err(ty).to_string();
            assert!(error.contains(ty), "{error}");
        }
    }

    #[test]
    fn a_row_without_a_shape_fails_rather_than_emitting_text() {
        let event = Event::builder("t", Operation::Insert)
            .after(json!({ "id": "1" }))
            .build();
        let error = DebeziumJsonCodec::new("n", "db")
            .encode(&event)
            .unwrap_err();
        assert!(error.to_string().contains("no shape"), "{error}");
    }

    /// pgoutput sends ASCII for these types, but a custom source or a transform can send
    /// anything: multibyte text must fail the event, not panic on a byte-index slice.
    #[test]
    fn multibyte_text_in_a_parsed_column_fails_rather_than_panics() {
        for (ty, text) in [
            ("date", "2026-ü1-02xx"),
            ("timestamp without time zone", "2026-01-02 1ü:00:00"),
            ("timestamp with time zone", "20ü6-01-02 10:00:00+00"),
            ("time without time zone", "1ü:00:00"),
            ("time with time zone", "10:00:0ü+00"),
            ("interval", "1 day 1ü:00:00"),
            ("bytea", "\\xü0"),
        ] {
            let event = shaped(Operation::Insert, &[("id", "integer"), ("v", ty)])
                .after(json!({ "id": "1", "v": text }))
                .build();
            let result = std::panic::catch_unwind(|| {
                DebeziumJsonCodec::new("n", "db").encode(&event).map(|_| ())
            });
            assert!(
                matches!(result, Ok(Err(_))),
                "{ty} {text:?} must fail the event without panicking"
            );
        }
    }

    /// Errors reach the process log; a row's content must not.
    #[test]
    fn an_encode_error_names_the_column_but_not_its_value() {
        let secret = "4111-1111-1111-1111";
        let event = shaped(Operation::Insert, &[("id", "integer"), ("card", "date")])
            .after(json!({ "id": "1", "card": secret }))
            .build();
        let error = DebeziumJsonCodec::new("n", "db")
            .encode(&event)
            .unwrap_err()
            .to_string();
        assert!(error.contains("`card` (date)"), "{error}");
        assert!(!error.contains(secret), "the value leaked: {error}");
        let offset = timetz("10:00:00+0x:secret").unwrap_err();
        assert!(!offset.contains("secret"), "{offset}");
    }

    #[test]
    fn unparseable_text_fails_rather_than_being_guessed() {
        assert!(money("1.234,56 €").is_err());
        assert!(bytea("\\000").is_err());
        assert!(date_days("01/02/2026").is_err());
    }
}
