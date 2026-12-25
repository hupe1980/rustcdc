//! Typed rows: a source's declared type mapped to an Iceberg type, a value's text parsed
//! exactly into it, and a buffered row turned into Arrow arrays.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int32Array,
    Int64Array, LargeBinaryArray, StringArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use base64::Engine as _;
use iceberg::spec::PrimitiveType;

/// Iceberg's widest decimal.
pub(super) const MAX_DECIMAL_PRECISION: u32 = 38;

/// Which connector's text forms a value arrives in. Read from the event's source name, the
/// one place that name becomes a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Dialect {
    Postgres,
    Mysql,
    SqlServer,
    /// A source this sink has no type table for: every column is a string.
    Unknown,
}

impl Dialect {
    pub(super) fn from_source_name(name: &str) -> Self {
        match name {
            "postgres" => Self::Postgres,
            "mysql" | "mariadb" => Self::Mysql,
            "sqlserver" => Self::SqlServer,
            _ => Self::Unknown,
        }
    }
}

/// One value of a typed row, already in the column's Iceberg type.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Value {
    Bool(bool),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    /// Unscaled, at the column's scale.
    Decimal(i128),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since midnight.
    Time(i64),
    /// Microseconds since 1970-01-01 00:00, no zone.
    Timestamp(i64),
    /// Microseconds since the Unix epoch.
    Timestamptz(i64),
    String(String),
    Binary(Vec<u8>),
}

/// A row the sink will write: values by column name; an absent column is null.
pub(super) type Row = HashMap<String, Value>;

/// The Iceberg type a declared source type is written as. A type with no exact typed
/// equivalent is a string holding the source's text.
pub(super) fn map_type(dialect: Dialect, declared: &str) -> PrimitiveType {
    let declared = declared.trim().to_ascii_lowercase();
    if declared.ends_with("[]") {
        return PrimitiveType::String;
    }
    let args = type_args(&declared);
    let words = strip_args(&declared);
    let base = words.as_str();
    let unsigned = base.split_whitespace().any(|w| w == "unsigned");
    let first = base.split_whitespace().next().unwrap_or_default();
    let decimal = |precision: u32, scale: u32| {
        if precision == 0 || precision > MAX_DECIMAL_PRECISION || scale > precision {
            PrimitiveType::String
        } else {
            PrimitiveType::Decimal { precision, scale }
        }
    };
    match dialect {
        Dialect::Postgres => match base {
            "smallint" | "integer" => PrimitiveType::Int,
            "bigint" => PrimitiveType::Long,
            "real" => PrimitiveType::Float,
            "double precision" => PrimitiveType::Double,
            "boolean" => PrimitiveType::Boolean,
            "date" => PrimitiveType::Date,
            "time without time zone" => PrimitiveType::Time,
            "timestamp without time zone" => PrimitiveType::Timestamp,
            "timestamp with time zone" => PrimitiveType::Timestamptz,
            "bytea" => PrimitiveType::Binary,
            // An unconstrained `numeric` has no scale to hold it at.
            "numeric" => match args {
                Some((precision, scale)) => decimal(precision, scale.unwrap_or(0)),
                None => PrimitiveType::String,
            },
            _ => PrimitiveType::String,
        },
        Dialect::Mysql => match first {
            "tinyint" | "smallint" | "mediumint" | "year" => PrimitiveType::Int,
            "int" | "integer" if unsigned => PrimitiveType::Long,
            "int" | "integer" => PrimitiveType::Int,
            "bigint" if unsigned => decimal(20, 0),
            "bigint" => PrimitiveType::Long,
            "bit" => match args.map(|(width, _)| width).unwrap_or(1) {
                64 => decimal(20, 0),
                _ => PrimitiveType::Long,
            },
            "float" => PrimitiveType::Float,
            "double" | "real" => PrimitiveType::Double,
            "decimal" | "numeric" | "dec" | "fixed" => {
                let (precision, scale) = args.unwrap_or((10, Some(0)));
                decimal(precision, scale.unwrap_or(0))
            }
            "date" => PrimitiveType::Date,
            "datetime" => PrimitiveType::Timestamp,
            "timestamp" => PrimitiveType::Timestamptz,
            "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => {
                PrimitiveType::Binary
            }
            // `time` is a duration of up to 838 hours, not a time of day.
            _ => PrimitiveType::String,
        },
        Dialect::SqlServer => match first {
            "tinyint" | "smallint" | "int" => PrimitiveType::Int,
            "bigint" => PrimitiveType::Long,
            "real" => PrimitiveType::Float,
            "float" => PrimitiveType::Double,
            "decimal" | "numeric" => {
                let (precision, scale) = args.unwrap_or((18, Some(0)));
                decimal(precision, scale.unwrap_or(0))
            }
            "money" => decimal(19, 4),
            "smallmoney" => decimal(10, 4),
            "bit" => PrimitiveType::Boolean,
            "date" => PrimitiveType::Date,
            "time" => PrimitiveType::Time,
            "datetime" | "datetime2" | "smalldatetime" => PrimitiveType::Timestamp,
            "datetimeoffset" => PrimitiveType::Timestamptz,
            "binary" | "varbinary" | "image" | "timestamp" | "rowversion" => PrimitiveType::Binary,
            _ => PrimitiveType::String,
        },
        Dialect::Unknown => PrimitiveType::String,
    }
}

/// The first `(a[,b])` of a declared type.
fn type_args(declared: &str) -> Option<(u32, Option<u32>)> {
    let open = declared.find('(')?;
    let close = open + declared[open..].find(')')?;
    let mut parts = declared[open + 1..close].split(',');
    let first = parts.next()?.trim().parse().ok()?;
    let second = match parts.next() {
        Some(part) => Some(part.trim().parse().ok()?),
        None => None,
    };
    Some((first, second))
}

/// The declared type without its parenthesised modifiers, words single-spaced.
fn strip_args(declared: &str) -> String {
    let mut out = String::with_capacity(declared.len());
    let mut depth = 0usize;
    for c in declared.chars() {
        match c {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            _ if depth == 0 => out.push(c),
            _ => {}
        }
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Parse a captured value into `ty`, exactly. The error says what is wrong with it.
pub(super) fn from_captured(
    dialect: Dialect,
    ty: &PrimitiveType,
    value: &serde_json::Value,
) -> Result<Value, String> {
    use serde_json::Value as J;
    match value {
        J::String(text) => from_text(dialect, ty, text),
        J::Bool(flag) if *ty == PrimitiveType::Boolean => Ok(Value::Bool(*flag)),
        J::Object(_) | J::Array(_) if *ty == PrimitiveType::String => {
            Ok(Value::String(value.to_string()))
        }
        J::Object(_) | J::Array(_) => Err(format!("a JSON {} is not a {ty}", kind(value))),
        J::Bool(_) | J::Number(_) => from_text(dialect, ty, &value.to_string()),
        J::Null => Err("null".to_string()),
    }
}

pub(super) fn kind(value: &serde_json::Value) -> &'static str {
    match value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

/// Parse one connector text form. Every connector writes one form per type, so one parser
/// per type suffices; binary text differs per connector and is read by dialect.
pub(super) fn from_text(dialect: Dialect, ty: &PrimitiveType, text: &str) -> Result<Value, String> {
    let mismatch = || format!("{} is not a {ty}", quote(text));
    match ty {
        PrimitiveType::Boolean => match text {
            "t" | "true" => Ok(Value::Bool(true)),
            "f" | "false" => Ok(Value::Bool(false)),
            _ => Err(mismatch()),
        },
        PrimitiveType::Int => text.parse().map(Value::Int).map_err(|_| mismatch()),
        PrimitiveType::Long => text.parse().map(Value::Long).map_err(|_| mismatch()),
        PrimitiveType::Float => match text.parse::<f32>() {
            Ok(value) if value.is_infinite() && !spells_infinity(text) => Err(mismatch()),
            Ok(value) => Ok(Value::Float(value)),
            Err(_) => Err(mismatch()),
        },
        PrimitiveType::Double => match text.parse::<f64>() {
            Ok(value) if value.is_infinite() && !spells_infinity(text) => Err(mismatch()),
            Ok(value) => Ok(Value::Double(value)),
            Err(_) => Err(mismatch()),
        },
        PrimitiveType::Decimal { precision, scale } => parse_decimal(text, *precision, *scale)
            .map(Value::Decimal)
            .ok_or_else(mismatch),
        PrimitiveType::Date => parse_date(text).map(Value::Date).ok_or_else(mismatch),
        PrimitiveType::Time => parse_time(text).map(Value::Time).ok_or_else(mismatch),
        PrimitiveType::Timestamp => match parse_datetime(text) {
            Some((micros, None)) => Ok(Value::Timestamp(micros)),
            _ => Err(mismatch()),
        },
        PrimitiveType::Timestamptz => match parse_datetime(text) {
            Some((micros, Some(offset_seconds))) => {
                Ok(Value::Timestamptz(micros - offset_seconds * 1_000_000))
            }
            _ => Err(mismatch()),
        },
        PrimitiveType::String => Ok(Value::String(text.to_string())),
        PrimitiveType::Binary => {
            let bytes = match dialect {
                Dialect::Postgres => text
                    .strip_prefix("\\x")
                    .and_then(|hex| hex::decode(hex).ok()),
                Dialect::Mysql => hex::decode(text).ok(),
                Dialect::SqlServer => base64::engine::general_purpose::STANDARD.decode(text).ok(),
                Dialect::Unknown => None,
            };
            bytes.map(Value::Binary).ok_or_else(mismatch)
        }
        _ => Err(format!("{ty} is not a type this sink writes")),
    }
}

/// Rust parses a number too large for its type as infinity. One the source wrote as infinity
/// is a value; one that overflowed is not.
fn spells_infinity(text: &str) -> bool {
    !text.bytes().any(|b| b.is_ascii_digit())
}

/// A value quoted for a detail message, cut short: the event itself is beside the detail.
fn quote(text: &str) -> String {
    const MAX: usize = 64;
    match text.char_indices().nth(MAX) {
        Some((end, _)) => format!("{:?}…", &text[..end]),
        None => format!("{text:?}"),
    }
}

/// `[-+]digits[.digits][e[-+]digits]` held exactly at `scale`, or `None` when it has more
/// significant fractional digits than `scale` or more digits than `precision`.
pub(super) fn parse_decimal(text: &str, precision: u32, scale: u32) -> Option<i128> {
    let (negative, unsigned) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => (&unsigned[..at], unsigned[at + 1..].parse::<i32>().ok()?),
        None => (unsigned, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty() && fraction.is_empty()
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let mut digits = format!("{whole}{fraction}");
    // The value is `digits × 10^-places`.
    let places = i64::try_from(fraction.len()).ok()? - i64::from(exponent);
    let scale = i64::from(scale);
    if digits.bytes().all(|b| b == b'0') {
        return Some(0);
    }
    // Before any padding: the exponent alone would size it.
    if scale - places > i64::from(precision) {
        return None;
    }
    if places > scale {
        let drop = usize::try_from(places - scale).ok()?;
        if drop > digits.len() {
            return None;
        }
        let (kept, dropped) = digits.split_at(digits.len() - drop);
        if !dropped.bytes().all(|b| b == b'0') {
            return None;
        }
        digits = kept.to_string();
    } else {
        digits.extend(std::iter::repeat_n(
            '0',
            usize::try_from(scale - places).ok()?,
        ));
    }
    let significant = digits.trim_start_matches('0');
    if significant.len() > usize::try_from(precision).ok()? {
        return None;
    }
    let unscaled: i128 = significant.parse().ok()?;
    Some(if negative { -unscaled } else { unscaled })
}

/// `YYYY-MM-DD` as days since 1970-01-01.
pub(super) fn parse_date(text: &str) -> Option<i32> {
    let bytes = text.as_bytes();
    // Any text can arrive here; slicing it needs one byte per character.
    if !text.is_ascii() || bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    let year: i64 = digits(&text[0..4])?;
    let month: u32 = digits(&text[5..7])?;
    let day: u32 = digits(&text[8..10])?;
    if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return None;
    }
    i32::try_from(days_from_civil(year, month, day)).ok()
}

/// `HH:MM:SS[.fraction]` as microseconds since midnight. Digits past the sixth are dropped:
/// Iceberg holds microseconds.
pub(super) fn parse_time(text: &str) -> Option<i64> {
    let bytes = text.as_bytes();
    if !text.is_ascii() || bytes.len() < 8 || bytes[2] != b':' || bytes[5] != b':' {
        return None;
    }
    let hour: i64 = digits(&text[0..2])?;
    let minute: i64 = digits(&text[3..5])?;
    let second: i64 = digits(&text[6..8])?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let micros = match &text[8..] {
        "" => 0,
        rest => {
            let fraction = rest.strip_prefix('.')?;
            if fraction.is_empty() || !fraction.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let six: String = fraction
                .chars()
                .chain(std::iter::repeat('0'))
                .take(6)
                .collect();
            six.parse::<i64>().ok()?
        }
    };
    Some(((hour * 60 + minute) * 60 + second) * 1_000_000 + micros)
}

/// `YYYY-MM-DD[T ]HH:MM:SS[.fraction][offset]` as microseconds of its wall clock since
/// 1970-01-01 00:00, and the offset in seconds when it has one (`Z`, `±HH`, `±HHMM`,
/// `±HH:MM`).
pub(super) fn parse_datetime(text: &str) -> Option<(i64, Option<i64>)> {
    if !text.is_ascii() || text.len() < 19 || !matches!(text.as_bytes()[10], b'T' | b' ') {
        return None;
    }
    let days = i64::from(parse_date(&text[..10])?);
    let rest = &text[11..];
    let zone_at = rest[8..]
        .find(['Z', '+', '-'])
        .map(|at| at + 8)
        .unwrap_or(rest.len());
    let time = parse_time(&rest[..zone_at])?;
    let offset = match &rest[zone_at..] {
        "" => None,
        "Z" => Some(0),
        zone => {
            let sign = if zone.starts_with('-') { -1 } else { 1 };
            let body = zone[1..].replace(':', "");
            let (hours, minutes): (i64, i64) = match body.len() {
                2 => (digits(&body)?, 0),
                4 => (digits(&body[..2])?, digits(&body[2..])?),
                _ => return None,
            };
            if hours > 23 || minutes > 59 {
                return None;
            }
            Some(sign * (hours * 3600 + minutes * 60))
        }
    };
    Some((days * 86_400_000_000 + time, offset))
}

fn digits<T: std::str::FromStr>(text: &str) -> Option<T> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        4 | 6 | 9 | 11 => 30,
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        _ => 31,
    }
}

/// Days since 1970-01-01 of a proleptic Gregorian date (Howard Hinnant's algorithm).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let month = i64::from(month);
    let day_of_year =
        (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// One Arrow column of `rows` for a field of `data_type`. A value is always of its
/// column's type, because it was parsed against it.
pub(super) fn array(
    data_type: &DataType,
    name: &str,
    rows: &[&Row],
) -> rustcdc::core::Result<ArrayRef> {
    let values = rows.iter().map(|row| row.get(name));
    let wrong = |value: &Value| {
        rustcdc::core::Error::StateError(format!(
            "iceberg column {name} ({data_type}) was given {value:?}"
        ))
    };
    macro_rules! collect {
        ($variant:ident) => {
            values
                .map(|value| match value {
                    None => Ok(None),
                    Some(Value::$variant(v)) => Ok(Some(v.clone())),
                    Some(other) => Err(wrong(other)),
                })
                .collect::<rustcdc::core::Result<Vec<_>>>()?
        };
    }
    Ok(match data_type {
        DataType::Boolean => Arc::new(BooleanArray::from(collect!(Bool))),
        DataType::Int32 => Arc::new(Int32Array::from(collect!(Int))),
        DataType::Int64 => Arc::new(Int64Array::from(collect!(Long))),
        DataType::Float32 => Arc::new(Float32Array::from(collect!(Float))),
        DataType::Float64 => Arc::new(Float64Array::from(collect!(Double))),
        DataType::Decimal128(precision, scale) => Arc::new(
            Decimal128Array::from(collect!(Decimal))
                .with_precision_and_scale(*precision, *scale)
                .map_err(|e| rustcdc::core::Error::StateError(e.to_string()))?,
        ),
        DataType::Date32 => Arc::new(Date32Array::from(collect!(Date))),
        DataType::Time64(TimeUnit::Microsecond) => {
            Arc::new(Time64MicrosecondArray::from(collect!(Time)))
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            Arc::new(TimestampMicrosecondArray::from(collect!(Timestamp)))
        }
        DataType::Timestamp(TimeUnit::Microsecond, Some(zone)) => Arc::new(
            TimestampMicrosecondArray::from(collect!(Timestamptz)).with_timezone(zone.clone()),
        ),
        DataType::Utf8 => Arc::new(StringArray::from(collect!(String))),
        DataType::LargeBinary => Arc::new(LargeBinaryArray::from_iter(collect!(Binary))),
        other => {
            return Err(rustcdc::core::Error::StateError(format!(
                "iceberg column {name} has Arrow type {other}, which this sink does not write"
            )));
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use PrimitiveType as P;

    fn dec(precision: u32, scale: u32) -> P {
        P::Decimal { precision, scale }
    }

    #[test]
    fn declared_types_map_per_dialect() {
        let pg = |t| map_type(Dialect::Postgres, t);
        assert_eq!(pg("integer"), P::Int);
        assert_eq!(pg("bigint"), P::Long);
        assert_eq!(pg("numeric(12,2)"), dec(12, 2));
        assert_eq!(pg("numeric"), P::String, "no scale to hold it at");
        assert_eq!(
            pg("numeric(40,2)"),
            P::String,
            "wider than Iceberg's decimal"
        );
        assert_eq!(pg("timestamp(3) with time zone"), P::Timestamptz);
        assert_eq!(pg("timestamp without time zone"), P::Timestamp);
        assert_eq!(pg("time with time zone"), P::String);
        assert_eq!(pg("integer[]"), P::String);
        assert_eq!(pg("bytea"), P::Binary);
        assert_eq!(pg("uuid"), P::String);

        let my = |t| map_type(Dialect::Mysql, t);
        assert_eq!(my("int(11)"), P::Int);
        assert_eq!(my("int unsigned"), P::Long);
        assert_eq!(my("bigint(20) unsigned"), dec(20, 0));
        assert_eq!(my("tinyint(1)"), P::Int);
        assert_eq!(my("bit(1)"), P::Long);
        assert_eq!(my("bit(64)"), dec(20, 0));
        assert_eq!(my("decimal(12,2) unsigned"), dec(12, 2));
        assert_eq!(my("decimal(65,2)"), P::String);
        assert_eq!(my("datetime(6)"), P::Timestamp);
        assert_eq!(my("timestamp"), P::Timestamptz);
        assert_eq!(my("time"), P::String, "a duration up to 838 hours");
        assert_eq!(my("varbinary(16)"), P::Binary);
        assert_eq!(my("enum('a','b')"), P::String);

        let ms = |t| map_type(Dialect::SqlServer, t);
        assert_eq!(ms("decimal(12,4)"), dec(12, 4));
        assert_eq!(ms("money"), dec(19, 4));
        assert_eq!(ms("bit"), P::Boolean);
        assert_eq!(ms("datetime2(7)"), P::Timestamp);
        assert_eq!(ms("datetimeoffset(7)"), P::Timestamptz);
        assert_eq!(ms("varbinary(max)"), P::Binary);
        assert_eq!(ms("uniqueidentifier"), P::String);

        assert_eq!(map_type(Dialect::Unknown, "bigint"), P::String);
    }

    #[test]
    fn a_decimal_is_exact_or_refused() {
        assert_eq!(parse_decimal("12.34", 12, 2), Some(1234));
        assert_eq!(parse_decimal("-0.5", 12, 2), Some(-50));
        assert_eq!(
            parse_decimal("2.5000", 12, 2),
            Some(250),
            "trailing zeros are exact"
        );
        assert_eq!(parse_decimal("1.005", 38, 2), None, "never rounded");
        assert_eq!(parse_decimal("1e-7", 38, 7), Some(1));
        assert_eq!(parse_decimal("1.5E2", 38, 0), Some(150));
        assert_eq!(parse_decimal("123", 2, 0), None, "wider than the precision");
        assert_eq!(parse_decimal("NaN", 38, 2), None);
        assert_eq!(parse_decimal("1,5", 38, 2), None);
        assert_eq!(parse_decimal(".", 38, 2), None);
        assert_eq!(
            parse_decimal("99999999999999999999999999999999999999", 38, 0),
            Some(99_999_999_999_999_999_999_999_999_999_999_999_999)
        );
    }

    #[test]
    fn each_connectors_time_forms_parse() {
        let at = 1_784_543_696_789_000; // 2026-07-20T10:34:56.789Z
        let tz = |text| from_text(Dialect::Postgres, &P::Timestamptz, text);
        assert_eq!(tz("2026-07-20 10:34:56.789+00"), Ok(Value::Timestamptz(at)));
        assert_eq!(tz("2026-07-20T10:34:56.789Z"), Ok(Value::Timestamptz(at)));
        assert_eq!(
            tz("2026-07-20T12:34:56.7890000+02:00"),
            Ok(Value::Timestamptz(at))
        );
        assert!(
            tz("2026-07-20 10:34:56.789").is_err(),
            "an instant needs its offset"
        );
        assert!(tz("infinity").is_err());
        let local = from_text(Dialect::SqlServer, &P::Timestamp, "2026-07-20T10:34:56.789");
        assert_eq!(local, Ok(Value::Timestamp(at)));
        assert!(from_text(Dialect::Mysql, &P::Timestamp, "2026-07-20T10:34:56Z").is_err());
        assert_eq!(parse_date("1970-01-01"), Some(0));
        assert_eq!(parse_date("2024-02-29"), Some(19_782));
        assert_eq!(parse_date("2023-02-29"), None);
        assert_eq!(
            parse_date("0000-00-00"),
            None,
            "MySQL's zero date is no date"
        );
        assert_eq!(parse_time("12:34:56.1234567"), Some(45_296_123_456));
        assert_eq!(parse_time("26:03:04"), None);
    }

    /// An application writes an outbox payload, so its text can be anything. It is refused,
    /// never a panic and never an allocation sized by an exponent.
    #[test]
    fn arbitrary_text_is_refused() {
        for text in [
            "12:34:5é",
            "2026-07-20T12:34:5é",
            "2026-07-20T12:34:56+0é0",
            "2026-07-2é",
            "é",
            "",
        ] {
            assert_eq!(parse_time(text), None, "{text:?}");
            assert_eq!(parse_datetime(text), None, "{text:?}");
            assert_eq!(parse_date(text), None, "{text:?}");
        }
        assert_eq!(parse_decimal("1e2000000000", 38, 2), None);
        assert_eq!(parse_decimal("0e2000000000", 38, 2), Some(0));
        assert_eq!(parse_decimal("1e-2000000000", 38, 2), None);
    }

    /// A number past the type's range is refused, not written as infinity; an infinity the
    /// source holds is kept.
    #[test]
    fn a_float_out_of_range_is_refused() {
        let float = |text| from_text(Dialect::Mysql, &P::Float, text);
        let double = |text| from_text(Dialect::Postgres, &P::Double, text);
        assert!(float("1e39").is_err());
        assert!(double("1e400").is_err());
        assert_eq!(double("-Infinity"), Ok(Value::Double(f64::NEG_INFINITY)));
        assert!(matches!(double("NaN"), Ok(Value::Double(v)) if v.is_nan()));
    }

    #[test]
    fn binary_text_is_read_per_connector() {
        let bytes = Ok(Value::Binary(vec![0xde, 0xad, 0xbe, 0xef]));
        assert_eq!(
            from_text(Dialect::Postgres, &P::Binary, "\\xdeadbeef"),
            bytes
        );
        assert_eq!(from_text(Dialect::Mysql, &P::Binary, "deadbeef"), bytes);
        assert_eq!(from_text(Dialect::SqlServer, &P::Binary, "3q2+7w=="), bytes);
        assert!(from_text(Dialect::Postgres, &P::Binary, "deadbeef").is_err());
    }

    #[test]
    fn integers_and_booleans_are_exact() {
        assert_eq!(
            from_text(Dialect::Postgres, &P::Int, "2147483647"),
            Ok(Value::Int(i32::MAX))
        );
        assert!(from_text(Dialect::Postgres, &P::Int, "2147483648").is_err());
        assert!(from_text(Dialect::Postgres, &P::Long, "1.0").is_err());
        assert_eq!(
            from_text(Dialect::Postgres, &P::Boolean, "t"),
            Ok(Value::Bool(true))
        );
        assert_eq!(
            from_text(Dialect::SqlServer, &P::Boolean, "false"),
            Ok(Value::Bool(false))
        );
        assert!(from_text(Dialect::Postgres, &P::Boolean, "yes").is_err());
    }

    /// Every row of the published type table is what the sink does.
    #[test]
    fn the_type_table_in_the_docs_is_the_mapping() {
        let page = include_str!("../../../../../site/content/docs/iceberg.md");
        let mut checked = std::collections::BTreeMap::<&str, usize>::new();
        for line in page.lines() {
            let cells: Vec<&str> = line.split('|').map(str::trim).collect();
            let [_, source, declared, iceberg, _] = cells.as_slice() else {
                continue;
            };
            let dialect = match *source {
                "PostgreSQL" => Dialect::Postgres,
                "MySQL" => Dialect::Mysql,
                "SQL Server" => Dialect::SqlServer,
                _ => continue,
            };
            let declared = declared.trim_matches('`');
            assert_eq!(
                map_type(dialect, declared).to_string().replace(' ', ""),
                iceberg.trim_matches('`'),
                "{source} {declared}"
            );
            *checked.entry(source).or_default() += 1;
        }
        // An edit that breaks the table's shape must not leave the test checking nothing.
        for source in ["PostgreSQL", "MySQL", "SQL Server"] {
            assert!(
                checked.get(source).copied().unwrap_or(0) >= 10,
                "{checked:?}"
            );
        }
    }
}
