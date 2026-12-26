//! One spelling of a MySQL `JSON` document, whichever path read it.
//!
//! A snapshot receives the server's own text, the binlog holds the binary form. Both become
//! the same compact text: members in stored order, every digit of a number kept.

use std::fmt::Write as _;

use mysql_common::{
    binlog::{decimal::Decimal, jsonb},
    constants::ColumnType,
};

use crate::core::{Error, Result};

/// The server's JSON text without the spaces it puts after `,` and `:`.
pub(super) fn compact(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut at = 0;
    while at < bytes.len() {
        let start = at;
        match bytes[at] {
            b' ' | b'\t' | b'\r' | b'\n' => at += 1,
            b'"' => {
                at += 1;
                while at < bytes.len() && bytes[at] != b'"' {
                    at += if bytes[at] == b'\\' { 2 } else { 1 };
                }
                at = (at + 1).min(bytes.len());
                out.push_str(&text[start..at]);
            }
            b'-' | b'0'..=b'9' => {
                while at < bytes.len()
                    && matches!(bytes[at], b'0'..=b'9' | b'+' | b'-' | b'.' | b'e' | b'E')
                {
                    at += 1;
                }
                write_number(&text[start..at], &mut out);
            }
            _ => {
                // Punctuation and the letters of `true`, `false` and `null`.
                at += 1;
                while !text.is_char_boundary(at) {
                    at += 1;
                }
                out.push_str(&text[start..at]);
            }
        }
    }
    out
}

/// Write a number the same way however it was spelled: the server prints `1.50` and `1e16`
/// where the binary form holds a decimal and a double.
///
/// Textual, because a JSON decimal has up to 65 digits and a double holds 17.
fn write_number(number: &str, out: &mut String) {
    let (mantissa, exponent) = number.split_once(['e', 'E']).unwrap_or((number, ""));
    if exponent.is_empty() && !mantissa.contains('.') {
        out.push_str(number);
        return;
    }
    let exponent: i64 = exponent.parse().unwrap_or(0);
    let (sign, mantissa) = mantissa
        .strip_prefix('-')
        .map_or(("", mantissa), |rest| ("-", rest));
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let all = format!("{whole}{fraction}");
    let digits = all.trim_start_matches('0');
    // Where the point stands, counted from the first significant digit.
    let point = whole.len() as i64 - (all.len() - digits.len()) as i64 + exponent;
    let digits = digits.trim_end_matches('0');

    out.push_str(sign);
    if digits.is_empty() {
        out.push_str("0.0");
    } else if (-5..=0).contains(&point) {
        out.push_str("0.");
        out.extend(std::iter::repeat_n('0', point.unsigned_abs() as usize));
        out.push_str(digits);
    } else if (1..=65).contains(&point) {
        let point = point as usize;
        if digits.len() <= point {
            out.push_str(digits);
            out.extend(std::iter::repeat_n('0', point - digits.len()));
            out.push_str(".0");
        } else {
            out.push_str(&digits[..point]);
            out.push('.');
            out.push_str(&digits[point..]);
        }
    } else {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        let _ = write!(out, "e{}", point - 1);
    }
}

/// The compact text of a binlog document.
pub(super) fn from_binary(document: &jsonb::Value<'_>) -> Result<String> {
    let mut out = String::new();
    write_value(document, &mut out)?;
    Ok(out)
}

fn invalid(error: impl std::fmt::Display) -> Error {
    Error::SourceError(format!("unreadable JSON document in the binlog: {error}"))
}

fn write_value(value: &jsonb::Value<'_>, out: &mut String) -> Result<()> {
    use jsonb::Value;

    macro_rules! array {
        ($array:expr) => {{
            out.push('[');
            for (index, element) in $array.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_value(&element.map_err(invalid)?, out)?;
            }
            out.push(']');
        }};
    }
    macro_rules! object {
        ($object:expr) => {{
            out.push('{');
            for (index, member) in $object.iter().enumerate() {
                let (key, element) = member.map_err(invalid)?;
                if index > 0 {
                    out.push(',');
                }
                write_string(key.value_raw(), out)?;
                out.push(':');
                write_value(&element, out)?;
            }
            out.push('}');
        }};
    }
    // Writing into a String cannot fail.
    let _ = match value {
        Value::Null => write!(out, "null"),
        Value::Bool(value) => write!(out, "{value}"),
        Value::I16(value) => write!(out, "{value}"),
        Value::U16(value) => write!(out, "{value}"),
        Value::I32(value) => write!(out, "{value}"),
        Value::U32(value) => write!(out, "{value}"),
        Value::I64(value) => write!(out, "{value}"),
        Value::U64(value) => write!(out, "{value}"),
        Value::F64(value) => {
            write_number(&format!("{value:?}"), out);
            Ok(())
        }
        Value::String(value) => return write_string(value.str_raw(), out),
        Value::SmallArray(array) => {
            array!(array);
            Ok(())
        }
        Value::LargeArray(array) => {
            array!(array);
            Ok(())
        }
        Value::SmallObject(object) => {
            object!(object);
            Ok(())
        }
        Value::LargeObject(object) => {
            object!(object);
            Ok(())
        }
        Value::Opaque(opaque) => {
            return write_typed(opaque.value_type(), opaque.data_raw(), out);
        }
    };
    Ok(())
}

fn write_string(raw: &[u8], out: &mut String) -> Result<()> {
    let text = std::str::from_utf8(raw).map_err(invalid)?;
    out.push_str(&serde_json::to_string(text)?);
    Ok(())
}

/// A value of an SQL type inside a document, which the server's text shows as a number, a
/// string, or base64 naming the type.
fn write_typed(column_type: ColumnType, data: &[u8], out: &mut String) -> Result<()> {
    use base64::Engine as _;

    let packed = || {
        data.first_chunk::<8>()
            .map(|bytes| i64::from_le_bytes(*bytes))
            .ok_or_else(|| invalid("a temporal value is shorter than 8 bytes"))
    };
    let _ = match column_type {
        ColumnType::MYSQL_TYPE_NEWDECIMAL => {
            let decimal = Decimal::read_packed(data, false).map_err(invalid)?;
            write_number(&decimal.to_string(), out);
            Ok(())
        }
        ColumnType::MYSQL_TYPE_DATE => {
            let (year, month, day) = date_part(packed()?);
            write!(out, "\"{year:04}-{month:02}-{day:02}\"")
        }
        ColumnType::MYSQL_TYPE_DATETIME | ColumnType::MYSQL_TYPE_TIMESTAMP => {
            let packed = packed()?;
            let (year, month, day) = date_part(packed);
            let (hour, minute, second, micros) = time_part((packed >> 24) & 0x1_ffff, packed);
            write!(
                out,
                "\"{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{micros:06}\""
            )
        }
        ColumnType::MYSQL_TYPE_TIME => {
            let packed = packed()?;
            let sign = if packed < 0 { "-" } else { "" };
            let packed = packed.abs();
            let (hour, minute, second, micros) = time_part(packed >> 24, packed);
            write!(
                out,
                "\"{sign}{hour:02}:{minute:02}:{second:02}.{micros:06}\""
            )
        }
        other => write!(
            out,
            "\"base64:type{}:{}\"",
            other as u8,
            base64::engine::general_purpose::STANDARD.encode(data)
        ),
    };
    Ok(())
}

fn date_part(packed: i64) -> (i64, i64, i64) {
    let days = packed >> 41;
    let months = days >> 5;
    (months / 13, months % 13, days & 31)
}

fn time_part(hms: i64, packed: i64) -> (i64, i64, i64, i64) {
    (hms >> 12, (hms >> 6) & 63, hms & 63, packed & 0xff_ffff)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_number_reads_the_same_however_it_was_spelled() {
        for (spellings, want) in [
            (&["1.50", "1.5", "15e-1"][..], "1.5"),
            (&["1e16", "10000000000000000.0"], "10000000000000000.0"),
            (&["2.0", "2.00"], "2.0"),
            (&["-0.00001", "-1e-5", "-0.000010"], "-0.00001"),
            (&["1e300", "1.0e+300"], "1e300"),
            (&["1.7976931348623157e308"], "1.7976931348623157e308"),
            (&["5e-324"], "5e-324"),
            (&["0.0", "0.000"], "0.0"),
            (&["-0.0"], "-0.0"),
            (&["-5"], "-5"),
            (&["18446744073709551615"], "18446744073709551615"),
            (
                &["12345678901234567890.12345678901234567890"],
                "12345678901234567890.1234567890123456789",
            ),
        ] {
            for spelling in spellings {
                assert_eq!(compact(spelling), want, "{spelling}");
            }
        }
    }

    #[test]
    fn spaces_go_and_strings_stay() {
        assert_eq!(
            compact(r#"{"a, b": [1, null, "x  \" , y\\"], "é": {"n": true}}"#),
            r#"{"a, b":[1,null,"x  \" , y\\"],"é":{"n":true}}"#
        );
    }
}
