use mysql_common::{
    collations::{Collation, CollationId},
    constants::ColumnType,
    row::Row as MysqlRow,
    value::Value as MysqlValue,
};

use super::parser::quoted_mysql_identifier;
use crate::core::{Error, Result};

/// How a chunk read orders by one primary-key column and binds the cursor back against it.
///
/// Both sides of `(k1, k2) > (?, ?)` must compare exactly as `ORDER BY k1, k2` sorts, or a
/// chunk skips or repeats rows. The cursor travels as text, and MySQL compares text with a
/// number as doubles, text with an `ENUM` by label where it sorts by ordinal, and takes a
/// binary key's hex for the key itself.
pub(super) struct KeyColumn {
    pub(super) order_by: String,
    pub(super) placeholder: String,
}

/// Not `UNSIGNED`: the server types the parameter of such a cast as a signed integer, and a
/// key above its maximum is clamped to it. The cursor then never moves past that key.
const UNSIGNED: &str = "DECIMAL(20)";

impl KeyColumn {
    /// `declared` is `information_schema.COLUMNS.COLUMN_TYPE`.
    pub(super) fn new(name: &str, declared: &str) -> Self {
        let column = quoted_mysql_identifier(name);
        let declared = declared.to_ascii_lowercase();
        let base = declared.split(['(', ' ']).next().unwrap_or_default();
        let (order_by, placeholder) = match base {
            "tinyint" | "smallint" | "mediumint" | "int" | "bigint" => {
                let target = if declared.contains("unsigned") {
                    UNSIGNED
                } else {
                    "SIGNED"
                };
                (column, format!("CAST(? AS {target})"))
            }
            "bit" => (column, format!("CAST(? AS {UNSIGNED})")),
            "decimal" => {
                let precision = declared
                    .split_once('(')
                    .and_then(|(_, rest)| rest.split_once(')'))
                    .map_or("65,30", |(precision, _)| precision);
                (column, format!("CAST(? AS DECIMAL({precision}))"))
            }
            "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => {
                (column, "UNHEX(?)".to_string())
            }
            // Costs the index: the primary key sorts by ordinal.
            "enum" | "set" => (format!("CAST({column} AS CHAR)"), "?".to_string()),
            _ => (column, "?".to_string()),
        };
        Self {
            order_by,
            placeholder,
        }
    }

    /// `ORDER BY` list and placeholder list of a composite key.
    pub(super) fn lists(keys: &[Self]) -> (String, String) {
        let join = |part: fn(&Self) -> &str| keys.iter().map(part).collect::<Vec<_>>().join(", ");
        (join(|key| &key.order_by), join(|key| &key.placeholder))
    }
}

/// A row's key as the cursor that [`KeyColumn`]'s placeholders read back.
pub(super) fn key_cursor(
    row: &MysqlRow,
    key_columns: &[String],
    table: &str,
) -> Result<Vec<serde_json::Value>> {
    key_columns
        .iter()
        .map(|name| {
            let index = row
                .columns_ref()
                .iter()
                .position(|column| column.name_str() == name.as_str())
                .ok_or_else(|| {
                    Error::SerializationError(format!(
                        "mysql snapshot primary key column '{name}' missing from row for table \
                         '{table}'"
                    ))
                })?;
            let column = &row.columns_ref()[index];
            match row.as_ref(index) {
                Some(value @ MysqlValue::Bytes(_))
                    if column.column_type() == ColumnType::MYSQL_TYPE_BIT
                        || is_binary_column(column.column_type(), column.character_set()) =>
                {
                    mysql_value_to_json_for_column(
                        value,
                        column.column_type(),
                        column.character_set(),
                    )
                }
                // Every digit of the double it is compared as: `0.1` is less than the FLOAT
                // that prints so, and the page would start at its own last row again.
                Some(MysqlValue::Float(value)) => {
                    Ok(serde_json::Value::String(f64::from(*value).to_string()))
                }
                // Untyped: a rendered `TIMESTAMP` ends in `Z`, which MySQL does not read.
                Some(value) if *value != MysqlValue::NULL => Ok(mysql_value_to_json(value)),
                _ => Err(Error::SourceError(format!(
                    "mysql snapshot primary key column '{name}' is NULL in table '{table}'"
                ))),
            }
        })
        .collect()
}

/// A cursor's values as statement parameters.
pub(super) fn cursor_params(cursor: &[serde_json::Value]) -> Result<Vec<MysqlValue>> {
    cursor
        .iter()
        .map(|value| match value {
            serde_json::Value::String(text) => Ok(MysqlValue::Bytes(text.clone().into_bytes())),
            other => Err(Error::CheckpointError(format!(
                "mysql snapshot cursor holds {other}, but its values are text"
            ))),
        })
        .collect()
}

pub(super) fn mysql_row_to_json(row: &MysqlRow) -> Result<serde_json::Value> {
    let mut object = serde_json::Map::new();
    for (index, column) in row.columns_ref().iter().enumerate() {
        let name = column.name_str().to_string();
        let value = row
            .as_ref(index)
            .map(|value| {
                mysql_value_to_json_for_column(value, column.column_type(), column.character_set())
            })
            .transpose()?
            .unwrap_or(serde_json::Value::Null);
        object.insert(name, value);
    }
    Ok(serde_json::Value::Object(object))
}

pub(super) fn mysql_value_to_json(value: &MysqlValue) -> serde_json::Value {
    mysql_value_to_json_typed(value, None)
}

/// MySQL's collation id for the `binary` character set.
///
/// A column is binary — `BINARY`, `VARBINARY`, `TINYBLOB`…`LONGBLOB` — exactly when it is a
/// character-typed column carrying this charset. The *column type* cannot tell you: `BLOB`
/// and `TEXT` share `MYSQL_TYPE_BLOB`, `VARBINARY` and `VARCHAR` share
/// `MYSQL_TYPE_VAR_STRING`, `BINARY` and `CHAR` share `MYSQL_TYPE_STRING`. Only the charset
/// separates them.
pub(super) const MYSQL_BINARY_CHARSET: u16 = 63;

/// Whether a column holds bytes rather than text.
///
/// `mysql_common` resolves each binlog column's charset from the table-map's optional
/// metadata — `DEFAULT_CHARSET` or `COLUMN_CHARSET`, whichever the server sent — and pairs it
/// with the column, using the same character-column indexing its own value parser uses. The
/// result-set path gets the collation id straight from the column-definition packet. So this
/// is a lookup, not arithmetic, and it cannot drift from the library's own reading.
///
/// A charset of `0` means the metadata was absent, which is treated as text.
/// `binlog_row_metadata = FULL` is already required for column names and key flags, so
/// present is the normal case.
fn is_binary_column(column_type: ColumnType, charset: u16) -> bool {
    column_type.is_character_type() && charset == MYSQL_BINARY_CHARSET
}

/// Convert a value, using the column's type **and charset**.
///
/// # Why the charset is load-bearing
///
/// `MysqlValue::Bytes` carries almost everything MySQL sends as a string: `VARCHAR`, `TEXT`,
/// `JSON`, `DECIMAL`, and also `VARBINARY` and `BLOB`. Deciding how to render it from the
/// bytes alone — text when they are valid UTF-8, hex when they are not — makes the
/// representation depend on the **value** rather than the column, and that is not a
/// representation a consumer can decode:
///
/// - A `BLOB` holding `hello` arrives as `"hello"`; the same column holding `0xDEADBEEF`
///   arrives as `"deadbeef"`. Nothing in the event says which happened.
/// - A consumer that hex-decodes corrupts the first row (or fails, if the text is not all hex
///   digits). One that reads text corrupts the second, silently.
/// - A `VARCHAR` containing the literal text `deadbeef` is indistinguishable from a
///   `VARBINARY` containing those four bytes.
///
/// The configuration reference promised "hex-encoded" for binary columns, which was true only
/// for values that happened not to be valid UTF-8. With the charset, a binary column is
/// **always** hex and a text column is **always** text, so the promise holds per column.
pub(super) fn mysql_value_to_json_for_column(
    value: &MysqlValue,
    column_type: ColumnType,
    charset: u16,
) -> Result<serde_json::Value> {
    if let MysqlValue::Bytes(bytes) = value {
        // A geometry or a vector is bytes too, and carries no charset that says so.
        if is_binary_column(column_type, charset)
            || matches!(
                column_type,
                ColumnType::MYSQL_TYPE_GEOMETRY | ColumnType::MYSQL_TYPE_VECTOR
            )
        {
            return Ok(serde_json::Value::String(hex_encode(bytes)));
        }
        if column_type.is_character_type() {
            return decode_text(bytes, charset).map(serde_json::Value::String);
        }
    }
    Ok(mysql_value_to_json_typed(value, Some(column_type)))
}

/// Decode a text column's bytes from its own character set, given as a collation id.
///
/// The binlog carries text as stored; a result set arrives converted to the connection's
/// `utf8mb4`. Without this a `latin1` `é` streams as something the snapshot never showed.
///
/// # Errors
///
/// A character set with no decoder here. Passing its bytes on as text or hex would look like
/// a value.
pub(super) fn decode_text(bytes: &[u8], collation: u16) -> Result<String> {
    use encoding_rs as enc;

    // The ids of nearly every column, without the lookup.
    if matches!(collation, 0 | 33 | 45 | 46 | 224..248 | 255..320 | 2048..2560) {
        return Ok(utf8_or_hex(bytes));
    }
    let charset = charset_name(collation);
    let encoding = match charset.as_str() {
        "utf8" | "utf8mb3" | "utf8mb4" | "ascii" => return Ok(utf8_or_hex(bytes)),
        "ucs2" | "utf16" => enc::UTF_16BE,
        "utf16le" => enc::UTF_16LE,
        "latin1" => enc::WINDOWS_1252,
        "latin2" => enc::ISO_8859_2,
        "latin5" => enc::WINDOWS_1254,
        "latin7" => enc::ISO_8859_13,
        "cp1250" => enc::WINDOWS_1250,
        "cp1251" => enc::WINDOWS_1251,
        "cp1256" => enc::WINDOWS_1256,
        "cp1257" => enc::WINDOWS_1257,
        "cp866" => enc::IBM866,
        "greek" => enc::ISO_8859_7,
        "hebrew" => enc::ISO_8859_8,
        "koi8r" => enc::KOI8_R,
        "koi8u" => enc::KOI8_U,
        "tis620" => enc::WINDOWS_874,
        "gb2312" | "gbk" => enc::GBK,
        "gb18030" => enc::GB18030,
        "big5" => enc::BIG5,
        "sjis" | "cp932" => enc::SHIFT_JIS,
        "ujis" | "eucjpms" => enc::EUC_JP,
        "euckr" => enc::EUC_KR,
        other => {
            return Err(Error::Unrecoverable(format!(
                "a captured column uses the character set '{other}' (collation id {collation}), \
                 which this connector cannot decode. Convert the column to utf8mb4, or exclude \
                 its table"
            )));
        }
    };
    let (text, malformed) = encoding.decode_without_bom_handling(bytes);
    Ok(if malformed {
        hex_encode(bytes)
    } else {
        text.into_owned()
    })
}

/// The character set of a collation id, `unknown` when it has none.
fn charset_name(collation: u16) -> String {
    // `mysql_common` knows MySQL's ids. MariaDB numbers its own: UCA-14 collations in blocks
    // of 256, `NOPAD` variants at the base collation's id plus 1024.
    let name = match collation {
        2048.. => ["utf8mb3", "utf8mb4", "ucs2", "utf16", "utf32"]
            .get(usize::from((collation - 2048) / 256))
            .copied()
            .unwrap_or("unknown"),
        1024..2048 => return charset_name(collation - 1024),
        576..608 => "utf8mb3",
        608..640 => "utf8mb4",
        640..672 => "ucs2",
        672..704 => "utf16",
        736..768 => "utf32",
        _ => {
            return Collation::resolve(CollationId::from(collation))
                .charset()
                .to_string();
        }
    };
    name.to_string()
}

/// Lowercase hex, no prefix — the form the configuration reference documents for MySQL.
fn hex_encode(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        // Writing into a String cannot fail.
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// Convert a binlog value, using the column's declared type where the value alone is
/// ambiguous.
///
/// `mysql_common` collapses `DATE`, `DATETIME` and `TIMESTAMP` into a single
/// `Value::Date` variant carrying a full y/m/d/h/m/s/µs tuple, so rendering by value
/// alone reports a `DATE` as `2026-07-20T00:00:00.000000`. Truncating whenever the time
/// part is zero would be worse — it would strip the time from a `DATETIME` that genuinely
/// falls at midnight. The column type is the only thing that distinguishes them, and the
/// binlog table-map carries it.
///
/// `column_type` is `None` on paths where no column metadata is available; the value is
/// then rendered in the widest form, which is lossless but less precise about intent.
pub(super) fn mysql_value_to_json_typed(
    value: &MysqlValue,
    column_type: Option<ColumnType>,
) -> serde_json::Value {
    let text = |text: String| serde_json::Value::String(text);
    match (value, column_type) {
        (MysqlValue::NULL, _) => serde_json::Value::Null,
        // A calendar date with no time component: a midnight timestamp would invent
        // information the source never carried. `MYSQL_TYPE_NEWDATE` is what the binlog
        // writes; `MYSQL_TYPE_DATE` is the result-set spelling.
        (
            MysqlValue::Date(year, month, day, ..),
            Some(ColumnType::MYSQL_TYPE_DATE | ColumnType::MYSQL_TYPE_NEWDATE),
        ) => text(format!("{year:04}-{month:02}-{day:02}")),
        // A `TIMESTAMP` is an instant. The snapshot reads it in the session time zone, which
        // the connection pins to UTC, so it is written with `Z`, as the binlog's form is.
        (
            MysqlValue::Date(year, month, day, hour, minute, second, micros),
            Some(ColumnType::MYSQL_TYPE_TIMESTAMP | ColumnType::MYSQL_TYPE_TIMESTAMP2),
        ) => text(format!(
            "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}{}Z",
            fraction(*micros)
        )),
        // A `BIT(n)` is a number up to 64 bits wide, sent big-endian. Rendered as its
        // unsigned value, so `BIT(1)` reads `0` or `1` and no value depends on whether its
        // bytes happen to be valid UTF-8.
        (MysqlValue::Bytes(bytes), Some(ColumnType::MYSQL_TYPE_BIT)) if bytes.len() <= 8 => text(
            bytes
                .iter()
                .fold(0u64, |acc, b| (acc << 8) | u64::from(*b))
                .to_string(),
        ),
        (MysqlValue::Bytes(bytes), Some(ColumnType::MYSQL_TYPE_JSON)) => std::str::from_utf8(bytes)
            .map_or_else(
                |_| lossy(bytes),
                |json| text(super::json_text::compact(json)),
            ),
        // Reached only when the column's charset is unknown or the column is not binary.
        // A binary column is hex-encoded by `mysql_value_to_json_for_column` before it gets
        // here; this fallback exists for paths with no column metadata at all, where
        // guessing from the bytes is the only option left.
        (MysqlValue::Bytes(bytes), _) => lossy(bytes),
        // Numerics render as text like every other value. A JSON number is an IEEE-754
        // double once it reaches most consumers, which rounds `BIGINT` past 2^53 and
        // `DOUBLE` at the last digits — and it disagreed with the connectors whose values
        // are text, so the same column changed JSON type depending on the capture path.
        (MysqlValue::Int(value), _) => text(value.to_string()),
        (MysqlValue::UInt(value), _) => text(value.to_string()),
        (MysqlValue::Float(value), _) => text(value.to_string()),
        (MysqlValue::Double(value), _) => text(value.to_string()),
        // `DATETIME` is a wall-clock time with no zone, and stays without one.
        (MysqlValue::Date(year, month, day, hour, minute, second, micros), _) => text(format!(
            "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}{}",
            fraction(*micros)
        )),
        // `TIME` is a duration of up to 838 hours, not a clock time: hours are not wrapped
        // at 24, and the days `mysql_common` splits off are folded back into them.
        (MysqlValue::Time(negative, days, hours, minutes, seconds, micros), _) => {
            let hours = u64::from(*days) * 24 + u64::from(*hours);
            text(format!(
                "{}{hours:02}:{minutes:02}:{seconds:02}{}",
                if *negative { "-" } else { "" },
                fraction(*micros)
            ))
        }
    }
}

/// `.ffffff` when there are microseconds, nothing when there are none: a fractional part on
/// a whole-second value would be fabricated.
fn fraction(micros: u32) -> String {
    if micros == 0 {
        String::new()
    } else {
        format!(".{micros:06}")
    }
}

/// Text as text when it is UTF-8, hex when it is not.
fn utf8_or_hex(bytes: &[u8]) -> String {
    std::str::from_utf8(bytes).map_or_else(|_| hex_encode(bytes), str::to_string)
}

fn lossy(bytes: &[u8]) -> serde_json::Value {
    serde_json::Value::String(utf8_or_hex(bytes))
}

/// A binlog `TIMESTAMP`, seconds since the epoch, as `2023-11-14T22:13:20.123Z`.
///
/// Zero is the server's `'0000-00-00 00:00:00'`: the first instant a `TIMESTAMP` holds is one
/// second later.
pub(super) fn epoch_timestamp(seconds: u64, micros: u32) -> String {
    if seconds == 0 && micros == 0 {
        return "0000-00-00T00:00:00Z".to_string();
    }
    let seconds = i64::try_from(seconds).unwrap_or(i64::MAX);
    let days = seconds.div_euclid(86_400);
    let of_day = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}{}Z",
        of_day / 3_600,
        of_day % 3_600 / 60,
        of_day % 60,
        fraction(micros)
    )
}

/// Days since 1970-01-01 to a proleptic Gregorian date (Howard Hinnant's algorithm).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod temporal_tests {
    use super::*;

    fn date(y: u16, mo: u8, d: u8, h: u8, mi: u8, s: u8, us: u32) -> MysqlValue {
        MysqlValue::Date(y, mo, d, h, mi, s, us)
    }

    #[test]
    fn the_binlogs_newdate_spelling_is_recognised_as_a_date() {
        // MySQL writes MYSQL_TYPE_NEWDATE in the binlog and reserves MYSQL_TYPE_DATE for
        // the legacy wire protocol. Handling only the latter silently does nothing.
        assert_eq!(
            mysql_value_to_json_typed(
                &date(2026, 7, 20, 0, 0, 0, 0),
                Some(ColumnType::MYSQL_TYPE_NEWDATE)
            ),
            serde_json::Value::String("2026-07-20".to_string())
        );
    }

    #[test]
    fn the_binlogs_datetime2_spelling_keeps_its_time() {
        assert_eq!(
            mysql_value_to_json_typed(
                &date(2026, 7, 20, 0, 0, 0, 0),
                Some(ColumnType::MYSQL_TYPE_DATETIME2)
            ),
            serde_json::Value::String("2026-07-20T00:00:00".to_string())
        );
    }

    #[test]
    fn a_date_column_renders_as_a_calendar_date_with_no_time() {
        // `mysql_common` hands back a full timestamp tuple for a DATE column. Emitting
        // the midnight time invents information the source never carried, and a consumer
        // writing into a DATE column then has to parse and truncate it back.
        assert_eq!(
            mysql_value_to_json_typed(
                &date(2026, 7, 20, 0, 0, 0, 0),
                Some(ColumnType::MYSQL_TYPE_DATE)
            ),
            serde_json::Value::String("2026-07-20".to_string())
        );
    }

    #[test]
    fn a_datetime_at_exactly_midnight_keeps_its_time_component() {
        // Keyed off the column type rather than "is the time zero", which would silently turn a
        // DATETIME into a DATE.
        assert_eq!(
            mysql_value_to_json_typed(
                &date(2026, 7, 20, 0, 0, 0, 0),
                Some(ColumnType::MYSQL_TYPE_DATETIME)
            ),
            serde_json::Value::String("2026-07-20T00:00:00".to_string())
        );
    }

    #[test]
    fn sub_second_precision_survives_when_the_column_has_it() {
        assert_eq!(
            mysql_value_to_json_typed(
                &date(2026, 7, 20, 12, 34, 56, 789_012),
                Some(ColumnType::MYSQL_TYPE_DATETIME)
            ),
            serde_json::Value::String("2026-07-20T12:34:56.789012".to_string())
        );
    }

    #[test]
    fn a_timestamp_without_fractional_seconds_does_not_gain_them() {
        assert_eq!(
            mysql_value_to_json_typed(
                &date(2026, 7, 20, 1, 2, 3, 0),
                Some(ColumnType::MYSQL_TYPE_TIMESTAMP)
            ),
            serde_json::Value::String("2026-07-20T01:02:03Z".to_string())
        );
    }

    /// The binlog carries a `TIMESTAMP` as epoch seconds and the snapshot as a UTC wall
    /// time: both must reach a consumer as the same instant, written the same way.
    #[test]
    fn a_binlog_timestamp_reads_as_the_snapshot_does() {
        let column = Some(ColumnType::MYSQL_TYPE_TIMESTAMP2);
        let snapshot = mysql_value_to_json_typed(&date(2026, 7, 20, 12, 34, 56, 789_000), column);
        assert_eq!(snapshot, serde_json::json!("2026-07-20T12:34:56.789000Z"));
        assert_eq!(epoch_timestamp(1_784_550_896, 789_000), snapshot);
        // Past 2038, where a signed 32-bit count of seconds has started over.
        assert_eq!(
            epoch_timestamp(2_524_608_000 + 86_400, 0),
            "2050-01-02T00:00:00Z"
        );
        let zero = mysql_value_to_json_typed(&date(0, 0, 0, 0, 0, 0, 0), column);
        assert_eq!(epoch_timestamp(0, 0), zero);
    }

    #[test]
    fn a_time_beyond_a_day_keeps_its_hours() {
        assert_eq!(
            mysql_value_to_json_typed(
                &MysqlValue::Time(false, 1, 2, 3, 4, 500_000),
                Some(ColumnType::MYSQL_TYPE_TIME2)
            ),
            serde_json::json!("26:03:04.500000")
        );
        assert_eq!(
            mysql_value_to_json_typed(
                &MysqlValue::Time(true, 34, 22, 59, 59, 0),
                Some(ColumnType::MYSQL_TYPE_TIME2)
            ),
            serde_json::json!("-838:59:59")
        );
    }

    /// `BIT(8)` holding `0x31` is valid UTF-8 (`"1"`) and `0xFF` is not: rendering by
    /// value would write one as text and the other as hex.
    #[test]
    fn a_bit_column_is_its_unsigned_value_whatever_its_bytes() {
        let bit = Some(ColumnType::MYSQL_TYPE_BIT);
        for (bytes, want) in [
            (vec![0x01], "1"),
            (vec![0x31], "49"),
            (vec![0xFF], "255"),
            (vec![0x01, 0x00], "256"),
        ] {
            assert_eq!(
                mysql_value_to_json_typed(&MysqlValue::Bytes(bytes), bit),
                serde_json::json!(want)
            );
        }
    }

    #[test]
    fn json_text_reads_as_the_binlogs_compact_form() {
        assert_eq!(
            mysql_value_to_json_typed(
                &MysqlValue::Bytes(br#"{"nested": {"array": [1, 2, 3]}}"#.to_vec()),
                Some(ColumnType::MYSQL_TYPE_JSON)
            ),
            serde_json::json!(r#"{"nested":{"array":[1,2,3]}}"#)
        );
    }

    #[test]
    fn without_column_metadata_a_datetime_is_written_as_one() {
        assert_eq!(
            mysql_value_to_json_typed(&date(2026, 7, 20, 0, 0, 0, 0), None),
            serde_json::Value::String("2026-07-20T00:00:00".to_string())
        );
    }

    #[test]
    fn non_temporal_values_are_unaffected_by_the_column_type() {
        assert_eq!(
            mysql_value_to_json_typed(&MysqlValue::Int(-7), Some(ColumnType::MYSQL_TYPE_DATE)),
            serde_json::json!("-7")
        );
    }

    #[test]
    fn every_value_is_rendered_as_text_so_no_precision_is_lost() {
        // The envelope contract: one JSON type for every column, on every connector and
        // every capture path. Numbers are the interesting case, because a JSON number is an
        // IEEE-754 double once it reaches most consumers — `BIGINT` past 2^53 and the low
        // digits of a `DOUBLE` do not survive it.
        assert_eq!(
            mysql_value_to_json(&MysqlValue::Int(i64::MAX)),
            serde_json::json!("9223372036854775807"),
        );
        assert_eq!(
            mysql_value_to_json(&MysqlValue::UInt(u64::MAX)),
            serde_json::json!("18446744073709551615"),
        );
        assert_eq!(
            mysql_value_to_json(&MysqlValue::Double(0.1 + 0.2)),
            serde_json::json!("0.30000000000000004"),
            "the exact double is preserved rather than re-rounded on the way out",
        );
        // NULL stays distinguishable from the string "NULL".
        assert_eq!(
            mysql_value_to_json(&MysqlValue::NULL),
            serde_json::Value::Null,
        );
    }
}

#[cfg(test)]
mod binary_column_tests {
    use super::*;

    fn mysql_value_to_json_for_column(
        value: &MysqlValue,
        column_type: ColumnType,
        charset: u16,
    ) -> serde_json::Value {
        super::mysql_value_to_json_for_column(value, column_type, charset).unwrap()
    }

    fn bytes(raw: &[u8]) -> MysqlValue {
        MysqlValue::Bytes(raw.to_vec())
    }

    /// Rendering depends on the column, never on the **value**: a `BLOB` that came out as text when
    /// it happened to be UTF-8 and as hex otherwise could not be decoded by any consumer.
    #[test]
    fn a_binary_column_is_hex_encoded_whatever_its_bytes_happen_to_be() {
        // Valid UTF-8 in a binary column must not arrive as text.
        assert_eq!(
            mysql_value_to_json_for_column(
                &bytes(b"hello"),
                ColumnType::MYSQL_TYPE_BLOB,
                MYSQL_BINARY_CHARSET
            ),
            serde_json::json!("68656c6c6f")
        );
        // Not valid UTF-8: already hex before, and still is.
        assert_eq!(
            mysql_value_to_json_for_column(
                &bytes(&[0xDE, 0xAD, 0xBE, 0xEF]),
                ColumnType::MYSQL_TYPE_BLOB,
                MYSQL_BINARY_CHARSET
            ),
            serde_json::json!("deadbeef")
        );
    }

    /// `VARBINARY` and `VARCHAR` share a column type, and `BINARY`/`CHAR` share another.
    /// Only the charset separates them, which is why the type alone was never enough.
    #[test]
    fn the_charset_and_not_the_type_decides() {
        for column_type in [
            ColumnType::MYSQL_TYPE_BLOB,
            ColumnType::MYSQL_TYPE_VAR_STRING,
            ColumnType::MYSQL_TYPE_STRING,
            ColumnType::MYSQL_TYPE_VARCHAR,
        ] {
            assert_eq!(
                mysql_value_to_json_for_column(&bytes(b"ab"), column_type, MYSQL_BINARY_CHARSET),
                serde_json::json!("6162"),
                "charset 63 on {column_type:?} is a binary column"
            );
            // utf8mb4_general_ci
            assert_eq!(
                mysql_value_to_json_for_column(&bytes(b"ab"), column_type, 45),
                serde_json::json!("ab"),
                "a text charset on {column_type:?} must stay text"
            );
        }
    }

    /// Types that are not character columns carry no meaningful charset, and hex-encoding
    /// them would be catastrophic: `DECIMAL` and `JSON` both arrive as `Bytes`.
    #[test]
    fn non_character_columns_are_never_hex_encoded() {
        assert_eq!(
            mysql_value_to_json_for_column(
                &bytes(b"12345.6789"),
                ColumnType::MYSQL_TYPE_NEWDECIMAL,
                MYSQL_BINARY_CHARSET
            ),
            serde_json::json!("12345.6789"),
            "a DECIMAL rendered as hex would be unrecoverable garbage"
        );
        assert_eq!(
            mysql_value_to_json_for_column(
                &bytes(br#"{"a":1}"#),
                ColumnType::MYSQL_TYPE_JSON,
                MYSQL_BINARY_CHARSET
            ),
            serde_json::json!(r#"{"a":1}"#),
        );
    }

    /// Absent charset metadata means charset 0, which must behave as it did before rather
    /// than silently reclassifying every string column as binary.
    #[test]
    fn a_missing_charset_falls_back_to_the_previous_behaviour() {
        assert_eq!(
            mysql_value_to_json_for_column(&bytes(b"hello"), ColumnType::MYSQL_TYPE_BLOB, 0),
            serde_json::json!("hello")
        );
        assert_eq!(
            mysql_value_to_json_for_column(
                &bytes(&[0xDE, 0xAD, 0xBE, 0xEF]),
                ColumnType::MYSQL_TYPE_BLOB,
                0
            ),
            serde_json::json!("deadbeef"),
            "with no metadata, guessing from the bytes is the only option left"
        );
    }

    #[test]
    fn temporal_and_numeric_rendering_is_unchanged_by_the_charset_path() {
        assert_eq!(
            mysql_value_to_json_for_column(
                &MysqlValue::Int(-7),
                ColumnType::MYSQL_TYPE_LONG,
                MYSQL_BINARY_CHARSET
            ),
            serde_json::json!("-7")
        );
        assert_eq!(
            mysql_value_to_json_for_column(
                &MysqlValue::Date(2026, 7, 20, 0, 0, 0, 0),
                ColumnType::MYSQL_TYPE_NEWDATE,
                0
            ),
            serde_json::json!("2026-07-20")
        );
    }

    /// The binlog carries text as stored, so the column's character set decides what it says.
    #[test]
    fn text_is_decoded_from_its_columns_character_set() {
        let varchar = ColumnType::MYSQL_TYPE_VARCHAR;
        for (collation, raw, expected) in [
            (8, &[0x63, 0x61, 0x66, 0xe9][..], "café"), // latin1_swedish_ci
            (1032, &[0x63, 0x61, 0x66, 0xe9], "café"),  // MariaDB latin1 NOPAD
            (28, &[0xc4, 0xe3], "你"),                  // gbk_chinese_ci
            (35, &[0x00, 0x63, 0x00, 0xe9], "cé"),      // ucs2_general_ci
            (13, &[0x82, 0xa0], "あ"),                  // sjis_japanese_ci
            (255, "é".as_bytes(), "é"),                 // utf8mb4_0900_ai_ci
            (2304, "é".as_bytes(), "é"),                // MariaDB utf8mb4_uca1400
            (2560, &[0x00, 0xe9], "é"),                 // MariaDB ucs2_uca1400
        ] {
            assert_eq!(
                mysql_value_to_json_for_column(&bytes(raw), varchar, collation),
                serde_json::json!(expected),
                "collation {collation}"
            );
        }
    }

    #[test]
    fn text_in_an_undecodable_character_set_is_refused() {
        // dec8_swedish_ci
        let error = super::mysql_value_to_json_for_column(
            &bytes(b"abc"),
            ColumnType::MYSQL_TYPE_VARCHAR,
            3,
        )
        .unwrap_err();
        assert!(error.to_string().contains("dec8"), "{error}");
    }

    #[test]
    fn a_key_binds_its_cursor_as_its_own_type() {
        for (declared, order_by, placeholder) in [
            ("bigint unsigned", "`k`", "CAST(? AS DECIMAL(20))"),
            ("int(11)", "`k`", "CAST(? AS SIGNED)"),
            ("decimal(30,5)", "`k`", "CAST(? AS DECIMAL(30,5))"),
            ("binary(16)", "`k`", "UNHEX(?)"),
            ("enum('b','a')", "CAST(`k` AS CHAR)", "?"),
            ("varchar(20)", "`k`", "?"),
        ] {
            let key = KeyColumn::new("k", declared);
            assert_eq!(key.order_by, order_by, "{declared}");
            assert_eq!(key.placeholder, placeholder, "{declared}");
        }
    }
}

/// Read every table's declared column types and nullability for one database.
///
/// # Why `information_schema` and not the binlog's table map
///
/// The table map carries type codes and metadata from which `decimal(12,4)` could be reconstructed,
/// but that would be a second spelling: DDL capture publishes `data_type` as the text of the
/// statement MySQL executed. `information_schema.COLUMNS.COLUMN_TYPE` is the source's own.
///
/// # Why for the whole database, once
///
/// The binlog decode path is synchronous and holds no SQL connection. One round trip at stream
/// start makes first sight a map lookup. A table created *after* that is absent and needs nothing:
/// its `CREATE TABLE` arrives in the binlog as its own schema-change event.
pub(super) async fn query_database_column_types<C>(
    connection: &mut C,
    database: &str,
) -> Result<crate::source::schema_catalog::CatalogSchemas>
where
    C: mysql_async::prelude::Queryable,
{
    use crate::source::schema_catalog::{CatalogColumn, CatalogSchemas};

    let rows: Vec<(String, String, String, String)> = connection
        .exec(
            "SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE \
             FROM INFORMATION_SCHEMA.COLUMNS \
             WHERE TABLE_SCHEMA = ? \
             ORDER BY TABLE_NAME, ORDINAL_POSITION",
            (database,),
        )
        .await
        .map_err(|error| {
            Error::SourceError(format!(
                "failed querying mysql column types for database '{database}': {error}"
            ))
        })?;

    let mut schemas: CatalogSchemas = std::collections::HashMap::new();
    for (table, name, column_type, is_nullable) in rows {
        schemas
            .entry((database.to_string(), table))
            .or_default()
            .push(CatalogColumn {
                name,
                data_type: column_type,
                // `IS_NULLABLE` is the string `"YES"` or `"NO"`, not a boolean.
                nullable: is_nullable.eq_ignore_ascii_case("YES"),
            });
    }
    Ok(schemas)
}

/// Refuse a MariaDB column whose fraction the binlog does not describe.
///
/// With `mysql56_temporal_format = OFF` a `TIME(3)` is stored in the format of MariaDB 5.3. The
/// table map then says `TIME` and leaves the precision out, so the width of the value, and the
/// start of the next one, is unknown. MariaDB marks such a column in its declared type.
pub(super) fn refuse_undescribed_fraction(
    schema: &str,
    table: &str,
    column: &str,
    declared: &str,
) -> Result<()> {
    if !(declared.contains("mariadb-5.3") && declared.contains('(')) {
        return Ok(());
    }
    Err(Error::Unrecoverable(format!(
        "column '{column}' of `{schema}`.`{table}` is a `{declared}`: it is stored in the format of \
         MariaDB 5.3, whose binlog does not say how long a value is. Set \
         mysql56_temporal_format = ON and rebuild the table with ALTER TABLE \
         `{schema}`.`{table}` FORCE, then take a new snapshot; or exclude the table"
    )))
}

/// One table's declared columns (ordinal order) and primary key (key order), for a re-read
/// of the catalogue while streaming. The same views and orderings as the database-wide reads.
pub(super) async fn query_table_catalog<C>(
    connection: &mut C,
    database: &str,
    table: &str,
) -> Result<(
    Vec<crate::source::schema_catalog::CatalogColumn>,
    Vec<String>,
)>
where
    C: mysql_async::prelude::Queryable,
{
    let columns = query_table_columns(connection, database, table).await?;
    let keys: Vec<String> = connection
        .exec(
            "SELECT COLUMN_NAME \
             FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND CONSTRAINT_NAME = 'PRIMARY' \
             ORDER BY ORDINAL_POSITION",
            (database, table),
        )
        .await
        .map_err(|error| {
            Error::SourceError(format!(
                "failed querying mysql primary key for '{database}.{table}': {error}"
            ))
        })?;
    Ok((columns, keys))
}

/// One table's declared columns, in ordinal order.
pub(super) async fn query_table_columns<C>(
    connection: &mut C,
    database: &str,
    table: &str,
) -> Result<Vec<crate::source::schema_catalog::CatalogColumn>>
where
    C: mysql_async::prelude::Queryable,
{
    use crate::source::schema_catalog::CatalogColumn;

    let rows: Vec<(String, String, String)> = connection
        .exec(
            "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE \
             FROM INFORMATION_SCHEMA.COLUMNS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? \
             ORDER BY ORDINAL_POSITION",
            (database, table),
        )
        .await
        .map_err(|error| {
            Error::SourceError(format!(
                "failed querying mysql column types for '{database}.{table}': {error}"
            ))
        })?;
    Ok(rows
        .into_iter()
        .map(|(name, column_type, is_nullable)| CatalogColumn {
            name,
            data_type: column_type,
            nullable: is_nullable.eq_ignore_ascii_case("YES"),
        })
        .collect())
}

/// Read every table's primary key for one database, in index order.
///
/// `ORDER BY ORDINAL_POSITION` on `KEY_COLUMN_USAGE` is the position **within the
/// constraint**, not within the table, so a composite key comes back in the order the
/// index declares it. That matters: the key order decides the message key and the
/// idempotency fingerprint, and a key assembled in table order would disagree with the
/// snapshot path, which reads this same view.
pub(super) async fn query_database_primary_keys<C>(
    connection: &mut C,
    database: &str,
) -> Result<std::collections::HashMap<(String, String), Vec<String>>>
where
    C: mysql_async::prelude::Queryable,
{
    let rows: Vec<(String, String)> = connection
        .exec(
            "SELECT TABLE_NAME, COLUMN_NAME \
             FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE \
             WHERE TABLE_SCHEMA = ? AND CONSTRAINT_NAME = 'PRIMARY' \
             ORDER BY TABLE_NAME, ORDINAL_POSITION",
            (database,),
        )
        .await
        .map_err(|error| {
            Error::SourceError(format!(
                "failed querying mysql primary keys for database '{database}': {error}"
            ))
        })?;

    let mut keys: std::collections::HashMap<(String, String), Vec<String>> =
        std::collections::HashMap::new();
    for (table, column) in rows {
        keys.entry((database.to_string(), table))
            .or_default()
            .push(column);
    }
    Ok(keys)
}
