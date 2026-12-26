//! The rows of a binlog rows event as JSON.
//!
//! `mysql_common` has a row type of its own, which reads a table's whole description again for
//! every row. A [`RowDecoder`] reads it once per rows event, and the row bytes one by one.

use std::sync::Arc;

use mysql_common::{
    binlog::{
        events::{OptionalMetaExtractor, OptionalMetadataField, RowsEventData, TableMapEvent},
        value::BinlogValue,
    },
    constants::ColumnType,
    io::ParseBuf,
    value::Value as MysqlValue,
};

use super::{
    json_text,
    query::{decode_text, epoch_timestamp, mysql_value_to_json_for_column},
    row_shape::TableMapColumns,
};
use crate::core::{Error, Result};

/// How to read one column of every row in a rows event.
struct Column {
    name: String,
    column_type: ColumnType,
    /// The table map's type metadata: lengths and fractional digits.
    metadata: Vec<u8>,
    unsigned: bool,
    charset: u16,
    /// The declared members of an `ENUM` or `SET`, which the binlog holds by number.
    labels: Vec<String>,
    /// `BINARY(n)`'s length: the binlog drops trailing zero bytes.
    binary_length: Option<usize>,
}

/// Decodes the rows written under one table map.
pub(super) struct RowDecoder {
    pub(super) table: Arc<TableMapColumns>,
    columns: Vec<Column>,
}

/// A row before and after a change, as far as the event holds them.
pub(super) type RowImages = (Option<serde_json::Value>, Option<serde_json::Value>);

fn unreadable(error: impl std::fmt::Display) -> Error {
    Error::SourceError(format!("unreadable mysql table map: {error}"))
}

fn truncated() -> Error {
    Error::SourceError("a mysql rows event ends inside a row".into())
}

impl RowDecoder {
    /// # Errors
    ///
    /// A table map this connector cannot read, or one written with less than
    /// `binlog_row_metadata = FULL`.
    pub(super) fn from_table_map(table_map: &TableMapEvent<'_>) -> Result<Self> {
        let table = Arc::new(TableMapColumns::from_table_map(table_map)?);
        let metadata =
            OptionalMetaExtractor::new(table_map.iter_optional_meta()).map_err(unreadable)?;
        let mut signedness = metadata.iter_signedness();
        let mut charsets = metadata.iter_charset();
        let mut label_charsets = metadata.iter_enum_and_set_charset();
        let mut enums = Vec::new();
        let mut sets = Vec::new();
        for field in table_map.iter_optional_meta() {
            match field.map_err(unreadable)? {
                OptionalMetadataField::EnumStrValue(values) => {
                    for column in values.iter_values() {
                        let column = column.map_err(unreadable)?;
                        let labels = column.values().iter().map(|v| v.value_raw().to_vec());
                        enums.push(labels.collect::<Vec<_>>());
                    }
                }
                OptionalMetadataField::SetStrValue(values) => {
                    for column in values.iter_values() {
                        let column = column.map_err(unreadable)?;
                        let labels = column.values().iter().map(|v| v.value_raw().to_vec());
                        sets.push(labels.collect::<Vec<_>>());
                    }
                }
                _ => {}
            }
        }
        let (mut enums, mut sets) = (enums.into_iter(), sets.into_iter());

        let mut columns = Vec::with_capacity(table.columns.len());
        for (index, mapped) in table.columns.iter().enumerate() {
            let column_type = table_map
                .get_column_type(index)
                .map_err(unreadable)?
                .ok_or_else(|| unreadable("a column has no type"))?;
            // Each list covers its own kind of column, in table order.
            let unsigned = column_type.is_numeric_type() && signedness.next().unwrap_or_default();
            let is_label = column_type.is_enum_or_set_type();
            let charset = if column_type.is_character_type() {
                charsets.next().transpose()
            } else if is_label {
                label_charsets.next().transpose()
            } else {
                Ok(None)
            }
            .map_err(unreadable)?
            .unwrap_or_default();
            let labels = match column_type {
                ColumnType::MYSQL_TYPE_ENUM => enums.next(),
                ColumnType::MYSQL_TYPE_SET => sets.next(),
                _ => None,
            };
            if is_label && labels.is_none() {
                return Err(unreadable(format!(
                    "column '{}' has no member list",
                    mapped.name
                )));
            }
            let metadata = table_map.get_column_metadata(index).unwrap_or_default();
            // The value parser subtracts one from the other.
            if column_type == ColumnType::MYSQL_TYPE_NEWDECIMAL
                && !matches!(metadata, [1..=65, scale] if *scale <= metadata[0].min(30))
            {
                return Err(unreadable(format!(
                    "column '{}' is a DECIMAL of a precision and scale MySQL does not have: \
                     {metadata:?}",
                    mapped.name
                )));
            }
            columns.push(Column {
                name: mapped.name.clone(),
                column_type,
                metadata: metadata.to_vec(),
                unsigned,
                charset,
                labels: labels
                    .unwrap_or_default()
                    .iter()
                    .map(|label| decode_text(label, charset))
                    .collect::<Result<_>>()?,
                binary_length: mapped.binary_length,
            });
        }
        Ok(Self { table, columns })
    }

    /// Every row of the event, in order.
    ///
    /// # Errors
    ///
    /// A value this connector cannot read, or a row image that leaves columns out.
    pub(super) fn rows<'a>(&'a self, event: &'a RowsEventData<'a>) -> Result<Vec<RowImages>> {
        let before = self.image(event.columns_before_image().map(|bits| bits.count_ones()))?;
        let after = self.image(event.columns_after_image().map(|bits| bits.count_ones()))?;
        let partial = matches!(event, RowsEventData::PartialUpdateRowsEvent(_));
        let mut data = ParseBuf(event.rows_data());
        let mut rows = Vec::new();
        while !data.is_empty() {
            let left = data.len();
            rows.push((
                before.then(|| self.row(&mut data, false)).transpose()?,
                after.then(|| self.row(&mut data, partial)).transpose()?,
            ));
            if data.len() == left {
                return Err(truncated());
            }
        }
        Ok(rows)
    }

    /// Whether the event has this image, given how many columns it holds.
    fn image(&self, present: Option<usize>) -> Result<bool> {
        match present {
            None => Ok(false),
            Some(count) if count == self.columns.len() => Ok(true),
            Some(count) => Err(Error::Unrecoverable(format!(
                "a row image in the binlog holds {count} of the table's {} columns, so the rest \
                 are unknown. A session changed binlog_row_image; keep it at FULL, then take a \
                 new snapshot and start from its position",
                self.columns.len()
            ))),
        }
    }

    fn row<'a>(&'a self, data: &mut ParseBuf<'a>, partial: bool) -> Result<serde_json::Value> {
        if partial {
            self.refuse_json_diffs(data)?;
        }
        let nulls = data
            .checked_eat(self.columns.len().div_ceil(8))
            .ok_or_else(truncated)?;
        let mut row = serde_json::Map::new();
        for (index, column) in self.columns.iter().enumerate() {
            let value = if nulls[index / 8] & (1 << (index % 8)) != 0 {
                serde_json::Value::Null
            } else {
                column
                    .value(data)
                    .map_err(|error| Self::name_column(column, error))?
            };
            row.insert(column.name.clone(), value);
        }
        Ok(serde_json::Value::Object(row))
    }

    fn name_column(column: &Column, error: Error) -> Error {
        let named = |text: String| format!("column '{}': {text}", column.name);
        match error {
            Error::Unrecoverable(text) => Error::Unrecoverable(named(text)),
            Error::SourceError(text) => Error::SourceError(named(text)),
            other => other,
        }
    }

    /// The after-image of a partial update opens with which JSON columns are diffs.
    fn refuse_json_diffs(&self, data: &mut ParseBuf<'_>) -> Result<()> {
        const PARTIAL_JSON: u64 = 1;
        if data.checked_eat_lenenc_int().ok_or_else(truncated)? & PARTIAL_JSON == 0 {
            return Ok(());
        }
        let json_columns = self
            .columns
            .iter()
            .filter(|column| column.column_type == ColumnType::MYSQL_TYPE_JSON)
            .count();
        let diffs = data
            .checked_eat(json_columns.div_ceil(8))
            .ok_or_else(truncated)?;
        if diffs.iter().all(|byte| *byte == 0) {
            return Ok(());
        }
        Err(Error::Unrecoverable(
            "the binlog holds a JSON column as a difference to a row this connector does not \
             have. A session set binlog_row_value_options=PARTIAL_JSON; keep it empty, then take \
             a new snapshot and start from its position"
                .into(),
        ))
    }
}

impl Column {
    fn value<'a>(&'a self, data: &mut ParseBuf<'a>) -> Result<serde_json::Value> {
        let text = |text: String| Ok(serde_json::Value::String(text));
        match self.column_type {
            // `mysql_common` reads the seconds as signed, and a server with 64-bit time stores
            // instants past 2038.
            ColumnType::MYSQL_TYPE_TIMESTAMP2 => {
                let seconds = big_endian(data, 4)?;
                let micros = self.fraction(data)?;
                text(epoch_timestamp(seconds, micros))
            }
            ColumnType::MYSQL_TYPE_TIMESTAMP => {
                let seconds = data.checked_eat_u32_le().ok_or_else(truncated)?;
                text(epoch_timestamp(seconds.into(), 0))
            }
            // `mysql_common` loses a negative value's fraction, or panics on it.
            ColumnType::MYSQL_TYPE_TIME2 => Ok(self.render(&self.time(data)?)?),
            // `mysql_common` loses the sign, and hours above 255.
            ColumnType::MYSQL_TYPE_TIME => {
                let bytes = data.checked_eat(3).ok_or_else(truncated)?;
                let number = i32::from_le_bytes([0, bytes[0], bytes[1], bytes[2]]) >> 8;
                let digits = number.unsigned_abs();
                let hours = digits / 10_000;
                self.render(&MysqlValue::Time(
                    number < 0,
                    hours / 24,
                    (hours % 24) as u8,
                    (digits / 100 % 100) as u8,
                    (digits % 100) as u8,
                    0,
                ))
            }
            ColumnType::MYSQL_TYPE_YEAR => {
                let year = u16::from(data.checked_eat_u8().ok_or_else(truncated)?);
                // Zero is the year 0000, not 1900.
                text(if year == 0 { 0 } else { 1900 + year }.to_string())
            }
            _ => match data
                .parse::<BinlogValue<'_>>((self.column_type, &self.metadata, self.unsigned, false))
                .map_err(|error| Error::SourceError(format!("unreadable value: {error}")))?
            {
                BinlogValue::Jsonb(document) => text(json_text::from_binary(&document)?),
                BinlogValue::Value(value) => self.render(&value),
                BinlogValue::JsonDiff(_) => Err(Error::StateError(
                    "a JSON difference was read as a document".into(),
                )),
            },
        }
    }

    fn render(&self, value: &MysqlValue) -> Result<serde_json::Value> {
        let unknown = |number: u64| {
            Error::SourceError(format!(
                "the row holds member {number} of an ENUM or SET that declares {}",
                self.labels.len()
            ))
        };
        match (self.column_type, value) {
            // Members count from one; zero is an invalid value, which reads as ''.
            (ColumnType::MYSQL_TYPE_ENUM, MysqlValue::Int(0)) => Ok("".into()),
            (ColumnType::MYSQL_TYPE_ENUM, MysqlValue::Int(ordinal)) => usize::try_from(ordinal - 1)
                .ok()
                .and_then(|index| self.labels.get(index))
                .map(|label| label.as_str().into())
                .ok_or_else(|| unknown(ordinal.unsigned_abs())),
            // One bit per member, lowest first.
            (ColumnType::MYSQL_TYPE_SET, MysqlValue::Bytes(bytes)) => {
                let mask = bytes
                    .iter()
                    .rev()
                    .fold(0u64, |mask, byte| (mask << 8) | u64::from(*byte));
                let highest = 64 - mask.leading_zeros() as usize;
                if highest > self.labels.len() {
                    return Err(unknown(highest as u64));
                }
                let members: Vec<&str> = (0..highest)
                    .filter(|bit| mask & (1 << bit) != 0)
                    .map(|bit| self.labels[bit].as_str())
                    .collect();
                Ok(members.join(",").into())
            }
            (_, MysqlValue::Bytes(bytes))
                if self
                    .binary_length
                    .is_some_and(|length| bytes.len() < length) =>
            {
                let mut whole = bytes.clone();
                whole.resize(self.binary_length.unwrap_or_default(), 0);
                mysql_value_to_json_for_column(
                    &MysqlValue::Bytes(whole),
                    self.column_type,
                    self.charset,
                )
            }
            _ => mysql_value_to_json_for_column(value, self.column_type, self.charset),
        }
    }

    /// Bytes the fraction of a second takes, and the microseconds one unit of it is.
    fn fraction_layout(&self) -> (usize, u32) {
        let bytes =
            usize::from(self.metadata.first().copied().unwrap_or_default().min(6)).div_ceil(2);
        (bytes, 100u32.pow(3 - bytes as u32))
    }

    fn fraction(&self, data: &mut ParseBuf<'_>) -> Result<u32> {
        let (bytes, unit) = self.fraction_layout();
        Ok(big_endian(data, bytes)? as u32 * unit)
    }

    /// A `TIME` is one big-endian number, `hours·minutes·seconds·fraction` in bit fields, and
    /// an offset that makes it positive.
    fn time(&self, data: &mut ParseBuf<'_>) -> Result<MysqlValue> {
        let (bytes, unit) = self.fraction_layout();
        let shift = 8 * bytes as u32;
        let packed = big_endian(data, 3 + bytes)? as i64 - (0x80_0000_i64 << shift);
        let size = packed.unsigned_abs();
        let whole = size >> shift;
        let hours = (whole >> 12) as u32 & 0x3ff;
        Ok(MysqlValue::Time(
            packed < 0,
            hours / 24,
            (hours % 24) as u8,
            (whole >> 6) as u8 & 63,
            whole as u8 & 63,
            (size & ((1 << shift) - 1)) as u32 * unit,
        ))
    }
}

fn big_endian(data: &mut ParseBuf<'_>, bytes: usize) -> Result<u64> {
    Ok(data
        .checked_eat(bytes)
        .ok_or_else(truncated)?
        .iter()
        .fold(0, |number, byte| (number << 8) | u64::from(*byte)))
}

#[cfg(test)]
mod tests {
    use mysql_common::{
        binlog::{
            BinlogCtx,
            consts::{BinlogVersion, EventType},
            events::{FormatDescriptionEvent, TableMapEvent, WriteRowsEvent},
        },
        io::ParseBuf,
        proto::MyDeserialize,
    };

    use super::*;

    const LONG: u8 = 3;
    const YEAR: u8 = 13;
    const TIMESTAMP2: u8 = 17;
    const TIME: u8 = 11;
    const TIME2: u8 = 19;
    const NEWDECIMAL: u8 = 246;
    const ENUM: u8 = 247;
    const SET: u8 = 248;
    const STRING: u8 = 254;
    const GEOMETRY: u8 = 255;

    /// A column as a table map describes it: name, type, type metadata, and the member list of
    /// an ENUM or SET.
    struct Field<'a>(&'a str, u8, &'a [u8], &'a [&'a str]);

    fn field<'a>(name: &'a str, column_type: u8, metadata: &'a [u8]) -> Field<'a> {
        Field(name, column_type, metadata, &[])
    }

    fn text(out: &mut Vec<u8>, text: &str) {
        out.push(text.len() as u8);
        out.extend(text.as_bytes());
    }

    fn optional(out: &mut Vec<u8>, field: u8, data: &[u8]) {
        assert!(data.len() < 65_536);
        out.push(field);
        out.push(0xfc);
        out.extend((data.len() as u16).to_le_bytes());
        out.extend(data);
    }

    /// The bytes of a `TABLE_MAP_EVENT` with `binlog_row_metadata = FULL`, except `names`.
    fn table_map(fields: &[Field<'_>], key: &[u8], names: bool) -> TableMapEvent<'static> {
        let mut out = vec![7, 0, 0, 0, 0, 0, 1, 0];
        text(&mut out, "app");
        out.push(0);
        text(&mut out, "t");
        out.push(0);
        out.push(fields.len() as u8);
        // An ENUM or SET is a STRING whose metadata names the real type.
        out.extend(fields.iter().map(|field| match field.1 {
            ENUM | SET => STRING,
            other => other,
        }));
        let metadata: Vec<u8> = fields.iter().flat_map(|field| field.2.to_vec()).collect();
        out.push(metadata.len() as u8);
        out.extend(metadata);
        out.extend(vec![0xff; fields.len().div_ceil(8)]);

        if fields.iter().any(|field| matches!(field.1, LONG | YEAR)) {
            optional(&mut out, 1, &[0]); // every number signed
        }
        optional(&mut out, 2, &[63]); // every character column binary
        if names {
            let mut list = Vec::new();
            for field in fields {
                text(&mut list, field.0);
            }
            optional(&mut out, 4, &list);
        }
        for (kind, number) in [(SET, 5), (ENUM, 6)] {
            let mut list = Vec::new();
            for field in fields.iter().filter(|field| field.1 == kind) {
                list.push(0xfc);
                list.extend((field.3.len() as u16).to_le_bytes());
                for label in field.3 {
                    text(&mut list, label);
                }
            }
            if !list.is_empty() {
                optional(&mut out, number, &list);
            }
        }
        if !key.is_empty() {
            optional(&mut out, 8, key);
        }
        optional(&mut out, 10, &[45]); // members in utf8mb4

        let version = FormatDescriptionEvent::new(BinlogVersion::Version4);
        let context = BinlogCtx::new(out.len(), &version, EventType::TABLE_MAP_EVENT as u8);
        TableMapEvent::deserialize(context, &mut ParseBuf(&out))
            .unwrap()
            .into_owned()
    }

    /// The bytes of a `WRITE_ROWS_EVENT` holding `rows` of all `columns`.
    fn write_rows(columns: usize, present: u8, rows: &[u8]) -> RowsEventData<'static> {
        let mut out = vec![7, 0, 0, 0, 0, 0, 1, 0, 2, 0, columns as u8, present];
        out.extend(rows);
        let version = FormatDescriptionEvent::new(BinlogVersion::Version4);
        let context = BinlogCtx::new(out.len(), &version, EventType::WRITE_ROWS_EVENT as u8);
        RowsEventData::WriteRowsEvent(
            WriteRowsEvent::deserialize(context, &mut ParseBuf(&out))
                .unwrap()
                .into_owned(),
        )
    }

    /// The value of a one-column row stored as `stored`.
    fn value(field: Field<'_>, stored: &[u8]) -> Result<serde_json::Value> {
        let decoder = RowDecoder::from_table_map(&table_map(&[field], &[], true))?;
        let row = [&[0], stored].concat();
        let rows = decoder.rows(&write_rows(1, 1, &row))?;
        Ok(rows[0].1.as_ref().unwrap()["v"].clone())
    }

    /// The bytes MySQL's `my_time_packed_to_binary` writes for each value.
    #[test]
    fn a_time_keeps_its_sign_and_fraction() {
        for (digits, stored, want) in [
            (1, &[0x80, 0x10, 0x83, 50][..], "01:02:03.500000"),
            (1, &[0x7f, 0xef, 0x7c, 206], "-01:02:03.500000"),
            (2, &[0x7f, 0xef, 0x7c, 206], "-01:02:03.500000"),
            (2, &[0x4b, 0x91, 0x05, 255], "-838:59:58.010000"),
            (3, &[0x7f, 0xff, 0xff, 0xf6, 0x3c], "-00:00:00.250000"),
            (6, &[0x7f, 0xff, 0xff, 0xff, 0xff, 0xff], "-00:00:00.000001"),
            (0, &[0x7f, 0x60, 0x00], "-10:00:00"),
            (0, &[0x80, 0x00, 0x00], "00:00:00"),
        ] {
            let got = value(field("v", TIME2, &[digits]), stored).unwrap();
            assert_eq!(got, want, "TIME({digits}) {stored:x?}");
        }
    }

    /// The format before MySQL 5.6, and MariaDB's with `mysql56_temporal_format = OFF`: the
    /// decimal number `±HHMMSS` in three bytes.
    #[test]
    fn a_time_in_the_old_format_keeps_its_hours_and_sign() {
        for (number, want) in [
            (8_385_959_i32, "838:59:59"),
            (-10_000, "-01:00:00"),
            (-8_385_959, "-838:59:59"),
            (0, "00:00:00"),
        ] {
            let got = value(field("v", TIME, &[]), &number.to_le_bytes()[..3]).unwrap();
            assert_eq!(got, want);
        }
    }

    /// The value parser subtracts the scale from the precision without a check.
    #[test]
    fn a_decimal_no_server_can_declare_is_refused() {
        for metadata in [[2, 3], [66, 0], [40, 31]] {
            let read = value(field("v", NEWDECIMAL, &metadata), &[0x80; 40]);
            assert!(read.is_err(), "DECIMAL{metadata:?}");
        }
        let read = value(field("v", NEWDECIMAL, &[4, 2]), &[0x81, 0x05]);
        assert_eq!(read.unwrap(), "1.05");
    }

    #[test]
    fn a_year_and_a_timestamp_read_as_the_server_shows_them() {
        let year = |stored: u8| value(field("v", YEAR, &[]), &[stored]).unwrap();
        assert_eq!((year(0), year(1)), ("0".into(), "1901".into()));
        let stamp = |stored: &[u8]| value(field("v", TIMESTAMP2, &[3]), stored).unwrap();
        assert_eq!(stamp(&[0; 6]), "0000-00-00T00:00:00Z");
        assert_eq!(
            stamp(&[0x96, 0x7a, 0xce, 0x85, 0x1a, 0x7c]),
            "2050-01-01T06:17:41.678000Z",
            "past 2038 a signed count of seconds is negative"
        );
    }

    #[test]
    fn a_fixed_binary_value_gets_its_zero_bytes_back() {
        let binary = |stored: &[u8]| value(field("v", STRING, &[STRING, 4]), stored).unwrap();
        assert_eq!(binary(&[3, 1, 2, 3]), "01020300");
        assert_eq!(binary(&[0]), "00000000");
    }

    /// Text where the bytes happen to be UTF-8 would be a second encoding of one column.
    #[test]
    fn a_geometry_is_hex_whatever_its_bytes_are() {
        let point = |stored: &[u8]| {
            let stored = [&[stored.len() as u8, 0, 0, 0], stored].concat();
            value(field("v", GEOMETRY, &[4]), &stored).unwrap()
        };
        assert_eq!(point(b"\0\0A"), "000041");
        assert_eq!(point(b"\0\xf0?"), "00f03f");
    }

    #[test]
    fn a_member_is_named_by_its_number() {
        let size = |stored: u8| value(Field("v", ENUM, &[ENUM, 1], &["small", "large"]), &[stored]);
        assert_eq!(size(0).unwrap(), "", "an invalid value, not the first one");
        assert_eq!(size(1).unwrap(), "small");
        assert_eq!(size(2).unwrap(), "large");
        assert!(size(3).unwrap_err().to_string().contains("member 3"));

        let rights = |stored: u8| {
            value(
                Field("v", SET, &[SET, 1], &["read", "write", "admin"]),
                &[stored],
            )
        };
        assert_eq!(rights(0).unwrap(), "");
        assert_eq!(rights(0b101).unwrap(), "read,admin");
        assert!(rights(0b1000).is_err());
    }

    #[test]
    fn a_key_keeps_its_order_and_all_its_columns() {
        let fields = [
            field("id", LONG, &[]),
            field("a", LONG, &[]),
            field("b", STRING, &[STRING, 2]),
        ];
        let decoder = RowDecoder::from_table_map(&table_map(&fields, &[2, 0], true)).unwrap();
        assert_eq!(decoder.table.primary_key, ["b", "id"]);
    }

    #[test]
    fn what_cannot_be_read_whole_is_refused() {
        let fields = || [field("id", LONG, &[]), field("n", LONG, &[])];
        let unnamed = RowDecoder::from_table_map(&table_map(&fields(), &[0], false));
        let error = unnamed.err().expect("no names").to_string();
        assert!(error.contains("binlog_row_metadata"), "{error}");

        let decoder = RowDecoder::from_table_map(&table_map(&fields(), &[0], true)).unwrap();
        let partial = decoder.rows(&write_rows(2, 0b01, &[0, 1, 0, 0, 0]));
        let error = partial.unwrap_err().to_string();
        assert!(error.contains("binlog_row_image"), "{error}");
        assert!(decoder.rows(&write_rows(2, 0b11, &[0, 1, 0, 0])).is_err());
    }

    /// The member lists are read with the table map, not with every row: a thousand rows of an
    /// ENUM with a thousand members cost about what the same rows of a small one do.
    #[test]
    fn rows_do_not_read_the_member_list_again() {
        let members: Vec<String> = (0..1_000).map(|n| format!("member_{n:04}")).collect();
        let members: Vec<&str> = members.iter().map(String::as_str).collect();
        let time = |members: &[&str]| {
            let decoder = RowDecoder::from_table_map(&table_map(
                &[Field("v", ENUM, &[ENUM, 1], members)],
                &[],
                true,
            ))
            .unwrap();
            let event = write_rows(1, 1, &[0u8, 1].repeat(1_000));
            (0..20)
                .map(|_| {
                    let start = std::time::Instant::now();
                    assert_eq!(decoder.rows(&event).unwrap().len(), 1_000);
                    start.elapsed()
                })
                .min()
                .unwrap()
        };
        let (small, large) = (time(&members[..1]), time(&members));
        assert!(
            large < small * 5,
            "{large:?} with 1000 members, {small:?} with one"
        );
    }
}
