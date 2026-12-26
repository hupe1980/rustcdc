use crate::core::{Error, Result};

pub(super) fn lsn_hex_to_bytes(lsn_hex: &str) -> Result<[u8; 10]> {
    let value = lsn_hex
        .strip_prefix("0x")
        .or_else(|| lsn_hex.strip_prefix("0X"))
        .unwrap_or(lsn_hex);
    if value.len() != 20 {
        return Err(Error::CheckpointError(format!(
            "invalid sqlserver LSN length: expected 20 hex chars, got {} ({lsn_hex})",
            value.len()
        )));
    }

    let mut bytes = [0_u8; 10];
    for (index, chunk) in value.as_bytes().chunks(2).enumerate() {
        let piece = std::str::from_utf8(chunk).map_err(|error| {
            Error::CheckpointError(format!("invalid sqlserver LSN encoding: {error}"))
        })?;
        bytes[index] = u8::from_str_radix(piece, 16).map_err(|error| {
            Error::CheckpointError(format!("invalid sqlserver LSN hex byte '{piece}': {error}"))
        })?;
    }
    Ok(bytes)
}

pub(super) fn lsn_bytes_to_hex(lsn: &[u8; 10]) -> String {
    use std::fmt::Write as _;
    // Lowercase to match `sys.fn_varbintohexstr`: one LSN has one spelling.
    let mut out = String::with_capacity(2 + lsn.len() * 2);
    out.push_str("0x");
    for byte in lsn {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// The next possible LSN: what `sys.fn_cdc_increment_lsn` returns.
pub(super) fn increment_lsn(lsn: &[u8; 10]) -> [u8; 10] {
    let mut next = *lsn;
    for byte in next.iter_mut().rev() {
        let (value, carried) = byte.overflowing_add(1);
        *byte = value;
        if !carried {
            break;
        }
    }
    next
}

/// The transaction id of a commit LSN, which SQL Server stamps on every change of one
/// transaction: FNV-1a 64 over its bytes, so it is the same in every build.
pub(super) fn tx_id_from_lsn(lsn: &[u8; 10]) -> u64 {
    lsn.iter().fold(0xcbf2_9ce4_8422_2325, |hash: u64, &byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// The commit LSN of an event offset: what precedes the cursor and any `#` suffix.
pub(super) fn lsn_from_source_offset(offset: &str) -> Option<[u8; 10]> {
    let lsn = offset.split([':', '#']).next().unwrap_or(offset);
    lsn_hex_to_bytes(lsn).ok()
}

/// Recover the CDC cursor string from an encoded SQL Server checkpoint offset.
///
/// The offset is `SqlServerOffset` JSON — `{"cursor": "..."}`, optionally carrying
/// incremental-snapshot progress alongside it. A bare JSON string is also accepted,
/// because `SqlServerSnapshot` handoff produces one directly rather than going through
/// the typed offset.
pub(super) fn sqlserver_cursor_from_offset_bytes(encoded: &[u8]) -> Result<String> {
    if let Ok(offset) = serde_json::from_slice::<crate::checkpoint::SqlServerOffset>(encoded) {
        return Ok(offset.cursor);
    }
    if let Ok(text) = serde_json::from_slice::<String>(encoded) {
        return Ok(text);
    }

    Err(Error::CheckpointError(format!(
        "sqlserver checkpoint offset is neither a SqlServerOffset object nor a cursor \
         string: {}",
        String::from_utf8_lossy(encoded)
    )))
}

pub(super) fn validate_capture_instance_name(name: &str) -> Result<()> {
    if name.is_empty() {
        return Err(Error::SourceError(
            "sqlserver capture_instance name must not be empty".into(),
        ));
    }
    if !name
        .chars()
        .all(|character| character.is_ascii_alphanumeric() || character == '_')
    {
        return Err(Error::SourceError(format!(
            "invalid sqlserver capture_instance name: {name}"
        )));
    }
    Ok(())
}

pub(super) fn validate_sql_identifier(name: &str) -> Result<()> {
    if name.is_empty() {
        return Err(Error::ConfigError(
            "sqlserver identifier must not be empty".into(),
        ));
    }
    if !name
        .chars()
        .all(|character| character.is_ascii_alphanumeric() || character == '_')
    {
        return Err(Error::ConfigError(format!(
            "sqlserver identifier contains unsupported characters: {name}"
        )));
    }
    Ok(())
}

pub(super) fn parse_schema_table(name: &str) -> Result<(String, String)> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err(Error::ConfigError(
            "sqlserver snapshot table name must not be empty".into(),
        ));
    }

    let parts = parse_sqlserver_identifier_path(trimmed)?;
    match parts.as_slice() {
        [table] => Ok(("dbo".to_string(), table.to_string())),
        [schema, table] => Ok((schema.to_string(), table.to_string())),
        _ => Err(Error::ConfigError(format!(
            "sqlserver snapshot table name is invalid: {trimmed}"
        ))),
    }
}

fn parse_sqlserver_identifier_path(input: &str) -> Result<Vec<String>> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut in_brackets = false;
    let mut segment_quoted = false;

    let chars: Vec<char> = input.chars().collect();
    let mut idx = 0;
    while idx < chars.len() {
        let ch = chars[idx];
        if in_brackets {
            if ch == ']' {
                if chars.get(idx + 1) == Some(&']') {
                    current.push(']');
                    idx += 2;
                    continue;
                }
                in_brackets = false;
                idx += 1;
                continue;
            }
            current.push(ch);
            idx += 1;
            continue;
        }

        match ch {
            '[' => {
                if !current.trim().is_empty() {
                    return Err(Error::ConfigError(format!(
                        "sqlserver snapshot table name is invalid: {input}"
                    )));
                }
                current.clear();
                in_brackets = true;
                segment_quoted = true;
                idx += 1;
            }
            '.' => {
                let segment =
                    finalize_sqlserver_identifier_segment(&current, segment_quoted, input)?;
                parts.push(segment);
                current.clear();
                segment_quoted = false;
                idx += 1;
            }
            _ => {
                current.push(ch);
                idx += 1;
            }
        }
    }

    if in_brackets {
        return Err(Error::ConfigError(format!(
            "sqlserver snapshot table name is invalid: {input}"
        )));
    }

    let last = finalize_sqlserver_identifier_segment(&current, segment_quoted, input)?;
    parts.push(last);
    Ok(parts)
}

fn finalize_sqlserver_identifier_segment(
    raw: &str,
    quoted: bool,
    full_input: &str,
) -> Result<String> {
    let segment = if quoted {
        raw.to_string()
    } else {
        raw.trim().to_string()
    };

    if segment.is_empty() {
        return Err(Error::ConfigError(format!(
            "sqlserver snapshot table name is invalid: {full_input}"
        )));
    }

    if quoted {
        if segment
            .chars()
            .any(|character| character == '\0' || character.is_control())
        {
            return Err(Error::ConfigError(format!(
                "sqlserver snapshot table name is invalid: {full_input}"
            )));
        }
        return Ok(segment);
    }

    validate_sql_identifier(&segment)?;
    Ok(segment)
}

pub(super) fn quoted_identifier(identifier: &str) -> String {
    format!("[{}]", identifier.replace(']', "]]"))
}

pub(super) fn qualified_table_name(schema: &str, table: &str) -> String {
    format!("{}.{}", quoted_identifier(schema), quoted_identifier(table))
}

/// `FOR JSON PATH` reads a dot in an alias as nesting, and a column name may hold one. So each
/// column is keyed by its position, and [`decode_row_json`] puts the names back.
fn json_projection<'a>(expressions: impl Iterator<Item = std::borrow::Cow<'a, str>>) -> String {
    let columns: Vec<String> = expressions
        .enumerate()
        .map(|(index, expression)| format!("{expression} AS [{index}]"))
        .collect();
    format!(
        "(SELECT {} FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES)",
        columns.join(", ")
    )
}

/// A column as a row projection reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ProjectedColumn {
    name: String,
    float: Option<Float>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Float {
    Single,
    Double,
}

impl ProjectedColumn {
    /// `base_type` is the system type, not an alias of it.
    pub(super) fn new(name: &str, base_type: &str) -> Self {
        let float = if base_type.eq_ignore_ascii_case("real") {
            Some(Float::Single)
        } else if base_type.eq_ignore_ascii_case("float") {
            Some(Float::Double)
        } else {
            None
        };
        Self {
            name: name.to_string(),
            float,
        }
    }

    fn expression(&self, alias: &str) -> String {
        let column = format!("{alias}.{}", quoted_identifier(&self.name));
        match self.float {
            // `FOR JSON` writes 16 digits, one too few for every float to survive.
            Some(_) => format!("CONVERT(varchar(64), {column}, 3)"),
            None => column,
        }
    }

    /// The server's 17 digits as the shortest text of the same value, as other sources write it.
    fn decode(&self, value: serde_json::Value) -> Result<serde_json::Value> {
        let (Some(float), Some(text)) = (self.float, value.as_str()) else {
            return Ok(value);
        };
        let shortest = match float {
            Float::Single => text.parse::<f32>().map(|value| value.to_string()),
            Float::Double => text.parse::<f64>().map(|value| value.to_string()),
        };
        shortest.map(serde_json::Value::String).map_err(|error| {
            Error::SerializationError(format!(
                "sqlserver column '{}' holds {text}, which is not a number: {error}",
                self.name
            ))
        })
    }
}

fn row_projection(columns: &[ProjectedColumn], alias: &str) -> String {
    json_projection(columns.iter().map(|column| column.expression(alias).into()))
}

/// One key column of a keyset scan: how its value leaves the server as text, and how that text
/// is compared with the column again.
///
/// The text is cast to the column's own type. Bound as it is, an `nvarchar` would turn the
/// comparison with a `varchar` key into one that cannot seek, and a number would pass through a
/// float.
#[derive(Debug, Clone)]
pub(super) struct KeyColumn {
    name: String,
    declared: String,
    collation: Option<String>,
}

impl KeyColumn {
    /// `spec` is the declared base type, then ` COLLATE <name>` for a text column.
    pub(super) fn new(name: &str, spec: &str) -> Result<Self> {
        let (declared, collation) = match spec.split_once(" COLLATE ") {
            Some((declared, collation)) => (declared, Some(collation)),
            None => (spec, None),
        };
        if let Some(collation) = collation {
            validate_sql_identifier(collation)?;
        }
        Ok(Self {
            name: name.to_string(),
            declared: declared.to_string(),
            collation: collation.map(ToString::to_string),
        })
    }

    fn base(&self) -> &str {
        self.declared.split('(').next().unwrap_or_default()
    }

    /// The column as `FOR JSON` text that loses nothing.
    fn projection(&self) -> String {
        let column = format!("t.{}", quoted_identifier(&self.name));
        match self.base() {
            "binary" | "varbinary" | "timestamp" | "rowversion" => {
                format!("CONVERT(varchar(max), {column}, 1)")
            }
            // `FOR JSON` writes 16 digits, one too few for every float to survive.
            "float" | "real" => format!("CONVERT(varchar(64), {column}, 3)"),
            _ => column,
        }
    }

    /// Parameter `index` as a value of the column's type.
    fn parameter(&self, index: usize) -> String {
        match (self.base(), &self.collation) {
            ("binary" | "varbinary", _) => format!("CONVERT({}, @P{index}, 1)", self.declared),
            ("timestamp" | "rowversion", _) => format!("CONVERT(binary(8), @P{index}, 1)"),
            // Decides the code page of the cast, which is the database's otherwise.
            ("char" | "varchar", Some(collation)) => {
                format!("CAST(@P{index} COLLATE {collation} AS {})", self.declared)
            }
            _ => format!("CAST(@P{index} AS {})", self.declared),
        }
    }
}

fn build_seek_where_clause(keys: &[KeyColumn]) -> String {
    let compare = |index: usize, operator: &str| {
        let key = &keys[index];
        format!(
            "t.{} {operator} {}",
            quoted_identifier(&key.name),
            key.parameter(index + 1)
        )
    };
    let predicates: Vec<String> = (0..keys.len())
        .map(|last| {
            let mut terms: Vec<String> = (0..last).map(|index| compare(index, "=")).collect();
            terms.push(compare(last, ">"));
            format!("({})", terms.join(" AND "))
        })
        .collect();
    // Parenthesised as a whole: a row filter is ANDed onto it.
    format!("({})", predicates.join(" OR "))
}

/// One page of a keyset scan. With `seek`, parameters 1.. are the cursor; the page size is the
/// parameter after them.
pub(super) fn build_snapshot_fetch_sql(
    table_ref: &str,
    keys: &[KeyColumn],
    columns: &[ProjectedColumn],
    seek: bool,
    condition: Option<&str>,
) -> String {
    let order_by = keys
        .iter()
        .map(|key| format!("t.{}", quoted_identifier(&key.name)))
        .collect::<Vec<_>>()
        .join(", ");
    let limit_index = if seek { keys.len() + 1 } else { 1 };
    // The operator's filter is parenthesised so an `OR` inside it cannot escape and widen
    // the keyset seek.
    let terms: Vec<String> = seek
        .then(|| build_seek_where_clause(keys))
        .into_iter()
        .chain(condition.map(|condition| format!("({condition})")))
        .collect();
    let where_clause = if terms.is_empty() {
        String::new()
    } else {
        format!("WHERE {} ", terms.join(" AND "))
    };
    format!(
        "SELECT TOP (@P{limit_index}) {} AS cursor_json, {} AS row_json \
         FROM {table_ref} AS t {where_clause}ORDER BY {order_by}",
        json_projection(keys.iter().map(|key| key.projection().into())),
        row_projection(columns, "t"),
    )
}

/// The place of one change in the stream, and so a resume point *within* a CDC window.
///
/// The order of the fields is the order of the changes. `__$command_id` is what SQL Server
/// numbers the changes of a transaction by, over all its tables; `__$seqval` is the log record a
/// change came from, and an update that moves keys has several changes per record.
///
/// `operation` is part of it because an update is two rows, op=3 (before) and op=4 (after),
/// alike in all else. Without it a page ending between them would lose the after-image.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct SqlServerCdcCursor {
    pub(crate) lsn: [u8; 10],
    pub(crate) command: i32,
    pub(crate) seqval: [u8; 10],
    pub(crate) operation: i32,
}

impl std::fmt::Display for SqlServerCdcCursor {
    /// `"{lsn}:{command}:{seqval}:{op}"`, the form an event offset and a checkpoint carry.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}:{}:{}:{}",
            lsn_bytes_to_hex(&self.lsn),
            self.command,
            lsn_bytes_to_hex(&self.seqval),
            self.operation
        )
    }
}

impl SqlServerCdcCursor {
    /// The cursor as an order within `scope`: its 28 bytes, most significant first.
    pub(crate) fn log_order(&self, scope: u64) -> crate::core::LogOrder {
        // Neither number is ever negative, so their unsigned bytes keep their order.
        let mut bytes = [0u8; 32];
        bytes[..10].copy_from_slice(&self.lsn);
        bytes[10..14].copy_from_slice(&self.command.to_be_bytes());
        bytes[14..24].copy_from_slice(&self.seqval);
        bytes[24..28].copy_from_slice(&self.operation.to_be_bytes());
        let word = |i: usize| {
            bytes[i * 8..(i + 1) * 8]
                .iter()
                .fold(0u64, |value, &byte| (value << 8) | u64::from(byte))
        };
        crate::core::LogOrder::new(scope, [word(0), word(1), word(2), word(3)])
    }

    /// Parse `"{lsn}:{command}:{seqval}:{op}"`. Returns `None` for a bare `"{lsn}"` offset,
    /// which means "start of window".
    pub(crate) fn decode(offset: &str) -> Option<Self> {
        let mut parts = offset.split(':');
        let lsn = lsn_hex_to_bytes(parts.next()?).ok()?;
        let command = parts.next()?.parse::<i32>().ok()?;
        let seqval = lsn_hex_to_bytes(parts.next()?).ok()?;
        let operation = parts.next()?.parse::<i32>().ok()?;
        Some(Self {
            lsn,
            command,
            seqval,
            operation,
        })
    }
}

/// A captured column that a change row may report as NULL without knowing its value.
///
/// SQL Server documents both kinds. `text`, `ntext` and `image` are NULL in every row of a
/// delete and in every before-image; the `(max)` types are NULL in a before-image unless the
/// update changed them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct LargeColumn {
    pub(super) name: String,
    /// Its position in `__$update_mask`.
    pub(super) ordinal: i32,
    /// `text`, `ntext` or `image`.
    pub(super) legacy: bool,
}

/// One page of a capture instance's changes, then the low endpoint of what it retains.
///
/// The page comes from the change table itself: `cdc.fn_cdc_get_all_changes_*` leaves
/// `__$command_id` out, and nothing else orders the changes of a transaction. What the function
/// checks before it reads is the second result; it is read after the rows because cleanup moves
/// the endpoint first and deletes second.
pub(super) fn build_cdc_poll_sql(
    capture_instance: &str,
    columns: &[ProjectedColumn],
    large_columns: &[LargeColumn],
    limit: usize,
    (start, end): (&[u8; 10], &[u8; 10]),
    cursor: Option<&SqlServerCdcCursor>,
    before: Option<&[u8; 10]>,
) -> String {
    const ORDER: &str = "c.__$start_lsn, c.__$command_id, c.__$seqval, c.__$operation";
    let binary = |lsn: &[u8; 10]| format!("CONVERT(binary(10), '{}', 1)", lsn_bytes_to_hex(lsn));

    // SQL Server renders every type, as on the snapshot path: one row reads the same on both.
    let row_projection = row_projection(columns, "c");
    // One digit per large column: whether the update changed it.
    let changed: String = large_columns
        .iter()
        .map(|column| {
            format!(
                ", sys.fn_cdc_is_bit_set({}, c.__$update_mask)",
                column.ordinal
            )
        })
        .collect();

    let mut upper = format!("c.__$start_lsn <= {}", binary(end));
    // Where a newer capture instance of the same table takes over; see
    // `SqlServerStreamHandle::successor_floor`.
    if let Some(before) = before {
        upper.push_str(&format!(" AND c.__$start_lsn < {}", binary(before)));
    }
    // One range of the clustered index per arm, so each is a seek. A single predicate with `OR`
    // leaves it to the optimizer whether to read the transaction from its start on every page.
    let ranges = match cursor.filter(|cursor| cursor.lsn >= *start) {
        None => vec![format!("c.__$start_lsn >= {}", binary(start))],
        Some(cursor) => {
            let (lsn, seqval) = (binary(&cursor.lsn), binary(&cursor.seqval));
            let operation = cursor.operation;
            // An upgrade adds the column, and the rows from before have NULL, which sorts first.
            let command = match cursor.command {
                0 => "ISNULL(c.__$command_id, 0) = 0".to_string(),
                command => format!("c.__$command_id = {command}"),
            };
            vec![
                format!(
                    "c.__$start_lsn = {lsn} AND {command} \
                     AND c.__$seqval = {seqval} AND c.__$operation > {operation}"
                ),
                format!(
                    "c.__$start_lsn = {lsn} AND {command} \
                     AND c.__$seqval > {seqval}"
                ),
                format!(
                    "c.__$start_lsn = {lsn} AND c.__$command_id > {}",
                    cursor.command
                ),
                format!("c.__$start_lsn > {lsn}"),
            ]
        }
    };
    let arms: Vec<String> = ranges
        .iter()
        .map(|range| {
            format!(
                "SELECT * FROM (SELECT TOP ({limit}) * FROM cdc.[{capture_instance}_CT] AS c \
                 WHERE {range} AND {upper} ORDER BY {ORDER}) AS arm"
            )
        })
        .collect();

    // `fn_cdc_map_lsn_to_time` answers in the server's local time. The offset is today's, so an
    // event from the other side of a daylight-saving change is an hour off.
    format!(
        "SELECT TOP ({limit}) \
         sys.fn_varbintohexstr(c.__$start_lsn) AS start_lsn_hex, \
         ISNULL(c.__$command_id, 0) AS command_id, \
         sys.fn_varbintohexstr(c.__$seqval) AS seqval_hex, \
         c.__$operation AS operation, \
         DATEDIFF_BIG(MILLISECOND, '1970-01-01T00:00:00+00:00', \
             COALESCE(TODATETIMEOFFSET(sys.fn_cdc_map_lsn_to_time(c.__$start_lsn), \
                 DATEPART(TZOFFSET, SYSDATETIMEOFFSET())), SYSDATETIMEOFFSET())) AS ts_ms, \
         {row_projection} AS row_json, \
         CONCAT('', ''{changed}) AS changed_large \
         FROM ({}) AS c ORDER BY {ORDER}; \
         SELECT sys.fn_varbintohexstr(sys.fn_cdc_get_min_lsn('{capture_instance}'))",
        arms.join(" UNION ALL "),
    )
}

pub(super) fn build_snapshot_row_count_sql(schema: &str, table: &str) -> String {
    format!(
        "SELECT COUNT_BIG(1) FROM {}",
        qualified_table_name(schema, table)
    )
}

/// Decode a `FOR JSON PATH` row payload with every scalar rendered as its source text.
///
/// Parsed straight into `Value`, a `DECIMAL(38,4)` or `FLOAT` would pass through `f64` and
/// **silently lose its low digits**, and a `bigint` would arrive as `42` where PostgreSQL's arrives
/// as `"42"`.
///
/// `RawValue` hands back each value's **original token text**, so re-emitting it as a JSON string
/// is exact. Objects and arrays (a `json`-typed column, say) keep their structure; `null` stays
/// `null`; strings keep their decoded value.
pub(super) fn decode_row_json_as_text(
    row_json: &str,
) -> Result<serde_json::Map<String, serde_json::Value>> {
    use serde_json::value::RawValue;

    let raw: ahash::AHashMap<String, &RawValue> =
        serde_json::from_str(row_json).map_err(|error| {
            Error::SerializationError(format!("sqlserver row JSON decode failed: {error}"))
        })?;

    let mut object = serde_json::Map::with_capacity(raw.len());
    for (name, value) in raw {
        let text = value.get().trim();
        let converted = match text.as_bytes().first() {
            // `null` — a genuine SQL NULL, and it must stay distinguishable from the
            // four-character string "null".
            Some(b'n') => serde_json::Value::Null,
            // Already a JSON string: decode the escapes and keep the value.
            Some(b'"') => serde_json::from_str(text).map_err(|error| {
                Error::SerializationError(format!(
                    "sqlserver row JSON decode failed for column '{name}': {error}"
                ))
            })?,
            // Structured value (a `json`-typed column) — keep the structure.
            Some(b'{') | Some(b'[') => serde_json::from_str(text).map_err(|error| {
                Error::SerializationError(format!(
                    "sqlserver row JSON decode failed for column '{name}': {error}"
                ))
            })?,
            // Number or boolean: re-emit the source text verbatim.
            _ => serde_json::Value::String(text.to_string()),
        };
        object.insert(name, converted);
    }
    Ok(object)
}

/// A projected row under its column names; see [`json_projection`].
pub(super) fn decode_row_json(
    row_json: &str,
    columns: &[ProjectedColumn],
) -> Result<serde_json::Value> {
    let mut row = decode_row_json_as_text(row_json)?;
    columns
        .iter()
        .enumerate()
        .map(|(index, column)| match row.remove(&index.to_string()) {
            Some(value) => Ok((column.name.clone(), column.decode(value)?)),
            None => Err(Error::SerializationError(format!(
                "sqlserver row JSON has no value for column '{}'",
                column.name
            ))),
        })
        .collect::<Result<serde_json::Map<_, _>>>()
        .map(serde_json::Value::Object)
}

/// The key a row was projected with, as the text [`KeyColumn`] casts back.
pub(super) fn decode_cursor(cursor_json: &str, keys: usize) -> Result<Vec<String>> {
    let mut cursor = decode_row_json_as_text(cursor_json)?;
    (0..keys)
        .map(|index| match cursor.remove(&index.to_string()) {
            Some(serde_json::Value::String(text)) => Ok(text),
            other => Err(Error::CheckpointError(format!(
                "sqlserver snapshot cursor has {other:?} for key column {index}, not a value"
            ))),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(name: &str, spec: &str) -> KeyColumn {
        KeyColumn::new(name, spec).unwrap()
    }

    /// A cursor crosses JSON as text and must come back as the very value it was.
    #[test]
    fn a_key_is_compared_as_a_value_of_its_own_type() {
        for (spec, projection, parameter) in [
            ("bigint", "t.[k]", "CAST(@P1 AS bigint)"),
            ("decimal(38,4)", "t.[k]", "CAST(@P1 AS decimal(38,4))"),
            (
                "varchar(20) COLLATE Latin1_General_CI_AS",
                "t.[k]",
                "CAST(@P1 COLLATE Latin1_General_CI_AS AS varchar(20))",
            ),
            (
                "nvarchar(20) COLLATE Latin1_General_CI_AS",
                "t.[k]",
                "CAST(@P1 AS nvarchar(20))",
            ),
            (
                "varbinary(16)",
                "CONVERT(varchar(max), t.[k], 1)",
                "CONVERT(varbinary(16), @P1, 1)",
            ),
            (
                "timestamp",
                "CONVERT(varchar(max), t.[k], 1)",
                "CONVERT(binary(8), @P1, 1)",
            ),
            (
                "float",
                "CONVERT(varchar(64), t.[k], 3)",
                "CAST(@P1 AS float)",
            ),
        ] {
            let key = key("k", spec);
            assert_eq!(key.projection(), projection, "{spec}");
            assert_eq!(key.parameter(1), parameter, "{spec}");
        }
        assert!(KeyColumn::new("k", "varchar(5) COLLATE x; DROP TABLE t").is_err());
        assert_eq!(
            decode_cursor(r#"{"0":12345678901234567890.0001,"1":"a"}"#, 2).unwrap(),
            ["12345678901234567890.0001", "a"]
        );
        assert!(
            decode_cursor(r#"{"0":null}"#, 1).is_err(),
            "`> NULL` matches nothing"
        );
    }

    #[test]
    fn a_composite_key_seeks_past_its_cursor() {
        let sql = build_snapshot_fetch_sql(
            "[dbo].[t]",
            &[key("a", "int"), key("b", "int")],
            &[
                ProjectedColumn::new("a", "int"),
                ProjectedColumn::new("b", "int"),
            ],
            true,
            None,
        );
        assert!(sql.contains("SELECT TOP (@P3)"), "{sql}");
        assert!(
            sql.contains(
                "WHERE ((t.[a] > CAST(@P1 AS int)) OR \
                 (t.[a] = CAST(@P1 AS int) AND t.[b] > CAST(@P2 AS int))) \
                 ORDER BY t.[a], t.[b]"
            ),
            "{sql}"
        );
    }

    /// `FOR JSON PATH` would nest `a.b` under `a`, and the value would read as missing.
    #[test]
    fn a_column_name_with_a_dot_keeps_its_value() {
        let columns = [
            ProjectedColumn::new("id", "int"),
            ProjectedColumn::new("a.b", "int"),
        ];
        assert!(row_projection(&columns, "t").contains("t.[a.b] AS [1]"));
        assert_eq!(
            decode_row_json(r#"{"0":1,"1":"x"}"#, &columns).unwrap(),
            serde_json::json!({"id": "1", "a.b": "x"})
        );
        assert!(decode_row_json(r#"{"0":1}"#, &columns).is_err());
    }

    /// `FOR JSON` alone writes 0.1 + 0.2 as `3.000000000000000e-001`.
    #[test]
    fn a_float_is_read_with_every_digit_and_written_shortest() {
        let columns = [
            ProjectedColumn::new("f", "float"),
            ProjectedColumn::new("r", "real"),
            ProjectedColumn::new("t", "varchar"),
        ];
        let sql = row_projection(&columns, "c");
        assert!(
            sql.contains("CONVERT(varchar(64), c.[f], 3) AS [0]"),
            "{sql}"
        );
        assert!(
            sql.contains("CONVERT(varchar(64), c.[r], 3) AS [1]"),
            "{sql}"
        );
        assert!(sql.contains("c.[t] AS [2]"), "{sql}");
        assert_eq!(
            decode_row_json(
                r#"{"0":"3.0000000000000004e-001","1":"1.0000000149011612e-001","2":"1e1"}"#,
                &columns
            )
            .unwrap(),
            serde_json::json!({"f": "0.30000000000000004", "r": "0.1", "t": "1e1"})
        );
        assert_eq!(
            decode_row_json(r#"{"0":null,"1":null,"2":null}"#, &columns).unwrap(),
            serde_json::json!({"f": null, "r": null, "t": null})
        );
    }

    #[test]
    fn an_lsn_increments_with_its_carry() {
        let mut lsn = [0u8; 10];
        lsn[9] = 0xff;
        lsn[8] = 0xff;
        let mut next = [0u8; 10];
        next[7] = 1;
        assert_eq!(increment_lsn(&lsn), next);
    }

    /// Stored and compared across builds, so the value itself is pinned.
    #[test]
    fn a_transaction_id_is_stable() {
        let lsn = lsn_hex_to_bytes("0x0000002a0000015a0002").unwrap();
        assert_eq!(tx_id_from_lsn(&lsn), tx_id_from_lsn(&lsn));
        assert_ne!(tx_id_from_lsn(&lsn), tx_id_from_lsn(&increment_lsn(&lsn)));
        assert_eq!(tx_id_from_lsn(&[0; 10]), 0x69d307cc20f6ef8d);
    }

    #[test]
    fn a_high_precision_decimal_survives_the_row_decode_exactly() {
        // Parsing straight into `Value` would route a JSON number through `f64`, and
        // `DECIMAL(38,4)` would lose its low digits.
        let decoded = decode_row_json_as_text(
            r#"{"exact":12345678901234.5678,"big":9223372036854775807,"dbl":0.30000000000000004}"#,
        )
        .expect("decodes");
        assert_eq!(decoded["exact"], serde_json::json!("12345678901234.5678"));
        assert_eq!(decoded["big"], serde_json::json!("9223372036854775807"));
        assert_eq!(decoded["dbl"], serde_json::json!("0.30000000000000004"));
    }

    #[test]
    fn null_stays_null_and_strings_keep_their_decoded_value() {
        // A SQL NULL must stay distinguishable from the four-character string "null", and a
        // string column must not gain a layer of quoting on the way through.
        let decoded = decode_row_json_as_text(
            r#"{"missing":null,"literal":"null","text":"café","flag":true}"#,
        )
        .expect("decodes");
        assert_eq!(decoded["missing"], serde_json::Value::Null);
        assert_eq!(decoded["literal"], serde_json::json!("null"));
        assert_eq!(decoded["text"], serde_json::json!("café"));
        assert_eq!(
            decoded["flag"],
            serde_json::json!("true"),
            "booleans render as text like every other scalar",
        );
    }

    #[test]
    fn a_structured_column_keeps_its_structure() {
        // A `json`-typed column is not a scalar, so flattening it to text would destroy
        // information a sink can use.
        let decoded =
            decode_row_json_as_text(r#"{"doc":{"a":[1,2]},"arr":[1,2]}"#).expect("decodes");
        assert_eq!(decoded["doc"], serde_json::json!({"a": [1, 2]}));
        assert_eq!(decoded["arr"], serde_json::json!([1, 2]));
    }

    #[test]
    fn a_row_filter_is_parenthesised_so_an_or_cannot_widen_the_keyset_seek() {
        // `a > b AND x = 1 OR y = 2` binds as `(a > b AND x = 1) OR y = 2`, which returns
        // rows *before* the cursor — so every chunk re-reads them and the snapshot never
        // advances. Parentheses are what stop an operator's filter doing that.
        let sql = build_snapshot_fetch_sql(
            "[dbo].[orders]",
            &[key("id", "bigint")],
            &[ProjectedColumn::new("id", "int")],
            true,
            Some("tenant = 1 OR legacy = 1"),
        );
        assert!(
            sql.contains("AND (tenant = 1 OR legacy = 1)"),
            "the filter must be parenthesised and ANDed onto the seek: {sql}"
        );
    }

    /// `FOR JSON` drops a NULL column's key unless told otherwise, and an absent column means
    /// "not captured" (as an unchanged TOAST value does), not NULL. The stream writes explicit
    /// nulls, so the snapshot must too, or one row reads two ways.
    #[test]
    fn a_snapshot_row_keeps_its_null_columns() {
        let sql = build_snapshot_fetch_sql(
            "[dbo].[orders]",
            &[key("id", "bigint")],
            &[
                ProjectedColumn::new("id", "int"),
                ProjectedColumn::new("note", "int"),
            ],
            false,
            None,
        );
        assert!(
            sql.contains("WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES) AS row_json"),
            "{sql}"
        );
    }

    #[test]
    fn a_row_filter_becomes_the_where_clause_on_the_first_chunk() {
        let sql = build_snapshot_fetch_sql(
            "[dbo].[orders]",
            &[key("id", "bigint")],
            &[ProjectedColumn::new("id", "int")],
            false,
            Some("tenant = 1"),
        );
        assert!(sql.contains("WHERE (tenant = 1)"), "{sql}");
    }

    #[test]
    fn no_filter_leaves_the_chunk_sql_unfiltered() {
        let sql = build_snapshot_fetch_sql(
            "[dbo].[orders]",
            &[key("id", "bigint")],
            &[ProjectedColumn::new("id", "int")],
            false,
            None,
        );
        assert!(!sql.contains("WHERE"), "{sql}");
    }
}
