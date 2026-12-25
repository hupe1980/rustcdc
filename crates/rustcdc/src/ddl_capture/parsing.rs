//! Internal parsing helpers for DDL statement analysis.

use super::{DdlDialect, SchemaDiffOperation};
use crate::schema_history::ColumnDef;

/// Case-insensitive ASCII search returning an offset into `haystack` **itself**.
///
/// `haystack.to_uppercase().find(needle)` returns an offset into the *uppercased* copy, and
/// the two disagree whenever a character changes byte length when folded: `ı` is two bytes and
/// uppercases to a one-byte `I`. Indexing the original with that offset reads the wrong bytes,
/// and lands inside a character often enough to panic.
///
/// The needle is ASCII, so a match can never begin inside a multi-byte character — every
/// continuation byte is `0x80..=0xBF` and no ASCII byte compares equal to one. The boundary
/// checks are kept anyway, because they cost a comparison.
pub(crate) fn find_ascii_ci(haystack: &str, needle: &str) -> Option<usize> {
    let hay = haystack.as_bytes();
    let pat = needle.as_bytes();
    if pat.is_empty() || hay.len() < pat.len() {
        return None;
    }
    (0..=hay.len() - pat.len()).find(|&index| {
        hay[index..index + pat.len()].eq_ignore_ascii_case(pat)
            && haystack.is_char_boundary(index)
            && haystack.is_char_boundary(index + pat.len())
    })
}

/// Case-insensitive ASCII prefix strip, returning the remainder of the **original**.
///
/// The counterpart to [`find_ascii_ci`]: matching on an uppercased copy and then slicing the
/// original by the keyword's length couples two strings that need not share offsets.
/// `split_at_checked` rather than `split_at`, because a byte length can land mid-character.
pub(crate) fn strip_prefix_ascii_ci<'a>(input: &'a str, prefix: &str) -> Option<&'a str> {
    let (candidate, rest) = input.split_at_checked(prefix.len())?;
    candidate.eq_ignore_ascii_case(prefix).then_some(rest)
}

pub(crate) fn parse_alter_clause(clause: &str) -> Option<SchemaDiffOperation> {
    let trimmed = clause.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(raw) = strip_prefix_ascii_ci(trimmed, "ADD COLUMN ")
        .or_else(|| strip_prefix_ascii_ci(trimmed, "ADD "))
    {
        let raw = strip_optional_keyword(raw.trim(), "IF NOT EXISTS");
        if !is_column_clause_candidate(raw) {
            return Some(SchemaDiffOperation::Unsupported {
                clause: normalize_clause_for_diff(trimmed),
            });
        }
        let column = parse_simple_column(raw)?;
        return Some(SchemaDiffOperation::AddColumn { column });
    }

    if let Some(raw) = strip_prefix_ascii_ci(trimmed, "DROP COLUMN ")
        .or_else(|| strip_prefix_ascii_ci(trimmed, "DROP "))
    {
        let raw = strip_optional_keyword(raw.trim(), "IF EXISTS");
        if !is_column_clause_candidate(raw) {
            return Some(SchemaDiffOperation::Unsupported {
                clause: normalize_clause_for_diff(trimmed),
            });
        }
        let name = raw
            .split_whitespace()
            .next()
            .map(normalize_identifier)
            .unwrap_or_default();
        if !name.is_empty() {
            return Some(SchemaDiffOperation::DropColumn { name });
        }
        return None;
    }

    if let Some(raw) = strip_prefix_ascii_ci(trimmed, "RENAME COLUMN ") {
        let raw = raw.trim_start();
        if let Some(to_pos) = find_ascii_ci(raw, " TO ") {
            let from = normalize_identifier(raw[..to_pos].trim());
            let to = normalize_identifier(raw[to_pos + 4..].trim());
            if !from.is_empty() && !to.is_empty() {
                return Some(SchemaDiffOperation::RenameColumn { from, to });
            }
        }
    }

    Some(SchemaDiffOperation::Unsupported {
        clause: normalize_clause_for_diff(trimmed),
    })
}

pub(crate) fn is_column_clause_candidate(raw: &str) -> bool {
    let first_token = raw.split_whitespace().next().unwrap_or("").trim();
    if first_token.is_empty() {
        return false;
    }

    // Quoted identifiers like "constraint" are valid column names.
    if first_token.starts_with('"') || first_token.starts_with('`') || first_token.starts_with('[')
    {
        return true;
    }

    let upper = first_token
        .trim_matches(|c: char| c == ',' || c == ';')
        .to_uppercase();

    !matches!(
        upper.as_str(),
        "CONSTRAINT"
            | "PRIMARY"
            | "FOREIGN"
            | "UNIQUE"
            | "CHECK"
            | "INDEX"
            | "KEY"
            | "FULLTEXT"
            | "SPATIAL"
            | "PARTITION"
            | "DEFAULT"
            | "LIKE"
            | "SELECT"
    )
}

pub(crate) fn normalize_clause_for_diff(clause: &str) -> String {
    let trimmed = clause.trim().trim_end_matches([';', ',']);
    let mut normalized = String::with_capacity(trimmed.len());
    let mut in_whitespace = false;
    let mut quote_state: Option<char> = None;

    let mut chars = trimmed.chars().peekable();
    while let Some(ch) = chars.next() {
        match quote_state {
            Some(']') => {
                normalized.push(ch);
                if ch == ']' {
                    if matches!(chars.peek(), Some(']')) {
                        if let Some(next) = chars.next() {
                            normalized.push(next);
                        }
                    } else {
                        quote_state = None;
                    }
                }
                continue;
            }
            Some(quote) => {
                normalized.push(ch);
                if ch == '\\' {
                    if let Some(next) = chars.next() {
                        normalized.push(next);
                    }
                    continue;
                }
                if ch == quote {
                    if matches!(chars.peek(), Some(next) if *next == quote) {
                        if let Some(next) = chars.next() {
                            normalized.push(next);
                        }
                    } else {
                        quote_state = None;
                    }
                }
                continue;
            }
            None => {}
        }

        if ch.is_whitespace() {
            if !in_whitespace {
                normalized.push(' ');
                in_whitespace = true;
            }
            continue;
        }

        in_whitespace = false;
        match ch {
            '[' => {
                quote_state = Some(']');
                normalized.push(ch);
            }
            '"' | '\'' | '`' => {
                quote_state = Some(ch);
                normalized.push(ch);
            }
            _ if ch.is_ascii_lowercase() => normalized.push(ch.to_ascii_uppercase()),
            _ => normalized.push(ch),
        }
    }

    normalized.trim().to_string()
}

pub(crate) fn split_sql_clauses(input: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut current = String::new();

    let mut quote_state: Option<char> = None;
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        match quote_state {
            Some(']') => {
                current.push(ch);
                if ch == ']' {
                    if matches!(chars.peek(), Some(']')) {
                        if let Some(next) = chars.next() {
                            current.push(next);
                        }
                    } else {
                        quote_state = None;
                    }
                }
                continue;
            }
            Some(quote) => {
                current.push(ch);
                if ch == '\\' {
                    if let Some(next) = chars.next() {
                        current.push(next);
                    }
                    continue;
                }
                if ch == quote {
                    if matches!(chars.peek(), Some(next) if *next == quote) {
                        if let Some(next) = chars.next() {
                            current.push(next);
                        }
                    } else {
                        quote_state = None;
                    }
                }
                continue;
            }
            None => {}
        }

        match ch {
            '"' | '\'' | '`' => {
                quote_state = Some(ch);
                current.push(ch);
            }
            '[' => {
                quote_state = Some(']');
                current.push(ch);
            }
            '(' => {
                depth = depth.saturating_add(1);
                current.push(ch);
            }
            ')' => {
                depth = depth.saturating_sub(1);
                current.push(ch);
            }
            ',' if depth == 0 => {
                if !current.trim().is_empty() {
                    out.push(current.trim().to_string());
                }
                current.clear();
            }
            _ => current.push(ch),
        }
    }

    if !current.trim().is_empty() {
        out.push(current.trim().to_string());
    }

    out
}

pub(crate) fn strip_optional_keyword<'a>(input: &'a str, keyword: &str) -> &'a str {
    let trimmed = input.trim_start();
    // `split_at_checked` rather than a length test plus `split_at`: the length test admits an
    // index that is long enough but lands *inside* a multi-byte character, and `split_at`
    // panics there. `ADD COLUMN kundennummerü VARCHAR(10)` did exactly that — byte 13, the
    // length of "IF NOT EXISTS", falls in the middle of the `ü`.
    let Some((candidate, rest)) = trimmed.split_at_checked(keyword.len()) else {
        return trimmed;
    };
    if candidate.eq_ignore_ascii_case(keyword)
        && (rest.is_empty()
            || rest
                .chars()
                .next()
                .map(char::is_whitespace)
                .unwrap_or(false))
    {
        rest.trim_start()
    } else {
        trimmed
    }
}

/// Helper function to extract schema-qualified table name from a DDL statement.
///
/// Handles both quoted and unquoted identifiers across different databases.
pub fn extract_qualified_name(sql: &str) -> Option<(String, String)> {
    extract_qualified_name_with_default(sql, "public")
}

/// Extract schema-qualified table name and apply the given default schema.
pub fn extract_qualified_name_with_default(
    sql: &str,
    default_schema: &str,
) -> Option<(String, String)> {
    let sql = sql.trim();

    let (parts, _) = split_qualified_name(sql);
    match parts.as_slice() {
        [] => None,
        [table] => Some((default_schema.to_string(), normalize_identifier(table))),
        _ => {
            let schema = normalize_identifier(&parts[parts.len() - 2]);
            let table = normalize_identifier(&parts[parts.len() - 1]);
            if schema.is_empty() || table.is_empty() {
                None
            } else {
                Some((schema, table))
            }
        }
    }
}

/// The dotted name at the start of `sql`, quoting kept, and what follows it. No parts when
/// there is no name or one part of it is empty.
pub(crate) fn split_qualified_name(sql: &str) -> (Vec<String>, &str) {
    let mut parts = Vec::new();
    let mut rest = sql.trim_start();
    loop {
        let (part, after) = match rest.chars().next() {
            Some(open @ ('"' | '`' | '[')) => {
                let close = if open == '[' { ']' } else { open };
                let Some((part, after)) = extract_quoted_identifier(rest, close) else {
                    return (Vec::new(), rest);
                };
                let after = &rest[rest.len() - after.len()..];
                (part, after)
            }
            _ => {
                let end = rest
                    .find(|c: char| c.is_whitespace() || matches!(c, '.' | '(' | ')' | ',' | ';'))
                    .unwrap_or(rest.len());
                (rest[..end].to_string(), &rest[end..])
            }
        };
        if part.is_empty() {
            return (Vec::new(), rest);
        }
        parts.push(part);
        rest = after.trim_start();
        match rest.strip_prefix('.') {
            Some(after_dot) => rest = after_dot.trim_start(),
            None => return (parts, rest),
        }
    }
}

/// `sql` with the content of every quoted region replaced by `x`, byte for byte, so that
/// structure can be searched for without matching inside a name, a default or a comment text.
fn mask_quoted(sql: &str) -> String {
    let mut masked = String::with_capacity(sql.len());
    let mut close: Option<char> = None;
    let mut chars = sql.chars().peekable();
    while let Some(ch) = chars.next() {
        match close {
            None => {
                close = match ch {
                    '"' | '\'' | '`' => Some(ch),
                    '[' => Some(']'),
                    _ => None,
                };
                masked.push(ch);
            }
            Some(end) if ch == end => {
                if chars.peek() == Some(&end) {
                    chars.next();
                    masked.push_str("xx");
                } else {
                    close = None;
                    masked.push(ch);
                }
            }
            Some(_) => {
                masked.extend(std::iter::repeat_n('x', ch.len_utf8()));
                if ch == '\\'
                    && matches!(close, Some('"' | '\''))
                    && let Some(escaped) = chars.next()
                {
                    masked.extend(std::iter::repeat_n('x', escaped.len_utf8()));
                }
            }
        }
    }
    masked
}

/// The content of the first top-level parenthesised list in `sql`.
fn first_parenthesised(sql: &str) -> Option<&str> {
    let masked = mask_quoted(sql);
    let start = masked.find('(')?;
    let mut depth = 0usize;
    for (offset, byte) in masked[start..].bytes().enumerate() {
        match byte {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(&sql[start + 1..start + offset]);
                }
            }
            _ => {}
        }
    }
    None
}

/// Remove comments outside quotes, and unwrap MySQL's versioned comments (`/*!40005 x */`,
/// `/*M!100401 x */`), whose content the server executes.
pub(crate) fn strip_comments(dialect: DdlDialect, sql: &str) -> String {
    let mysql = dialect == DdlDialect::Mysql;
    let mut out = String::with_capacity(sql.len());
    let mut quote: Option<char> = None;
    let mut versioned = false;
    let mut rest = sql;
    while let Some(ch) = rest.chars().next() {
        let mut keep = ch.len_utf8();
        if let Some(close) = quote {
            if ch == '\\' && matches!(close, '"' | '\'') {
                keep += rest[1..].chars().next().map_or(0, char::len_utf8);
            } else if ch == close {
                // A doubled quote closes and reopens, which keeps the same text.
                quote = None;
            }
        } else if versioned && rest.starts_with("*/") {
            versioned = false;
            out.push(' ');
            rest = &rest[2..];
            continue;
        } else if let Some(body) = rest
            .strip_prefix("/*!")
            .or_else(|| rest.strip_prefix("/*M!"))
            .filter(|_| mysql)
        {
            versioned = true;
            rest = body.trim_start_matches(|c: char| c.is_ascii_digit());
            continue;
        } else if let Some(body) = rest.strip_prefix("/*") {
            out.push(' ');
            rest = body.split_once("*/").map_or("", |(_, after)| after);
            continue;
        } else if (mysql && ch == '#')
            || rest
                .strip_prefix("--")
                .is_some_and(|after| !mysql || after.chars().next().is_none_or(char::is_whitespace))
        {
            out.push(' ');
            rest = rest.find('\n').map_or("", |end| &rest[end..]);
            continue;
        } else {
            quote = match ch {
                '"' | '\'' | '`' => Some(ch),
                '[' if dialect == DdlDialect::SqlServer => Some(']'),
                _ => None,
            };
        }
        out.push_str(&rest[..keep]);
        rest = &rest[keep..];
    }
    out
}

/// What a table statement does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TableVerb {
    Create,
    Alter,
    Drop,
    Truncate,
    Rename,
}

/// The head of a statement about tables: what it does, which tables it names, and the text
/// after the names.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TableStatement<'a> {
    pub(crate) verb: TableVerb,
    /// `(schema, table)`, in statement order without repeats. A rename names both sides.
    pub(crate) tables: Vec<(Option<String>, String)>,
    pub(crate) body: &'a str,
}

/// Consume `keyword` at the start of `input` if it stands there as a whole word.
fn eat(input: &mut &str, keyword: &str) -> bool {
    let Some(rest) = strip_prefix_ascii_ci(input.trim_start(), keyword) else {
        return false;
    };
    if rest
        .chars()
        .next()
        .is_some_and(|c| c.is_alphanumeric() || matches!(c, '_' | '$'))
    {
        return false;
    }
    *input = rest;
    true
}

/// Read the head of a `CREATE`/`ALTER`/`DROP`/`TRUNCATE`/`RENAME TABLE` statement.
///
/// `sql` has no comments ([`strip_comments`]). `None` for every other statement, temporary
/// tables included: those are never captured.
pub(crate) fn parse_table_statement(sql: &str) -> Option<TableStatement<'_>> {
    let mut input = sql;
    let verb = if eat(&mut input, "CREATE") {
        if eat(&mut input, "OR") {
            eat(&mut input, "REPLACE");
        }
        eat(&mut input, "UNLOGGED");
        TableVerb::Create
    } else if eat(&mut input, "ALTER") {
        eat(&mut input, "ONLINE");
        eat(&mut input, "IGNORE");
        TableVerb::Alter
    } else if eat(&mut input, "DROP") {
        TableVerb::Drop
    } else if eat(&mut input, "TRUNCATE") {
        TableVerb::Truncate
    } else if eat(&mut input, "RENAME") {
        TableVerb::Rename
    } else {
        return None;
    };
    let named =
        eat(&mut input, "TABLE") || (verb != TableVerb::Create && eat(&mut input, "TABLES"));
    if !named && verb != TableVerb::Truncate {
        return None;
    }
    if eat(&mut input, "IF") {
        eat(&mut input, "NOT");
        eat(&mut input, "EXISTS");
    }
    eat(&mut input, "ONLY");

    let mut tables = Vec::new();
    loop {
        let (parts, rest) = split_qualified_name(input);
        let table = normalize_identifier(parts.last()?);
        let schema = parts
            .len()
            .checked_sub(2)
            .map(|index| normalize_identifier(&parts[index]));
        if table.is_empty() || schema.as_deref() == Some("") {
            return None;
        }
        if !tables.contains(&(schema.clone(), table.clone())) {
            tables.push((schema, table));
        }
        input = rest;
        // MariaDB allows `WAIT n`/`NOWAIT` between the old name and `TO`.
        if verb == TableVerb::Rename {
            if eat(&mut input, "WAIT") {
                input = input
                    .trim_start()
                    .trim_start_matches(|c: char| c.is_ascii_digit());
            }
            eat(&mut input, "NOWAIT");
            if eat(&mut input, "TO") {
                continue;
            }
        }
        match input.trim_start().strip_prefix(',') {
            Some(next)
                if matches!(
                    verb,
                    TableVerb::Drop | TableVerb::Rename | TableVerb::Truncate
                ) =>
            {
                input = next;
            }
            _ => break,
        }
    }
    Some(TableStatement {
        verb,
        tables,
        body: input.trim_start(),
    })
}

/// Extract primary keys from a CREATE TABLE statement.
pub fn extract_primary_keys(sql: &str) -> Vec<String> {
    let Some(definitions) = first_parenthesised(sql) else {
        return Vec::new();
    };
    let mut inline = Vec::new();
    for clause in split_sql_clauses(definitions) {
        let masked = mask_quoted(&clause);
        let Some(at) = find_ascii_ci(&masked, "PRIMARY KEY") else {
            continue;
        };
        if !is_column_clause_candidate(&clause) {
            // `[CONSTRAINT name] PRIMARY KEY [...] (a, b(10), c DESC)`: a table constraint.
            return first_parenthesised(&clause[at..])
                .map(split_sql_clauses)
                .unwrap_or_default()
                .iter()
                .filter_map(|column| extract_first_identifier(column))
                .map(|(name, _)| normalize_identifier(&name))
                .collect();
        }
        if let Some((name, _)) = extract_first_identifier(&clause) {
            inline.push(normalize_identifier(&name));
        }
    }
    inline
}

/// Helper to normalize SQL identifiers (remove quotes, lowercase if unquoted).
pub fn normalize_identifier(ident: &str) -> String {
    let trimmed = ident.trim().trim_end_matches([';', ',']);

    if trimmed.starts_with('"') && trimmed.ends_with('"') && trimmed.len() >= 2 {
        return trimmed[1..trimmed.len() - 1]
            .replace("\"\"", "\"")
            .to_lowercase();
    }

    if trimmed.starts_with('`') && trimmed.ends_with('`') && trimmed.len() >= 2 {
        return trimmed[1..trimmed.len() - 1]
            .replace("``", "`")
            .to_lowercase();
    }

    if trimmed.starts_with('[') && trimmed.ends_with(']') && trimmed.len() >= 2 {
        return trimmed[1..trimmed.len() - 1]
            .replace("]]", "]")
            .to_lowercase();
    }

    trimmed.to_lowercase()
}

/// Helper to extract column definitions from a CREATE TABLE statement.
pub fn extract_columns_from_create(sql: &str) -> Vec<ColumnDef> {
    let mut columns = Vec::new();

    if let Some(content) = first_parenthesised(sql) {
        for clause in split_sql_clauses(content) {
            let trimmed = clause.trim();
            if is_column_clause_candidate(trimmed)
                && let Some(col) = parse_enhanced_column(trimmed)
            {
                columns.push(col);
            }
        }
    }

    columns
}

pub(crate) fn parse_simple_column(def: &str) -> Option<ColumnDef> {
    let def = def.trim();
    let tokens: Vec<&str> = def.split_whitespace().collect();

    if tokens.len() < 2 {
        return None;
    }

    let name = normalize_identifier(tokens[0]);
    let data_type = tokens[1]
        .trim_matches(|c: char| c == ';' || c == ',')
        .to_uppercase();
    let nullable = find_ascii_ci(&mask_quoted(def), "NOT NULL").is_none();

    Some(ColumnDef {
        name,
        data_type,
        nullable,
        constraints: vec![],
    })
}

pub(crate) fn parse_enhanced_column(def: &str) -> Option<ColumnDef> {
    let def = def.trim();

    // Extract column name (first quoted or unquoted token)
    let (name, rest) = extract_first_identifier(def)?;
    let name = normalize_identifier(&name);

    let upper_def = mask_quoted(def).to_ascii_uppercase();

    // Check for generated/computed column indicators (stop parsing type for these)
    if upper_def.contains(" GENERATED ALWAYS AS ")
        || upper_def.contains(" AS ") && upper_def.contains("PERSISTED")
    {
        // For computed columns, just use a placeholder data type
        return Some(ColumnDef {
            name,
            data_type: "COMPUTED".to_string(),
            nullable: false, // computed columns are not nullable
            constraints: vec![],
        });
    }

    // Extract data type (second token or type(...) pattern)
    let rest = rest.trim_start();
    let (data_type, rest) = extract_column_type(rest)?;

    // Check for NOT NULL / UNIQUE / PRIMARY KEY
    let nullable = find_ascii_ci(&mask_quoted(&rest), "NOT NULL").is_none();

    Some(ColumnDef {
        name,
        data_type: data_type.to_uppercase(),
        nullable,
        constraints: vec![],
    })
}

pub(crate) fn extract_first_identifier(input: &str) -> Option<(String, String)> {
    let input = input.trim();

    if input.starts_with('"') {
        return extract_quoted_identifier(input, '"');
    } else if input.starts_with('`') {
        return extract_quoted_identifier(input, '`');
    } else if input.starts_with('[') {
        return extract_quoted_identifier(input, ']');
    } else {
        // Unquoted identifier: grab until whitespace/paren/comma
        let end_pos = input
            .char_indices()
            .find(|(_, c)| c.is_whitespace() || *c == '(' || *c == ',' || *c == ';')
            .map(|(idx, _)| idx)
            .unwrap_or(input.len());

        if end_pos > 0 {
            let identifier = input[..end_pos].to_string();
            let remaining = input[end_pos..].to_string();
            return Some((identifier, remaining));
        }
    }

    None
}

pub(crate) fn extract_quoted_identifier(input: &str, closing: char) -> Option<(String, String)> {
    let mut result = String::new();
    let mut chars = input.char_indices().peekable();

    if let Some((_, opening)) = chars.next() {
        result.push(opening);
    }

    while let Some((idx, ch)) = chars.next() {
        result.push(ch);
        if ch == closing {
            if matches!(chars.peek(), Some((_, next)) if *next == closing) {
                if let Some((_, escape_ch)) = chars.next() {
                    result.push(escape_ch);
                }
            } else {
                let remaining = input[idx + ch.len_utf8()..].to_string();
                return Some((result, remaining));
            }
        }
    }

    None
}

pub(crate) fn extract_column_type(input: &str) -> Option<(String, String)> {
    let input = input.trim_start();
    let mut depth = 0usize;
    let end = mask_quoted(input)
        .char_indices()
        .find(|(_, ch)| {
            match ch {
                '(' => depth += 1,
                ')' => depth = depth.saturating_sub(1),
                _ => {}
            }
            depth == 0 && (ch.is_whitespace() || matches!(ch, ',' | ';'))
        })
        .map_or(input.len(), |(index, _)| index);
    (end > 0).then(|| (input[..end].to_string(), input[end..].to_string()))
}
