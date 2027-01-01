//! Each Databricks result column's Arrow field, planned from the SQL type `DESCRIBE QUERY` names for it.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, IntervalUnit, Schema, SchemaRef, TimeUnit};

use crate::query::constants::{
    AS_TEXT_KEY, DATABRICKS_DECIMAL_DEFAULT, DATABRICKS_MAX_DECIMAL_PRECISION, EXTENSION_NAME_KEY,
    SOURCE_TYPE_KEY,
};

/// The schema of a result whose columns `DESCRIBE QUERY` named, with TIMESTAMP values in `zone`.
pub(crate) fn planned_schema(columns: &[(String, String)], zone: &str) -> SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|(name, type_text)| field(name, type_text, zone))
            .collect::<Vec<Field>>(),
    ))
}

/// The Arrow field of the column `name` of SQL type `type_text`; a type with no exact Arrow type, or one holding such a type, is read as its text and marked so.
pub(crate) fn field(name: &str, type_text: &str, zone: &str) -> Field {
    match value_type(type_text, zone) {
        Some((data_type, metadata)) => Field::new(name, data_type, true).with_metadata(metadata),
        None => Field::new(name, DataType::Utf8, true).with_metadata(HashMap::from([
            (SOURCE_TYPE_KEY.to_owned(), type_text.trim().to_owned()),
            (AS_TEXT_KEY.to_owned(), "true".to_owned()),
        ])),
    }
}

/// Whether a planned column is read as text, so the query casts it to `STRING`.
pub(crate) fn read_as_text(field: &Field) -> bool {
    field.metadata().contains_key(AS_TEXT_KEY)
}

/// The Arrow type and metadata of `type_text`, such as `DECIMAL(18,2)`, `ARRAY<INT>`, `MAP<STRING, INT>`, `STRUCT<a: INT, b: STRING>` or `INTERVAL DAY TO SECOND`, in any case; `None` when it, or a type inside it, has no exact Arrow type.
fn value_type(type_text: &str, zone: &str) -> Option<(DataType, HashMap<String, String>)> {
    let text = type_text.trim();
    let end = text.find(['(', '<', ' ']).unwrap_or(text.len());
    let base = text[..end].to_ascii_uppercase();
    let rest = text[end..].trim();
    let none = HashMap::new;
    let plain = |data_type: DataType| rest.is_empty().then(|| (data_type, none()));
    match base.as_str() {
        "BOOLEAN" => plain(DataType::Boolean),
        "TINYINT" | "BYTE" => plain(DataType::Int8),
        "SMALLINT" | "SHORT" => plain(DataType::Int16),
        "INT" | "INTEGER" => plain(DataType::Int32),
        "BIGINT" | "LONG" => plain(DataType::Int64),
        "FLOAT" | "REAL" => plain(DataType::Float32),
        "DOUBLE" => plain(DataType::Float64),
        "STRING" => plain(DataType::Utf8),
        "VARCHAR" | "CHAR" => sizes(rest).map(|_| (DataType::Utf8, none())),
        "BINARY" => plain(DataType::Binary),
        "DATE" => plain(DataType::Date32),
        "TIMESTAMP" | "TIMESTAMP_LTZ" => plain(DataType::Timestamp(
            TimeUnit::Microsecond,
            Some(zone.into()),
        )),
        "TIMESTAMP_NTZ" => plain(DataType::Timestamp(TimeUnit::Microsecond, None)),
        "DECIMAL" | "DEC" | "NUMERIC" => {
            let (precision, scale) = match sizes(rest)? {
                (None, _) => DATABRICKS_DECIMAL_DEFAULT,
                (Some(precision), scale) => (precision, scale.unwrap_or(0)),
            };
            let (Ok(precision), Ok(scale)) = (u8::try_from(precision), i8::try_from(scale)) else {
                return None;
            };
            (precision <= DATABRICKS_MAX_DECIMAL_PRECISION
                && scale >= 0
                && scale.unsigned_abs() <= precision)
                .then(|| (DataType::Decimal128(precision, scale), none()))
        }
        "INTERVAL" => {
            let unit = rest.to_ascii_uppercase();
            let source = HashMap::from([(SOURCE_TYPE_KEY.to_owned(), format!("INTERVAL {unit}"))]);
            let words: Vec<&str> = unit.split_whitespace().collect();
            let year_month = |word: &&str| matches!(*word, "YEAR" | "MONTH");
            let day_time = |word: &&str| matches!(*word, "DAY" | "HOUR" | "MINUTE" | "SECOND");
            match (words.iter().any(year_month), words.iter().any(day_time)) {
                (true, false) => Some((DataType::Interval(IntervalUnit::YearMonth), source)),
                (false, true) => Some((DataType::Duration(TimeUnit::Microsecond), source)),
                _ => None,
            }
        }
        "VARIANT" => plain(DataType::Utf8).map(|(data_type, _)| {
            (
                data_type,
                HashMap::from([
                    (EXTENSION_NAME_KEY.to_owned(), "arrow.json".to_owned()),
                    (SOURCE_TYPE_KEY.to_owned(), "VARIANT".to_owned()),
                ]),
            )
        }),
        "VOID" => plain(DataType::Null),
        "ARRAY" => {
            let (element, metadata) = value_type(angled(rest)?, zone)?;
            let item = Field::new("element", element, true).with_metadata(metadata);
            Some((DataType::List(Arc::new(item)), none()))
        }
        "MAP" => {
            let parts = top_level(angled(rest)?, ',');
            let [key, value] = parts.as_slice() else {
                return None;
            };
            let (key, key_metadata) = value_type(key, zone)?;
            let (value, value_metadata) = value_type(value, zone)?;
            let entries = Fields::from(vec![
                Field::new("key", key, false).with_metadata(key_metadata),
                Field::new("value", value, true).with_metadata(value_metadata),
            ]);
            let entries = Field::new("entries", DataType::Struct(entries), false);
            Some((DataType::Map(Arc::new(entries), false), none()))
        }
        "STRUCT" => {
            let mut children: Vec<Field> = Vec::new();
            for member in top_level(angled(rest)?, ',') {
                let (name, member_type) = struct_member(member)?;
                let (data_type, metadata) = value_type(member_type, zone)?;
                children.push(Field::new(name, data_type, true).with_metadata(metadata));
            }
            Some((DataType::Struct(Fields::from(children)), none()))
        }
        _ => None,
    }
}

/// The sizes in `(p)` or `(p, s)`; `(None, None)` for no parentheses, `None` when they are not numbers.
fn sizes(rest: &str) -> Option<(Option<u32>, Option<u32>)> {
    if rest.is_empty() {
        return Some((None, None));
    }
    let inner = rest.strip_prefix('(')?.strip_suffix(')')?;
    let mut numbers = inner.split(',').map(|part| part.trim().parse::<u32>());
    match (numbers.next(), numbers.next(), numbers.next()) {
        (Some(Ok(first)), None, None) => Some((Some(first), None)),
        (Some(Ok(first)), Some(Ok(second)), None) => Some((Some(first), Some(second))),
        _ => None,
    }
}

/// The text between the outer `<` and `>` of `rest`.
fn angled(rest: &str) -> Option<&str> {
    rest.strip_prefix('<')?.strip_suffix('>')
}

/// `text` split at each `separator` outside `<…>`, `(…)` and backtick-quoted names.
fn top_level(text: &str, separator: char) -> Vec<&str> {
    let mut parts: Vec<&str> = Vec::new();
    let (mut depth, mut quoted, mut start) = (0_i32, false, 0_usize);
    for (index, character) in text.char_indices() {
        match character {
            '`' => quoted = !quoted,
            '<' | '(' if !quoted => depth += 1,
            '>' | ')' if !quoted => depth -= 1,
            found if found == separator && depth == 0 && !quoted => {
                parts.push(text[start..index].trim());
                start = index + separator.len_utf8();
            }
            _ => {}
        }
    }
    parts.push(text[start..].trim());
    parts
}

/// A struct member's name and type, from `name: TYPE` or `` `odd name`: TYPE ``, without a trailing `NOT NULL`; `None` for a member with a comment or anything else after its type.
fn struct_member(member: &str) -> Option<(String, &str)> {
    let (name, rest) = match member.strip_prefix('`') {
        Some(quoted) => {
            let mut name = String::new();
            let mut characters = quoted.char_indices().peekable();
            let mut end = None;
            while let Some((index, character)) = characters.next() {
                match character {
                    '`' if characters.peek().map(|(_, next)| *next) == Some('`') => {
                        name.push('`');
                        characters.next();
                    }
                    '`' => {
                        end = Some(index + 1);
                        break;
                    }
                    other => name.push(other),
                }
            }
            (name, &quoted[end?..])
        }
        None => {
            let split = member.find([':', ' '])?;
            (member[..split].to_owned(), &member[split..])
        }
    };
    let member_type = rest.trim_start().strip_prefix(':').unwrap_or(rest).trim();
    let upper = member_type.to_ascii_uppercase();
    let member_type = match upper.strip_suffix("NOT NULL") {
        Some(kept) => member_type[..kept.len()].trim_end(),
        None => member_type,
    };
    Some((name, member_type))
}
