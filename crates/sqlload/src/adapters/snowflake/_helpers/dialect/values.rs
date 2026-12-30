use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, StringArray};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_cast::{CastOptions, cast_with_options};
use std::sync::Arc;

use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::snowflake::constants::STAGE_KEY_SYMBOLS;
use crate::adapters::snowflake::models::SnowflakeSql;
use crate::column_parse::constants::SHOWN_CHARS;
use crate::column_types::main::arrow_field::arrow_field;
use crate::column_types::models::ColumnType;
use crate::schema_plan::models::DesiredColumn;

/// Whether the direct `COPY` loads `column_type` exactly as SQLLoad's own reader does.
pub(crate) fn copyable_type(column_type: &ColumnType) -> bool {
    matches!(
        column_type,
        ColumnType::Bool
            | ColumnType::SmallInt
            | ColumnType::Int32
            | ColumnType::Int
            | ColumnType::Decimal { .. }
            | ColumnType::Float
            | ColumnType::Json
            | ColumnType::Text
            | ColumnType::Date
            | ColumnType::Time
            | ColumnType::Binary
            | ColumnType::TimestampTz
            | ColumnType::TimestampNtz
    )
}

/// `text`, SQL for a value's JSON text, read as a `column_type` column holds JSON: parsed for json, then cast to ARRAY for an array or a native `ARRAY`, and to the pinned type for a native `OBJECT` or structured `ARRAY(...)`/`OBJECT(...)`; `None` for a column whose text is cast as it is, a native `VARIANT` included.
pub(crate) fn parsed_json(text: &str, column_type: &ColumnType) -> Option<String> {
    match column_type {
        ColumnType::Json => Some(format!("PARSE_JSON({text})")),
        ColumnType::Array(_) => Some(format!("CAST(PARSE_JSON({text}) AS ARRAY)")),
        ColumnType::Native(name) if json_native(name) => {
            Some(format!("CAST(PARSE_JSON({text}) AS {name})"))
        }
        _ => None,
    }
}

/// Whether native type `name` is Snowflake's `ARRAY` or `OBJECT`, structured or not, whose values SQLLoad writes as JSON text.
pub(crate) fn json_native(name: &str) -> bool {
    let family = name.split('(').next().unwrap_or_default().trim();
    family.eq_ignore_ascii_case("ARRAY") || family.eq_ignore_ascii_case("OBJECT")
}

/// The error failing a load whose `batch` holds text that isn't JSON in a native `ARRAY` or `OBJECT` column of `columns`, which Snowflake reads as JSON: the first such value's column, its row in the batch (from 1), the value cut short, and the pins that load it.
pub(crate) fn non_json_text(batch: &RecordBatch, columns: &[DesiredColumn]) -> Option<String> {
    for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
        let Some(column) = columns.iter().find(|column| column.name == *field.name()) else {
            continue;
        };
        let ColumnType::Native(native) = &column.column_type else {
            continue;
        };
        let texts: Vec<Option<&str>> = match (json_native(native), array.data_type()) {
            (true, arrow_schema::DataType::Utf8) => array.as_string::<i32>().iter().collect(),
            (true, arrow_schema::DataType::LargeUtf8) => array.as_string::<i64>().iter().collect(),
            _ => continue,
        };
        for (row, text) in texts.into_iter().enumerate() {
            let Some(text) = text else {
                continue;
            };
            let problem = match serde_json::from_str::<serde_json::Value>(text) {
                Ok(_) => continue,
                Err(error) => error,
            };
            let cut: String = text.chars().take(SHOWN_CHARS).collect();
            let shown = match cut.len() < text.len() {
                true => format!("{cut}..."),
                false => cut,
            };
            return Some(format!(
                "column {name}: row {row} of a batch holds {shown:?}, which isn't JSON ({problem}), and a native(\"{native}\") column reads each value as JSON; pin {name} as json, or as the type its values have",
                name = column.name,
                row = row + 1
            ));
        }
    }
    None
}

/// Whether a stage path can name `key` exactly.
pub(crate) fn plain_key(key: &str) -> bool {
    unnamed_character(key).is_none()
}

/// The first character of `key` a stage path cannot name exactly: anything but letters, digits and `STAGE_KEY_SYMBOLS`.
pub(crate) fn unnamed_character(key: &str) -> Option<char> {
    key.chars().find(|character| {
        !character.is_ascii_alphanumeric() && !STAGE_KEY_SYMBOLS.contains(*character)
    })
}

/// The stage path of `folder` under `stage` (`@...`) in a `FROM` or `PUT`, quoted when the folder holds a space, which ends an unquoted path.
pub(crate) fn stage_location(stage: &str, folder: &str) -> String {
    let path = format!("{stage}/{folder}");
    match folder.contains(' ') {
        true => SnowflakeSql.render_loader_value_literal(&path),
        false => path,
    }
}

/// A partition value as text Snowflake casts to the same value SQLLoad's reader produces: the path text converted as the reader converts it, printed in full.
pub(crate) fn partition_text(raw: &str, column_type: &ColumnType) -> Result<String, String> {
    if matches!(column_type, ColumnType::Text) {
        return Ok(raw.to_owned());
    }
    let field = arrow_field("value", column_type)
        .ok_or_else(|| format!("{column_type} has no Arrow representation"))?;
    let source: ArrayRef = Arc::new(StringArray::from(vec![raw]));
    let strict = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let cast = cast_with_options(&source, field.data_type(), &strict)
        .map_err(|error| format!("{raw:?} does not convert to {column_type}: {error}"))?;
    if cast.is_null(0) {
        return Err(format!("{raw:?} does not convert to {column_type}"));
    }
    let options = FormatOptions::default()
        .with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.6f"))
        .with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.6f %:z"))
        .with_date_format(Some("%Y-%m-%d"));
    let formatter =
        ArrayFormatter::try_new(cast.as_ref(), &options).map_err(|error| error.to_string())?;
    Ok(formatter.value(0).to_string())
}
