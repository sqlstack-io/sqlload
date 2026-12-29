//! JSON and CSV values in a direct `COPY`, and the types a stage read reports for JSON keys.

use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::snowflake::constants::{
    LATIN1_ENCODING, MAX_JSON_INT, MIN_JSON_INT, MISFIT_MARKER, PINNED_OFFSET_PATTERN,
    RFC3339_PATTERN, SNOWFLAKE_ENCODINGS, UTF8_ENCODING,
};
use crate::adapters::snowflake::models::SnowflakeSql;
use crate::column_types::main::combined_type::combined_type;
use crate::column_types::models::ColumnType;
use crate::files_source::main::text_charset::text_charset;
use crate::files_source::models::{Charset, Compression, CsvOptions};

/// The characters SQLLoad's reader trims from a pinned CSV value before converting it, as a Snowflake string.
const READER_SPACE: &str = r"' \t\r\n\f'";

/// The texts SQLLoad's reader reads as `true` and as `false` in a pinned `bool` column, ignoring case and surrounding spaces, as regular expression alternatives: a `COPY` matches them with `REGEXP_SUBSTR`, as it can't call `LOWER`.
const TRUE_TEXTS: &str = "t|tr|tru|true|y|ye|yes|on|1";
const FALSE_TEXTS: &str = "f|fa|fal|fals|false|n|no|of|off|0";

/// The `FILE_FORMAT` a direct `COPY` reads JSON and NDJSON with: one record per object, whether the file holds objects one after another or one top-level array of them; a key given twice keeps its last value, as SQLLoad's reader does.
pub(crate) fn json_file_format(compression: Compression) -> String {
    format!(
        "TYPE = JSON STRIP_OUTER_ARRAY = TRUE ALLOW_DUPLICATE = TRUE COMPRESSION = {}",
        compression_name(compression)
    )
}

/// The value of JSON key `name` (`get` reads it) as `column_type` (`sql_type`), as SQLLoad's own reader converts it: a string's own text and other values' JSON text for text (Snowflake's JSON text: keys sorted, numbers in its own form), the value itself for json (a JSON `null` is NULL), binary, times and timestamps from its text (see `text_cast`), a cast otherwise. An `inferred` column fails the load on a value sampling would not have inferred it from, naming the file, row, key and value.
pub(crate) fn json_value(
    (name, get): (&str, &str),
    (column_type, sql_type): (&ColumnType, &str),
    inferred: bool,
) -> String {
    let value = match column_type {
        ColumnType::Json => format!("IFF(IS_NULL_VALUE({get}), NULL, {get})"),
        ColumnType::Text | ColumnType::Varchar(_) | ColumnType::Uuid => {
            format!("IFF(IS_NULL_VALUE({get}), NULL, TO_VARCHAR({get}))")
        }
        ColumnType::Binary
        | ColumnType::TimestampTz
        | ColumnType::TimestampNtz
        | ColumnType::Time => text_cast(&format!("TO_VARCHAR({get})"), (column_type, sql_type)),
        _ => format!("CAST({get} AS {sql_type})"),
    };
    match inferred.then(|| fits(get, column_type)).flatten() {
        Some(fits) => format!(
            "IFF({get} IS NULL OR IS_NULL_VALUE({get}) OR ({fits}), {value}, {})",
            misfit((name, get), (column_type, sql_type), true)
        ),
        None => value,
    }
}

/// The condition a value of an inferred `column_type` column meets, as SQLLoad's inference decides it; `None` where any value fits (text).
fn fits(get: &str, column_type: &ColumnType) -> Option<String> {
    let int = format!(
        "(TYPEOF({get}) = 'INTEGER' AND CAST({get} AS NUMBER(38,0)) BETWEEN {MIN_JSON_INT} AND {MAX_JSON_INT})"
    );
    match column_type {
        ColumnType::Int => Some(int),
        ColumnType::Float => Some(format!("{int} OR TYPEOF({get}) IN ('DECIMAL', 'DOUBLE')")),
        ColumnType::Bool => Some(format!("TYPEOF({get}) = 'BOOLEAN'")),
        ColumnType::Json => Some(format!("TYPEOF({get}) IN ('OBJECT', 'ARRAY')")),
        ColumnType::TimestampTz => Some(format!(
            "TYPEOF({get}) = 'VARCHAR' AND REGEXP_SUBSTR(TO_VARCHAR({get}), '^{RFC3339_PATTERN}$') IS NOT NULL"
        )),
        _ => None,
    }
}

/// The type SQLLoad's inference gives a key whose values a stage read reports as `types` (`TYPEOF` names): `rfc3339` that every string is an RFC 3339 timestamp, `wide` that an integer exceeds 64 bits; `None` when every value was NULL.
pub(crate) fn key_type(types: &[String], (rfc3339, wide): (bool, bool)) -> Option<ColumnType> {
    types
        .iter()
        .filter_map(|name| match name.as_str() {
            "NULL_VALUE" => None,
            "INTEGER" if wide => Some(ColumnType::Text),
            "INTEGER" => Some(ColumnType::Int),
            "DECIMAL" | "DOUBLE" => Some(ColumnType::Float),
            "BOOLEAN" => Some(ColumnType::Bool),
            "OBJECT" | "ARRAY" => Some(ColumnType::Json),
            "VARCHAR" if rfc3339 => Some(ColumnType::TimestampTz),
            _ => Some(ColumnType::Text),
        })
        .reduce(combined_type)
}

/// The query listing every key of the JSON records in `files` (keys under the stage `from`, as `@"DB"."SCHEMA"."STAGE"/folder/`), read with the temporary file format `format`: each key, its values' `TYPEOF` names, whether every string is an RFC 3339 timestamp, and whether any integer exceeds 64 bits.
pub(crate) fn keys_query(from: &str, format: &str, pattern: &str) -> String {
    format!(
        "SELECT f.KEY, TO_JSON(ARRAY_AGG(DISTINCT TYPEOF(f.VALUE))), COALESCE(BOOLAND_AGG(CASE WHEN TYPEOF(f.VALUE) = 'VARCHAR' THEN REGEXP_LIKE(TO_VARCHAR(f.VALUE), '{RFC3339_PATTERN}') END), FALSE), COALESCE(BOOLOR_AGG(CASE WHEN TYPEOF(f.VALUE) = 'INTEGER' THEN CAST(f.VALUE AS NUMBER(38,0)) NOT BETWEEN {MIN_JSON_INT} AND {MAX_JSON_INT} END), FALSE) FROM {from} (FILE_FORMAT => {}, PATTERN => {}) s, LATERAL FLATTEN(INPUT => s.$1) f WHERE IS_OBJECT(s.$1) GROUP BY f.KEY",
        SnowflakeSql.render_loader_value_literal(format),
        SnowflakeSql.render_loader_value_literal(pattern),
    )
}

/// The `FILE_FORMAT` a direct `COPY` reads CSV with, as SQLLoad's reader does: `options`' delimiter, quote (none with `quote = false`; a quote inside a quoted field written twice) and escape inside quoted fields (backslashes plain text without one), the header skipped, every field as text (`csv_field` applies the NULL values, since Snowflake would not turn a quoted empty field into NULL; live, 2026-11-05).
pub(crate) fn csv_file_format(options: &CsvOptions, compression: Compression) -> String {
    let literal = |text: &str| SnowflakeSql.render_loader_value_literal(text);
    let encoding = match text_charset(&options.encoding).map(snowflake_encoding) {
        Ok(Some(encoding)) if encoding != UTF8_ENCODING => {
            format!(" ENCODING = {}", literal(encoding))
        }
        Ok(_) | Err(_) => String::new(),
    };
    let character = |setting: Option<char>| match setting {
        Some(character) => literal(&character.to_string()),
        None => "NONE".to_owned(),
    };
    format!(
        "TYPE = CSV FIELD_DELIMITER = {} FIELD_OPTIONALLY_ENCLOSED_BY = {} ESCAPE = {} ESCAPE_UNENCLOSED_FIELD = NONE SKIP_HEADER = {} NULL_IF = () EMPTY_FIELD_AS_NULL = FALSE COMPRESSION = {}{encoding}",
        literal(&options.delimiter.to_string()),
        character(options.quote.character()),
        character(options.escape),
        options.skip_rows + u64::from(options.header),
        compression_name(compression)
    )
}

/// The `ENCODING` a direct `COPY` reads CSV files in `charset` with, when Snowflake decodes them as SQLLoad's reader does; `None` for a charset it does not map (ASCII, the East Asian ones).
pub(crate) fn snowflake_encoding(charset: Charset) -> Option<&'static str> {
    match charset {
        Charset::Utf8 => Some(UTF8_ENCODING),
        Charset::Latin1 => Some(LATIN1_ENCODING),
        Charset::Ascii => None,
        Charset::Other(encoding) => SNOWFLAKE_ENCODINGS
            .iter()
            .find(|(name, _)| *name == encoding.name())
            .map(|(_, snowflake)| *snowflake),
    }
}

/// The value of CSV field `field` (`$n`), named `name`, as `column_type` (`sql_type`), as SQLLoad's own reader converts its text; an `inferred` column fails the load on a value sampling would not have inferred it from.
pub(crate) fn csv_value(
    (name, field): (&str, &str),
    (column_type, sql_type): (&ColumnType, &str),
    inferred: bool,
) -> String {
    let value = match column_type {
        ColumnType::Text | ColumnType::Varchar(_) | ColumnType::Uuid => field.to_owned(),
        ColumnType::Json => format!("PARSE_JSON({field})"),
        _ => text_cast(field, (column_type, sql_type)),
    };
    let int = format!(
        "(REGEXP_SUBSTR({field}, '^-?(0|[1-9][0-9]*)$') IS NOT NULL AND TRY_TO_NUMBER({field}) BETWEEN {MIN_JSON_INT} AND {MAX_JSON_INT})"
    );
    let fits = match column_type {
        ColumnType::Int => int,
        ColumnType::Float => format!(
            "{int} OR (REGEXP_SUBSTR({field}, '^-?(0|[1-9][0-9]*)([.][0-9]+([eE][+-]?[0-9]+)?|[eE][+-]?[0-9]+)$') IS NOT NULL AND TRY_TO_DOUBLE({field}) BETWEEN -1.7976931348623157e308 AND 1.7976931348623157e308)"
        ),
        ColumnType::Bool => {
            format!("REGEXP_SUBSTR({field}, '^(true|false)$', 1, 1, 'i') IS NOT NULL")
        }
        ColumnType::TimestampTz => {
            format!("REGEXP_SUBSTR({field}, '^{RFC3339_PATTERN}$') IS NOT NULL")
        }
        _ => return value,
    };
    match inferred {
        true => format!(
            "IFF({field} IS NULL OR ({fits}), {value}, {})",
            misfit((name, field), (column_type, sql_type), false)
        ),
        false => value,
    }
}

/// The value of CSV field `field`, named `name`, in a column pinned as `column_type` (`sql_type`) in `columns`, which decides its type whatever sampling guessed. The value converts as SQLLoad's reader converts the field's text, and the load fails on text that would convert differently, or not at all, naming the column and value: Snowflake's own casts would round `1.5` into an integer and accept dates in other forms; a timestamp without an offset is in UTC, as the reader reads it, never in the session's time zone.
pub(crate) fn pinned_csv_value(
    (name, field): (&str, &str),
    (column_type, sql_type): (&ColumnType, &str),
) -> String {
    let trimmed = format!("TRIM({field}, {READER_SPACE})");
    let Some(fits) = pinned_fits(&trimmed, column_type) else {
        return csv_value((name, field), (column_type, sql_type), false);
    };
    let value = match column_type {
        ColumnType::Bool => format!(
            "CASE WHEN REGEXP_SUBSTR({trimmed}, '^({TRUE_TEXTS})$', 1, 1, 'i') IS NOT NULL THEN TRUE WHEN REGEXP_SUBSTR({trimmed}, '^({FALSE_TEXTS})$', 1, 1, 'i') IS NOT NULL THEN FALSE END"
        ),
        ColumnType::TimestampTz => {
            csv_value((name, &in_utc(&trimmed)), (column_type, sql_type), false)
        }
        _ => csv_value((name, &trimmed), (column_type, sql_type), false),
    };
    format!(
        "IFF({field} IS NULL OR ({fits}), {value}, {})",
        pinned_misfit((name, field), (column_type, sql_type))
    )
}

/// `trimmed`, a timestamp's text, with `Z` added when it has no offset: SQLLoad's reader reads such a timestamp in UTC, never in the session's time zone.
fn in_utc(trimmed: &str) -> String {
    format!(
        "IFF(REGEXP_SUBSTR({trimmed}, '{PINNED_OFFSET_PATTERN}$') IS NULL, {trimmed} || 'Z', {trimmed})"
    )
}

/// The condition under which `trimmed`, a CSV field's text without surrounding spaces, converts to pinned `column_type` as SQLLoad's reader converts it; `None` for a type whose text loads as written. Dates, times and timestamps must also be real ones (`TRY_TO_DATE` and the like), so a value such as `2026-02-30` fails with SQLLoad's message, naming the column, rather than with Snowflake's own.
fn pinned_fits(trimmed: &str, column_type: &ColumnType) -> Option<String> {
    let matches = |pattern: &str| format!("REGEXP_SUBSTR({trimmed}, '^{pattern}$') IS NOT NULL");
    let real = |pattern: &str, parse: &str| {
        format!("{} AND {parse}({trimmed}) IS NOT NULL", matches(pattern))
    };
    let integer = |(min, max): (i64, i64)| {
        format!(
            "{} AND TRY_TO_NUMBER({trimmed}) BETWEEN {min} AND {max}",
            matches("[+-]?[0-9]+")
        )
    };
    Some(match column_type {
        ColumnType::SmallInt => integer((i16::MIN.into(), i16::MAX.into())),
        ColumnType::Int32 => integer((i32::MIN.into(), i32::MAX.into())),
        ColumnType::Int => integer((i64::MIN, i64::MAX)),
        ColumnType::Float => format!(
            "{} AND TRY_TO_DOUBLE({trimmed}) BETWEEN -1.7976931348623157e308 AND 1.7976931348623157e308",
            matches("[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?")
        ),
        ColumnType::Decimal { precision, scale } => format!(
            "{} AND REGEXP_SUBSTR({trimmed}, '[0-9]') IS NOT NULL",
            matches(&format!(
                "[+-]?[0-9]{{0,{}}}([.][0-9]{{0,{scale}}})?",
                precision.saturating_sub(*scale)
            ))
        ),
        ColumnType::Bool => format!(
            "REGEXP_SUBSTR({trimmed}, '^({TRUE_TEXTS}|{FALSE_TEXTS})$', 1, 1, 'i') IS NOT NULL"
        ),
        ColumnType::Date => real("[0-9]{4}-[0-9]{2}-[0-9]{2}", "TRY_TO_DATE"),
        ColumnType::Time => real("[0-9]{2}:[0-9]{2}(:[0-9]{2}([.][0-9]+)?)?", "TRY_TO_TIME"),
        ColumnType::TimestampNtz => real(
            "[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?",
            "TRY_TO_TIMESTAMP_NTZ",
        ),
        ColumnType::TimestampTz => format!(
            "{} AND TRY_TO_TIMESTAMP_TZ({}) IS NOT NULL",
            matches(&format!(
                "[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}[Tt ][0-9]{{2}}:[0-9]{{2}}:[0-9]{{2}}([.][0-9]+)?{PINNED_OFFSET_PATTERN}?"
            )),
            in_utc(trimmed)
        ),
        _ => return None,
    })
}

/// An expression failing the load for a value of `name` (`get`) that does not convert to its pinned `column_type`, naming the column and value, typed as `sql_type`; the CSV error names its file and line itself.
fn pinned_misfit(
    (name, get): (&str, &str),
    (column_type, sql_type): (&ColumnType, &str),
) -> String {
    let literal = |text: &str| SnowflakeSql.render_loader_value_literal(text);
    format!(
        "CAST(TO_VARCHAR(TO_NUMBER({} || {} || LEFT(TO_VARCHAR({get}), 80) || {})) AS {sql_type})",
        literal(MISFIT_MARKER),
        literal(&format!("{name}: ")),
        literal(&format!(
            " does not convert to {column_type}, the type pinned for {name} in columns"
        )),
    )
}

/// Text `text` as `column_type` (`sql_type`), as SQLLoad's reader parses it: binary as the text's UTF-8 bytes, times and timestamps cut to microseconds (dropping further digits, as arrow's parser does), timestamps with an offset in UTC.
fn text_cast(text: &str, (column_type, sql_type): (&ColumnType, &str)) -> String {
    match column_type {
        ColumnType::Binary => format!("TO_BINARY({text}, 'UTF-8')"),
        ColumnType::TimestampTz => {
            format!("CONVERT_TIMEZONE('UTC', CAST({text} AS TIMESTAMP_TZ(6)))")
        }
        ColumnType::TimestampNtz => format!("CAST({text} AS TIMESTAMP_NTZ(6))"),
        ColumnType::Time => format!("CAST({text} AS TIME(6))"),
        _ => format!("CAST({text} AS {sql_type})"),
    }
}

/// CSV field `position` (from 1) of a direct `COPY`, NULL where its text, unquoted, is one of `null_values`, as SQLLoad's reader decides (the file format itself turns nothing into NULL).
pub(crate) fn csv_field(position: usize, null_values: &[String]) -> String {
    null_values
        .iter()
        .fold(format!("${position}"), |field, null| {
            format!(
                "NULLIF({field}, {})",
                SnowflakeSql.render_loader_value_literal(null)
            )
        })
}

/// `value`, a direct `COPY`'s value of a JSON key typed `sql_type`, failing the load on a record that is not a JSON object, as SQLLoad's reader does.
pub(crate) fn json_record_guard(value: &str, sql_type: &str) -> String {
    format!(
        "IFF(IS_OBJECT($1), {value}, CAST(TO_VARCHAR(TO_NUMBER({} || METADATA$FILENAME || ' row ' || METADATA$FILE_ROW_NUMBER || {})) AS {sql_type}))",
        SnowflakeSql.render_loader_value_literal(MISFIT_MARKER),
        SnowflakeSql.render_loader_value_literal(": the record is not a JSON object"),
    )
}

/// An expression failing the load for a value of `name` (`get`) that does not fit `column_type`, naming the column and value, typed as `sql_type`; with `located`, the file and row too (JSON). A CSV error names its file and line itself, and reports a metadata column's placeholder instead of a message that reads one (live, 2026-11-05).
fn misfit(
    (name, get): (&str, &str),
    (column_type, sql_type): (&ColumnType, &str),
    located: bool,
) -> String {
    let literal = |text: &str| SnowflakeSql.render_loader_value_literal(text);
    let location = match located {
        true => "METADATA$FILENAME || ' row ' || METADATA$FILE_ROW_NUMBER || ",
        false => "",
    };
    format!(
        "CAST(TO_VARCHAR(TO_NUMBER({} || {location}{} || LEFT(TO_VARCHAR({get}), 80) || {})) AS {sql_type})",
        literal(MISFIT_MARKER),
        literal(&match located {
            true => format!(": {name}: "),
            false => format!("{name}: "),
        }),
        literal(&format!(
            " does not fit {column_type}, the type inferred from sampled values; pin a type for {name} in columns to convert it"
        )),
    )
}

/// The `COMPRESSION` of a `COPY` of files compressed as `compression`; ZIP archives never reach a `COPY`, as SQLLoad reads their members itself.
fn compression_name(compression: Compression) -> &'static str {
    match compression {
        Compression::Auto => "AUTO",
        Compression::None => "NONE",
        Compression::Gzip => "GZIP",
        Compression::Zstd => "ZSTD",
        Compression::Zip => "NONE",
    }
}
