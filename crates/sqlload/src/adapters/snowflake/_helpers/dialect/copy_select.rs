//! The `SELECT` of a direct `COPY`: each column's value from the stage's files.

use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::snowflake::_helpers::dialect::text_values::{
    csv_field, csv_file_format, csv_value, json_file_format, json_record_guard, json_value,
    pinned_csv_value,
};
use crate::adapters::snowflake::_helpers::dialect::values::{partition_text, stage_location};
use crate::adapters::snowflake::constants::{
    COPY_OPTIONS, MISFIT_MARKER, PARQUET_FILE_FORMAT, UNEXPECTED_FILE_MARKER,
};
use crate::adapters::snowflake::models::SnowflakeSql;
use crate::adapters::snowflake::models::{CopyColumn, CopyValue, DirectCopy};
use crate::column_types::models::ColumnType;
use crate::files_source::models::{DataFile, SourceFormat, StoredRead};
use crate::load_naming::main::numbered_header::numbered_header;

/// One `COPY` of `files`, which lie in `request.folder` below the stage; CSV files share one `header`, which places their columns.
pub(crate) fn copy_sql(
    request: &DirectCopy<'_>,
    header: Option<&[String]>,
    files: &[DataFile],
) -> Result<String, String> {
    let literal = |text: &str| SnowflakeSql.render_loader_value_literal(text);
    let matches: Vec<String> = files
        .iter()
        .map(|data| {
            format!(
                "METADATA$FILENAME = {}",
                literal(&format!(
                    "{}{}",
                    request.filename_prefix, data.file.relative_key
                ))
            )
        })
        .collect();
    let mut names: Vec<String> = Vec::new();
    let mut values: Vec<String> = Vec::new();
    for (column, value) in request
        .columns
        .iter()
        .zip(selected_values(request, (header, files, &matches))?)
    {
        names.push(SnowflakeSql.render_identifier(&column.name));
        values.push(value);
    }
    let keys: Vec<String> = files
        .iter()
        .map(|data| literal(&data.file.relative_key))
        .collect();
    Ok(format!(
        "COPY INTO {} ({}) FROM (SELECT {} FROM {}) FILES = ({}) FILE_FORMAT = ({}) {COPY_OPTIONS}",
        SnowflakeSql.render_qualified_name(request.target),
        names.join(", "),
        values.join(", "),
        stage_location(request.stage, request.folder),
        keys.join(", "),
        file_format(request)
    ))
}

/// The `SELECT` reading row `row` of `file` (as `METADATA$FILENAME` names it) again, with the temporary file format `format` holding [`file_format`]: the values its files' columns convert to in a `COPY`, without the metadata columns, so a value that fails fails with its own message (a `COPY` reading a metadata column shows the metadata column's placeholder instead).
pub(crate) fn misfit_select(
    request: &DirectCopy<'_>,
    (header, data): (Option<&[String]>, &DataFile),
    (file, row, format): (&str, u64, &str),
) -> Result<String, String> {
    let literal = |text: &str| SnowflakeSql.render_loader_value_literal(text);
    let matched = [format!("METADATA$FILENAME = {}", literal(file))];
    let values: Vec<String> = request
        .columns
        .iter()
        .zip(selected_values(
            request,
            (header, std::slice::from_ref(data), &matched),
        )?)
        .filter(|(column, _)| matches!(column.value, CopyValue::File { .. }))
        .map(|(_, value)| value)
        .collect();
    Ok(format!(
        "SELECT {} FROM {} (FILE_FORMAT => {}) WHERE METADATA$FILENAME = {} AND METADATA$FILE_ROW_NUMBER = {row}",
        match values.is_empty() {
            true => "NULL".to_owned(),
            false => values.join(", "),
        },
        stage_location(
            request.stage,
            &format!("{}{}", request.folder, data.file.relative_key)
        ),
        format,
        literal(file)
    ))
}

/// What a direct `COPY` of `request` reads its files with, inside `FILE_FORMAT = (...)` or a `CREATE FILE FORMAT`.
pub(crate) fn file_format(request: &DirectCopy<'_>) -> String {
    match request.encoding.format {
        SourceFormat::Parquet => PARQUET_FILE_FORMAT.to_owned(),
        SourceFormat::Csv => csv_file_format(&request.encoding.csv, request.encoding.compression),
        _ => json_file_format(request.encoding.compression),
    }
}

/// Each of `request.columns`' values in a `SELECT` from the stage of `files` (`matches` their `METADATA$FILENAME` conditions), CSV columns placed by `header`; the first JSON file column also fails a record that is not an object.
fn selected_values(
    request: &DirectCopy<'_>,
    (header, files, matches): (Option<&[String]>, &[DataFile], &[String]),
) -> Result<Vec<String>, String> {
    let mut values: Vec<String> = Vec::with_capacity(request.columns.len());
    let mut guarded = false;
    for column in request.columns {
        let value = column_value(request, (header, files, matches), column)?;
        values.push(match (&column.value, &request.encoding.format) {
            (CopyValue::File { .. }, SourceFormat::Json | SourceFormat::Ndjson) if !guarded => {
                guarded = true;
                json_record_guard(&value, &sql_type(column))
            }
            _ => value,
        });
    }
    Ok(values)
}

fn sql_type(column: &CopyColumn) -> String {
    SnowflakeSql
        .render_loader_logical_type(&column.column_type)
        .sql
}

/// The value of `column` in a `COPY` of `files` (`matches` their `METADATA$FILENAME` conditions), CSV columns placed by `header`.
fn column_value(
    request: &DirectCopy<'_>,
    (header, files, matches): (Option<&[String]>, &[DataFile], &[String]),
    column: &CopyColumn,
) -> Result<String, String> {
    let literal = |text: &str| SnowflakeSql.render_loader_value_literal(text);
    let sql_type = sql_type(column);
    let per_file = |value: &dyn Fn(&DataFile) -> Result<String, String>,
                    otherwise: String|
     -> Result<String, String> {
        let arms: Vec<String> = files
            .iter()
            .zip(matches)
            .map(|(data, matched)| Ok(format!("WHEN {matched} THEN {}", value(data)?)))
            .collect::<Result<_, String>>()?;
        Ok(format!("CASE {} ELSE {otherwise} END", arms.join(" ")))
    };
    let inferred = request.inferred.contains(&column.source);
    Ok(match &column.value {
        CopyValue::File { .. } if request.encoding.record.is_some() => {
            record_value(request, header)?
        }
        CopyValue::File { .. } if request.encoding.format == SourceFormat::Csv => {
            match header_position(header.unwrap_or_default(), &column.source) {
                Some(position) => {
                    let field = csv_field(position + 1, &request.encoding.csv.null_values);
                    let typed = (&column.column_type, sql_type.as_str());
                    match inferred {
                        true => csv_value((&column.name, &field), typed, true),
                        false => pinned_csv_value((&column.name, &field), typed),
                    }
                }
                None => "NULL".to_owned(),
            }
        }
        CopyValue::File { .. } if request.encoding.format != SourceFormat::Parquet => json_value(
            (
                &column.name,
                &format!("GET($1, {})", literal(&column.source)),
            ),
            (&column.column_type, &sql_type),
            inferred,
        ),
        CopyValue::File {
            stored: StoredRead::Doubles,
            ..
        } if column.column_type == ColumnType::Json => {
            format!("GET($1, {})", literal(&column.source))
        }
        CopyValue::File { .. } if column.column_type == ColumnType::Json => format!(
            "PARSE_JSON(CAST(GET($1, {}) AS VARCHAR))",
            literal(&column.source)
        ),
        CopyValue::File {
            stored,
            short,
            file_type,
            conversion,
        } => file_value(
            &format!("GET($1, {})", literal(&column.source)),
            (&column.column_type, &sql_type),
            (*stored, *short, conversion.and(file_type.as_ref())),
        ),
        CopyValue::SourceRow => "METADATA$FILE_ROW_NUMBER".to_owned(),
        CopyValue::Literal(expression) => expression.clone(),
        CopyValue::SourceFile => per_file(
            &|data| {
                Ok(literal(&format!(
                    "{}{}",
                    request.source, data.file.relative_key
                )))
            },
            format!(
                "TO_VARCHAR(TO_NUMBER({} || METADATA$FILENAME))",
                literal(UNEXPECTED_FILE_MARKER)
            ),
        )?,
        CopyValue::SourceVersion => {
            per_file(&|data| Ok(literal(&data.file.version())), "NULL".to_owned())?
        }
        CopyValue::Partition => per_file(
            &|data| partition_value(data, column, &sql_type),
            "NULL".to_owned(),
        )?,
    })
}

/// The place of the column SQLLoad's reader reads as `read_as` in a CSV file whose header is `header`: a repeated name counts as the reader numbers it (`Qty`, `Qty_1`).
fn header_position(header: &[String], read_as: &str) -> Option<usize> {
    numbered_header(header)
        .into_iter()
        .position(|(name, _)| name == read_as)
}

/// The whole record of a `shape = "record"` read: a JSON record itself, a Parquet row as an object of its `header`'s columns, a NULL kept as `null` (Snowflake's own row object leaves NULLs out), or a CSV line as an array of its `header`'s fields as strings, a NULL field (see `csv_field`) as JSON `null`. A line with another number of fields than the header fails the load, as SQLLoad's reader does (Snowflake's CSV error names the file and line, and shows a metadata column's placeholder in place of a message reading one, so the message reads none): a present field is never NULL in the `COPY` (no `NULL_IF`, empty fields kept), and one past the line's end is.
fn record_value(request: &DirectCopy<'_>, header: Option<&[String]>) -> Result<String, String> {
    Ok(match request.encoding.format {
        SourceFormat::Csv => {
            let count = header.unwrap_or_default().len();
            let fields: Vec<String> = (1..=count)
                .map(|position| {
                    format!(
                        "COALESCE(TO_VARIANT({}), PARSE_JSON('null'))",
                        csv_field(position, &request.encoding.csv.null_values)
                    )
                })
                .collect();
            let array = format!("ARRAY_CONSTRUCT({})", fields.join(", "));
            match count {
                0 => array,
                _ => format!(
                    "IFF(${count} IS NULL OR ${} IS NOT NULL, CAST(TO_VARCHAR(TO_NUMBER({})) AS VARIANT), {array})",
                    count + 1,
                    SnowflakeSql.render_loader_value_literal(&format!(
                        "{MISFIT_MARKER}a line does not have {count} fields, as the file's first line does"
                    )),
                ),
            }
        }
        SourceFormat::Parquet => {
            let header = header.ok_or("the Parquet files' columns were not read")?;
            let members: Vec<String> = header
                .iter()
                .map(|name| SnowflakeSql.render_loader_value_literal(name))
                .map(|name| format!("{name}, GET($1, {name})"))
                .collect();
            format!("OBJECT_CONSTRUCT_KEEP_NULL({})", members.join(", "))
        }
        _ => "$1".to_owned(),
    })
}

/// The file's value of partition column `column`, cast to its type; `NULL` when its path has none.
fn partition_value(data: &DataFile, column: &CopyColumn, sql_type: &str) -> Result<String, String> {
    let Some((_, raw)) = data
        .partitions
        .iter()
        .find(|(name, _)| *name == column.source)
    else {
        return Ok("NULL".to_owned());
    };
    let text = partition_text(raw, &column.column_type).map_err(|reason| {
        format!(
            "partition column {} of {}: {reason}",
            column.name, data.file.relative_key
        )
    })?;
    Ok(format!(
        "CAST({} AS {sql_type})",
        SnowflakeSql.render_loader_value_literal(&text)
    ))
}

/// The value of file column `get`, as `column_type` (`sql_type`): a bare integer converted from its unit; a timestamp `converted` in place from the files' type read as the time written, whatever the session's `TIMEZONE` (a UTC-marked one the stage reads as a `TIMESTAMP_LTZ`, which a plain cast would move into that zone, as its time in UTC); and a time or timestamp cut to microseconds toward zero where the live column is `short`, as SQLLoad's own reader does (a cast to fewer digits rounds down instead, which differs before 1970).
fn file_value(
    get: &str,
    (column_type, sql_type): (&ColumnType, &str),
    (stored, short, converted): (StoredRead, bool, Option<&ColumnType>),
) -> String {
    let read = match (stored, converted, column_type) {
        (StoredRead::Plain | StoredRead::Nanos, Some(ColumnType::TimestampTz), _) => {
            format!("CONVERT_TIMEZONE('UTC', {get}::TIMESTAMP_LTZ(9))")
        }
        (StoredRead::Plain | StoredRead::Nanos, Some(ColumnType::TimestampNtz), _) => {
            format!("{get}::TIMESTAMP_NTZ(9)")
        }
        (StoredRead::Epoch(scale), _, ColumnType::Date) => {
            format!("TO_DATE(TO_TIMESTAMP_NTZ({get}::NUMBER, {scale}))")
        }
        (StoredRead::Epoch(scale), _, ColumnType::TimestampTz) => {
            format!("TO_TIMESTAMP_TZ({get}::NUMBER, {scale})")
        }
        (StoredRead::Epoch(scale), _, _) => format!("TO_TIMESTAMP_NTZ({get}::NUMBER, {scale})"),
        _ => get.to_owned(),
    };
    let value = format!("CAST({read} AS {sql_type})");
    match (short, column_type) {
        (true, ColumnType::TimestampTz) => {
            format!("TO_TIMESTAMP_TZ(TRUNC(DATE_PART(EPOCH_NANOSECOND, {value}) / 1000), 6)")
        }
        (true, ColumnType::TimestampNtz) => {
            format!("TO_TIMESTAMP_NTZ(TRUNC(DATE_PART(EPOCH_NANOSECOND, {value}) / 1000), 6)")
        }
        (true, ColumnType::Time) => {
            format!("TIMEADD(NANOSECOND, -MOD(DATE_PART(NANOSECOND, {value}), 1000), {value})")
        }
        _ => value,
    }
}
