//! Each BigQuery result column's Arrow field, planned from its dry-run field, and the Storage Read API's batches converted into those fields without rewriting the SQL.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::IntervalMonthDayNano;
use arrow_array::{
    Array, ArrayRef, IntervalMonthDayNanoArray, ListArray, RecordBatch, StringArray, StructArray,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, Field, Fields, IntervalUnit, Schema, SchemaRef, TimeUnit};
use serde_json::Value;

use crate::column_types::main::exact_cast::exact_cast;
use crate::query::constants::{AS_TEXT_KEY, EXTENSION_NAME_KEY, FRACTION_DIGITS, SOURCE_TYPE_KEY};
use crate::query::errors::QueryError;

/// The schema of a query's result, from its dry-run schema `fields`.
pub(crate) fn planned_schema(fields: &[Value]) -> Result<SchemaRef, QueryError> {
    let fields = fields
        .iter()
        .map(field)
        .collect::<Result<Vec<Field>, QueryError>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

/// The Arrow field of one dry-run schema field (`name`, `type`, `mode`, and `precision`, `scale`, `fields` or `rangeElementType` where the type has them).
pub(crate) fn field(described: &Value) -> Result<Field, QueryError> {
    let name = described["name"].as_str().unwrap_or_default();
    let (data_type, metadata) = value_type(described)?;
    let element = Field::new(name, data_type, true).with_metadata(metadata);
    Ok(match described["mode"].as_str() {
        Some("REPEATED") => Field::new(
            name,
            DataType::List(Arc::new(element.with_name("item"))),
            true,
        ),
        _ => element,
    })
}

/// The Arrow type and metadata of one value of `described`'s type, ignoring its mode.
fn value_type(described: &Value) -> Result<(DataType, HashMap<String, String>), QueryError> {
    let kind = described["type"].as_str().unwrap_or_default();
    let none = HashMap::new;
    Ok(match kind {
        "BOOL" | "BOOLEAN" => (DataType::Boolean, none()),
        "INT64" | "INTEGER" => (DataType::Int64, none()),
        "FLOAT64" | "FLOAT" => (DataType::Float64, none()),
        "STRING" => (DataType::Utf8, none()),
        "BYTES" => (DataType::Binary, none()),
        "DATE" => (DataType::Date32, none()),
        "TIME" => (DataType::Time64(TimeUnit::Microsecond), none()),
        "DATETIME" => (DataType::Timestamp(TimeUnit::Microsecond, None), none()),
        "TIMESTAMP" => (
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            none(),
        ),
        "NUMERIC" | "DECIMAL" => {
            let (precision, scale) = sizes(described, (38, 9))?;
            (DataType::Decimal128(precision, scale), none())
        }
        "BIGNUMERIC" | "BIGDECIMAL" => {
            let (precision, scale) = sizes(described, (76, 38))?;
            (DataType::Decimal256(precision, scale), source("BIGNUMERIC"))
        }
        "JSON" => (
            DataType::Utf8,
            HashMap::from([
                (EXTENSION_NAME_KEY.to_owned(), "arrow.json".to_owned()),
                (SOURCE_TYPE_KEY.to_owned(), "JSON".to_owned()),
            ]),
        ),
        "GEOGRAPHY" => (DataType::Utf8, as_text("GEOGRAPHY")),
        "INTERVAL" => (
            DataType::Interval(IntervalUnit::MonthDayNano),
            source("INTERVAL"),
        ),
        "RANGE" => {
            let element = &described["rangeElementType"];
            let (bound, _) = value_type(element)?;
            let bounds = Fields::from(vec![
                Field::new("start", bound.clone(), true),
                Field::new("end", bound, true),
            ]);
            let element_type = element["type"].as_str().unwrap_or_default();
            (
                DataType::Struct(bounds),
                source(&format!("RANGE<{element_type}>")),
            )
        }
        "RECORD" | "STRUCT" => {
            let children = described["fields"]
                .as_array()
                .into_iter()
                .flatten()
                .map(field)
                .collect::<Result<Vec<Field>, QueryError>>()?;
            (DataType::Struct(Fields::from(children)), none())
        }
        other => (DataType::Utf8, as_text(other)),
    })
}

/// A decimal's precision and scale: the field's own, else `default`; a precision without a scale has scale 0.
fn sizes(described: &Value, default: (u8, i8)) -> Result<(u8, i8), QueryError> {
    let number = |key: &str| -> Result<Option<u8>, QueryError> {
        match described[key].as_str() {
            None => Ok(None),
            Some(text) => text.parse::<u8>().map(Some).map_err(|error| {
                QueryError::Decode(format!("BigQuery's dry run gave {key} {text:?}: {error}"))
            }),
        }
    };
    match (number("precision")?, number("scale")?) {
        (Some(precision), Some(scale)) => i8::try_from(scale)
            .map(|scale| (precision, scale))
            .map_err(|error| {
                QueryError::Decode(format!("BigQuery's dry run gave scale {scale}: {error}"))
            }),
        (Some(precision), None) => Ok((precision, 0)),
        (None, _) => Ok(default),
    }
}

fn source(name: &str) -> HashMap<String, String> {
    HashMap::from([(SOURCE_TYPE_KEY.to_owned(), name.to_owned())])
}

fn as_text(name: &str) -> HashMap<String, String> {
    HashMap::from([
        (SOURCE_TYPE_KEY.to_owned(), name.to_owned()),
        (AS_TEXT_KEY.to_owned(), "true".to_owned()),
    ])
}

/// `batch`, as the Storage Read API sent it, in `schema`'s planned fields, its columns matched by place.
pub(crate) fn convert(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch, QueryError> {
    if batch.num_columns() != schema.fields().len() {
        return Err(QueryError::Decode(format!(
            "BigQuery sent {} columns where the dry run planned {}",
            batch.num_columns(),
            schema.fields().len()
        )));
    }
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (array, planned) in batch.columns().iter().zip(schema.fields()) {
        let converted = converted(array, planned).map_err(|reason| {
            QueryError::Decode(format!("column {:?}: {reason}", planned.name()))
        })?;
        columns.push(converted);
    }
    RecordBatch::try_new(schema.clone(), columns)
        .map_err(|error| QueryError::Decode(error.to_string()))
}

/// `array` as `planned`'s type: nested types child by child, an interval parsed from its canonical text, and every other value cast exactly.
fn converted(array: &ArrayRef, planned: &Field) -> Result<ArrayRef, String> {
    let sent = array.data_type();
    match planned.data_type() {
        DataType::Utf8 if planned.metadata().contains_key(AS_TEXT_KEY) => match sent {
            DataType::Utf8 | DataType::LargeUtf8 => exact_cast(array, &DataType::Utf8),
            _ => display_text(array),
        },
        DataType::Interval(IntervalUnit::MonthDayNano) => match sent {
            DataType::Utf8 => intervals(array),
            DataType::Interval(IntervalUnit::MonthDayNano) => Ok(array.clone()),
            other => Err(format!("an INTERVAL the Storage Read API sent as {other}")),
        },
        DataType::Struct(children) => {
            let Some(parts) = array.as_struct_opt() else {
                return Err(format!("a struct the Storage Read API sent as {sent}"));
            };
            if parts.num_columns() != children.len() {
                return Err(format!(
                    "a struct of {} fields where the dry run planned {}",
                    parts.num_columns(),
                    children.len()
                ));
            }
            let mut arrays: Vec<ArrayRef> = Vec::with_capacity(children.len());
            for (child, planned_child) in parts.columns().iter().zip(children.iter()) {
                arrays.push(converted(child, planned_child)?);
            }
            StructArray::try_new(children.clone(), arrays, parts.nulls().cloned())
                .map(|built| Arc::new(built) as ArrayRef)
                .map_err(|error| error.to_string())
        }
        DataType::List(item) => {
            let Some(list) = array.as_list_opt::<i32>() else {
                return Err(format!("an ARRAY the Storage Read API sent as {sent}"));
            };
            let values = converted(list.values(), item)?;
            ListArray::try_new(
                item.clone(),
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )
            .map(|built| Arc::new(built) as ArrayRef)
            .map_err(|error| error.to_string())
        }
        to => exact_cast(array, to),
    }
}

/// Each value of `array` as Arrow displays it, NULLs kept: the text of a type the module has no exact Arrow type for, whatever Arrow type the Storage Read API sent it as.
fn display_text(array: &ArrayRef) -> Result<ArrayRef, String> {
    let formatter = ArrayFormatter::try_new(array.as_ref(), &FormatOptions::default())
        .map_err(|error| error.to_string())?;
    let texts: StringArray = (0..array.len())
        .map(|row| {
            array
                .is_valid(row)
                .then(|| formatter.value(row).to_string())
        })
        .collect();
    Ok(Arc::new(texts))
}

/// Canonical interval texts (`Y-M D H:M:S[.F]`, each part with its own sign) as month-day-nano intervals.
fn intervals(array: &ArrayRef) -> Result<ArrayRef, String> {
    let texts = array.as_string::<i32>();
    let mut values: Vec<Option<IntervalMonthDayNano>> = Vec::with_capacity(texts.len());
    for text in texts {
        values.push(text.map(interval).transpose()?);
    }
    Ok(Arc::new(IntervalMonthDayNanoArray::from(values)))
}

/// One canonical interval text as a month-day-nano interval.
pub(crate) fn interval(text: &str) -> Result<IntervalMonthDayNano, String> {
    let bad = || format!("{text:?} is not an INTERVAL in BigQuery's canonical form");
    let parts: Vec<&str> = text.split_whitespace().collect();
    let [year_month, days, time] = parts.as_slice() else {
        return Err(bad());
    };
    let (month_sign, year_month) = unsigned(year_month);
    let (years, months) = year_month.split_once('-').ok_or_else(bad)?;
    let months = month_sign
        * (years.parse::<i64>().map_err(|_| bad())? * 12
            + months.parse::<i64>().map_err(|_| bad())?);
    let days: i32 = days.parse().map_err(|_| bad())?;
    let (time_sign, time) = unsigned(time);
    let mut fields = time.splitn(3, ':');
    let hours: i64 = fields.next().ok_or_else(bad)?.parse().map_err(|_| bad())?;
    let minutes: i64 = fields.next().ok_or_else(bad)?.parse().map_err(|_| bad())?;
    let seconds = fields.next().ok_or_else(bad)?;
    let (whole, fraction) = seconds.split_once('.').unwrap_or((seconds, ""));
    if fraction.len() > FRACTION_DIGITS || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(bad());
    }
    let whole: i64 = whole.parse().map_err(|_| bad())?;
    let fraction: i64 = format!("{fraction:0<9}").parse().map_err(|_| bad())?;
    let nanoseconds = ((hours * 60 + minutes) * 60 + whole)
        .checked_mul(1_000_000_000)
        .and_then(|nanos| nanos.checked_add(fraction))
        .ok_or_else(bad)?;
    Ok(IntervalMonthDayNano::new(
        i32::try_from(months).map_err(|_| bad())?,
        days,
        time_sign * nanoseconds,
    ))
}

/// A part's sign, and the part without it.
fn unsigned(part: &str) -> (i64, &str) {
    match part.strip_prefix('-') {
        Some(rest) => (-1, rest),
        None => (1, part.strip_prefix('+').unwrap_or(part)),
    }
}
