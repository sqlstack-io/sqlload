//! Result batches in the read columns' types.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Decimal128Type, DurationMicrosecondType, Int32Type, IntervalYearMonthType,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Schema, SchemaRef};

use crate::column_types::constants::MAX_DECIMAL_PRECISION;
use crate::column_types::main::arrow_field::arrow_field;
use crate::column_types::main::exact_cast::exact_cast;
use crate::databricks_source::_helpers::caller::year_month;
use crate::databricks_source::constants::{INTERVAL, INTERVAL_SECONDS_SCALE};
use crate::postgres_source::models::{ReadColumn, SourceTable};
use crate::row_batches::main::loaded_batch::loaded_batch;
use crate::row_batches::main::normalise_batch::normalise_batch;
use crate::row_batches::models::NonFinite;

/// The Arrow schema the read columns are handed on in.
pub(crate) fn output_schema(columns: &[ReadColumn]) -> Result<SchemaRef, String> {
    let fields = columns
        .iter()
        .map(|column| {
            arrow_field(&column.name, &column.output)
                .ok_or_else(|| format!("{} has no Arrow representation", column.name))
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

/// Whether Databricks sent `array` as nested Arrow (an array, map or struct) rather than its JSON text.
fn nested(array: &ArrayRef) -> bool {
    matches!(
        array.data_type(),
        DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_) | DataType::Map(..)
    )
}

/// A result batch in `schema`: a nested column as its JSON text, every other column cast to its type; a value that does not convert (such as a decimal too wide for a pinned one) is an error, never NULL.
pub(crate) fn convert_batch(
    batch: &RecordBatch,
    (schema, nonfinite): (&SchemaRef, NonFinite),
) -> Result<RecordBatch, String> {
    let nested_columns: Vec<(&str, ArrayRef)> = schema
        .fields()
        .iter()
        .filter_map(|field| {
            Some((
                field.name().as_str(),
                batch.column_by_name(field.name())?.clone(),
            ))
        })
        .filter(|(_, array)| nested(array))
        .collect();
    let texts = match nested_columns.is_empty() {
        true => None,
        false => Some(
            RecordBatch::try_from_iter(nested_columns)
                .map_err(|error| error.to_string())
                .and_then(|nested| normalise_batch(&nested, (&[], nonfinite, 0)))?,
        ),
    };
    let columns: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|field| {
            let read = texts
                .as_ref()
                .and_then(|texts| texts.column_by_name(field.name()))
                .or_else(|| batch.column_by_name(field.name()))
                .ok_or_else(|| format!("the result has no column {}", field.name()))?;
            exact_cast(read, field.data_type())
                .map_err(|error| format!("{}: {error}", field.name()))
        })
        .collect::<Result<_, String>>()?;
    RecordBatch::try_new(schema.clone(), columns).map_err(|error| error.to_string())
}

/// A batch a caller's session read for `table`, under the names its columns load as and in `schema`, converted as a `databricks` source converts the Statement Execution API's once [`session_intervals`] has given its intervals the API's Arrow types.
pub(crate) fn convert_session_batch(
    batch: &RecordBatch,
    table: &SourceTable,
    (schema, nonfinite): (&SchemaRef, NonFinite),
) -> Result<RecordBatch, String> {
    let batch = loaded_batch(batch, table)?;
    convert_batch(&session_intervals(&batch, table)?, (schema, nonfinite))
}

/// `batch`, read through a caller's session under the names `table`'s columns load as, with each interval column the session selected as a number (see [`session_select_query`](crate::databricks_source::_helpers::caller::session_select_query)) as the Statement Execution API's Arrow results send it: a day-time one's total seconds, a decimal, as `duration[us]`, and a year-month one's total months as `interval_months`. A day-time interval past `duration[us]`'s range is an error; every other column is as it is.
pub(crate) fn session_intervals(
    batch: &RecordBatch,
    table: &SourceTable,
) -> Result<RecordBatch, String> {
    let schema = batch.schema();
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (field, array) in schema.fields().iter().zip(batch.columns()) {
        let held = table
            .columns
            .iter()
            .find(|column| column.name == *field.name())
            .map_or("", |column| column.postgres_type.as_str());
        let rebuilt = match (held.starts_with(INTERVAL), year_month(held)) {
            (false, _) => None,
            (true, true) => months(array)?,
            (true, false) => micros(array)?,
        };
        let array = rebuilt.unwrap_or_else(|| array.clone());
        fields.push(
            field
                .as_ref()
                .clone()
                .with_data_type(array.data_type().clone()),
        );
        columns.push(array);
    }
    RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        columns,
    )
    .map_err(|error| error.to_string())
}

/// A day-time interval's total seconds, `array`, as `duration[us]`; `None` when `array` isn't a decimal.
fn micros(array: &ArrayRef) -> Result<Option<ArrayRef>, String> {
    if !matches!(array.data_type(), DataType::Decimal128(..)) {
        return Ok(None);
    }
    let seconds = exact_cast(
        array,
        &DataType::Decimal128(MAX_DECIMAL_PRECISION, INTERVAL_SECONDS_SCALE),
    )?;
    let micros = seconds
        .as_primitive::<Decimal128Type>()
        .try_unary::<_, DurationMicrosecondType, _>(|micros| {
            i64::try_from(micros).map_err(|_| {
                format!("an interval of {micros} microseconds is past a duration's range")
            })
        })?;
    Ok(Some(Arc::new(micros)))
}

/// A year-month interval's total months, `array`, as `interval_months`; `None` when `array` isn't an integer.
fn months(array: &ArrayRef) -> Result<Option<ArrayRef>, String> {
    if !array.data_type().is_integer() {
        return Ok(None);
    }
    let months = exact_cast(array, &DataType::Int32)?;
    Ok(Some(Arc::new(
        months
            .as_primitive::<Int32Type>()
            .reinterpret_cast::<IntervalYearMonthType>(),
    )))
}
