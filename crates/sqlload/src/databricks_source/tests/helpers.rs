use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    ArrayRef, Decimal128Array, DurationMicrosecondArray, Int32Array, IntervalYearMonthArray,
    RecordBatch,
};

use crate::column_types::models::ColumnType;
use crate::databricks_source::_helpers::convert::{
    convert_batch, convert_session_batch, output_schema,
};
use crate::databricks_source::_helpers::type_map::source_column;
use crate::databricks_source::main::read_columns::read_columns;
use crate::postgres_source::models::SourceTable;
use crate::row_batches::main::loaded_batch::loaded_batch;

/// Builds an interval column from its values in the interval's lower unit, microseconds or months.
pub(crate) type IntervalArray = fn(&[Option<i64>]) -> Result<ArrayRef, String>;

/// Day-time interval values, in microseconds, as a caller's session selects them: total seconds as `decimal128(38, 6)`.
pub(crate) fn decimal_seconds(values: &[Option<i64>]) -> Result<ArrayRef, String> {
    let micros: Vec<Option<i128>> = values.iter().map(|value| value.map(i128::from)).collect();
    Ok(Arc::new(
        Decimal128Array::from(micros)
            .with_precision_and_scale(38, 6)
            .map_err(|error| error.to_string())?,
    ))
}

/// Day-time interval values, in microseconds, as the Statement Execution API sends them: `duration[us]`.
pub(crate) fn duration_micros(values: &[Option<i64>]) -> Result<ArrayRef, String> {
    Ok(Arc::new(DurationMicrosecondArray::from(values.to_vec())))
}

/// Year-month interval values, in months, as a caller's session selects them: `int32`.
pub(crate) fn int_months(values: &[Option<i64>]) -> Result<ArrayRef, String> {
    Ok(Arc::new(Int32Array::from(months(values)?)))
}

/// Year-month interval values, in months, as the Statement Execution API sends them: `interval_months`.
pub(crate) fn interval_months(values: &[Option<i64>]) -> Result<ArrayRef, String> {
    Ok(Arc::new(IntervalYearMonthArray::from(months(values)?)))
}

/// A text column's values; `None` for NULL.
pub(crate) type Texts = Vec<Option<String>>;

/// `values` as 32-bit months.
fn months(values: &[Option<i64>]) -> Result<Vec<Option<i32>>, String> {
    values
        .iter()
        .map(|value| {
            value
                .map(i32::try_from)
                .transpose()
                .map_err(|error| error.to_string())
        })
        .collect()
}

/// The texts a Databricks column `iv` of `sql_type` (an interval), pinned `text`, loads `values` as (each in the interval's lower unit): read as a caller's session reads it, `session` building the column its query selects, and as a `databricks` source reads it, `native` building the column the Statement Execution API sends.
pub(crate) fn databricks_interval_texts(
    sql_type: &str,
    values: &[Option<i64>],
    (session, native): (IntervalArray, IntervalArray),
) -> Result<(Texts, Texts), String> {
    let table = SourceTable {
        split_pages: None,
        schema: "shop".to_owned(),
        name: "orders".to_owned(),
        columns: vec![source_column("iv", sql_type, true)],
        primary_key: Vec::new(),
        indexed_columns: Vec::new(),
        estimated_rows: -1,
        estimated_bytes: -1,
        comment: None,
        listed_keys: Vec::new(),
        other_location: None,
    };
    let pinned = BTreeMap::from([("iv".to_owned(), ColumnType::Text)]);
    let columns = read_columns(&table, &pinned).map_err(|problems| problems.join("; "))?;
    let schema = output_schema(&columns)?;
    let read = |array: ArrayRef| {
        RecordBatch::try_from_iter([("iv", array)]).map_err(|error| error.to_string())
    };
    let texts = |batch: RecordBatch| -> Result<Texts, String> {
        let text = batch
            .column_by_name("iv")
            .ok_or("no column iv")?
            .as_string_opt::<i32>()
            .ok_or("iv isn't text")?
            .iter()
            .map(|value| value.map(str::to_owned))
            .collect();
        Ok(text)
    };
    let through_session = convert_session_batch(&read(session(values)?)?, &table, &schema)?;
    let native = loaded_batch(&read(native(values)?)?, &table)
        .and_then(|batch| convert_batch(&batch, &schema))?;
    Ok((texts(through_session)?, texts(native)?))
}
