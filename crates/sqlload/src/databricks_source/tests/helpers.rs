use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{Int32Builder, MapBuilder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{
    ArrayRef, BinaryArray, Date32Array, Decimal128Array, DurationMicrosecondArray, Float32Array,
    Float64Array, Int32Array, IntervalYearMonthArray, ListArray, RecordBatch, StructArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Fields, TimeUnit};

use crate::column_types::models::ColumnType;
use crate::databricks_source::_helpers::convert::{
    convert_batch, convert_session_batch, output_schema,
};
use crate::databricks_source::_helpers::type_map::source_column;
use crate::databricks_source::main::read_columns::read_columns;
use crate::postgres_source::models::SourceTable;
use crate::row_batches::main::loaded_batch::loaded_batch;
use crate::row_batches::models::NonFinite;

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
    session_and_native_texts(
        (sql_type, Some(ColumnType::Text)),
        (session(values)?, native(values)?),
    )
}

/// The `json` texts a Databricks column `iv` of nested `sql_type` loads the nested Arrow `array` builds as, through a caller's session and through a `databricks` source, each sent the same Arrow.
pub(crate) fn databricks_nested_texts(
    sql_type: &str,
    array: fn() -> Result<ArrayRef, String>,
) -> Result<(Texts, Texts), String> {
    session_and_native_texts((sql_type, None), (array()?, array()?))
}

/// The texts a Databricks column `iv` of `sql_type`, pinned to `pinned` if set, loads as: the batch `session` as a caller's session read converts it, and the batch `native` as a `databricks` source converts the Statement Execution API's.
fn session_and_native_texts(
    (sql_type, pinned): (&str, Option<ColumnType>),
    (session, native): (ArrayRef, ArrayRef),
) -> Result<(Texts, Texts), String> {
    let table = SourceTable {
        schema: "shop".to_owned(),
        ..SourceTable::of_columns(
            "orders".to_owned(),
            vec![source_column("iv", sql_type, true)],
        )
    };
    let pinned: BTreeMap<String, ColumnType> = pinned
        .map(|pinned| ("iv".to_owned(), pinned))
        .into_iter()
        .collect();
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
    let through_session =
        convert_session_batch(&read(session)?, &table, (&schema, NonFinite::Refuse))?;
    let native = loaded_batch(&read(native)?, &table)
        .and_then(|batch| convert_batch(&batch, (&schema, NonFinite::Refuse)))?;
    Ok((texts(through_session)?, texts(native)?))
}

/// `struct<a: int32, b: int32 not null>` holding `{a: NULL, b: 1}`, then a NULL struct.
pub(crate) fn struct_with_null_field() -> Result<ArrayRef, String> {
    let fields = Fields::from(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Int32, false),
    ]);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![None, None])),
        Arc::new(Int32Array::from(vec![1, 0])),
    ];
    let nulls = NullBuffer::from(vec![true, false]);
    StructArray::try_new(fields, columns, Some(nulls))
        .map(|array| Arc::new(array) as ArrayRef)
        .map_err(|error| error.to_string())
}

/// `struct<t: timestamp[us, tz=Etc/UTC], n: timestamp[us], d: date32>` holding 2026-01-02 03:04:05.123456 in each, as a date in `d`.
pub(crate) fn nested_times() -> Result<ArrayRef, String> {
    let time =
        chrono::NaiveDateTime::parse_from_str("2026-01-02 03:04:05.123456", "%Y-%m-%d %H:%M:%S%.f")
            .map_err(|error| error.to_string())?;
    let micros = time.and_utc().timestamp_micros();
    let days =
        i32::try_from(time.and_utc().timestamp() / 86_400).map_err(|error| error.to_string())?;
    Ok(Arc::new(StructArray::from(vec![
        (
            Arc::new(Field::new(
                "t",
                DataType::Timestamp(TimeUnit::Microsecond, Some("Etc/UTC".into())),
                true,
            )),
            Arc::new(TimestampMicrosecondArray::from(vec![micros]).with_timezone("Etc/UTC"))
                as ArrayRef,
        ),
        (
            Arc::new(Field::new(
                "n",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            )),
            Arc::new(TimestampMicrosecondArray::from(vec![micros])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("d", DataType::Date32, true)),
            Arc::new(Date32Array::from(vec![days])) as ArrayRef,
        ),
    ])))
}

/// `struct<bin: binary, dec: decimal128(10, 2), dbl: double, f: float>` holding `{bin: DEADBEEF, dec: 12.34, dbl: 1.5, f: 0.25}`.
pub(crate) fn nested_scalars() -> Result<ArrayRef, String> {
    let bytes: &[u8] = &[0xde, 0xad, 0xbe, 0xef];
    let decimal = Decimal128Array::from(vec![1234_i128])
        .with_precision_and_scale(10, 2)
        .map_err(|error| error.to_string())?;
    Ok(Arc::new(StructArray::from(vec![
        (
            Arc::new(Field::new("bin", DataType::Binary, true)),
            Arc::new(BinaryArray::from(vec![bytes])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("dec", DataType::Decimal128(10, 2), true)),
            Arc::new(decimal) as ArrayRef,
        ),
        (
            Arc::new(Field::new("dbl", DataType::Float64, true)),
            Arc::new(Float64Array::from(vec![1.5])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("f", DataType::Float32, true)),
            Arc::new(Float32Array::from(vec![0.25_f32])) as ArrayRef,
        ),
    ])))
}

/// `map<string, int32>` holding `{x: 1, y: NULL}`.
pub(crate) fn map_with_null_value() -> Result<ArrayRef, String> {
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    map.keys().append_value("x");
    map.values().append_value(1);
    map.keys().append_value("y");
    map.values().append_null();
    map.append(true).map_err(|error| error.to_string())?;
    Ok(Arc::new(map.finish()))
}

/// `list<int32>` holding `[1, NULL, 3]`, then `[]`.
pub(crate) fn list_with_null() -> Result<ArrayRef, String> {
    Ok(Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
        vec![Some(vec![Some(1), None, Some(3)]), Some(Vec::new())],
    )))
}
