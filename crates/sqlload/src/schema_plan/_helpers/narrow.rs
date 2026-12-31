//! The checks of one column's values against the narrower live column they load into as they are.

use std::sync::Arc;

use arrow_array::temporal_conversions::{date32_to_datetime, timestamp_us_to_datetime};
use arrow_array::{Array, ArrayRef, Date32Array, Int64Array};
use arrow_schema::{ArrowError, DataType, TimeUnit};

use crate::column_types::models::ColumnType;
use crate::schema_plan::constants::NARROW_DATE_DAYS;
use crate::schema_plan::models::LiveColumn;

/// The first of `values`, the integers of column `name`, that `existing` can't hold, as the problem naming it.
pub(crate) fn integer_problem(
    name: &str,
    values: &dyn Array,
    (existing, widenable): (&LiveColumn, bool),
) -> Option<String> {
    let values = match arrow_cast::cast(values, &DataType::Int64) {
        Ok(values) => values,
        Err(error) => return Some(format!("{name}: {error}")),
    };
    let values = values.as_any().downcast_ref::<Int64Array>()?;
    let range = match existing.column_type {
        ColumnType::SmallInt => i64::from(i16::MIN)..=i64::from(i16::MAX),
        _ => i64::from(i32::MIN)..=i64::from(i32::MAX),
    };
    let outside = values
        .iter()
        .flatten()
        .find(|value| !range.contains(value))?;
    let remedy = match widenable {
        true => "set auto_widen = true to widen it to int",
        false => "alter the column to a 64-bit integer yourself",
    };
    Some(format!(
        "{} is {} in the table, which can't hold {outside}; {remedy}",
        existing.name, existing.column_type
    ))
}

/// The first of `values`, the dates of column `name`, outside the dates `existing` holds, as the problem naming it.
pub(crate) fn date_problem(
    name: &str,
    values: &dyn Array,
    existing: &LiveColumn,
) -> Option<String> {
    let values = match arrow_cast::cast(values, &DataType::Date32) {
        Ok(values) => values,
        Err(error) => return Some(format!("{name}: {error}")),
    };
    let values = values.as_any().downcast_ref::<Date32Array>()?;
    let outside = values
        .iter()
        .flatten()
        .find(|days| !NARROW_DATE_DAYS.contains(days))?;
    let shown = date32_to_datetime(outside).map_or_else(
        || format!("{outside} days from 1970-01-01"),
        |time| time.date().to_string(),
    );
    Some(format!(
        "{} is {} in the table, which holds dates from 1970-01-01 to 2149-06-06 and can't hold {shown}; alter the column to Date32 yourself, or exclude {name}",
        existing.name, existing.column_type
    ))
}

/// `values`, the timestamps of column `name` in `unit`, cut to whole milliseconds (towards the earlier millisecond, so a time before 1970 keeps its shown digits), with the problem naming the first that had finer digits, for `existing`, a column holding milliseconds.
pub(crate) fn millisecond_values(
    name: &str,
    values: &ArrayRef,
    (unit, existing): (TimeUnit, &LiveColumn),
) -> Result<(ArrayRef, Option<String>), String> {
    let per_millisecond: i64 = match unit {
        TimeUnit::Second | TimeUnit::Millisecond => return Ok((values.clone(), None)),
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1_000_000,
    };
    let ticks =
        arrow_cast::cast(values, &DataType::Int64).map_err(|error| format!("{name}: {error}"))?;
    let ticks = ticks
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| format!("{name}: timestamps are not 64-bit"))?;
    let finer = ticks
        .iter()
        .flatten()
        .find(|tick| tick.rem_euclid(per_millisecond) != 0);
    let problem = finer.map(|tick| {
        let micros = match unit {
            TimeUnit::Nanosecond => tick.div_euclid(1_000),
            _ => tick,
        };
        let shown = timestamp_us_to_datetime(micros).map_or_else(
            || tick.to_string(),
            |time| time.format("%Y-%m-%d %H:%M:%S%.f").to_string(),
        );
        format!(
            "{} is {} in the table, which holds milliseconds and can't hold {shown} without cutting its finer digits; set on_sub_millisecond = \"truncate\" to cut them",
            existing.name, existing.column_type
        )
    });
    let cut: Int64Array = ticks
        .try_unary(|tick| {
            tick.checked_sub(tick.rem_euclid(per_millisecond))
                .ok_or_else(|| {
                    ArrowError::ComputeError(format!(
                        "{tick} is too early a timestamp to cut to milliseconds"
                    ))
                })
        })
        .map_err(|error| format!("{name}: {error}"))?;
    let cut =
        arrow_cast::cast(&cut, values.data_type()).map_err(|error| format!("{name}: {error}"))?;
    Ok((Arc::new(cut) as ArrayRef, problem))
}
