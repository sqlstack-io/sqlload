//! Check a batch's 64-bit integers against the narrower live columns they load into as they are.

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::DataType;

use crate::column_types::models::ColumnType;
use crate::schema_plan::models::LiveColumn;

/// Why `batch` can't load: the first value of a 64-bit integer column that the narrower live column the plan let it load into as it is can't hold (`narrowed`, as [`SchemaPlan::narrowed`](crate::schema_plan::models::SchemaPlan::narrowed) lists them); `None` when every value fits.
pub fn narrow_integer_problem(
    batch: &RecordBatch,
    narrowed: &[(String, LiveColumn, bool)],
) -> Option<String> {
    for (name, existing, widenable) in narrowed {
        let Some(values) = batch.column_by_name(name) else {
            continue;
        };
        let values = match arrow_cast::cast(values, &DataType::Int64) {
            Ok(values) => values,
            Err(error) => return Some(format!("{name}: {error}")),
        };
        let Some(values) = values.as_any().downcast_ref::<Int64Array>() else {
            continue;
        };
        let range = match existing.column_type {
            ColumnType::SmallInt => i64::from(i16::MIN)..=i64::from(i16::MAX),
            _ => i64::from(i32::MIN)..=i64::from(i32::MAX),
        };
        if let Some(outside) = values.iter().flatten().find(|value| !range.contains(value)) {
            let remedy = match widenable {
                true => "set auto_widen = true to widen it to int",
                false => "alter the column to a 64-bit integer yourself",
            };
            return Some(format!(
                "{} is {} in the table, which can't hold {outside}; {remedy}",
                existing.name, existing.column_type
            ));
        }
    }
    None
}
