//! Check a batch's untyped integers against the narrower live columns they load into.

use arrow_array::{Array, Int64Array, RecordBatch};

use crate::column_types::models::{ColumnType, Warehouse};
use crate::schema_plan::main::narrowed_columns::narrowed_columns;
use crate::schema_plan::models::{DesiredColumn, LiveColumn};

/// Why `batch` can't load: the first value of an integer inferred from sampled values that its narrower live column (`smallint` or `int32`) can't hold, which the plan let load as fitting; `None` when every value fits.
pub fn narrow_integer_problem(
    batch: &RecordBatch,
    (write_columns, live): (&[DesiredColumn], &[LiveColumn]),
    warehouse: Warehouse,
) -> Option<String> {
    for (column, existing) in narrowed_columns(write_columns, live, warehouse) {
        let Some(values) = batch
            .column_by_name(&column.name)
            .and_then(|values| values.as_any().downcast_ref::<Int64Array>())
        else {
            continue;
        };
        let range = match existing.column_type {
            ColumnType::SmallInt => i64::from(i16::MIN)..=i64::from(i16::MAX),
            _ => i64::from(i32::MIN)..=i64::from(i32::MAX),
        };
        if let Some(outside) = values.iter().flatten().find(|value| !range.contains(value)) {
            return Some(format!(
                "{} is {} in the table, which can't hold {outside}; set auto_widen = true to widen it to int",
                existing.name, existing.column_type
            ));
        }
    }
    None
}
