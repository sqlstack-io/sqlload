//! Find the narrower live integer columns untyped integers load into.

use crate::column_types::models::Warehouse;
use crate::schema_plan::_helpers::changes::{live_column, untyped_integer};
use crate::schema_plan::models::{DesiredColumn, LiveColumn};

/// Each of `columns` that is an integer inferred from sampled values, with the narrower live integer column (`smallint` or `int32`) it loads into: the plan lets it load as it is, so SQLLoad must check its values.
pub fn narrowed_columns<'a>(
    columns: &'a [DesiredColumn],
    live: &'a [LiveColumn],
    warehouse: Warehouse,
) -> Vec<(&'a DesiredColumn, &'a LiveColumn)> {
    let mut narrowed: Vec<(&'a DesiredColumn, &'a LiveColumn)> = Vec::new();
    for column in columns {
        if let Some(existing) = live_column(live, &column.name, warehouse)
            && untyped_integer(column, existing)
        {
            narrowed.push((column, existing));
        }
    }
    narrowed
}
