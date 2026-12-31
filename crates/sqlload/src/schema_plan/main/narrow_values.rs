//! Check a batch's values against the narrower live columns they load into as they are.

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::DataType;

use crate::column_types::models::ColumnType;
use crate::project::models::OnSubMillisecond;
use crate::schema_plan::_helpers::narrow::{date_problem, integer_problem, millisecond_values};
use crate::schema_plan::models::LiveColumn;

/// `batch` as it loads into the narrower live columns the plan let its columns load into as they are (`narrowed`, as [`SchemaPlan::narrowed`](crate::schema_plan::models::SchemaPlan::narrowed) lists them): its timestamps cut to milliseconds under `on_sub_millisecond = "truncate"`; `Err` naming the first value a column can't hold: a 64-bit integer outside a `smallint` or `int32` column's range, a date outside a ClickHouse `Date` column's, or (by default) a timestamp with digits finer than a millisecond for a `DateTime64(3)` one.
pub fn narrow_values(
    batch: RecordBatch,
    narrowed: &[(String, LiveColumn, bool)],
    on_sub_millisecond: OnSubMillisecond,
) -> Result<RecordBatch, String> {
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
    for (name, existing, widenable) in narrowed {
        let Some((index, _)) = batch.schema().column_with_name(name) else {
            continue;
        };
        let values = &columns[index];
        let problem = match (&existing.column_type, values.data_type()) {
            (ColumnType::SmallInt | ColumnType::Int32, _) => {
                integer_problem(name, values, (existing, *widenable))
            }
            (ColumnType::Native(_), DataType::Date32 | DataType::Date64) => {
                date_problem(name, values, existing)
            }
            (ColumnType::Native(_), DataType::Timestamp(unit, _)) => {
                let (cut, problem) = millisecond_values(name, values, (*unit, existing))?;
                match on_sub_millisecond {
                    OnSubMillisecond::Truncate => {
                        columns[index] = cut;
                        None
                    }
                    OnSubMillisecond::Fail => problem,
                }
            }
            (live, read) => Some(format!(
                "{name} is read as {read}, which SQLLoad can't check against the table's {live} column {}",
                existing.name
            )),
        };
        if let Some(problem) = problem {
            return Err(problem);
        }
    }
    RecordBatch::try_new(batch.schema(), columns).map_err(|error| error.to_string())
}
