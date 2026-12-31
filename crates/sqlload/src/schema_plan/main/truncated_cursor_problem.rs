//! Keep an incremental table's cursor off a column whose values the load cuts.

use crate::column_types::models::ColumnType;
use crate::project::models::{OnSubMillisecond, WriteStrategy};
use crate::schema_plan::models::LiveColumn;

/// Why `strategy` can't read by a cursor of `cursor` columns: one of them loads into a narrower live timestamp column (in `narrowed`, as [`SchemaPlan::narrowed`](crate::schema_plan::models::SchemaPlan::narrowed) lists them) whose finer digits `on_sub_millisecond = "truncate"` cuts, so the table's newest value falls behind the source's and the next run reads rows it already loaded again: an `append` would load them twice, and a `delete_insert` would miss the loaded rows its range starts or ends between. `None` otherwise, and for `merge` and `replace`, which load such rows again harmlessly.
pub fn truncated_cursor_problem<'a>(
    narrowed: &[(String, LiveColumn, bool)],
    cursor: impl Iterator<Item = &'a str>,
    (strategy, on_sub_millisecond): (WriteStrategy, OnSubMillisecond),
) -> Option<String> {
    if on_sub_millisecond != OnSubMillisecond::Truncate
        || !matches!(
            strategy,
            WriteStrategy::Append | WriteStrategy::DeleteInsert
        )
    {
        return None;
    }
    for name in cursor {
        for (column, live, _) in narrowed {
            let cut = matches!(&live.column_type, ColumnType::Native(native) if native.contains("DateTime64"));
            if cut && column.eq_ignore_ascii_case(name) {
                return Some(format!(
                    "cursor_column {name} loads into the table's {} column {}, and on_sub_millisecond = \"truncate\" cuts its values, so each {strategy} would read again rows it already loaded; set on_sub_millisecond = \"fail\", or use another cursor_column",
                    live.column_type, live.name
                ));
            }
        }
    }
    None
}
