//! The statement a plan's change line names: what `apply` runs for that change, as its warehouse writes it.

use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::loader::models::TablePlan;
use crate::schema_plan::models::ColumnChange;

/// The statements `apply` runs for `change`, one of `changes` to `table`, as its warehouse writes them: its own, except a rebuilt column's, which is the one rewrite every rebuilt column of the table shares.
pub fn change_statement(
    table: &TablePlan,
    changes: &[ColumnChange],
    change: &ColumnChange,
) -> String {
    let rebuilds = |candidate: &&ColumnChange| matches!(candidate, ColumnChange::Rebuild { .. });
    let applied: Vec<ColumnChange> = match change {
        ColumnChange::Rebuild { .. } => changes.iter().filter(rebuilds).cloned().collect(),
        _ => vec![change.clone()],
    };
    sql_adapter(table.spec.warehouse)
        .render_change_columns(
            &table.spec.destination,
            &applied,
            table.live.as_deref().unwrap_or_default(),
            &table.spec.layout,
        )
        .join("; ")
}
