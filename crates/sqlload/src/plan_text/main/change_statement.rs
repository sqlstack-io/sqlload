//! The statement a plan's change line names: the SQL that makes that change, as its warehouse writes it.

use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::loader::models::TablePlan;
use crate::schema_plan::models::ColumnChange;

/// The SQL that makes `change`, one of `changes` to `table`, as its warehouse writes it: its own statements, except where the table's rebuilt columns share one rewrite, which each of their lines names.
pub fn change_statement(
    table: &TablePlan,
    changes: &[ColumnChange],
    change: &ColumnChange,
) -> String {
    let render = |applied: &[ColumnChange]| {
        sql_adapter(table.spec.warehouse).render_change_columns(
            &table.spec.destination,
            applied,
            table.live.as_deref().unwrap_or_default(),
            &table.spec.layout,
        )
    };
    let own: Vec<String> = render(std::slice::from_ref(change));
    if !matches!(change, ColumnChange::Rebuild { .. }) {
        return own.join("; ");
    }
    let rebuilds: Vec<ColumnChange> = changes
        .iter()
        .filter(|candidate| matches!(candidate, ColumnChange::Rebuild { .. }))
        .cloned()
        .collect();
    let shared: Vec<String> = render(&rebuilds);
    match shared.len() {
        1 => shared.join("; "),
        _ => own.join("; "),
    }
}
