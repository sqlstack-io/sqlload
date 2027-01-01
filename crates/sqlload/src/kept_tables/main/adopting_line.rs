//! The plan line of a table a load adopts.

use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::kept_tables::main::adopts::adopts;
use crate::loader::models::TablePlan;
use crate::plan_text::models::PlanDetail;

/// The `table` line of a table the load adopts (see [`adopts`]), on every load, since SQLLoad keeps no mark on it; `None` for any other table.
pub fn adopting_line(table: &TablePlan) -> Option<PlanDetail> {
    let spec = &table.spec;
    adopts(spec, table.live.as_deref()).then(|| PlanDetail {
        label: "table".to_owned(),
        text: format!(
            "adopting existing table {}: SQLLoad didn't create it, so it loads as it is, never altered",
            sql_adapter(spec.warehouse).render_display_name(&spec.destination)
        ),
    })
}
