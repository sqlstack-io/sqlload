//! Whether a table's schema changes run inside the commit that refills it.

use crate::adapters::contract::models::WriteMode;
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::loader::models::TablePlan;
use crate::schema_plan::models::TableAction;

/// Whether `table`'s schema changes run inside the transaction that empties and refills it rather than before the load: a `replace` or `--reload` that alters a table on a warehouse that keeps its tables (Postgres), so a refill that fails leaves the table as it was, columns included.
pub fn alters_in_commit(table: &TablePlan) -> bool {
    sql_adapter(table.spec.warehouse).keeps_tables()
        && table.mode == WriteMode::Replace
        && matches!(table.schema.action, TableAction::Alter(_))
}
