//! Why a `--reload` can't build its new table: a column in one of the table's keys would get a type the warehouse can't key.

use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::column_types::models::Warehouse;
use crate::schema_plan::constants::KEY_HOLDER;
use crate::schema_plan::models::{DesiredColumn, LiveColumn};

/// Why `warehouse` can't rebuild a table whose columns are `live` with the `desired` ones, as `--reload` does: one of its key columns would get a type no key can hold there, such as ClickHouse's JSON; `None` when every key column can.
pub fn reload_key_problem(
    warehouse: Warehouse,
    live: &[LiveColumn],
    desired: &[DesiredColumn],
) -> Option<String> {
    let adapter = sql_adapter(warehouse);
    for known in live {
        if known.held_by.as_deref() != Some(KEY_HOLDER) {
            continue;
        }
        let Some(column) = desired.iter().find(|column| column.name == known.name) else {
            continue;
        };
        let sql_type = adapter.render_loader_logical_type(&column.column_type).sql;
        if let Some(reason) = adapter.key_type_problem(&sql_type) {
            return Some(format!(
                "{} is in one of the table's keys, and {reason}, so --reload can't rebuild the table with it as {sql_type}; pin the table's type (columns = {{ {} = \"{}\" }}), or drop the table and load",
                known.name, column.name, known.column_type
            ));
        }
    }
    None
}
