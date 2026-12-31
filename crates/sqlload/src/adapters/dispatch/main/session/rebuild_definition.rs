//! The statement a table's rebuild builds its new table from where the warehouse can't change a column's type or a key in a copy.

use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::adapters::dispatch::main::session::single_text::single_text;
use crate::adapters::dispatch::models::Destination;
use crate::loader::errors::LoaderError;
use crate::loader::models::TablePlan;
use crate::schema_plan::models::{ColumnChange, LiveColumn, TableAction};

/// The `CREATE TABLE` statement of `table`'s table, read when a `--reload` rebuilds it with `live`, its columns, of which one is held by a key, skip index or aggregating projection, as ClickHouse can't change such a column's type in a copy of the table; or when a full `replace` builds its table with the sink's own key ([`ColumnChange::Rekey`]), which ClickHouse can't change in a copy either, then with that key; `None` otherwise.
pub async fn rebuild_definition(
    destination: &Destination,
    table: &TablePlan,
    live: Option<&[LiveColumn]>,
) -> Result<Option<String>, LoaderError> {
    let held = live
        .unwrap_or_default()
        .iter()
        .any(|column| column.held_by.is_some());
    let changes: &[ColumnChange] = match &table.schema.action {
        TableAction::Alter(changes) => changes,
        _ => &[],
    };
    let rekeyed = changes
        .iter()
        .any(|change| matches!(change, ColumnChange::Rekey { .. }));
    let adapter = sql_adapter(table.spec.warehouse);
    match (held || rekeyed).then(|| adapter.render_show_create_table(&table.spec.destination)) {
        Some(Some(query)) => Ok(single_text(destination, query)
            .await?
            .map(|definition| adapter.render_rekeyed_definition(&definition, changes))),
        _ => Ok(None),
    }
}
