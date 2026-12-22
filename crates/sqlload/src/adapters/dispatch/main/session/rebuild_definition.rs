//! The statement a `--reload` builds its new table from where the warehouse can't change a column's type in a copy.

use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::adapters::dispatch::main::session::single_text::single_text;
use crate::adapters::dispatch::models::Destination;
use crate::loader::errors::LoaderError;
use crate::loader::models::TableSpec;
use crate::schema_plan::models::LiveColumn;

/// The `CREATE TABLE` statement of `spec`'s table, read when a `--reload` rebuilds it with `live`, its columns, of which one is held by a key, skip index or aggregating projection, as ClickHouse can't change such a column's type in a copy of the table; `None` otherwise.
pub async fn rebuild_definition(
    destination: &Destination,
    spec: &TableSpec,
    live: Option<&[LiveColumn]>,
) -> Result<Option<String>, LoaderError> {
    let held = live
        .unwrap_or_default()
        .iter()
        .any(|column| column.held_by.is_some());
    match held.then(|| sql_adapter(spec.warehouse).render_show_create_table(&spec.destination)) {
        Some(Some(query)) => single_text(destination, query).await,
        _ => Ok(None),
    }
}
