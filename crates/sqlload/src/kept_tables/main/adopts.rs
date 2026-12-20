//! Whether a load adopts an existing table SQLLoad didn't create.

use crate::loader::models::TableSpec;
use crate::schema_plan::main::owned_table::owned_table;
use crate::schema_plan::models::LiveColumn;

/// Whether the load adopts `spec`'s existing table: its target sets `keep_existing_tables = true` and SQLLoad didn't create the table (`live` has no `_sqlload_load_id`), so the table is loaded as it is: never altered, widened, rebuilt or swapped, not even given the new source columns Postgres adds otherwise.
pub fn adopts(spec: &TableSpec, live: Option<&[LiveColumn]>) -> bool {
    spec.keep_existing_tables && live.is_some_and(|live| !owned_table(live, spec.compat))
}
