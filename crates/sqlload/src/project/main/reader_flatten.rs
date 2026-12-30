//! How the files reader flattens a table's JSON records.

use crate::column_types::models::Warehouse;
use crate::load_naming::models::{Compat, Naming};
use crate::project::main::table_flatten::table_flatten;
use crate::project::models::SourceConfig;
use crate::row_batches::models::Flatten;

/// How the files reader flattens the JSON records of `source`'s table `name` loading into `warehouse`: as its `flatten` says (see [`table_flatten`]), or not at all when a `transform` runs, whose output flattens instead; either way with its `on_nonfinite`, keeping NaN and infinities where [`Flatten::on_target`] says, for a table that can't unnest (no `unnest`, no `compat = "dlt"`).
pub fn reader_flatten(
    source: &SourceConfig,
    name: &str,
    (naming, compat, warehouse): (Naming, Compat, Warehouse),
) -> Flatten {
    let overrides = source.tables.get(name);
    let flatten = table_flatten((source, overrides), (compat, naming, false)).0;
    let unnests = compat == Compat::Dlt || overrides.is_some_and(|table| table.unnest.is_some());
    let flatten = match overrides
        .and_then(|table| table.settings.transform.as_ref())
        .or(source.defaults.transform.as_ref())
    {
        Some(_) => Flatten {
            nonfinite: flatten.nonfinite,
            ..Flatten::default()
        },
        None => flatten,
    };
    flatten.on_target(warehouse, unnests)
}
