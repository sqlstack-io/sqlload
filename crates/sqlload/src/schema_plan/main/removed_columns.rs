//! The live columns a full `replace` no longer writes.

use crate::column_types::models::Warehouse;
use crate::load_naming::main::is_load_column::is_load_column;
use crate::load_naming::models::Compat;
use crate::schema_plan::_helpers::changes::live_column;
use crate::schema_plan::models::{DesiredColumn, LiveColumn};

/// The names of `live`'s columns that none of `written` loads into on `warehouse`, other than the load's own under `compat` and the source's `excluded` ones (each with the rule that dropped it).
pub fn removed_columns(
    live: &[LiveColumn],
    written: &[DesiredColumn],
    (warehouse, compat, excluded): (Warehouse, Compat, &[(String, String)]),
) -> Vec<String> {
    let loaded: Vec<&str> = written
        .iter()
        .filter_map(|column| live_column(live, &column.name, warehouse))
        .map(|matched| matched.name.as_str())
        .collect();
    let excluded: Vec<&str> = excluded.iter().map(|(name, _)| name.as_str()).collect();
    live.iter()
        .filter(|known| !is_load_column(compat, &known.name))
        .filter(|known| !loaded.contains(&known.name.as_str()))
        .filter(|known| !excluded.contains(&known.name.as_str()))
        .map(|known| known.name.clone())
        .collect()
}
