//! The live columns a full `replace` no longer writes.

use crate::column_types::models::Warehouse;
use crate::load_naming::main::is_load_column::is_load_column;
use crate::load_naming::models::Compat;
use crate::schema_plan::_helpers::changes::live_column;
use crate::schema_plan::models::{DesiredColumn, LiveColumn};

/// The names of `live`'s columns that none of `desired`, the source's columns (written or not, as an enforced contract leaves undeclared ones unwritten), matches on `warehouse`, other than the load's own under `compat` and the source's `excluded` ones (each with the rule that dropped it), matched as a source column matches its live one.
pub fn removed_columns(
    live: &[LiveColumn],
    desired: &[DesiredColumn],
    (warehouse, compat, excluded): (Warehouse, Compat, &[(String, String)]),
) -> Vec<String> {
    let kept: Vec<&str> = desired
        .iter()
        .map(|column| column.name.as_str())
        .chain(excluded.iter().map(|(name, _)| name.as_str()))
        .filter_map(|name| live_column(live, name, warehouse))
        .map(|matched| matched.name.as_str())
        .collect();
    live.iter()
        .filter(|known| !is_load_column(compat, &known.name))
        .filter(|known| !kept.contains(&known.name.as_str()))
        .map(|known| known.name.clone())
        .collect()
}
