//! Where each query table of a project loads, as its connected targets show it.

use std::collections::BTreeMap;

use crate::adapters::dispatch::models::Destination;
use crate::loader::_helpers::specs::{Landing, existing_name, listed_tables};
use crate::loader::main::resolved_destinations::resolved_destinations;
use crate::loader::models::{DestinationPlace, ResolvedDestination};
use crate::postgres_source::models::SourceTable;
use crate::project::models::ProjectConfig;

/// [`resolved_destinations`], with each warehouse table moved into the one its target already has under the source's own spelling, as the load moves it: `BATCH2FTOTALS` for `batch2_f_totals`. It lists each destination schema that can hold such a table once, through `destinations` (from `connect_targets`), and reads no source, so it can run before a source's tables exist. A table whose existing match is ambiguous keeps its planned name: its plan reports that problem. Only the source's query tables are known here, so where a source also loads catalog tables (`include`) into the same schema, a table one of those claims, or spells alike, can still be taken here, where the load leaves it to the other.
pub async fn connected_destinations(
    project: &ProjectConfig,
    destinations: &BTreeMap<String, Destination>,
) -> Result<Vec<ResolvedDestination>, String> {
    let mut found: Vec<ResolvedDestination> = resolved_destinations(project)?;
    for (source_name, source) in &project.sources {
        let mut tables: Vec<(usize, SourceTable)> = Vec::new();
        for (index, resolved) in found.iter().enumerate() {
            if resolved.source == *source_name {
                let table = SourceTable::of_columns(resolved.table.clone(), Vec::new());
                tables.push((index, table));
            }
        }
        let mut indexes: Vec<usize> = Vec::new();
        let mut landings: Vec<Landing<'_>> = Vec::new();
        for (index, table) in &tables {
            if let DestinationPlace::Warehouse {
                warehouse,
                table: destination,
                ..
            } = &found[*index].place
            {
                indexes.push(*index);
                landings.push(Landing {
                    target: &found[*index].target,
                    destination,
                    warehouse: *warehouse,
                    source_table: table,
                    path: false,
                });
            }
        }
        let listed = listed_tables((source_name, source), &landings, destinations)
            .await
            .map_err(|error| format!("[sources.{source_name}]: {error}"))?;
        let mut moved: Vec<(usize, String)> = Vec::new();
        for (index, landing) in indexes.iter().zip(&landings) {
            if let Ok(Some(name)) = existing_name((source_name, source), landing, &listed) {
                moved.push((*index, name));
            }
        }
        for (index, name) in moved {
            if let DestinationPlace::Warehouse { table, .. } = &mut found[index].place {
                table.table = name;
            }
        }
    }
    Ok(found)
}
