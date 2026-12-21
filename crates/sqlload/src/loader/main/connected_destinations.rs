//! Where each query table of a project loads, as its connected targets show it.

use std::collections::BTreeMap;

use crate::adapters::dispatch::models::Destination;
use crate::loader::_helpers::destination::{Landing, existing_name, listed_tables};
use crate::loader::main::resolved_destinations::resolved_destinations;
use crate::loader::models::{DestinationPlace, ResolvedDestination};
use crate::postgres_source::models::SourceTable;
use crate::project::models::ProjectConfig;

/// [`resolved_destinations`], with each warehouse table moved into the one its target already has under the source's own spelling, as the load moves it: `BATCH2FTOTALS` for `batch2_f_totals`. It lists each destination schema that can hold such a table once, through `destinations` (from `connect_targets`), and reads no source, so it can run before a source's tables exist. A table whose existing match is ambiguous keeps its planned name: its plan reports that problem.
pub async fn connected_destinations(
    project: &ProjectConfig,
    destinations: &BTreeMap<String, Destination>,
) -> Result<Vec<ResolvedDestination>, String> {
    let mut found: Vec<ResolvedDestination> = resolved_destinations(project)?;
    for (source_name, source) in &project.sources {
        let tables: Vec<(usize, SourceTable)> = (found.iter().enumerate())
            .filter(|(_, resolved)| resolved.source == *source_name)
            .map(|(index, resolved)| {
                (
                    index,
                    SourceTable::of_columns(resolved.table.clone(), Vec::new()),
                )
            })
            .collect();
        let (indexes, landings): (Vec<usize>, Vec<Landing<'_>>) = (tables.iter())
            .filter_map(|(index, table)| match &found[*index].place {
                DestinationPlace::Warehouse {
                    warehouse,
                    table: destination,
                    ..
                } => Some((
                    *index,
                    Landing {
                        target: &found[*index].target,
                        destination,
                        warehouse: *warehouse,
                        source_table: table,
                        path: false,
                    },
                )),
                DestinationPlace::Files { .. } => None,
            })
            .unzip();
        let listed = listed_tables((source_name, source), &landings, destinations)
            .await
            .map_err(|error| format!("[sources.{source_name}]: {error}"))?;
        let moved: Vec<(usize, String)> = (indexes.iter().zip(&landings))
            .filter_map(|(index, landing)| {
                existing_name((source_name, source), landing, &listed)
                    .ok()
                    .flatten()
                    .map(|name| (*index, name))
            })
            .collect();
        for (index, name) in moved {
            if let DestinationPlace::Warehouse { table, .. } = &mut found[index].place {
                table.table = name;
            }
        }
    }
    Ok(found)
}
