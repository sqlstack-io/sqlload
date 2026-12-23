//! Where each query table of a project loads, without connecting anywhere.

use crate::loader::_helpers::resolve::{source_spelled_table, source_target};
use crate::loader::_helpers::specs::{SourceContext, folder_of, table_destination};
use crate::loader::models::{DestinationPlace, ResolvedDestination};
use crate::postgres_source::models::SourceTable;
use crate::project::models::ProjectConfig;
use crate::store_paths::main::connection_store::connection_store;

/// Each table `project` declares with `sql`, which no catalog names, with the table or folder its loads write, resolved as the loader resolves it before connecting; or the first source whose target does not resolve. A warehouse load can still move into an existing table the warehouse lists under the source's own spelling, such as `BATCH2FTOTALS` for `batch2_f_totals`, which only a connection can see.
pub fn resolved_destinations(project: &ProjectConfig) -> Result<Vec<ResolvedDestination>, String> {
    let mut found: Vec<ResolvedDestination> = Vec::new();
    for (source_name, source) in &project.sources {
        let queries: Vec<_> = (source.tables.iter())
            .filter(|(_, overrides)| overrides.sql.is_some())
            .collect();
        if queries.is_empty() {
            continue;
        }
        let target = source_target(project, source)
            .map_err(|problem| format!("[sources.{source_name}]: {problem}"))?;
        let connection = project.targets[&target.name].connection.clone();
        let context = SourceContext {
            name: source_name,
            source,
            target: &target,
            session_kind: None,
        };
        for (key, overrides) in queries {
            let table = SourceTable::of_columns(key.clone(), Vec::new());
            let spelled = source_spelled_table((source_name, source), &table);
            let place = match table_destination(&context, &table, overrides) {
                (_, Some(template)) => {
                    let store = (project.connections.get(&connection))
                        .and_then(connection_store)
                        .ok_or_else(|| format!("connection {connection:?} holds no files"))?;
                    DestinationPlace::Files {
                        folder: folder_of(
                            Some(&template),
                            (source_name, &table),
                            (&connection, &store),
                        )?
                        .folder,
                        connection: connection.clone(),
                    }
                }
                (table, None) => DestinationPlace::Warehouse {
                    connection: connection.clone(),
                    warehouse: target.warehouse,
                    table,
                },
            };
            let spelled = match &place {
                DestinationPlace::Warehouse { table, .. } if table.table != spelled => {
                    Some(spelled)
                }
                _ => None,
            };
            found.push(ResolvedDestination {
                source: source_name.clone(),
                table: key.clone(),
                target: target.name.clone(),
                place,
                spelled,
            });
        }
    }
    Ok(found)
}
