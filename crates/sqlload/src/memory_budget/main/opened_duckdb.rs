//! What a run's DuckDB and MotherDuck targets may hold as they were opened.

use std::collections::BTreeMap;

use crate::adapters::dispatch::main::dialect::writes_duckdb::writes_duckdb;
use crate::adapters::dispatch::main::session::opened_memory::opened_memory;
use crate::adapters::dispatch::models::Destination;
use crate::project::models::ProjectConfig;

/// For each DuckDB or MotherDuck target of `project`, a caller's DuckDB session among them, in the order [`memory_shape`](crate::memory_budget::main::memory_shape::memory_shape) counts them, what it may hold as `destinations` opened it when SQLLoad can't give it the share the load reserves (see [`opened_memory`]); 0 when it can, when not opened yet, or when not known, so that only its share is reserved.
pub(crate) async fn opened_duckdb(
    project: &ProjectConfig,
    destinations: &BTreeMap<String, Destination>,
) -> Vec<u64> {
    let mut opened: Vec<u64> = Vec::new();
    let targets = (project.targets.iter()).filter(|(_, target)| {
        (project.connections.get(&target.connection)).is_some_and(writes_duckdb)
    });
    for (name, _) in targets {
        let held = match destinations.get(name) {
            Some(destination) => opened_memory(destination).await,
            None => None,
        };
        opened.push(held.unwrap_or_default());
    }
    opened
}
