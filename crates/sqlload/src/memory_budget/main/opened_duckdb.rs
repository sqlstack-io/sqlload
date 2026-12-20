//! What a run's DuckDB and MotherDuck targets may hold as they were opened.

use std::collections::BTreeMap;

use crate::adapters::dispatch::main::session::opened_memory::opened_memory;
use crate::adapters::dispatch::models::Destination;
use crate::project::models::{ConnectionConfig, ProjectConfig};

/// For each DuckDB or MotherDuck target of `project`, in the order [`memory_shape`](crate::memory_budget::main::memory_shape::memory_shape) counts them, what it may hold as `destinations` opened it when SQLLoad can't give it the share the load reserves (see [`opened_memory`]); 0 when it can, when not opened yet, or when not known, so that only its share is reserved.
pub(crate) fn opened_duckdb(
    project: &ProjectConfig,
    destinations: &BTreeMap<String, Destination>,
) -> Vec<u64> {
    project
        .targets
        .iter()
        .filter(|(_, target)| {
            matches!(
                project.connections.get(&target.connection),
                Some(ConnectionConfig::DuckDb { .. } | ConnectionConfig::MotherDuck { .. })
            )
        })
        .map(|(name, _)| {
            destinations
                .get(name)
                .and_then(opened_memory)
                .unwrap_or_default()
        })
        .collect()
}
