//! What a run's memory budget is worked out from.

use crate::adapters::dispatch::main::dialect::writes_duckdb::writes_duckdb;
use crate::loader::constants::DEFAULT_THREADS;
use crate::loader::models::PlanOptions;
use crate::memory_budget::models::{BudgetOrigin, MemorySetting};
use crate::project::models::ProjectConfig;

/// What the memory budget of a run of `project` with `options` is worked out from: its own budget as set (`--memory-limit`, else the project's `memory_limit`, and which), its DuckDB and MotherDuck targets, a caller's DuckDB sessions among them (each its own database with its own share), and the most tables it asks to load at once (`--concurrency`, else the project's `concurrency`, else the default).
pub(crate) fn memory_shape(
    project: &ProjectConfig,
    options: &PlanOptions,
) -> (Option<(MemorySetting, BudgetOrigin)>, usize, usize) {
    let set = match (options.memory_limit, project.memory_limit) {
        (Some(bytes), _) => Some((bytes, BudgetOrigin::Flag)),
        (None, Some(setting)) => Some((setting, BudgetOrigin::Setting)),
        (None, None) => None,
    };
    let duckdb = project
        .targets
        .values()
        .filter(|target| (project.connections.get(&target.connection)).is_some_and(writes_duckdb))
        .count();
    let concurrency = options
        .concurrency
        .or(project.concurrency)
        .unwrap_or(DEFAULT_THREADS);
    (set, duckdb, concurrency)
}
