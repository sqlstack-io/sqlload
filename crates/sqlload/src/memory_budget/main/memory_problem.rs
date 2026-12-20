//! Why a run's memory fails its plan.

use std::collections::BTreeMap;

use crate::adapters::dispatch::models::Destination;
use crate::loader::models::PlanOptions;
use crate::memory_budget::_helpers::reservations::shared_problem;
use crate::memory_budget::main::memory_shape::memory_shape;
use crate::memory_budget::main::opened_duckdb::opened_duckdb;
use crate::project::models::ProjectConfig;

/// Why the memory of a run of `project` with `options` fails its plan: its budget doesn't fit (see [`RunMemory::problem`](crate::memory_budget::models::RunMemory)); or, given a shared memory budget it reserved nothing from yet (a load not from the command line, which reserves as it starts), it can never reserve from it, as it sets `--memory-limit`, or its least plan (one table, and each DuckDB target at the more of its least share and what `destinations` opened it with) exceeds the budget past the overhead or the project's `memory_limit`, which caps the load's part of the budget.
pub(crate) async fn memory_problem(
    project: &ProjectConfig,
    (destinations, options): (&BTreeMap<String, Destination>, &PlanOptions),
) -> Option<String> {
    if let Some(problem) = &project.memory.problem {
        return Some(problem.clone());
    }
    let shared = options.shared_budget.as_ref()?;
    if project.memory.reservation.is_some() {
        return None;
    }
    let (set, _, _) = memory_shape(project, options);
    let opened = opened_duckdb(project, destinations).await;
    shared_problem(shared, set, &opened)
}
