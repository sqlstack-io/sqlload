//! Why a run's memory fails its plan.

use crate::loader::models::PlanOptions;
use crate::memory_budget::_helpers::reservations::shared_problem;
use crate::memory_budget::main::memory_shape::memory_shape;
use crate::project::models::ProjectConfig;

/// Why the memory of a run of `project` with `options` fails its plan: its budget doesn't fit (see [`RunMemory::problem`](crate::memory_budget::models::RunMemory)); or, given a shared memory budget it reserved nothing from yet (a load not from the command line, which reserves as it starts), it can never reserve from it, as it sets `memory_limit` too or its least plan (its DuckDB targets at their least shares and one table) exceeds the budget past the overhead.
pub(crate) fn memory_problem(project: &ProjectConfig, options: &PlanOptions) -> Option<String> {
    if let Some(problem) = &project.memory.problem {
        return Some(problem.clone());
    }
    let shared = options.shared_budget.as_ref()?;
    if project.memory.reservation.is_some() {
        return None;
    }
    let (set, duckdb, _) = memory_shape(project, options);
    shared_problem(shared, set.map(|(_, origin)| origin), duckdb)
}
