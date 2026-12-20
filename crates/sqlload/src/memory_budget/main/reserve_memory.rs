//! A run's memory, reserved from a budget the process's loads share.

use std::sync::Arc;

use crate::memory_budget::_helpers::budget_line::budget_line;
use crate::memory_budget::_helpers::reservations::{reserve, shared_cap};
use crate::memory_budget::models::{
    BudgetOrigin, MemorySetting, MemoryWaitCallback, RunMemory, SharedBudget,
};

/// The memory of a run with a DuckDB or MotherDuck target for each of `duckdb` (the most it may hold as opened, 0 when not opened yet), `concurrency` tables at once and `tables` to load (its concurrency when not known yet), reserved from `shared`: its plan as it would plan alone, at most the project's `memory_limit` (`set`) when it sets one, each target counted at the more of its share and what it opened with, with fewer tables when they don't all fit, waiting (and calling `on_wait`) while not even one does; and its `plan` line. `--memory-limit` (`set`), or a least plan the budget or the cap can never hold, fails the plan at once. The reservation is released when the last clone of the returned memory drops.
pub(crate) fn reserve_memory(
    shared: &SharedBudget,
    set: Option<(MemorySetting, BudgetOrigin)>,
    (duckdb, concurrency, tables): (&[u64], usize, usize),
    on_wait: Option<&MemoryWaitCallback>,
) -> RunMemory {
    let reserved = shared_cap(set)
        .and_then(|cap| reserve(shared, (duckdb, concurrency, tables), (cap, on_wait)));
    match reserved {
        Ok((budget, reservation)) => RunMemory {
            budget: Some(budget),
            line: Some(budget_line(Some(&budget), (concurrency, None))),
            asks: budget.tables_at_once < concurrency.max(1),
            problem: None,
            guard: None,
            reservation: Some(Arc::new(reservation)),
        },
        Err(problem) => RunMemory {
            problem: Some(problem),
            ..RunMemory::default()
        },
    }
}
