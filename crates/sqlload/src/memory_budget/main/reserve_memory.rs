//! A run's memory, reserved from a budget the process's loads share.

use std::sync::Arc;

use crate::memory_budget::_helpers::budget_line::budget_line;
use crate::memory_budget::_helpers::reservations::{conflict, reserve};
use crate::memory_budget::models::{
    BudgetOrigin, MemorySetting, MemoryWaitCallback, RunMemory, SharedBudget,
};

/// The memory of a run with `duckdb` DuckDB or MotherDuck targets, `concurrency` tables at once and `tables` to load (its concurrency when not known yet), reserved from `shared`: its plan as it would plan alone, with fewer tables when they don't all fit, waiting (and calling `on_wait`) while not even one does; and its `plan` line. A `memory_limit` set too (`set`), or a least plan the budget can never hold, fails the plan at once. The reservation is released when the last clone of the returned memory drops.
pub(crate) fn reserve_memory(
    shared: &SharedBudget,
    set: Option<(MemorySetting, BudgetOrigin)>,
    (duckdb, concurrency, tables): (usize, usize, usize),
    on_wait: Option<&MemoryWaitCallback>,
) -> RunMemory {
    let reserved = match set {
        Some((_, origin)) => Err(conflict(origin)),
        None => reserve(shared, (duckdb, concurrency, tables), on_wait),
    };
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
