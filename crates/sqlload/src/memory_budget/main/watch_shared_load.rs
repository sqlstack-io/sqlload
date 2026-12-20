//! A load's guard, read by its shared memory budget's watchdog.

use std::sync::Arc;

use crate::memory_budget::_helpers::reservations::{lock, new_guard};
use crate::memory_budget::models::{MemoryBudget, MemoryGuard, MemoryReservation};

/// A guard over `budget`, the plan of a load holding `reservation`, read with the other loads reserving from the same shared budget by the budget's one watchdog, against the whole budget, until the guard is dropped (see [`start_watchdog`](crate::memory_budget::main::start_watchdog::start_watchdog) for what it does at 80%, 90% and 95%; a run stop stops the load owning the table stopping, else the largest).
pub(crate) fn watch_shared_load(
    budget: MemoryBudget,
    reservation: &MemoryReservation,
) -> Arc<MemoryGuard> {
    let guard = new_guard(budget, true);
    lock(&reservation.shared.pool.runs).push(Arc::downgrade(&guard));
    guard
}
