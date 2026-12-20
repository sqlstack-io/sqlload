//! The watchdog keeping a load under its memory budget.

use std::sync::{Arc, Weak};

use crate::memory_budget::_helpers::reservations::new_guard;
use crate::memory_budget::_helpers::watch::{process_held, read_once};
use crate::memory_budget::constants::WATCH_INTERVAL;
use crate::memory_budget::models::{MemoryBudget, MemoryGuard};

/// A guard over `budget`, read by a thread of its own every 10 ms until the guard is dropped: what the process and its MotherDuck bridges hold, against the budget. From 80% of it no table starts and pieces are cut smaller; from 90% the table holding the most large values is stopped, one at a time: its DuckDB statements are interrupted (rolling back) and it fails, naming the fix, while the other tables load on. From 95%, when no table holds large values to stop, or the stopped one didn't bring memory back under 90% within half a second, the whole run stops (see [`stop_run`](crate::memory_budget::_helpers::watch::stop_run)). A load reserving from a [`SharedBudget`](crate::memory_budget::models::SharedBudget) gets no thread of its own: the budget's one watchdog reads it with the others.
pub fn start_watchdog(budget: MemoryBudget) -> Arc<MemoryGuard> {
    let guard = new_guard(budget, false);
    let watched = Arc::downgrade(&guard);
    let started = std::thread::Builder::new()
        .name("sqlload-memory".to_owned())
        .spawn(move || watch(&watched));
    if let Err(error) = started {
        tracing::warn!(%error, "the memory watchdog could not start; the load runs without it");
    }
    guard
}

/// Read the memory every interval until the guard is gone. `over` counts the readings since memory reached 95% without coming back under 90%, and `grace` the readings left of the grace after the run stopped (see [`read_once`]).
fn watch(watched: &Weak<MemoryGuard>) {
    let mut counts: (u32, u32) = (0, 0);
    loop {
        std::thread::sleep(WATCH_INTERVAL);
        let Some(guard) = watched.upgrade() else {
            return;
        };
        let held = match process_held(&guard) {
            Ok(held) => held,
            Err(error) => {
                tracing::warn!(%error, "the memory watchdog stopped: it can't read the process's memory");
                return;
            }
        };
        #[cfg(feature = "container-tests")]
        let held = crate::memory_budget::_helpers::watch::forced_trip(&guard).unwrap_or(held);
        let budget = guard.budget.bytes;
        counts = read_once(&[guard], (held, budget), counts);
    }
}
