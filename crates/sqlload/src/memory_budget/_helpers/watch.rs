//! The table the running task loads, for the code loading it to report what it holds and to learn whether to hold back; and the watchdog's readings and stops.

use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use crate::memory_budget::constants::{
    HOLD_PERCENT, RUN_STOP_GRACE, RUN_STOP_PERCENT, STOP_PERCENT,
};
use crate::memory_budget::models::{BudgetOrigin, MemoryGuard};
use crate::number_text::main::memory_text::memory_text;
use crate::peak_memory::main::held_bytes::held_bytes;

/// Set once the watchdog stopped the whole run, for the command to exit once it has reported.
pub(crate) static RUN_STOPPED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

tokio::task_local! {
    /// The table this task loads, with its run's guard; unset outside a watched load.
    pub(crate) static TABLE_WATCH: crate::memory_budget::models::WatchedTable;
}

/// In a test build, 92% of the budget while the table `SQLLOAD_TEST_WATCH_TRIP` names holds rows, so a test trips the watchdog's table stop on it, short of the run stop at 95%.
#[cfg(feature = "container-tests")]
pub(crate) fn forced_trip(guard: &MemoryGuard) -> Option<u64> {
    let Ok(named) = std::env::var("SQLLOAD_TEST_WATCH_TRIP") else {
        return None;
    };
    let holding = guard
        .tables
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .any(|table| table.name.ends_with(&named) && table.held.load(Ordering::Relaxed) > 0);
    holding.then(|| guard.budget.bytes / 100 * 92)
}

/// What the process and its bridges hold now.
pub(crate) fn process_held(guard: &MemoryGuard) -> Result<u64, String> {
    let children = guard
        .children
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    held_with(&children)
}

/// What the process and the helper processes `children` hold now.
pub(crate) fn held_with(children: &[u32]) -> Result<u64, String> {
    let mut held = held_bytes(None)?;
    for child in children {
        held = held.saturating_add(held_bytes(Some(*child)).unwrap_or_default());
    }
    Ok(held)
}

/// One reading of `held` bytes against `budget`, for the loads `guards` watch together (one, or every load sharing a [`SharedBudget`](crate::memory_budget::models::SharedBudget)), with `over` readings since memory reached 95% without coming back under 90%, and `grace` readings left of the grace after a load stopped: from 80% no table starts in any of them, from 90% the table holding the most large values across them stops, and from 95% (see [`run_stop_due`]) one load stops (see [`run_to_stop`]). Returns the counts after this reading: once a load stops, `over` is 0 and the next [`RUN_STOP_GRACE`] readings count as a table stopping, as the stopped load's memory comes down, so the next load stops only after the grace again, whether or not the stopped one still has tables.
pub(crate) fn read_once(
    guards: &[Arc<MemoryGuard>],
    (held, budget): (u64, u64),
    (over, grace): (u32, u32),
) -> (u32, u32) {
    let percent = u128::from(held) * 100 / u128::from(budget.max(1));
    let holding = percent >= u128::from(HOLD_PERCENT);
    for guard in guards {
        guard.peak.fetch_max(held, Ordering::Relaxed);
        if guard.holding.swap(holding, Ordering::Relaxed) && !holding {
            guard.released.notify_waiters();
        }
    }
    let stopping =
        (percent >= u128::from(STOP_PERCENT) && stop_largest(guards, (held, budget))) || grace > 0;
    let (over, stops) = run_stop_due(percent, over, stopping);
    match stops.then(|| run_to_stop(guards)).flatten() {
        Some((owner, picked)) => {
            stop_run(owner, (held, budget), (stopping, picked));
            (0, RUN_STOP_GRACE)
        }
        None => (over, grace.saturating_sub(1)),
    }
}

/// The load a run stop stops among `guards`, skipping those stopped already, and why it was picked: the one owning a table stopping, else the one owning the table holding the most, else the one whose reservation from its shared budget holds the most.
fn run_to_stop(guards: &[Arc<MemoryGuard>]) -> Option<(&MemoryGuard, &'static str)> {
    let holds = |guard: &MemoryGuard| {
        let tables = guard.tables.lock().unwrap_or_else(PoisonError::into_inner);
        let stopping = tables.iter().any(|table| {
            table
                .tripped
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some()
        });
        let most = tables
            .iter()
            .map(|table| table.held.load(Ordering::Relaxed))
            .max()
            .unwrap_or_default();
        let reserved = match guard.budget.origin {
            BudgetOrigin::Shared { reserved, .. } => reserved,
            _ => 0,
        };
        (stopping, most, reserved)
    };
    let (guard, (stopping, most, _)) = guards
        .iter()
        .filter(|guard| {
            guard
                .run_stop
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_none()
        })
        .map(|guard| (guard, holds(guard)))
        .max_by_key(|(_, holds)| *holds)?;
    let picked = match (stopping, most) {
        (true, _) => "the load owning the table stopping",
        (false, 0) => "the load whose reservation holds the most",
        (false, _) => "the load whose table holds the most",
    };
    Some((guard.as_ref(), picked))
}

/// Stop the table holding the most large values in memory across the loads `guards` watch, unless one stopped already is still ending: say why, and interrupt its statements. A table holding none is never stopped, since stopping it frees nothing the budget counts on. Returns whether a table is stopping, so whether memory may still come down.
pub(crate) fn stop_largest(guards: &[Arc<MemoryGuard>], (held, budget): (u64, u64)) -> bool {
    let locked: Vec<_> = guards
        .iter()
        .map(|guard| guard.tables.lock().unwrap_or_else(PoisonError::into_inner))
        .collect();
    let tables = || locked.iter().flat_map(|tables| tables.iter());
    let stopping = tables().any(|table| {
        table
            .tripped
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    });
    if stopping {
        return true;
    }
    let Some(largest) = tables()
        .filter(|table| table.held.load(Ordering::Relaxed) > 0)
        .max_by_key(|table| table.held.load(Ordering::Relaxed))
    else {
        return false;
    };
    let percent = u128::from(held) * 100 / u128::from(budget.max(1));
    let shared = guards.iter().any(|guard| guard.shared);
    let (load, raise) = budget_names(shared, (held, budget));
    *largest
        .tripped
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(format!(
        "{} stopped: {load} ({percent}%); from {STOP_PERCENT}% the table holding the most large values in memory stops, here this one with {}; {raise}, or lower batch_size",
        largest.name,
        memory_text(largest.held.load(Ordering::Relaxed))
    ));
    for interrupt in largest
        .interrupts
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
    {
        let _ = interrupt.send(());
    }
    true
}

/// Who held `held` of `budget`, and the fix to name: the load and its `memory_limit`, or, for loads sharing a budget, all of them and the shared budget.
fn budget_names(shared: bool, (held, budget): (u64, u64)) -> (String, &'static str) {
    match shared {
        true => (
            format!(
                "the loads sharing the {} shared memory budget held {} of it",
                memory_text(budget),
                memory_text(held)
            ),
            "raise the shared memory budget",
        ),
        false => (
            format!(
                "the load held {} of its {} memory budget",
                memory_text(held),
                memory_text(budget)
            ),
            "raise memory_limit",
        ),
    }
}

/// At a reading of `percent` of the budget, with `over` readings since memory reached 95% without coming back under 90%, and `stopping` when a table stopped at 90% is still ending: the count after this reading, and whether the run stops. It stops at 95% when no table is stopping, or one has been for more than [`RUN_STOP_GRACE`] readings without memory falling under 90%.
pub(crate) fn run_stop_due(percent: u128, over: u32, stopping: bool) -> (u32, bool) {
    let past_run_stop = percent >= u128::from(RUN_STOP_PERCENT);
    let over = match percent >= u128::from(STOP_PERCENT) && (past_run_stop || over > 0) {
        true => over.saturating_add(1),
        false => 0,
    };
    (over, past_run_stop && (!stopping || over > RUN_STOP_GRACE))
}

/// Stop the whole run, once: say why (`held` of `budget`, whether a table stopped at 90% is still `stopping`, and, under a shared budget, why this load was `picked`), mark every table stopped so none writes or commits again, interrupt their statements (rolling them back), and wake the queue, which fails the tables running and starts no other; the command then reports and exits, so a table busy in its source (a Python function building a list) doesn't hold the run. A MotherDuck bridge ends with the process, rolling back what it had open.
pub(crate) fn stop_run(
    guard: &MemoryGuard,
    (held, budget): (u64, u64),
    (stopping, picked): (bool, &str),
) {
    let mut reason = guard
        .run_stop
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if reason.is_some() {
        return;
    }
    let percent = u128::from(held) * 100 / u128::from(budget.max(1));
    let why = match stopping {
        true => format!(
            "the table stopped at {STOP_PERCENT}% didn't bring it back under {STOP_PERCENT}%"
        ),
        false => "no table held large values to stop".to_owned(),
    };
    let text = match guard.shared {
        true => format!(
            "stopped: the loads sharing the {} shared memory budget held {} of it ({percent}%), and from {RUN_STOP_PERCENT}% one of them stops, here this one, {picked}, as {why}; raise the shared memory budget, or lower concurrency",
            memory_text(budget),
            memory_text(held)
        ),
        false => format!(
            "stopped: the run held {} of its {} memory budget ({percent}%), and from {RUN_STOP_PERCENT}% it stops as {why}; raise memory_limit, or lower concurrency",
            memory_text(held),
            memory_text(budget)
        ),
    };
    *reason = Some(text.clone());
    drop(reason);
    if !guard.shared {
        RUN_STOPPED.store(true, Ordering::Relaxed);
    }
    let tables = guard.tables.lock().unwrap_or_else(PoisonError::into_inner);
    for table in tables.iter() {
        table
            .tripped
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert_with(|| text.clone());
        let interrupts = table
            .interrupts
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for interrupt in interrupts.iter() {
            let _ = interrupt.send(());
        }
    }
    drop(tables);
    guard.run_stopped.cancel();
}
