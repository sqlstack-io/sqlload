//! A memory budget the process's concurrent loads share: the reservations runs take from it, their waits, and its one watchdog.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};

use tokio_util::sync::CancellationToken;

use crate::memory_budget::_helpers::budget_line::limit_text;
use crate::memory_budget::_helpers::plan_budget::{plan_budget, setting_text, share_of};
use crate::memory_budget::_helpers::watch::{held_with, read_once};
use crate::memory_budget::constants::{
    DUCKDB_FOOTPRINT, MIN_DUCKDB_MEMORY_LIMIT, MIN_TABLE_SHARE, RESERVE_CHECK, WATCH_INTERVAL,
};
use crate::memory_budget::models::{
    BudgetOrigin, BudgetRequest, DuckDbShare, MemoryBudget, MemoryGuard, MemoryLimit,
    MemoryReservation, MemorySetting, MemoryWait, MemoryWaitCallback, SharedBudget, SharedPool,
    SharedState,
};
use crate::number_text::main::memory_text::memory_text;
use crate::peak_memory::main::held_bytes::held_bytes;

/// What this process holds now: a [`SharedBudget`]'s overhead.
pub(crate) fn held_now() -> Result<u64, String> {
    held_bytes(None)
}

/// A shared budget of `bytes` (taken of the OS's `limit`, when it was), its overhead measured now by `measure`, and its watchdog started. Fails when past the overhead it leaves less than one table and one DuckDB target's least share.
pub(crate) fn shared_budget(
    (bytes, limit): (u64, Option<MemoryLimit>),
    measure: fn() -> Result<u64, String>,
) -> Result<SharedBudget, String> {
    let overhead = measure()?;
    let source = match limit {
        Some(limit) => format!(
            "the {} shared memory budget ({})",
            memory_text(bytes),
            limit_text(limit)
        ),
        None => format!("the {} shared memory budget", memory_text(bytes)),
    };
    let least = MIN_TABLE_SHARE + MIN_DUCKDB_MEMORY_LIMIT * DUCKDB_FOOTPRINT;
    let left = bytes.saturating_sub(overhead);
    if left < least {
        return Err(format!(
            "{source} leaves {} past the {} SQLLoad holds, under the {} one table and one DuckDB target load in; raise it to at least {}",
            memory_text(left),
            memory_text(overhead),
            memory_text(least),
            setting_text(overhead.saturating_add(least))
        ));
    }
    let pool = Arc::new(SharedPool {
        bytes,
        source,
        state: Mutex::new(SharedState {
            overhead,
            peak_committed: overhead,
            ..SharedState::default()
        }),
        freed: Condvar::new(),
        runs: Mutex::default(),
        measure,
    });
    let watched = Arc::downgrade(&pool);
    let started = std::thread::Builder::new()
        .name("sqlload-shared-memory".to_owned())
        .spawn(move || watch_shared(&watched));
    if let Err(error) = started {
        tracing::warn!(%error, "the shared memory watchdog could not start; the loads run without it");
    }
    Ok(SharedBudget { pool })
}

/// A guard over `budget` with nothing loading yet; `shared` when a shared budget's watchdog reads it.
pub(crate) fn new_guard(budget: MemoryBudget, shared: bool) -> Arc<MemoryGuard> {
    Arc::new(MemoryGuard {
        budget,
        tables: Mutex::default(),
        children: Mutex::default(),
        holding: std::sync::atomic::AtomicBool::new(false),
        released: tokio::sync::Notify::new(),
        peak: std::sync::atomic::AtomicU64::new(0),
        run_stop: Mutex::default(),
        run_stopped: tokio_util::sync::CancellationToken::new(),
        shared,
    })
}

/// Reserve the plan of a run with a DuckDB or MotherDuck target for each of `duckdb` (what it may hold as opened, when SQLLoad can't give it a share; 0 otherwise) and `concurrency` tables at once, at most `cap` (the project's `memory_limit`) when set: its DuckDB shares and its tables' shares as it would plan them alone, against the budget past the overhead (measured again first when every reservation was released since), each target counted at the more of its share and `duckdb`, but no more tables than the `tables` it loads, from what isn't reserved, with fewer tables when they don't all fit, down to one of at least 64 MiB. When not even that fits, wait for runs to release theirs, calling `on_wait` once as the wait starts and once when the run resumes, never while holding the budget's lock; a wait checks `cancel` every [`RESERVE_CHECK`] and gives up, without resuming, once it is cancelled. Fails at once, never waiting, when the run's least plan exceeds the budget past the overhead even with nothing reserved, or its cap; once waiting, an overhead measured again that leaves no room for that least plan doesn't fail the run: it plans against the overhead it started waiting with.
pub(crate) fn reserve(
    shared: &SharedBudget,
    (duckdb, concurrency, tables): (&[u64], usize, usize),
    (cap, on_wait, cancel): (
        Option<u64>,
        Option<&MemoryWaitCallback>,
        Option<&CancellationToken>,
    ),
) -> Result<(MemoryBudget, MemoryReservation), String> {
    let pool = &shared.pool;
    let mut waiting: Option<(std::time::Instant, u64)> = None;
    let mut state = lock(&pool.state);
    loop {
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err("the load stopped waiting for memory from its shared memory budget: it was cancelled".to_owned());
        }
        if state.reserved == 0 && state.stale {
            match (pool.measure)() {
                Ok(overhead) => state.overhead = overhead,
                Err(error) => {
                    tracing::warn!(%error, "the shared memory budget keeps its overhead: the process's memory can't be read")
                }
            }
            state.stale = false;
        }
        let shape = (duckdb, concurrency);
        let (overhead, (mut plan, held)) =
            match (run_plan(pool, state.overhead, shape, cap), waiting) {
                (Ok(planned), _) => (state.overhead, planned),
                (Err(problem), None) => return Err(problem),
                (Err(_), Some((_, started))) => (started, run_plan(pool, started, shape, cap)?),
            };
        plan.tables_at_once = plan.tables_at_once.min(tables.max(1));
        let free = pool
            .bytes
            .saturating_sub(overhead)
            .saturating_sub(state.reserved);
        if let Some(budget) = fitted(plan, (held, free)) {
            let bytes = held.saturating_add(budget.table_share * budget.tables_at_once as u64);
            let budget = MemoryBudget {
                origin: BudgetOrigin::Shared {
                    cap,
                    reserved: bytes,
                },
                ..budget
            };
            state.reserved = state.reserved.saturating_add(bytes);
            state.peak_reserved = state.peak_reserved.max(state.reserved);
            state.peak_committed = (state.peak_committed).max(state.overhead + state.reserved);
            drop(state);
            let reservation = MemoryReservation {
                shared: shared.clone(),
                bytes,
            };
            if let (Some((started, _)), Some(on_wait)) = (waiting, on_wait) {
                (on_wait.0)(MemoryWait::Resumed {
                    waited: started.elapsed(),
                });
            }
            return Ok((budget, reservation));
        }
        if waiting.is_none() {
            waiting = Some((std::time::Instant::now(), state.overhead));
            drop(state);
            if let Some(on_wait) = on_wait {
                (on_wait.0)(MemoryWait::Waiting {
                    needed: held.saturating_add(MIN_TABLE_SHARE),
                    free,
                });
            }
            state = lock(&pool.state);
            continue;
        }
        state = pool
            .freed
            .wait_timeout(state, RESERVE_CHECK)
            .unwrap_or_else(PoisonError::into_inner)
            .0;
    }
}

/// The cap a run reserving from a shared budget takes from `set`, where its own budget came from: the project's `memory_limit` caps it (`off` doesn't); `--memory-limit` fails, as it would set the run's budget apart from the shared one.
pub(crate) fn shared_cap(
    set: Option<(MemorySetting, BudgetOrigin)>,
) -> Result<Option<u64>, String> {
    match set {
        Some((_, BudgetOrigin::Flag)) => Err("--memory-limit and a shared memory budget both set this load's budget; set only one: the shared budget keeps the process's loads within it together, and the project's memory_limit caps the load's part of it".to_owned()),
        Some((MemorySetting::Limit(bytes), _)) => Ok(Some(bytes)),
        Some((MemorySetting::Off, _)) | None => Ok(None),
    }
}

/// Why a run with `set` (where its `memory_limit` or `--memory-limit` came from, when set) and a DuckDB or MotherDuck target for each of `duckdb` (the most it may hold as opened, 0 when not opened yet) can never reserve from `shared`: `--memory-limit` conflicts with it, or the run's least plan (one table, and each target at the more of its least share and what it opened with) exceeds the budget past the overhead even with nothing reserved, or the project's `memory_limit`. `None` when it can, once memory is free.
pub(crate) fn shared_problem(
    shared: &SharedBudget,
    set: Option<(MemorySetting, BudgetOrigin)>,
    duckdb: &[u64],
) -> Option<String> {
    let cap = match shared_cap(set) {
        Ok(cap) => cap,
        Err(problem) => return Some(problem),
    };
    let overhead = lock(&shared.pool.state).overhead;
    run_plan(&shared.pool, overhead, (duckdb, 1), cap).err()
}

/// The plan of a run alone under `pool` past `overhead`, within `cap` when set, with a DuckDB or MotherDuck target for each of `duckdb` (the most it may hold as opened), and what its targets hold (see [`duckdb_held`]), the tables sharing the rest. Fails, naming the budget's source and the `memory_limit` it needs, when the targets at their least and one table don't fit, and naming both when they don't fit `cap`.
fn run_plan(
    pool: &SharedPool,
    overhead: u64,
    (duckdb, concurrency): (&[u64], usize),
    cap: Option<u64>,
) -> Result<(MemoryBudget, u64), String> {
    let least_share = MIN_DUCKDB_MEMORY_LIMIT * DUCKDB_FOOTPRINT;
    let least_duckdb: u64 = duckdb.iter().map(|opened| (*opened).max(least_share)).sum();
    let least = MIN_TABLE_SHARE.saturating_add(least_duckdb);
    let targets = match (
        duckdb.len(),
        duckdb.iter().any(|opened| *opened > least_share),
    ) {
        (0, _) => String::new(),
        (_, true) => format!(
            " and its DuckDB targets' {} (the more of each one's least {} and what it opened with)",
            memory_text(least_duckdb),
            memory_text(least_share)
        ),
        (1, false) => format!(" and its DuckDB target's {}", memory_text(least_share)),
        (targets, false) => format!(
            " and its {targets} DuckDB targets' {} each",
            memory_text(least_share)
        ),
    };
    if overhead.saturating_add(least) > pool.bytes {
        return Err(format!(
            "{} can't hold this load even alone: past the {} SQLLoad holds, it needs at the least one table's {}{targets}; raise the shared memory budget to at least {}",
            pool.source,
            memory_text(overhead),
            memory_text(MIN_TABLE_SHARE),
            setting_text(overhead.saturating_add(least))
        ));
    }
    if let Some(cap) = cap.filter(|cap| *cap < least) {
        return Err(format!(
            "the project's {} memory_limit caps this load's part of {} under the {} it needs at the least: one table's {}{targets}; raise memory_limit to at least {}",
            memory_text(cap),
            pool.source,
            memory_text(least),
            memory_text(MIN_TABLE_SHARE),
            setting_text(least)
        ));
    }
    let room = (pool.bytes - overhead).min(cap.unwrap_or(u64::MAX));
    let request = BudgetRequest {
        set: Some((overhead + room, BudgetOrigin::Shared { cap, reserved: 0 })),
        limit: None,
        overhead,
        duckdb: duckdb.len(),
        concurrency,
        cores: cores(),
    };
    let plan = plan_budget(&request)?.ok_or_else(|| format!("{} has no plan", pool.source))?;
    let (share, held) = duckdb_held(plan.duckdb, duckdb, (room - MIN_TABLE_SHARE, request.cores));
    let tables = room - held;
    let tables_at_once = plan
        .tables_at_once
        .min(usize::try_from(tables / MIN_TABLE_SHARE).unwrap_or(usize::MAX))
        .max(1);
    let plan = MemoryBudget {
        bytes: pool.bytes,
        duckdb: share,
        table_share: tables / tables_at_once as u64,
        tables_at_once,
        ..plan
    };
    Ok((plan, held))
}

/// The share each DuckDB target SQLLoad gives one (those of `opened` at 0) takes, and what all of them hold, within `room` on a machine of `cores`: each target at the more of `share` and what it opened with, when that fits; else the targets opened under a limit SQLLoad can't change each at the more of what they opened with and their least share, and those it gives one splitting what they leave, at most `share` and never under their least (which the run's least plan checked fits), so the share SQLLoad sets on them is the share counted.
fn duckdb_held(
    share: Option<DuckDbShare>,
    opened: &[u64],
    (room, cores): (u64, u64),
) -> (Option<DuckDbShare>, u64) {
    let Some(share) = share else {
        return (None, 0);
    };
    let full: u64 = opened.iter().map(|opened| (*opened).max(share.bytes)).sum();
    if full <= room {
        return (Some(share), full);
    }
    let least_share = MIN_DUCKDB_MEMORY_LIMIT * DUCKDB_FOOTPRINT;
    let fixed: u64 = (opened.iter())
        .filter(|opened| **opened > 0)
        .map(|opened| (*opened).max(least_share))
        .sum();
    let settable = opened.iter().filter(|opened| **opened == 0).count() as u64;
    let each = (room.saturating_sub(fixed) / settable.max(1)).clamp(least_share, share.bytes);
    (Some(share_of(each, cores)), fixed + each * settable)
}

/// `plan` cut to `free` bytes past what its DuckDB targets hold (`held`): all its tables when they fit, else as many as fit at its share, else one table of what is left, when at least 64 MiB; `None` when not even that fits.
fn fitted(plan: MemoryBudget, (held, free): (u64, u64)) -> Option<MemoryBudget> {
    let tables = free.checked_sub(held)?;
    if tables < MIN_TABLE_SHARE {
        return None;
    }
    let fitting = usize::try_from(tables / plan.table_share.max(1)).unwrap_or(usize::MAX);
    Some(match fitting.min(plan.tables_at_once) {
        0 => MemoryBudget {
            table_share: tables,
            tables_at_once: 1,
            ..plan
        },
        tables_at_once => MemoryBudget {
            tables_at_once,
            ..plan
        },
    })
}

/// The machine's cores.
fn cores() -> u64 {
    std::thread::available_parallelism().map_or(1, |cores| cores.get() as u64)
}

/// `mutex` locked, even after a thread holding it panicked.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A shared budget's watchdog: every interval until the budget is gone, what the process and every reserving load's bridges hold, against the budget, read for all the loads together (see [`read_once`]). `over` counts the readings since memory reached 95% without coming back under 90%, and `grace` the readings left of the grace after a load stopped, during which the next load doesn't stop even when the stopped one has no table left to bring memory down. A reading that fails warns once, until one works again, and the watchdog reads on.
fn watch_shared(watched: &Weak<SharedPool>) {
    let mut counts: (u32, u32) = (0, 0);
    let mut unreadable = false;
    loop {
        std::thread::sleep(WATCH_INTERVAL);
        let Some(pool) = watched.upgrade() else {
            return;
        };
        let guards: Vec<Arc<MemoryGuard>> = {
            let mut runs = lock(&pool.runs);
            runs.retain(|run| run.strong_count() > 0);
            runs.iter().filter_map(Weak::upgrade).collect()
        };
        if guards.is_empty() {
            counts = (0, 0);
            continue;
        }
        let mut children: Vec<u32> = guards
            .iter()
            .flat_map(|guard| lock(&guard.children).clone())
            .collect();
        children.sort_unstable();
        children.dedup();
        let held = match held_with(&children) {
            Ok(held) => {
                unreadable = false;
                held
            }
            Err(error) => {
                if !unreadable {
                    tracing::warn!(%error, "the shared memory watchdog can't read the process's memory; it tries again at each reading");
                }
                unreadable = true;
                continue;
            }
        };
        #[cfg(feature = "container-tests")]
        let held = guards
            .iter()
            .find_map(|guard| crate::memory_budget::_helpers::watch::forced_trip(guard))
            .unwrap_or(held);
        counts = read_once(&guards, (held, pool.bytes), counts);
    }
}
