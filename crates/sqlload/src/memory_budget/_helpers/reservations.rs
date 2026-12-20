//! A memory budget the process's concurrent loads share: the reservations runs take from it, their waits, and its one watchdog.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};

use crate::memory_budget::_helpers::budget_line::{limit_text, reserved_bytes};
use crate::memory_budget::_helpers::plan_budget::{least_budget, plan_budget, setting_text};
use crate::memory_budget::_helpers::watch::{held_with, read_once};
use crate::memory_budget::constants::{
    DUCKDB_FOOTPRINT, MIN_DUCKDB_MEMORY_LIMIT, MIN_TABLE_SHARE, WATCH_INTERVAL,
};
use crate::memory_budget::models::{
    BudgetOrigin, BudgetRequest, MemoryBudget, MemoryGuard, MemoryLimit, MemoryReservation,
    MemoryWait, MemoryWaitCallback, SharedBudget, SharedPool, SharedState,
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

/// Reserve the plan of a run with `duckdb` DuckDB or MotherDuck targets and `concurrency` tables at once: its DuckDB shares and its tables' shares as it would plan them alone, against the budget past the overhead (measured again first when every reservation was released since), but no more tables than the `tables` it loads, from what isn't reserved, with fewer tables when they don't all fit, down to one of at least 64 MiB. When not even that fits, wait for runs to release theirs, calling `on_wait` once as the wait starts and once when the run resumes, never while holding the budget's lock. Fails at once, never waiting, when the run's least plan exceeds the budget past the overhead even with nothing reserved.
pub(crate) fn reserve(
    shared: &SharedBudget,
    (duckdb, concurrency, tables): (usize, usize, usize),
    on_wait: Option<&MemoryWaitCallback>,
) -> Result<(MemoryBudget, MemoryReservation), String> {
    let pool = &shared.pool;
    let mut waiting: Option<std::time::Instant> = None;
    let mut state = lock(&pool.state);
    loop {
        if state.reserved == 0 && state.stale {
            match (pool.measure)() {
                Ok(overhead) => state.overhead = overhead,
                Err(error) => {
                    tracing::warn!(%error, "the shared memory budget keeps its overhead: the process's memory can't be read")
                }
            }
            state.stale = false;
        }
        let mut plan = run_plan(pool, state.overhead, (duckdb, concurrency))?;
        plan.tables_at_once = plan.tables_at_once.min(tables.max(1));
        let free = pool
            .bytes
            .saturating_sub(state.overhead)
            .saturating_sub(state.reserved);
        if let Some(budget) = fitted(plan, free) {
            let bytes = reserved_bytes(&budget);
            state.reserved = state.reserved.saturating_add(bytes);
            state.peak_reserved = state.peak_reserved.max(state.reserved);
            state.peak_committed = (state.peak_committed).max(state.overhead + state.reserved);
            drop(state);
            let reservation = MemoryReservation {
                shared: shared.clone(),
                bytes,
            };
            if let (Some(started), Some(on_wait)) = (waiting, on_wait) {
                (on_wait.0)(MemoryWait::Resumed {
                    waited: started.elapsed(),
                });
            }
            return Ok((budget, reservation));
        }
        if waiting.is_none() {
            waiting = Some(std::time::Instant::now());
            drop(state);
            if let Some(on_wait) = on_wait {
                (on_wait.0)(MemoryWait::Waiting {
                    needed: duckdb_bytes(&plan).saturating_add(MIN_TABLE_SHARE),
                    free,
                });
            }
            state = lock(&pool.state);
            continue;
        }
        state = pool
            .freed
            .wait(state)
            .unwrap_or_else(PoisonError::into_inner);
    }
}

/// Why a run with `set` (where its `memory_limit` or `--memory-limit` came from, when set) and `duckdb` DuckDB or MotherDuck targets can never reserve from `shared`: the setting conflicts with it, or the run's least plan (its DuckDB targets at their least shares and one table) exceeds the budget past the overhead even with nothing reserved. `None` when it can, once memory is free.
pub(crate) fn shared_problem(
    shared: &SharedBudget,
    set: Option<BudgetOrigin>,
    duckdb: usize,
) -> Option<String> {
    if let Some(origin) = set {
        return Some(conflict(origin));
    }
    let overhead = lock(&shared.pool.state).overhead;
    run_plan(&shared.pool, overhead, (duckdb, 1)).err()
}

/// The plan of a run alone under `pool` past `overhead`; fails, naming the budget's source and the `memory_limit` it needs, when its DuckDB targets at their least shares and one table don't fit.
fn run_plan(
    pool: &SharedPool,
    overhead: u64,
    (duckdb, concurrency): (usize, usize),
) -> Result<MemoryBudget, String> {
    let least = least_budget(overhead, duckdb);
    if least > pool.bytes {
        let targets = match duckdb {
            0 => String::new(),
            1 => format!(
                " and its DuckDB target's {}",
                memory_text(MIN_DUCKDB_MEMORY_LIMIT * DUCKDB_FOOTPRINT)
            ),
            targets => format!(
                " and its {targets} DuckDB targets' {} each",
                memory_text(MIN_DUCKDB_MEMORY_LIMIT * DUCKDB_FOOTPRINT)
            ),
        };
        return Err(format!(
            "{} can't hold this load even alone: past the {} SQLLoad holds, it needs at the least one table's {}{targets}; raise memory_limit to at least {}",
            pool.source,
            memory_text(overhead),
            memory_text(MIN_TABLE_SHARE),
            setting_text(least)
        ));
    }
    let request = BudgetRequest {
        set: Some((pool.bytes, BudgetOrigin::Shared)),
        limit: None,
        overhead,
        duckdb,
        concurrency,
        cores: cores(),
    };
    plan_budget(&request)?.ok_or_else(|| format!("{} has no plan", pool.source))
}

/// `plan` cut to `free` bytes: all its tables when they fit, else as many as fit at its share, else one table of what its DuckDB shares leave, when at least 64 MiB; `None` when not even that fits.
fn fitted(plan: MemoryBudget, free: u64) -> Option<MemoryBudget> {
    let tables = free.checked_sub(duckdb_bytes(&plan))?;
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

/// All the DuckDB and MotherDuck targets of `plan` hold.
fn duckdb_bytes(plan: &MemoryBudget) -> u64 {
    plan.duckdb.map_or(0, |share| {
        share.bytes.saturating_mul(plan.duckdb_targets as u64)
    })
}

/// Why a run setting its own budget (`origin`) can't reserve from a shared one.
pub(crate) fn conflict(origin: BudgetOrigin) -> String {
    let setting = match origin {
        BudgetOrigin::Flag => "--memory-limit",
        BudgetOrigin::Setting | BudgetOrigin::Detected | BudgetOrigin::Shared => "memory_limit",
    };
    format!(
        "{setting} and a shared memory budget both set this load's budget; set only one: the shared budget keeps the process's loads within it together"
    )
}

/// The machine's cores.
fn cores() -> u64 {
    std::thread::available_parallelism().map_or(1, |cores| cores.get() as u64)
}

/// `mutex` locked, even after a thread holding it panicked.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A shared budget's watchdog: every interval until the budget is gone, what the process and every reserving load's bridges hold, against the budget, read for all the loads together (see [`read_once`]). `over` counts the readings since memory reached 95% without coming back under 90%.
fn watch_shared(watched: &Weak<SharedPool>) {
    let mut over: u32 = 0;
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
            over = 0;
            continue;
        }
        let mut children: Vec<u32> = guards
            .iter()
            .flat_map(|guard| lock(&guard.children).clone())
            .collect();
        children.sort_unstable();
        children.dedup();
        let held = match held_with(&children) {
            Ok(held) => held,
            Err(error) => {
                tracing::warn!(%error, "the shared memory watchdog stopped: it can't read the process's memory");
                return;
            }
        };
        #[cfg(feature = "container-tests")]
        let held = guards
            .iter()
            .find_map(|guard| crate::memory_budget::_helpers::watch::forced_trip(guard))
            .unwrap_or(held);
        over = read_once(&guards, (held, pool.bytes), over);
    }
}
