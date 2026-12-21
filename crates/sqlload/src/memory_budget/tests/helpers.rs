use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::sync::{Arc, Barrier, Mutex, PoisonError};
use std::time::Duration;

use crate::memory_budget::_helpers::reservations::{
    new_guard, reserve, shared_budget, shared_problem,
};
use crate::memory_budget::_helpers::watch::read_once;
use crate::memory_budget::constants::{
    DUCKDB_FOOTPRINT, LIMIT_SHARE_PERCENT, MACHINE_SHARE_PERCENT,
};
use crate::memory_budget::main::default_budget::default_budget;
use crate::memory_budget::main::reserve_memory::reserve_memory;
use crate::memory_budget::models::{
    BudgetOrigin, LimitOrigin, MemoryBudget, MemoryGuard, MemoryLimit, MemoryReservation,
    MemorySetting, MemoryWait, MemoryWaitCallback, SharedBudget, TableWatch,
};
use crate::memory_budget::tests::test_types::{
    CallbackSnapshotTestCase, CappedTestCase, ConflictTestCase, DefaultBudgets, GraceWatchTestCase,
    ImpossibleTestCase, ReleaseTestCase, RemeasureTestCase, ReserveTestCase, SettableShareTestCase,
    SharedWatchTestCase, StepsTestCase, WaitTestCase,
};

pub(crate) const MIB: u64 = 1024 * 1024;

pub(crate) const GIB: u64 = 1024 * MIB;

/// Long enough that only a broken wait reaches it: a run that should reserve, say it waits, or load, has done so long before.
pub(crate) const STUCK: Duration = Duration::from_secs(60);

/// The overhead [`counted_overhead`] reads, and how many times it was read.
static OVERHEAD: AtomicU64 = AtomicU64::new(0);
static MEASURED: AtomicUsize = AtomicUsize::new(0);

/// Held while a case's steps use [`OVERHEAD`] and [`MEASURED`].
static STEPS: Mutex<()> = Mutex::new(());

/// An overhead of nothing.
fn no_overhead() -> Result<u64, String> {
    Ok(0)
}

/// The overhead [`OVERHEAD`] holds, counted in [`MEASURED`].
fn counted_overhead() -> Result<u64, String> {
    MEASURED.fetch_add(1, Ordering::SeqCst);
    Ok(OVERHEAD.load(Ordering::SeqCst))
}

/// A shared budget of 1 GiB with no overhead.
fn plain_budget() -> SharedBudget {
    shared_budget((GIB, None), no_overhead).expect("a shared budget")
}

/// A reservation from `shared` of a run with this many DuckDB targets, none opened yet, this concurrency and these tables, calling `on_wait` as it waits.
fn reserve_run(
    shared: &SharedBudget,
    (duckdb, concurrency, tables): (usize, usize, usize),
    on_wait: Option<&MemoryWaitCallback>,
) -> Result<(MemoryBudget, MemoryReservation), String> {
    let unopened = vec![0; duckdb];
    reserve(
        shared,
        (&unopened, concurrency, tables),
        (None, on_wait, None),
    )
}

/// A reservation from `shared` of a run with these DuckDB targets, concurrency and tables, which must not wait.
fn reserved(
    shared: &SharedBudget,
    run: (usize, usize, usize),
) -> (MemoryBudget, MemoryReservation) {
    reserve_run(shared, run, None).expect("a reservation")
}

/// Each table's share, how many load at once and what a run reserves, or why it can't.
type Reserved = Result<(u64, usize, u64), String>;

/// The plan the case's run reserves alone from its shared budget with no overhead (each table's share, how many load at once, and what it reserves), or why it can't, and why plan says it can't.
pub(crate) fn capped_plan(test_case: &CappedTestCase) -> (Reserved, Option<String>) {
    let shared = shared_budget((test_case.budget, None), no_overhead).expect("a shared budget");
    let (concurrency, tables) = test_case.run;
    let reserved = reserve(
        &shared,
        (test_case.opened, concurrency, tables),
        (test_case.cap, None, None),
    )
    .map(|(plan, held)| (plan.table_share, plan.tables_at_once, held.bytes));
    let set = (test_case.cap).map(|cap| (MemorySetting::Limit(cap), BudgetOrigin::Setting));
    let planned = shared_problem(&shared, set, test_case.opened);
    (reserved, planned)
}

/// A callback sending each wait it hears to the returned receiver.
fn heard() -> (MemoryWaitCallback, Receiver<MemoryWait>) {
    let (sender, receiver) = channel();
    let sender = Mutex::new(sender);
    let callback = MemoryWaitCallback(Arc::new(move |wait| {
        let _ = sender
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .send(wait);
    }));
    (callback, receiver)
}

/// A wait as heard, without how long it took: `Waiting { needed: 67108864, free: 0 }`, `Resumed`.
pub(crate) fn wait_text(wait: Result<MemoryWait, RecvTimeoutError>) -> String {
    wait.map_or_else(
        |error| format!("nothing heard: {error}"),
        |wait| {
            let text = format!("{wait:?}");
            text.split_once(" { waited")
                .map_or(text.clone(), |(name, _)| name.to_owned())
        },
    )
}

/// The plan and reservation of the case's run, after the runs before it reserved, and what is reserved then in all.
pub(crate) fn reserved_plan(test_case: &ReserveTestCase) -> ((u64, usize, u64), u64) {
    let shared = plain_budget();
    let _before: Vec<_> = (test_case.before.iter())
        .map(|run| reserved(&shared, *run))
        .collect();
    let (plan, reservation) = reserved(&shared, test_case.run);
    let total = shared.snapshot().reserved;
    (
        (plan.table_share, plan.tables_at_once, reservation.bytes),
        total,
    )
}

/// What happens as the case's second run reserves while a first holds the whole budget, and after the first releases.
pub(crate) fn wait_trace(test_case: &WaitTestCase) -> Vec<String> {
    let shared = plain_budget();
    let (_, first) = reserved(&shared, (0, 1, 1));
    let (callback, waits) = heard();
    let (sender, reservations) = channel();
    let second = {
        let (shared, run) = (shared.clone(), test_case.second);
        std::thread::spawn(move || {
            let reservation = reserve_run(&shared, run, Some(&callback));
            let _ = sender.send(
                reservation.map(|(plan, held)| (plan.table_share, plan.tables_at_once, held)),
            );
        })
    };
    let mut trace = vec![wait_text(waits.recv_timeout(STUCK))];
    trace.push(format!(
        "reserved while the first holds: {}",
        reservations.try_recv().is_ok()
    ));
    drop(first);
    trace.push("the first released".to_owned());
    trace.push(wait_text(waits.recv_timeout(STUCK)));
    let got = reservations.recv_timeout(STUCK);
    trace.push(format!(
        "the second reserved {:?}",
        got.as_ref().map(|reserved| reserved
            .as_ref()
            .map(|(share, tables, held)| (share, tables, held.bytes)))
    ));
    let _ = second.join();
    trace.push(format!("heard more: {}", waits.try_recv().is_ok()));
    drop(got);
    trace.push(format!(
        "reserved at the end: {}",
        shared.snapshot().reserved
    ));
    trace
}

/// What happens as a run holding the whole budget ends by the case's `end` while a second run waits for it.
pub(crate) fn release_trace(test_case: &ReleaseTestCase) -> Vec<String> {
    let shared = plain_budget();
    let (holding, held) = channel();
    let go = Arc::new(Barrier::new(2));
    let holder = {
        let (shared, go, end) = (shared.clone(), go.clone(), test_case.end);
        std::thread::spawn(move || {
            let (_plan, _reservation) = reserve_run(&shared, (0, 1, 1), None)?;
            let _ = holding.send(());
            go.wait();
            end()
        })
    };
    let mut trace = vec![format!(
        "the holder reserved: {:?}",
        held.recv_timeout(STUCK)
    )];
    let (callback, waits) = heard();
    let waiting = {
        let shared = shared.clone();
        std::thread::spawn(move || {
            reserve_run(&shared, (0, 1, 1), Some(&callback)).map(|(_, held)| held.bytes)
        })
    };
    trace.push(wait_text(waits.recv_timeout(STUCK)));
    go.wait();
    trace.push(format!(
        "the holder ended: {:?}",
        holder.join().map_err(|_| "panicked")
    ));
    trace.push(wait_text(waits.recv_timeout(STUCK)));
    trace.push(format!(
        "the waiting run reserved {:?}",
        waiting.join().map_err(|_| "panicked")
    ));
    trace.push(format!(
        "reserved at the end: {}",
        shared.snapshot().reserved
    ));
    trace
}

/// A run's end: an error it returns.
pub(crate) fn fails() -> Result<(), String> {
    Err("the load failed".to_owned())
}

/// A run's end: a panic.
pub(crate) fn panics() -> Result<(), String> {
    panic!("the load panicked")
}

/// How the case's run, which can never fit, ends (or that it gave no answer in time), whether it said it waits, and why plan says it can't reserve.
pub(crate) fn impossible_run(
    test_case: &ImpossibleTestCase,
) -> ((Result<(), String>, bool), Option<String>) {
    let shared = plain_budget();
    let _others: Vec<_> = (0..test_case.others)
        .map(|_| reserved(&shared, (0, 1, 1)))
        .collect();
    let (callback, waits) = heard();
    let (sender, answers) = channel();
    let run = {
        let (shared, duckdb) = (shared.clone(), test_case.duckdb);
        std::thread::spawn(move || {
            let _ = sender.send(reserve_run(&shared, (duckdb, 4, 4), Some(&callback)).map(|_| ()));
        })
    };
    let answer =
        (answers.recv_timeout(STUCK)).unwrap_or_else(|error| Err(format!("no answer: {error}")));
    let _ = run.join();
    let waited = waits.try_recv().is_ok();
    let planned = shared_problem(&shared, None, &vec![0; test_case.duckdb]);
    ((answer, waited), planned)
}

/// The case's run's memory as reserved: why its plan fails, its memory line, and what is reserved while it holds it; and why plan says it can't reserve.
pub(crate) fn conflicting_memory(
    test_case: &ConflictTestCase,
) -> ((Option<String>, Option<String>, u64), Option<String>) {
    let shared = plain_budget();
    let memory = reserve_memory(&shared, test_case.set, (&[], 4, 4), (None, None));
    let reserved = shared.snapshot().reserved;
    let planned = shared_problem(&shared, test_case.set, &[]);
    ((memory.problem, memory.line, reserved), planned)
}

/// After each of the case's steps on a shared budget of 1 GiB past 100 MiB: how many times its overhead was measured, and its snapshot's overhead, reserved, peak reserved and peak committed.
pub(crate) fn step_readings(test_case: &StepsTestCase) -> Vec<(usize, u64, u64, u64, u64)> {
    let _steps = STEPS.lock().unwrap_or_else(PoisonError::into_inner);
    MEASURED.store(0, Ordering::SeqCst);
    let first = test_case
        .steps
        .first()
        .map_or(0, |(_, _, overhead)| *overhead);
    OVERHEAD.store(first, Ordering::SeqCst);
    let shared = shared_budget((GIB + 100 * MIB, None), counted_overhead).expect("a budget");
    let mut held: Vec<Option<MemoryReservation>> = Vec::new();
    let mut readings = Vec::new();
    for (released, tables, overhead) in test_case.steps {
        for index in *released {
            held[*index].take();
        }
        OVERHEAD.store(*overhead, Ordering::SeqCst);
        held.push(tables.map(|tables| reserved(&shared, (0, 4, tables)).1));
        let snapshot = shared.snapshot();
        readings.push((
            MEASURED.load(Ordering::SeqCst),
            snapshot.overhead,
            snapshot.reserved,
            snapshot.peak_reserved,
            snapshot.peak_committed,
        ));
    }
    readings
}

/// A run's guard under a shared budget of 1000 bytes, its plan of one table of `reserved` bytes, all its reservation holds, with no table registered.
fn watched_guard(reserved: u64) -> Arc<MemoryGuard> {
    new_guard(
        MemoryBudget {
            bytes: 1000,
            origin: BudgetOrigin::Shared {
                cap: None,
                reserved,
            },
            limit: None,
            overhead: 0,
            duckdb: None,
            duckdb_targets: 0,
            table_share: reserved,
            tables_at_once: 1,
        },
        true,
    )
}

/// A run's guard under a shared budget of 1000 bytes, with one table holding `held` of a plan of one table's `share`.
fn watched_run((held, share): (u64, u64)) -> (Arc<MemoryGuard>, Arc<TableWatch>) {
    let guard = watched_guard(share);
    let table = Arc::new(TableWatch {
        name: format!("table_{held}"),
        held: AtomicU64::new(held),
        interrupts: Mutex::default(),
        tripped: Mutex::default(),
    });
    (guard.tables.lock().unwrap_or_else(PoisonError::into_inner)).push(table.clone());
    (guard, table)
}

/// For each of the case's two runs, which have no table registered, whether it stopped after the shared watchdog's readings.
pub(crate) fn grace_watch(test_case: &GraceWatchTestCase) -> [bool; 2] {
    let guards = [test_case.reserved.0, test_case.reserved.1].map(watched_guard);
    let mut counts = (0, 0);
    for held in &test_case.readings {
        counts = read_once(&guards, (*held, 1000), counts);
    }
    guards.map(|guard| guard.run_stopped.is_cancelled())
}

/// The case's run's plan: the share each target SQLLoad gives one takes, what DuckDB holds at the `memory_limit` set for it (twice it), what the reservation counts each such target at (past the tables and the opened targets), and what the targets at what they hold and the tables commit in all.
pub(crate) fn settable_share(
    test_case: &SettableShareTestCase,
) -> Result<(u64, u64, u64, u64), String> {
    let shared = shared_budget((test_case.budget, None), no_overhead)?;
    let (plan, reservation) = reserve(&shared, (test_case.opened, 1, 1), (None, None, None))?;
    let share = plan.duckdb.ok_or("no DuckDB share")?;
    let tables = plan.table_share * plan.tables_at_once as u64;
    let opened: u64 = test_case.opened.iter().sum();
    let settable = (test_case.opened.iter())
        .filter(|opened| **opened == 0)
        .count() as u64;
    let counted = (reservation.bytes - tables - opened) / settable.max(1);
    let committed = opened + share.bytes * settable + tables;
    Ok((
        share.bytes,
        share.memory_limit * DUCKDB_FOOTPRINT,
        counted,
        committed,
    ))
}

/// For each of the case's two runs after the shared watchdog's readings: whether no table starts, whether its table stopped, and whether the run stopped; and why each table and run stopped, as they say it.
pub(crate) fn shared_watch(
    test_case: &SharedWatchTestCase,
) -> ([(bool, bool, bool); 2], Vec<String>) {
    let runs = [
        watched_run((test_case.held.0, test_case.shares.0)),
        watched_run((test_case.held.1, test_case.shares.1)),
    ];
    let guards = [runs[0].0.clone(), runs[1].0.clone()];
    let mut counts = (0, 0);
    for held in &test_case.readings {
        counts = read_once(&guards, (*held, 1000), counts);
    }
    let reasons = (runs.iter())
        .flat_map(|(guard, table)| {
            [
                (table.tripped.lock().unwrap_or_else(PoisonError::into_inner)).clone(),
                (guard
                    .run_stop
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner))
                .clone(),
            ]
        })
        .flatten()
        .collect();
    let states = runs.map(|(guard, table)| {
        (
            guard.holding.load(Ordering::Relaxed),
            (table.tripped.lock().unwrap_or_else(PoisonError::into_inner)).is_some(),
            guard.run_stopped.is_cancelled(),
        )
    });
    (states, reasons)
}

/// What a run that starts waiting while another holds all of a shared budget of 1 GiB past 100 MiB hears and reserves, when the overhead measured again as the other releases is the case's, leaving the run no room even alone.
pub(crate) fn remeasured_wait(test_case: &RemeasureTestCase) -> Vec<String> {
    let _steps = STEPS.lock().unwrap_or_else(PoisonError::into_inner);
    OVERHEAD.store(100 * MIB, Ordering::SeqCst);
    let shared = shared_budget((GIB + 100 * MIB, None), counted_overhead).expect("a budget");
    let (_, first) = reserved(&shared, (0, 1, 1));
    let (callback, waits) = heard();
    let second = {
        let shared = shared.clone();
        std::thread::spawn(move || {
            reserve_run(&shared, (0, 1, 1), Some(&callback)).map(|(_, held)| held.bytes)
        })
    };
    let mut trace = vec![wait_text(waits.recv_timeout(STUCK))];
    OVERHEAD.store(test_case.remeasured, Ordering::SeqCst);
    drop(first);
    trace.push(wait_text(waits.recv_timeout(STUCK)));
    trace.push(format!(
        "the second reserved {:?}",
        second.join().map_err(|_| "panicked")
    ));
    trace.push(format!(
        "overhead at the end: {}",
        shared.snapshot().overhead
    ));
    trace
}

/// What a run waiting for a shared budget of 1 GiB that another holds reads from the budget's snapshot in its callback, as it waits and as it resumes. The runs reserve on a thread of their own, watched from the test's: when they haven't finished in time, which they never do when the callback deadlocks reading the snapshot under the budget's lock, it panics, rather than hanging on them.
pub(crate) fn snapshots_in_callback(test_case: &CallbackSnapshotTestCase) -> Vec<String> {
    let run = test_case.second;
    let (done, finished) = channel();
    std::thread::spawn(move || {
        let _ = done.send(callback_snapshots(run));
    });
    finished.recv_timeout(STUCK).unwrap_or_else(|error| {
        panic!("the runs never finished ({error}): the callback deadlocks reading the snapshot under the budget's lock")
    })
}

/// [`snapshots_in_callback`]'s runs, the second with these DuckDB targets, concurrency and tables, on the calling thread.
fn callback_snapshots(run: (usize, usize, usize)) -> Vec<String> {
    let shared = plain_budget();
    let (_, first) = reserved(&shared, (0, 1, 1));
    let (sender, seen) = channel();
    let sender = Mutex::new(sender);
    let watched = shared.clone();
    let callback = MemoryWaitCallback(Arc::new(move |wait| {
        let reserved = watched.snapshot().reserved;
        let _ = (sender.lock().unwrap_or_else(PoisonError::into_inner))
            .send(format!("{} sees {reserved} reserved", wait_text(Ok(wait))));
    }));
    let second = {
        let shared = shared.clone();
        std::thread::spawn(move || reserve_run(&shared, run, Some(&callback)).map(|_| ()))
    };
    let mut trace = vec![(seen.recv()).unwrap_or_else(|error| format!("nothing: {error}"))];
    drop(first);
    trace.push((seen.recv()).unwrap_or_else(|error| format!("nothing: {error}")));
    trace.push(format!("{:?}", second.join().map_err(|_| "panicked")));
    trace
}

/// The budget a run takes of `limit` when `memory_limit` is unset, worked out apart from the code under test.
pub(crate) fn share_of(limit: MemoryLimit) -> u64 {
    let percent = [MACHINE_SHARE_PERCENT, LIMIT_SHARE_PERCENT]
        [usize::from(limit.origin != LimitOrigin::Machine)];
    u64::try_from(u128::from(limit.bytes) * u128::from(percent) / 100).unwrap_or(u64::MAX)
}

/// This machine's default budget, and the bytes of the shared budget detected here.
pub(crate) fn default_budgets() -> DefaultBudgets {
    let detected = SharedBudget::detected()?.map(|shared| shared.snapshot().bytes);
    Ok((default_budget()?, detected))
}

/// Loads through the library into DuckDB files, sharing a budget.
#[cfg(feature = "duckdb")]
pub(crate) mod loads {
    use std::collections::BTreeMap;
    use std::path::Path;
    use std::sync::mpsc::{Receiver, Sender, channel};
    use std::sync::{Arc, Mutex, PoisonError};

    use crate::adapters::dispatch::main::session::single_text::single_text;
    use crate::adapters::dispatch::models::Destination;
    use crate::committed_rows::types::CommittedRows;
    use crate::loader::main::apply_project::apply_project;
    use crate::loader::main::connect_targets::connect_targets;
    use crate::loader::main::load_tables::load_tables;
    use crate::loader::main::plan_project::plan_project;
    use crate::loader::models::{LoadRun, PlanOptions};
    use crate::memory_budget::_helpers::plan_budget::plan_budget;
    use crate::memory_budget::models::{
        BudgetOrigin, BudgetRequest, MemoryWaitCallback, SharedBudget,
    };
    use crate::memory_budget::tests::helpers::{GIB, STUCK, wait_text};
    use crate::memory_budget::tests::test_types::{
        CancelledLoadTestCase, LibraryLoadTestCase, RefusedLoadTestCase, SharedLoadsTestCase,
    };
    use crate::peak_memory::main::held_bytes::held_bytes;
    use crate::project::main::parse_project::parse_project;
    use crate::project::models::ProjectConfig;

    /// A shared budget past what the process holds so far above what any test here holds that its watchdog never holds, stops a table or stops a run, whatever other tests load beside it.
    pub(super) const OUT_OF_REACH: u64 = 256 * GIB;

    /// DuckDB's `memory_limit`, as it prints it.
    const MEMORY_LIMIT_QUERY: &str = "SELECT current_setting('memory_limit')";

    /// The stack a load's threads get, as the command gives them: a debug build's load outgrows tokio's 2 MiB.
    pub(super) const LOAD_STACK_BYTES: usize = 8 * 1024 * 1024;

    /// A project loading the CSV files under `folder`'s `orders/` into the DuckDB file `name` in it, with `top` at its top and `end` at its end.
    fn orders_project(folder: &Path, name: &str, (top, end): (&str, &str)) -> String {
        orders_into(folder, (&folder.join(name), "raw"), (top, end))
    }

    /// A project loading the CSV files under `folder`'s `orders/` into `schema` of the DuckDB file `database`, with `top` at its top and `end` at its end.
    pub(super) fn orders_into(
        folder: &Path,
        (database, schema): (&Path, &str),
        (top, end): (&str, &str),
    ) -> String {
        format!(
            "{top}\n[connections.files]\nkind = \"filesystem\"\nroot = {root:?}\n[connections.warehouse]\nkind = \"duckdb\"\ndatabase = {database:?}\n[targets.local]\nconnection = \"warehouse\"\nloader_schema = {schema:?}\n[sources.orders]\nkind = \"files\"\nconnection = \"files\"\npath = \"orders/\"\nformat = \"csv\"\ndescription = \"Orders.\"\nwrite_strategy = \"replace\"\n{end}",
            root = folder.display().to_string(),
            database = database.display().to_string(),
        )
    }

    /// A project loading the CSV files under `folder`'s `orders/` into schema `raw` through the caller's connection attached as `caller`.
    pub(super) fn caller_project(folder: &Path) -> String {
        format!(
            "default_target = \"dev\"\n[connections.files]\nkind = \"filesystem\"\nroot = {root:?}\n[targets.dev]\nconnection = \"caller\"\nloader_schema = \"raw\"\n[sources.orders]\nkind = \"files\"\nconnection = \"files\"\npath = \"orders/\"\nformat = \"csv\"\ndescription = \"Orders.\"\nwrite_strategy = \"replace\"\n",
            root = folder.display().to_string(),
        )
    }

    /// A folder of `rows` orders in one CSV file.
    pub(super) fn orders_folder(rows: usize) -> Result<tempfile::TempDir, String> {
        let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
        std::fs::create_dir_all(folder.path().join("orders")).map_err(|error| error.to_string())?;
        let lines: String = (1..=rows).map(|id| format!("{id},{}\n", id * 10)).collect();
        std::fs::write(
            folder.path().join("orders/day1.csv"),
            format!("id,amount\n{lines}"),
        )
        .map_err(|error| error.to_string())?;
        Ok(folder)
    }

    /// The rows each table's load committed, or why it failed; or why the load didn't start.
    pub(super) type Loaded = Result<Vec<Result<u64, String>>, String>;

    /// Plan, apply and load `text` with `options` through the library, on a runtime of its own, as an embedding program runs one load.
    fn run_load(text: &str, options: &PlanOptions, committed: CommittedRows) -> Loaded {
        let project = parse_project(text, &|_| None).map_err(|error| error.to_string())?;
        load_runtime()?.block_on(async {
            let destinations = connect_targets(&project)
                .await
                .map_err(|error| error.to_string())?;
            loaded(&project, &destinations, options, committed).await
        })
    }

    /// [`run_load`], and DuckDB's `memory_limit` on its `local` target as `current_setting('memory_limit')` prints it, read while the load is held at its first commit; `None` when it never commits.
    fn run_load_setting(text: &str, options: &PlanOptions) -> (Loaded, Option<String>) {
        let project = match parse_project(text, &|_| None) {
            Ok(project) => project,
            Err(error) => return (Err(error.to_string()), None),
        };
        let runtime = match load_runtime() {
            Ok(runtime) => runtime,
            Err(error) => return (Err(error), None),
        };
        runtime.block_on(async {
            let destinations = match connect_targets(&project).await {
                Ok(destinations) => destinations,
                Err(error) => return (Err(error.to_string()), None),
            };
            let (loading, loads) = channel();
            let (go, held) = channel();
            let committed = held_at_first_commit(loading, held);
            let read = async {
                let committed = tokio::task::spawn_blocking(move || loads.recv_timeout(STUCK))
                    .await
                    .is_ok_and(|heard| heard.is_ok());
                let setting = match (committed, destinations.get("local")) {
                    (true, Some(local)) => single_text(local, MEMORY_LIMIT_QUERY.to_owned())
                        .await
                        .ok()
                        .flatten(),
                    _ => None,
                };
                let _ = go.send(());
                setting
            };
            tokio::join!(loaded(&project, &destinations, options, committed), read)
        })
    }

    /// A runtime as a load gets one.
    pub(super) fn load_runtime() -> Result<tokio::runtime::Runtime, String> {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_stack_size(LOAD_STACK_BYTES)
            .enable_all()
            .build()
            .map_err(|error| error.to_string())
    }

    /// Plan, apply and load `project` into `destinations` with `options`.
    pub(super) async fn loaded(
        project: &ProjectConfig,
        destinations: &BTreeMap<String, Destination>,
        options: &PlanOptions,
        committed: CommittedRows,
    ) -> Loaded {
        let plan = plan_project(project, destinations, options)
            .await
            .map_err(|error| error.to_string())?;
        (plan.problems.is_empty())
            .then_some(())
            .ok_or_else(|| plan.problems.join("\n"))?;
        apply_project(&plan, destinations)
            .await
            .map_err(|error| error.to_string())?;
        let run = LoadRun {
            project,
            destinations,
            host: None,
            options,
        };
        let outcomes = load_tables(&run, &plan, None, (Some(committed), None)).await;
        Ok(outcomes
            .into_iter()
            .map(|outcome| outcome.loaded.map(|loaded| loaded.rows))
            .collect())
    }

    /// `body` on a thread of its own with the command's stack, as a load gets.
    pub(super) fn on_load_thread<T: Send + 'static>(
        body: impl FnOnce() -> T + Send + 'static,
    ) -> std::thread::JoinHandle<T> {
        std::thread::Builder::new()
            .stack_size(LOAD_STACK_BYTES)
            .spawn(body)
            .expect("a load's thread")
    }

    /// The rows of `raw.orders` in the DuckDB file `name` in `folder`.
    fn loaded_rows(folder: &Path, name: &str) -> Result<i64, String> {
        let connection =
            duckdb::Connection::open(folder.join(name)).map_err(|error| error.to_string())?;
        connection
            .query_row("SELECT count(*) FROM raw.orders", [], |row| row.get(0))
            .map_err(|error| error.to_string())
    }

    /// A committed-rows callback that, at its load's first commit, says so on `loading`, then holds the load until `go` says it may go on (or [`STUCK`] passes).
    pub(super) fn held_at_first_commit(loading: Sender<()>, go: Receiver<()>) -> CommittedRows {
        let first = Mutex::new(Some((loading, go)));
        Arc::new(move |_| {
            let taken = first.lock().unwrap_or_else(PoisonError::into_inner).take();
            taken.into_iter().for_each(|(loading, go)| {
                let _ = loading.send(());
                let _ = go.recv_timeout(STUCK);
            });
        })
    }

    /// What each of two loads reports, the rows in each one's DuckDB file, what the second heard as it reserved, and the most reserved at once over the first one's reservation.
    type SharedLoads = ((Loaded, Loaded), (i64, i64), Vec<String>, u64);

    /// The case's two loads run at once as it describes: what each load reports, the rows in each DuckDB file, what the second heard as it reserved, and the most reserved at once over the first load's reservation.
    pub(crate) fn shared_loads(test_case: &SharedLoadsTestCase) -> Result<SharedLoads, String> {
        let shared = SharedBudget::new(held_bytes(None)? + OUT_OF_REACH)?;
        let folders = (
            orders_folder(test_case.rows.0)?,
            orders_folder(test_case.rows.1)?,
        );
        let options = |on_memory_wait| PlanOptions {
            concurrency: Some(test_case.concurrency),
            shared_budget: Some(shared.clone()),
            on_memory_wait,
            ..PlanOptions::default()
        };
        let (loading, loads) = channel();
        let (go, held) = channel();
        let first = {
            let text = orders_project(folders.0.path(), "first.duckdb", ("", ""));
            let (options, committed) = (options(None), held_at_first_commit(loading, held));
            on_load_thread(move || run_load(&text, &options, committed))
        };
        loads
            .recv_timeout(STUCK)
            .map_err(|error| format!("the first load never committed: {error}"))?;
        let first_reserved = shared.snapshot().reserved;
        let (heard_sender, heard) = channel();
        let go_on_wait = Mutex::new((go.clone(), heard_sender));
        let on_wait = MemoryWaitCallback(Arc::new(move |wait| {
            let senders = go_on_wait.lock().unwrap_or_else(PoisonError::into_inner);
            let _ = senders.1.send(wait_text(Ok(wait)));
            let _ = senders.0.send(());
        }));
        let go_on_commit = Mutex::new(go);
        let committed: CommittedRows = Arc::new(move |_| {
            let _ = go_on_commit
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .send(());
        });
        let second = {
            let text = orders_project(folders.1.path(), "second.duckdb", ("", ""));
            let options = options(Some(on_wait));
            on_load_thread(move || run_load(&text, &options, committed))
        };
        let outcomes = (
            (first.join()).map_err(|_| "the first load panicked".to_owned())?,
            (second.join()).map_err(|_| "the second load panicked".to_owned())?,
        );
        let rows = (
            loaded_rows(folders.0.path(), "first.duckdb")?,
            loaded_rows(folders.1.path(), "second.duckdb")?,
        );
        let snapshot = shared.snapshot();
        let peak_runs = snapshot.peak_reserved / first_reserved.max(1);
        let trace = heard
            .try_iter()
            .chain([format!("reserved at the end: {}", snapshot.reserved)])
            .collect();
        Ok((outcomes, rows, trace, peak_runs))
    }

    /// DuckDB's `memory_limit` of the share `shared` gives a run alone with one DuckDB target, at most `cap`, as DuckDB prints it.
    fn share_setting(shared: &SharedBudget, cap: Option<u64>) -> Result<String, String> {
        printed(share_limit(shared, cap)?)
    }

    /// The `memory_limit` of the share `shared` gives a run alone with one DuckDB target, at most `cap`, in bytes.
    pub(super) fn share_limit(shared: &SharedBudget, cap: Option<u64>) -> Result<u64, String> {
        let snapshot = shared.snapshot();
        let room = (snapshot.bytes - snapshot.overhead).min(cap.unwrap_or(u64::MAX));
        let request = BudgetRequest {
            set: Some((
                snapshot.overhead + room,
                BudgetOrigin::Shared { cap, reserved: 0 },
            )),
            limit: None,
            overhead: snapshot.overhead,
            duckdb: 1,
            concurrency: 1,
            cores: 1,
        };
        let share = (plan_budget(&request)?)
            .and_then(|budget| budget.duckdb)
            .ok_or("no DuckDB share")?;
        Ok(share.memory_limit)
    }

    /// A `memory_limit` of `bytes`, set as SQLLoad sets it, in KiB, as DuckDB prints it.
    pub(super) fn printed(bytes: u64) -> Result<String, String> {
        let connection = duckdb::Connection::open_in_memory().map_err(|error| error.to_string())?;
        connection
            .execute_batch(&format!("SET memory_limit = '{}KiB'", bytes / 1024))
            .map_err(|error| error.to_string())?;
        connection
            .query_row(MEMORY_LIMIT_QUERY, [], |row| row.get(0))
            .map_err(|error| error.to_string())
    }

    /// The case's load of one row through the library into a DuckDB file, which `connect_targets` opens at DuckDB's own `memory_limit`: the rows it loaded, or why it failed; whether the most reserved at once stays within the project's `memory_limit`, else the budget past what the process held; and whether DuckDB's `memory_limit` while it loads is the reserved share's.
    pub(crate) fn library_load(
        test_case: &LibraryLoadTestCase,
    ) -> Result<(Result<u64, String>, bool, bool), String> {
        let (budget, cap) = test_case.budget;
        let shared = SharedBudget::new(held_bytes(None)? + budget)?;
        let options = PlanOptions {
            shared_budget: Some(shared.clone()),
            ..PlanOptions::default()
        };
        let folder = orders_folder(1)?;
        let top = cap.map_or(String::new(), |cap| format!("memory_limit = {cap}"));
        let text = orders_project(folder.path(), "capped.duckdb", (&top, ""));
        let (loaded, setting) = on_load_thread(move || run_load_setting(&text, &options))
            .join()
            .map_err(|_| "the load panicked".to_owned())?;
        let rows = loaded.and_then(|outcomes| outcomes.into_iter().sum::<Result<u64, String>>());
        let within = shared.snapshot().peak_reserved <= cap.unwrap_or(budget);
        let share = rows.is_ok() && setting == Some(share_setting(&shared, cap)?);
        Ok((rows, within, share))
    }

    /// How long a dropped load's runtime may take to shut down: far past the 50 ms a wait takes to see it was cancelled.
    const SHUTDOWN: std::time::Duration = std::time::Duration::from_secs(10);

    /// A load at concurrency 1, which takes the whole of the shared budget, held at its first commit, while a second load like it waits for memory and is stopped as the case's `second` stops it: whether the second's runtime shut down in time and why its load ended, the waits it heard, what the first loaded, and what the budget reserved.
    pub(crate) fn cancelled_load(test_case: &CancelledLoadTestCase) -> Result<Vec<String>, String> {
        let shared = SharedBudget::new(held_bytes(None)? + OUT_OF_REACH)?;
        let folders = (orders_folder(3)?, orders_folder(5)?);
        let options = |on_memory_wait| PlanOptions {
            concurrency: Some(1),
            shared_budget: Some(shared.clone()),
            on_memory_wait,
            ..PlanOptions::default()
        };
        let (loading, loads) = channel();
        let (go, held) = channel();
        let first = {
            let text = orders_project(folders.0.path(), "first.duckdb", ("", ""));
            let (options, committed) = (options(None), held_at_first_commit(loading, held));
            on_load_thread(move || run_load(&text, &options, committed))
        };
        loads
            .recv_timeout(STUCK)
            .map_err(|error| format!("the first load never committed: {error}"))?;
        let first_reserved = shared.snapshot().reserved;
        let (heard_sender, heard) = channel();
        let (waiting, waits) = tokio::sync::oneshot::channel::<()>();
        let signals = Mutex::new((heard_sender, Some(waiting)));
        let on_wait = MemoryWaitCallback(Arc::new(move |wait| {
            let mut signals = signals.lock().unwrap_or_else(PoisonError::into_inner);
            let _ = signals.0.send(wait_text(Ok(wait)));
            signals.1.take().into_iter().for_each(|waiting| {
                let _ = waiting.send(());
            });
        }));
        let (ended, end) = channel();
        let second = test_case.second;
        let second = {
            let text = orders_project(folders.1.path(), "second.duckdb", ("", ""));
            let options = options(Some(on_wait));
            on_load_thread(move || {
                let outcome = (second)(&text, &options, waits);
                let _ = ended.send(outcome);
            })
        };
        let mut trace = vec![format!(
            "the second's runtime shut down while the first held the budget: {:?}",
            end.recv_timeout(SHUTDOWN)
        )];
        let _ = go.send(());
        let first = (first.join()).map_err(|_| "the first load panicked".to_owned())?;
        let _ = second.join();
        trace.extend(heard.try_iter().map(|wait| {
            wait.split_once(" {")
                .map_or(wait.clone(), |(name, _)| name.to_owned())
        }));
        let snapshot = shared.snapshot();
        trace.push(format!("the first loaded {first:?}"));
        trace.push(format!("reserved at the end: {}", snapshot.reserved));
        trace.push(format!(
            "most reserved at once, in the first's reservations: {}",
            snapshot.peak_reserved / first_reserved.max(1)
        ));
        Ok(trace)
    }

    /// `text`'s load with `options` on a runtime of its own, dropped once `waits` says it waits for memory, and the runtime with it: why it ended.
    pub(crate) fn dropped_while_waiting(
        text: &str,
        options: &PlanOptions,
        waits: tokio::sync::oneshot::Receiver<()>,
    ) -> Result<String, String> {
        let project = parse_project(text, &|_| None).map_err(|error| error.to_string())?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_stack_size(LOAD_STACK_BYTES)
            .enable_all()
            .build()
            .map_err(|error| error.to_string())?;
        let ended = runtime.block_on(async {
            let destinations = connect_targets(&project)
                .await
                .map_err(|error| error.to_string())?;
            tokio::select! {
                _ = loaded(&project, &destinations, options, Arc::new(|_| {})) => Ok("it loaded".to_owned()),
                _ = waits => Ok("it was dropped while waiting".to_owned()),
            }
        });
        drop(runtime);
        ended
    }

    /// `text`'s load with `options` and a [`LoadCancel`] of its own, cancelled once `waits` says it waits for memory (a load that never waits is never cancelled): what it loaded.
    pub(crate) fn cancelled_while_waiting(
        text: &str,
        options: &PlanOptions,
        waits: tokio::sync::oneshot::Receiver<()>,
    ) -> Result<String, String> {
        let cancel = crate::load_cancel::models::LoadCancel::default();
        let options = PlanOptions {
            cancel: Some(cancel.clone()),
            ..options.clone()
        };
        let project = parse_project(text, &|_| None).map_err(|error| error.to_string())?;
        load_runtime()?.block_on(async {
            let destinations = connect_targets(&project)
                .await
                .map_err(|error| error.to_string())?;
            let canceller = tokio::spawn(async move {
                let _ = waits.await;
                cancel.cancel();
            });
            let loaded = loaded(&project, &destinations, &options, Arc::new(|_| {})).await;
            canceller.abort();
            Ok(format!("it loaded {loaded:?}"))
        })
    }

    /// Why the case's load fails before it loads (or what it loaded).
    pub(crate) fn refused_load(test_case: &RefusedLoadTestCase) -> Loaded {
        let folder = orders_folder(1)?;
        let shared = SharedBudget::new(held_bytes(None)? + test_case.budget)?;
        let options = PlanOptions {
            memory_limit: test_case.memory_limit,
            shared_budget: Some(shared.clone()),
            ..PlanOptions::default()
        };
        let text = orders_project(folder.path(), "refused.duckdb", test_case.project);
        let loaded = on_load_thread(move || run_load(&text, &options, Arc::new(|_| {})))
            .join()
            .map_err(|_| "the load panicked".to_owned())
            .and_then(|loaded| loaded);
        let reserved = shared.snapshot().peak_reserved;
        loaded.and_then(|loaded| Err(format!("loaded {loaded:?}, reserving {reserved}")))
    }
}

#[cfg(feature = "duckdb")]
pub(crate) use loads_through::{after_shared, caller_load, same_destination};

/// Loads through the library sharing a budget, through a caller's DuckDB connection, or two through one DuckDB destination.
#[cfg(feature = "duckdb")]
mod loads_through {
    use std::collections::BTreeMap;
    use std::sync::mpsc::channel;
    use std::sync::{Arc, Mutex};

    use crate::adapters::dispatch::main::session::execute::execute;
    use crate::adapters::dispatch::main::session::single_text::single_text;
    use crate::adapters::dispatch::models::Destination;
    use crate::adapters::session::tests::helpers::session_project_with;
    use crate::adapters::session::tests::test_types::{Calls, DuckDbCaller};
    use crate::column_types::models::Warehouse;
    use crate::committed_rows::types::CommittedRows;
    use crate::loader::main::connect_targets::connect_targets;
    use crate::loader::models::PlanOptions;
    use crate::memory_budget::main::opened_duckdb::opened_duckdb;
    use crate::memory_budget::models::SharedBudget;
    use crate::memory_budget::tests::helpers::STUCK;
    use crate::memory_budget::tests::helpers::loads::{
        Loaded, OUT_OF_REACH, caller_project, held_at_first_commit, load_runtime, loaded,
        on_load_thread, orders_folder, orders_into, printed, share_limit,
    };
    use crate::memory_budget::tests::test_types::{
        AfterSharedTestCase, CallerLoadTestCase, SameDestinationTestCase,
    };
    use crate::peak_memory::main::held_bytes::held_bytes;
    use crate::project::main::parse_project::parse_project;
    use crate::project::models::ProjectConfig;

    /// What each of two loads committed in all, or why it failed.
    type LoadedPair = (Result<u64, String>, Result<u64, String>);

    /// What a load through a caller's connection counts its target at, what it committed in all or why it failed, and the most its budget reserved at once.
    type CallerLoaded = (Vec<u64>, Result<u64, String>, u64);

    /// The rows the load committed in all, or why it failed.
    fn rows(loaded: Loaded) -> Result<u64, String> {
        loaded.and_then(|outcomes| outcomes.into_iter().sum())
    }

    /// The case's load through a caller's DuckDB connection to a file, opened at the case's `memory_limit`: what the load counts its target at, the rows it loads, or why it fails, and the most the budget reserved at once.
    pub(crate) fn caller_load(test_case: &CallerLoadTestCase) -> Result<CallerLoaded, String> {
        let folder = orders_folder(1)?;
        let connection = duckdb::Connection::open(folder.path().join("caller.duckdb"))
            .map_err(|error| error.to_string())?;
        connection
            .execute_batch(&format!("SET memory_limit = '{}'", test_case.memory_limit))
            .map_err(|error| error.to_string())?;
        let caller = Arc::new(DuckDbCaller {
            connection: Mutex::new(connection),
            calls: Calls::default(),
            fail_on: None,
        });
        let project = session_project_with(
            &caller_project(folder.path()),
            (Warehouse::DuckDb, caller),
            (None, serde_json::Map::new()),
        )?;
        let shared = SharedBudget::new(held_bytes(None)? + test_case.budget)?;
        let options = PlanOptions {
            shared_budget: Some(shared.clone()),
            ..PlanOptions::default()
        };
        let (opened, loaded) = on_load_thread(move || {
            load_runtime()?.block_on(async {
                let destinations = connect_targets(&project)
                    .await
                    .map_err(|error| error.to_string())?;
                let opened = opened_duckdb(&project, &destinations).await;
                let loaded = loaded(&project, &destinations, &options, Arc::new(|_| {})).await;
                Ok::<_, String>((opened, rows(loaded)))
            })
        })
        .join()
        .map_err(|_| "the load panicked".to_owned())??;
        Ok((opened, loaded, shared.snapshot().peak_reserved))
    }

    /// `project`'s load into `destinations` with `options`, on a thread and runtime of its own, calling `committed` at each commit.
    fn load_into(
        project: &ProjectConfig,
        destinations: &BTreeMap<String, Destination>,
        options: &PlanOptions,
        committed: CommittedRows,
    ) -> std::thread::JoinHandle<Result<u64, String>> {
        let (project, destinations, options) =
            (project.clone(), destinations.clone(), options.clone());
        on_load_thread(move || {
            rows(load_runtime()?.block_on(loaded(&project, &destinations, &options, committed)))
        })
    }

    /// What `query` answers on the `local` destination of `destinations`.
    fn answer(
        runtime: &tokio::runtime::Runtime,
        destinations: &BTreeMap<String, Destination>,
        query: &str,
    ) -> Result<String, String> {
        let local = destinations.get("local").ok_or("no local destination")?;
        runtime
            .block_on(single_text(local, query.to_owned()))
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("{query} answered NULL"))
    }

    /// DuckDB's `memory_limit`, as it prints it.
    const MEMORY_LIMIT_QUERY: &str = "SELECT current_setting('memory_limit')";

    /// Two loads sharing a budget at concurrency 4, from folders of 3 and 5 orders into two schemas of one DuckDB file, run at once through one connection to it, each held at its first commit until let go, the first first: DuckDB's `memory_limit` before they load, while both do, once the first is done, and once both are, each named as what it equals; and the rows each loaded.
    pub(crate) fn same_destination(
        _test_case: &SameDestinationTestCase,
    ) -> Result<([String; 4], LoadedPair), String> {
        let shared = SharedBudget::new(held_bytes(None)? + OUT_OF_REACH)?;
        let options = PlanOptions {
            concurrency: Some(4),
            shared_budget: Some(shared.clone()),
            ..PlanOptions::default()
        };
        let folders = (orders_folder(3)?, orders_folder(5)?);
        let database = folders.0.path().join("shared.duckdb");
        let parsed = |folder: &std::path::Path, schema: &str| {
            parse_project(&orders_into(folder, (&database, schema), ("", "")), &|_| {
                None
            })
            .map_err(|error| error.to_string())
        };
        let projects = (
            parsed(folders.0.path(), "raw_a")?,
            parsed(folders.1.path(), "raw_b")?,
        );
        let runtime = load_runtime()?;
        let destinations = runtime
            .block_on(connect_targets(&projects.0))
            .map_err(|error| error.to_string())?;
        let limit = || answer(&runtime, &destinations, MEMORY_LIMIT_QUERY);
        let own = limit()?;
        let ((first_loading, first_loads), (second_loading, second_loads)) = (channel(), channel());
        let ((first_go, first_held), (second_go, second_held)) = (channel(), channel());
        let first = load_into(
            &projects.0,
            &destinations,
            &options,
            held_at_first_commit(first_loading, first_held),
        );
        first_loads
            .recv_timeout(STUCK)
            .map_err(|error| format!("the first never committed: {error}"))?;
        let second = load_into(
            &projects.1,
            &destinations,
            &options,
            held_at_first_commit(second_loading, second_held),
        );
        second_loads
            .recv_timeout(STUCK)
            .map_err(|error| format!("the second never committed: {error}"))?;
        let both = limit()?;
        let _ = first_go.send(());
        let first = first
            .join()
            .map_err(|_| "the first load panicked".to_owned())?;
        let one = limit()?;
        let _ = second_go.send(());
        let second = second
            .join()
            .map_err(|_| "the second load panicked".to_owned())?;
        let after = limit()?;
        let share = share_limit(&shared, None)?;
        let names = [
            (own.clone(), "its own"),
            (printed(share)?, "one share"),
            (printed(2 * share)?, "both shares"),
        ];
        let named = [own, both, one, after].map(|limit| {
            (names.iter())
                .find(|(text, _)| *text == limit)
                .map_or(limit.clone(), |(_, name)| (*name).to_owned())
        });
        Ok((named, (first, second)))
    }

    /// The write-ahead log a checkpoint leaves at most: past the few commits after it, far under the orders a load writes.
    const CHECKPOINTED_WAL: u64 = 16 * 1024;

    /// The case's loads of 20000 orders into one DuckDB file, its checkpoint threshold set first: one sharing a budget, then one not, through the same connection: the rows each loads, DuckDB's checkpoint threshold after both, and whether the unshared one's commits were checkpointed, leaving the write-ahead log under 16 KiB.
    pub(crate) fn after_shared(
        test_case: &AfterSharedTestCase,
    ) -> Result<(LoadedPair, String, bool), String> {
        let folder = orders_folder(20_000)?;
        let database = folder.path().join("after.duckdb");
        let project = parse_project(
            &orders_into(folder.path(), (&database, "raw"), ("", "")),
            &|_| None,
        )
        .map_err(|error| error.to_string())?;
        let runtime = load_runtime()?;
        let destinations = runtime
            .block_on(connect_targets(&project))
            .map_err(|error| error.to_string())?;
        let local = destinations.get("local").ok_or("no local destination")?;
        runtime
            .block_on(execute(
                local,
                vec![format!(
                    "SET checkpoint_threshold = '{}'",
                    test_case.threshold
                )],
            ))
            .map_err(|error| error.to_string())?;
        let shared = PlanOptions {
            shared_budget: Some(SharedBudget::new(held_bytes(None)? + OUT_OF_REACH)?),
            ..PlanOptions::default()
        };
        let quiet: CommittedRows = Arc::new(|_| {});
        let first = load_into(&project, &destinations, &shared, quiet.clone()).join();
        let second = load_into(&project, &destinations, &PlanOptions::default(), quiet).join();
        let loads = (
            first.map_err(|_| "the shared load panicked".to_owned())?,
            second.map_err(|_| "the unshared load panicked".to_owned())?,
        );
        let threshold = answer(
            &runtime,
            &destinations,
            "SELECT current_setting('checkpoint_threshold')",
        )?;
        let wal =
            std::fs::metadata(format!("{}.wal", database.display())).map_or(0, |file| file.len());
        Ok((loads, threshold, wal < CHECKPOINTED_WAL))
    }
}
