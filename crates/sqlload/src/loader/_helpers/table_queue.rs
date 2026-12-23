use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use tokio::runtime::Handle;
use tokio::task::{Id, JoinError, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::adapters::contract::main::cursor_bound::cursor_bound;
use crate::adapters::contract::models::CursorValue;
use crate::adapters::contract::models::WriteMode;
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::adapters::dispatch::main::session::helper_process::helper_process;
use crate::adapters::dispatch::main::session::single_text::single_text;
use crate::adapters::dispatch::main::session::source_text_rows::source_text_rows;
use crate::adapters::dispatch::main::session::with_memory_share::with_memory_share;
use crate::adapters::dispatch::models::{Destination, MemoryShareHold};
use crate::adapters::session::models::SessionDestination;
use crate::batch_plan::main::source_readers::source_readers;
use crate::cdc::main::follow_cdc::follow_cdc;
use crate::cdc::main::load_cdc::load_cdc;
use crate::column_types::models::ColumnType;
use crate::committed_rows::main::with_committed::with_committed;
use crate::committed_rows::types::CommittedTotal;
use crate::load_cancel::constants::LOAD_CANCELLED;
use crate::load_cancel::main::interrupt_error::interrupt_error;
use crate::load_cancel::main::load_cancelled::load_cancelled;
use crate::load_cancel::main::with_cancel::with_cancel;
use crate::load_cancel::models::LoadCancel;
use crate::load_events::main::emit::emit;
use crate::load_events::models::EventKind;
use crate::loader::_helpers::publish::publish_table;
use crate::loader::_helpers::resolve::spec_selected;
use crate::loader::_helpers::run_log::reconcile_before_read;
use crate::loader::_helpers::run_log::record_numbered;
use crate::loader::_helpers::sources::open_source;
use crate::loader::_helpers::sources::source_ends;
use crate::loader::_helpers::specs::{ListedTables, existing_table};
use crate::loader::_helpers::table_plan::skip_up_to_date;
use crate::loader::_helpers::table_plan::{read_columns, source_cursor};
use crate::loader::constants::DEFAULT_THREADS;
use crate::loader::constants::{FILES_MISSING_COLUMN, NO_PYTHON_HOST};
use crate::loader::errors::LoaderError;
use crate::loader::models::PythonFeed;
use crate::loader::models::{LoadRun, ProjectPlan, SharedRun, TableOutcome, TablePlan};
use crate::loader::models::{PlanOptions, SourceNewest, TableSpec};
use crate::loader::models::{PythonLoad, SourceReader, TableLoaded};
use crate::memory_budget::main::memory_shape::memory_shape;
use crate::memory_budget::main::opened_duckdb::opened_duckdb;
use crate::memory_budget::main::reserve_memory::reserve_memory;
use crate::memory_budget::main::start_watchdog::start_watchdog;
use crate::memory_budget::main::watch_shared_load::watch_shared_load;
use crate::memory_budget::main::watch_table::watch_table;
use crate::memory_budget::models::MemoryGuard;
use crate::peak_memory::main::with_table_peak::with_table_peak;
use crate::project::models::ProjectConfig;
use crate::project::models::{SourceConfig, SourceKind, WriteStrategy};
use crate::row_deletes::main::apply_tombstones::apply_tombstones;
use crate::row_deletes::main::scan_plan::scan_plan;
use crate::schema_plan::main::missing_columns_warnings::missing_columns_warnings;
use crate::table_done::main::tell_table_done::tell_table_done;
use crate::time_text::main::now_utc_text::now_utc_text;

/// The most tables loading at once: `--concurrency`, else the project's `concurrency`, lowered to as many as the memory budget gives a share.
pub(crate) fn thread_count(run: &LoadRun<'_>) -> usize {
    if run.options.memory_per_table {
        return 1;
    }
    let concurrency = run
        .options
        .concurrency
        .or(run.project.concurrency)
        .unwrap_or(DEFAULT_THREADS)
        .max(1);
    match run.project.memory.budget {
        Some(budget) => concurrency.min(budget.tables_at_once.max(1)),
        None => concurrency,
    }
}

/// For a run of `plan` given a shared memory budget whose project reserved none yet (a load not from the command line): its project with its memory reserved from the budget for as many tables as the plan loads at once, its DuckDB targets counted at their shares (those SQLLoad can't give a share, at the more of their shares and what they opened with), waiting until it fits (see [`reserve_memory`]); a wait ends, without the load resuming, once the returned future is dropped or the load is cancelled. `None` without a shared budget or with one reserved. Fails when the run can never reserve.
pub(crate) async fn shared_project(
    run: &LoadRun<'_>,
    plan: &ProjectPlan,
) -> Option<Result<ProjectConfig, String>> {
    let shared = run.options.shared_budget.clone()?;
    if run.project.memory.reservation.is_some() {
        return None;
    }
    let tables = (plan.tables.iter())
        .filter(|table| table.spec.cdc.is_none() && table.schema.blocked.is_none())
        .count();
    let (set, _, concurrency) = memory_shape(run.project, run.options);
    let opened = opened_duckdb(run.project, run.destinations).await;
    let on_wait = run.options.on_memory_wait.clone();
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let _cancel_on_load_cancel = run.options.cancel.as_ref().map(|load| {
        let part = load.table();
        let waiting = cancel.clone();
        part.on_cancel(Box::new(move || waiting.cancel()), false, load);
        part
    });
    let reserved = tokio::task::spawn_blocking(move || {
        reserve_memory(
            &shared,
            set,
            (&opened, concurrency, tables),
            (on_wait.as_ref(), Some(&cancel)),
        )
    })
    .await;
    Some(match reserved {
        Ok(memory) => match memory.problem.clone() {
            Some(problem) => Err(problem),
            None => Ok(ProjectConfig {
                memory,
                ..run.project.clone()
            }),
        },
        Err(error) => Err(format!("the load's memory reservation failed: {error}")),
    })
}

/// `destinations` with each DuckDB target of `project` SQLLoad opened itself under the DuckDB share of the project's reserved budget, with the shares' holds, which the load keeps until it ends: its `memory_limit`, threads and checkpoints set now (they opened before the load reserved, at DuckDB's own), summed with those of other loads running through the same database, and its writers cutting commits by the share; once the last hold on a database drops, it has its settings back (see [`with_memory_share`]). Targets whose settings SQLLoad can't change (a MotherDuck database, a caller's connection) stay as they opened, counted in the reservation at what they opened with. Fails when DuckDB refuses the settings, holding none.
pub(crate) fn shared_destinations(
    project: &ProjectConfig,
    destinations: &BTreeMap<String, Destination>,
) -> Result<(BTreeMap<String, Destination>, Vec<MemoryShareHold>), String> {
    let mut shared = destinations.clone();
    let mut held: Vec<MemoryShareHold> = Vec::new();
    let Some(share) = project.memory.budget.and_then(|budget| budget.duckdb) else {
        return Ok((shared, held));
    };
    for (name, destination) in &mut shared {
        if let Some((limited, hold)) = with_memory_share(destination, share)
            .map_err(|error| format!("target {name:?}: {error}"))?
        {
            *destination = limited;
            held.push(hold);
        }
    }
    Ok((shared, held))
}

/// Every unblocked table of `plan` failed, none started, as its run can't reserve memory from its shared budget (`problem`), or, when its load was cancelled as it waited, as cancelled (see [`TableOutcome::cancelled`]).
pub(crate) fn unreserved(
    run: &LoadRun<'_>,
    plan: &ProjectPlan,
    problem: &str,
) -> Vec<TableOutcome> {
    let cancelled = (run.options.cancel.as_ref()).is_some_and(LoadCancel::is_cancelled);
    (plan.tables.iter())
        .filter(|table| table.schema.blocked.is_none())
        .map(|table| match cancelled {
            true => TableOutcome::cancelled(table),
            false => TableOutcome {
                table: table.outcome_name(),
                origin: Some(table.origin()),
                loaded: Err(problem.to_owned()),
                retryable: false,
                elapsed: std::time::Duration::ZERO,
                skipped: true,
                peak_memory_bytes: None,
            },
        })
        .inspect(emit_outcome)
        .collect()
}

/// What every table's thread needs, owned, with the load's memory `guard`.
pub(crate) fn shared_run(run: &LoadRun<'_>, guard: Option<Arc<MemoryGuard>>) -> Arc<SharedRun> {
    let mut project = run.project.clone();
    project.memory.guard = guard;
    Arc::new(SharedRun {
        project,
        destinations: run.destinations.clone(),
        host: run.host.clone(),
        options: run.options.clone(),
    })
}

/// Load one table, with everything it needs owned.
pub(crate) async fn load_task(
    shared: Arc<SharedRun>,
    table: TablePlan,
    total: Option<Arc<CommittedTotal>>,
) -> TableOutcome {
    let run = LoadRun {
        project: &shared.project,
        destinations: &shared.destinations,
        host: shared.host.clone(),
        options: &shared.options,
    };
    let started = std::time::Instant::now();
    let guard = shared.project.memory.guard.as_ref();
    let name = table.outcome_name();
    let cancel = shared.options.cancel.clone();
    let counted = with_committed(total, cancellable(cancel, load_one(&run, &table)));
    let watched = watch_table(guard, &name, counted);
    let ((loaded, tripped), peak_memory_bytes) =
        with_table_peak(shared.options.memory_per_table, Box::pin(watched)).await;
    let cancelled = (shared.options.cancel.as_ref()).is_some_and(LoadCancel::is_cancelled);
    let loaded = match (loaded, tripped) {
        (Err(_), Some(tripped)) => Err(LoaderError::Invalid(tripped)),
        (Err(error), None) if cancelled && error.to_string().contains(LOAD_CANCELLED) => {
            Err(LoaderError::Invalid(LOAD_CANCELLED.to_owned()))
        }
        (loaded, _) => loaded,
    };
    match loaded {
        Ok((name, loaded)) => TableOutcome {
            table: name,
            origin: Some(table.origin()),
            loaded: Ok(loaded),
            retryable: false,
            elapsed: started.elapsed(),
            skipped: false,
            peak_memory_bytes,
        },
        Err(error) => TableOutcome {
            table: table.outcome_name(),
            origin: Some(table.origin()),
            retryable: error.is_retryable(),
            loaded: Err(error.to_string()),
            elapsed: started.elapsed(),
            skipped: false,
            peak_memory_bytes,
        },
    }
}

/// `work` run in `cancel`'s scope, so a cancel interrupts the statements its connections run, its failure reported as the load's cancel when it is that interrupt (see [`as_load_cancel`]). `work` is boxed as it is passed, so its state is never copied through the wrappers around it.
pub(crate) fn cancellable<'a, T: 'a>(
    cancel: Option<LoadCancel>,
    work: impl Future<Output = Result<T, LoaderError>> + 'a,
) -> impl Future<Output = Result<T, LoaderError>> + 'a {
    let work = Box::pin(work);
    with_cancel(cancel, async move { work.await.map_err(as_load_cancel) })
}

/// `error` reported as the load's cancel when it is the interrupt a cancel sent the statement a connection of the load ran, as the interrupt's own error says only that the statement stopped; any other error stays as it is.
pub(crate) fn as_load_cancel(error: LoaderError) -> LoaderError {
    match load_cancelled() && interrupt_error(&error.to_string()) {
        true => LoaderError::Invalid(LOAD_CANCELLED.to_owned()),
        false => error,
    }
}

/// `work`, a step of a plan, run as [`cancellable`] runs it; a step that failed once `cancel` is cancelled fails as the load's cancel, whatever failed it, so a cancel stopping a plan surfaces one way.
pub(crate) async fn cancellable_plan<T>(
    cancel: &Option<LoadCancel>,
    work: impl Future<Output = Result<T, LoaderError>>,
) -> Result<T, LoaderError> {
    let planned = cancellable(cancel.clone(), work).await;
    planned.map_err(|error| stopped_plan(cancel).unwrap_or(error))
}

/// `plan` with its files tables that have nothing new to read skipped (see [`skip_up_to_date`]); the load's cancel instead when `cancel` is cancelled and the plan has problems, such as a source read the cancel stopped, whatever caused them, so a cancel is never one source's problem. A plan without problems is kept: its tables then load as cancelled.
pub(crate) fn finished_plan(
    cancel: &Option<LoadCancel>,
    plan: ProjectPlan,
    ranged: bool,
) -> Result<ProjectPlan, LoaderError> {
    match (plan.problems.is_empty(), stopped_plan(cancel)) {
        (false, Some(cancelled)) => Err(cancelled),
        _ => Ok(skip_up_to_date(plan, ranged)),
    }
}

/// The load's cancel, when `cancel` is cancelled.
fn stopped_plan(cancel: &Option<LoadCancel>) -> Option<LoaderError> {
    (cancel.as_ref().is_some_and(LoadCancel::is_cancelled))
        .then(|| LoaderError::Invalid(LOAD_CANCELLED.to_owned()))
}

/// Follow the plan's one `postgres_cdc` source until `stop` is cancelled (see [`follow_cdc`]), its unblocked tables reported started at once and their outcomes at the end.
pub(crate) async fn follow_tables(
    run: &LoadRun<'_>,
    plan: &ProjectPlan,
    stop: &CancellationToken,
) -> Vec<TableOutcome> {
    for table in plan
        .tables
        .iter()
        .filter(|table| table.schema.blocked.is_none())
    {
        emit(
            Some(&table.outcome_name()),
            EventKind::TableStarted {
                strategy: strategy_name(table).to_owned(),
            },
        );
    }
    record_cdc_names(run, plan).await;
    let outcomes = Box::pin(follow_cdc(run, plan.clone(), stop)).await;
    outcomes.iter().for_each(emit_outcome);
    outcomes
}

/// Before `plan`'s `postgres_cdc` sources load: the names numbering gave each unblocked table's columns, in its run log, as other tables record them once loaded; numbers are fixed at plan, and a stream has no end to record them at. A table whose names could not be written warns: its next plan refuses a clash on its columns rather than number them anew.
async fn record_cdc_names(run: &LoadRun<'_>, plan: &ProjectPlan) {
    let captured = plan
        .tables
        .iter()
        .filter(|table| table.spec.cdc.is_some() && table.schema.blocked.is_none());
    for table in captured {
        let Some(destination) = run.destinations.get(&table.spec.target) else {
            continue;
        };
        if let Err(error) = Box::pin(record_numbered(table, destination)).await {
            tracing::warn!(
                table = %table.spec.destination.table,
                "could not record the names numbering gave its columns: {error}"
            );
        }
    }
}

/// `table`'s write strategy as the load events name it.
pub(crate) fn strategy_name(table: &TablePlan) -> &'static str {
    match table.mode {
        WriteMode::Merge { .. } => "merge",
        WriteMode::DeleteInsert { .. } => "delete_insert",
        WriteMode::Append => "append",
        WriteMode::Replace => "replace",
        WriteMode::Recreate => "recreate",
        WriteMode::Changes(_) => "changes",
        WriteMode::MarkMissing(_) => "sync_deletes",
    }
}

/// Send `outcome` as the load event it ends with: done, failed, or not started; and tell the load's table-done callback, if it has one.
pub(crate) fn emit_outcome(outcome: &TableOutcome) {
    tell_table_done(outcome);
    let elapsed_ms = u64::try_from(outcome.elapsed.as_millis()).unwrap_or(u64::MAX);
    let kind = match &outcome.loaded {
        Ok(loaded) => EventKind::TableDone {
            rows: loaded.rows,
            elapsed_ms,
            position: loaded.note.clone(),
            changes: loaded.changes.clone(),
            transforms: loaded.transforms.clone(),
            names: loaded.names.clone(),
            warnings: loaded.warnings.clone(),
            peak_memory_bytes: outcome.peak_memory_bytes,
        },
        Err(reason) if outcome.skipped => EventKind::TableNotStarted {
            reason: reason.clone(),
        },
        Err(reason) => EventKind::TableFailed {
            reason: reason.clone(),
            retryable: outcome.retryable,
            elapsed_ms,
            peak_memory_bytes: outcome.peak_memory_bytes,
        },
    };
    emit(Some(&outcome.table), kind);
}

/// The destination table `table` loads into, as one key: its target and its qualified name.
fn destination_key(table: &TablePlan) -> String {
    let destination = &table.spec.destination;
    format!(
        "{}\u{0}{}\u{0}{}\u{0}{}",
        table.spec.target,
        destination.database.as_deref().unwrap_or_default(),
        destination.schema,
        destination.table
    )
}

/// Whether `table`'s tombstone table (`deletes_from`) is among the `unfinished` tables, which must load before it.
fn tombstones_loading(table: &TablePlan, unfinished: &[&TablePlan]) -> bool {
    let from = table
        .spec
        .deletes
        .as_ref()
        .and_then(|deletes| deletes.from.as_ref());
    let Some((destination, _)) = from.and_then(|from| from.loaded.as_ref()) else {
        return false;
    };
    unfinished.iter().any(|other| {
        other.spec.target == table.spec.target && other.spec.destination == *destination
    })
}

/// The plan's unblocked tables as they load: which may start next, and the outcomes so far.
pub(crate) struct TableQueue<'a> {
    project: &'a ProjectConfig,
    tables: Vec<&'a TablePlan>,
    waiting: Vec<usize>,
    /// Sources whose shared client is in use.
    busy: BTreeSet<&'a str>,
    /// Destination tables a table is loading into, so tables sharing one (tenants told apart by `constant_columns`) never change it at the same time.
    writing: BTreeSet<String>,
    started: BTreeMap<Id, usize>,
    outcomes: Vec<(usize, TableOutcome)>,
    /// `--fail-fast`: the first failure stops new tables starting.
    fail_fast: bool,
    /// The table whose failure stopped new tables starting, once `fail_fast` saw it fail.
    stopped: Option<String>,
}

impl<'a> TableQueue<'a> {
    pub(crate) fn new(project: &'a ProjectConfig, plan: &'a ProjectPlan, fail_fast: bool) -> Self {
        let tables: Vec<&TablePlan> = plan
            .tables
            .iter()
            .filter(|table| table.schema.blocked.is_none())
            .collect();
        Self {
            project,
            waiting: (0..tables.len()).collect(),
            tables,
            busy: BTreeSet::new(),
            writing: BTreeSet::new(),
            started: BTreeMap::new(),
            outcomes: Vec::new(),
            fail_fast,
            stopped: None,
        }
    }

    /// The outcomes of `plan`'s `postgres_cdc` sources, which load after the other tables, each as one unit; once `--fail-fast` stopped the run, none of them starts.
    pub(crate) async fn cdc_outcomes(
        &self,
        run: &LoadRun<'_>,
        plan: &ProjectPlan,
    ) -> Vec<TableOutcome> {
        let captured = plan.tables.iter().filter(|table| {
            table.spec.cdc.is_some() && table.schema.blocked.is_none() && self.stopped.is_none()
        });
        for table in captured {
            emit(
                Some(&table.outcome_name()),
                EventKind::TableStarted {
                    strategy: strategy_name(table).to_owned(),
                },
            );
        }
        if self.stopped.is_none() {
            record_cdc_names(run, plan).await;
        }
        let mut outcomes = load_cdc(run, plan, self.stopped.clone()).await;
        let cancelled = load_cancelled();
        for outcome in outcomes.iter_mut() {
            if let Err(error) = &outcome.loaded
                && cancelled
                && (error.contains(LOAD_CANCELLED) || interrupt_error(error))
            {
                outcome.loaded = Err(LOAD_CANCELLED.to_owned());
                outcome.retryable = false;
            }
        }
        outcomes.iter().for_each(emit_outcome);
        outcomes
    }

    /// The next table that may start, with its place in the queue: the first waiting whose source's shared client (unless `parallel_tables`) is free, whose destination table no other table is loading, and whose tombstone table (`deletes_from`) has loaded, so the tombstones read this run mark rows after its merge.
    pub(crate) fn next(&mut self) -> Option<(usize, &'a TablePlan)> {
        if self.stopped.is_some() {
            return None;
        }
        let tables = &self.tables;
        let busy = &self.busy;
        let writing = &self.writing;
        let unfinished: Vec<&TablePlan> = self
            .waiting
            .iter()
            .chain(self.started.values())
            .map(|index| tables[*index])
            .collect();
        let position = self.waiting.iter().position(|index| {
            let table = tables[*index];
            !busy.contains(table.spec.source_name.as_str())
                && !writing.contains(&destination_key(table))
                && !tombstones_loading(table, &unfinished)
        })?;
        let index = self.waiting.remove(position);
        let table = self.tables[index];
        emit(
            Some(&table.outcome_name()),
            EventKind::TableStarted {
                strategy: strategy_name(table).to_owned(),
            },
        );
        self.writing.insert(destination_key(table));
        let source = self.project.sources.get(&table.spec.source_name);
        if source.is_some_and(|source| source.shared_client && !source.parallel_tables) {
            self.busy.insert(table.spec.source_name.as_str());
        }
        Some((index, table))
    }

    pub(crate) fn started(&mut self, id: Id, index: usize) {
        self.started.insert(id, index);
    }

    /// Note a table's thread ending: its outcome, or a panic reported as its failure.
    pub(crate) fn finish(&mut self, joined: Result<(Id, TableOutcome), JoinError>) {
        let (id, outcome) = match joined {
            Ok((id, outcome)) => (id, Ok(outcome)),
            Err(error) => (error.id(), Err(error.to_string())),
        };
        let Some(index) = self.started.remove(&id) else {
            return;
        };
        let table = self.tables[index];
        self.busy.remove(table.spec.source_name.as_str());
        self.writing.remove(&destination_key(table));
        let outcome = outcome.unwrap_or_else(|reason| TableOutcome {
            table: table.outcome_name(),
            origin: Some(table.origin()),
            loaded: Err(reason),
            retryable: false,
            elapsed: std::time::Duration::ZERO,
            skipped: false,
            peak_memory_bytes: None,
        });
        emit_outcome(&outcome);
        if self.fail_fast && self.stopped.is_none() && outcome.loaded.is_err() {
            self.stopped = Some(outcome.table.clone());
        }
        self.outcomes.push((index, outcome));
    }

    /// Load the queue's tables, `threads` at once, none starting while `guard`, the watchdog, holds the load at 80% of its budget (unless none is loading).
    pub(crate) async fn load_all(
        &mut self,
        threads: usize,
        (shared, guard): (Arc<SharedRun>, Option<Arc<MemoryGuard>>),
        total: Option<Arc<CommittedTotal>>,
    ) {
        let mut running: JoinSet<TableOutcome> = JoinSet::new();
        loop {
            if guard
                .as_ref()
                .is_some_and(|guard| guard.run_stopped.is_cancelled())
            {
                self.stop_run(guard.as_ref(), &mut running);
                return;
            }
            if shared
                .options
                .cancel
                .as_ref()
                .is_some_and(LoadCancel::is_cancelled)
            {
                self.cancel_waiting();
            }
            while running.len() < threads {
                if holding(guard.as_ref()) && !running.is_empty() {
                    break;
                }
                let Some((index, table)) = self.next() else {
                    break;
                };
                let (shared, table, handle) = (shared.clone(), table.clone(), Handle::current());
                let total = total.clone();
                let task = running
                    .spawn_blocking(move || handle.block_on(load_task(shared, table, total)));
                self.started(task.id(), index);
            }
            let joined = tokio::select! {
                biased;
                () = run_stopped(guard.as_ref()) => continue,
                joined = running.join_next_with_id() => joined,
                () = released(guard.as_ref()) => continue,
            };
            let Some(joined) = joined else {
                break;
            };
            self.finish(joined);
        }
    }

    /// The load was cancelled: none of the waiting tables starts, each failing as [`TableOutcome::cancelled`]; the ones running stop at their next write or commit.
    fn cancel_waiting(&mut self) {
        for index in std::mem::take(&mut self.waiting) {
            let outcome = TableOutcome::cancelled(self.tables[index]);
            emit_outcome(&outcome);
            self.outcomes.push((index, outcome));
        }
    }

    /// The watchdog stopped the run: a table whose thread already ended keeps its outcome, each one still running fails with the reason, left to end with the process, and none of the waiting ones starts.
    fn stop_run(&mut self, guard: Option<&Arc<MemoryGuard>>, running: &mut JoinSet<TableOutcome>) {
        while let Some(joined) = running.try_join_next_with_id() {
            self.finish(joined);
        }
        let reason = (guard.and_then(|guard| {
            guard
                .run_stop
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        }))
        .unwrap_or_default();
        for index in std::mem::take(&mut self.started).into_values() {
            let outcome = TableOutcome {
                table: self.tables[index].outcome_name(),
                origin: Some(self.tables[index].origin()),
                loaded: Err(reason.clone()),
                retryable: false,
                elapsed: std::time::Duration::ZERO,
                skipped: false,
                peak_memory_bytes: None,
            };
            emit_outcome(&outcome);
            self.outcomes.push((index, outcome));
        }
        for index in std::mem::take(&mut self.waiting) {
            let outcome = TableOutcome::run_stopped(self.tables[index]);
            emit_outcome(&outcome);
            self.outcomes.push((index, outcome));
        }
    }

    /// The outcomes in plan order, a table `--fail-fast` never started among them as skipped.
    pub(crate) fn outcomes(mut self) -> Vec<TableOutcome> {
        if let Some(failed) = &self.stopped {
            for index in &self.waiting {
                let skipped = TableOutcome::skipped(self.tables[*index], failed);
                emit_outcome(&skipped);
                self.outcomes.push((*index, skipped));
            }
        }
        self.outcomes.sort_by_key(|(index, _)| *index);
        self.outcomes
            .into_iter()
            .map(|(_, outcome)| outcome)
            .collect()
    }
}

/// The watchdog over the load's memory budget, counting the MotherDuck bridges' memory with the process's: its own, or, for a load reserving from a shared budget, the budget's one watchdog; `None` without a budget.
pub(crate) fn watch_load(run: &LoadRun<'_>) -> Option<Arc<MemoryGuard>> {
    let budget = run.project.memory.budget?;
    let guard = match &run.project.memory.reservation {
        Some(reservation) => watch_shared_load(budget, reservation),
        None => start_watchdog(budget),
    };
    let helpers = run.destinations.values().filter_map(helper_process);
    guard
        .children
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .extend(helpers);
    Some(guard)
}

/// Whether the watchdog holds the load at 80% of its budget, so no table starts.
fn holding(guard: Option<&Arc<MemoryGuard>>) -> bool {
    guard.is_some_and(|guard| guard.holding.load(std::sync::atomic::Ordering::Relaxed))
}

/// Wait until the watchdog stops the whole run; never, without one.
async fn run_stopped(guard: Option<&Arc<MemoryGuard>>) {
    match guard {
        Some(guard) => guard.run_stopped.cancelled().await,
        None => std::future::pending().await,
    }
}

/// Wait until the watchdog stops holding the load; never, without one.
async fn released(guard: Option<&Arc<MemoryGuard>>) {
    match guard {
        Some(guard) => guard.released.notified().await,
        None => std::future::pending().await,
    }
}

/// Load one table; returns its name as reported and what the load did.
async fn load_one(
    run: &LoadRun<'_>,
    planned: &TablePlan,
) -> Result<(String, TableLoaded), LoaderError> {
    let project = run.project;
    let source = project
        .sources
        .get(&planned.spec.source_name)
        .ok_or_else(|| {
            LoaderError::Invalid(format!(
                "source {:?} does not exist",
                planned.spec.source_name
            ))
        })?;
    let destination = run.destinations.get(&planned.spec.target).ok_or_else(|| {
        LoaderError::Invalid(format!("target {:?} is not connected", planned.spec.target))
    })?;
    let name = planned.outcome_name();
    let loaded = match (&planned.spec.python, &run.host) {
        (Some(_), Some(host)) => {
            let load = PythonLoad {
                project,
                table: planned,
                destination,
                host: host.clone(),
                options: run.options,
            };
            load_python(&load).await?
        }
        (Some(_), None) => return Err(LoaderError::Invalid(NO_PYTHON_HOST.to_owned())),
        (None, _) => {
            let reader = open_source(project, source, source_readers(planned)).await?;
            let loaded = publish_table(&reader, planned, (destination, run)).await?;
            let note = marked_rows(&reader, planned, (destination, run), loaded.note.clone());
            let note = note.await?;
            with_files_missing(planned, TableLoaded { note, ..loaded })
        }
    };
    Ok((name, loaded))
}

/// After `planned`'s merge, which said `merged`, under `--sync-deletes` its key scan through `reader`, then its loaded tombstones (`deletes_from`): what each did, for the table's line; `None` when none said anything.
async fn marked_rows(
    reader: &SourceReader,
    planned: &TablePlan,
    (destination, run): (&Destination, &LoadRun<'_>),
    merged: Option<String>,
) -> Result<Option<String>, LoaderError> {
    let scanned = match scan_plan(planned, &now_utc_text()) {
        Some(scan) => {
            Box::pin(publish_table(reader, &scan, (destination, run)))
                .await?
                .note
        }
        None => None,
    };
    let tombstones = apply_tombstones(planned, destination).await?;
    let notes: Vec<String> = merged
        .into_iter()
        .chain(scanned)
        .chain(tombstones)
        .collect();
    Ok((!notes.is_empty()).then(|| notes.join(" ")))
}

/// What a files table's load did, `loaded`, with the declared columns its plan found missing and their warnings.
fn with_files_missing(planned: &TablePlan, mut loaded: TableLoaded) -> TableLoaded {
    let spec = &planned.spec;
    let warnings = missing_columns_warnings(
        &spec.missing_columns,
        FILES_MISSING_COLUMN,
        spec.on_schema_change,
    );
    loaded.warnings.extend(warnings.unwrap_or_default());
    loaded.missing_columns = spec.missing_columns.clone();
    loaded
}

/// Load the table; a failure stops it at the batch that failed, keeping what committed before. A first load without rows or declared columns creates nothing.
async fn load_python(load: &PythonLoad<'_>) -> Result<TableLoaded, LoaderError> {
    let reconciled = reconcile_before_read(load.table, load.destination).await?;
    let state = load
        .table
        .logged
        .as_ref()
        .and_then(|logged| logged.current.as_ref())
        .and_then(|record| record.state.clone())
        .filter(|_| !load.options.reload);
    let mut feed = PythonFeed {
        table: load.table.clone(),
        merged: arrow_schema::Schema::empty(),
        rows: 0,
        outside: Default::default(),
        warnings: Vec::new(),
        unshown: (0, 0),
        null_cursors: 0,
        publisher: None,
        changes: Vec::new(),
        state,
        reconciled,
        flattened: std::collections::BTreeMap::new(),
        names: crate::load_naming::models::NameMemo::default(),
    };
    let loaded = feed.load(load).await;
    if let Some(publisher) = &mut feed.publisher {
        publisher.close().await;
    }
    loaded
}

/// One source's `shared` specs with their cursor ends read (see [`source_ends`]) and each `session` query's newest cursor value (see [`session_newest`]).
pub(crate) async fn source_bounds(
    project: &ProjectConfig,
    (source_name, source): (&str, &SourceConfig),
    (shared, listed): (Vec<TableSpec>, &ListedTables),
    (destinations, options): (&BTreeMap<String, Destination>, &PlanOptions),
) -> Result<Vec<TableSpec>, LoaderError> {
    let specs = source_ends(project, (source_name, source), shared, options).await?;
    session_newest(
        project,
        (source_name, source),
        (specs, listed),
        (destinations, options),
    )
    .await
}

/// `specs` with `source_newest` set for each selected table of a `session` source whose query a cursor `delete_insert` without `replace_key` reads from its table's newest value (no `--start-cursor`, no `--reload`, no lookback from now). A plan that is never loaded (`plan_only`) marks it [`SourceNewest::AtLoad`] and reads nothing; a load reads the query's newest cursor value, `SELECT MAX(<cursor>) FROM (<sql>)` narrowed by its `where`, on the caller's session (opened only when one needs it), and only for a table that already holds rows, as a first load has no tail to trim. A read a cancel interrupted leaves it unread.
async fn session_newest(
    project: &ProjectConfig,
    (source_name, source): (&str, &SourceConfig),
    (mut specs, listed): (Vec<TableSpec>, &ListedTables),
    (destinations, options): (&BTreeMap<String, Destination>, &PlanOptions),
) -> Result<Vec<TableSpec>, LoaderError> {
    let started = options.start_cursor.is_some()
        || options.typed_cursors.start_ts.is_some()
        || options.typed_cursors.start_int.is_some();
    if source.kind != SourceKind::Session || options.reload || started {
        return Ok(specs);
    }
    let mut reader: Option<SourceReader> = None;
    for spec in &mut specs {
        let ranged = spec.strategy == WriteStrategy::DeleteInsert && spec.replace_key.is_empty();
        let reads_newest = spec.cursor.as_ref().is_some_and(|cursor| !cursor.from_now);
        let (Some(sql), true) = (
            spec.query_sql().map(str::to_owned),
            ranged && reads_newest && spec_selected(options, (source_name, spec)),
        ) else {
            continue;
        };
        let Ok(columns) = read_columns(spec) else {
            continue;
        };
        let named = spec.cursor.as_ref().map(|cursor| cursor.column.clone());
        let Some(column) = columns.iter().find(|column| {
            named
                .as_deref()
                .is_some_and(|name| column.name.eq_ignore_ascii_case(name))
        }) else {
            continue;
        };
        let Some(expression) = source_cursor(spec, &columns, Some(&column.output)) else {
            continue;
        };
        if options.plan_only {
            spec.source_newest = Some(SourceNewest::AtLoad);
            continue;
        }
        let (named, _) = existing_table((source_name, source), spec.clone(), listed);
        match holds_rows(&named, destinations.get(&spec.target)).await {
            Ok(true) => {}
            Ok(false) => continue,
            Err(problem) => {
                spec.source_newest = Some(SourceNewest::Failed(problem));
                continue;
            }
        }
        if reader.is_none() {
            reader = Some(open_source(project, source, 1).await?);
        }
        let Some(SourceReader::Session(session)) = &reader else {
            continue;
        };
        spec.source_newest = Some(
            match query_newest(
                session,
                (&sql, spec.row_filter.as_deref()),
                (&expression, &column.output),
            )
            .await
            {
                Ok(Some(value)) => SourceNewest::Value(value),
                Ok(None) => SourceNewest::Empty,
                Err(problem) if load_cancelled() && interrupt_error(&problem) => continue,
                Err(problem) => SourceNewest::Failed(problem),
            },
        );
    }
    Ok(specs)
}

/// The newest value of `expression`, a cursor of `cursor_type`, among the rows `sql` returns under `row_filter`, read on `session` in the form the destination's maximum is read in (see [`cursor_bound`]); `None` when it returns none, and why when the query fails.
async fn query_newest(
    session: &SessionDestination,
    (sql, row_filter): (&str, Option<&str>),
    (expression, cursor_type): (&str, &ColumnType),
) -> Result<Option<String>, String> {
    let value = match cursor_type {
        ColumnType::TimestampTz | ColumnType::TimestampNtz => CursorValue::EpochMicros {
            zoned: cursor_type == &ColumnType::TimestampTz,
        },
        ColumnType::Date => CursorValue::Date,
        _ => CursorValue::Plain,
    };
    let body = sql
        .trim_start()
        .trim_end_matches(|character: char| character == ';' || character.is_whitespace());
    let narrowed = row_filter
        .map(|condition| format!(" WHERE ({condition}\n)"))
        .unwrap_or_default();
    let newest = sql_adapter(session.connection.warehouse).render_cursor_text(expression, value);
    let query = format!("SELECT {newest} FROM ({body}\n) AS sqlload_source{narrowed}");
    let answers = source_text_rows(session, vec![query])
        .await
        .map_err(|(_, error)| error.to_string())?;
    let raw = answers
        .first()
        .and_then(|rows| rows.first())
        .and_then(|row| row.first().cloned().flatten());
    raw.map(|raw| cursor_bound(&raw, value, None)).transpose()
}

/// Whether `spec`'s destination table holds rows (in its share of a shared table), or why its count failed: a failed count blocks the table only once the plan finds rows in it (see [`source_trim`](crate::cursor_bounds::main::source_trim::source_trim)), so a table that doesn't exist yet still loads as a first load.
async fn holds_rows(spec: &TableSpec, destination: Option<&Destination>) -> Result<bool, String> {
    let Some(destination) = destination else {
        return Ok(false);
    };
    let scope = match spec.shared_destination {
        true => spec.constants.as_slice(),
        false => &[],
    };
    let query =
        sql_adapter(spec.warehouse).render_table_rows(&spec.destination, (scope, &spec.layout));
    let rows = single_text(destination, query)
        .await
        .map_err(|error| format!("the table's row count could not be read: {error}"))?
        .unwrap_or_default();
    Ok(rows.trim().parse::<u64>().is_ok_and(|rows| rows > 0))
}
