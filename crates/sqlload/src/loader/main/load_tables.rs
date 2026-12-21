//! Load every unblocked table of a plan, reporting each table's outcome.

use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use crate::committed_rows::main::with_committed::with_committed;
use crate::committed_rows::types::{CommittedRows, CommittedTotal};
use crate::load_cancel::main::with_cancel::with_cancel;
use crate::load_cancel::models::LoadCancel;
use crate::loader::_helpers::destination::clean_stages;
use crate::loader::_helpers::destination::clean_staging;
use crate::loader::_helpers::table_queue::{
    TableQueue, emit_outcome, follow_tables, shared_destinations, shared_project, shared_run,
    thread_count, unreserved, watch_load,
};
use crate::loader::models::{LoadRun, ProjectPlan, TableOutcome, TablePlan};
use crate::memory_budget::main::run_stopped::run_stopped;
use crate::table_done::main::with_table_done::with_table_done;
use crate::table_done::types::TableDone;

/// Load each unblocked table, Python tables through `host`, each on a thread of its own, up to `concurrency` at once, or fewer when the memory budget's table shares don't fit that many (one table's batches commit one at a time), none starting while the watchdog holds the load at 80% of its budget, so tables use several cores (decoding, masking and metadata included) and a slow one never holds up the others; tables of a Python source sharing a client run one at a time unless it sets `parallel_tables`. A table that fails is reported and the others still load, unless `--fail-fast` starts no table after it (those not started, `postgres_cdc` sources' included, are reported skipped); outcomes are in plan order. When the memory watchdog stops the run, the tables running fail and none other starts. When `options.cancel` is cancelled, none other starts and each one running stops before its next write or commit, a statement running on its own DuckDB, MotherDuck or Postgres connection interrupted (see [`LoadCancel`](crate::load_cancel::models::LoadCancel)), every one of them failing as cancelled. Load folders and staging tables crashed runs left are removed first. Given a shared memory budget its project reserved nothing from yet, the load then reserves its memory from it, waiting until it fits (or until the load is dropped), gives its DuckDB targets their reserved share, and the budget's one watchdog keeps it under the budget with the process's other loads; a load the budget can never hold fails every table. `postgres_cdc` sources load after the other tables, each as one unit. Given `follow` (`load --follow`), the plan's one `postgres_cdc` source is followed instead until it is cancelled (see [`follow_tables`]). Given `committed`, it is called after each commit with the rows this load has committed so far, from whichever table's thread committed; the totals it hears never go down, and a table whose rows land only when it swaps in (`replace`, `recreate`, a `--reload` rebuild, a files folder swap) adds them once, at its swap, and an unnested source's child tables add none. Given `table_done`, it is called once for each table as that table finishes, with its outcome (loaded, failed, or not started), from the load's coordinating task, so a caller can start what depends on one table without waiting for the rest.
pub async fn load_tables(
    run: &LoadRun<'_>,
    plan: &ProjectPlan,
    follow: Option<&CancellationToken>,
    (committed, table_done): (Option<CommittedRows>, Option<TableDone>),
) -> Vec<TableOutcome> {
    let total: Option<Arc<CommittedTotal>> =
        committed.map(|heard| Arc::new((std::sync::Mutex::new(0), heard)));
    with_table_done(
        table_done,
        with_committed(
            total.clone(),
            Box::pin(load_counted(run, plan, follow, total)),
        ),
    )
    .await
}

/// [`load_tables`] with the load's committed `total`, which its tables' threads add to.
async fn load_counted(
    run: &LoadRun<'_>,
    plan: &ProjectPlan,
    follow: Option<&CancellationToken>,
    total: Option<Arc<CommittedTotal>>,
) -> Vec<TableOutcome> {
    clean_stages(run, plan).await;
    clean_staging(run, plan).await;
    if let Some(stop) = follow {
        return follow_tables(run, plan, stop).await;
    }
    let reserved = match shared_project(run, plan).await {
        Some(Ok(project)) => shared_destinations(&project, run.destinations)
            .map(|(destinations, held)| Some((project, destinations, held))),
        Some(Err(problem)) => Err(problem),
        None => Ok(None),
    };
    match reserved {
        Ok(Some((project, destinations, _held))) => {
            let reserved = LoadRun {
                project: &project,
                destinations: &destinations,
                host: run.host.clone(),
                options: run.options,
            };
            load_queued(&reserved, plan, total).await
        }
        Err(problem) => unreserved(run, plan, &problem),
        Ok(None) => load_queued(run, plan, total).await,
    }
}

/// Load the plan's tables through the queue, then its `postgres_cdc` sources, under the run's memory guard.
async fn load_queued(
    run: &LoadRun<'_>,
    plan: &ProjectPlan,
    total: Option<Arc<CommittedTotal>>,
) -> Vec<TableOutcome> {
    let captured = plan;
    let plan = &plan.uncaptured();
    let guard = watch_load(run);
    let threads = thread_count(run);
    let shared = shared_run(run, guard.clone());
    let mut queue = TableQueue::new(run.project, plan, run.options.fail_fast);
    queue
        .load_all(threads, (shared, guard.clone()), total)
        .await;
    let stopped = guard
        .as_ref()
        .is_some_and(|guard| guard.run_stopped.is_cancelled());
    let cancelled = (run.options.cancel.as_ref()).is_some_and(LoadCancel::is_cancelled);
    let unstarted: Option<fn(&TablePlan) -> TableOutcome> =
        match (run_stopped() || stopped, cancelled) {
            (true, _) => Some(TableOutcome::run_stopped),
            (false, true) => Some(TableOutcome::cancelled),
            (false, false) => None,
        };
    let cdc = match unstarted {
        Some(outcome) => (captured.tables.iter())
            .filter(|table| table.spec.cdc.is_some() && table.schema.blocked.is_none())
            .map(outcome)
            .inspect(emit_outcome)
            .collect(),
        None => {
            with_cancel(
                run.options.cancel.clone(),
                queue.cdc_outcomes(run, captured),
            )
            .await
        }
    };
    let mut outcomes = queue.outcomes();
    outcomes.extend(cdc);
    outcomes
}
