//! What the ClickHouse sink tests share: a model's query read through a caller's DuckDB session, sunk into a table another tool made in a test ClickHouse.

use std::path::Path;
use std::sync::{Arc, Mutex};

use sqlload_testkit::clickhouse::constants::{PASSWORD, USER};
use sqlload_testkit::clickhouse::main::run_client::run_client;
use sqlload_testkit::clickhouse::main::start_clickhouse::start_clickhouse;
use sqlload_testkit::clickhouse::models::ClickHouse;

use crate::adapters::session::errors::SessionError;
use crate::adapters::session::tests::helpers::{
    load, loaded, on_load_stack, run_sql, runtime, session_project,
};
use crate::adapters::session::tests::test_types::{
    Calls, ClickHouseSinkRun, ClickHouseSinkTestCase, DuckDbCaller, NamedSinkPlanTestCase,
    SinkOutcome, SinkServer, UnopenedCaller,
};
use crate::adapters::session::types::{CallerConnection, CallerSession};
use crate::column_types::models::Warehouse;
use crate::loader::main::connect_targets::connect_targets;
use crate::loader::main::plan_project::plan_project;
use crate::loader::main::render_plan::render_plan;
use crate::loader::models::PlanOptions;

/// The project sinking the query `sql` of a `session` source, with `settings`, into table `orders` of database `serving` of the ClickHouse on `port`.
fn sink_project(port: u16, (sql, settings): (&str, &str)) -> String {
    format!(
        "default_target = \"dev\"

[connections.serving]
kind = \"clickhouse\"
host = \"127.0.0.1\"
port = {port}
user = \"{USER}\"
password = \"{PASSWORD}\"

[targets.dev]
connection = \"serving\"
loader_schema = \"serving\"

[sources.shop]
kind = \"session\"
connection = \"caller\"
table_name = \"{{table}}\"

[sources.shop.tables.orders]
sql = \"{sql}\"
{settings}
"
    )
}

impl Drop for SinkServer {
    fn drop(&mut self) {
        let clickhouse = self.clickhouse.take();
        self.runtime.block_on(async move { drop(clickhouse) });
    }
}

impl SinkServer {
    pub(crate) fn server(&self) -> Result<&ClickHouse, String> {
        self.clickhouse
            .as_ref()
            .ok_or_else(|| "the server is stopped".to_owned())
    }
}

/// A ClickHouse server for a test.
pub(crate) fn clickhouse() -> Result<SinkServer, String> {
    let runtime = runtime()?;
    let clickhouse = runtime.block_on(start_clickhouse())?;
    Ok(SinkServer {
        clickhouse: Some(clickhouse),
        runtime,
    })
}

/// `query`'s output on `server`, trimmed.
pub(crate) fn clickhouse_rows(server: &SinkServer, query: &str) -> Result<String, String> {
    server
        .runtime
        .block_on(run_client(server.server()?, query, &[]))
        .map(|output| output.trim().to_owned())
}

/// `serving.orders`, made fresh on `clickhouse` by each of `setup`'s statements, then each of `runs` in turn (SQL run on the source, a DuckDB database, then a plan and a load of the sink through a caller's session on it): the table's [`SHAPE`] as made, and each run's plan text and failure (`""` when it loads).
pub(crate) fn sink_runs(
    clickhouse: &SinkServer,
    setup: &[&str],
    runs: &[ClickHouseSinkRun],
) -> Result<(String, Vec<(String, String)>), String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let source = folder.path().join("shop.duckdb");
    clickhouse_rows(clickhouse, "DROP DATABASE IF EXISTS serving SYNC")?;
    clickhouse_rows(clickhouse, "CREATE DATABASE serving")?;
    for statement in setup {
        clickhouse_rows(clickhouse, statement)?;
    }
    let made = clickhouse_rows(clickhouse, SHAPE)?;
    let outcomes = runs
        .iter()
        .map(|run| {
            run_sql(&source, run.change)?;
            let project = sink_project(clickhouse.server()?.port, (run.sql, run.settings));
            let plan = planned(&project, &source)?;
            let parsed = session_project(&project, (Warehouse::DuckDb, caller(&source)?))?;
            let outcomes = on_load_stack(move || runtime()?.block_on(load(&parsed)));
            Ok((plan, outcomes.and_then(loaded).err().unwrap_or_default()))
        })
        .collect::<Result<Vec<(String, String)>, String>>()?;
    Ok((made, outcomes))
}

/// A caller's session on the DuckDB database at `source`.
fn caller(source: &Path) -> Result<Arc<DuckDbCaller>, String> {
    let connection = duckdb::Connection::open(source).map_err(|error| error.to_string())?;
    Ok(Arc::new(DuckDbCaller {
        connection: Mutex::new(connection),
        calls: Calls::default(),
        fail_on: None,
    }))
}

impl CallerConnection for UnopenedCaller {
    fn open(&self) -> Result<Arc<dyn CallerSession>, SessionError> {
        Err(SessionError::new(
            "a plan from column names opened the caller's session",
        ))
    }

    fn describe(&self) -> String {
        "a caller that never opens".to_owned()
    }
}

/// `render_plan`'s text for `test_case`'s sink, made fresh on `server`, planned from its model's column names alone through a caller whose sessions never open.
pub(crate) fn named_sink_plan(
    server: &SinkServer,
    test_case: &NamedSinkPlanTestCase,
) -> Result<String, String> {
    clickhouse_rows(server, "DROP DATABASE IF EXISTS serving SYNC")?;
    clickhouse_rows(server, "CREATE DATABASE serving")?;
    for statement in test_case.setup {
        clickhouse_rows(server, statement)?;
    }
    let project = sink_project(
        server.server()?.port,
        ("SELECT * FROM orders", test_case.settings),
    );
    let options = PlanOptions {
        plan_only: true,
        session_columns: Some(
            test_case
                .names
                .iter()
                .map(|&name| name.to_owned())
                .collect(),
        ),
        ..PlanOptions::default()
    };
    planned_with(&project, (Arc::new(UnopenedCaller), options))
}

/// `render_plan`'s text for `project`, planned through a caller's session on the DuckDB database at `source`.
fn planned(project: &str, source: &Path) -> Result<String, String> {
    planned_with(project, (caller(source)?, PlanOptions::default()))
}

/// `render_plan`'s text for `project`, planned through `caller` with `options`.
fn planned_with(
    project: &str,
    (caller, options): (Arc<dyn CallerConnection>, PlanOptions),
) -> Result<String, String> {
    let parsed = session_project(project, (Warehouse::DuckDb, caller))?;
    on_load_stack(move || {
        runtime()?.block_on(async {
            let destinations = connect_targets(&parsed)
                .await
                .map_err(|error| error.to_string())?;
            let plan = plan_project(&parsed, &destinations, &options)
                .await
                .map_err(|error| error.to_string())?;
            Ok(render_plan(&plan, true).0.join("\n"))
        })
    })
}

/// `serving.orders`'s layout as ClickHouse reports it: its engine and sort and partition keys, its columns other than SQLLoad's with their types, its skip indexes and its projections with their queries.
pub(crate) const SHAPE: &str = "SELECT concat((SELECT engine || ' sorted by ' || sorting_key || if(partition_key = '', '', ' partitioned by ' || partition_key) FROM system.tables WHERE database = 'serving' AND name = 'orders'), ' | ', (SELECT arrayStringConcat(groupArray(name || ' ' || type), ', ') FROM (SELECT name, type FROM system.columns WHERE database = 'serving' AND table = 'orders' AND NOT startsWith(name, '_sqlload_') ORDER BY position)), ' | ', (SELECT arrayStringConcat(groupArray(name), ', ') FROM (SELECT name FROM system.data_skipping_indices WHERE database = 'serving' AND table = 'orders' ORDER BY name)), ' | ', (SELECT arrayStringConcat(groupArray(name || ': ' || query), ', ') FROM (SELECT name, query FROM system.projections WHERE database = 'serving' AND table = 'orders' ORDER BY name)))";

/// `test_case`'s sink run on `server`: its last run's plan and failure, the table's rows by `rows_query` and its [`SHAPE`] after, and the shape it is expected to have (the case's, else the one it was made with); fails naming an earlier run that failed.
pub(crate) fn sink_outcome(
    server: &SinkServer,
    test_case: &ClickHouseSinkTestCase,
    rows_query: &str,
) -> Result<SinkOutcome, String> {
    let (made, mut runs) = sink_runs(server, test_case.setup, test_case.runs)?;
    let (plan, failure) = runs.pop().unwrap_or_default();
    let earlier: Vec<String> = runs
        .into_iter()
        .map(|(_, failure)| failure)
        .filter(|failure| !failure.is_empty())
        .collect();
    earlier
        .is_empty()
        .then_some(())
        .ok_or_else(|| format!("an earlier run failed: {earlier:?}"))?;
    let expected_shape = Some(test_case.expected_shape)
        .filter(|shape| !shape.is_empty())
        .map_or(made, str::to_owned);
    Ok(SinkOutcome {
        rows: clickhouse_rows(server, rows_query)?,
        shape: clickhouse_rows(server, SHAPE)?,
        plan,
        failure,
        expected_shape,
    })
}

/// Whether `text` holds each of `pieces`, in turn.
pub(crate) fn holds_in_order(text: &str, pieces: &[&str]) -> bool {
    pieces
        .iter()
        .try_fold(text, |rest, piece| {
            rest.find(piece).map(|at| &rest[at + piece.len()..])
        })
        .is_some()
}

/// Whether `failure` holds `expected`, and is empty exactly when it is.
pub(crate) fn failed_as(failure: &str, expected: &str) -> bool {
    failure.contains(expected) && failure.is_empty() == expected.is_empty()
}
