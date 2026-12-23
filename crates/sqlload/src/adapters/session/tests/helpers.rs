use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use arrow_array::{
    ArrayRef, Decimal128Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};

use crate::adapters::bigquery::models::{BigQueryDestination, BigQueryLink};
use crate::adapters::clickhouse::models::{ClickHouseDestination, ClickHouseHttp, ClickHouseLink};
use crate::adapters::contract::models::{TableName, WriteMode, WriteTarget};
use crate::adapters::contract::types::TableWriter;
use crate::adapters::databricks::_helpers::session::link::removes_folders;
use crate::adapters::databricks::models::{DatabricksDestination, DatabricksLink};
use crate::adapters::dispatch::main::route::check_reach::check_reach;
use crate::adapters::dispatch::main::route::writer_accepts::writer_accepts;
use crate::adapters::dispatch::main::session::_caller_destination::caller_destination;
use crate::adapters::dispatch::main::write::open_table_writer::open_table_writer;
use crate::adapters::dispatch::models::Destination;
use crate::adapters::duckdb::main::_open_duckdb::open_duckdb;
use crate::adapters::postgres::models::{PostgresDestination, PostgresLink, PostgresOwn};
use crate::adapters::session::constants::{
    DATABRICKS_ROUTE, DEFAULT_ROUTE, IN_PLACE_ROUTE, MOTHERDUCK_ROUTE, SESSION_CALLS,
    SESSION_SOURCE_ROUTE, SNOWFLAKE_STAGE_ROUTE, SOURCE_SESSION_KINDS, UNSUPPORTED_ROUTES,
    VOLUME_FOLDERS_ROUTE,
};
use crate::adapters::session::errors::SessionError;
use crate::adapters::session::main::_connect_session::connect_session;
use crate::adapters::session::models::{Primitive, SessionConnection};
use crate::adapters::session::tests::test_types::{
    ArrowRow, ArrowSourceCaller, ArrowSourceSession, Calls, DuckDbCaller, DuckDbSession,
    RecordingCaller, RecordingSession, SnowflakeRow, SnowflakeSourceCaller, SnowflakeSourceSession,
};
use crate::adapters::session::tests::test_types::{
    Capability, ReadChecks, SessionCallsTestCase, SessionLoad, SessionParityTestCase,
};
use crate::adapters::session::types::{CallerConnection, CallerSession};
use crate::adapters::snowflake::main::stage::_forced_stage::forced_stage;
use crate::adapters::snowflake::main::stage::_writer_accepts::writer_accepts as snowflake_accepts;
use crate::adapters::snowflake::models::{ForcedStage, StageRoute};
use crate::bigquery_api::models::BigQueryClient;
use crate::column_types::models::{ColumnType, Warehouse};
use crate::databricks_api::models::DatabricksClient;
use crate::loader::main::apply_project::apply_project;
use crate::loader::main::connect_targets::connect_targets;
use crate::loader::main::debug_project::debug_project;
use crate::loader::main::load_tables::load_tables;
use crate::loader::main::plan_project::plan_project;
use crate::loader::main::render_plan::render_plan;
use crate::loader::models::{LoadRun, PlanOptions};
use crate::project::main::parse_project::parse_project;
use crate::project::main::parse_python_project::parse_python_project;
use crate::project::models::ProjectConfig;
use crate::project::models::{LoadMethod, MotherDuckLoadMethod};
use crate::routing::models::{Store, WriterAccepts};
use crate::schema_plan::models::{ColumnOrigin, DesiredColumn};
use crate::sql_api::models::SqlRows;
use sqlload_auth::auth::models::Secret;
use sqlload_auth::google_identity::models::{CredentialOrigin, GoogleCredentials, Signer};
use sqlload_auth::http::main::install_tls_provider::install_tls_provider;

/// Each table's loaded rows, or why it failed, by table.
pub(crate) type Outcomes = BTreeMap<String, Result<u64, String>>;

/// The source's `orders` table at the start: two rows.
const ORDERS: &str = "CREATE TABLE orders (id INTEGER PRIMARY KEY, name VARCHAR, updated_at TIMESTAMP);
INSERT INTO orders VALUES (1, 'first', '2026-01-01 00:00:00'), (2, 'second', '2026-01-02 00:00:00');";

/// The loaded table's rows, as `id:name` by id.
const LOADED_ROWS: &str = "SELECT id, name FROM raw.shop__orders ORDER BY id";

/// The loaded table's data columns, in order.
const LOADED_COLUMNS: &str = "SELECT column_name FROM information_schema.columns WHERE table_schema = 'raw' AND table_name = 'shop__orders' AND NOT starts_with(column_name, '_sqlload_') ORDER BY ordinal_position";

/// The table every load test loads.
const LOADED_TABLE: &str = "raw.shop__orders";

/// How a query that counts rows starts; a null-cursor check's has `IS NULL` too.
const COUNT: &str = "SELECT COUNT(*)";

/// The stack a load needs in a debug build, as the command line gives it.
const LOAD_STACK_BYTES: usize = 8 * 1024 * 1024;

impl CallerConnection for DuckDbCaller {
    fn open(&self) -> Result<Arc<dyn CallerSession>, SessionError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SessionError::new("the connection's lock is poisoned"))?
            .try_clone()
            .map_err(|error| SessionError::new(error.to_string()))?;
        Ok(Arc::new(DuckDbSession {
            connection: Mutex::new(connection),
            calls: self.calls.clone(),
            fail_on: self.fail_on.clone(),
        }))
    }

    fn describe(&self) -> String {
        "a test's DuckDB".to_owned()
    }

    fn supports(&self, primitive: Primitive) -> bool {
        primitive == Primitive::ExecuteBound
    }
}

impl CallerSession for DuckDbSession {
    fn execute(&self, statement: &str) -> Result<(), SessionError> {
        record(&self.calls, statement.to_owned())?;
        let refused = self
            .fail_on
            .as_deref()
            .is_some_and(|fail_on| statement.contains(fail_on));
        refused
            .then(|| SessionError::new(format!("refused for the test: {statement}")))
            .map_or(Ok(()), Err)?;
        self.connection
            .lock()
            .map_err(|_| SessionError::new("the session's lock is poisoned"))?
            .execute_batch(statement)
            .map_err(|error| SessionError::new(error.to_string()))
    }

    fn query_text(&self, query: &str) -> Result<Vec<Vec<Option<String>>>, SessionError> {
        record(&self.calls, query.to_owned())?;
        let connection = self
            .connection
            .lock()
            .map_err(|_| SessionError::new("the session's lock is poisoned"))?;
        texts(&connection, query).map_err(|error| SessionError::new(error.to_string()))
    }

    fn execute_bound(&self, statement: &str, parameters: &[String]) -> Result<(), SessionError> {
        record(&self.calls, statement.to_owned())?;
        self.connection
            .lock()
            .map_err(|_| SessionError::new("the session's lock is poisoned"))?
            .execute(statement, duckdb::params_from_iter(parameters))
            .map(|_| ())
            .map_err(|error| SessionError::new(error.to_string()))
    }
}

impl CallerConnection for RecordingCaller {
    fn open(&self) -> Result<Arc<dyn CallerSession>, SessionError> {
        Ok(Arc::new(RecordingSession {
            calls: self.calls.clone(),
            autocommit: self.autocommit,
            references: self.references.clone(),
        }))
    }

    fn describe(&self) -> String {
        "a recording".to_owned()
    }

    fn supports(&self, primitive: Primitive) -> bool {
        self.supports
            .as_ref()
            .is_none_or(|supports| supports.contains(&primitive))
    }
}

impl CallerSession for RecordingSession {
    fn execute(&self, statement: &str) -> Result<(), SessionError> {
        record(&self.calls, statement.to_owned())
    }

    fn query_text(&self, query: &str) -> Result<Vec<Vec<Option<String>>>, SessionError> {
        record(&self.calls, query.to_owned())?;
        let answer = self
            .autocommit
            .filter(|_| query.contains("AUTOCOMMIT"))
            .map(|value| vec![Some("AUTOCOMMIT".to_owned()), Some(value.to_owned())]);
        let asks_references = query.contains("pg_constraint con");
        let references = self.references.iter().filter(|_| asks_references).cloned();
        Ok(answer.into_iter().chain(references).collect())
    }

    fn query_named(&self, query: &str) -> Result<SqlRows, SessionError> {
        record(&self.calls, query.to_owned())?;
        let answer = NAMED_ANSWERS
            .iter()
            .find(|(asked, _, _)| query.starts_with(asked))
            .map(|(_, column, value)| SqlRows {
                columns: vec![(*column).to_owned()],
                rows: vec![vec![Some((*value).to_owned())]],
            });
        Ok(answer.unwrap_or_default())
    }

    fn copy_in(&self, statement: &str, data: &[u8]) -> Result<(), SessionError> {
        let signature = String::from_utf8_lossy(data.get(..6).unwrap_or_default()).into_owned();
        record(&self.calls, format!("{statement} <- {signature}"))
    }

    fn write_rows(
        &self,
        statement: &str,
        _parameters: &[(String, String)],
    ) -> Result<u64, SessionError> {
        record(&self.calls, statement.to_owned()).map(|()| 0)
    }

    fn remove_volume_directory(&self, path: &str) -> Result<(), SessionError> {
        record(&self.calls, format!("remove_volume_directory {path}"))
    }

    fn load_parquet(&self, table: &TableName, file: &Path) -> Result<(), SessionError> {
        let exists = file.exists();
        record(
            &self.calls,
            format!(
                "load_parquet {}.{} exists={exists}",
                table.schema, table.table
            ),
        )
    }
}

/// What a recording session answers a query by name with, by how the query starts: its one column and value.
const NAMED_ANSWERS: [(&str, &str, &str); 2] = [
    ("SHOW EXTERNAL LOCATIONS", "url", "s3://lake/raw/"),
    ("COPY INTO", "num_inserted_rows", "2"),
];

/// Add `call` to `calls`.
fn record(calls: &Calls, call: String) -> Result<(), SessionError> {
    calls
        .lock()
        .map_err(|_| SessionError::new("the calls' lock is poisoned"))?
        .push(call);
    Ok(())
}

/// `query`'s rows on `connection`, each value as text.
fn texts(
    connection: &duckdb::Connection,
    query: &str,
) -> Result<Vec<Vec<Option<String>>>, duckdb::Error> {
    let wrapped = format!("SELECT CAST(COLUMNS(*) AS VARCHAR) FROM ({query}) AS q");
    let mut statement = connection.prepare(&wrapped)?;
    let rows = statement.query_map([], |row| {
        (0..row.as_ref().column_count())
            .map(|index| row.get::<_, Option<String>>(index))
            .collect::<Result<Vec<Option<String>>, duckdb::Error>>()
    })?;
    rows.collect()
}

/// Run `setup` on the DuckDB database file at `path`, creating it.
pub(crate) fn run_sql(path: &Path, setup: &str) -> Result<(), String> {
    duckdb::Connection::open(path)
        .and_then(|connection| connection.execute_batch(setup))
        .map_err(|error| error.to_string())
}

/// A project loading `source`'s `main.orders` (with `settings`) into the target on the caller's connection, in schema `raw`.
fn orders_project(source: &Path, settings: &str) -> String {
    format!(
        "default_target = \"dev\"

[connections.shop_file]
kind = \"duckdb\"
database = {source:?}

[targets.dev]
connection = \"caller\"
loader_schema = \"raw\"

[sources.shop]
kind = \"duckdb\"
connection = \"shop_file\"
include = [\"main.orders\"]

[sources.shop.tables.\"main.orders\"]
{settings}
",
        source = source.display().to_string()
    )
}

/// `project`'s TOML parsed with a caller's connection attached as `caller`, on `warehouse`.
fn session_project(
    project: &str,
    caller: (Warehouse, Arc<dyn CallerConnection>),
) -> Result<ProjectConfig, String> {
    session_project_with(project, caller, (None, serde_json::Map::new()))
}

/// [`session_project`], the attached connection naming `database` and passing `options`.
pub(crate) fn session_project_with(
    project: &str,
    (warehouse, caller): (Warehouse, Arc<dyn CallerConnection>),
    (database, options): (Option<String>, serde_json::Map<String, serde_json::Value>),
) -> Result<ProjectConfig, String> {
    let sessions = BTreeMap::from([(
        "caller".to_owned(),
        SessionConnection {
            options,
            warehouse,
            motherduck: false,
            database,
            caller,
        },
    )]);
    parse_python_project(
        project,
        &crate::project::tests::helpers::no_libpq_environment,
        (&[], sessions),
    )
    .map_err(|error| error.to_string())
}

/// Plan, apply and load `project`: each table's outcome, or the plan's problems.
async fn load(project: &ProjectConfig) -> Result<Outcomes, String> {
    let destinations = connect_targets(project)
        .await
        .map_err(|error| error.to_string())?;
    let options = PlanOptions::default();
    let plan = plan_project(project, &destinations, &options)
        .await
        .map_err(|error| error.to_string())?;
    let problems = plan.problems.join("\n");
    plan.problems.is_empty().then_some(()).ok_or(problems)?;
    apply_project(&plan, &destinations)
        .await
        .map_err(|error| error.to_string())?;
    let run = LoadRun {
        project,
        destinations: &destinations,
        host: None,
        options: &options,
    };
    Ok(load_tables(&run, &plan, None, (None, None))
        .await
        .into_iter()
        .map(|outcome| (outcome.table, outcome.loaded.map(|loaded| loaded.rows)))
        .collect())
}

/// Load `project`'s text through a fake caller on the target database at `target`, which fails the first statement containing `fail_on`: each table's outcome, and every call the caller's sessions got.
pub(crate) fn load_through(
    project: &str,
    target: &Path,
    fail_on: Option<&str>,
) -> Result<(Outcomes, Vec<String>), String> {
    let calls: Calls = Arc::default();
    let connection = duckdb::Connection::open(target).map_err(|error| error.to_string())?;
    let caller = Arc::new(DuckDbCaller {
        connection: Mutex::new(connection),
        calls: calls.clone(),
        fail_on: fail_on.map(str::to_owned),
    });
    let parsed = session_project(project, (Warehouse::DuckDb, caller))?;
    let outcomes = on_load_stack(move || runtime()?.block_on(load(&parsed)))?;
    let calls = calls.lock().map_err(|_| "poisoned".to_owned())?.clone();
    Ok((outcomes, calls))
}

/// Whether every table loaded; fails naming the first that did not.
pub(crate) fn loaded(outcomes: Outcomes) -> Result<(), String> {
    outcomes
        .into_iter()
        .map(|(table, outcome)| outcome.map_err(|error| format!("{table}: {error}")))
        .collect::<Result<Vec<u64>, String>>()
        .map(|_| ())
}

/// `query`'s rows on the database at `path`, each row's values joined by `:`.
pub(crate) fn rows_at(path: &Path, query: &str) -> Result<Vec<String>, String> {
    let connection = duckdb::Connection::open(path).map_err(|error| error.to_string())?;
    let rows = texts(&connection, query).map_err(|error| error.to_string())?;
    Ok(rows
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(Option::unwrap_or_default)
                .collect::<Vec<String>>()
                .join(":")
        })
        .collect())
}

/// The source and target files of a test in `folder`, the source holding [`ORDERS`].
pub(crate) fn orders_files(folder: &Path) -> Result<(PathBuf, PathBuf), String> {
    let (source, target) = (folder.join("shop.duckdb"), folder.join("warehouse.duckdb"));
    run_sql(&source, ORDERS)?;
    run_sql(&target, "SELECT 1")?;
    Ok((source, target))
}

/// The loaded table's rows after a load of `settings`, `change` to the source and a second load, both through a caller's session.
pub(crate) fn twice_loaded(settings: &str, change: &str) -> Result<Vec<String>, String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let (source, target) = orders_files(folder.path())?;
    let project = orders_project(&source, settings);
    loaded(load_through(&project, &target, None)?.0).map_err(|error| format!("load 1, {error}"))?;
    run_sql(&source, change)?;
    loaded(load_through(&project, &target, None)?.0).map_err(|error| format!("load 2, {error}"))?;
    rows_at(&target, LOADED_ROWS)
}

/// After a load of `settings` and the source gaining a `status` column: whether a second load loaded the table, and its data columns.
pub(crate) fn after_new_column(settings: &str) -> Result<(bool, Vec<String>), String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let (source, target) = orders_files(folder.path())?;
    let project = orders_project(&source, settings);
    loaded(load_through(&project, &target, None)?.0).map_err(|error| format!("load 1, {error}"))?;
    run_sql(
        &source,
        "ALTER TABLE orders ADD COLUMN status VARCHAR; INSERT INTO orders VALUES (3, 'third', '2026-01-03 00:00:00', 'open');",
    )?;
    let (outcomes, _) = load_through(&project, &target, None)?;
    let second = matches!(outcomes.get(LOADED_TABLE), Some(Ok(_)));
    Ok((second, rows_at(&target, LOADED_COLUMNS)?))
}

/// After a load of `settings`, `change` to the source, and a second load whose `COMMIT` the session refuses: the statement sent after the refused `COMMIT`, and the loaded table's rows.
pub(crate) fn refused_commit(
    settings: &str,
    change: &str,
) -> Result<(String, Vec<String>), String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let (source, target) = orders_files(folder.path())?;
    let project = orders_project(&source, settings);
    loaded(load_through(&project, &target, None)?.0).map_err(|error| format!("load 1, {error}"))?;
    run_sql(&source, change)?;
    let (outcomes, calls) = load_through(&project, &target, Some("COMMIT"))?;
    loaded(outcomes)
        .is_err()
        .then_some(())
        .ok_or("the refused load succeeded")?;
    let next = calls
        .iter()
        .skip_while(|call| !call.contains("COMMIT"))
        .nth(1)
        .cloned()
        .ok_or_else(|| format!("nothing followed a COMMIT: {calls:?}"))?;
    Ok((next, rows_at(&target, LOADED_ROWS)?))
}

/// Write one batch of two rows (`id`, `name`) through a writer on `warehouse`'s session, its caller declaring `supports` (`None` for every call), then load the batch: every call the session got, the writer's folder written `<folder>` (and on Windows the separator after it `/`), as plain or as a SQL literal writes it.
pub(crate) fn written_batch(
    warehouse: Warehouse,
    options: &str,
    supports: Option<&[Primitive]>,
) -> Result<Vec<String>, String> {
    let caller = Arc::new(RecordingCaller {
        supports: supports.map(<[Primitive]>::to_vec),
        ..RecordingCaller::default()
    });
    let calls = caller.calls.clone();
    let connection = SessionConnection {
        options: serde_json::from_str(options).map_err(|error| error.to_string())?,
        warehouse,
        motherduck: false,
        database: Some("analytics".to_owned()),
        caller,
    };
    let column = |name: &str, column_type: ColumnType| DesiredColumn {
        name: name.to_owned(),
        column_type,
        origin: ColumnOrigin::Source,
    };
    let columns = [
        column("id", ColumnType::Int),
        column("name", ColumnType::Text),
    ];
    let table = TableName {
        database: Some("analytics".to_owned()),
        schema: "raw".to_owned(),
        table: "orders".to_owned(),
    };
    let staging = TableName {
        table: "orders__sqlload_staging_1".to_owned(),
        ..table.clone()
    };
    let target = WriteTarget {
        table: &table,
        staging: Some(&staging),
        columns: &columns,
        write_columns: &columns,
        compat: crate::load_naming::models::Compat::default(),
        load_id: "load1",
        batch: 1,
        direct: false,
        builds: false,
        constants: &[],
    };
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        (
            "name",
            Arc::new(StringArray::from(vec!["first", "second"])) as ArrayRef,
        ),
    ])
    .map_err(|error| error.to_string())?;
    on_load_stack(move || {
        runtime()?.block_on(async {
            let session = connect_session(&connection, None)
                .await
                .map_err(|error| error.to_string())?;
            let destination = caller_destination(&no_project()?, session, "raw")
                .await
                .map_err(|error| error.to_string())?;
            let mut writer = open_table_writer(&destination, forced_route(&destination))
                .map_err(|error| error.to_string())?;
            writer
                .write_batch(&target, batch)
                .await
                .map_err(|error| error.to_string())?;
            writer
                .finish_files(&target)
                .await
                .map_err(|error| error.to_string())?;
            writer
                .load_batch(&target)
                .await
                .map_err(|error| error.to_string())?;
            Ok::<(), String>(())
        })
    })?;
    let calls = calls.lock().map_err(|_| "poisoned".to_owned())?.clone();
    // The folder a writer puts its files in, as the call naming a file spells it: a SQL literal doubles a Windows path's backslashes, the separator before the file name among them.
    let Some(folder) = calls.iter().find_map(|call| {
        let (_, path) = call.split_once("file://")?;
        let (folder, _) = path.split_once("part-")?;
        Some(folder.trim_end_matches(['/', '\\']).to_owned())
    }) else {
        return Ok(calls);
    };
    Ok(calls
        .into_iter()
        .map(|call| {
            call.replace(&folder, "<folder>")
                .replace("<folder>\\\\", "<folder>/")
        })
        .collect())
}

/// A runtime whose threads have the stack a load needs in a debug build.
pub(crate) fn runtime() -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(LOAD_STACK_BYTES)
        .build()
        .map_err(|error| error.to_string())
}

/// `body` run on a thread with the stack a load needs in a debug build, as the command line runs a load.
pub(crate) fn on_load_stack<T: Send>(
    body: impl FnOnce() -> Result<T, String> + Send,
) -> Result<T, String> {
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(LOAD_STACK_BYTES)
            .spawn_scoped(scope, body)
            .map_err(|error| error.to_string())?
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

/// `texts` as owned strings, as expected values compare with results.
pub(crate) fn owned(texts: &[&str]) -> Vec<String> {
    texts.iter().map(|text| (*text).to_owned()).collect()
}

/// A project with no connections, for a session whose options name none.
fn no_project() -> Result<ProjectConfig, String> {
    crate::project::main::parse_project::parse_project("", &|_| None)
        .map_err(|error| error.to_string())
}

/// Why `project`'s TOML, with a recording caller's connection attached as `caller`, does not parse; `None` when it does.
pub(crate) fn caller_parse_problem(project: &str) -> Option<String> {
    session_project(
        project,
        (Warehouse::DuckDb, Arc::new(RecordingCaller::default())),
    )
    .err()
}

/// Why a session on `warehouse` that says its autocommit is `autocommit` is refused when it opens; `None` when it opens.
pub(crate) fn autocommit_refusal(
    warehouse: Warehouse,
    autocommit: Option<&'static str>,
) -> Result<Option<String>, String> {
    let caller = Arc::new(RecordingCaller {
        calls: Arc::default(),
        autocommit,
        references: Vec::new(),
        supports: None,
    });
    let connection = SessionConnection {
        options: serde_json::Map::new(),
        warehouse,
        motherduck: false,
        database: Some("analytics".to_owned()),
        caller,
    };
    on_load_stack(move || {
        Ok(runtime()?
            .block_on(connect_session(&connection, None))
            .err()
            .map(|error| error.to_string()))
    })
}

/// What the checks before a write in `mode` into an existing Postgres table through a caller's session refuse and warn of, when one foreign key references it with `reference`: its action, whether it is deferred, and whether it is the table's own.
pub(crate) fn reference_checks(
    (action, deferred, own): (&str, bool, bool),
    mode: WriteMode,
) -> Result<(Vec<String>, Vec<String>), String> {
    use crate::adapters::dispatch::main::session::write_problems::write_problems;

    let text = |value: &str| Some(value.to_owned());
    let flag = |value: bool| Some(value.to_string());
    let caller = Arc::new(RecordingCaller {
        calls: Arc::default(),
        autocommit: None,
        references: vec![vec![
            text("shop.order_lines"),
            text("order_lines_order_fkey"),
            text(action),
            flag(deferred),
            flag(own),
        ]],
        supports: None,
    });
    let connection = SessionConnection {
        options: serde_json::Map::new(),
        warehouse: Warehouse::Postgres,
        motherduck: false,
        database: None,
        caller,
    };
    let table = TableName {
        database: None,
        schema: "shop".to_owned(),
        table: "orders".to_owned(),
    };
    on_load_stack(move || {
        runtime()?.block_on(async {
            let session = connect_session(&connection, None)
                .await
                .map_err(|error| error.to_string())?;
            let destination = Destination::Postgres(Box::new(PostgresDestination {
                ddl: session.ddl.clone(),
                link: PostgresLink::Caller(Box::new(session)),
            }));
            write_problems(&destination, &table, (&mode, true, false))
                .await
                .map_err(|error| error.to_string())
        })
    })
}

/// A `replace`.
pub(crate) fn replace_mode() -> WriteMode {
    WriteMode::Replace
}

/// A `delete_insert` on `updated_at`.
pub(crate) fn delete_insert_mode() -> WriteMode {
    WriteMode::DeleteInsert {
        cursor_column: Some("updated_at".to_owned()),
        from: None,
        to: None,
        values: Vec::new(),
        null_cursors: false,
        replace_key: Vec::new(),
        not_null_keys: Vec::new(),
    }
}

/// One case for each route SQLLoad's own connections take, on every warehouse: each `Warehouse`, and each `LoadMethod` and `MotherDuckLoadMethod` variant, is listed by an exhaustive match, so a new one fails to compile here until it has a case.
pub(crate) fn parity_cases() -> Result<Vec<SessionParityTestCase>, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    let mut cases: Vec<SessionParityTestCase> = Vec::new();
    for warehouse in every_warehouse() {
        for (route, own, session) in warehouse_routes(warehouse)? {
            let (options, motherduck) = session;
            let session = runtime.block_on(session_capability(warehouse, motherduck, options));
            let kind = match (warehouse, route.starts_with("motherduck")) {
                (Warehouse::DuckDb, true) => "motherduck",
                _ => warehouse_kind(warehouse),
            };
            let route = route.trim_start_matches("motherduck ").to_owned();
            cases.push(SessionParityTestCase {
                description: format!("{kind}: {route}"),
                expected_reason: UNSUPPORTED_ROUTES
                    .iter()
                    .find(|declared| declared.warehouse == kind && declared.route == route)
                    .map(|declared| declared.reason),
                own,
                session,
            });
        }
    }
    Ok(cases)
}

/// Every warehouse SQLLoad loads into.
fn every_warehouse() -> Vec<Warehouse> {
    let all = [
        Warehouse::Snowflake,
        Warehouse::DuckDb,
        Warehouse::Parquet,
        Warehouse::Databricks,
        Warehouse::BigQuery,
        Warehouse::Postgres,
        Warehouse::ClickHouse,
    ];
    for warehouse in all {
        match warehouse {
            Warehouse::Snowflake
            | Warehouse::DuckDb
            | Warehouse::Parquet
            | Warehouse::Databricks
            | Warehouse::BigQuery
            | Warehouse::Postgres
            | Warehouse::ClickHouse => {}
        }
    }
    all.to_vec()
}

/// `kind` of a connection to `warehouse`, as `SessionConnection::kind` spells it.
fn warehouse_kind(warehouse: Warehouse) -> &'static str {
    connection_kind(warehouse, false)
}

/// `kind` of a connection to `warehouse`, MotherDuck's when `motherduck`, as `SessionConnection::kind` spells it.
fn connection_kind(warehouse: Warehouse, motherduck: bool) -> &'static str {
    SessionConnection {
        warehouse,
        motherduck,
        database: None,
        caller: Arc::new(RecordingCaller::default()),
        options: serde_json::Map::new(),
    }
    .kind()
}

/// A route's name, its capability on SQLLoad's own connection, and the session's settings for it: the connection's options and whether it is MotherDuck's.
type Route = (String, Capability, (Options, bool));

/// A connection's SQLLoad keys, as a caller passes them.
type Options = serde_json::Map<String, serde_json::Value>;

/// Each route SQLLoad's own connection to `warehouse` takes.
fn warehouse_routes(warehouse: Warehouse) -> Result<Vec<Route>, String> {
    let default = |own: WriterAccepts| {
        (
            DEFAULT_ROUTE.to_owned(),
            capability(&own),
            (Options::new(), false),
        )
    };
    Ok(match warehouse {
        Warehouse::Snowflake => every_load_method()
            .into_iter()
            .map(|(name, options)| {
                let method: LoadMethod = serde_json::from_value(options["load_method"].clone())
                    .map_err(|error| error.to_string())?;
                let home = TableName {
                    database: Some("analytics".to_owned()),
                    schema: String::new(),
                    table: String::new(),
                };
                let own = match forced_stage(&method, home, None)? {
                    ForcedStage::User => StageRoute::User,
                    ForcedStage::Table => StageRoute::TargetTable,
                    ForcedStage::Streaming => StageRoute::Streaming,
                    ForcedStage::Insert => StageRoute::Insert,
                    ForcedStage::Internal { name } => StageRoute::Internal { name },
                    ForcedStage::External(stage) => StageRoute::External(stage),
                };
                Ok((
                    format!("load_method {name}"),
                    capability(&snowflake_accepts(Some(&own))),
                    (options, false),
                ))
            })
            .collect::<Result<Vec<Route>, String>>()?,
        Warehouse::DuckDb => {
            let mut duckdb = open_duckdb(":memory:", None).map_err(|error| error.to_string())?;
            let local = default(writer_accepts(&Destination::DuckDb(duckdb), None));
            duckdb = open_duckdb(":memory:", None).map_err(|error| error.to_string())?;
            duckdb.motherduck = true;
            let own = capability(&writer_accepts(&Destination::DuckDb(duckdb), None));
            let mut routes = vec![local];
            for options in every_motherduck_load_method() {
                let method: MotherDuckLoadMethod =
                    serde_json::from_value(options["load_method"].clone())
                        .map_err(|error| error.to_string())?;
                let name = match method {
                    MotherDuckLoadMethod::Local {} => MOTHERDUCK_ROUTE,
                    MotherDuckLoadMethod::ExternalStage { .. } => "load_method external_stage",
                };
                routes.push((format!("motherduck {name}"), own.clone(), (options, true)));
            }
            routes
        }
        Warehouse::Parquet => vec![(
            "files target".to_owned(),
            capability(&WriterAccepts {
                arrow: true,
                ..WriterAccepts::default()
            }),
            (Options::new(), false),
        )],
        Warehouse::Databricks => {
            install_tls_provider();
            let databricks = DatabricksDestination {
                link: DatabricksLink::Api(Box::new(DatabricksClient::new(
                    reqwest::Client::new(),
                    "example.cloud.databricks.com",
                    "w1",
                    ("id", Secret(String::new())),
                ))),
                catalog: "main".to_owned(),
                volume: "/Volumes/main/raw/stage".to_owned(),
                ddl: Arc::default(),
                external_locations: Arc::new(tokio::sync::OnceCell::new_with(Some(vec![
                    "s3://lake/raw/".to_owned(),
                ]))),
            };
            vec![(
                DATABRICKS_ROUTE.to_owned(),
                capability(&writer_accepts(
                    &Destination::Databricks(Box::new(databricks)),
                    None,
                )),
                (
                    options(serde_json::json!({ "volume": "main.raw.stage" })),
                    false,
                ),
            )]
        }
        Warehouse::BigQuery => {
            let credentials = GoogleCredentials {
                origin: CredentialOrigin::Machine,
                signer: Signer::Metadata {
                    host: "localhost".to_owned(),
                },
                impersonate: None,
            };
            let bigquery = BigQueryDestination {
                link: BigQueryLink::Api(Box::new(BigQueryClient::new(
                    reqwest::Client::new(),
                    ("demo", Some("EU")),
                    credentials,
                    (None, None),
                ))),
                project: "demo".to_owned(),
                ddl: Arc::default(),
            };
            vec![default(writer_accepts(
                &Destination::BigQuery(Box::new(bigquery)),
                None,
            ))]
        }
        Warehouse::Postgres => {
            let project = parse_project(
                "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"u\"\ndbname = \"shop\"\n",
                &crate::project::tests::helpers::no_libpq_environment,
            )
            .map_err(|error| error.to_string())?;
            let postgres = PostgresDestination {
                link: PostgresLink::Own(PostgresOwn {
                    project: Arc::new(project),
                    connection: "app".to_owned(),
                    database: None,
                    session: Arc::default(),
                    reconnects: true,
                }),
                ddl: Arc::default(),
            };
            vec![default(writer_accepts(
                &Destination::Postgres(Box::new(postgres)),
                None,
            ))]
        }
        Warehouse::ClickHouse => {
            let clickhouse = ClickHouseDestination {
                link: ClickHouseLink::Http(ClickHouseHttp {
                    http: reqwest::Client::new(),
                    url: "http://localhost:8123/".to_owned(),
                    user: "default".to_owned(),
                    password: None,
                    request_timeout: crate::adapters::clickhouse::constants::REQUEST_TIMEOUT,
                    database: None,
                    settings: Vec::new(),
                }),
                ddl: Arc::default(),
            };
            vec![default(writer_accepts(
                &Destination::ClickHouse(Box::new(clickhouse)),
                None,
            ))]
        }
    })
}

/// One Snowflake `load_method` of each kind, by its name, as a connection's options: with an existing stage and a managed one.
fn every_load_method() -> Vec<(&'static str, Options)> {
    let method = |value: serde_json::Value| options(serde_json::json!({ "load_method": value }));
    let all = vec![
        (
            "external_stage storage_integration",
            method(
                serde_json::json!({ "type": "external_stage", "url": "s3://lake/stage/", "storage_integration": "LAKE" }),
            ),
        ),
        (
            SNOWFLAKE_STAGE_ROUTE.trim_start_matches("load_method "),
            method(
                serde_json::json!({ "type": "external_stage", "url": "s3://lake/stage/", "name": "RAW.PUBLIC.LAKE" }),
            ),
        ),
        (
            "internal_user_stage",
            method(serde_json::json!({ "type": "internal_user_stage" })),
        ),
        (
            "internal_table_stage",
            method(serde_json::json!({ "type": "internal_table_stage" })),
        ),
        (
            "internal_named_stage",
            method(
                serde_json::json!({ "type": "internal_named_stage", "name": "RAW.PUBLIC.LOADS" }),
            ),
        ),
        (
            "streaming",
            method(serde_json::json!({ "type": "streaming" })),
        ),
        ("insert", method(serde_json::json!({ "type": "insert" }))),
    ];
    for (_, options) in &all {
        match serde_json::from_value::<LoadMethod>(options["load_method"].clone()) {
            Ok(
                LoadMethod::ExternalStage { .. }
                | LoadMethod::InternalUserStage {}
                | LoadMethod::InternalTableStage {}
                | LoadMethod::InternalNamedStage { .. }
                | LoadMethod::Streaming {}
                | LoadMethod::Insert {},
            )
            | Err(_) => {}
        }
    }
    all
}

/// One MotherDuck `load_method` of each kind, as a connection's options.
fn every_motherduck_load_method() -> Vec<Options> {
    let all = vec![
        options(serde_json::json!({ "load_method": { "type": "local" } })),
        options(
            serde_json::json!({ "load_method": { "type": "external_stage", "url": "s3://lake/stage/" } }),
        ),
    ];
    for options in &all {
        match serde_json::from_value::<MotherDuckLoadMethod>(options["load_method"].clone()) {
            Ok(MotherDuckLoadMethod::Local {} | MotherDuckLoadMethod::ExternalStage { .. })
            | Err(_) => {}
        }
    }
    all
}

/// `value`'s keys, as a connection's options.
fn options(value: serde_json::Value) -> Options {
    value.as_object().cloned().unwrap_or_default()
}

/// What a caller's session on `warehouse` takes given `options`, or why it refuses them.
async fn session_capability(
    warehouse: Warehouse,
    motherduck: bool,
    options: Options,
) -> Result<Capability, String> {
    let connection = SessionConnection {
        warehouse,
        motherduck,
        database: Some("analytics".to_owned()),
        caller: Arc::new(RecordingCaller::default()),
        options,
    };
    let destination = connect_session(&connection, None)
        .await
        .map_err(|error| error.to_string())?;
    let destination = caller_destination(&no_project()?, destination, "")
        .await
        .map_err(|error| error.to_string())?;
    let stage = forced_route(&destination);
    check_reach(
        &destination,
        (None, &[Store::ObjectStore("s3://".to_owned())]),
        None,
    )
    .await?;
    Ok(capability(&writer_accepts(&destination, stage.as_ref())))
}

/// The parts of `accepts` that decide a route.
fn capability(accepts: &WriterAccepts) -> Capability {
    Capability {
        pulls_from: accepts.pulls_from.clone(),
        pull_formats: accepts.pull_formats.clone(),
        staging: accepts.staging.clone(),
        rows_into: accepts.rows_into.is_some(),
        reads_files_itself: accepts.reads_files_itself,
        copies_files_to: accepts.copies_files_to.clone(),
        must_pull: accepts.must_pull.as_ref().map(|(store, _)| store.clone()),
    }
}

/// `render_plan`'s lines for `project`, planned through a caller's DuckDB session on the database at `target`.
pub(crate) fn planned_lines(project: &str, target: &Path) -> Result<Vec<String>, String> {
    let connection = duckdb::Connection::open(target).map_err(|error| error.to_string())?;
    let caller = Arc::new(DuckDbCaller {
        connection: Mutex::new(connection),
        calls: Calls::default(),
        fail_on: None,
    });
    let parsed = session_project(project, (Warehouse::DuckDb, caller))?;
    on_load_stack(move || {
        runtime()?.block_on(async {
            let destinations = connect_targets(&parsed)
                .await
                .map_err(|error| error.to_string())?;
            let plan = plan_project(&parsed, &destinations, &PlanOptions::default())
                .await
                .map_err(|error| error.to_string())?;
            Ok(render_plan(&plan, true).0)
        })
    })
}

/// A project loading `source`'s `main.orders` through the caller's session.
pub(crate) fn database_route_project(_folder: &Path, source: &Path) -> String {
    orders_project(source, "")
}

/// A project loading the Parquet files in `folder`'s `orders/` through the caller's session.
pub(crate) fn files_route_project(folder: &Path, _source: &Path) -> String {
    files_project(folder, "")
}

/// [`files_route_project`] with `name` masked with hmac, which SQLLoad reads the files for on any destination.
pub(crate) fn masked_files_route_project(folder: &Path, _source: &Path) -> String {
    files_project(
        folder,
        "mask_key = \"key\"\n\n[sources.orders.tables.orders]\ndescription = \"orders\"\nmask = { name = \"hmac\" }\n",
    )
}

/// A project loading the Parquet files in `folder`'s `orders/` through the caller's session, with `settings` on the source.
fn files_project(folder: &Path, settings: &str) -> String {
    format!(
        "default_target = \"dev\"

[connections.lake]
kind = \"filesystem\"
root = {root:?}

[targets.dev]
connection = \"caller\"
loader_schema = \"raw\"

[sources.orders]
kind = \"files\"
description = \"orders\"
connection = \"lake\"
path = \"orders/\"
write_strategy = \"replace\"
{settings}",
        root = folder.display().to_string()
    )
}

/// The route a Snowflake destination's `load_method` sets, as plan takes it once its probes pass; `None` for any other destination.
fn forced_route(destination: &Destination) -> Option<StageRoute> {
    let Destination::Snowflake(snowflake) = destination else {
        return None;
    };
    Some(match &snowflake.stage {
        ForcedStage::User => StageRoute::User,
        ForcedStage::Table => StageRoute::TargetTable,
        ForcedStage::Streaming => StageRoute::Streaming,
        ForcedStage::Insert => StageRoute::Insert,
        ForcedStage::Internal { name } => StageRoute::Internal { name: name.clone() },
        ForcedStage::External(stage) => StageRoute::External(stage.clone()),
    })
}

/// The loads `kind`'s session option `key` applies to in `schema`, resolving its `$ref` into `$defs`; `None` when the session takes no such key.
pub(crate) fn session_option_applies_to(
    schema: &serde_json::Value,
    kind: &str,
    key: &str,
) -> Option<Vec<String>> {
    let entry = &schema["properties"][kind];
    assert!(
        entry.is_object(),
        "the session options schema has no kind {kind}"
    );
    let resolved = entry["$ref"]
        .as_str()
        .and_then(|reference| reference.rsplit('/').next())
        .map_or(entry, |name| &schema["$defs"][name]);
    let option = resolved["properties"].get(key)?;
    Some(
        option["x-sqlload-applies-to"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|load| load.as_str().map(str::to_owned))
            .collect(),
    )
}

/// The region and key ID a caller's Snowflake session's external stage uses when its `load_method` names connection `lake`, declared in `connections` of the caller's project; `Err` with SQLLoad's refusal.
pub(crate) fn caller_stage(
    connections: &str,
    url: &str,
) -> Result<(Option<String>, Option<String>), String> {
    let project = parse_project(
        connections,
        &crate::project::tests::helpers::no_libpq_environment,
    )
    .map_err(|error| error.to_string())?;
    let options = serde_json::json!({ "load_method": {
        "type": "external_stage", "url": url, "name": "D.RAW.LAKE", "connection": "lake"
    } });
    let session = crate::adapters::session::models::SessionDestination {
        connection: SessionConnection {
            warehouse: Warehouse::Snowflake,
            motherduck: false,
            database: Some("D".to_owned()),
            caller: Arc::new(RecordingCaller::default()),
            options: options.as_object().cloned().unwrap_or_default(),
        },
        database: Some("D".to_owned()),
        session: Arc::default(),
        ddl: Arc::default(),
    };
    let destination = crate::adapters::snowflake::main::session::_connect_caller::connect_caller(
        &project, session, "RAW",
    )
    .map_err(|error| error.to_string())?;
    let ForcedStage::External(stage) = destination.stage else {
        return Err("not an external stage".to_owned());
    };
    let crate::store_paths::models::StoreKind::S3 { region, keys, .. } = stage.location.store
    else {
        return Err("not an s3 stage".to_owned());
    };
    Ok((region, keys.map(|keys| keys.key_id)))
}

/// Each warehouse's session, given only its required calls, then without each required call, then with each optional call too: what `SESSION_CALLS` says it does.
pub(crate) fn session_calls_cases() -> Vec<SessionCallsTestCase> {
    let mut cases: Vec<SessionCallsTestCase> = Vec::new();
    for calls in SESSION_CALLS {
        let required: Vec<Primitive> = calls.required.to_vec();
        let routes: Vec<&'static str> = calls.optional.iter().map(|(_, route)| *route).collect();
        cases.push(SessionCallsTestCase {
            description: format!("{}: its required calls load", calls.warehouse),
            kind: calls.warehouse,
            supports: required.clone(),
            expected_session: Ok(routes.clone()),
        });
        for missing in calls.required {
            cases.push(SessionCallsTestCase {
                description: format!("{}: without {missing:?} it cannot load", calls.warehouse),
                kind: calls.warehouse,
                supports: required
                    .iter()
                    .copied()
                    .filter(|call| call != missing)
                    .collect(),
                expected_session: Err("caller"),
            });
        }
        for (optional, route) in calls.optional {
            cases.push(SessionCallsTestCase {
                description: format!("{}: {optional:?} enables {route}", calls.warehouse),
                kind: calls.warehouse,
                supports: required.iter().copied().chain([*optional]).collect(),
                expected_session: Ok(routes
                    .iter()
                    .copied()
                    .filter(|other| other != route)
                    .collect()),
            });
        }
    }
    cases
}

/// The optional routes a caller's session of connection kind `kind` implementing only `supports` is refused once it loads, as `SESSION_CALLS` names them: its destination reading files in place, on a kind a `session` source reads the source reading through it, and on Databricks its emptied staging folders being removed; `Err` with SQLLoad's refusal when it cannot load.
pub(crate) fn session_with_calls(
    kind: &str,
    supports: &[Primitive],
) -> Result<Vec<&'static str>, String> {
    let (warehouse, motherduck) = every_warehouse()
        .into_iter()
        .flat_map(|warehouse| [(warehouse, false), (warehouse, true)])
        .find(|(warehouse, motherduck)| connection_kind(*warehouse, *motherduck) == kind)
        .ok_or_else(|| format!("SESSION_CALLS names an unknown kind {kind}"))?;
    let options = [(
        Warehouse::Databricks,
        serde_json::json!({ "volume": "main.raw.stage" }),
    )]
    .into_iter()
    .find(|(needs, _)| *needs == warehouse)
    .map(|(_, value)| options(value))
    .unwrap_or_default();
    let connection = SessionConnection {
        warehouse,
        motherduck,
        database: Some("analytics".to_owned()),
        caller: Arc::new(RecordingCaller {
            supports: Some(supports.to_vec()),
            ..RecordingCaller::default()
        }),
        options,
    };
    runtime()?.block_on(async {
        let session = connect_session(&connection, None)
            .await
            .map_err(|error| error.to_string())?;
        let destination = caller_destination(&no_project()?, session, "")
            .await
            .map_err(|error| error.to_string())?;
        let source_refused = SOURCE_SESSION_KINDS.contains(&kind)
            && crate::adapters::dispatch::main::session::_source_refused::source_refused(
                &connection,
            )
            .is_some();
        let in_place_refused =
            crate::adapters::dispatch::main::route::in_place_refused::in_place_refused(
                &destination,
            )
            .is_some();
        let folders_kept = match &destination {
            Destination::Databricks(databricks) => !removes_folders(databricks),
            _ => false,
        };
        let refused = [
            (IN_PLACE_ROUTE, in_place_refused),
            (SESSION_SOURCE_ROUTE, source_refused),
            (VOLUME_FOLDERS_ROUTE, folders_kept),
        ];
        let optional = SESSION_CALLS
            .iter()
            .filter(|calls| calls.warehouse == kind)
            .flat_map(|calls| calls.optional.iter().map(|(_, route)| *route));
        Ok(optional
            .filter(|route| refused.contains(&(*route, true)))
            .collect())
    })
}

/// A project loading source `shop`, a `session` source with `source` after its kind, into SQLLoad's own DuckDB file at `target`, in schema `raw`.
pub(crate) fn session_source_project(target: &Path, source: &str) -> String {
    format!(
        "default_target = \"dev\"

[connections.warehouse_file]
kind = \"duckdb\"
database = {target:?}

[targets.dev]
connection = \"warehouse_file\"
loader_schema = \"raw\"

[sources.shop]
kind = \"session\"
{source}
",
        target = target.display().to_string()
    )
}

/// After a load of `source` read through a caller's session on the source database, `change` to it, and a second load: the rows the second load moved into `loaded`, and `loaded`'s rows as `id:name` by id.
pub(crate) fn session_source_twice(
    source: &str,
    change: &str,
    loaded: &str,
) -> Result<(u64, Vec<String>), String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let (shop, target) = orders_files(folder.path())?;
    let project = session_source_project(&target, source);
    loaded_all(load_through(&project, &shop, None)?.0)
        .map_err(|error| format!("load 1, {error}"))?;
    run_sql(&shop, change)?;
    let moved = loaded_all(load_through(&project, &shop, None)?.0)
        .map_err(|error| format!("load 2, {error}"))?
        .get(loaded)
        .copied()
        .ok_or_else(|| format!("load 2 loaded no table {loaded}"))?;
    let rows = rows_at(
        &target,
        &format!("SELECT id, name FROM {loaded} ORDER BY id"),
    )?;
    Ok((moved, rows))
}

/// The rows each table loaded, by its name; fails naming the first table that did not load.
fn loaded_all(outcomes: Outcomes) -> Result<BTreeMap<String, u64>, String> {
    outcomes
        .into_iter()
        .map(|(table, outcome)| {
            let rows = outcome.map_err(|error| format!("{table}: {error}"))?;
            Ok((table, rows))
        })
        .collect()
}

/// After `change` to the source and one load of its `main.orders` with `settings` through a caller's session: whether the table loaded, and whether the folder the session unloaded into is still there. Fails when the session unloaded nothing.
pub(crate) fn session_source_folder(change: &str, settings: &str) -> Result<(bool, bool), String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let (shop, target) = orders_files(folder.path())?;
    run_sql(&shop, change)?;
    let source = format!(
        "connection = \"caller\"\ninclude = [\"main.orders\"]\n\n[sources.shop.tables.\"main.orders\"]\n{settings}"
    );
    let (outcomes, calls) = load_through(&session_source_project(&target, &source), &shop, None)?;
    let unloaded = calls
        .iter()
        .find_map(|call| {
            let (_, path) = call.strip_prefix("COPY (")?.rsplit_once(") TO '")?;
            let (path, _) = path.split_once("' (FORMAT parquet)")?;
            Some(std::path::PathBuf::from(path.replace("''", "'")))
        })
        .ok_or_else(|| format!("the session unloaded nothing: {calls:?}"))?;
    let left = unloaded.parent().is_some_and(Path::exists);
    Ok((loaded(outcomes).is_ok(), left))
}

/// Why the project with a `session` source on `connection` does not parse, with a recording caller's connection on `warehouse` (MotherDuck's when `motherduck`) attached as `caller`, and a `duckdb` connection `shop_file` in `[connections]`; `None` when it parses.
pub(crate) fn session_source_problem(
    (warehouse, motherduck): (Warehouse, bool),
    connection: &str,
) -> Option<String> {
    let project = format!(
        "{}\n[connections.shop_file]\nkind = \"duckdb\"\ndatabase = \"shop.duckdb\"\n",
        session_source_project(
            Path::new("warehouse.duckdb"),
            &format!(
                "connection = {connection:?}\ninclude = [\"main.orders\"]\nwrite_strategy = \"replace\""
            ),
        )
    );
    let sessions = BTreeMap::from([(
        "caller".to_owned(),
        SessionConnection {
            options: serde_json::Map::new(),
            warehouse,
            motherduck,
            database: None,
            caller: Arc::new(RecordingCaller::default()),
        },
    )]);
    parse_python_project(
        &project,
        &crate::project::tests::helpers::no_libpq_environment,
        (&[], sessions),
    )
    .err()
    .map(|error| error.to_string())
}

/// The source's `kinds` table: a UUID, two HUGEINTs beyond 2^53, an INTERVAL and an ENUM.
const KINDS: &str = "CREATE TYPE size AS ENUM ('small', 'large');
CREATE TABLE kinds (id INTEGER, token UUID, big HUGEINT, near HUGEINT, span INTERVAL, size size, price DECIMAL(10,2), stamp TIMESTAMP, clock TIMETZ);
INSERT INTO kinds VALUES
    (1, '6f9619ff-8b86-d011-b42d-00c04fc964ff', 12345678901234567890123456789012345678, 9007199254740993, INTERVAL '1 month 2 days 03:04:05.000007', 'small', 1.20, '2026-01-01 00:00:00', '12:00:00+05'),
    (2, '00000000-0000-0000-0000-000000000001', -12345678901234567890123456789012345678, -9007199254740993, to_hours(-36) - to_microseconds(1500000), 'large', -2.25, '2026-02-03 04:05:06.5', '23:30:00.123456-02:30');";

/// The `kinds` table, pinned with `columns`, loaded into SQLLoad's own DuckDB file by a `session` source through a caller's session, then by a `duckdb` source: for each load, `select`'s rows, joined by `:`, by id, or the error the load refused with.
pub(crate) fn session_source_types(
    columns: &str,
    select: &str,
) -> Result<SessionAndNative, String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let (shop, target) = (
        folder.path().join("shop.duckdb"),
        folder.path().join("warehouse.duckdb"),
    );
    run_sql(&shop, KINDS)?;
    run_sql(&target, "SELECT 1")?;
    let table = format!(
        "include = [\"main.kinds\"]\nwrite_strategy = \"replace\"\n\n[sources.shop.tables.\"main.kinds\"]\ncolumns = {{ {columns} }}"
    );
    let query = format!("SELECT {select} FROM raw.shop__kinds ORDER BY id");
    let session = session_source_project(&target, &format!("connection = \"caller\"\n{table}"));
    let through_session =
        loaded(load_through(&session, &shop, None)?.0).and_then(|()| rows_at(&target, &query));
    run_sql(&target, "DROP TABLE IF EXISTS raw.shop__kinds")?;
    let native = session_source_project(&target, &format!("connection = \"shop_file\"\n{table}"))
        .replace("kind = \"session\"", "kind = \"duckdb\"")
        + &format!(
            "\n[connections.shop_file]\nkind = \"duckdb\"\ndatabase = {:?}\n",
            shop.display().to_string()
        );
    let parsed = parse_project(
        &native,
        &crate::project::tests::helpers::no_libpq_environment,
    )
    .map_err(|error| error.to_string())?;
    let native = loaded(on_load_stack(move || runtime()?.block_on(load(&parsed)))?)
        .and_then(|()| rows_at(&target, &query));
    Ok((through_session, native))
}

/// A load's rows through a caller's session and through a `duckdb` source, each or the error it refused with.
pub(crate) type SessionAndNative = (Result<Vec<String>, String>, Result<Vec<String>, String>);

impl CallerConnection for SnowflakeSourceCaller {
    fn open(&self) -> Result<Arc<dyn CallerSession>, SessionError> {
        Ok(Arc::new(SnowflakeSourceSession {
            calls: self.calls.clone(),
            served: self.served.clone(),
            fail_on: self.fail_on.clone(),
            copy_stall: self.copy_stall,
            get_stall: self.get_stall,
        }))
    }

    fn describe(&self) -> String {
        "a fake Snowflake".to_owned()
    }

    fn supports(&self, primitive: Primitive) -> bool {
        self.supports
            .as_ref()
            .is_none_or(|supports| supports.contains(&primitive))
    }
}

impl SnowflakeSourceSession {
    /// Record `call`, failing it when it contains `fail_on`.
    fn called(&self, call: String) -> Result<(), SessionError> {
        let refused = self
            .fail_on
            .as_deref()
            .is_some_and(|fail_on| call.contains(fail_on));
        record(&self.calls, call.clone())?;
        refused
            .then(|| SessionError::new(format!("refused for the test: {call}")))
            .map_or(Ok(()), Err)
    }
}

impl CallerSession for SnowflakeSourceSession {
    fn execute(&self, statement: &str) -> Result<(), SessionError> {
        self.called(statement.to_owned())
    }

    fn query_text(&self, query: &str) -> Result<Vec<Vec<Option<String>>>, SessionError> {
        self.called(query.to_owned())?;
        let counts = query.starts_with("SELECT COUNT(*)");
        Ok(counts
            .then(|| vec![Some("0".to_owned())])
            .into_iter()
            .collect())
    }

    fn query_named(&self, query: &str) -> Result<SqlRows, SessionError> {
        self.called(query.to_owned())?;
        let named = |columns: &[&str], rows: &[&[&str]]| SqlRows {
            columns: columns.iter().map(|column| (*column).to_owned()).collect(),
            rows: rows
                .iter()
                .map(|row| row.iter().map(|value| Some((*value).to_owned())).collect())
                .collect(),
        };
        let unloaded = self.served.len().to_string();
        Ok(match query {
            _ if query.starts_with("SHOW TABLES") => named(
                &["name", "schema_name", "rows", "bytes", "comment"],
                &[&["ORDERS", "SHOP", "2", "1024", ""]],
            ),
            _ if query.starts_with("DESCRIBE TABLE") => named(
                &["name", "type", "null?"],
                &[
                    &["ID", "NUMBER(18,0)", "N"],
                    &["NAME", "VARCHAR(16777216)", "Y"],
                    &["UPDATED_AT", "TIMESTAMP_NTZ(9)", "Y"],
                ],
            ),
            _ if query.starts_with("COPY INTO") => {
                std::thread::sleep(self.copy_stall);
                record(&self.calls, "returned COPY INTO".to_owned())?;
                named(
                    &["rows_unloaded", "input_bytes", "output_bytes"],
                    &[&[&unloaded, "0", "0"]],
                )
            }
            _ => SqlRows::default(),
        })
    }

    fn stage_files(&self, stage_path: &str, into: &Path) -> Result<(), SessionError> {
        self.called(format!("GET {stage_path} file://{}/", into.display()))?;
        std::thread::sleep(self.get_stall);
        unloaded_parquet(&self.served, &into.join("data_0_0_0.snappy.parquet"))
            .map_err(SessionError::new)?;
        record(&self.calls, "returned GET".to_owned())
    }
}

/// Write `rows` to the Parquet file `path` as Snowflake unloads `SHOP.ORDERS` for a `session` source: `id` and `name`, and `updated_at` as whole microseconds.
fn unloaded_parquet(rows: &[SnowflakeRow], path: &Path) -> Result<(), String> {
    let micros = rows
        .iter()
        .map(|(_, _, updated_at)| {
            chrono::NaiveDateTime::parse_from_str(updated_at, "%Y-%m-%d %H:%M:%S")
                .map(|time| time.and_utc().timestamp_micros())
                .map_err(|error| error.to_string())
        })
        .collect::<Result<Vec<i64>, String>>()?;
    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "id",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
        ),
        (
            "name",
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
        ),
        ("updated_at", Arc::new(Int64Array::from(micros))),
    ];
    let batch = RecordBatch::try_from_iter(columns).map_err(|error| error.to_string())?;
    let file = std::fs::File::create(path).map_err(|error| error.to_string())?;
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None)
        .map_err(|error| error.to_string())?;
    writer.write(&batch).map_err(|error| error.to_string())?;
    writer
        .close()
        .map(|_| ())
        .map_err(|error| error.to_string())
}

/// `call` when it is a `session` source's `COPY INTO`, `GET` or `REMOVE` of the user stage, its run's folder written `<run>` and its local folder `<folder>`; with the local folder.
pub(crate) fn unload_call(call: &str) -> Option<(String, Option<std::path::PathBuf>)> {
    ["COPY INTO ", "GET ", "REMOVE "]
        .iter()
        .any(|start| call.starts_with(start))
        .then_some(())?;
    let (before, after) = call.split_once("@~/sqlload_unload/")?;
    let (_, rest) = after.split_once('/')?;
    let (rest, folder) = rest.split_once(" file://").map_or_else(
        || (rest.to_owned(), None),
        |(head, folder)| {
            (
                format!("{head} file://<folder>/"),
                Some(std::path::PathBuf::from(folder.trim_end_matches('/'))),
            )
        },
    );
    Some((format!("{before}@~/sqlload_unload/<run>/{rest}"), folder))
}

/// The project loading `SHOP.ORDERS` of a `session` source on the caller's connection `caller` with `settings`, into SQLLoad's own DuckDB file at `target`.
pub(crate) fn snowflake_source_project(target: &Path, settings: &str) -> String {
    session_source_project(
        target,
        &format!(
            "connection = \"caller\"\ninclude = [\"SHOP.ORDERS\"]\n\n[sources.shop.tables.\"SHOP.ORDERS\"]\n{settings}"
        ),
    )
}

/// A `session` source's `COPY INTO`, `GET` and `REMOVE` statements, as [`unload_call`] writes them, each with the local folder it downloaded into.
type UnloadCalls = Vec<(String, Option<std::path::PathBuf>)>;

/// One load of `project` with `caller` attached as `caller`, on Snowflake: each table's outcome, and the `COPY INTO`, `GET` and `REMOVE` statements its sessions got with the local folders they downloaded into.
pub(crate) fn snowflake_source_load(
    project: &str,
    caller: SnowflakeSourceCaller,
) -> Result<(Outcomes, UnloadCalls), String> {
    let (calls, database) = (caller.calls.clone(), caller.database.clone());
    let parsed = session_project_with(
        project,
        (Warehouse::Snowflake, Arc::new(caller)),
        (database, serde_json::Map::new()),
    )?;
    let outcomes = on_load_stack(move || runtime()?.block_on(load(&parsed)))?;
    let calls = calls.lock().map_err(|_| "poisoned".to_owned())?.clone();
    Ok((
        outcomes,
        calls.iter().filter_map(|call| unload_call(call)).collect(),
    ))
}

/// Each load's `COPY INTO`, `GET` and `REMOVE` statements, a load of `settings` per entry of `served` through a fake Snowflake session unloading its rows, and the destination table's rows after the last as `id:name:updated_at` by id; fails when a load fails or leaves a local folder behind.
pub(crate) fn snowflake_source_loads(
    settings: &str,
    served: &[&[SnowflakeRow]],
) -> Result<(Vec<Vec<String>>, Vec<String>), String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let target = folder.path().join("warehouse.duckdb");
    run_sql(&target, "SELECT 1")?;
    let project = snowflake_source_project(&target, settings);
    let mut statements: Vec<Vec<String>> = Vec::new();
    for (load, rows) in served.iter().enumerate() {
        let caller = SnowflakeSourceCaller {
            served: rows.to_vec(),
            ..SnowflakeSourceCaller::default()
        };
        let (outcomes, calls) = snowflake_source_load(&project, caller)?;
        loaded(outcomes).map_err(|error| format!("load {}, {error}", load + 1))?;
        let left: Vec<&std::path::PathBuf> = calls
            .iter()
            .filter_map(|(_, folder)| folder.as_ref())
            .filter(|folder| folder.exists())
            .collect();
        left.is_empty()
            .then_some(())
            .ok_or_else(|| format!("load {} left {left:?}", load + 1))?;
        statements.push(calls.into_iter().map(|(call, _)| call).collect());
    }
    let rows = rows_at(
        &target,
        "SELECT id, name, updated_at FROM raw.shop__orders ORDER BY id",
    )?;
    Ok((statements, rows))
}

/// One replace load through a fake Snowflake session whose call containing `fail_on` fails: its `COPY INTO`, `GET` and `REMOVE` statements; fails when the load succeeds or leaves a local folder behind.
pub(crate) fn snowflake_source_failure(fail_on: &str) -> Result<Vec<String>, String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let target = folder.path().join("warehouse.duckdb");
    run_sql(&target, "SELECT 1")?;
    let caller = SnowflakeSourceCaller {
        served: vec![(1, "first", "2026-01-01 00:00:00")],
        fail_on: Some(fail_on.to_owned()),
        ..SnowflakeSourceCaller::default()
    };
    let project = snowflake_source_project(&target, "write_strategy = \"replace\"");
    let (outcomes, calls) = snowflake_source_load(&project, caller)?;
    loaded(outcomes)
        .is_err()
        .then_some(())
        .ok_or("the load succeeded")?;
    let left: Vec<&std::path::PathBuf> = calls
        .iter()
        .filter_map(|(_, folder)| folder.as_ref())
        .filter(|folder| folder.exists())
        .collect();
    left.is_empty()
        .then_some(())
        .ok_or_else(|| format!("the load left {left:?}"))?;
    Ok(calls.into_iter().map(|(call, _)| call).collect())
}

/// Why `debug` and the plan refuse a `session` source on a fake Snowflake session implementing only `supports`: the `debug` line for the source when it fails, and the plan's problems; `None` for each that passes.
pub(crate) fn snowflake_source_refusal(
    supports: &[Primitive],
) -> Result<(Option<String>, Option<String>), String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let target = folder.path().join("warehouse.duckdb");
    run_sql(&target, "SELECT 1")?;
    let caller = SnowflakeSourceCaller {
        supports: Some(supports.to_vec()),
        ..SnowflakeSourceCaller::default()
    };
    let parsed = session_project(
        &snowflake_source_project(&target, "write_strategy = \"replace\""),
        (Warehouse::Snowflake, Arc::new(caller)),
    )?;
    on_load_stack(move || {
        runtime()?.block_on(async {
            let (lines, _) = debug_project(&parsed, true).await;
            let checked = lines
                .into_iter()
                .find(|line| line.starts_with("fail  source shop"));
            let destinations = connect_targets(&parsed)
                .await
                .map_err(|error| error.to_string())?;
            let planned = plan_project(&parsed, &destinations, &PlanOptions::default())
                .await
                .map_or_else(
                    |error| Some(error.to_string()),
                    |plan| Some(plan.problems.join("\n")).filter(|problems| !problems.is_empty()),
                );
            Ok((checked, planned))
        })
    })
}

/// The project a fake BigQuery session reads in, as `SELECT @@project_id` answers.
const PROJECT: &str = "shop-project";

/// The catalog a fake Databricks session reads in, as `SELECT current_catalog()` answers.
const CATALOG: &str = "main";

impl ArrowSourceCaller {
    /// A caller's connection on `warehouse` that reads no rows, fails nothing and implements every call.
    pub(crate) fn on(warehouse: Warehouse) -> Self {
        Self {
            warehouse,
            calls: Default::default(),
            folders: Default::default(),
            served: Vec::new(),
            fail_on: None,
            supports: None,
            options: serde_json::Map::new(),
            counted: None,
            first_only: false,
        }
    }
}

impl CallerConnection for ArrowSourceCaller {
    fn open(&self) -> Result<Arc<dyn CallerSession>, SessionError> {
        Ok(Arc::new(ArrowSourceSession {
            warehouse: self.warehouse,
            calls: self.calls.clone(),
            folders: self.folders.clone(),
            served: self.served.clone(),
            fail_on: self.fail_on.clone(),
            counted: self.counted,
            first_only: self.first_only,
        }))
    }

    fn describe(&self) -> String {
        format!("a fake {:?}", self.warehouse)
    }

    fn supports(&self, primitive: Primitive) -> bool {
        self.supports
            .as_ref()
            .is_none_or(|supports| supports.contains(&primitive))
    }
}

impl CallerSession for ArrowSourceSession {
    fn execute(&self, statement: &str) -> Result<(), SessionError> {
        record(&self.calls, statement.to_owned())
    }

    fn query_text(&self, query: &str) -> Result<Vec<Vec<Option<String>>>, SessionError> {
        record(&self.calls, query.to_owned())?;
        let rows = |rows: &[&[&str]]| -> Vec<Vec<Option<String>>> {
            rows.iter()
                .map(|row| row.iter().map(|value| Some((*value).to_owned())).collect())
                .collect()
        };
        Ok(match query {
            "SELECT @@project_id" => rows(&[&[PROJECT]]),
            "SELECT current_catalog()" => rows(&[&[CATALOG]]),
            "SELECT version()" => rows(&[&["17.3"]]),
            _ if query.starts_with("SELECT COUNT(*)") => rows(&[&["0"]]),
            _ if query.contains("INFORMATION_SCHEMA.TABLES") => rows(&[&["orders"]]),
            _ if query.contains("INFORMATION_SCHEMA.SCHEMATA") => rows(&[&["shop"]]),
            _ if query.contains("information_schema.tables") => rows(&[&["shop", "orders", ""]]),
            _ if query.contains("information_schema.columns") => rows(&[
                &["shop", "orders", "id", "bigint", "NO"],
                &["shop", "orders", "amount", "decimal(38,9)", "YES"],
                &["shop", "orders", "updated_at", "timestamp", "YES"],
            ]),
            _ => Vec::new(),
        })
    }

    fn bigquery_table(&self, table: &TableName) -> Result<Option<serde_json::Value>, SessionError> {
        record(
            &self.calls,
            format!(
                "tables.get {}.{}.{}",
                table.database.as_deref().unwrap_or_default(),
                table.schema,
                table.table
            ),
        )?;
        Ok(Some(serde_json::json!({
            "type": "TABLE",
            "numRows": "2",
            "numBytes": "1024",
            "location": "US",
            "schema": {"fields": [
                {"name": "id", "type": "INTEGER", "mode": "REQUIRED"},
                {"name": "amount", "type": "NUMERIC", "mode": "NULLABLE", "precision": "38", "scale": "9"},
                {"name": "updated_at", "type": "TIMESTAMP", "mode": "NULLABLE"},
            ]},
        })))
    }

    fn bigquery_job(&self, job: &serde_json::Value) -> Result<serde_json::Value, SessionError> {
        record(&self.calls, format!("job {job}"))?;
        Ok(serde_json::json!({
            "jobReference": {"location": "US"},
            "status": {"state": "DONE"},
            "statistics": {"query": {"schema": {"fields": []}}},
        }))
    }

    fn query_arrow(&self, query: &str, into: &Path) -> Result<Option<u64>, SessionError> {
        let read_before = (self.calls.lock())
            .map_err(|_| SessionError::new("the calls' lock is poisoned"))?
            .iter()
            .any(|call| call.starts_with("query_arrow "));
        let first = !(self.first_only && read_before);
        let served: &[ArrowRow] = if first { &self.served } else { &[] };
        record(&self.calls, format!("query_arrow {query}"))?;
        self.folders
            .lock()
            .map_err(|_| SessionError::new("the folders' lock is poisoned"))?
            .push(into.to_path_buf());
        arrow_file(self.warehouse, served, &into.join("part-0.arrow"))
            .map_err(SessionError::new)?;
        match self
            .fail_on
            .as_deref()
            .is_some_and(|fail_on| query.contains(fail_on))
        {
            true => Err(SessionError::new(format!(
                "refused for the test after writing: {query}"
            ))),
            false => Ok(self.counted.or(Some(served.len() as u64))),
        }
    }
}

/// Write `rows` to the Arrow IPC file `path` as `warehouse`'s client gives `shop.orders`: `id` as int64, `amount` as decimal128(38, 9), `updated_at` as microseconds in UTC (BigQuery's `UTC`, the Databricks connector's `Etc/UTC`).
fn arrow_file(warehouse: Warehouse, rows: &[ArrowRow], path: &Path) -> Result<(), String> {
    let amounts = rows
        .iter()
        .map(|(_, amount, _)| amount.replace('.', "").parse::<i128>())
        .collect::<Result<Vec<i128>, _>>()
        .map_err(|error| error.to_string())?;
    let micros = rows
        .iter()
        .map(|(_, _, updated_at)| {
            chrono::NaiveDateTime::parse_from_str(updated_at, "%Y-%m-%d %H:%M:%S")
                .map(|time| time.and_utc().timestamp_micros())
                .map_err(|error| error.to_string())
        })
        .collect::<Result<Vec<i64>, String>>()?;
    let zone = [(Warehouse::BigQuery, "UTC")]
        .into_iter()
        .find_map(|(zoned, zone)| (zoned == warehouse).then_some(zone))
        .unwrap_or("Etc/UTC");
    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "id",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
        ),
        (
            "amount",
            Arc::new(
                Decimal128Array::from(amounts)
                    .with_precision_and_scale(38, 9)
                    .map_err(|error| error.to_string())?,
            ),
        ),
        (
            "updated_at",
            Arc::new(TimestampMicrosecondArray::from(micros).with_timezone(zone)),
        ),
    ];
    let batch = RecordBatch::try_from_iter(columns).map_err(|error| error.to_string())?;
    let file = std::fs::File::create(path).map_err(|error| error.to_string())?;
    let mut writer = arrow_ipc::writer::FileWriter::try_new(file, &batch.schema())
        .map_err(|error| error.to_string())?;
    writer.write(&batch).map_err(|error| error.to_string())?;
    writer.finish().map_err(|error| error.to_string())
}

/// The project loading `shop.orders` of a `session` source on the caller's connection `caller` with `settings`, into SQLLoad's own DuckDB file at `target`.
fn arrow_source_project(target: &Path, settings: &str) -> String {
    session_source_project(
        target,
        &format!(
            "connection = \"caller\"\ninclude = [\"shop.orders\"]\n\n[sources.shop.tables.\"shop.orders\"]\n{settings}"
        ),
    )
}

/// One load of `project` with `caller` attached as `caller`: each table's outcome, the queries `query_arrow` got, and the folders it wrote into.
pub(crate) fn arrow_source_load(
    project: &str,
    caller: ArrowSourceCaller,
) -> Result<(Outcomes, Vec<String>, Vec<PathBuf>), String> {
    let (calls, folders) = (caller.calls.clone(), caller.folders.clone());
    let (warehouse, options) = (caller.warehouse, caller.options.clone());
    let parsed = session_project_with(project, (warehouse, Arc::new(caller)), (None, options))?;
    let outcomes = on_load_stack(move || runtime()?.block_on(load(&parsed)))?;
    let calls = calls.lock().map_err(|_| "poisoned".to_owned())?.clone();
    let folders = folders.lock().map_err(|_| "poisoned".to_owned())?.clone();
    let queries = calls
        .iter()
        .filter_map(|call| call.strip_prefix("query_arrow ").map(str::to_owned))
        .collect();
    Ok((outcomes, queries, folders))
}

/// Fails when a folder `query_arrow` wrote into is still there.
fn no_folder_left(folders: &[PathBuf]) -> Result<(), String> {
    let left: Vec<&PathBuf> = folders.iter().filter(|folder| folder.exists()).collect();
    left.is_empty()
        .then_some(())
        .ok_or_else(|| format!("left {left:?}"))
}

/// Each load's `query_arrow` queries, a load of `settings` per entry of `served` through a fake `warehouse` session reading its rows, and the destination table's rows after the last as `id:amount:updated_at` by id; fails when a load fails or leaves a folder behind.
pub(crate) fn arrow_source_loads(
    warehouse: Warehouse,
    settings: &str,
    served: &[&[ArrowRow]],
) -> Result<(Vec<String>, Vec<String>), String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let target = folder.path().join("warehouse.duckdb");
    run_sql(&target, "SELECT 1")?;
    let project = arrow_source_project(&target, settings);
    let mut queries: Vec<String> = Vec::new();
    for (load, rows) in served.iter().enumerate() {
        let caller = ArrowSourceCaller {
            served: rows.to_vec(),
            ..ArrowSourceCaller::on(warehouse)
        };
        let (outcomes, sent, folders) = arrow_source_load(&project, caller)?;
        loaded(outcomes).map_err(|error| format!("load {}, {error}", load + 1))?;
        no_folder_left(&folders).map_err(|error| format!("load {}: {error}", load + 1))?;
        queries.extend(sent);
    }
    let rows = rows_at(
        &target,
        "SELECT id, amount, strftime(updated_at, '%Y-%m-%d %H:%M:%S') FROM raw.shop__orders ORDER BY id",
    )?;
    Ok((queries, rows))
}

/// Each of `loads` (table settings, rows served to its first read, row count its client reports) through a fake BigQuery session in turn, a `batch_size` load's later windows reading no rows: each load's failure (`""` when it loads), each load's queries that counted its read again, and the destination's rows after the last as `id:amount:updated_at` by id.
pub(crate) fn session_read_checks(loads: &[SessionLoad]) -> Result<ReadChecks, String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let target = folder.path().join("warehouse.duckdb");
    run_sql(&target, "SELECT 1")?;
    let mut errors: Vec<String> = Vec::new();
    let mut recounts: Vec<usize> = Vec::new();
    for (settings, served, counted) in loads {
        let caller = ArrowSourceCaller {
            served: served.to_vec(),
            counted: *counted,
            first_only: true,
            ..ArrowSourceCaller::on(Warehouse::BigQuery)
        };
        let calls = caller.calls.clone();
        let project = arrow_source_project(&target, settings);
        let (outcomes, _, folders) = arrow_source_load(&project, caller)?;
        no_folder_left(&folders)?;
        errors.push(loaded(outcomes).err().unwrap_or_default());
        let calls = calls.lock().map_err(|_| "poisoned".to_owned())?;
        let counted = |call: &&String| call.starts_with(COUNT) && !call.contains("IS NULL");
        recounts.push(calls.iter().filter(counted).count());
    }
    let rows = rows_at(
        &target,
        "SELECT id, amount, strftime(updated_at, '%Y-%m-%d %H:%M:%S') FROM raw.shop__orders ORDER BY id",
    )?;
    Ok((errors, recounts, rows))
}

/// One replace load through a fake `warehouse` session whose `query_arrow` writes its file, then fails: why the table failed; fails when the load succeeds, `query_arrow` wasn't called, or its folder is left behind.
pub(crate) fn arrow_source_failure(warehouse: Warehouse) -> Result<String, String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let target = folder.path().join("warehouse.duckdb");
    run_sql(&target, "SELECT 1")?;
    let caller = ArrowSourceCaller {
        served: vec![(1, "1.000000000", "2026-01-01 00:00:00")],
        fail_on: Some("SELECT".to_owned()),
        ..ArrowSourceCaller::on(warehouse)
    };
    let project = arrow_source_project(&target, "write_strategy = \"replace\"");
    let (outcomes, _, folders) = arrow_source_load(&project, caller)?;
    (!folders.is_empty())
        .then_some(())
        .ok_or("query_arrow was never called")?;
    no_folder_left(&folders)?;
    loaded(outcomes)
        .err()
        .ok_or_else(|| "the load succeeded".to_owned())
}

/// Why `debug` and the plan refuse a `session` source on a fake `warehouse` session implementing only `supports`: the `debug` line for the source when it fails, and the plan's problems; `None` for each that passes.
pub(crate) fn arrow_source_refusal(
    warehouse: Warehouse,
    supports: &[Primitive],
) -> Result<(Option<String>, Option<String>), String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let target = folder.path().join("warehouse.duckdb");
    run_sql(&target, "SELECT 1")?;
    let caller = ArrowSourceCaller {
        supports: Some(supports.to_vec()),
        ..ArrowSourceCaller::on(warehouse)
    };
    let parsed = session_project(
        &arrow_source_project(&target, "write_strategy = \"replace\""),
        (warehouse, Arc::new(caller)),
    )?;
    on_load_stack(move || {
        runtime()?.block_on(async {
            let (lines, _) = debug_project(&parsed, true).await;
            let checked = lines
                .into_iter()
                .find(|line| line.starts_with("fail  source shop"));
            let destinations = connect_targets(&parsed)
                .await
                .map_err(|error| error.to_string())?;
            let planned = plan_project(&parsed, &destinations, &PlanOptions::default())
                .await
                .map_or_else(
                    |error| Some(error.to_string()),
                    |plan| Some(plan.problems.join("\n")).filter(|problems| !problems.is_empty()),
                );
            Ok((checked, planned))
        })
    })
}
