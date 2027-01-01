use std::sync::{Arc, Mutex};

use crate::column_types::models::Warehouse;

/// What a fake caller's sessions were asked to do, in order: each statement, query, `COPY` and Parquet load.
pub(crate) type Calls = Arc<Mutex<Vec<String>>>;

/// A caller's connection over a DuckDB database, as a caller's own DuckDB connection would be; it records every call and fails the first statement containing `fail_on`.
#[derive(Debug)]
pub(crate) struct DuckDbCaller {
    pub(crate) connection: Mutex<duckdb::Connection>,
    pub(crate) calls: Calls,
    pub(crate) fail_on: Option<String>,
}

/// One session of a [`DuckDbCaller`].
#[derive(Debug)]
pub(crate) struct DuckDbSession {
    pub(crate) connection: Mutex<duckdb::Connection>,
    pub(crate) calls: Calls,
    pub(crate) fail_on: Option<String>,
}

/// A caller's connection that runs nothing and records every call: statements, queries, `COPY` input (its signature) and Parquet loads; it answers a question about autocommit with `autocommit`.
#[derive(Debug, Default)]
pub(crate) struct RecordingCaller {
    pub(crate) calls: Calls,
    pub(crate) autocommit: Option<&'static str>,
    /// The rows it answers a query of the catalog's constraints with.
    pub(crate) references: Vec<Vec<Option<String>>>,
    /// The calls its sessions implement; every call when `None`.
    pub(crate) supports: Option<Vec<crate::adapters::session::models::Primitive>>,
}

/// One session of a [`RecordingCaller`].
#[derive(Debug)]
pub(crate) struct RecordingSession {
    pub(crate) calls: Calls,
    pub(crate) autocommit: Option<&'static str>,
    pub(crate) references: Vec<Vec<Option<String>>>,
}

pub(crate) struct SessionLoadTestCase {
    pub(crate) description: &'static str,
    /// The table's settings in `[sources.shop.tables."main.orders"]`.
    pub(crate) settings: &'static str,
    /// SQL changing the source's `main.orders` before the second load.
    pub(crate) change: &'static str,
    /// The loaded table's rows after the second load, as `id:name`, by id.
    pub(crate) expected_rows: &'static [&'static str],
}

pub(crate) struct SchemaChangeTestCase {
    pub(crate) description: &'static str,
    /// The table's settings, its `on_schema_change` among them.
    pub(crate) settings: &'static str,
    /// Whether the second load, after the source gains a column, loads the table.
    pub(crate) expected_loaded: bool,
    /// The loaded table's data columns after it, in order.
    pub(crate) expected_columns: &'static [&'static str],
}

pub(crate) struct RefusedCommitTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    /// SQL changing the source before the second load, whose `COMMIT` the session refuses.
    pub(crate) change: &'static str,
    /// The statement the session sends right after the refused `COMMIT`.
    pub(crate) expected_next: &'static str,
    /// The loaded table's rows after the refused load, as `id:name`, by id.
    pub(crate) expected_rows: &'static [&'static str],
}

pub(crate) struct SessionRouteTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: Warehouse,
    /// The connection's options, as JSON.
    pub(crate) options: &'static str,
    /// The calls the caller declares; `None` for every one.
    pub(crate) supports: Option<&'static [crate::adapters::session::models::Primitive]>,
    /// How each call the session gets starts, in order (the writer's folder written `<folder>`).
    pub(crate) expected_calls: &'static [&'static str],
}

pub(crate) struct DescribedTypeTestCase {
    pub(crate) description: &'static str,
    /// The type as `INFORMATION_SCHEMA.COLUMNS` writes it.
    pub(crate) written: &'static str,
    /// The portable type read from it, as `Debug` prints it.
    pub(crate) expected_type: &'static str,
}

pub(crate) struct DescribeQueryTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: Warehouse,
    pub(crate) schema: &'static str,
    pub(crate) table: &'static str,
    /// Text the query must hold: the schema and table as literals.
    pub(crate) expected_parts: &'static [&'static str],
}

pub(crate) struct AttachedNameTestCase {
    pub(crate) description: &'static str,
    /// The project's TOML; the caller attaches a connection named `caller`.
    pub(crate) project: &'static str,
    /// Why the project does not parse; `None` when it does.
    pub(crate) expected_problem: Option<&'static str>,
}

pub(crate) struct AutocommitTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: Warehouse,
    /// What the session says its autocommit is, if asked.
    pub(crate) autocommit: Option<&'static str>,
    /// Why the session is refused; `None` when it opens.
    pub(crate) expected_refusal: Option<&'static str>,
}

pub(crate) struct ReferenceCheckTestCase {
    pub(crate) description: &'static str,
    /// The foreign key referencing the table: its `ON DELETE` action (`confdeltype`), whether it is deferred, and whether the table references itself.
    pub(crate) reference: (&'static str, bool, bool),
    /// The write: a `replace` or a `delete_insert`.
    pub(crate) mode: fn() -> crate::adapters::contract::models::WriteMode,
    /// What the check refuses, and what it warns of, each as a part of its line.
    pub(crate) expected_problem: Option<&'static str>,
    pub(crate) expected_warning: Option<&'static str>,
}

/// What a destination reads where the files lie, and how it takes rows: the parts of [`WriterAccepts`](crate::routing::models::WriterAccepts) that decide a route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Capability {
    pub(crate) pulls_from: Vec<crate::routing::models::Store>,
    pub(crate) pull_formats: Vec<crate::routing::models::FileFormat>,
    pub(crate) staging: Vec<crate::routing::models::Store>,
    pub(crate) rows_into: bool,
    pub(crate) reads_files_itself: Option<&'static str>,
    pub(crate) copies_files_to: Option<crate::routing::models::Store>,
    pub(crate) must_pull: Option<crate::routing::models::Store>,
}

/// One route of SQLLoad's own connection to a warehouse beside a caller's session given the same settings: how each takes it (the session's `Err` says why it cannot), and the reason `UNSUPPORTED_ROUTES` declares when the two may differ.
#[derive(Debug)]
pub(crate) struct SessionParityTestCase {
    pub(crate) description: String,
    pub(crate) own: Capability,
    pub(crate) session: Result<Capability, String>,
    pub(crate) expected_reason: Option<&'static str>,
}

/// A load planned through a caller's DuckDB session, and whether `plan` routes its files in place.
pub(crate) struct SessionInPlaceTestCase {
    pub(crate) description: &'static str,
    /// The project, given the folder of the Parquet files and the DuckDB source file.
    pub(crate) project: fn(&std::path::Path, &std::path::Path) -> String,
    pub(crate) expected_in_place: bool,
}

/// Whether the exported session options schema is the committed file.
pub(crate) struct SessionOptionsFileTestCase {
    pub(crate) description: &'static str,
    pub(crate) expected_current: bool,
}

/// One key of one connection kind, and whether a caller's session takes it, with the loads it applies to.
pub(crate) struct SessionOptionKeyTestCase {
    pub(crate) description: &'static str,
    pub(crate) kind: &'static str,
    pub(crate) key: &'static str,
    /// The loads the key applies to; `None` when the session takes no such key.
    pub(crate) expected_applies_to: Option<&'static [&'static str]>,
}

/// A caller's Snowflake session whose `load_method` names connection `lake`, declared in `connections` of the caller's project.
pub(crate) struct SessionStageTestCase {
    pub(crate) description: &'static str,
    pub(crate) connections: &'static str,
    /// The session's `load_method` url.
    pub(crate) url: &'static str,
    /// The stage store's region and key ID, or text of the refusal.
    pub(crate) expected_stage: Result<(Option<&'static str>, Option<&'static str>), &'static str>,
}

/// A caller's session on one warehouse that implements only `supports`, and whether it can load and read files in place.
pub(crate) struct SessionCallsTestCase {
    pub(crate) description: String,
    pub(crate) kind: &'static str,
    pub(crate) supports: Vec<crate::adapters::session::models::Primitive>,
    /// The optional routes, as `SESSION_CALLS` names them, the session is refused when it loads, in that list's order; otherwise text its refusal contains.
    pub(crate) expected_session: Result<Vec<&'static str>, &'static str>,
}

/// One call a caller's session may implement, and the name a caller declares it by.
pub(crate) struct CallNameTestCase {
    pub(crate) description: &'static str,
    pub(crate) call: crate::adapters::session::models::Primitive,
    pub(crate) expected_name: &'static str,
}

/// A `session` source's table on a caller's DuckDB session, replaced twice into a folder: the second load after `change`.
pub(crate) struct SessionFolderReplaceTestCase {
    pub(crate) description: &'static str,
    /// The table's settings after its `write_strategy = "replace"`.
    pub(crate) settings: &'static str,
    /// SQL changing the source's `main.orders` before the second load.
    pub(crate) change: &'static str,
    /// The rows the second load wrote, or a fragment of why it failed.
    pub(crate) expected_outcome: Result<u64, &'static str>,
}

/// A `session` source on a caller's DuckDB session over the source database, loaded twice into a DuckDB file of SQLLoad's own.
pub(crate) struct SessionSourceTestCase {
    pub(crate) description: &'static str,
    /// The source's settings after its `kind`: its `connection`, `include` and tables.
    pub(crate) source: &'static str,
    /// SQL changing the source's `main.orders` before the second load.
    pub(crate) change: &'static str,
    /// The destination table the rows load into, `schema.table`.
    pub(crate) loaded: &'static str,
    /// The rows the second load moved.
    pub(crate) expected_moved: u64,
    /// The destination table's rows after the second load, as `id:name`, by id.
    pub(crate) expected_rows: &'static [&'static str],
}

/// A project with a `session` source on a caller's session on another warehouse, or naming a connection the caller doesn't attach.
pub(crate) struct SessionSourceRefusalTestCase {
    pub(crate) description: &'static str,
    /// The caller's connection, attached as `caller`: its warehouse, and whether it is MotherDuck's.
    pub(crate) warehouse: (Warehouse, bool),
    /// The source's `connection`.
    pub(crate) connection: &'static str,
    /// Text of why the project is refused; `None` when it parses.
    pub(crate) expected_problem: Option<&'static str>,
}

/// One load of a `session` source, and whether the folder its session unloaded into is still there after it.
pub(crate) struct SessionSourceFolderTestCase {
    pub(crate) description: &'static str,
    /// SQL run on the source's `main.orders` before the load.
    pub(crate) change: &'static str,
    /// The table's settings.
    pub(crate) settings: &'static str,
    pub(crate) expected_loaded: bool,
    pub(crate) expected_folder_left: bool,
}

/// A source table of types Parquet doesn't carry as SQLLoad reads them (UUID, HUGEINT, INTERVAL, ENUM), pinned with `columns`, loaded once by a `session` source and once by a `duckdb` source.
pub(crate) struct SessionSourceTypesTestCase {
    pub(crate) description: &'static str,
    /// The table's `[columns]` pins.
    pub(crate) columns: &'static str,
    /// The loaded table's data columns to select, in order.
    pub(crate) select: &'static str,
    /// The loaded rows, each value as DuckDB writes it as text, joined by `:`, by id; `None` when both loads refuse the table.
    pub(crate) expected_rows: Option<&'static [&'static str]>,
    /// A fragment of the error each load refuses the table with, when they refuse it.
    pub(crate) expected_error: Option<&'static str>,
}

/// A row a fake Snowflake session unloads: its `ID`, `NAME` and `UPDATED_AT` (a timestamp without zone, as `YYYY-MM-DD HH:MM:SS`).
pub(crate) type SnowflakeRow = (i64, &'static str, &'static str);

/// A caller's connection to a fake Snowflake whose only table is `SHOP.ORDERS` (`ID NUMBER(18,0)`, `NAME VARCHAR`, `UPDATED_AT TIMESTAMP_NTZ`): `COPY INTO` reports unloading `served`, a `COUNT(*)` counts none, and `stage_files` writes `served` to the folder it is given as one Parquet file, as Snowflake unloads it. It records every call, `returned COPY INTO` and `returned GET` as those calls return, `stage_files` as the `GET` a connector would run, and fails the first call containing `fail_on`.
#[derive(Debug, Default)]
pub(crate) struct SnowflakeSourceCaller {
    pub(crate) calls: Calls,
    pub(crate) served: Vec<SnowflakeRow>,
    pub(crate) fail_on: Option<String>,
    /// The calls its sessions implement; every call when `None`.
    pub(crate) supports: Option<Vec<crate::adapters::session::models::Primitive>>,
    /// The connection's `database`; the session's current one when `None`.
    pub(crate) database: Option<String>,
    /// How long a `COPY INTO` takes before it returns.
    pub(crate) copy_stall: std::time::Duration,
    /// How long `stage_files` takes before it writes its file.
    pub(crate) get_stall: std::time::Duration,
    /// Whether the session sets `QUOTED_IDENTIFIERS_IGNORE_CASE`, so the unloaded files' header holds each quoted alias in upper case.
    pub(crate) folds_quoted: bool,
}

/// One session of a [`SnowflakeSourceCaller`].
#[derive(Debug)]
pub(crate) struct SnowflakeSourceSession {
    pub(crate) calls: Calls,
    pub(crate) served: Vec<SnowflakeRow>,
    pub(crate) fail_on: Option<String>,
    pub(crate) copy_stall: std::time::Duration,
    pub(crate) get_stall: std::time::Duration,
    pub(crate) folds_quoted: bool,
    /// The header the last `COPY INTO` gave its files: the query's quoted aliases, folded when `folds_quoted`.
    pub(crate) header: Arc<Mutex<Vec<String>>>,
}

/// A `session` source on a caller's Snowflake session, loaded once per entry of `served` into a DuckDB file of SQLLoad's own.
pub(crate) struct SnowflakeSessionSourceTestCase {
    pub(crate) description: &'static str,
    /// The settings of `[sources.shop.tables."SHOP.ORDERS"]`.
    pub(crate) settings: &'static str,
    /// The rows the session unloads in each load, in order.
    pub(crate) served: &'static [&'static [SnowflakeRow]],
    /// The `COPY INTO`, `GET` and `REMOVE` statements of each load, the run's folder written `<run>` and the local folder `<folder>`.
    pub(crate) expected_statements: &'static [&'static [&'static str]],
    /// The destination table's rows after the last load, as `id:name:updated_at`, by id.
    pub(crate) expected_rows: &'static [&'static str],
}

/// Two loads of a `session` source on a caller's Snowflake session that sets `QUOTED_IDENTIFIERS_IGNORE_CASE`, so its unloaded files' header holds each alias in upper case.
pub(crate) struct SnowflakeFoldedSessionTestCase {
    pub(crate) description: &'static str,
    /// The settings of `[sources.shop.tables."SHOP.ORDERS"]`.
    pub(crate) settings: &'static str,
    /// The destination table's rows after the second load, as `id:name:updated_at`, by id.
    pub(crate) expected_rows: &'static [&'static str],
}

/// One load of a `session` source on a caller's Snowflake session whose call containing `fail_on` fails.
pub(crate) struct SnowflakeSessionFailureTestCase {
    pub(crate) description: &'static str,
    pub(crate) fail_on: &'static str,
    /// The `COPY INTO`, `GET` and `REMOVE` statements the load sent, as in [`SnowflakeSessionSourceTestCase`].
    pub(crate) expected_statements: &'static [&'static str],
}

/// A `session` source on a caller's Snowflake session implementing only some calls, checked by `debug` and planned.
pub(crate) struct SnowflakeSessionCallsTestCase {
    pub(crate) description: &'static str,
    pub(crate) supports: &'static [crate::adapters::session::models::Primitive],
    /// Text of why `debug` and the plan refuse the source; `None` when both pass.
    pub(crate) expected_problem: Option<&'static str>,
}

/// A row a fake BigQuery or Databricks session reads: its `id`, its `amount` as `DECIMAL(38, 9)` text, and its `updated_at` (a UTC timestamp, as `YYYY-MM-DD HH:MM:SS`).
pub(crate) type ArrowRow = (i64, &'static str, &'static str);

/// A caller's connection to a fake BigQuery or Databricks whose only table is `shop.orders` (`id` an integer, `amount` a 38-digit decimal with scale 9, `updated_at` a timestamp), described as each warehouse's catalog describes it: `query_arrow` writes `served` to the folder it is given as one Arrow IPC file, then fails when its query contains `fail_on`, so a folder holding a partial result is left to clean up. It records every call and each folder `query_arrow` got.
#[derive(Debug)]
pub(crate) struct ArrowSourceCaller {
    pub(crate) warehouse: Warehouse,
    pub(crate) calls: Calls,
    pub(crate) folders: Arc<Mutex<Vec<std::path::PathBuf>>>,
    pub(crate) served: Vec<ArrowRow>,
    pub(crate) fail_on: Option<String>,
    /// The calls its sessions implement; every call when `None`.
    pub(crate) supports: Option<Vec<crate::adapters::session::models::Primitive>>,
    /// The connection's options, as the caller passes them.
    pub(crate) options: serde_json::Map<String, serde_json::Value>,
    /// The rows its sessions' `query_arrow` says the result holds; the rows they serve when `None`.
    pub(crate) counted: Option<u64>,
    /// Serve `served` to the first `query_arrow` only, and no rows to later ones, as a `batch_size` read's quiet windows after its first.
    pub(crate) first_only: bool,
}

/// One session of an [`ArrowSourceCaller`].
#[derive(Debug)]
pub(crate) struct ArrowSourceSession {
    pub(crate) warehouse: Warehouse,
    pub(crate) calls: Calls,
    pub(crate) folders: Arc<Mutex<Vec<std::path::PathBuf>>>,
    pub(crate) served: Vec<ArrowRow>,
    pub(crate) fail_on: Option<String>,
    pub(crate) counted: Option<u64>,
    pub(crate) first_only: bool,
}

/// A `session` source on a caller's BigQuery or Databricks session, loaded once per entry of `served` into a DuckDB file of SQLLoad's own.
pub(crate) struct ArrowSessionSourceTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: Warehouse,
    /// The settings of `[sources.shop.tables."shop.orders"]`.
    pub(crate) settings: &'static str,
    /// The rows the session reads in each load, in order.
    pub(crate) served: &'static [&'static [ArrowRow]],
    /// The query each load sent to `query_arrow`, in order.
    pub(crate) expected_queries: &'static [&'static str],
    /// The destination table's rows after the last load, as `id:amount:updated_at`, by id.
    pub(crate) expected_rows: &'static [&'static str],
}

/// One load of a `session` source on a caller's BigQuery or Databricks session whose `query_arrow` fails after writing its file.
pub(crate) struct ArrowSessionFailureTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: Warehouse,
    /// Text of why the table failed.
    pub(crate) expected_error: &'static str,
}

/// A `session` source on a caller's BigQuery or Databricks session implementing only some calls, checked by `debug` and planned.
pub(crate) struct ArrowSessionCallsTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: Warehouse,
    pub(crate) supports: &'static [crate::adapters::session::models::Primitive],
    /// Text of why `debug` and the plan refuse the source; `None` when both pass.
    pub(crate) expected_problem: Option<&'static str>,
}

/// A Databricks interval column `iv`, pinned `text`, read once as a caller's session reads it (a day-time interval's total seconds as `decimal128(38, 6)`, a year-month one's total months as `int32`) and once as a `databricks` source gets it from the Statement Execution API (`duration[us]`, `interval_months`).
pub(crate) struct DatabricksIntervalTestCase {
    pub(crate) description: &'static str,
    /// The column's type as `information_schema.columns.full_data_type` writes it.
    pub(crate) sql_type: &'static str,
    /// Builders of the column as the session's query selects it and as the Statement Execution API sends it.
    pub(crate) arrays: (
        crate::databricks_source::tests::helpers::IntervalArray,
        crate::databricks_source::tests::helpers::IntervalArray,
    ),
    /// Each value in the interval's lower unit, microseconds for a day-time interval and months for a year-month one; `None` for NULL.
    pub(crate) values: &'static [Option<i64>],
    /// The text each value loads as, through either read.
    pub(crate) expected_texts: &'static [Option<&'static str>],
}

/// A Databricks nested column `iv`, loaded as `json`, read once as a caller's session reads it and once as a `databricks` source does, both sent the same nested Arrow.
pub(crate) struct DatabricksNestedTestCase {
    pub(crate) description: &'static str,
    /// The column's type as `information_schema.columns.full_data_type` writes it.
    pub(crate) sql_type: &'static str,
    /// Builds the column as both reads receive it.
    pub(crate) array: fn() -> Result<arrow_array::ArrayRef, String>,
    /// The JSON text each value loads as, through either read; `None` for NULL.
    pub(crate) expected_texts: &'static [Option<&'static str>],
}

/// A replace load of a `session` source on a caller's Snowflake session whose connection names `database`.
pub(crate) struct SnowflakeSessionDatabaseTestCase {
    pub(crate) description: &'static str,
    pub(crate) database: Option<&'static str>,
    /// The `SHOW`, `DESCRIBE` and `COPY INTO` statements the session gets, the run's folder written `<run>`.
    pub(crate) expected_statements: &'static [&'static str],
}

/// A `session` source read on a caller's Snowflake session whose `COPY INTO` takes `copy_stall_ms` and whose `stage_files` takes `get_stall_ms`, dropped after `drop_after_ms` if still running.
pub(crate) struct DroppedSessionReadTestCase {
    pub(crate) description: &'static str,
    pub(crate) copy_stall_ms: u64,
    pub(crate) get_stall_ms: u64,
    pub(crate) drop_after_ms: u64,
    /// Whether the read was still running when dropped.
    pub(crate) expected_running: bool,
    /// Every `COPY INTO` (up to its query), `GET` and `REMOVE` the session gets over the whole run, in order, with `returned COPY INTO` and `returned GET` where those calls return; the run's folder written `<run>` and the local folder `<folder>`.
    pub(crate) expected_statements: &'static [&'static str],
}

/// A `session` source including `sh*.orders`, a glob dataset, on a caller's BigQuery session whose options name `location`.
pub(crate) struct BigQueryGlobDatasetTestCase {
    pub(crate) description: &'static str,
    pub(crate) location: Option<&'static str>,
    /// Text of why the load fails; `None` when it loads.
    pub(crate) expected_error: Option<&'static str>,
    /// The queries the session lists datasets with.
    pub(crate) expected_queries: &'static [&'static str],
}

/// One load of a session read check: its table settings, the rows its session serves, and the rows its client says the result holds (the rows it serves when `None`).
pub(crate) type SessionLoad = (&'static str, &'static [ArrowRow], Option<u64>);

/// What session read checks saw: each load's failure, each load's queries that counted the read again, and the destination's rows and its columns (`name type` in order) after the last.
pub(crate) type ReadChecks = (Vec<String>, Vec<usize>, Vec<String>, Vec<String>);

/// Loads of a `session` source through a fake BigQuery session, one per entry of `loads`, into a DuckDB file of SQLLoad's own.
pub(crate) struct SessionReadCheckTestCase {
    pub(crate) description: &'static str,
    /// Each load's table settings, the rows its session serves, and the rows its client says the result holds (the rows it serves when `None`).
    pub(crate) loads: &'static [SessionLoad],
    /// Each load's failure, `""` when it loads.
    pub(crate) expected_errors: &'static [&'static str],
    /// The destination's rows after the last load, as `id:amount:updated_at` by id.
    pub(crate) expected_rows: &'static [&'static str],
}

/// A caller's session's query table loaded, its source column widened from `INTEGER` to `DECIMAL(38,0)`, planned and loaded again.
pub(crate) struct SessionQueryWidenTestCase {
    pub(crate) description: &'static str,
    /// Settings added to the query table.
    pub(crate) settings: &'static str,
    /// Text the second plan holds: the widen, or its refusal.
    pub(crate) expected_plan: &'static str,
    /// The table's rows after the second load, as `id:name` by id.
    pub(crate) expected_rows: &'static [&'static str],
}

pub(crate) struct EmptyReadColumnsTestCase {
    pub(crate) description: &'static str,
    /// The load's table settings.
    pub(crate) settings: &'static str,
    /// The rows the source serves.
    pub(crate) served: &'static [ArrowRow],
    /// Part of why the load fails, or empty when it loads.
    pub(crate) expected_error: &'static str,
    /// The table's columns after the load, `name type` in order.
    pub(crate) expected_columns: &'static [&'static str],
    /// How many rows the table holds after the load.
    pub(crate) expected_count: usize,
}

/// Loads of a query table sink of a caller's session, any of whose reads may fail.
pub(crate) struct SinkDeliveryTestCase {
    pub(crate) description: &'static str,
    /// The sink's settings.
    pub(crate) settings: &'static str,
    /// Whether each load's read fails, in order.
    pub(crate) fails: &'static [bool],
    /// The sink's rows after the last load, as `id:name` by id; `None` when no sink table exists.
    pub(crate) expected_rows: Option<&'static [&'static str]>,
}

/// One run of a cursor `delete_insert` sink: SQL run on the source first, the sink's added settings, and its `--start-cursor`/`--end-cursor`.
pub(crate) type SinkRun = (
    &'static str,
    &'static str,
    (Option<&'static str>, Option<&'static str>),
);

/// What sink runs did: each run's failure, each run's reads of the source's newest cursor value, and the sink's rows after the last.
pub(crate) type SinkRuns = (Vec<String>, Vec<usize>, Vec<String>);

/// A query table (`sql`) of a caller's session loaded as a cursor `delete_insert` sink, run by run, from a source of January and February orders.
pub(crate) struct SinkTrimTestCase {
    pub(crate) description: &'static str,
    pub(crate) runs: &'static [SinkRun],
    /// Part of each run's failure, `""` when it loads.
    pub(crate) expected_errors: &'static [&'static str],
    /// How many times each run read the source's newest cursor value.
    pub(crate) expected_reads: &'static [usize],
    /// The sink's rows after the last run, as `id:name:day` by id.
    pub(crate) expected_rows: &'static [&'static str],
}

/// A cursor `delete_insert` sink loaded once, its source changed by `change`, then planned.
pub(crate) struct SinkPlanTestCase {
    pub(crate) description: &'static str,
    pub(crate) change: &'static str,
    /// How many times planning read the source's newest cursor value.
    pub(crate) expected_reads: usize,
    /// Text the plan holds.
    pub(crate) expected_note: &'static str,
}

/// One run of a ClickHouse sink: SQL run on the source first, then the sink's query and settings.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ClickHouseSinkRun {
    pub(crate) change: &'static str,
    pub(crate) sql: &'static str,
    pub(crate) settings: &'static str,
}

/// A `replace` sink into a ClickHouse table another tool made, run after a first run that loads.
pub(crate) struct ClickHouseSinkTestCase {
    pub(crate) description: &'static str,
    /// The statements making `serving.orders`, before any run.
    pub(crate) setup: &'static [&'static str],
    pub(crate) runs: &'static [ClickHouseSinkRun],
    /// Text the last run's plan holds, each piece in turn; and text it must not hold.
    pub(crate) expected_plan: (&'static [&'static str], &'static [&'static str]),
    /// Text the last run's failure holds; empty when it loads.
    pub(crate) expected_failure: &'static str,
    /// The table's rows after the last run, by the case's query.
    pub(crate) expected_rows: &'static str,
    /// The table's layout after the last run ([`SHAPE`](crate::adapters::session::tests::clickhouse_sink_helpers::SHAPE)); empty when it must be the one the table was made with.
    pub(crate) expected_shape: &'static str,
}

/// A ClickHouse server for a test, with the runtime its container is stopped on when this is dropped.
pub(crate) struct SinkServer {
    pub(crate) clickhouse: Option<sqlload_testkit::clickhouse::models::ClickHouse>,
    pub(crate) runtime: tokio::runtime::Runtime,
}

/// What a [`ClickHouseSinkTestCase`]'s last run left.
#[derive(Debug)]
pub(crate) struct SinkOutcome {
    pub(crate) plan: String,
    pub(crate) failure: String,
    pub(crate) rows: String,
    pub(crate) shape: String,
    /// The case's expected shape, else the one the table was made with.
    pub(crate) expected_shape: String,
}

/// A caller's connection whose sessions never open, so a plan using it proves it read nothing through the caller.
#[derive(Debug)]
pub(crate) struct UnopenedCaller;

/// A plan of a sink into `serving.orders` from its model's column names alone (`PlanOptions::session_columns`).
pub(crate) struct NamedSinkPlanTestCase {
    pub(crate) description: &'static str,
    /// The statements making `serving.orders`; none when it doesn't exist.
    pub(crate) setup: &'static [&'static str],
    pub(crate) settings: &'static str,
    /// The model's column names.
    pub(crate) names: &'static [&'static str],
    /// Text the plan holds, each piece in turn; and text it must not hold.
    pub(crate) expected_plan: (&'static [&'static str], &'static [&'static str]),
}
