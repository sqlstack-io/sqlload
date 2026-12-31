use arrow_schema::Schema;

use crate::column_types::models::{ColumnType, Warehouse};
use crate::load_naming::models::Naming;
use crate::loader::models::CursorBinding;
use crate::routing::models::Route;

pub(crate) struct FittingTypeTestCase {
    pub(crate) description: &'static str,
    pub(crate) inferred: ColumnType,
    pub(crate) live: Option<ColumnType>,
    pub(crate) expected_type: ColumnType,
}

pub(crate) struct InferredTableTestCase {
    pub(crate) description: &'static str,
    /// The schema the yielded batches merged to.
    pub(crate) schema: fn() -> Schema,
    /// Columns declared in `columns` before any data.
    pub(crate) declared: &'static [&'static str],
    /// Columns planning knew before the data: the declared ones and the live table's.
    pub(crate) planned: &'static [&'static str],
    /// Columns that only ever held NULL.
    pub(crate) null_columns: &'static [&'static str],
    pub(crate) live: &'static [(&'static str, ColumnType)],
    /// The table's columns as `name:type`, in order.
    pub(crate) expected_columns: &'static str,
}

pub(crate) struct SourceSpellingTestCase {
    pub(crate) description: &'static str,
    pub(crate) stored: &'static str,
    pub(crate) warehouse: Warehouse,
    pub(crate) expected_name: &'static str,
}

pub(crate) struct DeclaredProblemsTestCase {
    pub(crate) description: &'static str,
    /// The Python table's settings, as the host's JSON.
    pub(crate) settings: &'static str,
    /// The data's column names.
    pub(crate) columns: &'static [&'static str],
    pub(crate) rows: u64,
    /// The problems joined by `; `, empty when there are none.
    pub(crate) expected_problems: &'static str,
}

pub(crate) struct RenderTallyTestCase {
    pub(crate) description: &'static str,
    /// The lines `apply` printed.
    pub(crate) applied: &'static [&'static str],
    /// Each table, its rows or failure, and its milliseconds.
    pub(crate) outcomes: &'static [(&'static str, Result<u64, &'static str>, u64)],
    pub(crate) elapsed_ms: u64,
    pub(crate) expected_output: &'static str,
}

/// A Python table's settings, with its `parse` and `timezone`.
pub(crate) struct TableParsesTestCase {
    pub(crate) description: &'static str,
    /// The table's settings as JSON.
    pub(crate) settings: &'static str,
    /// Each parsed column by its loaded name, the zone and where it is set (`updated_at|Europe/Paris|table`), or text a plan problem holds.
    pub(crate) expected_outcome: Result<&'static str, &'static str>,
}

pub(crate) struct TransformReaderTestCase {
    pub(crate) description: &'static str,
    /// The files table's `transform`, if any.
    pub(crate) transform: Option<&'static str>,
    /// The column the table parses, if any.
    pub(crate) parse: Option<&'static str>,
    /// Why SQLLoad must read the Parquet files itself, if it must.
    pub(crate) expected_reason: Option<&'static str>,
}

/// A table's run log records, oldest first, as event, note, files and `transform` version.
pub(crate) type TransformRecord = (
    crate::run_log::models::RunEvent,
    &'static str,
    &'static [&'static str],
    Option<&'static str>,
);

pub(crate) struct OlderFilesTestCase {
    pub(crate) description: &'static str,
    pub(crate) records: &'static [TransformRecord],
    /// How many files the table holds from a version other than `f@2`.
    pub(crate) expected_older: usize,
}

pub(crate) struct LookbackStartTestCase {
    pub(crate) description: &'static str,
    pub(crate) maximum: &'static str,
    pub(crate) units: i64,
    pub(crate) cursor_type: crate::column_types::models::ColumnType,
    pub(crate) expected_start: Result<&'static str, &'static str>,
}

/// A plan item: its name, its action, and each detail's label and text.
pub(crate) type ItemSpec = (
    &'static str,
    &'static str,
    &'static [(&'static str, &'static str)],
);

/// A plan view built from items, and the exact text `plan` prints for it.
pub(crate) struct ViewLinesTestCase {
    pub(crate) description: &'static str,
    pub(crate) ok: bool,
    pub(crate) summary: &'static str,
    pub(crate) selected: usize,
    pub(crate) objects: &'static [ItemSpec],
    pub(crate) loads: &'static [ItemSpec],
    pub(crate) errors: &'static [ItemSpec],
    pub(crate) warnings: &'static [ItemSpec],
    /// The run's memory budget line.
    pub(crate) memory: Option<&'static str>,
    pub(crate) expected_output: &'static str,
}

/// A table of one plan: its name, its target, and the route its rows take.
pub(crate) struct RoutedTable {
    pub(crate) name: &'static str,
    pub(crate) target: &'static str,
    pub(crate) route: fn() -> crate::routing::models::Route,
}

/// Tables of one plan, and the plan's `to` and `route` lines.
pub(crate) struct RouteLinesTestCase {
    pub(crate) description: &'static str,
    pub(crate) tables: &'static [RoutedTable],
    pub(crate) expected_lines: &'static [&'static str],
}

/// Errors items before merging, and each merged item's name.
pub(crate) struct MergedErrorsTestCase {
    pub(crate) description: &'static str,
    pub(crate) errors: &'static [ItemSpec],
    pub(crate) expected_names: &'static [&'static str],
}

pub(crate) struct SourceFilterTestCase {
    pub(crate) description: &'static str,
    pub(crate) cursor_type: ColumnType,
    pub(crate) dialect: Option<Warehouse>,
    /// How the bounds are written: literals, or, for an ODBC source, parameters or escapes with the cursor column's fractional digits when the source reports them.
    pub(crate) binding: CursorBinding,
    pub(crate) lower: Option<(&'static str, &'static str)>,
    pub(crate) upper: Option<&'static str>,
    pub(crate) expected_filter: Option<&'static str>,
    /// The values bound to the filter's placeholders, in order, as Debug prints them.
    pub(crate) expected_parameters: &'static [&'static str],
}

pub(crate) struct RetryableErrorTestCase {
    pub(crate) description: &'static str,
    pub(crate) error: fn() -> crate::loader::errors::LoaderError,
    pub(crate) expected_retryable: bool,
}

pub(crate) struct MergedFileTestCase {
    pub(crate) description: &'static str,
    /// The file's name, then its version, as a merge records them.
    pub(crate) file: (&'static str, &'static str),
    /// The name and version the ledger reads back.
    pub(crate) expected_file: (&'static str, &'static str),
}

pub(crate) struct ReloadOrderTestCase {
    pub(crate) description: &'static str,
    /// The files listed now, by folder (`drop/`, the source's, or `done/`, where `after_load` moved them), key and modified time (their version is `1-{time}`).
    pub(crate) files: &'static [(&'static str, &'static str, i64)],
    /// The table's merge records, oldest first, as name (`drop/{key}`) and version.
    pub(crate) merged: &'static [(&'static str, &'static str)],
    pub(crate) expected_keys: &'static [&'static str],
}

pub(crate) struct ConstantsAddedTestCase {
    pub(crate) description: &'static str,
    /// The constants added: name, type and value as text.
    pub(crate) constants: &'static [(&'static str, ColumnType, &'static str)],
    /// Whether the batch comes back equal, and its columns as `name:Arrow type=values`; or the error.
    pub(crate) expected_outcome: Result<(bool, &'static str), &'static str>,
}

pub(crate) struct ChildPathsTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: Warehouse,
    pub(crate) naming: Naming,
    /// The parent's `child_pinned` keys (`items.sku`).
    pub(crate) pinned: &'static [&'static str],
    /// The parent table's name as the load writes it.
    pub(crate) parent: &'static str,
    /// Live child tables of `parent`, as the warehouse lists them.
    pub(crate) tables: &'static [&'static str],
    /// Each table's dotted path, as `(path, table)`.
    pub(crate) expected_paths: &'static [(&'static str, &'static str)],
}

#[cfg(feature = "odbc")]
pub(crate) struct RefusedBoundsTestCase {
    pub(crate) description: &'static str,
    /// Lines added to `[sources.erp]`.
    pub(crate) source_settings: &'static str,
    /// The cursor column's type, as the ODBC driver describes it, and the portable type it reads as.
    pub(crate) cursor_type: arrow_schema::DataType,
    pub(crate) column_type: ColumnType,
    /// The planned lower bound, when the destination has rows.
    pub(crate) from: Option<&'static str>,
    /// What the stub driver answers each query, in order; a query past the list runs.
    pub(crate) responses: &'static [Result<(), &'static str>],
    pub(crate) expected_problem: Option<&'static str>,
    /// Each query the check ran: its filter and bound values.
    pub(crate) expected_runs: &'static [&'static str],
}

/// A Postgres table `erp.stock` of `columns` (each name and whether it may be NULL) whose source reports `primary_key`, loaded with `settings`.
pub(crate) struct KeyNullsTestCase {
    pub(crate) description: &'static str,
    pub(crate) columns: &'static [(&'static str, bool)],
    pub(crate) primary_key: &'static [&'static str],
    /// The table's settings, `write_strategy` included.
    pub(crate) settings: &'static str,
    /// The key columns compared with `=`, joined by `, `; or the problem `plan` reports.
    pub(crate) expected_keys: Result<&'static str, &'static str>,
}

/// A coalesced or plain cursor's bounded filter under `null_cursor = "include"`, in one dialect.
pub(crate) struct NullCursorFilterTestCase {
    pub(crate) description: &'static str,
    /// The cursor's source expression, as `source_cursor` writes it.
    pub(crate) expression: &'static str,
    pub(crate) dialect: Option<Warehouse>,
    pub(crate) binding: CursorBinding,
    pub(crate) expected_filter: Option<&'static str>,
    /// How many values are bound to the filter's placeholders.
    pub(crate) expected_parameters: usize,
}

/// A table of Python source `s` named `name` (landing as `s__<name>`), written with `mode`.
pub(crate) struct ModedTable {
    pub(crate) name: &'static str,
    pub(crate) mode: fn() -> crate::adapters::contract::models::WriteMode,
}

/// A plan of `tables` and its skipped tables (destination and reason), and the lines `plan` prints for it without `-v`.
pub(crate) struct PlanLinesTestCase {
    pub(crate) description: &'static str,
    pub(crate) tables: &'static [ModedTable],
    pub(crate) skipped: &'static [(&'static str, &'static str)],
    pub(crate) expected_output: &'static str,
}

/// A table whose rows are sent at commit, taking `route`, and the `Loads` heading its plan prints.
pub(crate) struct LoadsHeadingTestCase {
    pub(crate) description: &'static str,
    pub(crate) route: fn() -> Route,
    pub(crate) expected_heading: &'static str,
}

/// A `snowflake` source whose stage `url` is written as `url`, and the store its unloads go to.
pub(crate) struct UnloadStoreTestCase {
    pub(crate) description: &'static str,
    pub(crate) url: &'static str,
    pub(crate) expected_store: &'static str,
}

/// A table's spec, and the most cursor windows its read may be split into.
pub(crate) struct WindowLineTestCase {
    pub(crate) description: &'static str,
    pub(crate) batch: crate::project::models::BatchStep,
    pub(crate) count: u64,
    pub(crate) expected_line: &'static str,
}

pub(crate) struct MostWindowsTestCase {
    pub(crate) description: &'static str,
    pub(crate) spec: fn() -> Result<crate::loader::models::TableSpec, String>,
    pub(crate) expected_most: Result<u64, &'static str>,
}

pub(crate) struct GcsReaderTestCase {
    pub(crate) description: &'static str,
    /// Whether the gcs connection sets an HMAC key.
    pub(crate) hmac: bool,
    /// The gcs connection's custom endpoint, if any.
    pub(crate) endpoint: Option<&'static str>,
    /// Why SQLLoad must read the files instead of DuckDB, if it must.
    pub(crate) expected_reason: Option<&'static str>,
}

/// A Parquet files table in GCS loading into BigQuery.
pub(crate) struct BigQueryReaderTestCase {
    pub(crate) description: &'static str,
    /// The columns the load writes, with their types.
    pub(crate) columns: Vec<(&'static str, crate::column_types::models::ColumnType)>,
    /// The gcs connection's custom endpoint, if any.
    pub(crate) endpoint: Option<&'static str>,
    /// Why SQLLoad must read the files instead of BigQuery, if it must.
    pub(crate) expected_reason: Option<&'static str>,
}

/// A BigQuery source's table loading into BigQuery through the source's own connection.
pub(crate) struct SelectedReaderTestCase {
    pub(crate) description: &'static str,
    /// A column the table masks, with its method.
    pub(crate) mask: Option<(&'static str, crate::project::models::MaskMethod)>,
    /// A column the table parses.
    pub(crate) parse: Option<&'static str>,
    /// Whether BigQuery selects the rows itself.
    pub(crate) expected_selected: bool,
    /// Why SQLLoad reads the rows instead, as `plan` shows it.
    pub(crate) expected_reason: Option<&'static str>,
}

pub(crate) struct MissingColumnsTestCase {
    pub(crate) description: &'static str,
    pub(crate) missing: &'static [&'static str],
    pub(crate) on_schema_change: crate::project::models::OnSchemaChange,
    /// The warnings, or the problem under `"fail"`.
    pub(crate) expected_result: Result<&'static [&'static str], &'static str>,
}

/// A `--select` of one selector over tables of one warehouse: the tables it picks, and the problems it is.
pub(crate) struct SelectorTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: crate::column_types::models::Warehouse,
    /// The destination tables, each its own table.
    pub(crate) tables: &'static [&'static str],
    pub(crate) selector: &'static str,
    pub(crate) expected_selected: &'static [&'static str],
    pub(crate) expected_problems: &'static [&'static str],
}

/// One load from a DuckDB source's `main.orders` into a DuckDB table `raw.shop__orders` made before it.
pub(crate) struct ExistingTableTestCase {
    pub(crate) description: &'static str,
    /// The statements making the table (and its rows) before the load.
    pub(crate) table: &'static str,
    /// Keys added to the target.
    pub(crate) target: &'static str,
    /// The table's settings.
    pub(crate) settings: &'static str,
    /// Whether the plan, as text and as JSON, shows the table adopted.
    pub(crate) expected_adopting: bool,
    /// Text the plan's or load's problems include; empty when the table loads.
    pub(crate) expected_error: &'static str,
    /// The table's columns after the load, in order.
    pub(crate) expected_columns: &'static [&'static str],
    /// The table's rows after the load, as `id:name:note`, by id.
    pub(crate) expected_rows: &'static [&'static str],
    /// Whether the load replaced the table by another (a swap): the table's own comment is gone.
    pub(crate) expected_recreated: bool,
}

/// Loads on cursor `updated_at` from a DuckDB source's `main.orders` into a DuckDB table `raw.shop__orders` made before them, whose cursor gives no maximum.
pub(crate) struct NullCursorTestCase {
    pub(crate) description: &'static str,
    /// The statements making the source's `orders` (`id`, `name`, `updated_at`) and its rows.
    pub(crate) source: &'static str,
    /// The statements making the table (and its rows) before the first load.
    pub(crate) table: &'static str,
    /// Keys added to the target.
    pub(crate) target: &'static str,
    /// The table's settings.
    pub(crate) settings: &'static str,
    /// The statements run on the table's database after the first load is planned, before it loads.
    pub(crate) between: &'static [&'static str],
    pub(crate) runs: usize,
    /// Text the last load's problems include; empty when every load loads (every earlier load must).
    pub(crate) expected_error: &'static str,
    /// The table's rows after the last load, as `id:name:updated_at` (its date, or `NULL` when it has none or no such column), by id.
    pub(crate) expected_rows: &'static [&'static str],
}

/// The fix a cursor load's stop names for a table with rows but no cursor value `updated_at`.
pub(crate) struct CursorlessFixTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: crate::column_types::models::Warehouse,
    pub(crate) keep_existing_tables: bool,
    /// The table's columns.
    pub(crate) live: &'static [&'static str],
    pub(crate) expected_fix: &'static str,
}

/// A merge by `id` from a DuckDB source's `main.orders` into a DuckDB table `raw.shop__orders` made before it, opened for its first batch.
pub(crate) struct MergeRebuildTestCase {
    pub(crate) description: &'static str,
    /// The statements making the table before the load.
    pub(crate) table: &'static str,
    /// The target's settings beyond its connection and `loader_schema`.
    pub(crate) target: &'static str,
    pub(crate) expected_rebuilds: bool,
}

/// What one load into a table made before it showed.
pub(crate) struct ExistingTableLoad {
    pub(crate) plan_text: String,
    pub(crate) plan_json: String,
    /// The plan's and the load's problems, joined; empty when the table loaded.
    pub(crate) error: String,
    pub(crate) columns_before: Vec<String>,
    pub(crate) columns: Vec<String>,
    pub(crate) rows: Vec<String>,
    /// The table's comment after the load (`None` when it has none).
    pub(crate) comment: Option<String>,
}

/// One table's write, planned against an existing table, for the refusals before it is read.
pub(crate) struct WriteRefusalTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: Warehouse,
    pub(crate) keep_existing_tables: bool,
    pub(crate) strategy: crate::project::models::WriteStrategy,
    pub(crate) replace_key: &'static [&'static str],
    /// The existing table's columns.
    pub(crate) live: &'static [&'static str],
    pub(crate) reload: bool,
    /// How a `postgres_cdc` table's changes are applied; `None` for another source's table.
    pub(crate) cdc: Option<crate::adapters::contract::models::ChangeApply>,
    /// Its `deletes`, whether the load runs `--sync-deletes`, and its `deletes_from` tombstone table as the source names it; `None` without `deletes`.
    pub(crate) deletes: Option<(crate::project::models::Deletes, bool, Option<&'static str>)>,
    /// Whose names the columns the load adds take.
    pub(crate) compat: crate::load_naming::models::Compat,
    /// The list fields whose items become rows of child tables.
    pub(crate) unnest: crate::row_batches::models::Unnest,
    /// Text the refusal includes; empty when the write isn't refused.
    pub(crate) expected_refusal: &'static str,
}

pub(crate) struct ResolvedDestinationTestCase {
    pub(crate) description: &'static str,
    /// The keys of target `dev` after its `connection`, `wh` (DuckDB) or `out` (a folder).
    pub(crate) target: &'static str,
    /// The keys of source `shop` after its kind and connection.
    pub(crate) source: &'static str,
    /// The keys of its query table `Daily Orders` after its `sql`.
    pub(crate) table: &'static str,
    /// Where the table loads: `schema.table` in the warehouse, or the folder below the connection's root.
    pub(crate) expected_place: &'static str,
}

pub(crate) struct CancelledLoadTestCase {
    pub(crate) description: &'static str,
    /// The rows `sales.bulk` holds when the cancelled load reads it.
    pub(crate) bulk_rows: u64,
    /// Each table's outcome, in plan order.
    pub(crate) expected_outcomes: &'static [&'static str],
    /// The totals the load heard.
    pub(crate) expected_heard: &'static [u64],
    /// Each destination table's rows as `count:min:max`: `raw.a__events`, then `raw.b__bulk`.
    pub(crate) expected_rows: [&'static str; 2],
}

pub(crate) struct CancelledReplaceTestCase {
    pub(crate) description: &'static str,
    /// The rows `sales.bulk` holds when its replace reads it.
    pub(crate) bulk_rows: u64,
    /// The replace's outcome.
    pub(crate) expected_outcome: &'static str,
    /// Each destination table's rows as `count:min:max`: `raw.a__events`, then `raw.b__bulk`.
    pub(crate) expected_rows: [&'static str; 2],
}

pub(crate) struct ConnectedDestinationTestCase {
    pub(crate) description: &'static str,
    /// SQL the DuckDB warehouse runs before the table is resolved, such as a table another tool made.
    pub(crate) existing: &'static str,
    /// The keys of query table `Daily Orders` after its `sql`.
    pub(crate) table: &'static str,
    /// Where `resolved_destinations` says it loads, without connecting.
    pub(crate) expected_resolved: &'static str,
    /// Where `connected_destinations` says it loads, and where a real load leaves it.
    pub(crate) expected_place: &'static str,
}

pub(crate) struct ResolvedNameTestCase {
    pub(crate) description: &'static str,
    /// The project, with no files or database behind it.
    pub(crate) project: &'static str,
    /// Each query table's `(database, schema, table)` on Postgres connection `pg`.
    pub(crate) expected_places: &'static [(&'static str, &'static str, &'static str)],
}

pub(crate) struct ClosedTableInterruptTestCase {
    pub(crate) description: &'static str,
    /// How the table's connection registers its interrupt: as a source session's read, or a destination's statement.
    pub(crate) register: fn(Box<dyn FnOnce() + Send>),
    /// Whether a cancel after the table closed still sends it.
    pub(crate) expected_sent: bool,
}

/// An existing table on `warehouse` whose `qty` column a load widens, and the statement its plan line names.
pub(crate) struct ChangeStatementTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: crate::column_types::models::Warehouse,
    /// The change to the column, from `(column, (from, to), sql_type)`: a widen in place, or a rebuild rewriting the table.
    pub(crate) change: fn(
        String,
        (
            crate::column_types::models::ColumnType,
            crate::column_types::models::ColumnType,
        ),
        String,
    ) -> crate::schema_plan::models::ColumnChange,
    pub(crate) expected_line: &'static str,
}

/// A table's several column changes, and the change line each prints.
pub(crate) struct ChangeGroupTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: crate::column_types::models::Warehouse,
    /// The table's live columns, as `(name, type)`.
    pub(crate) live: Vec<(&'static str, crate::column_types::models::ColumnType)>,
    pub(crate) changes: Vec<crate::schema_plan::models::ColumnChange>,
    pub(crate) expected_lines: Vec<&'static str>,
}

pub(crate) struct SpelledMoveTestCase {
    pub(crate) description: &'static str,
    /// Query table `a`'s `name`, loading into Postgres schema `raw`.
    pub(crate) name: &'static str,
    /// Query table `b`'s `name`.
    pub(crate) other: &'static str,
    /// The target `b` loads through: `pg` writes schema `raw`, `staging` writes `staging` on the same connection.
    pub(crate) other_target: &'static str,
    pub(crate) expected_one_table: bool,
}

pub(crate) struct SnowflakeFileTypeTestCase {
    pub(crate) description: &'static str,
    /// Whether the files hold only NULLs in the text column.
    pub(crate) only_nulls: bool,
    /// The files' format.
    pub(crate) format: crate::files_source::models::SourceFormat,
    /// The type Snowflake's direct `COPY` takes the column as from the files.
    pub(crate) expected_file_type: Option<crate::column_types::models::ColumnType>,
}

pub(crate) struct CaseReplacedTestCase {
    pub(crate) description: &'static str,
    /// The names earlier loads' numbering gave, as `(column, source)`.
    pub(crate) numbered: &'static [(&'static str, &'static str)],
    /// The files' `ORDER_DATE` type: text, or the problem of files that disagree on it.
    pub(crate) replaced_type: Result<(), &'static str>,
    /// The plan's error, when it fails.
    pub(crate) expected_error: Option<&'static str>,
    /// The table's columns, without SQLLoad's own.
    pub(crate) expected_columns: &'static [&'static str],
    /// The file columns the reads keep beside a path column.
    pub(crate) expected_kept: &'static [&'static str],
    pub(crate) expected_notes: &'static [&'static str],
}

/// A `replace` table's build table, on a new table or one that exists.
pub(crate) struct BuildCreateTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: crate::column_types::models::Warehouse,
    /// Whether the table doesn't exist yet, so its first commit creates it.
    pub(crate) new_table: bool,
    pub(crate) expected_statements: &'static [&'static str],
}
