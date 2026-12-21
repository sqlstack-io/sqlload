pub(crate) struct PostgresColumnTestCase {
    pub(crate) description: &'static str,
    pub(crate) column: &'static str,
    /// The natural portable type the catalog maps the column to.
    pub(crate) expected_type: &'static str,
    /// Each row's value as Arrow displays it; empty for NULL.
    pub(crate) expected_values: &'static [&'static str],
}

pub(crate) struct SplitReadTestCase {
    pub(crate) description: &'static str,
    /// Extra connections offered to the read.
    pub(crate) helpers: usize,
    /// The source filter, combined with each range.
    pub(crate) filter: Option<&'static str>,
    /// Rows read and the sum of their ids.
    pub(crate) expected_rows: i64,
    pub(crate) expected_sum: i64,
    /// `COPY` statements running when the first batch arrives.
    pub(crate) expected_copies: i64,
}

pub(crate) struct TargetRoleTestCase {
    pub(crate) description: &'static str,
    /// The connection's `role` line, if any.
    pub(crate) settings: &'static str,
    /// What it reads back: the new table's owner and row count, or the cancelled load's outcome and the target's codes.
    pub(crate) expected_result: &'static str,
}

pub(crate) struct SourceCancelTestCase {
    pub(crate) description: &'static str,
    /// SQL run before the load, on the test database.
    pub(crate) setup: &'static str,
    /// The source table the load reads.
    pub(crate) table: &'static str,
    /// Whether another session holds `ACCESS EXCLUSIVE` on the table while the load runs.
    pub(crate) locked: bool,
    /// Settings added to the source's connection.
    pub(crate) settings: &'static str,
}

pub(crate) struct TargetTlsTestCase {
    pub(crate) description: &'static str,
    /// TLS settings for the connection, `FILES` standing for the test certificates' folder.
    pub(crate) settings: &'static str,
    /// What `debug` says protects the target's connection.
    pub(crate) expected_debug: &'static str,
    /// The loaded table's codes.
    pub(crate) expected_result: &'static str,
}

pub(crate) struct PostgresTargetTestCase {
    pub(crate) description: &'static str,
    /// SQL run in the test database before this load.
    pub(crate) source_change: &'static str,
    pub(crate) options: sqlload::loader::models::PlanOptions,
    /// `ok`, or a part of the plan's or the load's error.
    pub(crate) expected_load: &'static str,
    /// A query on the target and its expected single text result.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

pub(crate) struct LoadRunTestCase {
    pub(crate) description: &'static str,
    /// SQL run in Postgres before this load.
    pub(crate) source_change: &'static str,
    /// A query on the DuckDB destination and its expected single text result.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// One `plan` + `apply` + `load` whose plan text, table shape and rows are pinned exactly.
pub(crate) struct PinnedRunTestCase {
    pub(crate) description: &'static str,
    /// SQL run in Postgres before this load.
    pub(crate) source_change: &'static str,
    /// The rendered plan, line by line.
    pub(crate) expected_plan: &'static str,
    /// `DESCRIBE` of the loaded table: each column's name, type and nullability.
    pub(crate) expected_describe: &'static str,
    /// Every row, as DuckDB prints it, without the load's own id and time.
    pub(crate) expected_rows: &'static str,
}

/// One tenant's load into a table two tenants share.
pub(crate) struct TenantStepTestCase {
    pub(crate) description: &'static str,
    /// SQL run in Postgres before this load.
    pub(crate) source_change: &'static str,
    /// The source loaded, one tenant's.
    pub(crate) select: &'static str,
    /// The other tenant, whose rows, load id and load time must not change.
    pub(crate) untouched_tenant: &'static str,
    /// A source whose connection is down for this load, or empty.
    pub(crate) unreadable: &'static str,
    /// The cursor line the plan shows for the loaded tenant.
    pub(crate) expected_cursor: &'static str,
    /// Text a plan warning must contain, or empty.
    pub(crate) expected_warning: &'static str,
    /// Every row after the load, as `tenant_id:id:label`.
    pub(crate) expected_values: &'static str,
}

/// A table loaded once, then again after its settings change.
pub(crate) struct SettingsChangeTestCase {
    pub(crate) description: &'static str,
    /// Settings after the `app` source's for the first load, starting with its `include` line.
    pub(crate) before: &'static str,
    /// The settings for the second load.
    pub(crate) after: &'static str,
    /// The cursor line the second plan shows.
    pub(crate) expected_cursor: &'static str,
    /// A query on the DuckDB destination after the second load, and its expected single text result.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// A CSV files table loaded once, planned under changed settings, then loaded again with one more file.
pub(crate) struct FilesSettingsChangeTestCase {
    pub(crate) description: &'static str,
    /// The file (name, contents) the first load reads, and the one added before the second.
    pub(crate) first: (&'static str, &'static str),
    pub(crate) second: (&'static str, &'static str),
    /// Source settings for the first load, then for the plan and second load.
    pub(crate) before: &'static str,
    pub(crate) after: &'static str,
    /// Lines the plan under `after` shows.
    pub(crate) expected_plan: &'static [&'static str],
    /// A query on the DuckDB destination after the second load, and its expected single text result.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// A files source loaded once into a DuckDB target with target settings, such as `json_type`.
pub(crate) struct TargetSettingsFilesTestCase {
    pub(crate) description: &'static str,
    /// TOML added under `[targets.dev]`.
    pub(crate) target_settings: &'static str,
    /// Source settings after its `path`, starting with its format.
    pub(crate) source_settings: &'static str,
    /// The file (name, contents) the load reads.
    pub(crate) file: (&'static str, &'static str),
    /// A query on the DuckDB destination after the load, and its expected single text result.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// One project with constant columns planned and loaded once on a fresh Postgres.
pub(crate) struct ConstantLoadTestCase {
    pub(crate) description: &'static str,
    /// Settings after the `app` source's, starting with its `include` line.
    pub(crate) settings: &'static str,
    /// Text the plan's or the load's error must contain; empty when the load must succeed.
    pub(crate) expected_error: &'static str,
    /// A query on the DuckDB destination and its expected single text result.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// One `plan` + `apply` + `load` within a scenario.
pub(crate) struct ScenarioRun {
    /// SQL run in Postgres first.
    pub(crate) source_change: &'static str,
    /// SQL run in the DuckDB destination first (a hand edit).
    pub(crate) destination_change: &'static str,
    /// Text the plan or load error must contain; empty when the run must succeed.
    pub(crate) expected_error: &'static str,
    /// Text the rendered plan of a run that succeeds must contain, such as a warning.
    pub(crate) expected_plan: &'static str,
    /// `--reload`.
    pub(crate) reload: bool,
    /// `--start-cursor-*` and `--end-cursor-*`.
    pub(crate) window: (Option<&'static str>, Option<&'static str>),
    /// TOML added after the case's settings for this run only.
    pub(crate) settings: &'static str,
    /// `--select`: the tables this run plans; empty plans every table.
    pub(crate) select: &'static [&'static str],
}

pub(crate) struct ScenarioTestCase {
    pub(crate) description: &'static str,
    /// SQL creating the source tables in a fresh `public` schema.
    pub(crate) setup: &'static str,
    /// Project TOML appended after `[sources.app]`.
    pub(crate) settings: &'static str,
    pub(crate) runs: &'static [ScenarioRun],
    /// A query on DuckDB after the last run, and its expected single text result.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

pub(crate) struct FileStoreTestCase {
    pub(crate) description: &'static str,
    /// The store under test, given the S3 endpoint and a temporary directory.
    pub(crate) store: fn(&str, &std::path::Path) -> sqlload::store_paths::models::StoreKind,
    /// The data files listed after writing, in order.
    pub(crate) expected_keys: &'static [&'static str],
}

/// One Parquet file a files scenario writes: every row gets `score`; `extra` adds a text column.
pub(crate) struct ParquetFile {
    pub(crate) key: &'static str,
    pub(crate) ids: &'static [i64],
    pub(crate) score: f64,
    pub(crate) extra: Option<&'static str>,
}

/// One load of a files scenario, after writing `files`.
pub(crate) struct FilesRun {
    pub(crate) files: &'static [ParquetFile],
    /// Text the plan or load error must contain; empty when the run must succeed.
    pub(crate) expected_error: &'static str,
}

/// One JSON or CSV file a files scenario writes, compressed by `encode`.
pub(crate) struct TextFile {
    pub(crate) key: &'static str,
    pub(crate) contents: &'static str,
    pub(crate) encode: fn(&str) -> Result<bytes::Bytes, String>,
}

/// One load of a text files scenario, after writing `files`.
pub(crate) struct TextFilesRun {
    pub(crate) files: &'static [TextFile],
    /// Text the plan or load error must contain; empty when the run must succeed.
    pub(crate) expected_error: &'static str,
    /// Text the rendered plan must contain (empty matches any).
    pub(crate) expected_plan: &'static str,
}

pub(crate) struct TextFilesScenarioTestCase {
    pub(crate) description: &'static str,
    /// The store and its connection TOML, given the S3 endpoint and a fresh temporary directory.
    pub(crate) store:
        fn(&str, &std::path::Path) -> (sqlload::store_paths::models::StoreKind, String),
    /// Source settings appended after `[sources.scores]`, starting with its format.
    pub(crate) settings: &'static str,
    pub(crate) runs: &'static [TextFilesRun],
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

pub(crate) struct FilesScenarioTestCase {
    pub(crate) description: &'static str,
    /// The store and its connection TOML, given the S3 endpoint and a fresh temporary directory.
    pub(crate) store:
        fn(&str, &std::path::Path) -> (sqlload::store_paths::models::StoreKind, String),
    /// Source settings appended after `[sources.scores]`.
    pub(crate) settings: &'static str,
    pub(crate) runs: &'static [FilesRun],
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// One `plan` + `apply` + `load` of a files target scenario.
pub(crate) struct FilesTargetRun {
    /// SQL run in Postgres first.
    pub(crate) source_change: &'static str,
    /// Text the plan or load error must contain; empty when the run must succeed.
    pub(crate) expected_error: &'static str,
    /// Text the rendered plan must contain; empty to skip the check.
    pub(crate) expected_plan: &'static str,
    /// `--reload`.
    pub(crate) reload: bool,
    /// Replaces the scenario's source settings for this run and those after it.
    pub(crate) settings: Option<&'static str>,
    /// Tables picked on the command line; empty picks all.
    pub(crate) select: &'static [&'static str],
    /// Files put in the table folder first (key, contents), such as a crashed load's marker and files.
    pub(crate) leftovers: &'static [(&'static str, &'static str)],
}

pub(crate) struct FilesTargetScenarioTestCase {
    pub(crate) description: &'static str,
    /// The store and its connection TOML, given the S3 endpoint and a fresh temporary directory.
    pub(crate) store:
        fn(&str, &std::path::Path) -> (sqlload::store_paths::models::StoreKind, String),
    /// SQL creating the source table `public.orders` in a fresh `public` schema.
    pub(crate) setup: &'static str,
    /// TOML added under `[targets.lake]`.
    pub(crate) target_settings: &'static str,
    /// Project TOML appended after `[sources.app]`; `PREFIX` is replaced by the scenario's own folder.
    pub(crate) settings: &'static str,
    pub(crate) runs: &'static [FilesTargetRun],
    /// The column shown beside each row's id.
    pub(crate) check_column: &'static str,
    /// Per partition folder: the runs that wrote its files, then `id:value` per row; then mixed column types and pending markers, if any.
    pub(crate) expected_files: &'static str,
}

/// One row read back from a written file.
pub(crate) struct WrittenRow {
    /// The partition folder, `-` without partitions.
    pub(crate) folder: String,
    pub(crate) id: String,
    pub(crate) value: String,
    pub(crate) load_id: String,
    /// The Arrow type of the checked column in the row's file, empty when the file lacks it.
    pub(crate) data_type: String,
}

/// One partition folder of the written files: the runs whose loads wrote it, and its rows as `(id, "id:value")`.
#[derive(Default)]
pub(crate) struct WrittenPartition {
    pub(crate) runs: std::collections::BTreeSet<usize>,
    pub(crate) rows: Vec<(i64, String)>,
}

/// A files target scenario whose partition values are then read back by the files source.
pub(crate) struct RoundTripTestCase {
    pub(crate) description: &'static str,
    pub(crate) scenario: FilesTargetScenarioTestCase,
    pub(crate) partition_column: &'static str,
    /// The partition values the files source reads, sorted.
    pub(crate) expected_values: &'static [&'static str],
}

pub(crate) struct DebugProjectTestCase {
    pub(crate) description: &'static str,
    /// TOML added to the Postgres + DuckDB project (`duckdb_project`), given the Postgres port and a directory.
    pub(crate) extra: fn(u16, &std::path::Path) -> String,
    pub(crate) connect: bool,
    /// Each expected line's start, in order.
    pub(crate) expected_lines: &'static [&'static str],
    pub(crate) expected_ok: bool,
}

/// What a files scenario runs: each run's files, already encoded, and the error it expects.
pub(crate) struct FilesScenario<'a> {
    pub(crate) description: &'a str,
    pub(crate) store:
        fn(&str, &std::path::Path) -> (sqlload::store_paths::models::StoreKind, String),
    pub(crate) settings: &'a str,
    pub(crate) runs: Vec<WrittenRun<'a>>,
    pub(crate) check_query: &'a str,
}

/// One run of a [`FilesScenario`].
pub(crate) struct WrittenRun<'a> {
    /// The files written first, as (key, bytes).
    pub(crate) files: Vec<(&'a str, bytes::Bytes)>,
    /// Text the plan or load error must contain; empty when the run must succeed.
    pub(crate) expected_error: &'a str,
    /// Text the rendered plan must contain (empty matches any).
    pub(crate) expected_plan: &'a str,
}

/// The source files a run adds, as `(relative key, bytes)`.
pub(crate) type SourceFiles = fn() -> Result<Vec<(String, bytes::Bytes)>, String>;

/// A files source loaded into a files target once per run.
pub(crate) struct FilesToFilesTestCase {
    pub(crate) description: &'static str,
    /// The store and its connection TOML, given the S3 endpoint and a fresh temporary directory.
    pub(crate) store:
        fn(&str, &std::path::Path) -> (sqlload::store_paths::models::StoreKind, String),
    /// TOML added to `[sources.orders]`; `PREFIX` is replaced by the case's own folder.
    pub(crate) settings: &'static str,
    /// The source files added before each run.
    pub(crate) runs: &'static [SourceFiles],
    /// After each run, the rows the target holds and how many loads wrote them, as `rows|loads`.
    pub(crate) expected_held: &'static [&'static str],
    /// Text a run's plan holds, such as its `reads` line; empty for none.
    pub(crate) expected_reads: &'static str,
}

/// Postgres into a files target, then those files through a files source into DuckDB, loaded twice.
pub(crate) struct CsvTargetTestCase {
    pub(crate) description: &'static str,
    pub(crate) scenario: FilesTargetScenarioTestCase,
    /// The data files left in the table folder, sorted, with each `part-<load>-<n>` name as `part-*`.
    pub(crate) expected_keys: &'static [&'static str],
}

pub(crate) struct MetadataRoundTripTestCase {
    pub(crate) description: &'static str,
    /// SQL creating `public.orders`.
    pub(crate) setup: &'static str,
    /// SQL run before the second load.
    pub(crate) change: &'static str,
    /// Text the files source's plan shows on the second load.
    pub(crate) expected_plan: &'static str,
    /// The DuckDB table's columns, rows, distinct load ids, and rows not stamped by the second load.
    pub(crate) expected_check: &'static str,
}

/// One run of a batched scenario: a source change, the load, and what the destination holds after it.
pub(crate) struct BatchedRun {
    /// SQL run in Postgres first.
    pub(crate) source_change: &'static str,
    /// SQL run in the DuckDB destination first (a hand edit, such as a unique index that makes a later batch fail).
    pub(crate) destination_change: &'static str,
    /// `--start-cursor`.
    pub(crate) start_cursor: Option<&'static str>,
    /// `--end-cursor-*`.
    pub(crate) end_cursor: Option<&'static str>,
    /// `--reload`.
    pub(crate) reload: bool,
    /// A query on DuckDB after the run, giving one text result.
    pub(crate) check_query: &'static str,
    /// Add the plan line holding this text to the run's outcome, from that text on; empty adds none.
    pub(crate) show: &'static str,
}

/// Loads that commit in batches, run in order on fresh source tables and a fresh DuckDB.
pub(crate) struct BatchedScenarioTestCase {
    pub(crate) description: &'static str,
    pub(crate) setup: &'static str,
    /// Project TOML appended after `[sources.app]`.
    pub(crate) settings: &'static str,
    /// Top-level project TOML, before every table.
    pub(crate) project: &'static str,
    /// The hidden `--batch-bytes`, so a few rows make several commits.
    pub(crate) batch_bytes: Option<usize>,
    pub(crate) concurrency: Option<usize>,
    pub(crate) runs: &'static [BatchedRun],
    /// Each run's `<load error, or ok> => <check query result>`.
    pub(crate) expected_outcomes: &'static [&'static str],
}

/// A load whose first cursor window waits on an advisory lock the test holds, so the other windows finish reading first, and the test changes the source while it waits.
pub(crate) struct GatedWindowsTestCase {
    pub(crate) description: &'static str,
    /// Project TOML appended after `[sources.app]`; the project allows `batch_concurrency`.
    pub(crate) settings: &'static str,
    /// SQL run in Postgres while the first window waits, after every read began on its snapshot.
    pub(crate) mid_load_change: &'static str,
    /// A query on DuckDB after the load, giving one text result.
    pub(crate) check_query: &'static str,
    /// `<load error, or ok> => <check query result>`.
    pub(crate) expected_outcome: &'static str,
}

/// A `delete_insert` files source with one partition of many files, which alone have an `extra` column.
pub(crate) struct LargePartitionTestCase {
    pub(crate) description: &'static str,
    pub(crate) files: usize,
    /// Text the second run's plan must contain.
    pub(crate) expected_plan: &'static str,
    /// Rows, rows with `extra`, distinct source files and the distinct ids, after both runs.
    pub(crate) expected_result: &'static str,
}

/// Where a routes scenario's source files are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RouteFiles {
    /// In a directory, so Snowflake cannot read them.
    Directory,
    /// In the fake's bucket, under the stage URL.
    Bucket,
}

/// Makes a routes scenario's source files: each key and its bytes.
pub(crate) type RouteFileSet = fn() -> Result<Vec<(String, bytes::Bytes)>, String>;

/// One mask, planned for every fixture format under every files strategy.
pub(crate) struct MaskMatrixTestCase {
    pub(crate) description: &'static str,
    /// TOML ending `[sources.orders]`; `COLUMN` stands for the fixture's text column.
    pub(crate) mask: &'static str,
    /// Text every plan's route must contain.
    pub(crate) expected_plan: &'static [&'static str],
    /// Text no plan's route may contain.
    pub(crate) expected_unplanned: &'static [&'static str],
}

/// One load of a files source into the fake Snowflake.
pub(crate) struct RouteTestCase {
    pub(crate) description: &'static str,
    /// The connection's `stage`, with `FAKE` for the fake's URL; empty leaves it unset.
    pub(crate) stage: &'static str,
    /// TOML added to `[sources.orders]`.
    pub(crate) settings: &'static str,
    pub(crate) files: RouteFiles,
    pub(crate) file_set: RouteFileSet,
    /// What the fake refuses or holds first.
    pub(crate) prepare: fn(&sqlload_testkit::fake_snowflake::models::FakeSnowflake),
    /// Plan and load with `--reload`.
    pub(crate) reload: bool,
    /// Text the plan or load error must contain; empty when the run must succeed.
    pub(crate) expected_error: &'static str,
    /// Text the rendered plan must contain.
    pub(crate) expected_plan: &'static [&'static str],
    /// Text the rendered plan must not contain.
    pub(crate) expected_unplanned: &'static [&'static str],
    /// Text some statement sent must contain.
    pub(crate) expected_sent: &'static [&'static str],
    /// Text no statement sent may contain.
    pub(crate) expected_unsent: &'static [&'static str],
    /// How many `PUT`s fetched upload credentials, probes included; `None` skips the check.
    pub(crate) expected_fetches: Option<usize>,
    /// How many objects stay under `_sqlload/` in the bucket.
    pub(crate) expected_staged_left: usize,
}

/// What a routes scenario left behind.
#[derive(Debug, Default)]
pub(crate) struct RouteOutcome {
    pub(crate) error: String,
    pub(crate) plan: String,
    pub(crate) sent: Vec<String>,
    pub(crate) fetches: usize,
    pub(crate) staged_left: usize,
    /// Whether the driver's sequence ids only went up.
    pub(crate) sequence_ids_rise: bool,
}

/// `debug` on a project with a managed external stage on the fake.
pub(crate) struct DebugStageTestCase {
    pub(crate) description: &'static str,
    pub(crate) prepare: fn(&sqlload_testkit::fake_snowflake::models::FakeSnowflake),
    /// Text one of the lines must contain.
    pub(crate) expected_line: &'static str,
    /// Text one of the statements must contain.
    pub(crate) expected_sent: &'static str,
}

/// A files table loaded once, its `_sqlload_source_row` then gone as in a table from before it, then loaded again.
pub(crate) struct SourceRowUpgradeTestCase {
    pub(crate) description: &'static str,
    /// TOML added to the source.
    pub(crate) settings: &'static str,
    /// Whether the second load has a new file to read; without one the table is otherwise up to date.
    pub(crate) new_file: bool,
    /// Each row's id and row number, `-` for NULL.
    pub(crate) expected_rows: &'static str,
}

/// A files source of one partition, with its cursor settings.
pub(crate) struct CursorSource {
    pub(crate) source: &'static str,
    /// The partition column and its type.
    pub(crate) partition: (&'static str, &'static str),
    pub(crate) value: &'static str,
    /// TOML naming its cursor_column, and any other settings.
    pub(crate) settings: &'static str,
}

/// One `--start-cursor` over a selection of `CursorSource`s, and what the plan says.
pub(crate) struct MixedCursorTestCase {
    pub(crate) description: &'static str,
    pub(crate) selectors: &'static [&'static str],
    pub(crate) start: &'static str,
    /// Text the plan must contain.
    pub(crate) expected_plan: &'static str,
    /// Text the plan must not contain.
    pub(crate) expected_absent: &'static str,
}

/// One load of files into a fresh fake Databricks workspace.
pub(crate) struct DatabricksLoadTestCase {
    pub(crate) description: &'static str,
    /// TOML added to `[sources.orders]`.
    pub(crate) settings: &'static str,
    pub(crate) file_set: RouteFileSet,
    /// What the fake fails or holds before the load.
    pub(crate) prepare: fn(&sqlload_testkit::fake_databricks::models::FakeDatabricks),
    /// Text the plan or load error must contain; empty when the run must succeed.
    pub(crate) expected_error: &'static str,
    /// Text the rendered plan must contain.
    pub(crate) expected_plan: &'static [&'static str],
    /// Text some statement sent must contain.
    pub(crate) expected_sent: &'static [&'static str],
    /// Text no statement sent may contain.
    pub(crate) expected_unsent: &'static [&'static str],
    /// Rows in `raw.orders` afterwards; `None` when the fake cannot apply the write.
    pub(crate) expected_rows: Option<usize>,
    /// How many `COPY INTO`s read staged files.
    pub(crate) expected_copies: usize,
    /// Files and folders left under the volume's `sqlload/` folder.
    pub(crate) expected_left: &'static [&'static str],
    /// Statements cancelled after polling them failed.
    pub(crate) expected_cancelled: usize,
}

/// What one Databricks load planned, sent and left behind.
pub(crate) struct DatabricksOutcome {
    pub(crate) error: String,
    pub(crate) plan: String,
    pub(crate) sent: Vec<String>,
    pub(crate) rows: usize,
    pub(crate) copies: usize,
    pub(crate) left: Vec<String>,
    pub(crate) cancelled: usize,
}

/// A real Databricks workspace the live test may load into: only its `sqlload_` schema.
pub(crate) struct LiveDatabricks {
    pub(crate) host: String,
    pub(crate) client_id: String,
    pub(crate) client_secret: String,
    pub(crate) warehouse_id: String,
    pub(crate) catalog: String,
    pub(crate) schema: String,
}

/// One live load: the source's name (its table's too), its settings and its files.
pub(crate) struct LiveDatabricksTestCase {
    pub(crate) description: &'static str,
    pub(crate) source: &'static str,
    pub(crate) settings: &'static str,
    pub(crate) file_set: RouteFileSet,
    /// Rows in the table afterwards.
    pub(crate) expected_rows: &'static str,
}

/// One `plan` of a `postgres_cdc` project and a line its output must hold.
pub(crate) struct CdcPlanTestCase {
    pub(crate) description: &'static str,
    pub(crate) args: &'static [&'static str],
    pub(crate) expected_output: &'static str,
}

/// One `postgres_cdc` scenario against the live Databricks workspace, checked with a query there.
pub(crate) struct LiveCdcTestCase {
    pub(crate) description: &'static str,
    /// More `sqlload.toml` text appended to the project's, such as another source.
    pub(crate) extra_config: &'static str,
    pub(crate) steps: &'static [CdcStep],
    /// A Databricks query, `{schema}` standing for the qualified live schema, and its expected single text result.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// One query against the fake workspace with its answers delivered a given way.
pub(crate) struct DatabricksAnswerTestCase {
    pub(crate) description: &'static str,
    /// Rows per result chunk; `None` sends every row in the first.
    pub(crate) chunk_rows: Option<usize>,
    /// Polls before each statement is done.
    pub(crate) pending_polls: usize,
    /// The column names `information_schema.columns` returns, in order.
    pub(crate) expected_columns: &'static [&'static str],
}

/// One `sqlload` run of a captured-changes scenario, as a separate process.
pub(crate) struct CdcStep {
    /// SQL run in Postgres before this run.
    pub(crate) source_change: &'static str,
    /// The `sqlload` arguments after `--config`.
    pub(crate) args: &'static [&'static str],
    /// Where the process stops itself (`SQLLOAD_TEST_CRASH_AT`); empty for nowhere.
    pub(crate) crash_at: &'static str,
    pub(crate) expected_success: bool,
    /// Text the run's output must contain.
    pub(crate) expected_output: &'static str,
}

pub(crate) struct CdcRoleTestCase {
    pub(crate) description: &'static str,
    /// The `pg` connection's `role` line, if any.
    pub(crate) settings: &'static str,
    /// Whether loading then resnapshotting `app` succeeded, and the orders it holds after.
    pub(crate) expected_result: (bool, &'static str),
}

pub(crate) struct CdcScenarioTestCase {
    pub(crate) description: &'static str,
    /// The Postgres image tag.
    pub(crate) tag: &'static str,
    pub(crate) steps: &'static [CdcStep],
    /// The most bytes of changes a load keeps in memory before spilling them to disk; empty for the default.
    pub(crate) spill_bytes: &'static str,
    /// More `sqlload.toml` text appended to [`cdc_project`](crate::helpers::cdc_project)'s, such as another source.
    pub(crate) extra_config: &'static str,
    /// A query on the DuckDB file after the last step, and its expected single text result.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// A quiet `postgres_cdc` source on one Postgres version: whether its load confirmed past the WAL other tables wrote.
pub(crate) struct QuietSlotTestCase {
    pub(crate) description: &'static str,
    /// The Postgres image tag.
    pub(crate) tag: &'static str,
    pub(crate) expected_advanced: (bool, bool),
}

/// A `load --follow` started in the background while the source changes, then stopped.
pub(crate) struct FollowTestCase {
    pub(crate) description: &'static str,
    /// The Postgres image tag.
    pub(crate) tag: &'static str,
    /// The `load --follow` arguments.
    pub(crate) args: &'static [&'static str],
    /// Where it stops itself (`SQLLOAD_TEST_CRASH_AT`); empty for nowhere.
    pub(crate) crash_at: &'static str,
    /// Source statements run one by one, about every 1.5 seconds, once it streams.
    pub(crate) writes: &'static [&'static str],
    /// The source's `batch_interval`.
    pub(crate) batch_interval: &'static str,
    /// The signal sent after the writes, as `kill` takes it; `-0` sends none, leaving `--max-duration` to stop it.
    pub(crate) signal: &'static str,
    /// Whether, 3 seconds after the last write and before the signal, the slot confirmed the WAL position read after it.
    pub(crate) expected_advanced: bool,
    /// The fewest batches its output logs as written.
    pub(crate) expected_batches: usize,
    /// Whether the follow succeeds, and text its output holds.
    pub(crate) expected_follow: (bool, &'static str),
    /// Text the output of a catch-up load run after it holds.
    pub(crate) expected_after: &'static str,
    /// A query on the DuckDB file at the end, and its expected single text result.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// A load started while another session still holds the source's slot.
pub(crate) struct HeldSlotTestCase {
    pub(crate) description: &'static str,
    /// How long the other session holds the slot after the first load.
    pub(crate) held_seconds: u64,
    /// SQL run in Postgres before the next load.
    pub(crate) source_change: &'static str,
    pub(crate) expected_success: bool,
    /// Text the next load's output must contain.
    pub(crate) expected_output: &'static str,
    /// The fewest seconds the next load must have waited for the slot.
    pub(crate) expected_min_seconds: u64,
}

/// A `postgres_cdc` scenario into a files target (see [`cdc_files_project`](crate::helpers::cdc_files_project)), with what is planted in the folders after its first step.
pub(crate) struct CdcFilesTestCase {
    pub(crate) description: &'static str,
    /// The Postgres image tag.
    pub(crate) tag: &'static str,
    pub(crate) steps: &'static [CdcStep],
    /// The target's store (see [`local_store`](crate::helpers::local_store)), from an S3 endpoint and a local folder.
    pub(crate) store:
        fn(&str, &std::path::Path) -> (sqlload::store_paths::models::StoreKind, String),
    /// The most bytes of changes a load keeps in memory before spilling them to disk; empty for the default.
    pub(crate) spill_bytes: &'static str,
    /// More `sqlload.toml` text appended to the project's.
    pub(crate) extra_config: &'static str,
    /// Writes into the local folder of a local store after the first step.
    pub(crate) plant: fn(&std::path::Path) -> Result<(), String>,
    /// A DuckDB query over the written files, copied to a local folder that `{root}` stands for, and its expected single text result.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// A real BigQuery project the live tests may load into: only its `sqlload_` dataset.
pub(crate) struct LiveBigQuery {
    /// The service-account key file's JSON text.
    pub(crate) key: String,
    pub(crate) project: String,
    pub(crate) location: String,
    pub(crate) dataset: String,
}

/// Rows streamed through one pending Storage Write API stream into a new table.
pub(crate) struct LiveWriteApiTestCase {
    pub(crate) description: &'static str,
    pub(crate) table: &'static str,
    /// The ids of each append request's rows.
    pub(crate) batches: &'static [&'static [i64]],
    /// The row offset the first request claims; a new stream is at 0.
    pub(crate) first_offset: i64,
    pub(crate) finalize: bool,
    pub(crate) expected_stream_type: i32,
    /// Each request's error code (0 when accepted), the offset its rows landed at (-1 when none), how many rows it refused, and the first refused row's index (-1 when none).
    pub(crate) expected_append_answers: &'static [(i32, i64, usize, i64)],
    pub(crate) expected_finalized_rows: i64,
    pub(crate) expected_visible_before_commit: &'static str,
    /// `committed true` (with a commit time), or the commit's error with the stream's name as `<stream>`.
    pub(crate) expected_commit: &'static str,
    pub(crate) expected_rows: &'static str,
}

/// What one streamed table showed.
#[derive(Debug, Default)]
pub(crate) struct WriteApiOutcome {
    pub(crate) stream_type: i32,
    pub(crate) append_answers: Vec<(i32, i64, usize, i64)>,
    pub(crate) finalized_rows: i64,
    /// The rows a query saw after the appends, before the commit.
    pub(crate) visible_before_commit: String,
    pub(crate) commit: String,
    /// The rows after the commit, as `id:name:amount:placed_at:note`.
    pub(crate) rows: String,
}

/// One load of files into a live BigQuery dataset.
pub(crate) struct LiveBigQueryLoadTestCase {
    pub(crate) description: &'static str,
    pub(crate) source: &'static str,
    pub(crate) settings: &'static str,
    pub(crate) file_set: RouteFileSet,
    /// Rows in the table afterwards.
    pub(crate) expected_rows: &'static str,
}

/// One load of files into a fresh fake BigQuery project.
pub(crate) struct BigQueryLoadTestCase {
    pub(crate) description: &'static str,
    /// TOML added to `[sources.orders]`.
    pub(crate) settings: &'static str,
    pub(crate) file_set: RouteFileSet,
    /// What the fake refuses or holds before the load.
    pub(crate) prepare: fn(&sqlload_testkit::fake_bigquery::models::FakeBigQuery),
    /// Text the load error must contain; empty when the run must succeed.
    pub(crate) expected_error: &'static str,
    /// Text some statement sent must contain.
    pub(crate) expected_sent: &'static [&'static str],
    /// Text no statement sent may contain.
    pub(crate) expected_unsent: &'static [&'static str],
    /// Rows in `raw.orders` afterwards; `None` when the fake cannot apply the write.
    pub(crate) expected_rows: Option<usize>,
    /// The tables each Storage Write API commit went into, in order.
    pub(crate) expected_commits: &'static [&'static str],
    /// Load with `--reload`.
    pub(crate) reload: bool,
    /// `raw.orders`'s layout clauses in the fake afterwards; `None` when the case doesn't check it.
    pub(crate) expected_layout: Option<&'static str>,
    /// The project the case loads, from its text and the fake: through SQLLoad's own connection, or a caller's session on the fake.
    pub(crate) project: BigQueryProject,
}

/// A project from its text, loading into the fake BigQuery.
pub(crate) type BigQueryProject = fn(
    &str,
    &sqlload_testkit::fake_bigquery::models::FakeBigQuery,
) -> Result<sqlload::project::models::ProjectConfig, String>;

/// What a load into the fake BigQuery did.
#[derive(Debug, Default)]
pub(crate) struct BigQueryOutcome {
    pub(crate) error: String,
    pub(crate) plan: String,
    pub(crate) sent: Vec<String>,
    pub(crate) rows: usize,
    /// Each commit's table, the load's staging names cut to `orders__sqlload_staging_`.
    pub(crate) commits: Vec<String>,
    /// Staging or build tables left in `raw`.
    pub(crate) staged: Vec<String>,
    /// Storage Write API calls sent without a routing header.
    pub(crate) unrouted_calls: usize,
    /// `raw.orders`'s layout clauses, empty when it has none or doesn't exist.
    pub(crate) layout: String,
    /// The `location` each query job asked to run in, `None` when it named none.
    pub(crate) query_locations: Vec<Option<String>>,
}

pub(crate) struct BigQueryLocationTestCase {
    pub(crate) description: &'static str,
    pub(crate) project: BigQueryProject,
    /// The location every query job must ask for; `None` when none may name one.
    pub(crate) expected_location: Option<&'static str>,
}

/// Which test server a TLS case connects to; its index in the case's list of ports.
#[derive(Debug, Clone, Copy)]
pub(crate) enum TlsServer {
    /// Refuses connections without TLS.
    TlsOnly = 0,
    /// Offers no TLS.
    Plain = 1,
}

pub(crate) struct TlsDebugTestCase {
    pub(crate) description: &'static str,
    pub(crate) server: TlsServer,
    pub(crate) host: &'static str,
    pub(crate) user: &'static str,
    /// TLS settings for the connection, `FILES` standing for the test certificates' folder.
    pub(crate) settings: &'static str,
    /// How `debug`'s source line starts: connected or failed.
    pub(crate) expected_status: &'static str,
    /// Text that line holds.
    pub(crate) expected_text: &'static str,
}

pub(crate) struct RootPrecedenceTestCase {
    pub(crate) description: &'static str,
    /// The test certificate copied to the home folder's `.postgresql/root.crt`: one, or none.
    pub(crate) home_root: &'static [&'static str],
    /// TLS settings for the connection, `FILES` standing for the test certificates' folder.
    pub(crate) settings: &'static str,
    /// How `debug`'s source line starts: connected or failed.
    pub(crate) expected_status: &'static str,
    /// Text that line holds.
    pub(crate) expected_text: &'static str,
}

/// Where a plan-warning case reaches its server; its index in the case's list of addresses.
#[derive(Debug, Clone, Copy)]
pub(crate) enum PlanAddress {
    /// The plain server on a loopback address.
    Loopback = 0,
    /// The plain server on its network address.
    Network = 1,
    /// The TLS-only server on its network address.
    TlsNetwork = 2,
}

pub(crate) struct PlanWarningTestCase {
    pub(crate) description: &'static str,
    pub(crate) address: PlanAddress,
    pub(crate) settings: &'static str,
    pub(crate) expected_warning: bool,
}

pub(crate) struct RelayTestCase {
    pub(crate) description: &'static str,
    pub(crate) server: TlsServer,
    pub(crate) host: &'static str,
    pub(crate) mode: sqlload_auth::postgres_tls::models::SslMode,
    /// A file in the test certificates' folder.
    pub(crate) root_cert: Option<&'static str>,
    /// Whether it opens a relay rather than leaving the client to connect directly or failing.
    pub(crate) expected_relayed: bool,
    /// Text of its error; empty when it opens.
    pub(crate) expected_error: &'static str,
}

pub(crate) struct RelaySessionTestCase {
    pub(crate) description: &'static str,
    pub(crate) server: TlsServer,
    pub(crate) host: &'static str,
    pub(crate) mode: sqlload_auth::postgres_tls::models::SslMode,
    /// The socket folder's permissions.
    pub(crate) expected_folder_mode: u32,
    /// Whether the folder still exists, and a second session can connect, once the first is taken.
    pub(crate) expected_left: (bool, bool),
}

pub(crate) struct CdcTlsTestCase {
    pub(crate) description: &'static str,
    /// TLS settings for the connection, `FILES` standing for the test certificates' folder.
    pub(crate) settings: &'static str,
    pub(crate) expected_result: &'static str,
}

/// A `debug` case through the SSH bastion.
pub(crate) struct SshDebugTestCase {
    pub(crate) description: &'static str,
    pub(crate) server: TlsServer,
    /// The database port as the bastion sees it; 5432 reaches the server.
    pub(crate) port: u16,
    pub(crate) user: &'static str,
    /// The connection's TLS and `ssh` settings: `FILES` stands for the test certificates' folder, `KEYS` for the bastion's key files, `SSH_PORT` for its port.
    pub(crate) settings: &'static str,
    pub(crate) expected_status: &'static str,
    pub(crate) expected_text: &'static str,
}

/// A connection through a working bastion to a Postgres that never answers.
pub(crate) struct TunnelStageTestCase {
    pub(crate) description: &'static str,
    /// The connection's `connect_timeout` line, empty for unset.
    pub(crate) connect_timeout: &'static str,
    pub(crate) expected_text: &'static str,
    /// The fewest and most seconds `debug` may take to give up.
    pub(crate) expected_seconds: (u64, u64),
}

/// A `postgres_cdc` case through the SSH bastion.
pub(crate) struct CdcSshTestCase {
    pub(crate) description: &'static str,
    pub(crate) server: TlsServer,
    /// As in [`SshDebugTestCase::settings`].
    pub(crate) settings: &'static str,
    pub(crate) expected_result: &'static str,
}

/// A load through the bastion whose tunnel drops part way.
pub(crate) struct TunnelDropTestCase {
    pub(crate) description: &'static str,
    /// How long into the load (or, following, after streaming starts) the bastion stops.
    pub(crate) drop_after: std::time::Duration,
    pub(crate) expected_success: bool,
    /// Text the output holds; `SSH_PORT` stands for the bastion's port.
    pub(crate) expected_text: &'static str,
}

/// A ClickHouse load stopped at every statement in turn, its source switching between two states.
pub(crate) struct StoppedLoadTestCase {
    pub(crate) description: &'static str,
    /// The destination table, whose statements stop.
    pub(crate) table: &'static str,
    /// The options of every load after the first.
    pub(crate) options: sqlload::loader::models::PlanOptions,
    /// The table's state as one text.
    pub(crate) query: &'static str,
    /// Each source state: what sets it up (SQL for a database source, `day=id,...` parts for a files source), and the query's text once it is loaded.
    pub(crate) states: [(&'static str, &'static str); 2],
    pub(crate) expected_minimum_stops: usize,
}

/// One `load` of the ODBC scenario.
#[cfg(feature = "odbc")]
pub(crate) struct OdbcLoadTestCase {
    pub(crate) description: &'static str,
    /// SQL run in Postgres first.
    pub(crate) source_change: &'static str,
    /// The source's `max_text_size`.
    pub(crate) max_text_size: usize,
    /// Whether the load succeeds, and text its output holds.
    pub(crate) expected_output: (bool, &'static str),
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// A Parquet events file a ClickHouse pull test writes.
pub(crate) struct EventsFile {
    pub(crate) key: &'static str,
    pub(crate) ids: std::ops::RangeInclusive<i64>,
    pub(crate) note: Option<&'static str>,
}

/// One load of the ClickHouse pull test: the files written before it, and what it must show.
pub(crate) struct FilesPullTestCase {
    pub(crate) description: &'static str,
    pub(crate) files: Vec<EventsFile>,
    /// Text the plan holds, or the error the load fails with.
    pub(crate) expected_plan: Result<&'static str, &'static str>,
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// One load of a Google Sheets project against the fake API.
pub(crate) struct SheetsLoadTestCase {
    pub(crate) description: &'static str,
    /// The spreadsheet's tabs for this load.
    pub(crate) tabs: fn() -> Vec<sqlload_testkit::fake_sheets::models::FakeTab>,
    /// How many reads the fake refuses with 401 first.
    pub(crate) refused_reads: usize,
    /// Text the load's output holds.
    pub(crate) expected_output: &'static str,
    pub(crate) query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// A google_sheets source `plan` refuses.
pub(crate) struct SheetsRefusalTestCase {
    pub(crate) description: &'static str,
    /// The source's TOML, added to the test project.
    pub(crate) source: &'static str,
    /// Text the refusal holds.
    pub(crate) expected_output: &'static str,
}

pub(crate) struct S3ProfileTestCase {
    pub(crate) description: &'static str,
    /// The `s3` connection's `profile`.
    pub(crate) profile: &'static str,
    /// The `sqlload` command run, with no AWS keys in its environment.
    pub(crate) command: &'static str,
    /// AWS variables set for the command.
    pub(crate) variables: &'static [(&'static str, &'static str)],
    /// Text its output must contain; it never holds the file's keys.
    pub(crate) expected_text: &'static str,
    pub(crate) expected_ok: bool,
}

/// One load from a bigquery source into DuckDB.
pub(crate) struct BigQuerySourceTestCase {
    pub(crate) description: &'static str,
    /// Rows added to the fake's `marts.orders` before the load.
    pub(crate) rows: fn() -> Vec<serde_json::Value>,
    /// How many read streams break after their first row.
    pub(crate) broken_reads: usize,
    /// The table's rows after the load, as `id:label:amount:at`.
    pub(crate) expected_rows: &'static str,
    /// The row restriction the load's read session asked for.
    pub(crate) expected_restriction: &'static str,
}

/// Two loads from a bigquery source into DuckDB of a one-column table appended by that column as its cursor.
pub(crate) struct BigQueryCursorTestCase {
    pub(crate) description: &'static str,
    /// The table's column and its DDL type in the fake's `marts.values` table.
    pub(crate) column: (&'static str, &'static str),
    /// The values the first load reads, then those added before the next.
    pub(crate) values: (&'static [&'static str], &'static [&'static str]),
    /// The row restriction of the next load's read session.
    pub(crate) expected_restriction: &'static str,
    /// The loaded values, as DuckDB text in order, joined by commas.
    pub(crate) expected_values: &'static str,
}

/// A file put on the SFTP server: its absolute path there, its bytes and its modification time (Unix seconds).
pub(crate) struct SftpFile {
    pub(crate) path: &'static str,
    pub(crate) bytes: fn() -> Result<bytes::Bytes, String>,
    pub(crate) mtime: u32,
}

/// One step against the SFTP server, in order: put `files`, sign in with `sign_in`, run `command`, then check the output and DuckDB.
pub(crate) struct SftpStepTestCase {
    pub(crate) description: &'static str,
    pub(crate) files: &'static [SftpFile],
    /// The connection's sign-in and host key settings, with `KEYS` for the bastion's key files.
    pub(crate) sign_in: &'static str,
    pub(crate) command: &'static str,
    pub(crate) expected_success: bool,
    pub(crate) expected_output: &'static str,
    /// Run on the DuckDB file after the command.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// One plan of SFTP files into the fake Snowflake, with `settings` on the source.
pub(crate) struct SftpSnowflakePlanTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    pub(crate) expected_success: bool,
    pub(crate) expected_output: &'static str,
}

/// One database's run of the ODBC cursor scenario.
#[cfg(feature = "odbc")]
pub(crate) struct OdbcDriverTestCase {
    pub(crate) description: &'static str,
    pub(crate) database: sqlload_testkit::odbc_servers::models::OdbcDatabase,
    /// Appended to the connection string SQLLoad reads through.
    pub(crate) connection_options: &'static str,
    /// Lines added to the source, such as `cursor_bounds = "literals"`.
    pub(crate) source_settings: &'static str,
    /// The events and days tables as the source's `include` names them.
    pub(crate) tables: (&'static str, &'static str),
    /// Statements creating both tables and their first rows.
    pub(crate) setup: &'static [&'static str],
    /// Statements adding rows around each cursor's maximum before the second load.
    pub(crate) change: &'static [&'static str],
    /// Each table's ids and newest cursor value after the first load, then after the second.
    pub(crate) expected_tables: (&'static str, &'static str),
}

/// One driver's run of the ODBC scenario of cursor tables without a reported key.
#[cfg(feature = "odbc")]
pub(crate) struct OdbcKeylessTestCase {
    pub(crate) description: &'static str,
    pub(crate) database: sqlload_testkit::odbc_servers::models::OdbcDatabase,
    /// The driver name in the server's connection string and the one SQLLoad reads through instead; both empty to keep it.
    pub(crate) driver: (&'static str, &'static str),
    /// Both tables, each with an `at` cursor column, as the source's `include` names them.
    pub(crate) tables: (&'static str, &'static str),
    /// Statements creating both tables.
    pub(crate) setup: &'static [&'static str],
    /// Text the failed `plan` must show: each refused table's reason, ending its line, and fixes.
    pub(crate) expected_reasons: &'static [&'static str],
    /// Text it must not show.
    pub(crate) absent: &'static [&'static str],
}

pub(crate) struct SheetsUserTestCase {
    pub(crate) description: &'static str,
    /// The connection's `refresh_token`.
    pub(crate) refresh: Option<&'static str>,
    /// Refresh tokens the fake refuses as revoked.
    pub(crate) revoked: &'static [&'static str],
    pub(crate) expected_code: i32,
    /// Text the output holds.
    pub(crate) expected_output: &'static str,
    /// The grant type every token request has (plan and load each ask for a token), or none when no token is asked for.
    pub(crate) expected_grant: Option<&'static str>,
}

/// A CSV file a files merge reads, with its modified time in seconds since 1970.
pub(crate) struct MergeFile {
    pub(crate) key: &'static str,
    pub(crate) contents: &'static str,
    pub(crate) modified_secs: u64,
}

/// One load of a files merge, after writing `files`.
pub(crate) struct MergeStep {
    /// SQL run on the target before the step, such as a `DROP TABLE`.
    pub(crate) before: &'static [&'static str],
    pub(crate) files: &'static [MergeFile],
    /// Files removed from the folder before the step, by key below it.
    pub(crate) removed: &'static [&'static str],
    /// Whether the step loads; `false` plans and applies only, as `sqlload apply` does.
    pub(crate) loads: bool,
    /// Whether the step plans and loads with `--reload`.
    pub(crate) reload: bool,
    /// Text the load's error must contain; empty when it must succeed.
    pub(crate) expected_error: &'static str,
    /// Text the plan must contain when the load succeeds.
    pub(crate) expected_plan: &'static str,
}

/// A files source loading CSV files (or the `format` `settings` names) with `settings` into one table, step by step, then `check_query`'s single text.
pub(crate) struct FilesMergeTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    pub(crate) steps: &'static [MergeStep],
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// One `sqlload load --json` of an `after_load` case.
pub(crate) struct AfterLoadStep {
    /// Files written first, by path below the connection's root, such as `drop/a.csv`; one ending `.zip` is an archive of the members its contents list, each `name=contents`, separated by `;`.
    pub(crate) files: &'static [(&'static str, &'static str)],
    /// Folders removed next, by path below the root, such as `drop`.
    pub(crate) removed: &'static [&'static str],
    /// Arguments after `load --json`, such as `--exclude`.
    pub(crate) args: &'static [&'static str],
    pub(crate) expected_exit: i32,
    /// The table's `status`, `rows` and `after_load` in the report, with the plan's `errors` and `skipped` reasons (the root as `<root>`), as compact JSON.
    pub(crate) expected_report: &'static str,
}

/// A CSV files source under `drop/` with `settings`, loaded step by step into DuckDB by the executable, then the files left below the root.
pub(crate) struct AfterLoadTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    /// Folders below the root made links to a fresh folder in another directory, such as `/dev/shm`, which may be another volume.
    pub(crate) linked: &'static [(&'static str, &'static str)],
    pub(crate) steps: &'static [AfterLoadStep],
    /// Every file left below the root, sorted, as `path=contents` (`path=zip` for an archive).
    pub(crate) expected_files: &'static [&'static str],
}

/// `after_load` run directly on files in its own folder of an S3 bucket.
pub(crate) struct S3AfterLoadTestCase {
    pub(crate) description: &'static str,
    /// The case's folder in the bucket, such as `move/`; the source reads `drop/` below it.
    pub(crate) folder: &'static str,
    pub(crate) after_load: sqlload::files_source::models::AfterLoad,
    /// Files written first, by key below `folder`.
    pub(crate) files: &'static [(&'static str, &'static str)],
    /// Files rewritten, by key below `folder`, after the source's files were listed.
    pub(crate) rewritten: &'static [(&'static str, &'static str)],
    /// The report as `action status files failed`.
    pub(crate) expected_report: &'static str,
    /// Every file left below `folder`, sorted, as `key=contents`.
    pub(crate) expected_files: &'static [&'static str],
}

/// One repeated-key rule: a load of `public.readings`, merged on `sensor` with `reading_id` as cursor, from a fresh target table.
pub(crate) struct DedupeRule {
    pub(crate) description: &'static str,
    /// Table settings after the merge's own, such as `newest_by`.
    pub(crate) settings: &'static str,
    /// Text the plan's or the load's error must contain; empty when the load must succeed.
    pub(crate) expected_error: &'static str,
    /// Text the plan must contain when the load succeeds.
    pub(crate) expected_plan: &'static str,
}

/// A `newest_by` plan refuses.
pub(crate) struct DedupeRefusalTestCase {
    pub(crate) description: &'static str,
    pub(crate) rule: DedupeRule,
    /// How many tables named `app__readings` the target has afterwards.
    pub(crate) expected_tables: &'static str,
}

/// A target the repeated-key rules are checked on.
pub(crate) struct DedupeTargetTestCase {
    pub(crate) description: &'static str,
    /// The target connection's TOML lines.
    pub(crate) connection: String,
    pub(crate) schema: &'static str,
    /// A statement run on the target before each rule, so each starts from no table.
    pub(crate) reset: &'static str,
    /// The table's rows as one text value, `sensor:amount` ordered by sensor (NULLs last) and amount.
    pub(crate) check_query: &'static str,
    /// What `check_query` returns after each repeated-key rule, in their order: last row, highest, lowest, fail.
    pub(crate) expected_rows: [&'static str; 4],
}

/// A target that `delete_insert` with a cursor and a `replace_key` loads Postgres rows into twice.
pub(crate) struct ReplaceKeyTargetTestCase {
    pub(crate) description: &'static str,
    /// The target connection's TOML lines.
    pub(crate) connection: String,
    pub(crate) schema: &'static str,
    /// Statements run on the target before the first load, so it starts from no table.
    pub(crate) reset: &'static [&'static str],
    /// The table's rows as one text value, `le_version/line:amount` ordered by version (NULL last) and line.
    pub(crate) check_query: &'static str,
    /// Text each load's plan must show.
    pub(crate) expected_plan: &'static str,
    /// What `check_query` returns after each of the two loads.
    pub(crate) expected_rows: [&'static str; 2],
}

/// Loads of CSV files by `delete_insert` with `replace_key = ["le_version"]` through `sqlload load --json`, one per step, each after writing its files.
pub(crate) struct ReplacedKeysTestCase {
    pub(crate) description: &'static str,
    pub(crate) steps: &'static [&'static [MergeFile]],
    /// Each load's table `replaced_keys`, as compact JSON.
    pub(crate) expected_reports: &'static [&'static str],
}

/// A target a merge on a key with NULL parts is loaded into three times.
pub(crate) struct NullKeyTargetTestCase {
    pub(crate) description: &'static str,
    /// The target connection's TOML lines.
    pub(crate) connection: String,
    pub(crate) schema: &'static str,
    /// Statements run on the target before the first load, so it starts from no table (or from one made by hand).
    pub(crate) reset: &'static [&'static str],
    /// The table's rows as one text value, `item/site:qty` ordered by item and site (NULLs last).
    pub(crate) check_query: &'static str,
    /// What `check_query` returns after each of the three loads; or text of the first load's error.
    pub(crate) expected_rows: Result<[&'static str; 3], &'static str>,
}

/// An NDJSON files source under `drop/` with `settings`, planned by the executable into a DuckDB target, or a filesystem files target when `files_target`.
pub(crate) struct UnnestPlanTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    pub(crate) files_target: bool,
    /// The one file under `drop/`.
    pub(crate) file: &'static str,
    pub(crate) expected_ok: bool,
    /// Text the plan's output holds; empty when it plans.
    pub(crate) expected_problem: &'static str,
}

/// An NDJSON files source under `drop/` with `settings`, loaded into DuckDB once per run, then once more with `failing`'s file, which fails.
pub(crate) struct UnnestFailTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    /// Each run's new file before the failing one, as `name`, `contents`.
    pub(crate) runs: &'static [(&'static str, &'static str)],
    pub(crate) failing: (&'static str, &'static str),
    /// A file written with the failing one, which the same load reads first.
    pub(crate) alongside: Option<(&'static str, &'static str)>,
    /// Text the failed load's output holds.
    pub(crate) expected_error: &'static str,
    /// A query of the database after the failed load and what it returns: what the failure left.
    pub(crate) expected_after: (&'static str, &'static str),
}

/// An NDJSON files source under `drop/` with `settings`, loaded by the executable into DuckDB once per run, each run adding its file.
pub(crate) struct RowIdTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    /// Each run's new file, as `name`, `contents`.
    pub(crate) runs: &'static [(&'static str, &'static str)],
    /// The table's columns in order, joined by `,`.
    pub(crate) expected_columns: &'static str,
    /// A query over `raw.orders` (and its child tables) returning one text.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// An NDJSON files source under `drop/` with `settings`, loaded by the executable into a files target (`out/{table}/`) once per run, each run adding its file.
pub(crate) struct FilesTargetUnnestTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    /// Each run's new file, as `name`, `contents`.
    pub(crate) runs: &'static [(&'static str, &'static str)],
    /// A DuckDB query over the target's Parquet files, each table read as `{out}/<table>/**/*.parquet`, returning one text.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// A merge into child tables whose rows hang off root ids the merge's keys did not give (as dlt's `delete-insert` merge leaves them).
pub(crate) struct RekeyedTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    /// The run loaded before the ids are rewritten.
    pub(crate) loaded: &'static [(&'static str, &'static str)],
    /// The run merged after.
    pub(crate) merged: &'static [(&'static str, &'static str)],
    /// Statements giving the loaded roots ids their keys don't derive, their child rows following.
    pub(crate) rekey: &'static str,
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// A ClickHouse child table cleared of the items of the roots a merge stages.
pub(crate) struct ClearRowsTestCase {
    pub(crate) description: &'static str,
    /// The child table's `PARTITION BY` clause, empty for none.
    pub(crate) partition_by: &'static str,
    /// The child table's rows, as `VALUES` of `(root id, sku)`.
    pub(crate) rows: &'static str,
    /// The staged parent rows' ids, as `VALUES`.
    pub(crate) roots: &'static str,
    /// The rows left, as sorted `root:sku`, joined by `,`.
    pub(crate) expected_rows: &'static str,
    /// The staged roots left once root `r1`'s staged row is deleted, sorted and joined by `,`.
    pub(crate) expected_staged: &'static str,
}

/// `orders` loaded twice with `settings` (a replace under `unnest = "all"`) into DuckDB, Postgres and ClickHouse, each seeded first with tables named like its child tables.
pub(crate) struct NamedLikeTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    /// The naming's parent-id column, which the seeded child table of another root holds.
    pub(crate) parent_id: &'static str,
    /// Rows left in `orders__notes/orders__x__items/orders__tags/orders__items`.
    pub(crate) expected_result: &'static str,
}

/// A command run with its output piped, and a table its output must name.
pub(crate) struct PipedOutputTestCase {
    pub(crate) description: &'static str,
    /// The arguments after `--config sqlload.toml`.
    pub(crate) args: &'static [&'static str],
    pub(crate) expected_table: &'static str,
}

/// A NULL cursor setting on `public.t` and what its first `plan` and load say.
pub(crate) struct NullCursorPlanTestCase {
    pub(crate) description: &'static str,
    /// The table's settings in `[sources.app.tables."public.t"]`.
    pub(crate) settings: &'static str,
    /// Text the rendered plan (or the error that refused it) must contain, whitespace collapsed.
    pub(crate) expected_plan: &'static str,
}

/// One load of `erp.orders` and `erp.sites`, narrowed by `where`, after a change at the source.
#[cfg(feature = "odbc")]
pub(crate) struct RowFilterTestCase {
    pub(crate) description: &'static str,
    /// The source's kind: `odbc` (over psqlODBC) or `postgres`, each loading into its own DuckDB file.
    pub(crate) source_kind: &'static str,
    /// The `[connections.erp]` settings for the test database's port.
    pub(crate) connection: fn(u16) -> String,
    /// SQL run in Postgres before this load.
    pub(crate) source_change: &'static str,
    /// The `where` line of the orders table.
    pub(crate) orders_filter: &'static str,
    /// Text `plan` prints, before the load.
    pub(crate) expected_plan: &'static str,
    /// The load's arguments.
    pub(crate) load: &'static [&'static str],
    /// Whether `load` succeeds, and text its output holds.
    pub(crate) expected_output: (bool, &'static str),
    /// The loaded orders as `id:status` and sites as codes, with the count of loads the orders came from.
    pub(crate) expected_result: &'static str,
}

/// One load of `erp.t` over ODBC with a NULL cursor rule, after a change at the source.
#[cfg(feature = "odbc")]
pub(crate) struct OdbcNullCursorTestCase {
    pub(crate) description: &'static str,
    /// SQL run in Postgres before this load.
    pub(crate) source_change: &'static str,
    /// The table's cursor settings.
    pub(crate) settings: &'static str,
    /// Whether `load` succeeds, and text its output holds.
    pub(crate) expected_output: (bool, &'static str),
    /// The loaded rows, as `id:v`.
    pub(crate) expected_result: &'static str,
}

/// Two loads of a BigQuery table whose first rows include one with a NULL cursor.
pub(crate) struct BigQueryNullCursorTestCase {
    pub(crate) description: &'static str,
    /// Extra lines for the table entry.
    pub(crate) settings: &'static str,
    /// Whether the second `load` succeeds, and text its output holds.
    pub(crate) expected_output: (bool, &'static str),
    /// Whether the second load ran the NULL count as a query job.
    pub(crate) expected_count_query: bool,
    /// The loaded labels, NULL as `NULL`.
    pub(crate) expected_values: &'static str,
}

#[cfg(feature = "odbc")]
pub(crate) struct OdbcValueReadTestCase {
    pub(crate) description: &'static str,
    pub(crate) database: sqlload_testkit::odbc_servers::models::OdbcDatabase,
    /// The driver name in the server's connection string and the one SQLLoad reads through instead; both empty to keep it.
    pub(crate) driver: (&'static str, &'static str),
    /// The table as the source's `include` names it, and as DuckDB holds it.
    pub(crate) table: (&'static str, &'static str),
    /// Statements creating the table, its long column second, and its rows.
    pub(crate) setup: &'static [&'static str],
    /// The loaded table's columns in order, then its rows, as `TYPED_ROWS` shows them.
    pub(crate) expected_rows: &'static str,
}

#[cfg(feature = "odbc")]
pub(crate) struct OdbcWideTableTestCase {
    pub(crate) description: &'static str,
    /// The wide table's `TEXT` columns and rows of short values.
    pub(crate) wide: (usize, usize),
    /// Settings added to the source for the second load, and the warning its plan must show.
    pub(crate) second_settings: &'static str,
    pub(crate) expected_lines: &'static [&'static str],
    pub(crate) expected_warning: &'static str,
    /// The most the first load may hold, in KiB.
    pub(crate) expected_max_peak_kib: u64,
    /// The wide table's row count, one value, and some of its columns in order, as loaded.
    pub(crate) expected_wide: &'static str,
}

#[cfg(feature = "odbc")]
pub(crate) struct OdbcLargeValuesTestCase {
    pub(crate) description: &'static str,
    pub(crate) setup: &'static [&'static str],
    pub(crate) source_settings: &'static str,
    /// The rows of each fetch read value by value, in order.
    pub(crate) expected_fetch_rows: &'static [usize],
    /// The most any fetch's values may hold: the budget, passed by at most the row ending it.
    pub(crate) expected_max_fetch_bytes: u64,
    pub(crate) expected_log: &'static [&'static str],
    /// The table's row count, longest body and count of 2 MB bodies, as loaded.
    pub(crate) expected_values: &'static str,
}

/// A load of two small CSV tables into DuckDB through `sqlload load --json --events-file`, with `flags`.
pub(crate) struct PeakMemoryTestCase {
    pub(crate) description: &'static str,
    pub(crate) flags: &'static [&'static str],
    /// For each table: whether the report and its `table_done` event both give its peak, at least 1 MB and at most the run's.
    pub(crate) expected_tables: &'static [bool],
}

/// A merge rebuilding a DuckDB table beside itself under a fault (a kill, a table holding a key twice, its row ids moving between the copy's pieces), then run again.
pub(crate) struct RebuildFaultTestCase {
    pub(crate) description: &'static str,
    /// The rows the table starts with.
    pub(crate) rows: u32,
    /// DuckDB statements on the table before the faulted load.
    pub(crate) prepare: &'static str,
    /// Variables the faulted load runs with (`SQLLOAD_TEST_CRASH_AT`, `SQLLOAD_TEST_MOVE_ROWS`).
    pub(crate) environment: &'static [(&'static str, &'static str)],
    /// As [`run_rebuild_fault`](crate::memory_helpers::run_rebuild_fault) gives them: what a case assumes (the table's rows and the row id past its last before the load, then where a move put the rows and the table's row groups then), so a case that didn't form fails naming why, then the result.
    pub(crate) expected_result: (&'static str, &'static str),
}

/// A merge into a small DuckDB table, once updating its rows in place and once rebuilding it beside itself.
pub(crate) struct MergeRouteTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    /// Both loads' status.
    pub(crate) expected_status: &'static str,
}

/// A merge into a DuckDB table of 1 MiB strings under a memory budget, changing some of its rows.
pub(crate) struct WideMergeTestCase {
    pub(crate) description: &'static str,
    pub(crate) rows: usize,
    pub(crate) changed: usize,
    /// The changed rows carry another 1 MiB string, else one character.
    pub(crate) wide: bool,
    pub(crate) expected_status: &'static str,
    /// Phrases the table's error must hold; none when it loads.
    pub(crate) expected_error: &'static [&'static str],
    /// The table's rows after the load, and those holding the new value, `rows:changed`.
    pub(crate) expected_rows: &'static str,
}

/// What a load reported about memory.
#[derive(Debug)]
pub(crate) struct PeakMemoryReport {
    /// The report's `summary.peak_memory_bytes`, or 0.
    pub(crate) run: u64,
    /// The `run_finished` event's `peak_memory_bytes`, or 0.
    pub(crate) finished: u64,
    /// For each table: whether the report and its `table_done` event both give its peak, at least 1 MB and at most the run's.
    pub(crate) tables: Vec<bool>,
}

/// One run of a [`TypedCursorTestCase`]: the source change, then plan, apply and load of the selected tables with the typed cursor flags.
#[derive(Clone, Copy)]
pub(crate) struct TypedCursorRun {
    /// SQL run in Postgres first.
    pub(crate) source_change: &'static str,
    /// `--start-cursor-ts`, `--end-cursor-ts`, `--start-cursor-int` and `--end-cursor-int`.
    pub(crate) typed: [Option<&'static str>; 4],
    /// `--select`: the tables this run plans; empty plans every table.
    pub(crate) select: &'static [&'static str],
    /// Text the rendered plan must contain, each in turn.
    pub(crate) expected_plan: &'static [&'static str],
}

/// Postgres tables loaded into DuckDB over several runs with typed cursor flags or an integer lookback.
pub(crate) struct TypedCursorTestCase {
    pub(crate) description: &'static str,
    /// SQL creating the source tables in a fresh `public` schema.
    pub(crate) setup: &'static str,
    /// Project TOML appended after `[sources.app]`.
    pub(crate) settings: &'static str,
    pub(crate) runs: &'static [TypedCursorRun],
    /// A query on DuckDB after each run, and its single text result; empty for none.
    pub(crate) check_query: &'static str,
    /// For each run: `ok` when the plan has no errors and the load succeeds, `refused` when the plan has errors; then ` => ` and the check query's result.
    pub(crate) expected_outcomes: &'static [&'static str],
}

/// A Parquet files source into DuckDB loaded once from a file set: the load's error and the rows it left.
pub(crate) struct FileSetTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    pub(crate) file_set: SourceFiles,
    /// Text the load's error must contain; empty when it must succeed.
    pub(crate) expected_error: &'static str,
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// An append Parquet source under `drop/` with `after_load = { move_to = "done" }`, loaded into DuckDB by the executable, then given `later` files and loaded again with `--reload --yes`.
pub(crate) struct ArchivedReloadTestCase {
    pub(crate) description: &'static str,
    /// The files the first load reads and moves to `done/`, by key below `drop/`.
    pub(crate) first: &'static [ParquetFile],
    /// The files written to `drop/` before the reload.
    pub(crate) later: &'static [ParquetFile],
    /// Text the reload's plan must contain.
    pub(crate) expected_plan: &'static str,
    /// Every row as `id:score`, in order, after the reload.
    pub(crate) expected_rows: &'static str,
}

/// One run of a [`ColumnNamesTestCase`]: a file written under `drop/`, then `plan` and `load`.
pub(crate) struct NamesRun {
    pub(crate) file: &'static str,
    pub(crate) contents: &'static str,
    /// The file's bytes from `contents`: the text itself, or a workbook of rows by line and cells by `|`.
    pub(crate) encode: fn(&str) -> Result<Vec<u8>, String>,
    /// Whether `plan` and `load` succeed.
    pub(crate) expected_ok: bool,
    /// Text the plan's output holds.
    pub(crate) expected_plan: &'static str,
}

/// What the runs of a [`ColumnNamesTestCase`] did: for each run whether `plan` and `load` succeeded and the plan held its text, then the table's columns, what the check query returned, and every run's output.
#[derive(Debug, Default)]
pub(crate) struct NamesOutcome {
    pub(crate) runs: Vec<(bool, bool, bool)>,
    pub(crate) columns: String,
    pub(crate) checked: String,
    pub(crate) output: String,
}

/// A files source under `drop/` with `settings`, planned and loaded by the executable into DuckDB once per run, each run adding its file.
pub(crate) struct ColumnNamesTestCase {
    pub(crate) description: &'static str,
    /// The source's `format` and other settings, after its `path`.
    pub(crate) settings: &'static str,
    pub(crate) runs: &'static [NamesRun],
    /// The table in `raw` and its columns after the runs, in order and joined by `,`, the ones a load adds left out.
    pub(crate) expected_columns: (&'static str, &'static str),
    /// A query of the database after the runs and what it returns.
    pub(crate) check: (&'static str, &'static str),
}

/// One `plan` of an ODBC source, its catalog calls traced.
#[cfg(feature = "odbc")]
pub(crate) struct OdbcCatalogTestCase {
    pub(crate) description: &'static str,
    pub(crate) database: sqlload_testkit::odbc_servers::models::OdbcDatabase,
    /// The driver name in the server's connection string and the one SQLLoad reads through instead; both empty to keep it.
    pub(crate) driver: (&'static str, &'static str),
    /// Statements creating the tables.
    pub(crate) setup: &'static [&'static str],
    /// The source's `include`, settings and table entries.
    pub(crate) source: &'static str,
    /// The `SQLTables` and `SQLPrimaryKeys` calls and `INFORMATION_SCHEMA` queries, in order.
    pub(crate) expected_calls: &'static [&'static str],
    /// Whether `plan` succeeds, and text its output shows.
    pub(crate) expected_output: (bool, &'static [&'static str]),
    /// Text it must not show.
    pub(crate) absent: &'static [&'static str],
}

/// A project whose `plan` runs piped, with `RUNNING` rows every 300 ms: what its stderr must hold, in that order, and must not hold, at least how many `RUNNING` rows, and what its stdout must hold.
pub(crate) struct PlanProgressTestCase {
    pub(crate) description: &'static str,
    pub(crate) config: String,
    pub(crate) args: &'static [&'static str],
    pub(crate) expected_stderr: &'static [&'static str],
    pub(crate) unexpected_stderr: &'static [&'static str],
    pub(crate) least_running_rows: usize,
    pub(crate) expected_stdout: &'static [&'static str],
}

/// A run under `--json`, where in its report the phase times are (a JSON pointer), and each phase expected there: role, name, phase, ok, and whether `elapsed_ms` is a whole number.
pub(crate) struct PhaseTimesTestCase {
    pub(crate) description: &'static str,
    pub(crate) args: &'static [&'static str],
    pub(crate) pointer: &'static str,
    pub(crate) expected_phases: Vec<(String, String, String, bool, bool)>,
}

/// One target's run of the delete steps (key scans, or tombstones): a merge of `public.items` with `deletes` set, each step's rows and what its load said.
pub(crate) struct SyncDeletesTestCase {
    pub(crate) description: &'static str,
    /// The target connection's TOML lines.
    pub(crate) connection: String,
    pub(crate) schema: &'static str,
    /// Statements run on the target before the first load, so it starts from no table.
    pub(crate) reset: &'static [&'static str],
    /// `deletes = "soft"` or `"hard"`.
    pub(crate) deletes: &'static str,
    /// What the plan says the scan or the tombstones do to those rows: `soft-deletes` or `deletes`.
    pub(crate) marks: &'static str,
    /// The table's rows as one text value, `id:state` ordered by id.
    pub(crate) check_query: &'static str,
    /// After each step: `check_query`'s rows, then ` | ` and the load's note, or its error.
    pub(crate) expected_steps: Vec<String>,
}

/// A plan of `public.estimates` (a `delete_insert`) with settings and flags `plan` refuses.
pub(crate) struct SyncDeletesRefusalTestCase {
    pub(crate) description: &'static str,
    /// TOML lines added to the table's entry.
    pub(crate) settings: &'static str,
    pub(crate) sync_deletes: bool,
    /// Text the failed plan must show, compared as words.
    pub(crate) expected_error: &'static str,
}

/// A plan of `public.items` with `deletes_from` tombstones whose `deleted_at` has some type.
pub(crate) struct TombstonePlanTestCase {
    pub(crate) description: &'static str,
    pub(crate) deletes: &'static str,
    /// The Postgres type of the tombstones' `deleted_at`.
    pub(crate) deleted_at_type: &'static str,
    pub(crate) expected_failed: bool,
    /// Text the plan must show, compared as words; empty when it succeeds.
    pub(crate) expected_error: &'static str,
}

/// One load from a databricks source into DuckDB, read through the fake's result links.
pub(crate) struct DatabricksSourceTestCase {
    pub(crate) description: &'static str,
    /// Rows added to the fake's `marts.orders` before the load.
    pub(crate) rows: fn() -> Vec<serde_json::Value>,
    /// How many of the load's link downloads fail as expired links do.
    pub(crate) expired_links: usize,
    /// The table's rows after the load, as `id:label:amount:at`.
    pub(crate) expected_rows: &'static str,
    /// The end of the statement that read the table.
    pub(crate) expected_read: &'static str,
}

/// A files source loaded into a local files target, whose folder is tampered with before a second load.
pub(crate) struct PlantedTestCase {
    pub(crate) description: &'static str,
    /// The table's `write_strategy`.
    pub(crate) strategy: &'static str,
    /// Files put in the target's table folder after the first load (key below it, text; `SOURCE` is the source folder).
    pub(crate) planted: &'static [(&'static str, &'static str)],
    /// Rewrites each of the first load's records, such as into an older SQLLoad's format.
    pub(crate) rewrite: fn(&[u8]) -> Result<Vec<u8>, String>,
    pub(crate) reload: bool,
    /// Loads that commit between the second load's plan and its run.
    pub(crate) interleaved: usize,
    /// A phrase of the second load's error, if it fails.
    pub(crate) expected_error: Option<&'static str>,
    /// Then the target's `rows|loads`, its record count and its markers.
    pub(crate) expected_state: &'static str,
}

/// One load of a [`WideLoadTestCase`]: what changes before it, and how it runs.
pub(crate) struct WideStep {
    /// Postgres statements before the load (`{table}` is the table's name).
    pub(crate) change: &'static str,
    /// DuckDB statements on the target's file before the load.
    pub(crate) prepare: &'static str,
    /// Variables the load runs with.
    pub(crate) environment: &'static [(&'static str, &'static str)],
    /// The command run, with its flags: `load`, or `plan -v` to read the plan's output.
    pub(crate) command: &'static str,
    /// Its `--memory-limit`: the budget, or `off`.
    pub(crate) budget: &'static str,
}

/// Loads of a source table of 1 MiB rows into a DuckDB file under a budget that gives DuckDB its least `memory_limit`.
pub(crate) struct WideLoadTestCase {
    pub(crate) description: &'static str,
    /// The Postgres and DuckDB table's name, and its settings in the project.
    pub(crate) table: &'static str,
    pub(crate) settings: &'static str,
    /// The rows of the source table, and how many share each `k`.
    pub(crate) rows: u32,
    pub(crate) key_rows: u32,
    /// Tables of two narrow rows loaded beside it, each replaced.
    pub(crate) beside: &'static [&'static str],
    pub(crate) steps: &'static [WideStep],
    /// For each load: whether it succeeded, then each table's `rows:distinct ids:rows holding the changed body` and the recovery markers left, `|`-separated (`none` for a missing table).
    pub(crate) expected_results: &'static [(bool, &'static str)],
    /// Phrases the last load's output holds (`{table}` is the table's name).
    pub(crate) expected_output: &'static [&'static str],
}

/// One load from a duckdb source file into a DuckDB target that may already hold the table, made by another tool.
pub(crate) struct ExistingTableTestCase {
    pub(crate) description: &'static str,
    /// SQL run on the target file before the load: the table another tool made, if any.
    pub(crate) existing: &'static str,
    pub(crate) arguments: &'static [&'static str],
    /// The target's tables, the table's columns and the loaded row.
    pub(crate) expected_rows: &'static str,
}

/// One load from a duckdb source file into DuckDB, after a change to the source.
pub(crate) struct DuckDbSourceTestCase {
    pub(crate) description: &'static str,
    /// SQL run on the source file before the load; empty for none.
    pub(crate) source_change: &'static str,
    pub(crate) arguments: &'static [&'static str],
    /// The orders' rows, the target's columns, the view's row count and the query table's ids.
    pub(crate) expected_rows: &'static str,
}

/// A file a batched files load reads: its name below the folder, its rows as `(id, v, seen)`, and its modified time in seconds since 1970.
pub(crate) struct BatchFile {
    pub(crate) key: &'static str,
    pub(crate) rows: &'static [(i64, &'static str, i64)],
    pub(crate) modified_secs: u64,
}

/// `files` loaded with `settings` in one run, and again one file per run, into two tables of one target, compared.
pub(crate) struct FileBatchTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    /// `csv` or `parquet`.
    pub(crate) format: &'static str,
    pub(crate) files: &'static [BatchFile],
    /// Rows of the batched table not in the file-by-file one, then the reverse, then its `id:v` rows, then each table's commits, joined by `|`.
    pub(crate) expected_result: &'static str,
}

/// Two CSV files of 1 MiB rows, the later restating the earlier's value 1 in a row of its own, loaded under a memory budget that cuts their commits into pieces.
pub(crate) struct RestatedPiecesTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    /// The table's rows, its rows of 1, then the values under 10 bytes, joined by `:`.
    pub(crate) expected_result: &'static str,
}

/// `files` generated files (each repeating a key, and repeating keys of other files), loaded with `settings` in one run; each of `bad_files` first holds a value its column can't take, fails the load, and is then fixed and loaded again.
pub(crate) struct ManyFilesTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    pub(crate) format: &'static str,
    pub(crate) files: usize,
    pub(crate) bad_files: &'static [usize],
    /// Text the failed load's error holds; empty without `bad_files`.
    pub(crate) expected_error: &'static str,
    /// After the failed load: the files its run log records, then its commits.
    pub(crate) expected_after_error: &'static str,
    /// Rows of the table not in the newest-file-wins oracle, then the reverse, then its rows, its commits and the rows its commits recorded.
    pub(crate) expected_result: &'static str,
}

/// A caller's connection to a Postgres server, as a program embedding SQLLoad would hold one: each session is its own connection, run on a runtime of its own.
#[derive(Debug)]
pub(crate) struct PostgresCaller {
    pub(crate) port: u16,
}

/// One session of a [`PostgresCaller`]: its connection, and the runtime that drives it.
#[derive(Debug)]
pub(crate) struct PostgresCallerSession {
    /// Taken when the session drops, which may happen on an async worker, where a runtime only shuts down in the background.
    pub(crate) runtime: Option<tokio::runtime::Runtime>,
    pub(crate) client: tokio_postgres::Client,
}

pub(crate) struct PostgresSessionTestCase {
    pub(crate) description: &'static str,
    /// The table's settings in `[sources.app.tables."public.accounts"]`.
    pub(crate) settings: &'static str,
    /// SQL run on the server before the second load.
    pub(crate) change: &'static str,
    /// The second load's outcome for the table: `ok`, or a part of its problem.
    pub(crate) expected_second: &'static str,
    /// The loaded `raw.accounts` rows after it, as `id:name`, by id.
    pub(crate) expected_rows: &'static [&'static str],
}

/// One sign-in to the fake BigQuery project, then `queries` queries.
pub(crate) struct SignInTestCase {
    pub(crate) description: &'static str,
    /// The credentials file, given the fake's root and a directory to write in.
    pub(crate) file: fn(&str, &std::path::Path) -> Result<serde_json::Value, String>,
    /// Where the file goes, given that directory, and what `GOOGLE_APPLICATION_CREDENTIALS` then names.
    pub(crate) place: fn(&std::path::Path, &serde_json::Value) -> Result<Option<String>, String>,
    /// Where the metadata server is; the fake when `None`.
    pub(crate) metadata_host: Option<&'static str>,
    /// Other variables the environment sets.
    pub(crate) environment: &'static [(&'static str, &'static str)],
    pub(crate) prepare: fn(&sqlload_testkit::fake_bigquery::models::FakeBigQuery),
    pub(crate) queries: usize,
    /// The start of each sign-in request the fake saw, in order.
    pub(crate) expected_sign_ins: &'static [&'static str],
    /// Text the error must contain; empty when every query must run.
    pub(crate) expected_error: &'static str,
}

/// A caller's connection to the test ClickHouse on `port`, over its HTTP interface, as a host's ClickHouse client reaches it.
#[derive(Debug)]
pub(crate) struct ClickHouseCaller {
    pub(crate) port: u16,
}

/// One session of a [`ClickHouseCaller`]: its HTTP client, and the runtime that drives it.
#[derive(Debug)]
pub(crate) struct ClickHouseCallerSession {
    /// Taken when the session drops, which may happen on an async worker, where a runtime only shuts down in the background.
    pub(crate) runtime: Option<tokio::runtime::Runtime>,
    pub(crate) http: reqwest::Client,
    pub(crate) port: u16,
}

pub(crate) struct ClickHouseSessionTestCase {
    pub(crate) description: &'static str,
    /// The table's settings in `[sources.app.tables."public.accounts"]`.
    pub(crate) settings: &'static str,
    /// SQL run on the source before the second load.
    pub(crate) change: &'static str,
    /// The loaded table's rows after the second load, as `id:name` by id.
    pub(crate) expected_rows: &'static str,
}

/// Two loads run at once, each with a committed-rows callback of its own.
pub(crate) struct CommittedRowsTestCase {
    pub(crate) description: &'static str,
    /// Each load's settings for the source's one table, `sales.events`, which holds ids 1 to 5 over three days.
    pub(crate) settings: [&'static str; 2],
    /// Each load's end cursor, for a table read in windows.
    pub(crate) end_cursors: [Option<&'static str>; 2],
    /// Each total each load's callback hears, in order.
    pub(crate) expected_totals: [&'static [u64]; 2],
}

/// A load of several tables, some failing, heard through its table-done callback.
pub(crate) struct TableDoneTestCase {
    pub(crate) description: &'static str,
    /// SQL creating the DuckDB source's `sales` tables.
    pub(crate) source: &'static str,
    /// TOML added to `[sources.shop]`, its tables' settings included.
    pub(crate) settings: &'static str,
    /// Load with `--fail-fast`.
    pub(crate) fail_fast: bool,
    /// What the two callbacks hear, in order, loading one table at a time: text each `commit N` or `done table: rows N` / `done table: failed: why` event contains.
    pub(crate) expected_log: &'static [&'static str],
}

/// A files merge table from 1,001 one-row files, which merge in two commits (at most 1,000 files each), loaded, then loaded again with `--reload`.
pub(crate) struct CommittedReloadTestCase {
    pub(crate) description: &'static str,
    /// Each total the callback hears, in order: on the first load, then on the `--reload`.
    pub(crate) expected_totals: [&'static [u64]; 2],
}

/// A caller's BigQuery connection on the fake BigQuery, which runs SQLLoad's statements, jobs and metadata reads with SQLLoad's own client calls, as a host's BigQuery client would, and streams each Parquet file it loads through the Storage Write API.
#[derive(Debug)]
pub(crate) struct BigQueryCaller {
    /// The fake's key, project and REST and Storage Write API roots; each session signs in with a client of its own, since a connection pool or gRPC channel opened on one session's runtime hangs on another's.
    pub(crate) key: String,
    pub(crate) project: String,
    pub(crate) urls: (String, String),
}

/// One session of a [`BigQueryCaller`]: its client, and the runtime that drives it.
#[derive(Debug)]
pub(crate) struct BigQueryCallerSession {
    /// Taken when the session drops, which may happen on an async worker, where a runtime only shuts down in the background.
    pub(crate) runtime: Option<tokio::runtime::Runtime>,
    pub(crate) client: sqlload::bigquery_api::models::BigQueryClient,
}

/// A caller's Snowflake connection that sends every statement to the fake Snowflake at `base_url`.
#[derive(Debug)]
pub(crate) struct SnowflakeCaller {
    pub(crate) base_url: String,
}

/// One session of a [`SnowflakeCaller`]: its HTTP client, and the runtime that drives it.
#[derive(Debug)]
pub(crate) struct SnowflakeCallerSession {
    /// Taken when the session drops, which may happen on an async worker, where a runtime only shuts down in the background.
    pub(crate) runtime: Option<tokio::runtime::Runtime>,
    pub(crate) http: reqwest::Client,
    pub(crate) base_url: String,
}

pub(crate) struct SnowflakeSessionTestCase {
    pub(crate) description: &'static str,
    /// The caller's connection's `load_method`, `FAKE` standing for the fake's URL.
    pub(crate) load_method: &'static str,
    /// The stages that exist, by name, each on `s3://fake-bucket/`.
    pub(crate) stages: &'static [&'static str],
    pub(crate) expected_plan: &'static [&'static str],
    /// Statements the fake must and must not have received.
    pub(crate) expected_sent: &'static [&'static str],
    pub(crate) expected_unsent: &'static [&'static str],
    /// What the run's error contains.
    pub(crate) expected_error: &'static str,
    /// Whether every table loads, with no error.
    pub(crate) expected_loads: bool,
}

pub(crate) struct SessionAttrsTestCase {
    pub(crate) description: &'static str,
    /// The connection's `target_session_attrs`.
    pub(crate) setting: &'static str,
    /// The server the load read from, `a` or `b`; empty when it fails.
    pub(crate) expected_loaded: &'static str,
    /// Text the load's output contains.
    pub(crate) expected_output: &'static str,
}

pub(crate) struct HostsPinTestCase {
    pub(crate) description: &'static str,
    /// The source's kind and its settings.
    pub(crate) source: (&'static str, &'static str),
    /// Loads run, each from scratch: enough that a load spread over both servers, or balancing that never picks one, is caught.
    pub(crate) loads: usize,
    /// Servers each load reads from.
    pub(crate) expected_servers_per_load: usize,
    /// Servers the loads read from together.
    pub(crate) expected_servers_used: usize,
}
