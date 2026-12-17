use std::collections::{BTreeMap, HashMap};

use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use sqlload::adapters::dispatch::main::session::execute::execute;
use sqlload::adapters::dispatch::main::session::single_text::single_text;
use sqlload::adapters::dispatch::models::Destination;
use sqlload::command::constants::COMMAND_STACK_BYTES;
use sqlload::file_store::main::list_files::list_files;
use sqlload::file_store::main::open_folder::open_folder;
use sqlload::file_store::main::read_file::read_file;
use sqlload::file_store::main::write_file::write_file;
use sqlload::files_source::main::discover_files::discover_files;
use sqlload::loader::main::apply_project::apply_project;
use sqlload::loader::main::connect_targets::connect_targets;
use sqlload::loader::main::load_tables::load_tables;
use sqlload::loader::main::plan_project::plan_project;
use sqlload::loader::main::render_plan::render_plan;
use sqlload::loader::models::{LoadRun, PlanOptions, ProjectPlan};
use sqlload::project::main::parse_project::parse_project;
use sqlload::project::models::ProjectConfig;
use sqlload::store_paths::models::{Location, StoreKind};
use sqlload_testkit::postgres::constants::{PASSWORD, USER};
use sqlload_testkit::seaweedfs::constants::{PROFILE_KEY, REGION};
use tokio_postgres::Client;

use crate::files_target_helpers::file_batches;
use crate::test_types::{
    CdcStep, CursorSource, DebugStageTestCase, FileSetTestCase, FilesScenario,
    FilesScenarioTestCase, FilesTargetScenarioTestCase, LargePartitionTestCase, LiveDatabricks,
    MetadataRoundTripTestCase, ParquetFile, PeakMemoryReport, PeakMemoryTestCase,
    ReplacedKeysTestCase, RouteFiles, RouteOutcome, RouteTestCase, ScenarioTestCase,
    TextFilesScenarioTestCase, WrittenPartition, WrittenRow, WrittenRun,
};

/// Run the async test body `body` makes on a fresh multi-threaded runtime whose threads have the stack a command runs on, as `load` gives the threads tables load on; the body is made and polled on a thread of that stack too, as every command runs on one, rather than on the test's 2 MiB.
pub(crate) fn run_async<B, F>(body: B) -> Result<(), String>
where
    B: FnOnce() -> F + Send,
    F: std::future::Future<Output = Result<(), String>>,
{
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(COMMAND_STACK_BYTES)
        .build()
        .map_err(|error| error.to_string())?;
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(COMMAND_STACK_BYTES)
            .spawn_scoped(scope, || runtime.block_on(body()))
            .map_err(|error| format!("cannot start the test body's thread: {error}"))?
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

/// Every value of `column` across `batches`, as Arrow displays it.
pub(crate) fn column_values(batches: &[RecordBatch], column: &str) -> Result<Vec<String>, String> {
    let options = FormatOptions::default();
    let mut values = Vec::new();
    for batch in batches {
        let array = batch
            .column_by_name(column)
            .ok_or_else(|| format!("no column {column}"))?;
        let formatter =
            ArrayFormatter::try_new(array.as_ref(), &options).map_err(|error| error.to_string())?;
        values.extend((0..array.len()).map(|row| formatter.value(row).to_string()));
    }
    Ok(values)
}

/// A loader project reading `public.*` (or the `include` line `extra` starts with) from the test Postgres into an in-memory DuckDB, plus `extra` TOML.
pub(crate) fn duckdb_project(port: u16, extra: &str) -> String {
    let include = extra
        .lines()
        .next()
        .filter(|line| line.starts_with("include = "))
        .unwrap_or("include = [\"public.*\"]");
    let extra = extra.strip_prefix(include).unwrap_or(extra);
    format!(
        r#"
[connections.app_pg]
kind = "postgres"
host = "127.0.0.1"
port = {port}
user = "sqlload"
password = "sqlload"
dbname = "app"

[connections.local]
kind = "duckdb"
database = ":memory:"

[targets.dev]
connection = "local"
loader_schema = "raw"

[sources.app]
kind = "postgres"
connection = "app_pg"
{include}
exclude_columns = ["*email*"]
{extra}
"#
    )
}

/// `text` parsed, then [`described`].
pub(crate) async fn described_project(text: &str) -> Result<ProjectConfig, String> {
    described(parse_project(text, &|_| None).map_err(|error| error.to_string())?)
}

/// `project` with a description for every `[sources.*.tables]` entry that gives none, as plan requires one for a table someone wrote; an entry giving `description = ""` keeps it, so the plan fails.
pub(crate) fn described(mut project: ProjectConfig) -> Result<ProjectConfig, String> {
    for entry in project
        .sources
        .values_mut()
        .flat_map(|source| source.tables.values_mut())
    {
        entry
            .description
            .get_or_insert_with(|| "Test table.".to_owned());
    }
    Ok(project)
}

/// Plan, apply and load once: the rendered plan, or the error text when any step fails.
pub(crate) async fn run_once(
    project_text: &str,
    destinations: &BTreeMap<String, Destination>,
    options: &PlanOptions,
) -> Result<String, String> {
    let project = described_project(project_text).await?;
    let plan = plan_project(&project, destinations, options)
        .await
        .map_err(|error| error.to_string())?;
    let (lines, ok) = render_plan(&plan, true);
    ok.then_some(()).ok_or_else(|| lines.join("\n"))?;
    apply_project(&plan, destinations)
        .await
        .map_err(|error| error.to_string())?;
    load_all(&project, &plan, destinations).await?;
    Ok(lines.join("\n"))
}

/// Plan, apply and load the tables `select` picks (every table when empty) of an already parsed `project`: the rendered plan, or the error text when any step fails.
pub(crate) async fn load_selected(
    project: &ProjectConfig,
    destinations: &BTreeMap<String, Destination>,
    select: &[&str],
) -> Result<String, String> {
    let options = PlanOptions {
        select: select.iter().map(|name| (*name).to_owned()).collect(),
        ..PlanOptions::default()
    };
    let plan = plan_project(project, destinations, &options)
        .await
        .map_err(|error| error.to_string())?;
    let (lines, ok) = render_plan(&plan, true);
    ok.then_some(()).ok_or_else(|| lines.join("\n"))?;
    apply_project(&plan, destinations)
        .await
        .map_err(|error| error.to_string())?;
    load_with_options(project, &plan, destinations, &options).await?;
    Ok(lines.join("\n"))
}

/// Load every table of `plan`; the first table that failed is the error.
pub(crate) async fn load_all(
    project: &ProjectConfig,
    plan: &ProjectPlan,
    destinations: &BTreeMap<String, Destination>,
) -> Result<(), String> {
    load_with_options(project, plan, destinations, &PlanOptions::default()).await
}

/// Load every table of `plan` with `options`; every failed table is in the error.
pub(crate) async fn load_with_options(
    project: &ProjectConfig,
    plan: &ProjectPlan,
    destinations: &BTreeMap<String, Destination>,
    options: &PlanOptions,
) -> Result<(), String> {
    let run = LoadRun {
        project,
        destinations,
        host: None,
        options,
    };
    let failures: Vec<String> = load_tables(&run, plan, None, (None, None))
        .await
        .into_iter()
        .filter_map(|outcome| {
            outcome
                .loaded
                .err()
                .map(|reason| format!("{}: {reason}", outcome.table))
        })
        .collect();
    failures
        .is_empty()
        .then_some(())
        .ok_or_else(|| failures.join("\n"))
}

/// The rendered plan, or the error that stopped it.
async fn plan_text(
    project_text: &str,
    destinations: &BTreeMap<String, Destination>,
) -> Result<String, String> {
    let project = described_project(project_text).await?;
    let plan = plan_project(&project, destinations, &PlanOptions::default())
        .await
        .map_err(|error| error.to_string())?;
    Ok(render_plan(&plan, true).0.join("\n"))
}

/// Run a scenario's loads on fresh source tables and a fresh DuckDB; the check query's result.
pub(crate) async fn run_scenario(
    client: &Client,
    port: u16,
    test_case: &ScenarioTestCase,
) -> Result<Option<String>, String> {
    client
        .batch_execute("DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public;")
        .await
        .map_err(|error| error.to_string())?;
    client
        .batch_execute(test_case.setup)
        .await
        .map_err(|error| error.to_string())?;
    let text = duckdb_project(port, test_case.settings);
    let project = described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let Some(duckdb @ Destination::DuckDb(_)) = destinations.get("dev") else {
        return Err("no DuckDB destination".to_owned());
    };
    for (index, run) in test_case.runs.iter().enumerate() {
        client
            .batch_execute(run.source_change)
            .await
            .map_err(|error| error.to_string())?;
        let hand_edits: Vec<String> = run
            .destination_change
            .split_terminator(';')
            .map(str::to_owned)
            .collect();
        execute(duckdb, hand_edits)
            .await
            .map_err(|error| error.to_string())?;
        let options = PlanOptions {
            reload: run.reload,
            start_cursor: run.window.0.map(str::to_owned),
            end_cursor: run.window.1.map(str::to_owned),
            select: run.select.iter().map(|name| (*name).to_owned()).collect(),
            ..PlanOptions::default()
        };
        let run_text = format!("{text}{}", run.settings);
        let outcome = run_once(&run_text, &destinations, &options).await;
        let error = outcome.as_ref().err().cloned().unwrap_or_default();
        let planned = outcome.unwrap_or_default();
        assert!(
            words(&error).contains(&words(run.expected_error))
                && error.is_empty() == run.expected_error.is_empty()
                && words(&planned).contains(&words(run.expected_plan)),
            "{} run {}: {error}{planned}",
            test_case.description,
            index + 1
        );
    }
    single_text(duckdb, test_case.check_query.to_owned())
        .await
        .map_err(|error| error.to_string())
}

/// A local directory store, and its `[connections.files]` TOML.
pub(crate) fn local_store(_: &str, directory: &std::path::Path) -> (StoreKind, String) {
    let root = directory.display().to_string();
    let toml = format!("kind = \"filesystem\"\nroot = \"{root}\"");
    (StoreKind::Filesystem { root }, toml)
}

/// The SeaweedFS bucket store, and its `[connections.files]` TOML.
pub(crate) fn seaweedfs_store(endpoint: &str, _: &std::path::Path) -> (StoreKind, String) {
    let toml = format!(
        "kind = \"s3\"\nbucket = \"example-bucket-test\"\nregion = \"{REGION}\"\nendpoint = \"{endpoint}\""
    );
    let store = StoreKind::S3 {
        bucket: "example-bucket-test".to_owned(),
        region: Some(REGION.to_owned()),
        endpoint: Some(endpoint.to_owned()),
        profile: None,
        keys: None,
    };
    (store, toml)
}

/// A Parquet file of `file`'s rows.
pub(crate) fn parquet_bytes(file: &ParquetFile) -> Result<bytes::Bytes, String> {
    let mut columns: Vec<(&str, arrow_array::ArrayRef)> = vec![
        (
            "id",
            std::sync::Arc::new(arrow_array::Int64Array::from(file.ids.to_vec())),
        ),
        (
            "score",
            std::sync::Arc::new(arrow_array::Float64Array::from(vec![
                file.score;
                file.ids.len()
            ])),
        ),
    ];
    columns.extend(file.extra.map(|extra| {
        let array: arrow_array::ArrayRef =
            std::sync::Arc::new(arrow_array::StringArray::from(vec![extra; file.ids.len()]));
        ("extra", array)
    }));
    let batch = RecordBatch::try_from_iter(columns).map_err(|error| error.to_string())?;
    let mut buffer: Vec<u8> = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buffer, batch.schema(), None)
        .map_err(|error| error.to_string())?;
    writer.write(&batch).map_err(|error| error.to_string())?;
    writer.close().map_err(|error| error.to_string())?;
    Ok(bytes::Bytes::from(buffer))
}

/// Two rows of `id` and `score` as a Parquet file, whatever `_text` says: a text files scenario's Parquet file.
pub(crate) fn two_scores_parquet(_text: &str) -> Result<bytes::Bytes, String> {
    parquet_bytes(&ParquetFile {
        key: "part-0.parquet",
        ids: &[1, 2],
        score: 1.0,
        extra: None,
    })
}

/// A `delete_insert` files source into DuckDB with one partition of `test_case.files` files that alone have an `extra` column (outside the newest files the plan samples), then that partition's neighbour rewritten; the check query's result.
pub(crate) async fn run_large_partition(
    directory: &std::path::Path,
    test_case: &LargePartitionTestCase,
) -> Result<Option<String>, String> {
    let wide: Vec<(String, ParquetFile)> = (1..=test_case.files)
        .map(|id| {
            (
                format!("day=2026-11-01/part-{id:05}.parquet"),
                ParquetFile {
                    key: "",
                    ids: &[],
                    score: id as f64,
                    extra: Some("x"),
                },
            )
        })
        .collect();
    let mut first: Vec<(&str, bytes::Bytes)> = Vec::new();
    for (key, file) in &wide {
        first.push((
            key.as_str(),
            parquet_bytes(&ParquetFile { ids: &[7], ..*file })?,
        ));
    }
    let late = ParquetFile {
        key: "day=2026-11-02/part-0.parquet",
        ids: &[8],
        score: 0.0,
        extra: None,
    };
    first.push((late.key, parquet_bytes(&late)?));
    let rewritten = ParquetFile {
        ids: &[8, 9],
        ..late
    };
    let scenario = FilesScenario {
        description: test_case.description,
        store: local_store,
        settings: "write_strategy = \"delete_insert\"\ncursor_column = \"day\"\npartition_columns = { day = \"date\" }\nbatch_size = \"1d\"\n",
        runs: vec![
            WrittenRun {
                files: first,
                expected_error: "",
                expected_plan: "2 batches, up to 1,000 files or about 1 GB per commit",
            },
            WrittenRun {
                files: vec![(rewritten.key, parquet_bytes(&rewritten)?)],
                expected_error: "",
                expected_plan: test_case.expected_plan,
            },
        ],
        check_query: "SELECT count(*) || ',' || count(extra) || ',' || count(DISTINCT _sqlload_source_file) || ',' || string_agg(DISTINCT CAST(id AS VARCHAR), '/' ORDER BY CAST(id AS VARCHAR)) FROM raw.scores",
    };
    run_written_files("", directory, scenario).await
}

/// Run a files scenario: write each run's files under a fresh `scores-<uuid>/` folder, then plan, apply and load into a fresh DuckDB.
pub(crate) async fn run_files_scenario(
    endpoint: &str,
    directory: &std::path::Path,
    test_case: &FilesScenarioTestCase,
) -> Result<Option<String>, String> {
    let runs: Vec<WrittenRun<'_>> = test_case
        .runs
        .iter()
        .map(|run| {
            let files = run
                .files
                .iter()
                .map(|file| Ok((file.key, parquet_bytes(file)?)))
                .collect::<Result<Vec<_>, String>>()?;
            Ok(WrittenRun {
                files,
                expected_error: run.expected_error,
                expected_plan: "",
            })
        })
        .collect::<Result<_, String>>()?;
    let scenario = FilesScenario {
        description: test_case.description,
        store: test_case.store,
        settings: test_case.settings,
        runs,
        check_query: test_case.check_query,
    };
    run_written_files(endpoint, directory, scenario).await
}

/// Load `test_case`'s file set once from a local folder into DuckDB, checking the load's error; the check query's result.
pub(crate) async fn run_file_set(
    directory: &std::path::Path,
    test_case: &FileSetTestCase,
) -> Result<Option<String>, String> {
    let files = (test_case.file_set)()?;
    let scenario = FilesScenario {
        description: test_case.description,
        store: local_store,
        settings: test_case.settings,
        runs: vec![WrittenRun {
            files: files
                .iter()
                .map(|(key, contents)| (key.as_str(), contents.clone()))
                .collect(),
            expected_error: test_case.expected_error,
            expected_plan: "",
        }],
        check_query: test_case.check_query,
    };
    run_written_files("", directory, scenario).await
}

/// Run a JSON or CSV files scenario like [`run_files_scenario`].
pub(crate) async fn run_text_files_scenario(
    endpoint: &str,
    directory: &std::path::Path,
    test_case: &TextFilesScenarioTestCase,
) -> Result<Option<String>, String> {
    let runs: Vec<WrittenRun<'_>> = test_case
        .runs
        .iter()
        .map(|run| {
            let files = run
                .files
                .iter()
                .map(|file| Ok((file.key, (file.encode)(file.contents)?)))
                .collect::<Result<Vec<_>, String>>()?;
            Ok(WrittenRun {
                files,
                expected_error: run.expected_error,
                expected_plan: run.expected_plan,
            })
        })
        .collect::<Result<_, String>>()?;
    let scenario = FilesScenario {
        description: test_case.description,
        store: test_case.store,
        settings: test_case.settings,
        runs,
        check_query: test_case.check_query,
    };
    run_written_files(endpoint, directory, scenario).await
}

/// A file as written, uncompressed.
pub(crate) fn plain(text: &str) -> Result<bytes::Bytes, String> {
    Ok(bytes::Bytes::from(text.to_owned()))
}

/// A file gzip-compressed, in two gzip members (as concatenated uploads write them).
pub(crate) fn gzip(text: &str) -> Result<bytes::Bytes, String> {
    use std::io::Write;
    let (first, second) = text.as_bytes().split_at(text.len() / 2);
    let mut compressed: Vec<u8> = Vec::new();
    for part in [first, second] {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(part).map_err(|error| error.to_string())?;
        compressed.extend(encoder.finish().map_err(|error| error.to_string())?);
    }
    Ok(bytes::Bytes::from(compressed))
}

/// A gzip file whose first 10,000 lines (`{"id":0}`, ...) fill the schema sample, so the text comes after it.
pub(crate) fn after_sample(text: &str) -> Result<bytes::Bytes, String> {
    let padding: String = (0..10_000).map(|id| format!("{{\"id\":{id}}}\n")).collect();
    gzip(&format!("{padding}{text}"))
}

/// A CSV of `code,amount` whose sampled rows hold numeric codes, then `text`.
pub(crate) fn codes_after_sample(text: &str) -> Result<bytes::Bytes, String> {
    let sampled: String = (0..10_000)
        .map(|row| format!("{},1.00\n", 1_099_999_500_115_812_i64 + row))
        .collect();
    plain(&format!("code,amount\n{sampled}{text}"))
}

/// A file zstd-compressed.
pub(crate) fn zstd(text: &str) -> Result<bytes::Bytes, String> {
    zstd::encode_all(text.as_bytes(), 3)
        .map(bytes::Bytes::from)
        .map_err(|error| error.to_string())
}

async fn run_written_files(
    endpoint: &str,
    directory: &std::path::Path,
    scenario: FilesScenario<'_>,
) -> Result<Option<String>, String> {
    let (store, connection) = (scenario.store)(endpoint, directory);
    let prefix = format!("scores-{}/", uuid::Uuid::new_v4());
    let text = format!(
        "[connections.files]\n{}\n\n[connections.local]\nkind = \"duckdb\"\ndatabase = \":memory:\"\n\n[targets.dev]\nconnection = \"local\"\nloader_schema = \"raw\"\n\n[sources.scores]\nkind = \"files\"\ndescription = \"Test table.\"\nconnection = \"files\"\npath = \"{prefix}\"\n{}\n",
        connection, scenario.settings
    );
    let folder = open_folder(&Location { store, prefix }).map_err(|error| error.to_string())?;
    let project = described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let Some(duckdb @ Destination::DuckDb(_)) = destinations.get("dev") else {
        return Err("no DuckDB destination".to_owned());
    };
    for (index, run) in scenario.runs.into_iter().enumerate() {
        let (expected_error, expected_plan) = (run.expected_error, run.expected_plan);
        for (key, contents) in run.files {
            write_file(&folder, key, contents)
                .await
                .map_err(|error| error.to_string())?;
        }
        let plan = plan_text(&text, &destinations)
            .await
            .unwrap_or_else(|error| error);
        assert!(
            plan.contains(expected_plan),
            "{} run {}: {plan}",
            scenario.description,
            index + 1
        );
        let error = run_once(&text, &destinations, &PlanOptions::default())
            .await
            .err()
            .unwrap_or_default();
        assert!(
            words(&error).contains(&words(expected_error))
                && error.is_empty() == expected_error.is_empty(),
            "{} run {}: {error}",
            scenario.description,
            index + 1
        );
    }
    single_text(duckdb, scenario.check_query.to_owned())
        .await
        .map_err(|error| error.to_string())
}

/// A project loading every `orders` table from the test Postgres into the files connection `lake`, plus `target` under `[targets.lake]` and `settings` under `[sources.app]`.
fn files_target_project(port: u16, connection: &str, target: &str, settings: &str) -> String {
    format!(
        r#"
[connections.app_pg]
kind = "postgres"
host = "127.0.0.1"
port = {port}
user = "sqlload"
password = "sqlload"
dbname = "app"

[connections.lake]
{connection}

[targets.lake]
connection = "lake"
path = "PREFIX/{{source}}/{{table}}/"
{target}

[sources.app]
kind = "postgres"
connection = "app_pg"
include = ["*.orders"]
{settings}
"#
    )
}

pub(crate) fn two_days() -> Result<Vec<(String, bytes::Bytes)>, String> {
    let mut files = day_files("2026-11-01", (2, 0), None)?;
    files.extend(day_files("2026-11-02", (1, 0), None)?);
    Ok(files)
}

/// [`two_days`], the first day decades back: the Storage Write API refuses rows of a date partition over 10 years past.
pub(crate) fn past_and_recent_days() -> Result<Vec<(String, bytes::Bytes)>, String> {
    let mut files = day_files("1990-01-01", (2, 0), None)?;
    files.extend(day_files("2026-11-02", (1, 0), None)?);
    Ok(files)
}

/// Enough files for two batches.
pub(crate) fn two_batches() -> Result<Vec<(String, bytes::Bytes)>, String> {
    let mut files = day_files("2026-11-01", (1000, 0), None)?;
    files.extend(day_files("2026-11-02", (1, 0), None)?);
    Ok(files)
}

pub(crate) fn with_text() -> Result<Vec<(String, bytes::Bytes)>, String> {
    day_files("2026-11-01", (1, 0), Some("{\"a\": 1}"))
}

pub(crate) fn long_names() -> Result<Vec<(String, bytes::Bytes)>, String> {
    day_files("2026-11-01", (300, 1500), None)
}

/// A full first batch of plain files, then a batch holding one the direct `COPY` must not load (`Float16`); the newest files, which planning samples, are plain.
pub(crate) fn half_float_later() -> Result<Vec<(String, bytes::Bytes)>, String> {
    let mut files = day_files("2026-11-01", (1000, 0), None)?;
    files.push(half_float_file("day=2026-11-02/part-0.parquet")?);
    files.extend(day_files("2026-11-03", (25, 0), None)?);
    Ok(files)
}

pub(crate) fn nothing(_: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {}

pub(crate) fn no_user_stage(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    fake.state.lock().denied_stages.push("@~".to_owned());
}

pub(crate) fn no_internal_stage(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    fake.state
        .lock()
        .denied_stages
        .extend(["@~".to_owned(), "%".to_owned()]);
}

pub(crate) fn no_stage_or_host(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    no_internal_stage(fake);
    fake.state.lock().streaming_unreachable = true;
}

pub(crate) fn no_stage_or_channel(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    no_internal_stage(fake);
    fake.state.lock().channels_refused = true;
}

pub(crate) fn integration(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    fake.state.lock().integrations.insert("LAKE_INT".to_owned());
}

/// The integration, and a `_SQLLOAD_STAGE` on the right URL that uses another one.
pub(crate) fn stage_on_other_integration(
    fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake,
) {
    integration(fake);
    fake.state.lock().stages.insert(
        "_SQLLOAD_STAGE".to_owned(),
        ("s3://fake-bucket/".to_owned(), "OTHER_INT".to_owned()),
    );
}

/// The integration, and a load folder a failed run left long ago.
pub(crate) fn old_leftovers(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    integration(fake);
    let mut state = fake.state.lock();
    state.objects_modified = Some("2020-01-01T00:00:00.000Z".to_owned());
    state.objects.insert(
        "fake-bucket/_sqlload/old-load/00001/part-00001.parquet".to_owned(),
        b"PAR1".to_vec(),
    );
}

/// The managed stage already exists, reading the bucket.
pub(crate) fn stage_exists(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    fake.state.lock().stages.insert(
        "_SQLLOAD_STAGE".to_owned(),
        ("s3://fake-bucket/".to_owned(), "LAKE_INT".to_owned()),
    );
}

/// Only an integration `LAKE_INT` matches through `SHOW`'s wildcard exists.
pub(crate) fn similar_integration(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    fake.state.lock().integrations.insert("LAKEXINT".to_owned());
    fake.state
        .lock()
        .integrations
        .insert("LAKE_INT_OLD".to_owned());
}

/// The driver answers every `PUT` with a server problem.
pub(crate) fn flaky_probes(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    fake.state.lock().driver_failure = Some(("000603".to_owned(), "internal error".to_owned()));
}

/// Files whose names pass the statement limit in total, with a text column to hash.
pub(crate) fn long_names_with_text() -> Result<Vec<(String, bytes::Bytes)>, String> {
    day_files("2026-11-01", (300, 1500), Some("x"))
}

/// One Parquet file with a timestamp column of `nanos` nanoseconds or microseconds.
fn timestamp_file(key: String, nanos: bool) -> Result<(String, bytes::Bytes), String> {
    let units: [arrow_array::ArrayRef; 2] = [
        std::sync::Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![1])),
        std::sync::Arc::new(arrow_array::TimestampNanosecondArray::from(vec![1_000])),
    ];
    let at = units[usize::from(nanos)].clone();
    let ids: arrow_array::ArrayRef = std::sync::Arc::new(arrow_array::Int64Array::from(vec![1]));
    let batch =
        RecordBatch::try_from_iter([("id", ids), ("at", at)]).map_err(|error| error.to_string())?;
    let mut buffer: Vec<u8> = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buffer, batch.schema(), None)
        .map_err(|error| error.to_string())?;
    writer.write(&batch).map_err(|error| error.to_string())?;
    writer.close().map_err(|error| error.to_string())?;
    Ok((key, bytes::Bytes::from(buffer)))
}

/// The newest files, which planning samples, hold nanoseconds.
pub(crate) fn nanos_newest() -> Result<Vec<(String, bytes::Bytes)>, String> {
    Ok(vec![timestamp_file(
        "day=2026-11-01/part-0.parquet".to_owned(),
        true,
    )?])
}

/// A full batch of microseconds, a batch of nanoseconds, then a batch of microseconds, the newest files planning samples.
pub(crate) fn nanos_in_a_later_batch() -> Result<Vec<(String, bytes::Bytes)>, String> {
    let mut files: Vec<(String, bytes::Bytes)> = Vec::new();
    for (day, count, nanos) in [
        ("2026-11-01", 1000, false),
        ("2026-11-02", 1000, true),
        ("2026-11-03", 25, false),
    ] {
        for index in 0..count {
            files.push(timestamp_file(
                format!("day={day}/part-{index:05}.parquet"),
                nanos,
            )?);
        }
    }
    Ok(files)
}

/// One Parquet file whose timestamp is an INT96 under an embedded Arrow type of microseconds, which `ArrowWriter` cannot produce.
fn int96_file(key: String) -> Result<(String, bytes::Bytes), String> {
    let text = |error: parquet::errors::ParquetError| error.to_string();
    let schema = parquet::schema::parser::parse_message_type(
        "message m { required int64 id; required int96 at; }",
    )
    .map_err(text)?;
    let arrow = arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
        arrow_schema::Field::new(
            "at",
            arrow_schema::DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
            false,
        ),
    ]);
    let properties = parquet::file::properties::WriterProperties::builder()
        .set_key_value_metadata(Some(vec![parquet::file::metadata::KeyValue::new(
            parquet::arrow::ARROW_SCHEMA_META_KEY.to_owned(),
            parquet::arrow::encode_arrow_schema(&arrow),
        )]))
        .build();
    let mut buffer: Vec<u8> = Vec::new();
    let mut writer = parquet::file::writer::SerializedFileWriter::new(
        &mut buffer,
        std::sync::Arc::new(schema),
        std::sync::Arc::new(properties),
    )
    .map_err(text)?;
    let mut group = writer.next_row_group().map_err(text)?;
    let mut ids = group.next_column().map_err(text)?.ok_or("no id column")?;
    ids.typed::<parquet::data_type::Int64Type>()
        .write_batch(&[1], None, None)
        .map_err(text)?;
    ids.close().map_err(text)?;
    let mut ats = group.next_column().map_err(text)?.ok_or("no at column")?;
    ats.typed::<parquet::data_type::Int96Type>()
        .write_batch(
            &[parquet::data_type::Int96::from(vec![0, 0, 2_440_588])],
            None,
            None,
        )
        .map_err(text)?;
    ats.close().map_err(text)?;
    group.close().map_err(text)?;
    writer.close().map_err(text)?;
    Ok((key, bytes::Bytes::from(buffer)))
}

/// The newest files, which planning samples, hold an INT96 under an embedded type the direct route allows.
pub(crate) fn int96_newest() -> Result<Vec<(String, bytes::Bytes)>, String> {
    Ok(vec![int96_file(
        "day=2026-11-01/part-0.parquet".to_owned(),
    )?])
}

/// A full batch of microseconds, a batch of INT96 under embedded microseconds, then a batch of microseconds, the newest files planning samples.
pub(crate) fn int96_in_a_later_batch() -> Result<Vec<(String, bytes::Bytes)>, String> {
    let mut files: Vec<(String, bytes::Bytes)> = Vec::new();
    for index in 0..1000 {
        files.push(timestamp_file(
            format!("day=2026-11-01/part-{index:05}.parquet"),
            false,
        )?);
        files.push(int96_file(format!(
            "day=2026-11-02/part-{index:05}.parquet"
        ))?);
    }
    for index in 0..25 {
        files.push(timestamp_file(
            format!("day=2026-11-03/part-{index:05}.parquet"),
            false,
        )?);
    }
    Ok(files)
}

/// `debug` on a project whose connection has `stage`, against a fake prepared as the case says: its lines, and the statements sent.
pub(crate) async fn run_debug(
    stage: &str,
    test_case: &DebugStageTestCase,
) -> Result<(Vec<String>, Vec<String>), String> {
    let fake =
        sqlload_testkit::fake_snowflake::main::start_fake_snowflake::start_fake_snowflake().await?;
    (test_case.prepare)(&fake);
    let base = fake.base_url.clone();
    let text = format!(
        "[connections.wh]\nkind = \"snowflake\"\naccount = \"acct\"\nuser = \"loader\"\nauthenticator = \"programmatic_access_token\"\ntoken = \"t\"\ndatabase = \"DB\"\nbase_url = \"{base}\"\nload_method = {}\n\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"RAW\"\n",
        stage.replace("FAKE", &base)
    );
    let project = described_project(&text).await?;
    let (lines, _) = sqlload::loader::main::debug_project::debug_project(&project, true).await;
    let sent = fake.state.lock().statements.clone();
    Ok((lines, sent))
}

/// `ORDERS` already exists, its stage refused to this role (it does not own it), and so is `@~`.
pub(crate) fn not_owned(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    orders_exists(fake);
    fake.state
        .lock()
        .denied_stages
        .extend(["@~".to_owned(), "%\"ORDERS\"".to_owned()]);
}

/// The integration, and `ORDERS` already loaded.
pub(crate) fn integration_and_orders(
    fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake,
) {
    integration(fake);
    orders_exists(fake);
}

/// `ORDERS` already exists, with the columns a load of the route files gives it.
fn orders_exists(fake: &sqlload_testkit::fake_snowflake::models::FakeSnowflake) {
    let mut state = fake.state.lock();
    state.tables.entry("ORDERS".to_owned()).or_default().columns = [
        "ID",
        "SCORE",
        "DAY",
        "_SQLLOAD_SOURCE_FILE",
        "_SQLLOAD_SOURCE_VERSION",
        "_SQLLOAD_SOURCE_ROW",
        "_SQLLOAD_LOAD_ID",
        "_SQLLOAD_LOADED_AT",
    ]
    .iter()
    .zip([
        "NUMBER",
        "FLOAT",
        "DATE",
        "TEXT",
        "TEXT",
        "NUMBER",
        "TEXT",
        "TIMESTAMP_TZ",
    ])
    .map(|(column, data_type)| ((*column).to_owned(), data_type.to_owned()))
    .collect();
}

/// `count` small Parquet files of `day` in hive form, ids from 1, with `extra` when given; `padding` lengthens their names.
pub(crate) fn day_files(
    day: &str,
    (count, padding): (usize, usize),
    extra: Option<&'static str>,
) -> Result<Vec<(String, bytes::Bytes)>, String> {
    (0..count)
        .map(|index| {
            let file = ParquetFile {
                key: "",
                ids: &[1, 2],
                score: 1.0,
                extra,
            };
            Ok((
                format!("day={day}/part-{index:05}{}.parquet", "x".repeat(padding)),
                parquet_bytes(&file)?,
            ))
        })
        .collect()
}

/// One Parquet file with a `Float16` column, which makes Snowflake reject the whole file, so the direct `COPY` never loads it.
pub(crate) fn half_float_file(key: &str) -> Result<(String, bytes::Bytes), String> {
    let ids: arrow_array::ArrayRef = std::sync::Arc::new(arrow_array::Int64Array::from(vec![1]));
    let halves = arrow_cast::cast(
        &arrow_array::Float32Array::from(vec![1.5]),
        &arrow_schema::DataType::Float16,
    )
    .map_err(|error| error.to_string())?;
    let batch = RecordBatch::try_from_iter([("id", ids), ("half", halves)])
        .map_err(|error| error.to_string())?;
    let mut buffer: Vec<u8> = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buffer, batch.schema(), None)
        .map_err(|error| error.to_string())?;
    writer.write(&batch).map_err(|error| error.to_string())?;
    writer.close().map_err(|error| error.to_string())?;
    Ok((key.to_owned(), bytes::Bytes::from(buffer)))
}

/// The parity fixture `files` in one `day` folder.
fn fixture_in_a_day(
    files: sqlload_testkit::parity::models::ParityFiles,
) -> Result<Vec<(String, bytes::Bytes)>, String> {
    Ok(
        sqlload_testkit::parity::main::fixture_files::fixture_files(files)?
            .into_iter()
            .map(|(key, body)| (format!("day=2026-11-01/{key}"), body))
            .collect(),
    )
}

/// Parquet of every type the direct `COPY` loads.
pub(crate) fn every_parquet_type() -> Result<Vec<(String, bytes::Bytes)>, String> {
    fixture_in_a_day(sqlload_testkit::parity::models::ParityFiles::EveryType)
}

/// Parquet of every physical storage of those types.
pub(crate) fn every_parquet_storage() -> Result<Vec<(String, bytes::Bytes)>, String> {
    fixture_in_a_day(sqlload_testkit::parity::models::ParityFiles::StoredTypes)
}

/// NDJSON of every inferred type.
pub(crate) fn every_ndjson_type() -> Result<Vec<(String, bytes::Bytes)>, String> {
    fixture_in_a_day(sqlload_testkit::parity::models::ParityFiles::NdjsonValues)
}

/// `json` files in both layouts.
pub(crate) fn json_layouts() -> Result<Vec<(String, bytes::Bytes)>, String> {
    fixture_in_a_day(sqlload_testkit::parity::models::ParityFiles::JsonLayouts)
}

/// CSV of every inferred type.
pub(crate) fn every_csv_type() -> Result<Vec<(String, bytes::Bytes)>, String> {
    fixture_in_a_day(sqlload_testkit::parity::models::ParityFiles::CsvValues)
}

/// One CSV file that quotes no value, though one holds a quote.
pub(crate) fn unquoted_csv() -> Result<Vec<(String, bytes::Bytes)>, String> {
    Ok(vec![(
        "day=2026-11-01/part-0.csv".to_owned(),
        bytes::Bytes::from_static(b"id,s\n1,12\" pipe\n2,y\n"),
    )])
}

/// Load the case's files into a fresh fake Snowflake; what was planned and sent, and what stayed staged.
pub(crate) async fn run_route(
    directory: &std::path::Path,
    test_case: &RouteTestCase,
) -> Result<RouteOutcome, String> {
    let fake =
        sqlload_testkit::fake_snowflake::main::start_fake_snowflake::start_fake_snowflake().await?;
    (test_case.prepare)(&fake);
    let (root, base) = (directory.display().to_string(), fake.base_url.clone());
    let store = [
        StoreKind::Filesystem { root: root.clone() },
        StoreKind::S3 {
            bucket: "fake-bucket".to_owned(),
            region: Some("us-east-1".to_owned()),
            endpoint: Some(base.clone()),
            profile: None,
            keys: None,
        },
    ][usize::from(test_case.files == RouteFiles::Bucket)]
    .clone();
    let source = open_folder(&Location {
        store,
        prefix: "src/".to_owned(),
    })
    .map_err(|error| error.to_string())?;
    for (key, body) in (test_case.file_set)()? {
        write_file(&source, &key, body)
            .await
            .map_err(|error| error.to_string())?;
    }
    let lake = [
        format!("kind = \"filesystem\"\nroot = \"{root}\""),
        format!(
            "kind = \"s3\"\nbucket = \"fake-bucket\"\nregion = \"us-east-1\"\nendpoint = \"{base}\""
        ),
    ][usize::from(test_case.files == RouteFiles::Bucket)]
    .clone();
    let stage = [
        format!("load_method = {}\n", test_case.stage.replace("FAKE", &base)),
        String::new(),
    ][usize::from(test_case.stage.is_empty())]
    .clone();
    let text = format!(
        "[connections.wh]\nkind = \"snowflake\"\naccount = \"acct\"\nuser = \"loader\"\nauthenticator = \"programmatic_access_token\"\ntoken = \"t\"\ndatabase = \"DB\"\nbase_url = \"{base}\"\n{stage}\n[connections.lake]\n{lake}\n\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"RAW\"\n\n[sources.orders]\nkind = \"files\"\ndescription = \"Test table.\"\nconnection = \"lake\"\npath = \"src/\"\npartition_columns = {{ day = \"date\" }}\n{}\n",
        test_case.settings
    );
    let project = described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let options = PlanOptions {
        reload: test_case.reload,
        ..PlanOptions::default()
    };
    let (plan, outcome) = plan_apply_load(&project, &destinations, &options).await;
    let state = fake.state.lock();
    let ids: Vec<u64> = state.driver_queries.iter().map(|(id, _)| *id).collect();
    Ok(RouteOutcome {
        error: outcome.err().unwrap_or_default(),
        plan,
        sent: state
            .statements
            .iter()
            .chain(state.driver_queries.iter().map(|(_, statement)| statement))
            .cloned()
            .chain(
                state
                    .tables
                    .values()
                    .flat_map(|table| table.rows.iter().map(ToString::to_string)),
            )
            .collect(),
        fetches: state
            .driver_queries
            .iter()
            .filter(|(_, statement)| statement.starts_with("PUT "))
            .count(),
        staged_left: state
            .objects
            .keys()
            .filter(|key| key.starts_with("fake-bucket/_sqlload/"))
            .count(),
        sequence_ids_rise: ids.windows(2).all(|pair| pair[0] < pair[1]),
    })
}

/// Which of `wanted` no text of `texts` contains.
pub(crate) fn not_found<'a>(texts: &[String], wanted: &[&'a str]) -> Vec<&'a str> {
    wanted
        .iter()
        .copied()
        .filter(|text| !texts.iter().any(|sent| words(sent).contains(&words(text))))
        .collect()
}

/// Which of `unwanted` some text of `texts` contains.
pub(crate) fn found<'a>(texts: &[String], unwanted: &[&'a str]) -> Vec<&'a str> {
    unwanted
        .iter()
        .copied()
        .filter(|text| texts.iter().any(|sent| sent.contains(text)))
        .collect()
}

/// Plan, apply and load once: the rendered plan, and what apply printed or the error text.
pub(crate) async fn plan_apply_load(
    project: &ProjectConfig,
    destinations: &BTreeMap<String, Destination>,
    options: &PlanOptions,
) -> (String, Result<Vec<String>, String>) {
    let mut plan_text = String::new();
    let outcome = async {
        let plan = plan_project(project, destinations, options)
            .await
            .map_err(|error| error.to_string())?;
        let (lines, ok) = render_plan(&plan, true);
        plan_text = lines.join("\n");
        ok.then_some(()).ok_or_else(|| plan_text.clone())?;
        let applied = apply_project(&plan, destinations)
            .await
            .map_err(|error| error.to_string())?;
        load_all(project, &plan, destinations).await?;
        Ok(applied)
    }
    .await;
    (plan_text, outcome)
}

/// Every row in the Parquet files under the table folder, with its partition folder, id, `column` (`-` when the file lacks it), load id and the column's type.
async fn written_rows(table: &Location, column: &str) -> Result<Vec<WrittenRow>, String> {
    let folder = open_folder(table).map_err(|error| error.to_string())?;
    let mut rows: Vec<WrittenRow> = Vec::new();
    for file in list_files(&folder)
        .await
        .map_err(|error| error.to_string())?
    {
        let bytes = read_file(&folder, &file.relative_key)
            .await
            .map_err(|error| error.to_string())?;
        let reader = file_batches(&file.relative_key, bytes)?;
        let partition = file
            .relative_key
            .rsplit_once('/')
            .map_or("-", |(partition, _)| partition)
            .to_owned();
        for batch in reader {
            let batch = [batch];
            let count = batch[0].num_rows();
            let ids = column_values(&batch, "id")?;
            let values = batch[0]
                .schema()
                .column_with_name(column)
                .map(|_| column_values(&batch, column))
                .unwrap_or_else(|| Ok(vec!["-".to_owned(); count]))?;
            let load_ids = column_values(&batch, "_sqlload_load_id")?;
            let data_type = batch[0]
                .schema()
                .column_with_name(column)
                .map(|(_, field)| field.data_type().to_string())
                .unwrap_or_default();
            rows.extend(
                ids.into_iter()
                    .zip(values)
                    .zip(load_ids)
                    .map(|((id, value), load_id)| WrittenRow {
                        folder: partition.clone(),
                        id,
                        value,
                        load_id,
                        data_type: data_type.clone(),
                    }),
            );
        }
    }
    Ok(rows)
}

/// Per partition folder: the runs whose loads wrote it, then `id:value` for each row in id order; then the column's types if files differ, leftover pending markers, and tombstones of repaired loads.
fn written_summary(
    rows: Vec<WrittenRow>,
    runs: &HashMap<String, usize>,
    (pending, aborted): (usize, usize),
) -> String {
    let types: std::collections::BTreeSet<String> = rows
        .iter()
        .map(|row| row.data_type.clone())
        .filter(|data_type| !data_type.is_empty())
        .collect();
    let mut partitions: BTreeMap<String, WrittenPartition> = BTreeMap::new();
    for row in rows {
        let entry = partitions.entry(row.folder).or_default();
        entry
            .runs
            .insert(runs.get(&row.load_id).copied().unwrap_or_default());
        entry.rows.push((
            row.id.parse().unwrap_or_default(),
            format!("{}:{}", row.id, row.value),
        ));
    }
    let described: Vec<String> = partitions
        .into_iter()
        .map(|(folder, mut partition)| {
            partition.rows.sort();
            let loads: Vec<String> = partition
                .runs
                .iter()
                .map(|run| format!("run{run}"))
                .collect();
            let values: Vec<String> = partition.rows.into_iter().map(|(_, value)| value).collect();
            format!("{folder} {} {}", loads.join("+"), values.join(","))
        })
        .collect();
    let types: Vec<String> = types.into_iter().collect();
    let notes: Vec<String> = [
        (types.len() > 1).then(|| format!(" types:{}", types.join(","))),
        (pending > 0).then(|| format!(" pending:{pending}")),
        (aborted > 0).then(|| format!(" aborted:{aborted}")),
    ]
    .into_iter()
    .flatten()
    .collect();
    format!("{}{}", described.join("; "), notes.concat())
}

/// The loads the table folder's markers name: unfinished ones, and repaired ones whose `aborted` tombstone (in `_sqlload/decided/`, beside the pending marker) holds.
async fn pending_markers(table: &Location) -> Result<(usize, usize), String> {
    let mut aborted_by_load: BTreeMap<String, bool> = BTreeMap::new();
    for kind in ["pending", "decided"] {
        let markers = Location {
            store: table.store.clone(),
            prefix: format!("{}_sqlload/{kind}/", table.prefix),
        };
        let folder = open_folder(&markers).map_err(|error| error.to_string())?;
        for file in list_files(&folder)
            .await
            .map_err(|error| error.to_string())?
        {
            let text = read_file(&folder, &file.relative_key)
                .await
                .map_err(|error| error.to_string())?;
            aborted_by_load.insert(file.relative_key, text.starts_with(b"aborted"));
        }
    }
    let aborted = aborted_by_load.values().filter(|aborted| **aborted).count();
    Ok((aborted_by_load.len() - aborted, aborted))
}

/// Run a files target scenario on fresh `public` and `sales` schemas and a fresh folder: each run's plan and error are checked, `apply` must print nothing, and the written files are read back; returns the summary and the `public.orders` table folder.
pub(crate) async fn run_files_target_scenario(
    client: &Client,
    port: u16,
    endpoint: &str,
    directory: &std::path::Path,
    test_case: &FilesTargetScenarioTestCase,
) -> Result<(String, Location), String> {
    client
        .batch_execute(
            "DROP SCHEMA IF EXISTS public CASCADE; DROP SCHEMA IF EXISTS sales CASCADE; CREATE SCHEMA public;",
        )
        .await
        .map_err(|error| error.to_string())?;
    client
        .batch_execute(test_case.setup)
        .await
        .map_err(|error| error.to_string())?;
    let (store, connection) = (test_case.store)(endpoint, directory);
    let prefix = format!("lake-{}", uuid::Uuid::new_v4());
    let table = Location {
        store,
        prefix: format!("{prefix}/app/orders/"),
    };
    let table_folder = open_folder(&table).map_err(|error| error.to_string())?;
    let mut settings = test_case.settings;
    let mut runs: HashMap<String, usize> = HashMap::new();
    for (index, run) in test_case.runs.iter().enumerate() {
        settings = run.settings.unwrap_or(settings);
        let text = files_target_project(port, &connection, test_case.target_settings, settings)
            .replace("PREFIX", &prefix);
        let project = described_project(&text).await?;
        let destinations = connect_targets(&project)
            .await
            .map_err(|error| error.to_string())?;
        client
            .batch_execute(run.source_change)
            .await
            .map_err(|error| error.to_string())?;
        for (key, contents) in run.leftovers {
            write_file(&table_folder, key, bytes::Bytes::from(*contents))
                .await
                .map_err(|error| error.to_string())?;
        }
        let options = PlanOptions {
            reload: run.reload,
            select: run.select.iter().map(|name| (*name).to_owned()).collect(),
            ..PlanOptions::default()
        };
        let (plan, outcome) = plan_apply_load(&project, &destinations, &options).await;
        let error = outcome.as_ref().err().cloned().unwrap_or_default();
        assert!(
            words(&error).contains(&words(run.expected_error))
                && error.is_empty() == run.expected_error.is_empty(),
            "{} run {}: {error}",
            test_case.description,
            index + 1
        );
        assert!(
            words(&plan).contains(&words(run.expected_plan)),
            "{} run {}: the plan lacks {:?}:\n{plan}",
            test_case.description,
            index + 1,
            run.expected_plan
        );
        assert!(
            outcome.unwrap_or_default().is_empty(),
            "{} run {}: apply printed lines for a files target",
            test_case.description,
            index + 1
        );
        for row in written_rows(&table, test_case.check_column).await? {
            runs.entry(row.load_id).or_insert(index + 1);
        }
    }
    let rows = written_rows(&table, test_case.check_column).await?;
    let pending = pending_markers(&table).await?;
    Ok((written_summary(rows, &runs, pending), table))
}

/// The values of partition column `column` the files source reads from the table folder's files, sorted.
pub(crate) async fn partition_values(
    table: &Location,
    column: &str,
) -> Result<Vec<String>, String> {
    let folder = open_folder(table).map_err(|error| error.to_string())?;
    let files = discover_files(
        &folder,
        &sqlload::files_source::models::PathValues {
            partition_columns: vec![column.to_owned()],
            ..Default::default()
        },
        &sqlload::files_source::models::FilesEncoding::default(),
    )
    .await
    .map_err(|error| error.to_string())?;
    let mut values: Vec<String> = files
        .files
        .into_iter()
        .flat_map(|file| file.partitions)
        .map(|(_, value)| value)
        .collect();
    values.sort();
    Ok(values)
}

/// Load `public.orders` from Postgres into a files target on SeaweedFS, then read those files with a files source into DuckDB, twice (running `change` in between); the files source's second plan and the check of the DuckDB table, with `{stamp}` in `check` the time between the second files load and the second DuckDB load.
pub(crate) async fn run_metadata_round_trip(
    client: &Client,
    port: u16,
    endpoint: &str,
    test_case: &MetadataRoundTripTestCase,
    check: &str,
) -> Result<(String, Option<String>), String> {
    client
        .batch_execute("DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public;")
        .await
        .map_err(|error| error.to_string())?;
    client
        .batch_execute(test_case.setup)
        .await
        .map_err(|error| error.to_string())?;
    let (_, connection) = seaweedfs_store(endpoint, std::path::Path::new(""));
    let prefix = format!("lake-{}", uuid::Uuid::new_v4());
    let target_text = files_target_project(port, &connection, "", "write_strategy = \"replace\"")
        .replace("PREFIX", &prefix);
    let source_text = format!(
        "[connections.lake]\n{connection}\n\n[connections.local]\nkind = \"duckdb\"\ndatabase = \":memory:\"\n\n[targets.dev]\nconnection = \"local\"\nloader_schema = \"raw\"\n\n[sources.orders]\nkind = \"files\"\ndescription = \"Test table.\"\nconnection = \"lake\"\npath = \"{prefix}/app/orders/\"\nwrite_strategy = \"replace\"\n"
    );
    let target_project = described_project(&target_text).await?;
    let source_project = described_project(&source_text).await?;
    let targets = connect_targets(&target_project)
        .await
        .map_err(|error| error.to_string())?;
    let duckdb_targets = connect_targets(&source_project)
        .await
        .map_err(|error| error.to_string())?;
    let Some(duckdb @ Destination::DuckDb(_)) = duckdb_targets.get("dev") else {
        return Err("no DuckDB destination".to_owned());
    };
    let mut plan = String::new();
    let mut stamp = String::new();
    for change in ["", test_case.change] {
        client
            .batch_execute(change)
            .await
            .map_err(|error| error.to_string())?;
        run_once(&target_text, &targets, &PlanOptions::default()).await?;
        stamp = sqlload::time_text::main::now_utc_text::now_utc_text();
        plan = plan_text(&source_text, &duckdb_targets).await?;
        run_once(&source_text, &duckdb_targets, &PlanOptions::default()).await?;
    }
    let checked = single_text(duckdb, check.replace("{stamp}", &stamp))
        .await
        .map_err(|error| error.to_string())?;
    Ok((plan, checked))
}

/// The plan for `selectors` with `--start-cursor start` over NDJSON sources whose partition cursors are two dates, an integer and text, plus one whose cursor_column does not exist and one whose integer cursor is excluded, loading into DuckDB.
pub(crate) async fn mixed_cursor_plan(selectors: &[&str], start: &str) -> Result<String, String> {
    let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
    let root = directory.path().display().to_string();
    let partitions = [
        CursorSource {
            source: "days",
            partition: ("day", "date"),
            value: "2026-11-01",
            settings: "cursor_column = \"day\"",
        },
        CursorSource {
            source: "nums",
            partition: ("n", "int"),
            value: "5",
            settings: "cursor_column = \"n\"",
        },
        CursorSource {
            source: "later",
            partition: ("day", "date"),
            value: "2026-11-03",
            settings: "cursor_column = \"day\"",
        },
        CursorSource {
            source: "texts",
            partition: ("k", "text"),
            value: "a",
            settings: "cursor_column = \"k\"",
        },
        CursorSource {
            source: "missing",
            partition: ("day", "date"),
            value: "2026-11-01",
            settings: "cursor_column = \"nope\"",
        },
        CursorSource {
            source: "hidden",
            partition: ("n", "int"),
            value: "5",
            settings: "cursor_column = \"n\"\nexclude_columns = [\"n\"]",
        },
    ];
    let mut text = format!(
        "[connections.files]\nkind = \"filesystem\"\nroot = \"{root}\"\n\n[connections.local]\nkind = \"duckdb\"\ndatabase = \":memory:\"\n\n[targets.dev]\nconnection = \"local\"\nloader_schema = \"raw\"\n"
    );
    for CursorSource {
        source,
        partition: (column, column_type),
        value,
        settings,
    } in partitions
    {
        let folder = directory
            .path()
            .join(source)
            .join(format!("{column}={value}"));
        std::fs::create_dir_all(&folder).map_err(|error| error.to_string())?;
        std::fs::write(folder.join("a.ndjson"), "{\"id\":1}\n")
            .map_err(|error| error.to_string())?;
        text.push_str(&format!(
            "\n[sources.{source}]\nkind = \"files\"\ndescription = \"Test table.\"\nconnection = \"files\"\npath = \"{source}/\"\nformat = \"ndjson\"\npartition_columns = {{ {column} = \"{column_type}\" }}\nwrite_strategy = \"append\"\n{settings}\n"
        ));
    }
    let project = described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let options = PlanOptions {
        select: selectors.iter().map(ToString::to_string).collect(),
        start_cursor: Some(start.to_owned()),
        ..PlanOptions::default()
    };
    let plan = plan_project(&project, &destinations, &options)
        .await
        .map_err(|error| error.to_string())?;
    Ok(render_plan(&plan, true).0.join("\n"))
}

/// A project with two `postgres_cdc` sources on every `public` table of `port`'s database, into the DuckDB file `database`: `app` merges with soft deletes, `log` keeps a changelog; `orders.tags`, an array, is pinned to text, as captured arrays must be.
pub(crate) fn cdc_project(port: u16, database: &std::path::Path) -> String {
    cdc_project_into(
        port,
        &format!(
            "[connections.local]\nkind = \"duckdb\"\ndatabase = \"{}\"\n\n[targets.dev]\nconnection = \"local\"\nloader_schema = \"raw\"",
            database.display()
        ),
    )
}

/// [`cdc_project`]'s sources into `live`'s schema, staged in the volume `volume` (`catalog.schema.volume`).
pub(crate) fn databricks_cdc_project(port: u16, live: &LiveDatabricks, volume: &str) -> String {
    let LiveDatabricks {
        host,
        client_id,
        client_secret,
        warehouse_id,
        catalog,
        schema,
    } = live;
    cdc_project_into(
        port,
        &format!(
            "[connections.dbx]\nkind = \"databricks\"\nserver_hostname = \"{host}\"\nclient_id = \"{client_id}\"\nclient_secret = \"{client_secret}\"\nhttp_path = \"/sql/1.0/warehouses/{warehouse_id}\"\ncatalog = \"{catalog}\"\nvolume = \"{volume}\"\n\n[targets.dev]\nconnection = \"dbx\"\nloader_schema = \"{schema}\""
        ),
    )
}

/// The `postgres_cdc` sources of [`cdc_project`] on `port`'s database, into the connection and `dev` target `target` declares.
fn cdc_project_into(port: u16, target: &str) -> String {
    format!(
        r#"
[connections.pg]
kind = "postgres"
host = "127.0.0.1"
port = {port}
user = "sqlload"
password = "sqlload"
dbname = "app"

{target}

[sources.app]
kind = "postgres_cdc"
connection = "pg"
include = ["public.*"]

[sources.log]
kind = "postgres_cdc"
connection = "pg"
include = ["public.*"]
cdc_mode = "changelog"

[sources.app.tables."public.orders"]
description = "Orders, captured."
columns = {{ tags = "text" }}

[sources.log.tables."public.orders"]
description = "Orders, captured."
columns = {{ tags = "text" }}
"#
    )
}

/// [`cdc_project`]'s changelog source `log` into a files target on the store `connection` describes, each table under `out/<source>/<table>/`.
pub(crate) fn cdc_files_project(port: u16, connection: &str) -> String {
    format!(
        r#"
[connections.pg]
kind = "postgres"
host = "127.0.0.1"
port = {port}
user = "{USER}"
password = "{PASSWORD}"
dbname = "app"

[connections.lake]
{connection}

[targets.dev]
connection = "lake"
path = "out/{{source}}/{{table}}/"

[sources.log]
kind = "postgres_cdc"
connection = "pg"
include = ["public.*"]
cdc_mode = "changelog"

[sources.log.tables."public.orders"]
description = "Orders, captured."
columns = {{ tags = "text" }}
"#
    )
}

/// Copy every object under `out/` in `store` into `directory`'s `out/`, keeping their keys.
pub(crate) async fn download_out(
    store: StoreKind,
    directory: &std::path::Path,
) -> Result<(), String> {
    let folder = open_folder(&Location {
        store,
        prefix: "out/".to_owned(),
    })
    .map_err(|error| error.to_string())?;
    for file in list_files(&folder)
        .await
        .map_err(|error| error.to_string())?
    {
        let bytes = read_file(&folder, &file.relative_key)
            .await
            .map_err(|error| error.to_string())?;
        let path = directory.join("out").join(&file.relative_key);
        std::fs::create_dir_all(path.parent().unwrap_or(directory))
            .map_err(|error| error.to_string())?;
        std::fs::write(&path, bytes).map_err(|error| error.to_string())?;
    }
    Ok(())
}

/// Run each of `steps` on `config` after its change to Postgres through `client`, asserting how it ended; `first` numbers the first step in messages.
pub(crate) async fn run_cdc_steps(
    client: &Client,
    config: &std::path::Path,
    (steps, first, spill_bytes): (&[CdcStep], usize, &str),
    description: &str,
) -> Result<(), String> {
    for (index, step) in steps.iter().enumerate() {
        client
            .batch_execute(step.source_change)
            .await
            .map_err(|error| error.to_string())?;
        let (success, output) = run_sqlload(config, step.args, (step.crash_at, spill_bytes))?;
        assert_eq!(
            success,
            step.expected_success,
            "{description}: step {} {:?}\n{output}",
            first + index,
            step.args
        );
        assert!(
            words(&output).contains(&words(step.expected_output)),
            "{description}: step {} {:?} output lacks {:?}\n{output}",
            first + index,
            step.args,
            step.expected_output
        );
    }
    Ok(())
}

/// Plant nothing.
pub(crate) fn nothing_planted(_: &std::path::Path) -> Result<(), String> {
    Ok(())
}

/// Delete `out/log/items/` under `root`, a recorded table's whole folder.
pub(crate) fn delete_items_folder(root: &std::path::Path) -> Result<(), String> {
    std::fs::remove_dir_all(root.join("out/log/items")).map_err(|error| error.to_string())
}

/// Plant an unfinished load in `out/log/orders/` under `root`: its `writing` marker and a file of a change far past any real one, which no load may count as written.
pub(crate) fn plant_unfinished_commit(root: &std::path::Path) -> Result<(), String> {
    plant_unfinished_load(&root.join("out/log/orders"))
}

/// Delete `out/log/items/` under `root`, then leave in its place what a copy into it stopped mid-write leaves: an unfinished load, which does not count as the table's rows.
pub(crate) fn replace_items_with_unfinished_copy(root: &std::path::Path) -> Result<(), String> {
    delete_items_folder(root)?;
    plant_unfinished_load(&root.join("out/log/items"))
}

/// Put an unfinished load in the table folder `folder`: its `writing` marker and one file whose `_sqlload_lsn` is far past any real change.
fn plant_unfinished_load(folder: &std::path::Path) -> Result<(), String> {
    std::fs::create_dir_all(folder.join("_sqlload/pending")).map_err(|error| error.to_string())?;
    std::fs::write(folder.join("_sqlload/pending/planted.00001"), "writing")
        .map_err(|error| error.to_string())?;
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            std::sync::Arc::new(arrow_array::Int64Array::from(vec![99])) as arrow_array::ArrayRef,
        ),
        (
            "_sqlload_lsn",
            std::sync::Arc::new(arrow_array::Int64Array::from(vec![i64::MAX / 2])),
        ),
    ])
    .map_err(|error| error.to_string())?;
    let mut buffer: Vec<u8> = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buffer, batch.schema(), None)
        .map_err(|error| error.to_string())?;
    writer.write(&batch).map_err(|error| error.to_string())?;
    writer.close().map_err(|error| error.to_string())?;
    std::fs::write(folder.join("part-planted.00001-1.parquet"), buffer)
        .map_err(|error| error.to_string())
}

/// Snapshot, [`CDC_CHANGES`], then a changelog load into files that stops itself at `crash_at`, a load that recovers, a re-run that finds nothing, and the plan.
pub(crate) const fn crashed_files_batch(crash_at: &'static str) -> [CdcStep; 5] {
    [
        step("", &["load", "log"], "", (true, "loaded")),
        step(CDC_CHANGES, &["load", "log"], crash_at, (false, "")),
        step("", &["load", "log"], "", (true, "Completed")),
        step("", &["load", "log"], "", (true, "0 rows")),
        step(
            "",
            &["plan", "log"],
            "",
            (true, "append changes (changelog)"),
        ),
    ]
}

/// Runs of `sqlload` that stopped without releasing their files tables' leases (crashed or killed); each later run's lease clock is that many lease lengths ahead, as if the stopped runs' leases had run out.
static STOPPED_RUNS: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// The lease clock offset for the next run (see [`STOPPED_RUNS`]), counting it as stopped when `stops`: 11 minutes, longer than a lease, per earlier stopped run.
fn lease_offset(stops: bool) -> String {
    let earlier = STOPPED_RUNS.fetch_add(i64::from(stops), std::sync::atomic::Ordering::SeqCst);
    (earlier * 660).to_string()
}

/// Run the `sqlload` executable on `config` with `args`, stopping itself at `crash_at` and keeping at most `spill_bytes` of changes in memory when set; whether it succeeded, and its output.
pub(crate) fn run_sqlload(
    config: &std::path::Path,
    args: &[&str],
    (crash_at, spill_bytes): (&str, &str),
) -> Result<(bool, String), String> {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_sqlload"))
        .arg("--config")
        .arg(config)
        .arg("--no-color")
        .args(args)
        .env("SQLLOAD_TEST_CRASH_AT", crash_at)
        .env("SQLLOAD_TEST_SPILL_BYTES", spill_bytes)
        .env(
            "SQLLOAD_TEST_LEASE_OFFSET_SECONDS",
            lease_offset(!crash_at.is_empty()),
        )
        .output()
        .map_err(|error| error.to_string())?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok((output.status.success(), text))
}

/// Start the `sqlload` executable on `config` with `args` in the background, stopping itself at `crash_at` (see [`run_sqlload`]), its logs uncoloured so their fields read as written.
pub(crate) fn spawn_sqlload(
    config: &std::path::Path,
    args: &[&str],
    crash_at: &str,
) -> Result<std::process::Child, String> {
    std::process::Command::new(env!("CARGO_BIN_EXE_sqlload"))
        .arg("--config")
        .arg(config)
        .arg("--no-color")
        .args(args)
        .env("SQLLOAD_TEST_CRASH_AT", crash_at)
        .env("SQLLOAD_TEST_LEASE_OFFSET_SECONDS", lease_offset(true))
        .env("NO_COLOR", "1")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|error| error.to_string())
}

/// How long [`stop_sqlload`] waits before killing a run that has not exited, so a hang fails with its output.
const STOP_DEADLINE: std::time::Duration = std::time::Duration::from_secs(300);

/// Send `signal` (as `kill` takes it, such as `-TERM`; `-0` sends none) to `child`, then wait for it to exit, killing it after `STOP_DEADLINE`: whether it succeeded, and its output.
pub(crate) async fn stop_sqlload(
    child: std::process::Child,
    signal: &str,
) -> Result<(bool, String), String> {
    let pid = child.id().to_string();
    let _ = std::process::Command::new("kill")
        .arg(signal)
        .arg(&pid)
        .status();
    let deadline = tokio::spawn(async move {
        tokio::time::sleep(STOP_DEADLINE).await;
        let _ = std::process::Command::new("kill")
            .arg("-KILL")
            .arg(pid)
            .status();
    });
    let waited = tokio::task::spawn_blocking(move || child.wait_with_output()).await;
    deadline.abort();
    let output = waited
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok((output.status.success(), text))
}

/// The single text value `query` returns from the DuckDB file `database`.
pub(crate) fn duckdb_text(database: &std::path::Path, query: &str) -> Result<String, String> {
    let connection = duckdb::Connection::open(database).map_err(|error| error.to_string())?;
    connection
        .query_row(query, [], |row| row.get::<_, Option<String>>(0))
        .map(Option::unwrap_or_default)
        .map_err(|error| format!("{query}: {error}"))
}

/// Run `statements` (several, separated by `;`) on the DuckDB file `database`.
pub(crate) fn duckdb_execute(database: &std::path::Path, statements: &str) -> Result<(), String> {
    let connection = duckdb::Connection::open(database).map_err(|error| error.to_string())?;
    connection
        .execute_batch(statements)
        .map_err(|error| format!("{statements}: {error}"))
}

/// One captured-changes run.
pub(crate) const fn step(
    source_change: &'static str,
    args: &'static [&'static str],
    crash_at: &'static str,
    (expected_success, expected_output): (bool, &'static str),
) -> CdcStep {
    CdcStep {
        source_change,
        args,
        crash_at,
        expected_success,
        expected_output,
    }
}

/// Snapshot, [`CDC_CHANGES`], then a load that stops itself at `crash_at`, a load that recovers and a re-run that finds nothing.
pub(crate) const fn crashed_batch(
    args: &'static [&'static str],
    crash_at: &'static str,
) -> [CdcStep; 5] {
    [
        step("", args, "", (true, "loaded")),
        step(CDC_CHANGES, args, crash_at, (false, "")),
        step("", args, "", (true, "Completed")),
        step("", args, "", (true, "0 rows")),
        step("", &["plan", "app", "log"], "", (true, "apply changes")),
    ]
}

/// Two transactions: an insert, an update leaving a TOASTed value unchanged and an insert in another table; then a delete and an update.
pub(crate) const CDC_CHANGES: &str = "
BEGIN; INSERT INTO public.orders VALUES (4, 4, 'd', '{\"x y\",z}'); UPDATE public.orders SET qty = 10 WHERE id = 1; INSERT INTO public.items VALUES (3, 'three'); COMMIT;
BEGIN; DELETE FROM public.orders WHERE id = 2; UPDATE public.items SET name = 'one!' WHERE id = 1; COMMIT;
";

/// A Postgres source `app` on `host:port` as `user` with the TLS `settings`, and an in-memory DuckDB target.
pub(crate) fn tls_project((host, port, user): (&str, u16, &str), settings: &str) -> String {
    format!(
        "[connections.pg]\nkind = \"postgres\"\nhost = \"{host}\"\nport = {port}\nuser = \"{user}\"\npassword = \"{PASSWORD}\"\ndbname = \"app\"\n{settings}\n\n[connections.local]\nkind = \"duckdb\"\ndatabase = \":memory:\"\n\n[targets.dev]\nconnection = \"local\"\nloader_schema = \"raw\"\n\n[sources.app]\nkind = \"postgres\"\nconnection = \"pg\"\ninclude = [\"public.*\"]\nwrite_strategy = \"replace\"\n"
    )
}

/// `postgres`'s address on the container network, a host that is not loopback.
pub(crate) async fn bridge_address(
    postgres: &sqlload_testkit::postgres::models::Postgres,
) -> Result<String, String> {
    postgres
        .container
        .get_bridge_ip_address()
        .await
        .map(|ip| ip.to_string())
        .map_err(|error| error.to_string())
}

/// `settings` with its placeholders filled: `SSH_PORT` and `KEYS` for `bastion`'s port and key files, `FILES` for the test certificates' folder `files`.
pub(crate) fn ssh_settings(
    settings: &str,
    bastion: &sqlload_testkit::ssh::models::Bastion,
    files: &str,
) -> String {
    settings
        .replace("SSH_PORT", &bastion.port.to_string())
        .replace("KEYS", &bastion.files.path().display().to_string())
        .replace("FILES", files)
}

/// Write a project loading the NDJSON files of `root/drop/` into `[connections.wh]` (given as `connection`'s settings, schema `raw`) with `settings` added, then load once per run, each after writing its new file; returns the project's file, and fails with the output of a load that fails.
pub(crate) fn load_ndjson_runs(
    root: &std::path::Path,
    connection: &str,
    (settings, runs): (&str, &[(&str, &str)]),
) -> Result<std::path::PathBuf, String> {
    std::fs::create_dir_all(root.join("drop")).map_err(|error| error.to_string())?;
    let config = root.join("sqlload.toml");
    let text = format!(
        "[connections.wh]\n{connection}\n\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"raw\"\n\n[connections.files]\nkind = \"filesystem\"\nroot = \"{}\"\n\n[sources.orders]\nkind = \"files\"\ndescription = \"Test table.\"\nconnection = \"files\"\npath = \"drop/\"\nformat = \"ndjson\"\n{settings}",
        root.display()
    );
    std::fs::write(&config, text).map_err(|error| error.to_string())?;
    for (name, contents) in runs {
        let path = root.join("drop").join(name);
        let folder = path.parent().ok_or("a run's file has no folder")?;
        std::fs::create_dir_all(folder).map_err(|error| error.to_string())?;
        std::fs::write(path, contents).map_err(|error| error.to_string())?;
        let (ok, output) = run_sqlload(&config, &["load"], ("", ""))?;
        ok.then_some(()).ok_or(output)?;
    }
    Ok(config)
}

/// `text` with its whitespace collapsed and the plan tree's `│` left out, for checking wrapped plan text: a detail wraps where its width ends, which depends on paths and names.
pub(crate) fn words(text: &str) -> String {
    text.split_whitespace()
        .filter(|word| *word != "│")
        .collect::<Vec<_>>()
        .join(" ")
}

/// Load `test_case`'s steps from CSV files under `drop/` with `settings` into DuckDB through the `sqlload` executable (`load --json`), each after writing its files: each load's first table's `replaced_keys`, as compact JSON.
pub(crate) fn run_replaced_keys(
    test_case: &ReplacedKeysTestCase,
    settings: &str,
) -> Result<Vec<String>, String> {
    let root = tempfile::tempdir().map_err(|error| error.to_string())?;
    let config = root.path().join("sqlload.toml");
    let text = format!(
        "[connections.wh]\nkind = \"duckdb\"\ndatabase = \"{}\"\n\n[connections.files]\nkind = \"filesystem\"\nroot = \"{}\"\n\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"raw\"\n\n[sources.scores]\nkind = \"files\"\ndescription = \"Test table.\"\nconnection = \"files\"\npath = \"drop/\"\nformat = \"csv\"\n{settings}",
        root.path().join("out.duckdb").display(),
        root.path().display()
    );
    std::fs::write(&config, text).map_err(|error| error.to_string())?;
    std::fs::create_dir_all(root.path().join("drop")).map_err(|error| error.to_string())?;
    let mut reports = Vec::new();
    for files in test_case.steps {
        for file in *files {
            let path = root.path().join("drop").join(file.key);
            std::fs::write(&path, file.contents).map_err(|error| error.to_string())?;
            let modified =
                std::time::UNIX_EPOCH + std::time::Duration::from_secs(file.modified_secs);
            std::fs::File::options()
                .write(true)
                .open(&path)
                .and_then(|opened| opened.set_modified(modified))
                .map_err(|error| error.to_string())?;
        }
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_sqlload"))
            .arg("--config")
            .arg(&config)
            .args(["load", "--json"])
            .output()
            .map_err(|error| error.to_string())?;
        let report: serde_json::Value = serde_json::from_slice(&output.stdout)
            .map_err(|error| format!("{error}: {}", String::from_utf8_lossy(&output.stdout)))?;
        reports.push(report["tables"][0]["replaced_keys"].to_string());
    }
    Ok(reports)
}

/// A megabyte, the least a process's peak memory is.
pub(crate) const MEGABYTE: u64 = 1_000_000;

/// Merge `rows` rows of a 1 MiB string each into a DuckDB file by `id`, then, in a second `sqlload load --json`, a file changing one of them: the second run's peak memory, and its changed row as `id:size:first character`.
pub(crate) fn run_wide_merge(rows: usize) -> Result<(u64, String), String> {
    let root = tempfile::tempdir().map_err(|error| error.to_string())?;
    let config = root.path().join("sqlload.toml");
    let database = root.path().join("out.duckdb");
    std::fs::write(
        &config,
        format!(
            "[connections.wh]\nkind = \"duckdb\"\ndatabase = \"{}\"\n\n[connections.files]\nkind = \"filesystem\"\nroot = \"{}\"\n\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"raw\"\n\n[sources.wide]\nkind = \"files\"\ndescription = \"Test table.\"\nconnection = \"files\"\npath = \"wide/\"\nformat = \"csv\"\nwrite_strategy = \"merge\"\nunique_key = [\"id\"]\n",
            database.display(),
            root.path().display()
        ),
    )
    .map_err(|error| error.to_string())?;
    let folder = root.path().join("wide");
    std::fs::create_dir_all(&folder).map_err(|error| error.to_string())?;
    let size = usize::try_from(MEBIBYTE).map_err(|error| error.to_string())?;
    let mut first = String::from("id,v\n");
    for row in 0..rows {
        first.push_str(&format!("{row},{}\n", "a".repeat(size)));
    }
    std::fs::write(folder.join("a.csv"), first).map_err(|error| error.to_string())?;
    let load = || -> Result<u64, String> {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_sqlload"))
            .arg("--config")
            .arg(&config)
            .args(["load", "--json"])
            .output()
            .map_err(|error| error.to_string())?;
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).map_err(|error| {
            format!(
                "{error}: {}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            )
        })?;
        Ok(report["summary"]["peak_memory_bytes"].as_u64().unwrap_or(0))
    };
    load()?;
    std::fs::write(folder.join("b.csv"), format!("id,v\n0,{}\n", "b".repeat(size)))
        .map_err(|error| error.to_string())?;
    let peak = load()?;
    let changed = duckdb_text(
        &database,
        "SELECT string_agg(CAST(id AS VARCHAR) || ':' || CAST(length(v) AS VARCHAR) || ':' || left(v, 1), ',' ORDER BY id) FROM raw.wide WHERE id = 0",
    )?;
    Ok((peak, changed))
}

/// A mebibyte, the size of each string [`run_wide_merge`] loads.
pub(crate) const MEBIBYTE: u64 = 1 << 20;

/// Load two small CSV tables into DuckDB through `sqlload load --json --events-file` with `test_case.flags`: what the report and the events said about memory.
pub(crate) fn run_peak_memory(test_case: &PeakMemoryTestCase) -> Result<PeakMemoryReport, String> {
    let root = tempfile::tempdir().map_err(|error| error.to_string())?;
    let config = root.path().join("sqlload.toml");
    let mut text = format!(
        "[connections.wh]\nkind = \"duckdb\"\ndatabase = \"{}\"\n\n[connections.files]\nkind = \"filesystem\"\nroot = \"{}\"\n\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"raw\"\n",
        root.path().join("out.duckdb").display(),
        root.path().display()
    );
    for source in ["orders", "refunds"] {
        std::fs::create_dir_all(root.path().join(source)).map_err(|error| error.to_string())?;
        std::fs::write(root.path().join(source).join("a.csv"), "id,v\n1,x\n2,y\n")
            .map_err(|error| error.to_string())?;
        text.push_str(&format!("\n[sources.{source}]\nkind = \"files\"\ndescription = \"Test table.\"\nconnection = \"files\"\npath = \"{source}/\"\nformat = \"csv\"\nwrite_strategy = \"replace\"\n"));
    }
    std::fs::write(&config, text).map_err(|error| error.to_string())?;
    let events = root.path().join("events.jsonl");
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_sqlload"))
        .arg("--config")
        .arg(&config)
        .args(["load", "--json", "--events-file"])
        .arg(&events)
        .args(test_case.flags)
        .output()
        .map_err(|error| error.to_string())?;
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).map_err(|error| {
        format!(
            "{error}: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    })?;
    let lines = std::fs::read_to_string(&events).map_err(|error| error.to_string())?;
    let events = lines
        .lines()
        .map(|line| serde_json::from_str(line).map_err(|error| format!("{error}: {line}")))
        .collect::<Result<Vec<serde_json::Value>, String>>()?;
    let of = |event: &'static str| events.iter().filter(move |line| line["event"] == event);
    let run = report["summary"]["peak_memory_bytes"].as_u64().unwrap_or(0);
    let measured = |value: &serde_json::Value| {
        value["peak_memory_bytes"]
            .as_u64()
            .is_some_and(|bytes| (MEGABYTE..=run).contains(&bytes))
    };
    let tables = report["tables"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|table| {
            measured(table)
                && of("table_done").any(|event| event["table"] == table["table"] && measured(event))
        })
        .collect();
    Ok(PeakMemoryReport {
        run,
        finished: of("run_finished")
            .find_map(|event| event["peak_memory_bytes"].as_u64())
            .unwrap_or(0),
        tables,
    })
}

/// The shared credentials file: keys SeaweedFS accepts under `lake`, keys it refuses under `stale`, none under `default`.
pub(crate) fn s3_credentials_file() -> String {
    let (key_id, secret) = PROFILE_KEY;
    format!(
        "[default]\nregion = eu-west-2\n\n[lake]\naws_access_key_id = {key_id}\naws_secret_access_key = {secret}\n\n[stale]\naws_access_key_id = {key_id}\naws_secret_access_key = not-{secret}\n"
    )
}
