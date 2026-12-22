use std::path::Path;

use sqlload_testkit::postgres::main::connect::connect;
use sqlload_testkit::postgres::main::start_postgres::start_postgres;
use tokio_postgres::Client;

use crate::helpers::MEGABYTE;
use crate::helpers::{duckdb_execute, duckdb_text};
use crate::test_types::{
    PeakMemoryReport, PeakMemoryTestCase, RebuildFaultTestCase, WideLoadTestCase,
    WideMergeTestCase, WideStep,
};

/// The budget the loads run under: with what SQLLoad holds at plan, 30% of it is under the 512MB DuckDB's least `memory_limit` of 256MB takes, so DuckDB gets 256MB.
pub(crate) const BUDGET: &str = "1200MB";

/// A load with nothing changed before it.
pub(crate) const LOAD: WideStep = WideStep {
    change: "",
    prepare: "",
    environment: &[],
    command: "load",
    budget: BUDGET,
};

/// The plan before a load, whose output the test case reads.
pub(crate) const PLAN: WideStep = WideStep {
    command: "plan -v",
    ..LOAD
};

/// A load after every row's body changed.
pub(crate) const NEW_BODY: WideStep = WideStep {
    change: "UPDATE public.{table} SET body = repeat(md5('n' || id::text), 32768);",
    ..LOAD
};

/// A load after every row's body changed and its cursors moved past the last load's.
pub(crate) const NEW_BODY_LATER: WideStep = WideStep {
    change: "UPDATE public.{table} SET body = repeat(md5('n' || id::text), 32768), at = at + interval '400 days', at2 = at2 + interval '400 days';",
    ..LOAD
};

/// A load killed once its first piece commits (test builds only).
pub(crate) const KILLED: WideStep = WideStep {
    environment: &[("SQLLOAD_TEST_CRASH_AT", "after-first-piece")],
    ..LOAD
};

/// [`NEW_BODY`], killed once its first piece commits.
pub(crate) const NEW_BODY_KILLED: WideStep = WideStep {
    environment: KILLED.environment,
    ..NEW_BODY
};

/// A load after a marker of a load `older-load` that committed three copied rows.
pub(crate) const OLDER_MARKER: WideStep = WideStep {
    prepare: "CREATE TABLE IF NOT EXISTS raw._sqlload_unfinished (table_name VARCHAR, load_id VARCHAR, load_id_column VARCHAR, started_at TIMESTAMPTZ); INSERT INTO raw._sqlload_unfinished VALUES ('{table}', 'older-load', '_sqlload_load_id', now()); INSERT INTO raw.{table} SELECT * REPLACE ('older-load' AS _sqlload_load_id) FROM raw.{table} ORDER BY id LIMIT 3",
    ..LOAD
};

/// [`NEW_BODY`] while the watchdog reads the process as past 90% of the budget once the table holds rows (test builds only).
pub(crate) const NEW_BODY_TRIPPED: WideStep = WideStep {
    environment: &[("SQLLOAD_TEST_WATCH_TRIP", "wide_tripped")],
    ..NEW_BODY
};

/// A load after every row's body became one byte and 49,998 more such rows came, later by their cursor.
pub(crate) const SMALL_ROWS: WideStep = WideStep {
    change: "UPDATE public.{table} SET body = 'x'; INSERT INTO public.{table} SELECT i, i, lpad(i::text, 6, '0'), timestamptz '2026-11-01' + i * interval '10 minutes', timestamptz '2026-11-01' + i * interval '10 minutes', 'x' FROM generate_series(3, 50000) AS i;",
    ..LOAD
};

/// A load after 20 more rows came, later by their cursor, every fourth with a body of 300 KiB.
pub(crate) const FEW_WIDE_ROWS: WideStep = WideStep {
    change: "INSERT INTO public.{table} SELECT i, i, lpad(i::text, 6, '0'), timestamptz '2026-11-01' + i * interval '10 minutes', timestamptz '2026-11-01' + i * interval '10 minutes', CASE WHEN i % 4 = 0 THEN repeat(md5(i::text), 9600) ELSE 'x' END FROM generate_series(50001, 50020) AS i;",
    ..LOAD
};

/// A load after the table became 1,500 rows of which only the first 40 hold a body of 300 KiB.
pub(crate) const WIDE_THEN_SMALL: WideStep = WideStep {
    change: "DELETE FROM public.{table}; INSERT INTO public.{table} SELECT i, i, lpad(i::text, 6, '0'), timestamptz '2026-11-01' + i * interval '10 minutes', timestamptz '2026-11-01' + i * interval '10 minutes', CASE WHEN i <= 40 THEN repeat(md5(i::text), 9600) ELSE 'x' END FROM generate_series(1, 1500) AS i;",
    ..LOAD
};

/// A load after the last row took the first row's `k`, so the rows repeat a key, the first and the last.
pub(crate) const REPEATED_KEY: WideStep = WideStep {
    change: "UPDATE public.{table} SET k = 1 WHERE id = (SELECT max(id) FROM public.{table});",
    ..LOAD
};

/// A load with `--memory-limit off`: no budget, no watchdog, no pieces.
pub(crate) const OFF: WideStep = WideStep {
    budget: "off",
    ..LOAD
};

/// The plan before a load with `--memory-limit off`.
pub(crate) const OFF_PLAN: WideStep = WideStep {
    command: "plan -v",
    ..OFF
};

/// [`OFF`] while a watchdog would read the process as past 90% of the budget once `wide_off_watched` holds rows (test builds only).
pub(crate) const OFF_TRIPPED: WideStep = WideStep {
    environment: &[("SQLLOAD_TEST_WATCH_TRIP", "wide_off_watched")],
    ..OFF
};

/// [`OFF`] with DuckDB's own `memory_limit` set to 256MB (test builds only).
pub(crate) const OFF_DUCKDB_256MB: WideStep = WideStep {
    environment: &[("SQLLOAD_TEST_DUCKDB_MEMORY_LIMIT", "256MB")],
    ..OFF
};

/// [`OFF`] with DuckDB's own `memory_limit` set to 2TB, which DuckDB reports in TiB (test builds only).
pub(crate) const OFF_DUCKDB_2TB: WideStep = WideStep {
    environment: &[("SQLLOAD_TEST_DUCKDB_MEMORY_LIMIT", "2TB")],
    ..OFF
};

/// The bytes of each source row's `body`: 32 hex digits repeated 32,768 times.
const BODY_REPEATS: u32 = 32_768;

/// The environment that makes a test build's merge rebuild its table beside itself wherever it may.
pub(crate) const REBUILT: &[(&str, &str)] = &[("SQLLOAD_TEST_MERGE_ROUTE", "rebuild")];

/// Every table of a DuckDB file, by schema and name, a staging or build table's time and id as `*`.
const TABLES_CHECK: &str = "SELECT string_agg(regexp_replace(schema_name || '.' || table_name, '__sqlload_staging_.*', '__sqlload_staging_*'), ',' ORDER BY ALL) FROM duckdb_tables()";

/// Every row of `raw.wide` and of its run log, all their columns, hashed.
const SNAPSHOT_CHECK: &str = "SELECT (SELECT count(*) || ':' || md5(string_agg(CAST(w AS VARCHAR), ';' ORDER BY id)) FROM raw.wide AS w) || '|' || (SELECT count(*) || ':' || md5(string_agg(CAST(r AS VARCHAR), ';' ORDER BY recorded_at, run_id, event)) FROM raw._sqlload_runs AS r)";

/// The table's rows without the load's metadata, its columns (types, defaults, nullability, comments), its comment, constraints and indexes, and its run log's events and row counts, of a DuckDB file, then the ids in the order the table stores them, which a rebuild changes.
const MERGED_TABLE_CHECK: &str = "SELECT (SELECT string_agg(CAST(t AS VARCHAR), ';' ORDER BY id) FROM (SELECT COLUMNS(lambda name: NOT starts_with(name, '_sqlload_')) FROM raw.wide) AS t) || '|' || (SELECT string_agg(column_name || ' ' || data_type || ' ' || coalesce(column_default, '-') || ' ' || is_nullable || ' ' || coalesce(comment, '-'), ', ' ORDER BY column_index) FROM duckdb_columns() WHERE table_name = 'wide') || '|' || (SELECT comment FROM duckdb_tables() WHERE table_name = 'wide') || '|' || (SELECT string_agg(constraint_text, ', ' ORDER BY constraint_text) FROM duckdb_constraints() WHERE table_name = 'wide') || '|' || (SELECT string_agg(sql, ', ' ORDER BY sql) FROM duckdb_indexes() WHERE table_name = 'wide') || '|' || (SELECT string_agg(event || ':' || coalesce(row_count, '-') || ':' || coalesce(cursor_after, '-'), ', ' ORDER BY recorded_at) FROM raw._sqlload_runs WHERE table_name = 'wide') || '|' || (SELECT CAST(count(*) AS VARCHAR) FROM duckdb_tables() WHERE table_name LIKE '%sqlload_staging%')";

/// The Postgres table `name` of `rows` rows whose `body` is 32 bytes `repeats` times (each row's own), `key_rows` rows to each `k`; `at` is indexed, `at2` the same times unindexed, `tag` an indexed text.
fn wide_table(name: &str, (rows, key_rows, repeats): (u32, u32, u32)) -> String {
    format!(
        "DROP TABLE IF EXISTS public.{name};
CREATE TABLE public.{name} (id int8 PRIMARY KEY, k int8 NOT NULL, tag text NOT NULL, at timestamptz NOT NULL, at2 timestamptz NOT NULL, body text NOT NULL);
CREATE INDEX ON public.{name} (at);
CREATE INDEX ON public.{name} (tag);
INSERT INTO public.{name} SELECT i, i / {key_rows}, lpad(i::text, 6, '0'), timestamptz '2026-11-01' + i * interval '10 minutes', timestamptz '2026-11-01' + i * interval '10 minutes', repeat(md5(i::text), {repeats}) FROM generate_series(1, {rows}) AS i;"
    )
}

/// A project loading the Postgres tables `tables` (each with its settings) into the DuckDB file `database`'s `raw` schema.
fn wide_project(port: u16, database: &Path, tables: &[(&str, &str)]) -> String {
    let mut text = format!(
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
database = "{}"

[targets.dev]
connection = "local"
loader_schema = "raw"

[sources.app]
kind = "postgres"
connection = "app_pg"
include = [{}]
table_name = "{{table}}"
"#,
        database.display(),
        tables
            .iter()
            .map(|(name, _)| format!("\"public.{name}\""))
            .collect::<Vec<String>>()
            .join(", ")
    );
    for (name, settings) in tables {
        text.push_str(&format!(
            "\n[sources.app.tables.\"public.{name}\"]\ndescription = \"Test rows.\"\n{settings}\n"
        ));
    }
    text
}

/// Run `sqlload` with `step`'s command (`load`, or `plan -v`) on `config` under its budget, with its environment set: whether it succeeded, and its output.
fn load_wide(config: &Path, step: &WideStep) -> Result<(bool, String), String> {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_sqlload"))
        .arg("--config")
        .arg(config)
        .arg("--no-color")
        .args(step.command.split(' '))
        .args(["--memory-limit", step.budget])
        .envs(step.environment.iter().copied())
        .output()
        .map_err(|error| error.to_string())?;
    Ok((
        output.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
    ))
}

/// Each of the DuckDB file's `tables` as `rows:distinct ids:rows holding the changed body`, then the recovery markers left, `|`-separated, `none` for a missing table.
fn wide_result(database: &Path, tables: &[&str]) -> String {
    let counted = tables.iter().map(|table| {
        format!(
            "SELECT count(*) || ':' || count(DISTINCT id) || ':' || count(*) FILTER (WHERE body = repeat(md5('n' || CAST(id AS VARCHAR)), {BODY_REPEATS})) FROM raw.{table}"
        )
    });
    let markers = "SELECT CAST(count(*) AS VARCHAR) FROM raw._sqlload_unfinished".to_owned();
    let values: Vec<String> = counted
        .chain([markers])
        .map(|query| duckdb_text(database, &query).unwrap_or_else(|_| "none".to_owned()))
        .collect();
    values.join("|")
}

/// Postgres for the tests, and a client on it.
pub(crate) async fn wide_postgres()
-> Result<(sqlload_testkit::postgres::models::Postgres, Client), String> {
    let postgres = start_postgres().await?;
    let client = connect(&postgres).await?;
    Ok((postgres, client))
}

/// Run `test_case`'s loads into a fresh DuckDB file under `folder`, each of its source tables made anew (those beside it narrow): each load's success and [`wide_result`] after it, and the last load's output.
pub(crate) async fn run_wide_load(
    (client, port): (&Client, u16),
    folder: &Path,
    test_case: &WideLoadTestCase,
) -> Result<(Vec<(bool, String)>, String), String> {
    let name = test_case.table;
    let mut setup = wide_table(name, (test_case.rows, test_case.key_rows, BODY_REPEATS));
    let mut tables = vec![(name, test_case.settings)];
    for beside in test_case.beside {
        setup.push_str(&wide_table(beside, (2, 1, 1)));
        tables.push((beside, "write_strategy = \"replace\""));
    }
    client
        .batch_execute(&setup)
        .await
        .map_err(|error| error.to_string())?;
    let database = folder.join(format!("{name}.duckdb"));
    let config = folder.join(format!("{name}.toml"));
    std::fs::write(&config, wide_project(port, &database, &tables))
        .map_err(|error| error.to_string())?;
    let names: Vec<&str> = tables.iter().map(|(table, _)| *table).collect();
    let mut results = Vec::new();
    let mut output = String::new();
    for step in test_case.steps {
        client
            .batch_execute(&step.change.replace("{table}", name))
            .await
            .map_err(|error| error.to_string())?;
        duckdb_execute(&database, &step.prepare.replace("{table}", name))?;
        let (succeeded, text) = load_wide(&config, step)?;
        results.push((succeeded, wide_result(&database, &names)));
        output = text;
    }
    Ok((results, output))
}

/// A test case's expected loads as [`run_wide_load`] gives them.
pub(crate) fn expected_loads(expected_results: &[(bool, &str)]) -> Vec<(bool, String)> {
    expected_results
        .iter()
        .map(|(succeeded, tables)| (*succeeded, (*tables).to_owned()))
        .collect()
}

/// The phrases of `expected_output` (`{table}` is `table`) that `output` lacks.
pub(crate) fn missing_phrases(
    expected_output: &[&str],
    (table, output): (&str, &str),
) -> Vec<String> {
    expected_output
        .iter()
        .map(|phrase| phrase.replace("{table}", table))
        .filter(|phrase| !output.contains(phrase))
        .collect()
}

/// The project of a files source `wide` loading `format` files from folder `wide/` of `root` into a DuckDB file there, by `settings`.
fn local_project(
    root: &Path,
    (format, settings): (&str, &str),
) -> Result<std::path::PathBuf, String> {
    let config = root.join("sqlload.toml");
    std::fs::write(
        &config,
        format!(
            "[connections.wh]\nkind = \"duckdb\"\ndatabase = \"{}\"\n\n[connections.files]\nkind = \"filesystem\"\nroot = \"{}\"\n\n[targets.dev]\nconnection = \"wh\"\nloader_schema = \"raw\"\n\n[sources.wide]\nkind = \"files\"\ndescription = \"Test table.\"\nconnection = \"files\"\npath = \"wide/\"\nformat = \"{format}\"\n{settings}",
            root.join("out.duckdb").display(),
            root.display()
        ),
    )
    .map_err(|error| error.to_string())?;
    std::fs::create_dir_all(root.join("wide")).map_err(|error| error.to_string())?;
    Ok(config)
}

/// `sqlload load --json` of `config` under memory budget `budget`, with `environment` set: its report.
fn local_load(
    config: &Path,
    budget: &str,
    environment: &[(&str, &str)],
) -> Result<serde_json::Value, String> {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_sqlload"))
        .arg("--config")
        .arg(config)
        .args(["load", "--json", "--memory-limit", budget])
        .envs(environment.iter().copied())
        .output()
        .map_err(|error| error.to_string())?;
    serde_json::from_slice(&output.stdout).map_err(|error| {
        format!(
            "{error}: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

/// Load `test_case.rows` rows of a 1 MiB string into a DuckDB file by `merge` on `id` without a memory budget, then merge a file changing the first `test_case.changed` of them (to another 1 MiB string when `wide`, else to one character) under a 1.1 GiB budget: that load's table status and error, the table's rows and those holding the new value (`300:300`), and the run's peak memory.
pub(crate) fn run_wide_merge(
    test_case: &WideMergeTestCase,
) -> Result<(String, String, String, u64), String> {
    let root = tempfile::tempdir().map_err(|error| error.to_string())?;
    let config = local_project(
        root.path(),
        ("csv", "write_strategy = \"merge\"\nunique_key = [\"id\"]\n"),
    )?;
    let folder = root.path().join("wide");
    let wide = "a".repeat(1 << 20);
    let rows: String = (0..test_case.rows)
        .map(|row| format!("{row},{wide}\n"))
        .collect();
    std::fs::write(folder.join("a.csv"), format!("id,v\n{rows}"))
        .map_err(|error| error.to_string())?;
    local_load(&config, "off", &[])?;
    std::fs::remove_file(folder.join("a.csv")).map_err(|error| error.to_string())?;
    let value = ["b".to_owned(), "b".repeat(1 << 20)][usize::from(test_case.wide)].clone();
    let changed: String = (0..test_case.changed)
        .map(|row| format!("{row},{value}\n"))
        .collect();
    std::fs::write(folder.join("b.csv"), format!("id,v\n{changed}"))
        .map_err(|error| error.to_string())?;
    let report = local_load(&config, "1.1GiB", &[])?;
    let table = &report["tables"][0];
    let rows = duckdb_text(
        &root.path().join("out.duckdb"),
        "SELECT count(*) || ':' || count(*) FILTER (WHERE v LIKE 'b%') FROM raw.wide",
    )?;
    Ok((
        table["status"].as_str().unwrap_or_default().to_owned(),
        table["error"].as_str().unwrap_or_default().to_owned(),
        rows,
        report["summary"]["peak_memory_bytes"]
            .as_u64()
            .unwrap_or_default(),
    ))
}

/// Merge two JSON files into a small DuckDB table by `settings`, the second under a memory budget after the table gained a primary key, an index, a column default and a column comment; the second load with `environment` set, which [`REBUILT`] makes rebuild the table beside itself, as it would if DuckDB couldn't update its rows in place (test builds only). The second load's status, the table as [`MERGED_TABLE_CHECK`] reads it, and the ids in the order the table stores them (a rebuilt table's merged rows come first).
pub(crate) fn run_merge_route(
    settings: &str,
    environment: &[(&str, &str)],
) -> Result<(String, String, String), String> {
    let root = tempfile::tempdir().map_err(|error| error.to_string())?;
    let config = local_project(root.path(), ("ndjson", settings))?;
    let folder = root.path().join("wide");
    let database = root.path().join("out.duckdb");
    std::fs::write(
        folder.join("a.ndjson"),
        concat!(
            "{\"id\": 1, \"at\": 1, \"price\": 1.5, \"seen\": \"2026-01-01T00:00:00Z\", \"tags\": [1], \"item\": {\"a\": 1, \"b\": \"x\"}, \"note\": \"one\"}\n",
            "{\"id\": 2, \"at\": 1, \"price\": 2.5, \"seen\": null, \"tags\": null, \"item\": null, \"note\": \"two\"}\n",
            "{\"id\": 3, \"at\": 5, \"price\": 3.5, \"seen\": \"2026-01-03T00:00:00Z\", \"tags\": [], \"item\": {\"a\": 3, \"b\": null}, \"note\": null}\n",
        ),
    )
    .map_err(|error| error.to_string())?;
    local_load(&config, "off", &[])?;
    duckdb_execute(
        &database,
        "ALTER TABLE raw.wide ADD PRIMARY KEY (id); CREATE INDEX wide_at ON raw.wide (\"at\"); ALTER TABLE raw.wide ALTER COLUMN note SET DEFAULT 'none'; COMMENT ON COLUMN raw.wide.price IS 'kept in place'",
    )?;
    std::fs::write(
        folder.join("b.ndjson"),
        concat!(
            "{\"id\": 2, \"at\": 2, \"price\": 20.125, \"seen\": \"2026-02-02T01:00:00+01:00\", \"tags\": [2, 2], \"item\": {\"a\": 2, \"b\": \"y\"}, \"note\": null}\n",
            "{\"id\": 3, \"at\": 4, \"price\": 30.0, \"seen\": null, \"tags\": [3], \"item\": null, \"note\": \"older\"}\n",
            "{\"id\": 4, \"at\": 1, \"price\": null, \"seen\": null, \"tags\": [4], \"item\": {\"a\": 4, \"b\": \"z\"}, \"note\": \"four\"}\n",
        ),
    )
    .map_err(|error| error.to_string())?;
    let report = local_load(&config, "1.1GiB", environment)?;
    let table = duckdb_text(&database, MERGED_TABLE_CHECK)?;
    let order = duckdb_text(
        &database,
        "SELECT string_agg(CAST(id AS VARCHAR), ',' ORDER BY rowid) FROM raw.wide",
    )?;
    Ok((
        (report["tables"][0]["status"].as_str())
            .unwrap_or_default()
            .to_owned(),
        table,
        order,
    ))
}

/// What [`run_wide_merge`] found: `status rows under_budget` (whether its peak stayed under the 1.1 GiB budget), the phrases of `test_case.expected_error` its error lacks, and the error.
pub(crate) fn wide_merge_outcome(
    test_case: &WideMergeTestCase,
) -> Result<(String, Vec<String>, String), String> {
    let (status, error, rows, peak) = run_wide_merge(test_case)?;
    let missing = missing_phrases(test_case.expected_error, ("wide", &error));
    let under = peak <= (11 << 30) / 10;
    Ok((format!("{status} {rows} {under}"), missing, error))
}

/// Whether `sqlload load` of `config` under a 1.1 GiB budget, with `environment` set, succeeded (a table failing, or a load stopping itself, doesn't), and its table's error after the table's name, up to its first comma (none from a load that stopped itself).
fn stopped_load(
    config: &Path,
    environment: &[(&str, &str)],
) -> Result<(bool, String, String), String> {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_sqlload"))
        .arg("--config")
        .arg(config)
        .args(["load", "--json", "--memory-limit", "1.1GiB"])
        .envs(environment.iter().copied())
        .output()
        .map_err(|error| error.to_string())?;
    let report: Option<serde_json::Value> = serde_json::from_slice(&output.stdout).ok();
    let error = (report.as_ref())
        .and_then(|report| report["tables"][0]["error"].as_str())
        .and_then(|error| error.split(',').next())
        .and_then(|error| error.split_once("wide: "))
        .map_or("", |(_, error)| error);
    let moved = String::from_utf8_lossy(&output.stderr)
        .lines()
        .find_map(|line| line.split_once("SQLLOAD_TEST_MOVE_ROWS moved "))
        .map(|(_, moved)| moved)
        .unwrap_or_default()
        .to_owned();
    Ok((output.status.success(), error.to_owned(), moved))
}

/// The table's rows and the row id past its last: fewer rows than that while deletes no checkpoint has vacuumed yet leave gaps.
const UNVACUUMED: &str =
    "SELECT count(*) || ' rows below row id ' || coalesce(max(rowid) + 1, 0) FROM raw.wide";

/// `query`'s one text value on the DuckDB file `database`, read without the checkpoint DuckDB runs as a connection closes, so deletes a case left waiting in the write-ahead log still wait for the load.
fn unwritten_text(database: &std::path::Path, query: &str) -> Result<String, String> {
    let connection = duckdb::Connection::open(database).map_err(|error| error.to_string())?;
    connection
        .execute_batch("PRAGMA disable_checkpoint_on_shutdown")
        .map_err(|error| error.to_string())?;
    connection
        .query_row(query, [], |row| row.get::<_, Option<String>>(0))
        .map(Option::unwrap_or_default)
        .map_err(|error| format!("{query}: {error}"))
}

/// Rewrite the table in key order, keeping its comment: a load appends a file's row vectors in whichever order its readers finish them, so without this the vector holding ids 0 to 2,047 can take row ids 2,048 onward, and a case choosing rows by row id would choose other rows than it means to.
const IN_KEY_ORDER: &str = "CREATE OR REPLACE TABLE raw.wide AS FROM raw.wide ORDER BY id; COMMENT ON TABLE raw.wide IS 'Test table.'";

/// The table's rows, distinct ids and rows holding the new value, `rows:ids:changed`.
const MERGED_ROWS: &str = "SELECT count(*) || ':' || count(DISTINCT id) || ':' || count(*) FILTER (WHERE v = 'b') FROM raw.wide";

/// Load `test_case.rows` rows into a DuckDB file by `merge` on `id`, rewrite them [`IN_KEY_ORDER`], run `test_case.prepare` on it, then merge a file changing the first ten under a 1.1 GiB budget, rebuilding the table beside itself (test builds only) with `test_case.environment` set, then run that load again, rebuilding without faults: `succeeded|error|unchanged|tables|rows|status|rows|tables`, of the faulted load (its table's error up to its first comma, whether the table and its run log are row for row as before it, the database's tables and the table's rows after it, as [`TABLES_CHECK`] and [`MERGED_ROWS`] give them), then of the rerun (its status, the table's rows, the database's tables); and first, what a case assumes: the table's rows and the row id past its last just before the faulted load ([`UNVACUUMED`], read without checkpointing), then the rows its `SQLLOAD_TEST_MOVE_ROWS` move put past the table's end, their row ids and the table's row groups, as the load logs them after checkpointing (empty without a move).
pub(crate) fn run_rebuild_fault(
    test_case: &RebuildFaultTestCase,
) -> Result<(String, String), String> {
    let root = tempfile::tempdir().map_err(|error| error.to_string())?;
    let config = local_project(
        root.path(),
        ("csv", "write_strategy = \"merge\"\nunique_key = [\"id\"]\n"),
    )?;
    let (folder, database) = (root.path().join("wide"), root.path().join("out.duckdb"));
    let rows: String = (0..test_case.rows)
        .map(|row| format!("{row},a\n"))
        .collect();
    std::fs::write(folder.join("a.csv"), format!("id,v\n{rows}"))
        .map_err(|error| error.to_string())?;
    local_load(&config, "off", &[])?;
    duckdb_execute(&database, IN_KEY_ORDER)?;
    duckdb_execute(&database, test_case.prepare)?;
    let changed: String = (0..10).map(|row| format!("{row},b\n")).collect();
    std::fs::write(folder.join("b.csv"), format!("id,v\n{changed}"))
        .map_err(|error| error.to_string())?;
    let before = unwritten_text(&database, SNAPSHOT_CHECK)?;
    let held = unwritten_text(&database, UNVACUUMED)?;
    let faulting: Vec<(&str, &str)> = REBUILT
        .iter()
        .chain(test_case.environment)
        .copied()
        .collect();
    let (succeeded, error, moved) = stopped_load(&config, &faulting)?;
    let moved = format!("{held} before the load; {moved}");
    let unchanged = duckdb_text(&database, SNAPSHOT_CHECK)? == before;
    let (tables, merged) = (
        duckdb_text(&database, TABLES_CHECK)?,
        duckdb_text(&database, MERGED_ROWS)?,
    );
    let report = local_load(&config, "1.1GiB", REBUILT)?;
    Ok((
        moved,
        format!(
            "{succeeded}|{error}|{unchanged}|{tables}|{merged}|{}|{}|{}",
            report["tables"][0]["status"].as_str().unwrap_or_default(),
            duckdb_text(&database, MERGED_ROWS)?,
            duckdb_text(&database, TABLES_CHECK)?
        ),
    ))
}

/// Load two small CSV tables into DuckDB through `sqlload load --json --events-file` with `test_case.flags`, started after this process has held `held` bytes: what the report and the events said about memory.
pub(crate) fn run_peak_memory(
    test_case: &PeakMemoryTestCase,
    held: usize,
) -> Result<PeakMemoryReport, String> {
    std::hint::black_box(vec![1_u8; held]);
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

/// What [`run_shared_rebuild`] prints for the test that started it, ahead of its result.
const SHARED_REBUILD_LINE: &str = "SHARED_REBUILD ";

/// In one process, as loads running at once through one DuckDB database do: load `test_case.rows` rows by `merge` on `id` with no budget; hold a first memory share on the database (load A, whose start checkpoints it); hold a second (load B) and, on a connection beside it, run `test_case.prepare` (a committed delete stays in the write-ahead log, as B's start doesn't checkpoint; an open transaction stays open, refusing checkpoints until the end); then merge a file changing the ten rows stored last under a third share (load C, whose start doesn't checkpoint either), rebuilding the table beside itself where `test_case.environment` forces it (test builds only). Prints [`SHARED_REBUILD_LINE`], the table's rows and the row id past its last before C ([`UNVACUUMED`]), a tab, then C's `succeeded|error|rows|waited`: its table's error up to its first comma, the table's rows as [`MERGED_ROWS`] reads them, and whether C took the 30 seconds a refused checkpoint is retried for.
async fn run_shared_rebuild(test_case: &RebuildFaultTestCase) -> Result<(), String> {
    use sqlload::adapters::dispatch::main::session::single_text::single_text;
    use sqlload::adapters::dispatch::main::session::with_memory_share::with_memory_share;
    use sqlload::adapters::dispatch::models::Destination;
    use sqlload::adapters::duckdb::models::DuckDbConnection;
    use sqlload::loader::main::apply_project::apply_project;
    use sqlload::loader::main::connect_targets::connect_targets;
    use sqlload::loader::main::load_tables::load_tables;
    use sqlload::loader::main::plan_project::plan_project;
    use sqlload::loader::models::{LoadRun, PlanOptions};
    use sqlload::memory_budget::models::{DuckDbShare, SharedBudget};

    let failed = |error: &dyn std::fmt::Display| error.to_string();
    let root = tempfile::tempdir().map_err(|error| failed(&error))?;
    let config = local_project(
        root.path(),
        ("csv", "write_strategy = \"merge\"\nunique_key = [\"id\"]\n"),
    )?;
    let folder = root.path().join("wide");
    let rows: String = (0..test_case.rows)
        .map(|row| format!("{row},a\n"))
        .collect();
    std::fs::write(folder.join("a.csv"), format!("id,v\n{rows}"))
        .map_err(|error| failed(&error))?;
    let text = std::fs::read_to_string(&config).map_err(|error| failed(&error))?;
    let project = crate::helpers::described_project(&text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| failed(&error))?;
    let load = |options: PlanOptions| {
        let (project, destinations) = (&project, &destinations);
        async move {
            let plan = plan_project(project, destinations, &options)
                .await
                .map_err(|error| failed(&error))?;
            apply_project(&plan, destinations)
                .await
                .map_err(|error| failed(&error))?;
            let run = LoadRun {
                project,
                destinations,
                host: None,
                options: &options,
            };
            let outcomes = load_tables(&run, &plan, None, (None, None)).await;
            Ok::<_, String>(
                (outcomes.into_iter())
                    .find_map(|outcome| outcome.loaded.err())
                    .unwrap_or_default(),
            )
        }
    };
    load(PlanOptions::default()).await?;
    let destination = destinations.get("dev").ok_or("no dev destination")?;
    let Destination::DuckDb(duckdb) = destination else {
        return Err("the dev destination isn't DuckDB".to_owned());
    };
    let DuckDbConnection::Local(connection) = &duckdb.connection else {
        return Err("the dev destination isn't SQLLoad's own DuckDB".to_owned());
    };
    let share = DuckDbShare {
        bytes: 1 << 30,
        memory_limit: 256 << 20,
        threads: 1,
        commit_bytes: 64 << 20,
        checkpoint_bytes: 96 << 20,
        row_group_bytes: 64 << 20,
    };
    let held = |label: &str| {
        with_memory_share(destination, share)
            .map_err(|error| failed(&error))?
            .map(|(_, hold)| hold)
            .ok_or(format!("load {label} took no share"))
    };
    let _a = held("A")?;
    let beside = (connection.lock().map_err(|error| failed(&error))?)
        .try_clone()
        .map_err(|error| failed(&error))?;
    {
        let _b = held("B")?;
        beside
            .execute_batch(test_case.prepare)
            .map_err(|error| failed(&error))?;
    }
    let held: String = beside
        .query_row(UNVACUUMED, [], |row| row.get(0))
        .map_err(|error| failed(&error))?;
    let changed: String = beside
        .query_row(
            "SELECT string_agg(id || ',b', chr(10)) || chr(10) FROM (SELECT id FROM raw.wide ORDER BY rowid DESC LIMIT 10)",
            [],
            |row| row.get(0),
        )
        .map_err(|error| failed(&error))?;
    std::fs::write(folder.join("b.csv"), format!("id,v\n{changed}"))
        .map_err(|error| failed(&error))?;
    let started = std::time::Instant::now();
    let error = load(PlanOptions {
        shared_budget: Some(SharedBudget::new(8 << 30)?),
        ..PlanOptions::default()
    })
    .await?;
    let merged = single_text(destination, MERGED_ROWS.to_owned())
        .await
        .map_err(|error| failed(&error))?
        .unwrap_or_default();
    let error = error
        .split_once(',')
        .map_or(error.as_str(), |(head, _)| head);
    println!(
        "{SHARED_REBUILD_LINE}{held} before the load\t{}|{error}|{merged}|waited {}",
        error.is_empty(),
        started.elapsed() >= std::time::Duration::from_secs(30)
    );
    Ok(())
}

/// In the process [`shared_rebuild_result`] starts, the one of `test_cases` its `SQLLOAD_TEST_SHARED_CASE` names, through [`run_shared_rebuild`], then exit once it printed; in any other process, nothing.
pub(crate) fn run_shared_case(test_cases: &[RebuildFaultTestCase]) -> Result<(), String> {
    std::env::var(SHARED_CASE_VARIABLE)
        .ok()
        .map_or(Ok(()), |wanted| {
            let test_case = (test_cases.iter())
                .find(|test_case| test_case.description == wanted)
                .ok_or("no such shared-rebuild case")?;
            crate::helpers::run_async(|| run_shared_rebuild(test_case))?;
            std::process::exit(0)
        })
}

/// The variable naming, by its description, the case a process [`shared_rebuild_result`] starts runs.
const SHARED_CASE_VARIABLE: &str = "SQLLOAD_TEST_SHARED_CASE";

/// `test_case` through [`run_shared_rebuild`], in a process of its own running this binary's test `name` (which calls [`run_shared_case`] first) with the case's `environment` set, as test builds read those variables from the process: what it printed, as `(preconditions, result)`.
pub(crate) fn shared_rebuild_result(
    name: &str,
    test_case: &RebuildFaultTestCase,
) -> Result<(String, String), String> {
    let output =
        std::process::Command::new(std::env::current_exe().map_err(|error| error.to_string())?)
            .args([name, "--exact", "--nocapture", "--test-threads=1"])
            .env(SHARED_CASE_VARIABLE, test_case.description)
            .envs(test_case.environment.iter().copied())
            .output()
            .map_err(|error| error.to_string())?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .find_map(|line| line.split_once(SHARED_REBUILD_LINE))
        .and_then(|(_, said)| said.split_once('\t'))
        .map(|(preconditions, result)| (preconditions.to_owned(), result.to_owned()))
        .ok_or_else(|| format!("{stdout}{}", String::from_utf8_lossy(&output.stderr)))
}
