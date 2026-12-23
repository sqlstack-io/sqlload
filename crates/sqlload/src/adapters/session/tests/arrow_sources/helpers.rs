//! Fake Arrow session sources (BigQuery and Databricks) for the session source tests.

use crate::adapters::contract::models::TableName;
use crate::adapters::session::errors::SessionError;
use crate::adapters::session::models::Primitive;
use crate::adapters::session::tests::test_types::{
    ArrowRow, ArrowSourceCaller, ArrowSourceSession,
};
use crate::adapters::session::tests::test_types::{ReadChecks, SessionLoad};
use crate::adapters::session::types::{CallerConnection, CallerSession};
use crate::column_types::models::Warehouse;
use crate::loader::main::connect_targets::connect_targets;
use crate::loader::main::debug_project::debug_project;
use crate::loader::main::plan_project::plan_project;
use crate::loader::models::PlanOptions;
use arrow_array::{ArrayRef, Decimal128Array, Int64Array, RecordBatch, TimestampMicrosecondArray};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::adapters::session::tests::helpers::{
    COUNT, Outcomes, load, loaded, on_load_stack, record, rows_at, run_sql, runtime,
    session_project, session_project_with, session_source_project,
};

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

/// Each of `loads` (table settings, rows served to its first read, row count its client reports) through a fake BigQuery session in turn, into a DuckDB file `setup` prepares, a `batch_size` load's later windows reading no rows: each load's failure (`""` when it loads), each load's queries that counted its read again, and the destination's rows after the last as `id:amount:updated_at` by id and its columns as `name type`.
pub(crate) fn session_read_checks(
    (setup, loads): (&str, &[SessionLoad]),
) -> Result<ReadChecks, String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let target = folder.path().join("warehouse.duckdb");
    run_sql(&target, setup)?;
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
    let columns = rows_at(
        &target,
        "SELECT column_name || ' ' || data_type FROM information_schema.columns WHERE table_name = 'shop__orders' ORDER BY ordinal_position",
    )?;
    Ok((errors, recounts, rows, columns))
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
