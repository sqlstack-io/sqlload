//! Helpers for the committed-rows callback test.

use std::sync::{Arc, Mutex, PoisonError};

use sqlload::committed_rows::types::CommittedRows;
use sqlload::loader::main::apply_project::apply_project;
use sqlload::loader::main::connect_targets::connect_targets;
use sqlload::loader::main::load_tables::load_tables;
use sqlload::loader::main::plan_project::plan_project;
use sqlload::loader::main::render_plan::render_plan;
use sqlload::loader::models::{LoadRun, PlanOptions, TableOutcome};
use sqlload::table_done::types::TableDone;

use crate::helpers::described_project;

/// A project loading `sales.events` from `source` into `target` with `settings` for that table.
pub(crate) fn committed_project(
    source: &std::path::Path,
    target: &std::path::Path,
    settings: &str,
) -> String {
    format!(
        r#"default_target = "local"

[connections.shop_file]
kind = "duckdb"
database = "{source}"

[connections.warehouse]
kind = "duckdb"
database = "{target}"

[targets.local]
connection = "warehouse"
loader_schema = "raw"

[sources.shop]
kind = "duckdb"
connection = "shop_file"
description = "The shop's DuckDB file."
include = ["sales.events"]

[sources.shop.tables."sales.events"]
description = "Events, one row each."
{settings}
"#,
        source = source.display(),
        target = target.display(),
    )
}

/// Load `text`'s project with `options`: each total its callback heard, and the rows its tables report.
pub(crate) async fn load_counting(
    text: &str,
    options: &PlanOptions,
) -> Result<(Vec<u64>, u64), String> {
    let project = described_project(text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let plan = plan_project(&project, &destinations, options)
        .await
        .map_err(|error| error.to_string())?;
    let (lines, ok) = render_plan(&plan, true);
    ok.then_some(()).ok_or_else(|| lines.join("\n"))?;
    apply_project(&plan, &destinations)
        .await
        .map_err(|error| error.to_string())?;
    let heard: Arc<Mutex<Vec<u64>>> = Arc::default();
    let hearing = heard.clone();
    let committed: CommittedRows = Arc::new(move |total| {
        hearing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(total);
    });
    let run = LoadRun {
        project: &project,
        destinations: &destinations,
        host: None,
        options,
    };
    let mut rows = 0;
    for outcome in load_tables(&run, &plan, None, (Some(committed), None)).await {
        rows += (outcome.loaded)
            .map_err(|error| format!("{}: {error}", outcome.table))?
            .rows;
    }
    let heard = heard.lock().unwrap_or_else(PoisonError::into_inner).clone();
    Ok((heard, rows))
}

/// `outcome` as `table: rows N`, or `table: failed: why`.
fn said(outcome: &TableOutcome) -> String {
    match &outcome.loaded {
        Ok(loaded) => format!("{}: rows {}", outcome.table, loaded.rows),
        Err(reason) => format!("{}: failed: {reason}", outcome.table),
    }
}

/// Load `text`'s project: each table outcome its table-done callback heard, and the outcomes the load returned, each sorted.
pub(crate) async fn load_hearing_tables(text: &str) -> Result<(Vec<String>, Vec<String>), String> {
    let project = described_project(text).await?;
    let options = PlanOptions::default();
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let plan = plan_project(&project, &destinations, &options)
        .await
        .map_err(|error| error.to_string())?;
    apply_project(&plan, &destinations)
        .await
        .map_err(|error| error.to_string())?;
    let heard: Arc<Mutex<Vec<String>>> = Arc::default();
    let hearing = heard.clone();
    let table_done: TableDone = Arc::new(move |outcome| {
        hearing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(said(outcome));
    });
    let run = LoadRun {
        project: &project,
        destinations: &destinations,
        host: None,
        options: &options,
    };
    let mut returned: Vec<String> = load_tables(&run, &plan, None, (None, Some(table_done)))
        .await
        .iter()
        .map(said)
        .collect();
    let mut heard = heard.lock().unwrap_or_else(PoisonError::into_inner).clone();
    heard.sort();
    returned.sort();
    Ok((heard, returned))
}
