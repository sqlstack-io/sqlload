//! Helpers for the committed-rows callback test.

use std::sync::{Arc, Mutex, PoisonError};

use sqlload::committed_rows::types::CommittedRows;
use sqlload::loader::main::apply_project::apply_project;
use sqlload::loader::main::connect_targets::connect_targets;
use sqlload::loader::main::load_tables::load_tables;
use sqlload::loader::main::plan_project::plan_project;
use sqlload::loader::main::render_plan::render_plan;
use sqlload::loader::models::{LoadRun, PlanOptions};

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

/// Load `text`'s project, up to `end_cursor` when given: each total its callback heard, and the rows its tables report.
pub(crate) async fn load_counting(
    text: &str,
    end_cursor: Option<&str>,
) -> Result<(Vec<u64>, u64), String> {
    let project = described_project(text).await?;
    let destinations = connect_targets(&project)
        .await
        .map_err(|error| error.to_string())?;
    let options = PlanOptions {
        end_cursor: end_cursor.map(str::to_owned),
        ..PlanOptions::default()
    };
    let plan = plan_project(&project, &destinations, &options)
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
        options: &options,
    };
    let mut rows = 0;
    for outcome in load_tables(&run, &plan, None, Some(committed)).await {
        rows += (outcome.loaded)
            .map_err(|error| format!("{}: {error}", outcome.table))?
            .rows;
    }
    let heard = heard.lock().unwrap_or_else(PoisonError::into_inner).clone();
    Ok((heard, rows))
}
