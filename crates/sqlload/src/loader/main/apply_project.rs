//! Create and change destination tables; never loads data.

use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use std::collections::{BTreeMap, BTreeSet};

use crate::adapters::dispatch::main::session::execute::execute;
use crate::adapters::dispatch::main::session::execute_ddl::execute_ddl;
use crate::adapters::dispatch::models::Destination;
use crate::loader::_helpers::publish::records_files;
use crate::loader::_helpers::run_log::{create_run_logs, reset_merge_log};
use crate::loader::_helpers::specs::{altered_at_commit, session_created_at_commit};
use crate::loader::_helpers::table_plan::schema_statements;
use crate::loader::errors::LoaderError;
use crate::loader::models::ProjectPlan;
use crate::schema_plan::models::TableAction;

/// Create the stages SQLLoad maintains and the run logs tables with a `transform` record in, then apply every unblocked table's schema changes; one line per stage, run log or table changed (files targets need none: folders appear with their files; Python tables are created and changed by their loads, once their data shows the columns, a `session` table that an empty read could refuse is changed at its first commit, and a new `session` table is created at it, after its schema here).
pub async fn apply_project(
    plan: &ProjectPlan,
    destinations: &BTreeMap<String, Destination>,
) -> Result<Vec<String>, LoaderError> {
    let mut lines = create_stages(plan, destinations).await?;
    lines.extend(create_run_logs(plan, destinations).await?);
    for table in plan.tables.iter().filter(|table| {
        table.schema.blocked.is_none() && table.spec.python.is_none() && !altered_at_commit(table)
    }) {
        let spec = &table.spec;
        let Some(statements) = schema_statements(table) else {
            continue;
        };
        let destination = destinations.get(&spec.target).ok_or_else(|| {
            LoaderError::Invalid(format!("target {:?} is not connected", spec.target))
        })?;
        if session_created_at_commit(table) {
            let schema = sql_adapter(spec.warehouse).render_create_schema(&spec.destination);
            execute(destination, vec![schema]).await?;
            continue;
        }
        if !table.exists && records_files(table) {
            reset_merge_log(table, destination).await?;
        }
        execute(destination, statements).await?;
        let name = sql_adapter(spec.warehouse).render_display_name(&spec.destination);
        match &table.schema.action {
            TableAction::Alter(changes) => lines.extend(
                changes
                    .iter()
                    .map(|change| format!("altered  {name}  {change}")),
            ),
            TableAction::Recreate => lines.push(format!(
                "recreated  {name}  {} columns (--reload)",
                table.schema.write_columns.len()
            )),
            _ => lines.push(format!(
                "created  {name}  {} columns",
                table.schema.write_columns.len()
            )),
        }
    }
    Ok(lines)
}

/// Create the stages the plan's unblocked tables use, once each; one `created` line each.
async fn create_stages(
    plan: &ProjectPlan,
    destinations: &BTreeMap<String, Destination>,
) -> Result<Vec<String>, LoaderError> {
    let mut lines: Vec<String> = Vec::new();
    let mut created: BTreeSet<&str> = BTreeSet::new();
    for table in plan
        .tables
        .iter()
        .filter(|table| table.schema.blocked.is_none())
    {
        let Some(stage) = &table.planned_stage else {
            continue;
        };
        if !created.insert(stage.name.as_str()) {
            continue;
        }
        let destination = destinations.get(&table.spec.target).ok_or_else(|| {
            LoaderError::Invalid(format!("target {:?} is not connected", table.spec.target))
        })?;
        execute_ddl(destination, stage.statements.clone()).await?;
        lines.push(format!("created  {}  stage on {}", stage.name, stage.url));
    }
    Ok(lines)
}
