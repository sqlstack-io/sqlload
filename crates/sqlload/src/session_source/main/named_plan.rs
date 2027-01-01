//! A `session` query table's plan from its columns' names alone (`PlanOptions::session_columns`).

use crate::adapters::contract::models::WriteMode;
use crate::adapters::dispatch::main::session::live_columns::live_columns;
use crate::adapters::dispatch::main::session::with_removals::with_removals;
use crate::adapters::dispatch::models::Destination;
use crate::column_types::models::ColumnType;
use crate::loader::errors::LoaderError;
use crate::loader::models::{CommitRule, PlanOptions, TablePlan, TableSpec, WholeReason};
use crate::project::models::WriteStrategy;
use crate::schema_plan::models::{ColumnOrigin, DesiredColumn, SchemaPlan, TableAction};

/// `spec`'s plan when the caller gave only its columns' names at `plan_only`: what a full `replace` of its existing table leaves out of it (the columns none of the names matches, and the projections and indexes using them), or why a key stops it; otherwise unchanged, as a cursor, a `--reload` or another strategy removes nothing. `None` for every other table, which plans as usual.
pub(crate) async fn named_plan(
    spec: &TableSpec,
    destination: &Destination,
    options: &PlanOptions,
) -> Result<Option<TablePlan>, LoaderError> {
    let Some(names) = options
        .session_columns
        .as_ref()
        .filter(|_| options.plan_only && spec.session_source())
    else {
        return Ok(None);
    };
    let live = live_columns(destination, &spec.destination).await?;
    let replaces =
        spec.strategy == WriteStrategy::Replace && spec.cursor.is_none() && !options.reload;
    let mode = match replaces {
        true => WriteMode::Replace,
        false => WriteMode::Append,
    };
    let desired: Vec<DesiredColumn> = names
        .iter()
        .map(|name| DesiredColumn {
            name: name.clone(),
            column_type: ColumnType::Text,
            origin: ColumnOrigin::Queried,
        })
        .collect();
    let unchanged = SchemaPlan {
        action: TableAction::Unchanged,
        write_columns: Vec::new(),
        narrowed: Vec::new(),
        warnings: Vec::new(),
        blocked: None,
    };
    let schema = with_removals(
        destination,
        spec,
        (&mode, live.as_deref(), &desired),
        unchanged,
    )
    .await?;
    Ok(Some(TablePlan {
        spec: spec.clone(),
        read_columns: Vec::new(),
        exists: live.is_some(),
        live,
        schema,
        mode,
        source_filter: None,
        source_parameters: Vec::new(),
        cursor_note: None,
        window: None,
        route: None,
        files: None,
        output: None,
        logged: None,
        commits: CommitRule::Whole(WholeReason::Blocked),
        stage: None,
        planned_stage: None,
        fetch_memory: None,
    }))
}
