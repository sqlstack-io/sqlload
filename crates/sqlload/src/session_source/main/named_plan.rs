//! A `session` query table's plan from its columns' names alone (`PlanOptions::session_columns`).

use crate::adapters::contract::models::WriteMode;
use crate::adapters::dispatch::main::session::live_columns::live_columns;
use crate::adapters::dispatch::main::session::with_removals::with_removals;
use crate::adapters::dispatch::models::Destination;
use crate::loader::errors::LoaderError;
use crate::loader::models::{CommitRule, PlanOptions, TablePlan, TableSpec, WholeReason};
use crate::schema_plan::models::SchemaPlan;
use crate::session_source::_helpers::named::{blocked, loaded_names, refusals};

/// `spec`'s plan when the caller gave only its columns' names at `plan_only`, which decide only a full `replace` without a cursor or `--reload`: what it leaves out of the existing table (the live columns none of its loaded names matches, once `naming` and `rename` made them, and the projections and indexes using them), or why a key stops it. The refusals a load plans before reading its source (writing over an adopted table, a setting naming no column) block it as they would, and any other write is blocked, as its plan needs the columns' types. `None` for every other table, which plans as usual.
pub(crate) async fn named_plan(
    spec: &TableSpec,
    destination: &Destination,
    options: &PlanOptions,
) -> Result<Option<TablePlan>, LoaderError> {
    if !(options.plan_only && options.session_columns.is_some() && spec.session_source()) {
        return Ok(None);
    }
    let live = live_columns(destination, &spec.destination).await?;
    let schema = match refusals(spec, live.as_deref(), options) {
        Some(reasons) => blocked(reasons),
        None => {
            let unchanged = SchemaPlan {
                blocked: None,
                ..blocked(Vec::new())
            };
            with_removals(
                destination,
                spec,
                (&WriteMode::Replace, live.as_deref(), &loaded_names(spec)),
                unchanged,
            )
            .await?
        }
    };
    Ok(Some(TablePlan {
        spec: spec.clone(),
        read_columns: Vec::new(),
        exists: live.is_some(),
        live,
        schema,
        mode: WriteMode::Replace,
        source_filter: None,
        source_parameters: Vec::new(),
        cursor_note: None,
        window: None,
        route: None,
        files: None,
        output: None,
        logged: None,
        commits: CommitRule::Whole(WholeReason::SessionCount),
        stage: None,
        planned_stage: None,
        fetch_memory: None,
    }))
}
