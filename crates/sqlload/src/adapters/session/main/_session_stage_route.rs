//! Check, through the caller's session, the existing stage its `load_method` names.

use crate::adapters::session::main::_query_rows::query_rows;
use crate::adapters::session::models::SessionDestination;
use crate::adapters::snowflake::main::stage::_stage_lookup::stage_lookup;
use crate::adapters::snowflake::main::stage::_stage_problem::stage_problem;
use crate::adapters::snowflake::models::{ExternalStage, ShownStage, StageRoute};

/// The external route through `stage`, once the session's role sees it on the connection's URL; otherwise why not, with no fallback. Changes nothing.
pub(in crate::adapters) async fn session_stage_route(
    destination: &SessionDestination,
    stage: &ExternalStage,
) -> Result<StageRoute, String> {
    let lookup = stage_lookup(stage);
    let failed = |error: &dyn std::fmt::Display| {
        format!(
            "cannot check whether load_method {} can be used: {error}",
            stage.location
        )
    };
    query_rows(destination, lookup.query.clone())
        .await
        .map_err(|error| failed(&error))?;
    let rows = query_rows(
        destination,
        "SELECT \"name\", \"url\", \"storage_integration\" FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))"
            .to_owned(),
    )
    .await
    .map_err(|error| failed(&error))?;
    let shown: Vec<ShownStage> = rows
        .into_iter()
        .map(|row| {
            let field = |index: usize| row.get(index).cloned().flatten().unwrap_or_default();
            ShownStage {
                name: field(0),
                url: field(1),
                storage_integration: field(2),
            }
        })
        .collect();
    match stage_problem(stage, &lookup, &shown) {
        Some(problem) => Err(format!(
            "load_method {} cannot be used: {problem}",
            stage.location
        )),
        None => Ok(StageRoute::External(Box::new(stage.clone()))),
    }
}
