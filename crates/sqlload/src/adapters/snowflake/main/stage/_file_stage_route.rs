//! The stage route a files table takes on its Snowflake connection's `file_stage`.

use crate::adapters::dispatch::main::route::stage_misses::stage_misses;
use crate::adapters::snowflake::_helpers::stage::probes::checked_external;
use crate::adapters::snowflake::main::copy::_stage_covers::stage_covers;
use crate::adapters::snowflake::main::stage::_stage_reference::stage_reference;
use crate::adapters::snowflake::models::{SnowflakeDestination, StageRoute, StepFailure};
use crate::loader::models::TableSpec;

/// The route `spec`'s files take on `snowflake`'s `file_stage`: the stage, once Snowflake has shown it reads them there, or why it cannot; `None` for a table that is not a files table, a connection without one, or files outside its URL.
pub(in crate::adapters) async fn file_stage_route(
    snowflake: &SnowflakeDestination,
    spec: &TableSpec,
) -> Option<Result<StageRoute, String>> {
    let stage = snowflake.file_stage.as_ref()?;
    let files = spec.files.as_ref()?;
    let name = stage_reference(stage);
    let route = StageRoute::External(stage.clone());
    if stage_misses(Some(&route), &files.location) {
        return Some(Err(format!(
            "file_stage {name} names the folder of {} but SQLLoad lists it on another S3 endpoint, so it cannot tell which files Snowflake reads there; give file_stage the connection the source reads",
            files.location
        )));
    }
    if !stage_covers(&stage.location, &files.location) {
        return None;
    }
    Some(match checked_external(snowflake, stage).await {
        Ok(_) => Ok(route),
        Err(StepFailure::Unusable(reason)) => {
            Err(format!("file_stage {name} cannot be used: {reason}"))
        }
        Err(StepFailure::Failed(reason)) => Err(format!(
            "cannot check whether file_stage {name} can be used: {reason}"
        )),
    })
}
