//! The external stage a Snowflake connection's `file_stage` reads files through.

use crate::adapters::contract::models::TableName;
use crate::adapters::snowflake::main::stage::_forced_stage::forced_stage;
use crate::adapters::snowflake::models::{ExternalStage, ForcedStage};
use crate::project::main::snowflake_stage_location::snowflake_stage_location;
use crate::project::models::{FileStage, ProjectConfig};

/// The stage `stage` names, with `home` the target's loader schema, listed through the `s3` connection it names in `project`; SQLLoad only reads under it. `None` without one; an error, under `place`, names the setting and the fix.
pub(in crate::adapters) fn file_stage(
    project: &ProjectConfig,
    stage: Option<&FileStage>,
    (home, place): (TableName, &str),
) -> Result<Option<Box<ExternalStage>>, String> {
    let Some(stage) = stage else {
        return Ok(None);
    };
    if let Some(problem) = stage.name_problem(place) {
        return Err(problem);
    }
    let method = stage.as_load_method();
    let connected = snowflake_stage_location(project, place, &method)?;
    let ForcedStage::External(mut external) = forced_stage(&method, home, connected)
        .map_err(|reason| reason.replacen("load_method", "file_stage", 1))?
    else {
        return Err(format!("{place} must name an external stage"));
    };
    external.files_only = true;
    Ok(Some(external))
}
