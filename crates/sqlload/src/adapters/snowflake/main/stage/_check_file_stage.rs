//! Whether Snowflake can use a connection's `file_stage`.

use crate::adapters::snowflake::_helpers::stage::probes::checked_external;
use crate::adapters::snowflake::main::stage::_stage_reference::stage_reference;
use crate::adapters::snowflake::models::{SnowflakeDestination, StageRoute, StepFailure};

/// Whether Snowflake shows it can use the `file_stage` `stage`, or why not.
pub(in crate::adapters) async fn check_file_stage(
    snowflake: &SnowflakeDestination,
    stage: &StageRoute,
) -> Result<(), String> {
    let StageRoute::External(stage) = stage else {
        return Ok(());
    };
    let name = stage_reference(stage);
    match checked_external(snowflake, stage).await {
        Ok(_) => Ok(()),
        Err(StepFailure::Unusable(reason)) => {
            Err(format!("file_stage {name} cannot be used: {reason}"))
        }
        Err(StepFailure::Failed(reason)) => Err(format!(
            "cannot check whether file_stage {name} can be used: {reason}"
        )),
    }
}
