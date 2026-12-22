//! Whether a destination can use its connection's `file_stage`.

use crate::adapters::dispatch::models::Destination;
use crate::adapters::snowflake::main::stage::_check_file_stage::check_file_stage as snowflake_check_file_stage;
use crate::adapters::snowflake::models::StageRoute;

/// Whether `destination` shows it can use its `file_stage` `stage`, or why not.
pub async fn check_file_stage(destination: &Destination, stage: &StageRoute) -> Result<(), String> {
    match destination {
        Destination::Snowflake(snowflake) => snowflake_check_file_stage(snowflake, stage).await,
        _ => Ok(()),
    }
}
