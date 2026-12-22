//! The stage a files table's files are under on its Snowflake connection's `file_stage`.

use crate::adapters::dispatch::main::route::stage_misses::stage_misses;
use crate::adapters::snowflake::main::copy::_stage_covers::stage_covers;
use crate::adapters::snowflake::main::stage::_stage_reference::stage_reference;
use crate::adapters::snowflake::models::{SnowflakeDestination, StageRoute};
use crate::loader::models::TableSpec;

/// `snowflake`'s `file_stage` when its URL covers `spec`'s files, or why it names their folder but cannot read it; `None` for a table that is not a files table, a connection without one, or files outside its URL.
pub(in crate::adapters) fn file_stage_route(
    snowflake: &SnowflakeDestination,
    spec: &TableSpec,
) -> Option<Result<StageRoute, String>> {
    let stage = snowflake.file_stage.as_ref()?;
    let files = spec.files.as_ref()?;
    let route = StageRoute::External(stage.clone());
    if stage_misses(Some(&route), &files.location) {
        return Some(Err(format!(
            "file_stage {} names the folder of {} but SQLLoad lists it on another S3 endpoint, so it cannot tell which files Snowflake reads there; give file_stage the connection the source reads",
            stage_reference(stage),
            files.location
        )));
    }
    stage_covers(&stage.location, &files.location).then_some(Ok(route))
}
