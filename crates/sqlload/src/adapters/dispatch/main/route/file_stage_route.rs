//! The stage a files table's files are under on its connection's `file_stage`.

use crate::adapters::dispatch::models::Destination;
use crate::adapters::snowflake::main::stage::_file_stage_route::file_stage_route as snowflake_file_stage_route;
use crate::adapters::snowflake::models::StageRoute;
use crate::loader::models::TableSpec;

/// `destination`'s `file_stage` when its URL covers `spec`'s files, or why it names their folder but cannot read it; `None` for a destination without one, a table that is not a files table, or files outside its URL.
pub fn file_stage_route(
    destination: &Destination,
    spec: &TableSpec,
) -> Option<Result<StageRoute, String>> {
    match destination {
        Destination::Snowflake(snowflake) => snowflake_file_stage_route(snowflake, spec),
        _ => None,
    }
}
