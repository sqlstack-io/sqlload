//! The stage route a files table takes on its connection's `file_stage`.

use crate::adapters::dispatch::models::Destination;
use crate::adapters::snowflake::main::stage::_file_stage_route::file_stage_route as snowflake_file_stage_route;
use crate::adapters::snowflake::models::StageRoute;
use crate::loader::models::TableSpec;

/// The route `spec`'s files take on `destination`'s `file_stage`: the stage, once the destination has shown it reads them there, or why it cannot; `None` for a destination without one, a table that is not a files table, or files outside its URL.
pub async fn file_stage_route(
    destination: &Destination,
    spec: &TableSpec,
) -> Option<Result<StageRoute, String>> {
    match destination {
        Destination::Snowflake(snowflake) => snowflake_file_stage_route(snowflake, spec).await,
        _ => None,
    }
}
