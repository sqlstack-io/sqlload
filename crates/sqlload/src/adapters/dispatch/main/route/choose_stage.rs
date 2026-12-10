//! The stage route a destination loads a table through.

use crate::adapters::contract::models::TableName;
use crate::adapters::dispatch::models::Destination;
use crate::adapters::session::main::_session_stage_route::session_stage_route;
use crate::adapters::snowflake::main::stage::_stage_route::stage_route;
use crate::adapters::snowflake::models::{PlannedStage, RouteRequest, StageRoute};

/// The stage route `destination` loads `target` through (`exists`: the table is live; `direct_append`: an unlogged append may write it directly), or why none is usable: a caller's Snowflake session's is the external stage its `load_method` names; `None` when the destination loads without a stage.
pub async fn choose_stage(
    destination: &Destination,
    (target, exists, direct_append): (&TableName, bool, bool),
) -> Option<Result<(StageRoute, Option<PlannedStage>), String>> {
    let snowflake = match destination {
        Destination::Snowflake(snowflake) => snowflake,
        Destination::Session(session) => {
            let stage = session.stage.as_deref()?;
            return Some(
                session_stage_route(session, stage)
                    .await
                    .map(|route| (route, None)),
            );
        }
        _ => return None,
    };
    let request = RouteRequest {
        destination: target,
        table_exists: exists,
        direct_append,
        snowflake,
    };
    Some(stage_route(&request).await)
}
