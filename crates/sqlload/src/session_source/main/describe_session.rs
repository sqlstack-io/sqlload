//! What a `session` source reads through, for `debug`.

use crate::adapters::session::models::SessionDestination;
use crate::loader::constants::SNOWFLAKE_SOURCE;
use crate::loader::errors::LoaderError;

/// What the caller's `session` is and the version of the warehouse it runs, for `debug`.
pub async fn describe_session(session: &SessionDestination) -> Result<String, LoaderError> {
    match session.connection.kind() {
        SNOWFLAKE_SOURCE => {
            crate::snowflake_source::main::describe_session::describe_session(session).await
        }
        _ => crate::duckdb_source::main::describe_session::describe_session(session).await,
    }
}
