//! What a `session` source reads through, for `debug`.

use crate::adapters::session::models::SessionDestination;
use crate::bigquery_source::constants::BIGQUERY_SOURCE;
use crate::databricks_source::constants::DATABRICKS_SOURCE;
use crate::loader::constants::SNOWFLAKE_SOURCE;
use crate::loader::errors::LoaderError;

/// What the caller's `session` is and the version of the warehouse it runs, for `debug`.
pub async fn describe_session(session: &SessionDestination) -> Result<String, LoaderError> {
    match session.connection.kind() {
        SNOWFLAKE_SOURCE => {
            crate::snowflake_source::main::describe_session::describe_session(session).await
        }
        BIGQUERY_SOURCE => {
            crate::bigquery_source::main::describe_session::describe_session(session).await
        }
        DATABRICKS_SOURCE => {
            crate::databricks_source::main::describe_session::describe_session(session).await
        }
        _ => crate::duckdb_source::main::describe_session::describe_session(session).await,
    }
}
