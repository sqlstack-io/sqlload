//! What a `session` source on a caller's BigQuery session reads through, for `debug`.

use crate::adapters::session::models::SessionDestination;
use crate::bigquery_source::_helpers::caller::session_project;
use crate::loader::errors::LoaderError;

/// The caller's connection as it describes itself, and the project its session reads tables in, once the session has opened.
pub async fn describe_session(session: &SessionDestination) -> Result<String, LoaderError> {
    Ok(format!(
        "the caller's bigquery session ({}), project {}",
        session.connection.caller.describe(),
        session_project(session).await?
    ))
}
