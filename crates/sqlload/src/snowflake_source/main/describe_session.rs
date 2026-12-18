//! What a `session` source on a caller's Snowflake session reads through, for `debug`.

use crate::adapters::dispatch::main::session::source_text_rows::source_text_rows;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// The caller's connection as it describes itself, and the Snowflake version its session runs, once the session has opened.
pub async fn describe_session(session: &SessionDestination) -> Result<String, LoaderError> {
    let answers = source_text_rows(session, vec!["SELECT CURRENT_VERSION()".to_owned()])
        .await
        .map_err(|(_, error)| *error)?;
    let version = answers
        .first()
        .and_then(|rows| rows.first())
        .and_then(|row| row.first().cloned().flatten())
        .unwrap_or_default();
    Ok(format!(
        "the caller's snowflake session ({}), Snowflake {version}",
        session.connection.caller.describe()
    ))
}
