//! What a `session` source on a caller's Databricks session reads through, for `debug`.

use crate::adapters::session::models::SessionDestination;
use crate::databricks_source::_helpers::caller::{first_text, session_catalog_name};
use crate::loader::errors::LoaderError;

/// The caller's connection as it describes itself, the catalog its session reads tables in, and the Databricks version it runs, once the session has opened.
pub async fn describe_session(session: &SessionDestination) -> Result<String, LoaderError> {
    let catalog = session_catalog_name(session).await?;
    let version = first_text(session, "SELECT version()".to_owned())
        .await?
        .unwrap_or_default();
    Ok(format!(
        "the caller's databricks session ({}), catalog {catalog}, Databricks {version}",
        session.connection.caller.describe()
    ))
}
