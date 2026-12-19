//! Open a caller's session a `session` source reads through.

use crate::adapters::dispatch::main::session::_source_refused::source_refused;
use crate::adapters::session::main::_connect_session::connect_session;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;
use crate::project::models::{ConnectionConfig, ProjectConfig};

/// A session of its own on `project`'s connection `name`, which the caller attaches, for a `session` source: SQLLoad signs in to nothing and only asks the caller's connection for a session, which opens now so one that can't be reached fails before anything reads. A connection the caller doesn't attach, a session on a warehouse SQLLoad can't read yet, and a Snowflake session without `stage_files` are refused, naming the kind or the call.
pub async fn open_source_session(
    project: &ProjectConfig,
    name: &str,
) -> Result<SessionDestination, LoaderError> {
    let Some(ConnectionConfig::Session(session)) = project.connections.get(name) else {
        return Err(LoaderError::Invalid(format!(
            "connection {name:?} is not a connection the caller attaches as a session, which a session source reads through"
        )));
    };
    if let Some(refused) = source_refused(session) {
        return Err(LoaderError::Invalid(refused));
    }
    connect_session(session, None).await
}
