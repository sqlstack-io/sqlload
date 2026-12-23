//! Run a `session` source's statement on the caller's session.

use crate::adapters::session::main::_execute_statement::execute_statement;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Run `statement` on `session`, in autocommit, such as the `REMOVE` of a Snowflake stage folder a read unloaded into.
pub async fn source_statement(
    session: &SessionDestination,
    statement: String,
) -> Result<(), LoaderError> {
    execute_statement(session, statement, ()).await
}
