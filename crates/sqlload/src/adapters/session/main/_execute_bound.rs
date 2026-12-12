//! Run a statement with bound parameters on the caller's session.

use crate::adapters::session::_helpers::blocking::on_session;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Run `statement` with `parameters` bound to its `?` placeholders in order; the parameters are never logged.
pub(in crate::adapters) async fn execute_bound(
    destination: &SessionDestination,
    statement: String,
    parameters: Vec<String>,
) -> Result<(), LoaderError> {
    tracing::debug!(%statement, "running a bound statement on the caller's session");
    on_session(destination, move |session| {
        session.execute_bound(&statement, &parameters)
    })
    .await
}
