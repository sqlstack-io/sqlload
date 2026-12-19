//! Run one statement on the caller's session, holding a value until it returns.

use crate::adapters::session::_helpers::blocking::on_session;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Run `statement` on the destination's session, in autocommit; the blocking call holds `held` and drops it only once the statement returns, so it outlives a caller that stops waiting, such as a temporary folder the statement writes into.
pub(in crate::adapters) async fn execute_holding(
    destination: &SessionDestination,
    statement: String,
    held: impl Send + 'static,
) -> Result<(), LoaderError> {
    tracing::debug!(%statement, "running on the caller's session");
    on_session(destination, move |session| {
        let ran = session.execute(&statement);
        drop(held);
        ran
    })
    .await
}
