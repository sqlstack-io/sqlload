//! Run a statement that writes rows on the caller's session.

use crate::adapters::session::_helpers::blocking::on_session;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Run `statement` with its query `parameters` on the destination's session, and return the rows it wrote.
pub(in crate::adapters) async fn write_rows(
    destination: &SessionDestination,
    statement: String,
    parameters: Vec<(String, String)>,
) -> Result<u64, LoaderError> {
    tracing::debug!(%statement, "writing rows on the caller's session");
    on_session(destination, move |session| {
        session.write_rows(&statement, &parameters)
    })
    .await
}
