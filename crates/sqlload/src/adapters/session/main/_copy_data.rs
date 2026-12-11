//! Send data as a statement's input on the caller's session.

use crate::adapters::session::_helpers::blocking::on_session;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Run `statement` on the destination's session with `data` as its input.
pub(in crate::adapters) async fn copy_data(
    destination: &SessionDestination,
    statement: String,
    data: Vec<u8>,
) -> Result<(), LoaderError> {
    tracing::debug!(%statement, bytes = data.len(), "sending data on the caller's session");
    on_session(destination, move |session| {
        session.copy_in(&statement, &data)
    })
    .await
}
