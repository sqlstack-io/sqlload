//! Have the caller's session write a query's result as Arrow files.

use std::sync::Arc;

use tempfile::TempDir;

use crate::adapters::session::_helpers::blocking::on_session_holding;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Write `query`'s result into local folder `into` as Arrow IPC files on the destination's session; returns the rows the client says the result holds, if it says. The blocking call holds `into` until it returns, so a read dropped while the session still writes removes the folder only once the session is done with it.
pub(in crate::adapters) async fn query_arrow(
    destination: &SessionDestination,
    query: String,
    into: Arc<TempDir>,
) -> Result<Option<u64>, LoaderError> {
    tracing::debug!(%query, into = %into.path().display(), "reading a query as Arrow through the caller's session");
    let folder = into.path().to_path_buf();
    on_session_holding(destination, into, move |session| {
        session.query_arrow(&query, &folder)
    })
    .await
}
