//! Have the caller's session write a `session` source's read as Arrow files on this machine.

use std::sync::Arc;

use tempfile::TempDir;

use crate::adapters::session::main::_query_arrow::query_arrow;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Have `session` run `query` with its client's bulk Arrow read and write the result as Arrow IPC files into the local folder `into`, which the call holds until the session returns, after a cancelled read too; returns the rows the client says the result holds, if it says.
pub async fn query_arrow_files(
    session: &SessionDestination,
    query: String,
    into: Arc<TempDir>,
) -> Result<Option<u64>, LoaderError> {
    query_arrow(session, query, into).await
}
