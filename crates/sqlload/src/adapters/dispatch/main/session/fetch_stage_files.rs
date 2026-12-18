//! Download the files a `session` source's read unloaded to a Snowflake stage, through the caller's session.

use std::sync::Arc;

use tempfile::TempDir;

use crate::adapters::session::main::_stage_files::stage_files;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Have `session` download every file of stage folder `stage_path` into the local folder `into`, as `GET <stage_path> file://<into>/` does; the blocking call holds `into` until the session returns, after a cancelled read too.
pub async fn fetch_stage_files(
    session: &SessionDestination,
    stage_path: &str,
    into: &Arc<TempDir>,
) -> Result<(), LoaderError> {
    stage_files(session, stage_path.to_owned(), Arc::clone(into)).await
}
