//! Download the files a `session` source's read unloaded to a Snowflake stage, through the caller's session.

use std::path::Path;

use crate::adapters::session::main::_stage_files::stage_files;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Have `session` download every file of stage folder `stage_path` into the local folder `into`, as `GET <stage_path> file://<into>/` does.
pub async fn fetch_stage_files(
    session: &SessionDestination,
    stage_path: &str,
    into: &Path,
) -> Result<(), LoaderError> {
    stage_files(session, stage_path.to_owned(), into.to_path_buf()).await
}
