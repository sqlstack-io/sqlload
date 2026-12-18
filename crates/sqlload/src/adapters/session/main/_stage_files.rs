//! Have the caller's session download a Snowflake stage folder's files.

use std::path::PathBuf;

use crate::adapters::session::_helpers::blocking::on_session;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Download every file of stage folder `stage_path` into local folder `into` on the destination's session.
pub(in crate::adapters) async fn stage_files(
    destination: &SessionDestination,
    stage_path: String,
    into: PathBuf,
) -> Result<(), LoaderError> {
    tracing::debug!(%stage_path, into = %into.display(), "downloading a stage folder through the caller's session");
    on_session(destination, move |session| {
        session.stage_files(&stage_path, &into)
    })
    .await
}
