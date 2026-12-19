//! Have the caller's session download a Snowflake stage folder's files.

use std::sync::Arc;

use tempfile::TempDir;

use crate::adapters::session::_helpers::blocking::on_session_holding;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Download every file of stage folder `stage_path` into local folder `into` on the destination's session. The blocking call holds `into` and `held` until it returns, so a read dropped mid-download removes the folder only once the session is done writing into it.
pub(in crate::adapters) async fn stage_files(
    destination: &SessionDestination,
    stage_path: String,
    (into, held): (Arc<TempDir>, impl Send + 'static),
) -> Result<(), LoaderError> {
    tracing::debug!(%stage_path, into = %into.path().display(), "downloading a stage folder through the caller's session");
    let folder = into.path().to_path_buf();
    on_session_holding(destination, (into, held), move |session| {
        session.stage_files(&stage_path, &folder)
    })
    .await
}
