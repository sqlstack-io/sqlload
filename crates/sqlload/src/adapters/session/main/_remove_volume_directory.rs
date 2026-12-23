//! Have the caller's session remove an emptied Databricks volume folder.

use crate::adapters::session::_helpers::blocking::on_session;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Remove the empty volume folder `path` on the destination's session.
pub(in crate::adapters) async fn remove_volume_directory(
    destination: &SessionDestination,
    path: String,
) -> Result<(), LoaderError> {
    tracing::debug!(%path, "removing a volume folder through the caller's session");
    on_session(destination, move |session| {
        session.remove_volume_directory(&path)
    })
    .await
}
