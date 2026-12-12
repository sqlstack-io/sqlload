//! The staging volume a caller's Databricks session names.

use crate::adapters::session::_helpers::options::{parsed, refused};
use crate::adapters::session::models::{DatabricksSessionOptions, SessionConnection};
use crate::loader::errors::LoaderError;

/// The volume (`CATALOG.SCHEMA.VOLUME`) `connection`'s options name; refused without one, as files stage in a volume, as through SQLLoad's own connection.
pub(in crate::adapters) fn session_volume(
    connection: &SessionConnection,
) -> Result<String, LoaderError> {
    let options: DatabricksSessionOptions = parsed(connection)?;
    options.volume.ok_or_else(|| {
        refused(
            connection,
            "volume is required: files stage in a volume, as through SQLLoad's own connection",
        )
    })
}
