//! Databricks' own destination through a caller's session.

use std::sync::Arc;

use crate::adapters::databricks::_helpers::stage::folders::volume_path;
use crate::adapters::databricks::models::{DatabricksDestination, DatabricksLink};
use crate::adapters::session::main::_session_volume::session_volume;
use crate::adapters::session::models::{Primitive, SessionDestination};
use crate::loader::errors::LoaderError;

/// The destination through the caller's `session`, staging files in the volume its options name, in the session's database (its catalog); refused without a volume, a catalog, or the primitives the volume and `COPY INTO` need.
pub(in crate::adapters) fn connect_caller(
    session: SessionDestination,
) -> Result<DatabricksDestination, LoaderError> {
    let connection = &session.connection;
    let volume = session_volume(connection)?;
    let refused = |reason: &str| {
        LoaderError::Invalid(format!(
            "a caller's databricks session cannot load: {reason}"
        ))
    };
    let catalog = session
        .database
        .clone()
        .ok_or_else(|| refused("it names no database, the catalog tables load into"))?;
    let supported = connection.caller.supports(Primitive::NamedRows)
        && connection.caller.supports(Primitive::VolumeFiles);
    supported.then_some(()).ok_or_else(|| {
        refused("it must implement query_named and run PUT and REMOVE of volume files")
    })?;
    Ok(DatabricksDestination {
        catalog,
        volume: volume_path(&volume),
        ddl: session.ddl.clone(),
        external_locations: Arc::default(),
        link: DatabricksLink::Caller(Box::new(session)),
    })
}
