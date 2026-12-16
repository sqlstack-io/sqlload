//! Where a Snowflake `external_stage` that names an `s3` connection is checked, written and cleaned up.

use crate::project::models::{LoadMethod, ProjectConfig};
use crate::store_paths::main::connection_store::connection_store;
use crate::store_paths::main::resolve_location::resolve_location;
use crate::store_paths::models::{Location, StoreKind};

/// The stage URL of `load_method` in the bucket of the `s3` connection it names, whose credentials, region and endpoint SQLLoad uses for the stage; `None` when it names no connection or is another method. An error, under `place`, names the setting and the fix.
pub fn snowflake_stage_location(
    project: &ProjectConfig,
    place: &str,
    load_method: &LoadMethod,
) -> Result<Option<Location>, String> {
    let LoadMethod::ExternalStage {
        url,
        connection: Some(bucket),
        ..
    } = load_method
    else {
        return Ok(None);
    };
    if !url.starts_with("s3://") {
        return Err(format!("{place} url {url:?} must be an s3:// URL"));
    }
    let Some(store @ StoreKind::S3 { .. }) =
        project.connections.get(bucket).and_then(connection_store)
    else {
        return Err(format!(
            "{place} connection {bucket:?} must name an s3 connection to the bucket of {url:?}"
        ));
    };
    resolve_location(Some((bucket, &store)), url)
        .map(Some)
        .map_err(|error| format!("{place} url {url:?}: {error}"))
}
