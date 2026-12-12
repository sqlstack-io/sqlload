//! Remove a folder from the staging volume.

use crate::adapters::databricks::_helpers::session::link::{delete_volume_path, list_volume};
use crate::adapters::databricks::models::DatabricksDestination;
use sqlload_auth::http::errors::ApiError;

/// Delete every file under `folder`, its folders, then `folder` itself; a folder already gone is not an error.
pub(in crate::adapters) async fn remove_folder(
    destination: &DatabricksDestination,
    folder: &str,
) -> Result<(), ApiError> {
    let mut pending: Vec<String> = vec![folder.to_owned()];
    let mut folders: Vec<String> = Vec::new();
    while let Some(next) = pending.pop() {
        for entry in list_volume(destination, &next).await?.unwrap_or_default() {
            match entry.is_directory {
                true => pending.push(entry.path.trim_end_matches('/').to_owned()),
                false => delete_volume_path(destination, &entry.path, false).await?,
            }
        }
        folders.push(next);
    }
    for emptied in folders.iter().rev() {
        delete_volume_path(destination, emptied, true).await?;
    }
    Ok(())
}
