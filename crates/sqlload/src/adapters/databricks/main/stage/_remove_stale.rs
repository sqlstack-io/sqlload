//! Remove the load folders failed runs left in the staging volume.

use crate::adapters::databricks::_helpers::session::link::{
    delete_volume_path, list_volume, removes_folders,
};
use crate::adapters::databricks::_helpers::stage::folders::stale_removals;
use crate::adapters::databricks::constants::{STAGE_FOLDER, STALE_STAGE_HOURS};
use crate::adapters::databricks::models::{DatabricksDestination, ListedLoad};
use crate::databricks_api::constants::CONFLICT;
use sqlload_auth::clock::main::now_ms::now_ms;
use sqlload_auth::http::errors::ApiError;

/// Remove the files of load folders in `<volume>/sqlload` whose files are all over a day old, then those folders and empty ones while they stay empty; how many load folders went (none through a caller's session without `remove_volume_directory`, which removes files only, so its emptied folders stay). A folder another load writes into meanwhile is kept; a load folder that cannot be listed is kept, and a removal that fails only warns.
pub(in crate::adapters) async fn remove_stale(
    destination: &DatabricksDestination,
) -> Result<usize, ApiError> {
    let root = format!("{}/{STAGE_FOLDER}", destination.volume);
    let Some(loads) = list_volume(destination, &root).await? else {
        return Ok(0);
    };
    let mut listed: Vec<ListedLoad> = Vec::new();
    for load in loads.into_iter().filter(|load| load.is_directory) {
        match list_load(destination, &load.path).await {
            Ok(found) => listed.push(found),
            Err(error) => {
                tracing::warn!(%error, folder = %load.path, "cannot list a staged load folder; kept")
            }
        }
    }
    let removals = stale_removals(&listed, now_ms() - STALE_STAGE_HOURS * 3_600_000);
    for file in &removals.files {
        if let Err(error) = delete_volume_path(destination, file, false).await {
            tracing::warn!(%error, file, "cannot remove a stale staged file");
        }
    }
    let loads: Vec<&str> = listed
        .iter()
        .map(|load| load.folder.trim_end_matches('/'))
        .collect();
    let removes_folders = removes_folders(destination);
    let mut removed = 0;
    for folder in &removals.folders {
        let deleted = delete_volume_path(destination, folder, true).await;
        match (deleted, loads.contains(&folder.as_str())) {
            (Ok(()), true) if removes_folders => removed += 1,
            (Ok(()), _) => {}
            (Err(error), _) if error.status() == Some(CONFLICT) => {
                tracing::debug!(%error, folder, "a staged folder is not empty; kept")
            }
            (Err(error), _) => {
                tracing::warn!(%error, folder, "cannot remove a staged folder; kept")
            }
        }
    }
    Ok(removed)
}

/// One load folder with its batch folders and every file under them; a listing that fails keeps the whole load, so no file is judged on a partial listing.
async fn list_load(
    destination: &DatabricksDestination,
    folder: &str,
) -> Result<ListedLoad, ApiError> {
    let mut found = ListedLoad {
        folder: folder.to_owned(),
        ..ListedLoad::default()
    };
    for entry in list_volume(destination, folder).await?.unwrap_or_default() {
        match entry.is_directory {
            true => {
                let files = list_volume(destination, &entry.path)
                    .await?
                    .unwrap_or_default();
                found
                    .files
                    .extend(files.into_iter().filter(|file| !file.is_directory));
                found.batches.push(entry.path);
            }
            false => found.files.push(entry),
        }
    }
    Ok(found)
}
