//! List a project's datasets.

use crate::bigquery_api::main::catalog::list_dataset_locations::list_dataset_locations;
use crate::bigquery_api::models::BigQueryClient;
use sqlload_auth::http::errors::ApiError;

/// The names of `project`'s datasets (`datasets.list`, metadata only).
pub async fn list_datasets(
    client: &BigQueryClient,
    project: &str,
) -> Result<Vec<String>, ApiError> {
    Ok(list_dataset_locations(client, project)
        .await?
        .into_iter()
        .map(|(name, _)| name)
        .collect())
}
