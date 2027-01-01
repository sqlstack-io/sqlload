//! List a project's datasets with their locations.

use crate::bigquery_api::_helpers::pages::every_page;
use crate::bigquery_api::models::BigQueryClient;
use sqlload_auth::http::errors::ApiError;

/// The names of `project`'s datasets, each with the location BigQuery keeps it in when the listing names one (`datasets.list`, metadata only).
pub async fn list_dataset_locations(
    client: &BigQueryClient,
    project: &str,
) -> Result<Vec<(String, Option<String>)>, ApiError> {
    let url = format!("{}/projects/{project}/datasets", client.base_url);
    let listed = every_page(client, &url, "datasets").await?;
    Ok(listed
        .iter()
        .filter_map(|dataset| {
            Some((
                dataset["datasetReference"]["datasetId"]
                    .as_str()?
                    .to_owned(),
                dataset["location"].as_str().map(str::to_owned),
            ))
        })
        .collect())
}
