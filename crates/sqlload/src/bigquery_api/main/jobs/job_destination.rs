//! The table a finished query job wrote its result to.

use crate::bigquery_api::_helpers::jobs::destination_table;
use crate::bigquery_api::models::BigQueryClient;
use sqlload_auth::http::errors::ApiError;

/// The anonymous result table (`projects/p/datasets/d/tables/t`) of the finished `job`, which ran at `location`, for the Storage Read API to read.
pub async fn job_destination(
    client: &BigQueryClient,
    (job, location): (&str, Option<&str>),
) -> Result<String, ApiError> {
    destination_table(client, (job, location)).await
}
