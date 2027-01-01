//! Ask once whether a query job has finished.

use crate::bigquery_api::_helpers::jobs::{job_error, job_state, JobState, query_results};
use crate::bigquery_api::models::BigQueryClient;
use sqlload_auth::http::errors::ApiError;

/// Whether `job`, which runs at `location`, has finished, after BigQuery waits up to `wait_ms` for it; reads no rows. A job that failed or was cancelled is its error.
pub async fn poll_query_job(
    client: &BigQueryClient,
    (job, location): (&str, Option<&str>),
    wait_ms: u64,
) -> Result<bool, ApiError> {
    let response = query_results(client, (job, location), None, (wait_ms, Some(0))).await?;
    job_error(&response)?;
    Ok(matches!(job_state(&response), JobState::Done(_)))
}
