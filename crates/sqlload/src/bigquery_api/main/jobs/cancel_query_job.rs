//! Cancel a query job no longer wanted.

use crate::bigquery_api::_helpers::jobs::cancel_job;
use crate::bigquery_api::models::BigQueryClient;

/// Ask BigQuery to cancel `job`, which runs at `location`; a cancel that fails only warns, since the job ends at its own timeout anyway.
pub async fn cancel_query_job(client: &BigQueryClient, (job, location): (&str, Option<&str>)) {
    cancel_job(client, (job, location)).await;
}
