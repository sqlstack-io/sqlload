//! Start a query job under a job id the caller chose.

use serde_json::{Value, json};

use crate::bigquery_api::_helpers::jobs::{duplicate_job_location, job_error, job_location};
use crate::bigquery_api::_helpers::requests::json_with_retries;
use crate::bigquery_api::constants::CONFLICT;
use crate::bigquery_api::models::BigQueryClient;
use sqlload_auth::http::errors::ApiError;

/// Start `query` (a `configuration.query` object) as job `job_id`, with `timeout_ms` as its `jobTimeoutMs` when given, and return where it runs. The job id makes a retried request safe: BigQuery refusing it as a duplicate means an earlier attempt started it.
pub async fn start_query_job(
    client: &BigQueryClient,
    job_id: &str,
    (query, timeout_ms): (&Value, Option<u64>),
) -> Result<Option<String>, ApiError> {
    let mut body = json!({
        "configuration": { "query": query },
        "jobReference": { "projectId": client.project, "jobId": job_id },
    });
    if let Some(timeout_ms) = timeout_ms {
        body["configuration"]["jobTimeoutMs"] = Value::from(timeout_ms.to_string());
    }
    if let Some(location) = client.location() {
        body["jobReference"]["location"] = Value::from(location);
    }
    let jobs = format!("{}/projects/{}/jobs", client.base_url, client.project);
    match json_with_retries(client, |http| http.post(&jobs).json(&body)).await {
        Ok(response) => {
            job_error(&response["status"])?;
            Ok(job_location(client, &response))
        }
        Err(error) if error.status() == Some(CONFLICT) => Ok(client
            .location
            .clone()
            .or_else(|| duplicate_job_location(&error.to_string(), job_id))),
        Err(error) => Err(error),
    }
}
