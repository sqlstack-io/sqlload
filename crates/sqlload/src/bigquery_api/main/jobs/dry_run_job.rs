//! Check a query with a dry run, which reads and bills nothing.

use serde_json::{Value, json};

use crate::bigquery_api::_helpers::jobs::job_error;
use crate::bigquery_api::_helpers::requests::json_with_retries;
use crate::bigquery_api::models::BigQueryClient;
use sqlload_auth::http::errors::ApiError;

/// The job resource a dry run of `query` (a `configuration.query` object) answers with, in the client's project and location: its `statistics.query` holds the `statementType` and the result's schema `fields`.
pub async fn dry_run_job(client: &BigQueryClient, query: &Value) -> Result<Value, ApiError> {
    let mut body = json!({
        "configuration": { "dryRun": true, "query": query },
        "jobReference": { "projectId": client.project },
    });
    if let Some(location) = client.location() {
        body["jobReference"]["location"] = Value::from(location);
    }
    let jobs = format!("{}/projects/{}/jobs", client.base_url, client.project);
    let response = json_with_retries(client, |http| http.post(&jobs).json(&body)).await?;
    job_error(&response["status"])?;
    Ok(response)
}
