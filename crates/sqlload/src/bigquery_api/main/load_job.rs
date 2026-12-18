//! Run a load job, with or without its file.

use serde_json::Value;

use crate::bigquery_api::_helpers::jobs::{duplicate_job_location, job_location, location_query};
use crate::bigquery_api::_helpers::requests::{json_with_retries, send};
use crate::bigquery_api::constants::{CONFLICT, JOB_POLL_FIRST, JOB_POLL_MAX};
use crate::bigquery_api::models::BigQueryClient;
use sqlload_auth::http::errors::ApiError;

/// Run the load job `job` (a `jobs.insert` body naming its own `jobId`) in the client's project and wait until it is done; returns its final resource, whose `status.errorResult` says whether it loaded. With `file`, the file is sent along with the job in a resumable upload, so no bucket is needed; without, the job reads the `sourceUris` or runs the query it names, and its start is retried on a transport failure, a 429 or a 5xx. A job id already taken (as by a retried start that reached BigQuery) is not run again: that job is waited on instead, at the location BigQuery's refusal names when the client and the job name none.
pub async fn load_job(
    client: &BigQueryClient,
    job: &Value,
    file: Option<bytes::Bytes>,
) -> Result<Value, ApiError> {
    let job_id = job["jobReference"]["jobId"].as_str().unwrap_or_default();
    let started: Result<Value, ApiError> = match file {
        None => {
            let url = format!("{}/projects/{}/jobs", client.base_url, client.project);
            json_with_retries(client, |http| http.post(&url).json(job)).await
        }
        Some(file) => match upload(client, job, file).await {
            Ok(response) => response.json().await.map_err(ApiError::from),
            Err(error) => Err(error),
        },
    };
    let mut resource: Value = match started {
        Ok(resource) => resource,
        Err(error) if error.status() == Some(CONFLICT) => {
            let location = job_location(client, job)
                .or_else(|| duplicate_job_location(&error.to_string(), job_id));
            job_resource(client, job_id, location.as_deref()).await?
        }
        Err(error) => return Err(error),
    };
    let mut wait = JOB_POLL_FIRST;
    while resource["status"]["state"].as_str() != Some("DONE") {
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(JOB_POLL_MAX);
        let location = job_location(client, &resource);
        resource = job_resource(client, job_id, location.as_deref()).await?;
    }
    Ok(resource)
}

/// Start the job with a resumable upload session, then send the whole file to it.
async fn upload(
    client: &BigQueryClient,
    job: &Value,
    file: bytes::Bytes,
) -> Result<reqwest::Response, ApiError> {
    let root = match client.base_url.rsplit_once("/bigquery/v2") {
        Some((host, rest)) => format!("{host}/upload/bigquery/v2{rest}"),
        None => format!("{}/upload", client.base_url),
    };
    let url = format!(
        "{root}/projects/{}/jobs?uploadType=resumable",
        client.project
    );
    let length = file.len().to_string();
    let started = send(client, |http| {
        http.post(&url)
            .header("X-Upload-Content-Type", "application/octet-stream")
            .header("X-Upload-Content-Length", &length)
            .json(job)
    })
    .await?;
    let session = match started
        .headers()
        .get(reqwest::header::LOCATION)
        .map(reqwest::header::HeaderValue::to_str)
    {
        Some(Ok(session)) => session.to_owned(),
        Some(Err(_)) | None => {
            return Err(ApiError::Protocol(
                "the upload session has no Location".to_owned(),
            ));
        }
    };
    send(client, |http| {
        http.put(&session)
            .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
            .body(file.clone())
    })
    .await
}

/// The job's resource, at the `location` it ran in (none when unknown), retried on throttling and server errors.
async fn job_resource(
    client: &BigQueryClient,
    job_id: &str,
    location: Option<&str>,
) -> Result<Value, ApiError> {
    let url = format!(
        "{}/projects/{}/jobs/{job_id}",
        client.base_url, client.project
    );
    json_with_retries(client, |http| {
        http.get(&url).query(&location_query(location))
    })
    .await
}
