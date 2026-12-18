//! Run a query into its anonymous result table, for the Storage Read API to read.

use serde_json::{Value, json};

use crate::bigquery_api::_helpers::jobs::{
    JobState, cancel_job, job_error, job_location, job_state, location_query,
};
use crate::bigquery_api::_helpers::requests::json_with_retries;
use crate::bigquery_api::constants::QUERY_WAIT_MS;
use crate::bigquery_api::models::BigQueryClient;
use sqlload_auth::http::errors::ApiError;

/// Run `statement` in the client's project and location (BigQuery's pick when it has none) without reading its rows, and return the result table it wrote (`projects/p/datasets/d/tables/t`, kept about a day). A job whose polling fails is cancelled; the request carries a `requestId`, so a retried request never runs it twice.
pub async fn query_destination(
    client: &BigQueryClient,
    statement: &str,
) -> Result<String, ApiError> {
    let mut body = json!({
        "query": statement,
        "useLegacySql": false,
        "timeoutMs": QUERY_WAIT_MS,
        "maxResults": 0,
        "requestId": uuid::Uuid::new_v4().to_string(),
    });
    if let Some(location) = client.location() {
        body["location"] = Value::from(location);
    }
    let queries = format!("{}/projects/{}/queries", client.base_url, client.project);
    let mut response: Value =
        json_with_retries(client, |http| http.post(&queries).json(&body)).await?;
    job_error(&response)?;
    let job = response["jobReference"]["jobId"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let location = job_location(client, &response);
    let location = location.as_deref();
    let results = format!("{queries}/{job}");
    let wait = QUERY_WAIT_MS.to_string();
    while matches!(job_state(&response), JobState::Running(_)) {
        let polled = json_with_retries(client, |http| {
            let mut query = location_query(location);
            query.extend([("timeoutMs", wait.as_str()), ("maxResults", "0")]);
            http.get(&results).query(&query)
        })
        .await;
        response = match polled {
            Ok(polled) => polled,
            Err(error) => {
                cancel_job(client, (&job, location)).await;
                return Err(error);
            }
        };
        job_error(&response)?;
    }
    let url = format!("{}/projects/{}/jobs/{job}", client.base_url, client.project);
    let found = json_with_retries(client, |http| {
        http.get(&url).query(&location_query(location))
    })
    .await?;
    job_error(&found["status"])?;
    let table = &found["configuration"]["query"]["destinationTable"];
    match (
        table["projectId"].as_str(),
        table["datasetId"].as_str(),
        table["tableId"].as_str(),
    ) {
        (Some(project), Some(dataset), Some(name)) => Ok(format!(
            "projects/{project}/datasets/{dataset}/tables/{name}"
        )),
        _ => Err(ApiError::Protocol(format!(
            "query job {job} reported no result table"
        ))),
    }
}
