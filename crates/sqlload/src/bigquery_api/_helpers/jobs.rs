//! Reading `jobs.query` and `jobs.getQueryResults` answers.

use serde_json::Value;

use crate::bigquery_api::_helpers::requests::{json_with_retries, send};
use crate::bigquery_api::models::BigQueryClient;
use sqlload_auth::http::errors::ApiError;

/// Where a query job stands: still running, or done with a next page of rows or none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum JobState {
    Running(String),
    Done(Option<String>),
}

/// The state of a query answer, by its job id and page token.
pub(crate) fn job_state(response: &Value) -> JobState {
    let id = response["jobReference"]["jobId"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    match response["jobComplete"].as_bool().unwrap_or(false) {
        false => JobState::Running(id),
        true => JobState::Done(response["pageToken"].as_str().map(str::to_owned)),
    }
}

/// The column names of a finished query's schema.
pub(crate) fn column_names(response: &Value) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for field in response["schema"]["fields"]
        .as_array()
        .into_iter()
        .flatten()
    {
        names.push(field["name"].as_str().unwrap_or_default().to_owned());
    }
    names
}

/// The rows of one page (`rows[].f[].v`), every value text or null; a repeated or record value is its JSON text.
pub(crate) fn page_rows(response: &Value) -> Vec<Vec<Option<String>>> {
    let mut rows: Vec<Vec<Option<String>>> = Vec::new();
    for row in response["rows"].as_array().into_iter().flatten() {
        let mut values: Vec<Option<String>> = Vec::new();
        for cell in row["f"].as_array().into_iter().flatten() {
            values.push(match &cell["v"] {
                Value::Null => None,
                Value::String(text) => Some(text.clone()),
                other => Some(other.to_string()),
            });
        }
        rows.push(values);
    }
    rows
}

/// The job's error, when its answer reports one.
pub(crate) fn job_error(response: &Value) -> Result<(), ApiError> {
    let error = &response["errors"][0];
    if error.is_null() {
        return Ok(());
    }
    Err(ApiError::Status {
        status: 400,
        code: error["reason"]
            .as_str()
            .unwrap_or("invalidQuery")
            .to_owned(),
        message: error["message"]
            .as_str()
            .unwrap_or("the query failed")
            .to_owned(),
    })
}

/// Where a job ran: the client's location, else the one BigQuery picked, from the job's `response`; `None` when neither names one.
pub(crate) fn job_location(client: &BigQueryClient, response: &Value) -> Option<String> {
    client.location.clone().or_else(|| {
        response["jobReference"]["location"]
            .as_str()
            .map(str::to_owned)
    })
}

/// Where the job `job_id` runs, from the `message` of BigQuery's error refusing it as a duplicate, which names it `project:location.job_id`; `None` when the message names it otherwise.
pub(crate) fn duplicate_job_location(message: &str, job_id: &str) -> Option<String> {
    let (before, _) = message.split_once(&format!(".{job_id}"))?;
    let location = before.rsplit(':').next()?;
    (!location.is_empty() && !location.contains(char::is_whitespace)).then(|| location.to_owned())
}

/// The `location` query parameter of a request about a job that ran at `location`; none when it is unknown.
pub(crate) fn location_query(location: Option<&str>) -> Vec<(&'static str, &str)> {
    location
        .map(|location| ("location", location))
        .into_iter()
        .collect()
}

/// `jobs.getQueryResults` for `job`, which ran at `location`, waiting up to `wait_ms` on the server (most calls pass [`QUERY_WAIT_MS`](crate::bigquery_api::constants::QUERY_WAIT_MS)), from `page` when given, with at most `rows` rows when given.
pub(crate) async fn query_results(
    client: &BigQueryClient,
    (job, location): (&str, Option<&str>),
    page: Option<&str>,
    (wait_ms, rows): (u64, Option<u64>),
) -> Result<Value, ApiError> {
    let url = format!(
        "{}/projects/{}/queries/{job}",
        client.base_url, client.project
    );
    let wait = wait_ms.to_string();
    let rows = rows.map(|rows| rows.to_string());
    json_with_retries(client, |http| {
        let mut query = location_query(location);
        query.push(("timeoutMs", &wait));
        if let Some(rows) = &rows {
            query.push(("maxResults", rows));
        }
        if let Some(page) = page {
            query.push(("pageToken", page));
        }
        http.get(&url).query(&query)
    })
    .await
}

/// Ask BigQuery to cancel a job, which ran at `location`, this client stopped waiting for; a cancel that fails only warns.
pub(crate) async fn cancel_job(client: &BigQueryClient, (job, location): (&str, Option<&str>)) {
    let url = format!(
        "{}/projects/{}/jobs/{job}/cancel",
        client.base_url, client.project
    );
    let location = location_query(location);
    if let Err(error) = send(client, |http| http.post(&url).query(&location)).await {
        tracing::warn!(%error, job_id = job, "cannot cancel a BigQuery job no longer waited for");
    }
}

/// The result table (`projects/p/datasets/d/tables/t`) of `job`, which ran at `location`, from `jobs.get`.
pub(crate) async fn destination_table(
    client: &BigQueryClient,
    (job, location): (&str, Option<&str>),
) -> Result<String, ApiError> {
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
