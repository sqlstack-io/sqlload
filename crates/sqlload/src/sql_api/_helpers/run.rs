use serde_json::Value;

use crate::sql_api::_helpers::driver::run_in_driver;
use crate::sql_api::_helpers::requests::{collect_partitions, request};
use crate::sql_api::constants::{ASYNC_ACCEPTED, POLL_INTERVAL};
use crate::sql_api::models::{SqlClient, SqlRows};
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::http::main::check_response::check_response;

/// Run `body` and wait for its result.
pub(crate) async fn run_body(client: &SqlClient, body: Value) -> Result<SqlRows, ApiError> {
    if !client.auth.has_bearer() {
        return Ok(run_in_driver(client, &body)
            .await?
            .pop()
            .unwrap_or_default());
    }
    let value = run_to_end(client, body).await?;
    let handle = value["statementHandle"].as_str().unwrap_or_default();
    collect_partitions(client, &value, handle).await
}

/// Run `body` (several statements) and wait for it; each statement's rows, in order.
pub(crate) async fn run_script(client: &SqlClient, body: Value) -> Result<Vec<SqlRows>, ApiError> {
    if !client.auth.has_bearer() {
        return run_in_driver(client, &body).await;
    }
    let value = run_to_end(client, body).await?;
    let listed = value["statementHandles"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let handles: Vec<String> = listed
        .iter()
        .filter_map(|handle| handle.as_str().map(str::to_owned))
        .collect();
    let mut results: Vec<SqlRows> = Vec::with_capacity(handles.len());
    for handle in handles {
        let path = format!("/api/v2/statements/{handle}");
        let response = check_response(
            request(client, reqwest::Method::GET, &path)
                .await?
                .send()
                .await?,
        )
        .await?;
        let page: Value = response.json().await?;
        results.push(collect_partitions(client, &page, &handle).await?);
    }
    Ok(results)
}

/// The final response to `body`, polling while it runs.
async fn run_to_end(client: &SqlClient, body: Value) -> Result<Value, ApiError> {
    let sent = request(client, reqwest::Method::POST, "/api/v2/statements")
        .await?
        .json(&body)
        .send()
        .await?;
    let mut response = check_response(sent).await?;
    loop {
        let status = response.status().as_u16();
        let value: Value = response.json().await?;
        let handle = value["statementHandle"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        if status != ASYNC_ACCEPTED {
            return Ok(value);
        }
        tokio::time::sleep(POLL_INTERVAL).await;
        let path = format!("/api/v2/statements/{handle}");
        response = check_response(
            request(client, reqwest::Method::GET, &path)
                .await?
                .send()
                .await?,
        )
        .await?;
    }
}
