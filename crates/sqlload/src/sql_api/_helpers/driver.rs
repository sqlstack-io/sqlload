//! Statements for a sign-in with no bearer token, such as a password: run in the driver session over query-request, which takes its session token, where the SQL API doesn't.

use serde_json::{Value, json};

use crate::sql_api::_helpers::results::parse_row;
use crate::sql_api::constants::DRIVER_RESULT_FORMAT;
use crate::sql_api::models::{SqlClient, SqlRows};
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::snowflake_session::models::DriverSession;

/// Run `body`, a SQL API request, in the client's driver session: each statement's rows, in order (one for a single statement).
pub(crate) async fn run_in_driver(
    client: &SqlClient,
    body: &Value,
) -> Result<Vec<SqlRows>, ApiError> {
    let driver = client.driver.as_ref().ok_or_else(|| {
        ApiError::Auth(
            "this sign-in has no bearer token for Snowflake's SQL API, and this connection has no driver session to run statements in"
                .to_owned(),
        )
    })?;
    let mut parameters = json!({
        "PYTHON_CONNECTOR_QUERY_RESULT_FORMAT": DRIVER_RESULT_FORMAT,
        "STATEMENT_TIMEOUT_IN_SECONDS": client.timeout_secs,
    });
    if let Some(timezone) = body["parameters"]["TIMEZONE"].as_str() {
        parameters["TIMEZONE"] = json!(timezone);
    }
    if let Some(count) = body["parameters"]["MULTI_STATEMENT_COUNT"]
        .as_str()
        .and_then(|count| count.parse::<u64>().ok())
    {
        parameters["MULTI_STATEMENT_COUNT"] = json!(count);
    }
    let statement = body["statement"].as_str().unwrap_or_default();
    let data = driver.query_with(statement, parameters).await?;
    let Some(ids) = data["resultIds"].as_str().filter(|ids| !ids.is_empty()) else {
        return Ok(vec![rows(driver, &data).await?]);
    };
    let mut results = Vec::new();
    for id in ids.split(',') {
        results.push(rows(driver, &driver.query_result(id).await?).await?);
    }
    Ok(results)
}

/// The columns and rows of one JSON result.
async fn rows(driver: &DriverSession, data: &Value) -> Result<SqlRows, ApiError> {
    let columns = data["rowtype"]
        .as_array()
        .map(|columns| {
            columns
                .iter()
                .map(|column| column["name"].as_str().unwrap_or_default().to_owned())
                .collect()
        })
        .unwrap_or_default();
    let rows = driver
        .result_rows(data)
        .await?
        .iter()
        .map(parse_row)
        .collect();
    Ok(SqlRows { columns, rows })
}
