//! Statements for a sign-in with no bearer token, such as a password: run in the driver session over query-request, which takes its session token, where the SQL API doesn't.

use serde_json::{Value, json};

use crate::sql_api::_helpers::results::parse_row;
use crate::sql_api::constants::{DRIVER_RESULT_FORMAT, DRIVER_TRUE};
use crate::sql_api::models::{SqlClient, SqlRows};
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::snowflake_session::models::DriverSession;

/// Run `statements` in order in the client's driver session, one request each, since Snowflake refuses several statements in one request from it, and with no other statement of the session between them: what each returned. Stops at the first failure.
pub(crate) async fn run_in_driver(
    client: &SqlClient,
    statements: &[String],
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
    if client.utc_sessions {
        parameters["TIMEZONE"] = json!("UTC");
    }
    let answers = match statements {
        [statement] => vec![driver.query_with(statement, parameters).await?],
        _ => driver.query_script(statements, parameters).await?,
    };
    let mut results = Vec::with_capacity(answers.len());
    for data in &answers {
        results.push(rows(driver, data).await?);
    }
    Ok(results)
}

/// The columns and rows of one JSON result, booleans written `true` and `false` as the SQL API writes them.
async fn rows(driver: &DriverSession, data: &Value) -> Result<SqlRows, ApiError> {
    let types: Vec<&Value> = data["rowtype"]
        .as_array()
        .map(|columns| columns.iter().collect())
        .unwrap_or_default();
    let columns: Vec<String> = types
        .iter()
        .map(|column| column["name"].as_str().unwrap_or_default().to_owned())
        .collect();
    let boolean: Vec<bool> = types
        .iter()
        .map(|column| {
            column["type"]
                .as_str()
                .is_some_and(|kind| kind.eq_ignore_ascii_case("boolean"))
        })
        .collect();
    let rows: Vec<Vec<Option<String>>> = driver
        .result_rows(data)
        .await?
        .iter()
        .map(|row| {
            let mut cells = parse_row(row);
            for (cell, boolean) in cells.iter_mut().zip(&boolean) {
                if let (true, Some(text)) = (boolean, cell.as_mut()) {
                    *text = (text.as_str() == DRIVER_TRUE || text.eq_ignore_ascii_case("true"))
                        .to_string();
                }
            }
            cells
        })
        .collect();
    Ok(SqlRows { columns, rows })
}
