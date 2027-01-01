//! Start one statement without waiting for it.

use serde_json::Value;

use crate::databricks_api::_helpers::requests::send;
use crate::databricks_api::constants::STATEMENTS_PATH;
use crate::databricks_api::models::DatabricksClient;
use sqlload_auth::http::errors::ApiError;

/// Send the Statement Execution request `body` once, not retried, and return the response as the warehouse sent it: its `statement_id`, its `status` (`state`, and `error` with `error_code` and `sql_state` when it failed), and, once done, its `manifest` and `result`. The caller polls it with [`poll_statement`](crate::databricks_api::main::poll_statement::poll_statement).
pub async fn start_statement(client: &DatabricksClient, body: &Value) -> Result<Value, ApiError> {
    let url = format!("{}{STATEMENTS_PATH}", client.host);
    Ok(send(client, |http| http.post(&url).json(body))
        .await?
        .json()
        .await?)
}
