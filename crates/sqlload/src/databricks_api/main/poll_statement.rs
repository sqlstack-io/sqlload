//! Read a started statement's state once.

use serde_json::Value;

use crate::databricks_api::_helpers::requests::json_with_retries;
use crate::databricks_api::constants::STATEMENTS_PATH;
use crate::databricks_api::models::DatabricksClient;
use sqlload_auth::http::errors::ApiError;

/// The statement `id`'s response as the warehouse sends it now, in the shape [`start_statement`](crate::databricks_api::main::start_statement::start_statement) returns; the read is retried, the statement is left running.
pub async fn poll_statement(client: &DatabricksClient, id: &str) -> Result<Value, ApiError> {
    json_with_retries(client, &format!("{}{STATEMENTS_PATH}/{id}", client.host)).await
}
