//! Cancel a started statement.

use crate::databricks_api::_helpers::statements::cancel;
use crate::databricks_api::constants::STATEMENTS_PATH;
use crate::databricks_api::models::DatabricksClient;

/// Ask the warehouse to cancel the statement `id`; a statement that finished meanwhile is not undone, and a cancel that fails only warns.
pub async fn cancel_statement(client: &DatabricksClient, id: &str) {
    cancel(client, &format!("{}{STATEMENTS_PATH}", client.host), id).await;
}
