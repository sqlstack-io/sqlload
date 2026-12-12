//! Run SQL statements in order.

use crate::adapters::databricks::_helpers::session::link::statement_rows;
use crate::adapters::databricks::constants::TRANSACTION_STATEMENTS;
use crate::adapters::databricks::models::DatabricksDestination;
use sqlload_auth::http::errors::ApiError;

/// Run `statements` one after another, each committing on its own; a transaction statement is refused, since the Statement Execution API cannot hold one open across requests.
pub(in crate::adapters) async fn run_statements(
    destination: &DatabricksDestination,
    statements: &[String],
) -> Result<(), ApiError> {
    if let Some(statement) = statements.iter().find(|statement| {
        TRANSACTION_STATEMENTS.contains(&statement.trim().to_ascii_uppercase().as_str())
    }) {
        return Err(ApiError::Protocol(format!(
            "{statement} was sent to Databricks, which runs every statement in its own transaction"
        )));
    }
    for statement in statements {
        statement_rows(destination, statement).await?;
    }
    Ok(())
}
