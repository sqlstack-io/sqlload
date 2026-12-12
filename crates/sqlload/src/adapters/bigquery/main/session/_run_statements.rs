//! Run SQL statements in order.

use crate::adapters::bigquery::_helpers::session::link::run_statement;
use crate::adapters::bigquery::constants::TRANSACTION_STATEMENTS;
use crate::adapters::bigquery::models::BigQueryDestination;
use sqlload_auth::http::errors::ApiError;

/// Run `statements` one after another, each its own query job committing on its own; a transaction statement is refused, since separate jobs cannot hold one open.
pub(in crate::adapters) async fn run_statements(
    destination: &BigQueryDestination,
    statements: &[String],
) -> Result<(), ApiError> {
    if let Some(statement) = statements.iter().find(|statement| {
        TRANSACTION_STATEMENTS.contains(&statement.trim().to_ascii_uppercase().as_str())
    }) {
        return Err(ApiError::Protocol(format!(
            "{statement} was sent to BigQuery, which runs every statement as its own job"
        )));
    }
    for statement in statements {
        run_statement(destination, statement).await?;
    }
    Ok(())
}
