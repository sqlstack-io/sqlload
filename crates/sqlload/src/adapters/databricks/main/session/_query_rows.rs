//! Read a query's rows.

use crate::adapters::databricks::_helpers::session::link::statement_rows;
use crate::adapters::databricks::models::DatabricksDestination;
use sqlload_auth::http::errors::ApiError;

/// The first column of every row `query` returns, NULL included.
pub(in crate::adapters) async fn query_rows(
    destination: &DatabricksDestination,
    query: &str,
) -> Result<Vec<Option<String>>, ApiError> {
    let rows = statement_rows(destination, query).await?;
    Ok(rows
        .rows
        .into_iter()
        .map(|row| row.into_iter().next().flatten())
        .collect())
}
