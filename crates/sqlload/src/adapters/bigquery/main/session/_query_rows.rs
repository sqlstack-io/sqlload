//! Read a query's rows.

use crate::adapters::bigquery::_helpers::session::link::text_rows;
use crate::adapters::bigquery::models::BigQueryDestination;
use sqlload_auth::http::errors::ApiError;

/// The first column of every row `query` returns, NULL included.
pub(in crate::adapters) async fn query_rows(
    destination: &BigQueryDestination,
    query: &str,
) -> Result<Vec<Option<String>>, ApiError> {
    let rows = text_rows(destination, query).await?;
    Ok(rows
        .into_iter()
        .map(|row| row.into_iter().next().flatten())
        .collect())
}
