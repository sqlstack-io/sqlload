//! Run a query returning one text column.

use crate::adapters::snowflake::_helpers::session::link::sql_rows;
use crate::adapters::snowflake::models::SnowflakeDestination;
use sqlload_auth::http::errors::ApiError;

/// The first column of every row of `query`, as text; SQL `NULL`s are skipped.
pub async fn query_texts(
    destination: &SnowflakeDestination,
    query: &str,
) -> Result<Vec<String>, ApiError> {
    let rows = sql_rows(destination, query).await?;
    Ok(rows
        .rows
        .into_iter()
        .filter_map(|row| row.into_iter().next().flatten())
        .collect())
}
