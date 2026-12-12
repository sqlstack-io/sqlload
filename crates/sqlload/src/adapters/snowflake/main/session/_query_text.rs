//! Run a query returning one text value.

use crate::adapters::snowflake::_helpers::session::link::sql_rows;
use crate::adapters::snowflake::models::SnowflakeDestination;
use sqlload_auth::http::errors::ApiError;

/// The first column of the first row, as text; `None` for SQL `NULL` or no rows.
pub(in crate::adapters) async fn query_text(
    destination: &SnowflakeDestination,
    query: &str,
) -> Result<Option<String>, ApiError> {
    let rows = sql_rows(destination, query).await?;
    Ok(rows
        .rows
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next().flatten()))
}
