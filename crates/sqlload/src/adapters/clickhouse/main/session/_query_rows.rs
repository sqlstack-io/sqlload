//! Read a query's rows.

use crate::adapters::clickhouse::_helpers::session::link::text_query;
use crate::adapters::clickhouse::models::ClickHouseDestination;
use sqlload_auth::http::errors::ApiError;

/// Every row `query` returns, each value as text (`None` for NULL).
pub(in crate::adapters) async fn query_rows(
    destination: &ClickHouseDestination,
    query: &str,
) -> Result<Vec<Vec<Option<String>>>, ApiError> {
    text_query(destination, query).await
}
