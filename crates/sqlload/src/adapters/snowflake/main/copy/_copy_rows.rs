//! Run a `COPY` statement and count what it loaded.

use crate::adapters::snowflake::_helpers::write::rows_loaded::rows_loaded;
use crate::adapters::snowflake::models::SnowflakeDestination;
use crate::sql_api::main::execute_sql::execute_sql;
use sqlload_auth::http::errors::ApiError;

/// Run `statement` (a `COPY INTO`) and return the rows it loaded.
pub(in crate::adapters) async fn copy_rows(
    destination: &SnowflakeDestination,
    statement: &str,
) -> Result<u64, ApiError> {
    rows_loaded(&execute_sql(&destination.sql, statement).await?)
}
