//! Run a `session` source's query whose result is read by column name on the caller's session.

use crate::adapters::session::main::_query_named::query_named;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;
use crate::sql_api::models::SqlRows;

/// The column names and rows `query` returns on `session`, such as a Snowflake `SHOW TABLES`' or `COPY INTO`'s.
pub async fn source_named_rows(
    session: &SessionDestination,
    query: String,
) -> Result<SqlRows, LoaderError> {
    query_named(session, query).await
}
