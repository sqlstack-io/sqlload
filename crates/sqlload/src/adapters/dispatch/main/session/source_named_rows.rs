//! Run a `session` source's query whose result is read by column name on the caller's session.

use crate::adapters::session::main::_query_named::query_named;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;
use crate::sql_api::models::SqlRows;

/// The column names and rows `query` returns on `session`, such as a Snowflake `SHOW TABLES`' or `COPY INTO`'s; the blocking call holds `held` until the session returns, after a cancelled read too.
pub async fn source_named_rows(
    session: &SessionDestination,
    query: String,
    held: impl Send + 'static,
) -> Result<SqlRows, LoaderError> {
    query_named(session, query, held).await
}
