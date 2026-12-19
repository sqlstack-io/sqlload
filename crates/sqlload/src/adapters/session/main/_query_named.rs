//! Read a query's rows with its column names on the caller's session.

use crate::adapters::session::_helpers::blocking::on_session_holding;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;
use crate::sql_api::models::SqlRows;

/// The column names and rows `query` returns on the destination's session; the blocking call holds `held` and drops it only once the query returns, so it outlives a caller that stops waiting.
pub(in crate::adapters) async fn query_named(
    destination: &SessionDestination,
    query: String,
    held: impl Send + 'static,
) -> Result<SqlRows, LoaderError> {
    tracing::debug!(%query, "querying the caller's session");
    on_session_holding(destination, held, move |session| {
        session.query_named(&query)
    })
    .await
}
