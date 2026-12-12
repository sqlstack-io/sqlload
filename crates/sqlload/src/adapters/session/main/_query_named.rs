//! Read a query's rows with its column names on the caller's session.

use crate::adapters::session::_helpers::blocking::on_session;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;
use crate::sql_api::models::SqlRows;

/// The column names and rows `query` returns on the destination's session.
pub(in crate::adapters) async fn query_named(
    destination: &SessionDestination,
    query: String,
) -> Result<SqlRows, LoaderError> {
    tracing::debug!(%query, "querying the caller's session");
    on_session(destination, move |session| session.query_named(&query)).await
}
