//! Count a `session` source table's rows that a condition selects, on the caller's Databricks session.

use crate::adapters::session::models::SessionDestination;
use crate::databricks_source::_helpers::caller::{first_text, session_catalog_name};
use crate::databricks_source::_helpers::query::count_query;
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::SourceTable;

/// How many rows of `table` (or of its query `sql`) `filter` selects, counted by Databricks on the caller's `session`.
pub async fn count_session_rows(
    session: &SessionDestination,
    (table, sql): (&SourceTable, Option<&str>),
    filter: &str,
) -> Result<u64, LoaderError> {
    let query = count_query(&session_catalog_name(session).await?, (table, sql), filter);
    let count = first_text(session, query.clone())
        .await?
        .ok_or_else(|| LoaderError::Invalid(format!("{query} returned no count")))?;
    count.parse::<u64>().map_err(|error| {
        LoaderError::Invalid(format!("{query} returned the count {count:?}: {error}"))
    })
}
