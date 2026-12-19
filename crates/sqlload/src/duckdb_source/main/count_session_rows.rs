//! Count a `session` source table's rows that a condition selects.

use crate::adapters::dispatch::main::session::source_text_rows::source_text_rows;
use crate::adapters::session::models::SessionDestination;
use crate::duckdb_source::_helpers::query::count_query;
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::SourceTable;

/// How many rows of `table` (or of its query `sql`) `filter` selects, counted on the caller's `session`.
pub async fn count_session_rows(
    session: &SessionDestination,
    (table, sql): (&SourceTable, Option<&str>),
    filter: &str,
) -> Result<u64, LoaderError> {
    let query = count_query((table, sql), filter);
    let answers = source_text_rows(session, vec![query.clone()])
        .await
        .map_err(|(_, error)| *error)?;
    let count = answers
        .first()
        .and_then(|rows| rows.first())
        .and_then(|row| row.first().cloned().flatten())
        .unwrap_or_default();
    count.parse::<u64>().map_err(|error| {
        LoaderError::Invalid(format!("{query} returned the count {count:?}: {error}"))
    })
}
