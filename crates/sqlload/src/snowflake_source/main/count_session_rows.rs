//! Count a `session` source table's rows that a condition selects, on the caller's Snowflake session.

use crate::adapters::dispatch::main::session::source_database::source_database;
use crate::adapters::dispatch::main::session::source_text_rows::source_text_rows;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::SourceTable;
use crate::snowflake_source::_helpers::unload_query::count_query;

/// How many rows of `table` (in the connection's `database` when set) or of its query `sql` `filter` selects, counted by Snowflake on the caller's `session`.
pub async fn count_session_rows(
    session: &SessionDestination,
    (table, sql): (&SourceTable, Option<&str>),
    filter: &str,
) -> Result<u64, LoaderError> {
    let query = count_query(source_database(session).as_deref(), (table, sql), filter);
    let answers = source_text_rows(session, vec![query.clone()])
        .await
        .map_err(|(_, error)| *error)?;
    let count = answers
        .first()
        .and_then(|rows| rows.first())
        .and_then(|row| row.first().cloned().flatten())
        .ok_or_else(|| LoaderError::Invalid(format!("{query} returned no count")))?;
    count.parse::<u64>().map_err(|error| {
        LoaderError::Invalid(format!("{query} returned the count {count:?}: {error}"))
    })
}
