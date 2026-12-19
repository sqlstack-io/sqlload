//! Check that a condition runs on a `session` source table, without running it, on the caller's BigQuery session.

use crate::adapters::session::models::SessionDestination;
use crate::bigquery_source::_helpers::caller::{dry_run, session_project};
use crate::bigquery_source::_helpers::query::count_query;
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::SourceTable;

/// Whether counting the rows of `table` (or of its query `sql`) that `filter` selects would run, from a dry run on the caller's `session` (`bigquery_job`), as a `bigquery` source checks it: nothing is read or billed.
pub async fn dry_count_session(
    session: &SessionDestination,
    (table, sql): (&SourceTable, Option<&str>),
    filter: &str,
) -> Result<(), LoaderError> {
    let query = count_query(&session_project(session).await?, (table, sql), filter);
    dry_run(session, &query).await.map(|_| ())
}
