//! Count a `session` source table's rows that a condition selects, as the source of its session's warehouse counts them.

use crate::adapters::session::models::SessionDestination;
use crate::bigquery_source::constants::BIGQUERY_SOURCE;
use crate::databricks_source::constants::DATABRICKS_SOURCE;
use crate::loader::constants::SNOWFLAKE_SOURCE;
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::SourceTable;

/// How many rows of `table` (or of its query `sql`) `filter` selects, counted on the caller's `session`.
pub async fn count_session_rows(
    session: &SessionDestination,
    (table, sql): (&SourceTable, Option<&str>),
    filter: &str,
) -> Result<u64, LoaderError> {
    match session.connection.kind() {
        SNOWFLAKE_SOURCE => {
            crate::snowflake_source::main::count_session_rows::count_session_rows(
                session,
                (table, sql),
                filter,
            )
            .await
        }
        BIGQUERY_SOURCE => {
            crate::bigquery_source::main::count_session_rows::count_session_rows(
                session,
                (table, sql),
                filter,
            )
            .await
        }
        DATABRICKS_SOURCE => {
            crate::databricks_source::main::count_session_rows::count_session_rows(
                session,
                (table, sql),
                filter,
            )
            .await
        }
        _ => {
            crate::duckdb_source::main::count_session_rows::count_session_rows(
                session,
                (table, sql),
                filter,
            )
            .await
        }
    }
}
