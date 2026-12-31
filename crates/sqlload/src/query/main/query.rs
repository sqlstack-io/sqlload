//! Run one read-only statement.

use crate::query::_helpers::params::check_count;
use crate::query::errors::QueryError;
use crate::query::models::{Connection, Param, QueryOptions, QueryStream};
use crate::query::types::Session;

/// Runs one read-only `sql` statement with `params` bound to `$1`, `$2` and so on, and streams its rows as Arrow record batches with the source's types. A wrong parameter count, a statement that writes, the deadline and a cancel each end it with their own [`QueryError`].
pub async fn query(
    connection: &Connection,
    sql: &str,
    params: &[Param],
    options: QueryOptions,
) -> Result<QueryStream, QueryError> {
    check_count(sql, params.len())?;
    let cancel = options
        .cancel
        .map(|handle| handle.token.child_token())
        .unwrap_or_default();
    match connection.session.as_ref() {
        Session::Postgres(session) => {
            crate::query::_helpers::postgres::run::run(
                session.clone(),
                sql,
                params,
                options.deadline,
                cancel,
            )
            .await
        }
        #[cfg(feature = "duckdb")]
        Session::DuckDb(session) => {
            crate::query::_helpers::duckdb::run::run(
                session.clone(),
                sql,
                params,
                options.deadline,
                cancel,
            )
            .await
        }
    }
}
