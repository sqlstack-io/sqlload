//! Run one read-only statement.

use crate::query::_helpers::statement::params::{Lexing, check_count, one_statement};
use crate::query::errors::QueryError;
use crate::query::models::{Connection, Param, QueryOptions, QueryStream, Stops};
use crate::query::types::Session;

/// Runs one read-only `sql` statement with `params` bound to `$1`, `$2` and so on, and streams its rows as Arrow record batches with the source's types. A wrong parameter count, a statement that writes, the deadline and a cancel each end it with their own [`QueryError`].
pub async fn query(
    connection: &Connection,
    sql: &str,
    params: &[Param],
    options: QueryOptions,
) -> Result<QueryStream, QueryError> {
    let lexing = match connection.session.as_ref() {
        Session::Postgres(_) => Lexing::Postgres,
        Session::BigQuery(_) => Lexing::GoogleSql,
        Session::Databricks(_) => Lexing::Databricks,
        #[cfg(feature = "duckdb")]
        Session::DuckDb(_) => Lexing::Postgres,
    };
    let sql = one_statement(sql, lexing)?;
    check_count(sql, params.len(), lexing)?;
    let cancel = options
        .cancel
        .map(|handle| handle.token.child_token())
        .unwrap_or_default();
    let stops = Stops {
        deadline: options.deadline,
        cancel,
    };
    match connection.session.as_ref() {
        Session::Postgres(session) => {
            crate::query::_helpers::postgres::run::run(session.clone(), sql, params, stops).await
        }
        Session::BigQuery(session) => {
            crate::query::_helpers::bigquery::run::run(session.clone(), sql, params, stops).await
        }
        Session::Databricks(session) => {
            crate::query::_helpers::databricks::run::run(session.clone(), sql, params, stops).await
        }
        #[cfg(feature = "duckdb")]
        Session::DuckDb(session) => {
            crate::query::_helpers::duckdb::run::run(session.clone(), sql, params, stops).await
        }
    }
}
