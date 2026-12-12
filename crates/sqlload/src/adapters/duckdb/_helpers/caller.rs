//! DuckDB statements and queries on a caller's session.

use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::duckdb::errors::DuckDbError;
use crate::adapters::duckdb::models::DuckDbSql;
use crate::adapters::session::main::_execute_bound::execute_bound;
use crate::adapters::session::main::_query_rows::query_rows;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// The rows `query` returns on the caller's session, each value as text.
pub(crate) async fn caller_rows(
    session: &SessionDestination,
    query: String,
) -> Result<Vec<Vec<Option<String>>>, DuckDbError> {
    query_rows(session, query).await.map_err(caller_error)
}

/// Run `statement` with `parameters` bound on the caller's session.
pub(crate) async fn caller_bound(
    session: &SessionDestination,
    statement: String,
    parameters: Vec<String>,
) -> Result<(), DuckDbError> {
    execute_bound(session, statement, parameters)
        .await
        .map_err(caller_error)
}

/// `query` with each `?` replaced by the next of `values` as a string literal, for queries whose values are names, never secrets.
pub(crate) fn with_literals(query: &str, values: &[String]) -> String {
    let mut values = values.iter();
    let mut parts = query.split('?');
    let first = parts.next().unwrap_or_default().to_owned();
    parts
        .map(|part| match values.next() {
            Some(value) => format!("{}{part}", DuckDbSql.render_loader_value_literal(value)),
            None => format!("?{part}"),
        })
        .fold(first, |text, part| text + &part)
}

/// The first value of `rows` as a count, as DuckDB answers an `INSERT`.
pub(crate) fn counted(rows: &[Vec<Option<String>>]) -> Result<u64, DuckDbError> {
    let Some(count) = rows.first().and_then(|row| row.first()).cloned().flatten() else {
        return Err(DuckDbError::Caller(
            "the statement reported no row count".to_owned(),
        ));
    };
    count.parse::<u64>().map_err(|error| {
        DuckDbError::Caller(format!("the statement reported {count:?} rows: {error}"))
    })
}

/// A caller's error as DuckDB's.
pub(crate) fn caller_error(error: LoaderError) -> DuckDbError {
    DuckDbError::Caller(error.to_string())
}
