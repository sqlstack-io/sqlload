//! Describe a table's columns.

use crate::query::errors::QueryError;
use crate::query::models::{Connection, TableDescription};
use crate::query::types::Session;

/// `schema.table`'s columns, as the Arrow fields `SELECT *` of it returns through [`query`](super::query::query).
pub async fn describe_table(
    connection: &Connection,
    schema: &str,
    table: &str,
) -> Result<TableDescription, QueryError> {
    match connection.session.as_ref() {
        Session::Postgres(session) => {
            crate::query::_helpers::postgres::catalog::describe(session, schema, table).await
        }
        Session::BigQuery(session) => {
            crate::query::_helpers::bigquery::catalog::describe(session, schema, table).await
        }
        Session::Databricks(session) => {
            crate::query::_helpers::databricks::catalog::describe(session, schema, table).await
        }
        #[cfg(feature = "duckdb")]
        Session::DuckDb(session) => {
            crate::query::_helpers::duckdb::catalog::describe(session, schema, table).await
        }
    }
}
