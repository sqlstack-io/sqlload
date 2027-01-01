//! List a schema's tables and views.

use crate::query::errors::QueryError;
use crate::query::models::{Connection, TableInfo};
use crate::query::types::Session;

/// The tables and views in `schema`, by name.
pub async fn list_tables(
    connection: &Connection,
    schema: &str,
) -> Result<Vec<TableInfo>, QueryError> {
    match connection.session.as_ref() {
        Session::Postgres(session) => {
            crate::query::_helpers::postgres::catalog::tables(session, schema).await
        }
        Session::BigQuery(session) => {
            crate::query::_helpers::bigquery::catalog::tables(session, schema).await
        }
        Session::Databricks(session) => {
            crate::query::_helpers::databricks::catalog::tables(session, schema).await
        }
        #[cfg(feature = "duckdb")]
        Session::DuckDb(session) => {
            crate::query::_helpers::duckdb::catalog::tables(session, schema).await
        }
    }
}
