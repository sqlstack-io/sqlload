//! List the schemas a connection can read.

use crate::query::errors::QueryError;
use crate::query::models::{Connection, SchemaInfo};
use crate::query::types::Session;

/// The schemas the connection can read, by name, without the warehouse's own system schemas.
pub async fn list_schemas(connection: &Connection) -> Result<Vec<SchemaInfo>, QueryError> {
    match connection.session.as_ref() {
        Session::Postgres(session) => {
            crate::query::_helpers::postgres::catalog::schemas(session).await
        }
        Session::BigQuery(session) => {
            crate::query::_helpers::bigquery::catalog::schemas(session).await
        }
        Session::Databricks(session) => {
            crate::query::_helpers::databricks::catalog::schemas(session).await
        }
        #[cfg(feature = "duckdb")]
        Session::DuckDb(session) => crate::query::_helpers::duckdb::catalog::schemas(session).await,
    }
}
