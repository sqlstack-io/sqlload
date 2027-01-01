//! Open a connection for queries.

use std::sync::Arc;

use crate::project::models::ConnectionConfig;
use crate::query::errors::QueryError;
use crate::query::models::Connection;
use crate::query::types::Session;

/// Opens `connection` for read-only queries, signed in as its settings say. Postgres, BigQuery, Databricks, DuckDB files and MotherDuck (natively, through DuckDB's extension) connect; another kind is refused with the reason.
pub async fn open_connection(connection: &ConnectionConfig) -> Result<Connection, QueryError> {
    let session = match connection {
        ConnectionConfig::Postgres { .. } => Session::Postgres(Arc::new(
            crate::query::_helpers::postgres::session::open(connection).await?,
        )),
        ConnectionConfig::BigQuery { .. } => Session::BigQuery(Arc::new(
            crate::query::_helpers::bigquery::session::open(connection).await?,
        )),
        ConnectionConfig::Databricks { .. } => Session::Databricks(Arc::new(
            crate::query::_helpers::databricks::session::open(connection).await?,
        )),
        #[cfg(feature = "duckdb")]
        ConnectionConfig::DuckDb { database } => Session::DuckDb(Arc::new(
            crate::query::_helpers::duckdb::session::open(database).await?,
        )),
        #[cfg(feature = "duckdb")]
        ConnectionConfig::MotherDuck {
            database, token, ..
        } => Session::DuckDb(Arc::new(
            crate::query::_helpers::duckdb::session::open_motherduck(
                database.as_deref(),
                token.as_ref(),
            )
            .await?,
        )),
        _ => {
            return Err(QueryError::Connect(
                "queries run on Postgres, BigQuery, Databricks, DuckDB and MotherDuck connections; this connection's kind has no query support yet".to_owned(),
            ));
        }
    };
    Ok(Connection {
        session: Arc::new(session),
    })
}
