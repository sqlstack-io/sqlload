//! The warehouse session behind a query connection.

/// The warehouse session a [`Connection`](crate::query::models::Connection) runs on.
#[derive(Debug)]
pub(crate) enum Session {
    Postgres(std::sync::Arc<crate::query::_helpers::postgres::session::PostgresQuery>),
    BigQuery(std::sync::Arc<crate::query::_helpers::bigquery::session::BigQueryQuery>),
    Databricks(std::sync::Arc<crate::query::_helpers::databricks::session::DatabricksQuery>),
    #[cfg(feature = "duckdb")]
    DuckDb(std::sync::Arc<crate::query::_helpers::duckdb::session::DuckDbQuery>),
}
