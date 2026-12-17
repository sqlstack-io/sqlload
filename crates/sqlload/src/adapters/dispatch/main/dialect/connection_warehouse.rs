//! The warehouse a destination connection writes to.

use crate::column_types::models::Warehouse;
use crate::project::models::ConnectionConfig;

/// The warehouse `connection` writes to, with its default database where it has one; `None` when it is not a destination.
pub fn connection_warehouse(connection: &ConnectionConfig) -> Option<(Warehouse, Option<String>)> {
    match connection {
        ConnectionConfig::Snowflake { database, .. } => {
            Some((Warehouse::Snowflake, Some(database.clone())))
        }
        ConnectionConfig::Databricks { catalog, .. } => {
            Some((Warehouse::Databricks, Some(catalog.clone())))
        }
        ConnectionConfig::BigQuery { project, .. } => Some((Warehouse::BigQuery, project.clone())),
        ConnectionConfig::ClickHouse { .. } => Some((Warehouse::ClickHouse, None)),
        ConnectionConfig::DuckDb { .. } | ConnectionConfig::MotherDuck { .. } => {
            Some((Warehouse::DuckDb, None))
        }
        ConnectionConfig::S3 { .. }
        | ConnectionConfig::Gcs { .. }
        | ConnectionConfig::Filesystem { .. } => Some((Warehouse::Parquet, None)),
        ConnectionConfig::Postgres { dbname, user, .. } => Some((
            Warehouse::Postgres,
            Some(dbname.clone().unwrap_or_else(|| user.clone())),
        )),
        ConnectionConfig::Session(session) => Some((session.warehouse, session.database.clone())),
        ConnectionConfig::Odbc { .. }
        | ConnectionConfig::GoogleSheets { .. }
        | ConnectionConfig::Http { .. }
        | ConnectionConfig::Sftp { .. } => None,
    }
}
