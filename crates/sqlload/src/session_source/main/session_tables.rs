//! Discover a `session` source's tables through the source of its session's warehouse.

use crate::bigquery_source::constants::BIGQUERY_SOURCE;
use crate::databricks_source::constants::DATABRICKS_SOURCE;
use crate::loader::constants::SNOWFLAKE_SOURCE;
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::SourceTable;
use crate::project::models::{ConnectionConfig, ProjectConfig, SourceConfig};

/// `source`'s tables, found as a source of its session's warehouse finds them.
pub async fn session_tables(
    project: &ProjectConfig,
    source: &SourceConfig,
) -> Result<Vec<SourceTable>, LoaderError> {
    let kind = project
        .connections
        .get(&source.connection)
        .map(ConnectionConfig::kind);
    match kind {
        Some(SNOWFLAKE_SOURCE) => {
            crate::snowflake_source::main::session_catalog::session_catalog(project, source).await
        }
        Some(BIGQUERY_SOURCE) => {
            crate::bigquery_source::main::session_catalog::session_catalog(project, source).await
        }
        Some(DATABRICKS_SOURCE) => {
            crate::databricks_source::main::session_catalog::session_catalog(project, source).await
        }
        _ => crate::duckdb_source::main::session_catalog::session_catalog(project, source).await,
    }
}
