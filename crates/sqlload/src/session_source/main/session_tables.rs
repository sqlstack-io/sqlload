//! Discover a `session` source's tables through the source of its session's warehouse.

use crate::bigquery_source::constants::BIGQUERY_SOURCE;
use crate::databricks_source::constants::DATABRICKS_SOURCE;
use crate::loader::constants::SNOWFLAKE_SOURCE;
use crate::loader::errors::LoaderError;
use crate::loader::models::PlanOptions;
use crate::postgres_source::models::SourceTable;
use crate::project::models::{ConnectionConfig, ProjectConfig, SourceConfig};
use crate::session_source::main::_named_tables::named_tables;

/// `source`'s tables, found as a source of its session's warehouse finds them; at `plan_only` with `session_columns`, each query table with those columns, untyped, opening no session.
pub async fn session_tables(
    (project, options): (&ProjectConfig, &PlanOptions),
    source: &SourceConfig,
) -> Result<Vec<SourceTable>, LoaderError> {
    if let Some(names) = options
        .session_columns
        .as_ref()
        .filter(|_| options.plan_only)
    {
        return Ok(named_tables(source, names));
    }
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
