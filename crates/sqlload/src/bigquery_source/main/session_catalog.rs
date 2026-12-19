//! Discover a `session` source's tables through the caller's BigQuery session.

use crate::adapters::dispatch::main::session::open_source_session::open_source_session;
use crate::bigquery_source::_helpers::caller::{dry_run, dry_run_fields, session_project};
use crate::bigquery_source::_helpers::catalog::query_source_table;
use crate::bigquery_source::_helpers::query::subquery;
use crate::bigquery_source::_helpers::session_catalog::matching_tables;
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::SourceTable;
use crate::project::models::{ProjectConfig, SourceConfig};

/// Every table and view of the session's project whose `dataset.table` matches `source`'s `include` and not its `exclude` (exactly, as BigQuery names are), each described by `tables.get` through the session (`bigquery_table`) as a `bigquery` source describes it; then one table per query table, its columns from a dry run of its query as a load wraps it (`bigquery_job`), so nothing is read or billed. Datasets an `include` pattern names are read as named; when a pattern's dataset is a glob, the project's datasets are listed from the `INFORMATION_SCHEMA.SCHEMATA` of the location the session's queries run in, the only location they can read. Each dataset's tables are listed from its own `INFORMATION_SCHEMA.TABLES`.
pub async fn session_catalog(
    project: &ProjectConfig,
    source: &SourceConfig,
) -> Result<Vec<SourceTable>, LoaderError> {
    let session = open_source_session(project, &source.connection).await?;
    let project = session_project(&session).await?;
    let mut tables: Vec<SourceTable> = match source.include.is_empty() {
        true => Vec::new(),
        false => matching_tables(&session, &project, source).await?,
    };
    for (name, table) in &source.tables {
        let Some(sql) = table.sql.as_deref() else {
            continue;
        };
        let resource = dry_run(&session, &format!("SELECT * FROM {}", subquery(sql)))
            .await
            .map_err(|error| match error.is_retryable() {
                true => LoaderError::Transient(format!("query table {name}: {error}")),
                false => LoaderError::Invalid(format!("query table {name}: {error}")),
            })?;
        tables.push(query_source_table(name, &dry_run_fields(&resource)));
    }
    Ok(tables)
}
