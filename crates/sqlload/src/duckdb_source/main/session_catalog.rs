//! Discover a `session` source's tables through the caller's DuckDB or MotherDuck session.

use crate::adapters::dispatch::main::session::open_source_session::open_source_session;
use crate::adapters::dispatch::main::session::source_text_rows::source_text_rows;
use crate::duckdb_source::_helpers::catalog::{answered_tables, catalog_queries};
use crate::duckdb_source::errors::DuckDbSourceError;
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::SourceTable;
use crate::project::models::{ProjectConfig, SourceConfig};

/// Every table and view of the session's current database whose `schema.table` matches `source`'s `include` and not its `exclude`, then one table per query table, described with `DESCRIBE` so it reads no rows, as a `duckdb` source finds them; every query runs on a session of its own on `source`'s connection, which the caller attaches. A failure the session reports keeps its kind, so a transient one stays retryable.
pub async fn session_catalog(
    project: &ProjectConfig,
    source: &SourceConfig,
) -> Result<Vec<SourceTable>, LoaderError> {
    let session = open_source_session(project, &source.connection).await?;
    let mut failed: Option<LoaderError> = None;
    let answers = source_text_rows(&session, catalog_queries(source))
        .await
        .map_err(|(index, error)| {
            let text = error.to_string();
            failed = Some(*error);
            (index, DuckDbSourceError::Invalid(text))
        });
    match (answered_tables(source, answers), failed) {
        (Ok(tables), _) => Ok(tables),
        (Err(error), Some(failed)) if failed.is_retryable() => {
            Err(LoaderError::Transient(error.to_string()))
        }
        (Err(error), _) => Err(error.into()),
    }
}
