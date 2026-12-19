//! Discover a `session` source's tables through the caller's Databricks session.

use crate::adapters::dispatch::main::session::open_source_session::open_source_session;
use crate::databricks_source::_helpers::caller::{
    describe_query, described_columns, session_catalog_name, text_rows,
};
use crate::databricks_source::_helpers::catalog::{
    describe_tables, described_queries, listed_tables, query_source_table, tables_query,
};
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::SourceTable;
use crate::project::models::{ProjectConfig, SourceConfig};

/// Every table and view of the session's catalog whose `schema.table` matches `source`'s `include` and not its `exclude`, from the same three `information_schema` queries a `databricks` source runs; then one table per query table, its columns those `DESCRIBE QUERY` gives the query as a load wraps it, so it reads no rows (where a `databricks` source runs the query with `LIMIT 0`, whose result's types a session's text rows don't carry). Every query runs on a session of its own on `source`'s connection, which the caller attaches.
pub async fn session_catalog(
    project: &ProjectConfig,
    source: &SourceConfig,
) -> Result<Vec<SourceTable>, LoaderError> {
    let session = open_source_session(project, &source.connection).await?;
    let catalog = session_catalog_name(&session).await?;
    let mut tables: Vec<SourceTable> = Vec::new();
    if !source.include.is_empty() {
        let listed = text_rows(&session, tables_query(&catalog)).await?;
        let mut listed = listed_tables(&listed, (&source.include, &source.exclude))?;
        if !listed.is_empty() {
            let (columns, keys) = described_queries(&catalog, &listed);
            let columns = text_rows(&session, columns).await?;
            let keys = text_rows(&session, keys).await?;
            listed = describe_tables(listed, (&columns, &keys));
        }
        tables.extend(listed.into_values());
    }
    for (name, table) in &source.tables {
        let Some(sql) = table.sql.as_deref() else {
            continue;
        };
        let described =
            text_rows(&session, describe_query(sql))
                .await
                .map_err(|error| match error.is_retryable() {
                    true => LoaderError::Transient(format!("query table {name}: {error}")),
                    false => LoaderError::Invalid(format!("query table {name}: {error}")),
                })?;
        tables.push(query_source_table(name, &described_columns(&described)));
    }
    Ok(tables)
}
