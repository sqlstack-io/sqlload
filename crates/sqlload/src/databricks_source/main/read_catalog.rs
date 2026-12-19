//! Discover a Databricks source's tables: tables and views matching `include`, and query tables described by their result's columns.

use crate::databricks_api::main::execute_arrow::execute_arrow;
use crate::databricks_source::_helpers::catalog::{catalog_tables, query_source_table};
use crate::databricks_source::_helpers::query::subquery;
use crate::databricks_source::errors::DatabricksSourceError;
use crate::databricks_source::models::DatabricksReader;
use crate::postgres_source::models::SourceTable;
use crate::project::models::SourceConfig;

/// Every table and view of the reader's catalog whose `schema.table` matches `source`'s `include` and not its `exclude`, from `information_schema`; then one table per query table of `source`, its columns those of the query as a load wraps it, run with `LIMIT 0` so it reads no rows.
pub async fn read_catalog(
    reader: &DatabricksReader,
    source: &SourceConfig,
) -> Result<Vec<SourceTable>, DatabricksSourceError> {
    let mut tables: Vec<SourceTable> = match source.include.is_empty() {
        true => Vec::new(),
        false => catalog_tables(reader, (&source.include, &source.exclude)).await?,
    };
    let queries = source
        .tables
        .iter()
        .filter_map(|(name, table)| Some((name, table.sql.as_deref()?)));
    for (name, sql) in queries {
        let described = execute_arrow(
            &reader.client,
            &format!("SELECT * FROM {} LIMIT 0", subquery(sql)),
        )
        .await
        .map_err(|error| DatabricksSourceError::Invalid(format!("query table {name}: {error}")))?;
        tables.push(query_source_table(name, &described.columns));
    }
    Ok(tables)
}
