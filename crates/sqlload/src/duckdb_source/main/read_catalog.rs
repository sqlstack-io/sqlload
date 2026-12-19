//! Discover a DuckDB or MotherDuck source's tables: tables and views matching `include`, and query tables described by their result's columns.

use crate::duckdb_source::_helpers::catalog::{answered_tables, catalog_queries};
use crate::duckdb_source::_helpers::connection::text_rows;
use crate::duckdb_source::errors::DuckDbSourceError;
use crate::duckdb_source::models::DuckDbReader;
use crate::postgres_source::models::SourceTable;
use crate::project::models::SourceConfig;

/// Every table and view of the reader's database whose `schema.table` matches `source`'s `include` and not its `exclude`; then one table per query table of `source`, its columns those of the query as a load wraps it, described with `DESCRIBE` so it reads no rows. Every query runs on one connection.
pub async fn read_catalog(
    reader: &DuckDbReader,
    source: &SourceConfig,
) -> Result<Vec<SourceTable>, DuckDbSourceError> {
    answered_tables(source, text_rows(reader, catalog_queries(source)).await)
}
