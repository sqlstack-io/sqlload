//! Read what a table's columns are used by, and plan a full `replace` leaving some of them out.

use crate::adapters::clickhouse::_helpers::dialect::removals::{
    planned_removals as removals, table_objects, table_objects_query,
};
use crate::adapters::clickhouse::main::session::_query_rows::query_rows;
use crate::adapters::clickhouse::models::ClickHouseDestination;
use crate::loader::models::TableSpec;
use crate::schema_plan::models::ColumnChange;
use sqlload_auth::http::errors::ApiError;

/// The changes leaving `removed` out of the table `spec`'s full `replace` builds, laid out as its sink asks, or why it can't, from the table's columns, skip indexes, projections and keys as the server reports them.
pub(in crate::adapters) async fn planned_removals(
    destination: &ClickHouseDestination,
    spec: &TableSpec,
    removed: &[String],
) -> Result<Result<Vec<ColumnChange>, Vec<String>>, ApiError> {
    let query = table_objects_query(&spec.destination.schema, &spec.destination.table);
    let rows = query_rows(destination, &query).await?;
    Ok(removals(&table_objects(&rows), removed, &spec.layout))
}
