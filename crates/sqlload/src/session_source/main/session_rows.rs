//! Read a `session` source table through a caller's Snowflake, BigQuery or Databricks session, as the source of its session's warehouse reads it.

use arrow_array::RecordBatch;

use crate::adapters::session::models::SessionDestination;
use crate::bigquery_source::constants::BIGQUERY_SOURCE;
use crate::bigquery_source::models::BigQueryReadRequest;
use crate::databricks_source::constants::DATABRICKS_SOURCE;
use crate::databricks_source::models::DatabricksReadRequest;
use crate::loader::constants::SOURCE_BATCH_ROWS;
use crate::loader::errors::LoaderError;
use crate::loader::models::TablePlan;
use crate::snowflake_source::models::UnloadRequest;

/// Read `table`'s rows that `filter` selects through the caller's `session`, passing each batch to `on_batch`; returns the row count. A Snowflake session unloads them to the user stage and downloads the files (`stage_files`); a BigQuery or Databricks session reads the query with its client's bulk Arrow read and writes Arrow files here (`query_arrow`).
pub async fn session_rows(
    session: &SessionDestination,
    table: &TablePlan,
    filter: Option<&str>,
    on_batch: impl AsyncFnMut(RecordBatch) -> Result<(), String>,
) -> Result<u64, LoaderError> {
    let (source_table, sql, columns) = (
        &table.spec.source_table,
        table.spec.query_sql(),
        &table.read_columns,
    );
    match session.connection.kind() {
        BIGQUERY_SOURCE => {
            let request = BigQueryReadRequest {
                table: source_table,
                sql,
                columns,
                filter,
                filtered: table.spec.row_filter.is_some(),
                nonfinite: table.spec.flatten.nonfinite,
            };
            crate::bigquery_source::main::session_read_rows::session_read_rows(
                session, &request, on_batch,
            )
            .await
        }
        DATABRICKS_SOURCE => {
            let request = DatabricksReadRequest {
                table: source_table,
                sql,
                columns,
                filter,
                nonfinite: table.spec.flatten.nonfinite,
            };
            crate::databricks_source::main::session_read_rows::session_read_rows(
                session, &request, on_batch,
            )
            .await
        }
        _ => {
            let request = UnloadRequest {
                database: None,
                table: source_table,
                sql,
                columns,
                filter,
                batch_rows: SOURCE_BATCH_ROWS,
            };
            crate::snowflake_source::main::session_unload_rows::session_unload_rows(
                session, &request, on_batch,
            )
            .await
        }
    }
}
