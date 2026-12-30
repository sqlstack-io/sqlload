//! Read a `session` source table through the caller's BigQuery session as Arrow.

use arrow_array::RecordBatch;

use crate::adapters::session::models::SessionDestination;
use crate::bigquery_source::_helpers::caller::{session_project, session_select_query};
use crate::bigquery_source::_helpers::convert::{convert_batch, output_schema};
use crate::bigquery_source::errors::BigQuerySourceError;
use crate::bigquery_source::models::BigQueryReadRequest;
use crate::loader::errors::LoaderError;
use crate::row_batches::main::loaded_batch::loaded_batch;
use crate::session_source::main::arrow_rows::arrow_rows;

/// Read `request`'s rows through the caller's `session`, which runs the read's query with its client's Storage Read API (`query_arrow`) and writes the result as Arrow files on this machine, and pass them to `on_batch`, each batch converted as a `bigquery` source converts the Storage Read API's; returns the row count. Every read is one query job, a table's included, so its filter may be any GoogleSQL.
pub async fn session_read_rows(
    session: &SessionDestination,
    request: &BigQueryReadRequest<'_>,
    on_batch: impl AsyncFnMut(RecordBatch) -> Result<(), String>,
) -> Result<u64, LoaderError> {
    let (schema, json) = output_schema(request.columns).map_err(BigQuerySourceError::Invalid)?;
    let query = session_select_query(&session_project(session).await?, request);
    let convert = |batch: &RecordBatch| {
        loaded_batch(batch, request.table)
            .and_then(|batch| convert_batch(&batch, (&schema, &json, request.nonfinite)))
    };
    arrow_rows(session, query, convert, on_batch).await
}
