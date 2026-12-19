//! Read a `session` source table through the caller's Databricks session as Arrow.

use arrow_array::RecordBatch;

use crate::adapters::session::models::SessionDestination;
use crate::databricks_source::_helpers::caller::{session_catalog_name, session_select_query};
use crate::databricks_source::_helpers::convert::{convert_batch, output_schema};
use crate::databricks_source::errors::DatabricksSourceError;
use crate::databricks_source::models::DatabricksReadRequest;
use crate::loader::errors::LoaderError;
use crate::row_batches::main::loaded_batch::loaded_batch;
use crate::session_source::main::arrow_rows::arrow_rows;

/// Read `request`'s rows through the caller's `session`, which runs the read's one statement with its connector's Arrow results and cloud fetch (`query_arrow`) and writes the result as Arrow files on this machine, and pass them to `on_batch`, each batch converted as a `databricks` source converts the Statement Execution API's; returns the row count.
pub async fn session_read_rows(
    session: &SessionDestination,
    request: &DatabricksReadRequest<'_>,
    on_batch: impl AsyncFnMut(RecordBatch) -> Result<(), String>,
) -> Result<u64, LoaderError> {
    let schema = output_schema(request.columns).map_err(DatabricksSourceError::Invalid)?;
    let query = session_select_query(&session_catalog_name(session).await?, request);
    let convert = |batch: &RecordBatch| {
        loaded_batch(batch, request.table).and_then(|batch| convert_batch(&batch, &schema))
    };
    arrow_rows(session, query, convert, on_batch).await
}
