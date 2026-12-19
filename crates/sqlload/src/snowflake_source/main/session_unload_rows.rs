//! Unload a `session` source table's read to the user stage through the caller's Snowflake session, and read the files it downloads here.

use std::sync::Arc;

use arrow_array::RecordBatch;

use crate::adapters::dispatch::main::session::source_database::source_database;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;
use crate::snowflake_source::_helpers::convert::output_schema;
use crate::snowflake_source::_helpers::folders::{download_folder, user_stage_folder};
use crate::snowflake_source::_helpers::session_unload::{remove_stage_folder, unload_and_read};
use crate::snowflake_source::_helpers::unload::copy_statement;
use crate::snowflake_source::_helpers::unload_query::unload_query;
use crate::snowflake_source::errors::SnowflakeSourceError;
use crate::snowflake_source::models::{UnloadRequest, UnloadedStageFolder};

/// Unload `request`, its table in the connection's `database` when set, with `COPY INTO @~/sqlload_unload/<run>/ FROM (<query>) FILE_FORMAT = (TYPE = PARQUET) HEADER = TRUE` on the caller's `session`, have the session download the files into a local temporary folder of their own (`stage_files`), check they hold every row `COPY INTO` reports, and pass their rows to `on_batch` in batches of at most `batch_rows`, typed as a `snowflake` source types them; returns the row count. Both folders are removed afterwards, after a failure too: the local one, which the blocking `stage_files` call holds until it returns, so a read dropped mid-download removes it only then, and the stage folder with `REMOVE @~/sqlload_unload/<run>/` (a folder that cannot be removed is only a warning), which a read dropped before it gets there, such as a cancelled load, still runs on the runtime afterwards. An unload of no rows downloads nothing.
pub async fn session_unload_rows(
    session: &SessionDestination,
    request: &UnloadRequest<'_>,
    on_batch: impl AsyncFnMut(RecordBatch) -> Result<(), String>,
) -> Result<u64, LoaderError> {
    let database = source_database(session);
    let request = UnloadRequest {
        database: database.as_deref(),
        ..*request
    };
    let query = unload_query(&request).map_err(SnowflakeSourceError::Invalid)?;
    let schema = output_schema(request.columns).map_err(SnowflakeSourceError::Invalid)?;
    let run = uuid::Uuid::new_v4().simple().to_string();
    let (target, copy) = copy_statement(&user_stage_folder(&run), &query);
    let local = Arc::new(download_folder()?);
    let mut stage_folder = UnloadedStageFolder {
        session: Some(session.clone()),
        target: target.clone(),
    };
    let read = unload_and_read(
        session,
        (&copy, &target, &local),
        (&schema, request.batch_rows),
        on_batch,
    )
    .await;
    stage_folder.session = None;
    let path = local.path().display().to_string();
    if let Ok(local) = Arc::try_unwrap(local)
        && let Err(error) = local.close()
    {
        tracing::warn!(folder = %path, %error, "cannot remove the downloaded files");
    }
    remove_stage_folder(session, &target).await;
    read
}
