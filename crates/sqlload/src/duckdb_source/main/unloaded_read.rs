//! Unload a `session` source table's read through the caller's session, for SQLLoad to read as files.

use std::sync::Arc;

use tempfile::TempDir;

use crate::adapters::session::models::SessionDestination;
use crate::duckdb_source::_helpers::unload::{
    unload_session_rows, unloaded_columns, unloaded_files,
};
use crate::duckdb_source::models::DuckDbReadRequest;
use crate::file_store::models::OpenFolder;
use crate::files_source::models::{FilesEncoding, FilesRead, TextChecks};
use crate::loader::constants::{SESSION_FILE, SESSION_FOLDER_PREFIX, SOURCE_BATCH_ROWS};
use crate::loader::errors::LoaderError;
use crate::loader::models::TablePlan;
use crate::row_batches::models::Flatten;

/// `table`'s read with `filter` unloaded by `session` into a temporary folder of its own on this machine: the folder, removed when its last handle drops, once the read ends and the session's `COPY` has returned (a read dropped mid-`COPY` leaves the handle the blocking call holds); and its Parquet files as a files source reads them, shaped to the read columns' types.
pub async fn unloaded_read(
    session: &SessionDestination,
    table: &TablePlan,
    filter: Option<&str>,
) -> Result<(Arc<TempDir>, OpenFolder, FilesRead), LoaderError> {
    let folder = tempfile::Builder::new()
        .prefix(SESSION_FOLDER_PREFIX)
        .tempdir()
        .map_err(|error| {
            LoaderError::Invalid(format!(
                "cannot make a folder for the caller's session to unload into: {error}"
            ))
        })
        .map(Arc::new)?;
    let request = DuckDbReadRequest {
        table: &table.spec.source_table,
        sql: table.spec.query_sql(),
        columns: &table.read_columns,
        filter,
        nonfinite: table.spec.flatten.nonfinite,
    };
    unload_session_rows(session, &request, (&folder, SESSION_FILE)).await?;
    let (opened, files) = unloaded_files(folder.path()).await?;
    let read = FilesRead {
        files,
        encoding: FilesEncoding {
            flatten: Flatten {
                nonfinite: table.spec.flatten.nonfinite,
                ..Flatten::default()
            },
            ..FilesEncoding::default()
        },
        checks: TextChecks::default(),
        columns: unloaded_columns(&table.read_columns),
        nanos: Vec::new(),
        batch_rows: SOURCE_BATCH_ROWS,
        warnings: Vec::new(),
        changed: Vec::new(),
        missing: Vec::new(),
    };
    Ok((folder, opened, read))
}
