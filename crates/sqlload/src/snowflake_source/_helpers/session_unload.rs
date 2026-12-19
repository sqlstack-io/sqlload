//! The phases of one `session` source read on a caller's Snowflake session: the unload, the download through the session, and reading the downloaded files.

use std::path::Path;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use tempfile::TempDir;

use crate::adapters::dispatch::main::session::fetch_stage_files::fetch_stage_files;
use crate::adapters::dispatch::main::session::source_named_rows::source_named_rows;
use crate::adapters::dispatch::main::session::source_statement::source_statement;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;
use crate::snowflake_source::_helpers::unload::{rows_unloaded, unloaded_batches};
use crate::snowflake_source::errors::SnowflakeSourceError;
use crate::snowflake_source::models::UnloadedStageFolder;

/// Remove stage folder `target` with `REMOVE` on `session`; a folder that cannot be removed is only a warning.
pub(crate) async fn remove_stage_folder(session: &SessionDestination, target: &str) {
    if let Err(error) = source_statement(session, format!("REMOVE {target}")).await {
        tracing::warn!(folder = %target, %error, "cannot remove the unloaded files");
    }
}

/// A read dropped before it removed its stage folder has it removed on the runtime it ran on; outside one, it is only a warning.
impl Drop for UnloadedStageFolder {
    fn drop(&mut self) {
        let Some(session) = self.session.take() else {
            return;
        };
        let target = std::mem::take(&mut self.target);
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn(async move {
                remove_stage_folder(&session, &target).await;
            })),
            Err(_) => {
                tracing::warn!(folder = %target, "cannot remove the unloaded files of a dropped read")
            }
        }
    }
}

/// Run `copy`, which unloads to stage folder `target`; have the session download what it unloaded into `local`, which the download holds until the session returns, and hand its rows to `on_batch`, checking they are as many as `COPY INTO` reports.
pub(crate) async fn unload_and_read(
    session: &SessionDestination,
    (copy, target, local): (&str, &str, &Arc<TempDir>),
    (schema, batch_rows): (&SchemaRef, usize),
    on_batch: impl AsyncFnMut(RecordBatch) -> Result<(), String>,
) -> Result<u64, LoaderError> {
    let unloaded = rows_unloaded(&source_named_rows(session, copy.to_owned()).await?)?;
    if unloaded == 0 {
        return Ok(0);
    }
    fetch_stage_files(session, target, local).await?;
    let read = read_downloaded(local.path(), (schema, batch_rows), on_batch).await?;
    match read == unloaded {
        true => Ok(read),
        false => Err(LoaderError::from(SnowflakeSourceError::Invalid(format!(
            "COPY INTO unloaded {unloaded} rows to {target}, but the files the session downloaded hold {read}"
        )))),
    }
}

/// Every row of the Parquet files in local folder `folder`, in name order, handed to `on_batch` in `schema`; returns the row count. Fails when the folder holds no file.
async fn read_downloaded(
    folder: &Path,
    (schema, batch_rows): (&SchemaRef, usize),
    mut on_batch: impl AsyncFnMut(RecordBatch) -> Result<(), String>,
) -> Result<u64, SnowflakeSourceError> {
    let mut rows: u64 = 0;
    for file in downloaded_files(folder).await? {
        let name = file.display().to_string();
        let bytes = tokio::fs::read(&file)
            .await
            .map_err(|error| SnowflakeSourceError::File {
                file: name.clone(),
                reason: error.to_string(),
            })?;
        for batch in unloaded_batches((&name, bytes.into()), (schema, batch_rows))? {
            let batch = batch?;
            rows += batch.num_rows() as u64;
            on_batch(batch)
                .await
                .map_err(SnowflakeSourceError::Consumer)?;
        }
    }
    Ok(rows)
}

/// The files in local folder `folder`, by name; fails when it holds none.
async fn downloaded_files(folder: &Path) -> Result<Vec<std::path::PathBuf>, SnowflakeSourceError> {
    let listing = |error: std::io::Error| {
        SnowflakeSourceError::Invalid(format!(
            "cannot list the files the session downloaded into {}: {error}",
            folder.display()
        ))
    };
    let mut files: Vec<std::path::PathBuf> = Vec::new();
    let mut entries = tokio::fs::read_dir(folder).await.map_err(listing)?;
    while let Some(entry) = entries.next_entry().await.map_err(listing)? {
        if entry.file_type().await.map_err(listing)?.is_file() {
            files.push(entry.path());
        }
    }
    files.sort();
    match files.is_empty() {
        true => Err(SnowflakeSourceError::Invalid(format!(
            "the session downloaded no files into {}, though COPY INTO unloaded rows",
            folder.display()
        ))),
        false => Ok(files),
    }
}
