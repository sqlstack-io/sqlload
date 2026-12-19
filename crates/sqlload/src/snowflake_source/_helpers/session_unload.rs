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

impl UnloadedStageFolder {
    /// Stage folder `target`, which `session` removes if this is dropped before [`remove_folders`] has run.
    pub(crate) fn armed(session: &SessionDestination, target: String) -> Arc<Self> {
        Arc::new(Self {
            session: std::sync::Mutex::new(Some(session.clone())),
            target,
        })
    }
}

/// Remove a finished read's folders, after a failure too: the local one `local` (unless a session call still holds it, which removes it when it returns) and stage folder `stage_folder`, with `REMOVE` on `session`, which is no longer sent when `stage_folder` drops.
pub(crate) async fn remove_folders(
    session: &SessionDestination,
    (local, stage_folder): (Arc<TempDir>, Arc<UnloadedStageFolder>),
) {
    *stage_folder
        .session
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    let path = local.path().display().to_string();
    if let Ok(local) = Arc::try_unwrap(local)
        && let Err(error) = local.close()
    {
        tracing::warn!(folder = %path, %error, "cannot remove the downloaded files");
    }
    remove_stage_folder(session, &stage_folder.target).await;
}

/// A read dropped before it removed its stage folder has it removed on the runtime it ran on, once the last call it started on the session has returned (the last handle drops on that call's blocking thread, or with the read when none is running); outside a runtime, it is only a warning.
impl Drop for UnloadedStageFolder {
    fn drop(&mut self) {
        let held = self
            .session
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let Some(session) = held else {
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

/// Run `copy`, which unloads to `stage_folder`; have the session download what it unloaded into `local`, which the download holds until the session returns, and hand its rows to `on_batch`, checking they are as many as `COPY INTO` reports. The `COPY INTO` and the download each hold `stage_folder` until the session returns, so a read dropped during either removes the stage folder only once it has.
pub(crate) async fn unload_and_read(
    session: &SessionDestination,
    (copy, local, stage_folder): (&str, &Arc<TempDir>, &Arc<UnloadedStageFolder>),
    (schema, batch_rows): (&SchemaRef, usize),
    on_batch: impl AsyncFnMut(RecordBatch) -> Result<(), String>,
) -> Result<u64, LoaderError> {
    let copied = source_named_rows(session, copy.to_owned(), Arc::clone(stage_folder)).await?;
    let unloaded = rows_unloaded(&copied)?;
    if unloaded == 0 {
        return Ok(0);
    }
    let target = &stage_folder.target;
    fetch_stage_files(session, target, (local, Arc::clone(stage_folder))).await?;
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
