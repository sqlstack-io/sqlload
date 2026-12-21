//! Read a `session` source's query through the caller's session as Arrow files written on this machine.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_ipc::reader::FileReader;

use crate::adapters::dispatch::main::session::query_arrow_files::query_arrow_files;
use crate::adapters::session::models::SessionDestination;
use crate::loader::constants::{SESSION_COUNT_PROBLEM, SESSION_FOLDER_PREFIX};
use crate::loader::errors::LoaderError;
use crate::number_text::main::thousands::thousands;

/// Have the caller's `session` run `query` with its client's bulk Arrow read (`query_arrow`) into a temporary folder of its own on this machine, then read every Arrow IPC file it wrote there, by name, batch by batch: each batch goes through `convert`, the read columns' conversion of the warehouse's own source, then to `on_batch`; returns the row count. The folder is removed afterwards, after a failure too; when the read is dropped while the session still writes, once the session returns. A session that wrote no file fails, so a client that wrote nothing never reads as an empty table; so does a read of other than the rows the client says its result holds, before `on_batch`'s rows can publish, as the table commits whole.
pub async fn arrow_rows(
    session: &SessionDestination,
    query: String,
    convert: impl Fn(&RecordBatch) -> Result<RecordBatch, String>,
    mut on_batch: impl AsyncFnMut(RecordBatch) -> Result<(), String>,
) -> Result<u64, LoaderError> {
    let folder = Arc::new(
        tempfile::Builder::new()
            .prefix(SESSION_FOLDER_PREFIX)
            .tempdir()
            .map_err(|error| {
                LoaderError::Invalid(format!(
                    "cannot make a folder for the caller's session to write Arrow files into: {error}"
                ))
            })?,
    );
    let read = async {
        let reported = query_arrow_files(session, query, folder.clone()).await?;
        let mut rows: u64 = 0;
        for file in written_files(folder.path())? {
            let name = file.display().to_string();
            let failed = |reason: String| {
                LoaderError::Invalid(format!("the Arrow file {name} the session wrote: {reason}"))
            };
            let opened = std::fs::File::open(&file).map_err(|error| failed(error.to_string()))?;
            let batches = FileReader::try_new(std::io::BufReader::new(opened), None)
                .map_err(|error| failed(error.to_string()))?;
            for batch in batches {
                let batch = batch
                    .map_err(|error| failed(error.to_string()))
                    .and_then(|batch| convert(&batch).map_err(&failed))?;
                rows += batch.num_rows() as u64;
                on_batch(batch).await.map_err(LoaderError::Invalid)?;
            }
        }
        checked_count(reported, rows)
    };
    let rows = read.await;
    let path = folder.path().display().to_string();
    if let Ok(folder) = Arc::try_unwrap(folder)
        && let Err(error) = folder.close()
    {
        tracing::warn!(folder = %path, %error, "cannot remove the Arrow files the session wrote");
    }
    rows
}

/// `rows`, the rows read from the files a session wrote, unless its client `reported` a different count for the result.
fn checked_count(reported: Option<u64>, rows: u64) -> Result<u64, LoaderError> {
    match reported {
        Some(reported) if reported != rows => Err(LoaderError::Invalid(
            SESSION_COUNT_PROBLEM
                .replace("{expected}", &thousands(reported))
                .replace("{read}", &thousands(rows)),
        )),
        _ => Ok(rows),
    }
}

/// The files in local folder `folder`, by name; fails when it holds none.
fn written_files(folder: &Path) -> Result<Vec<PathBuf>, LoaderError> {
    let listing = |error: std::io::Error| {
        LoaderError::Invalid(format!(
            "cannot list the files the session wrote into {}: {error}",
            folder.display()
        ))
    };
    let mut files: Vec<PathBuf> = Vec::new();
    for entry in std::fs::read_dir(folder).map_err(listing)? {
        let entry = entry.map_err(listing)?;
        if entry.file_type().map_err(listing)?.is_file() {
            files.push(entry.path());
        }
    }
    files.sort();
    match files.is_empty() {
        true => Err(LoaderError::Invalid(format!(
            "the session's query_arrow wrote no Arrow file into {}; it writes the result as at least one file, even with no rows",
            folder.display()
        ))),
        false => Ok(files),
    }
}
