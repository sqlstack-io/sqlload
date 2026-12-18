//! A `session` source's read unloaded by the caller's session to Parquet files on this machine.

use std::path::Path;

use crate::adapters::dispatch::main::session::unload_parquet::unload_parquet;
use crate::adapters::session::models::SessionDestination;
use crate::duckdb_source::_helpers::query::{quote_identifier, select_query};
use crate::duckdb_source::models::DuckDbReadRequest;
use crate::file_store::main::list_files::list_files;
use crate::file_store::main::open_folder::open_folder;
use crate::file_store::models::OpenFolder;
use crate::files_source::models::DataFile;
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::ReadColumn;
use crate::schema_plan::models::{ColumnOrigin, DesiredColumn};
use crate::store_paths::models::{Location, StoreKind};

/// Write `request`'s rows to the Parquet file `file` on this machine: the caller's `session` runs `COPY (<the read's SELECT>) TO '<file>' (FORMAT parquet)`, each read column under its own name, so SQLLoad reads the file as a files source's.
pub(crate) async fn unload_session_rows(
    session: &SessionDestination,
    request: &DuckDbReadRequest<'_>,
    file: &Path,
) -> Result<(), LoaderError> {
    let named: Vec<ReadColumn> = request
        .columns
        .iter()
        .map(|column| ReadColumn {
            expression: format!(
                "{} AS {}",
                column.expression,
                quote_identifier(&column.name)
            ),
            ..column.clone()
        })
        .collect();
    let query = select_query(&DuckDbReadRequest {
        columns: &named,
        ..*request
    });
    unload_parquet(session, &query, file).await
}

/// The local `folder` a session unloaded into, opened as a files source's folder, and its files.
pub(crate) async fn unloaded_files(
    folder: &Path,
) -> Result<(OpenFolder, Vec<DataFile>), LoaderError> {
    let opened = open_folder(&Location {
        store: StoreKind::Filesystem {
            root: folder.display().to_string(),
        },
        prefix: String::new(),
    })?;
    let files: Vec<DataFile> = list_files(&opened)
        .await?
        .into_iter()
        .map(|file| DataFile {
            file,
            partitions: Vec::new(),
            nulls: Vec::new(),
        })
        .collect();
    Ok((opened, files))
}

/// The columns a files read of the unloaded files shapes each batch to: the read columns, in their types.
pub(crate) fn unloaded_columns(columns: &[ReadColumn]) -> Vec<DesiredColumn> {
    columns
        .iter()
        .map(|column| DesiredColumn {
            name: column.name.clone(),
            column_type: column.output.clone(),
            origin: ColumnOrigin::Source,
        })
        .collect()
}
