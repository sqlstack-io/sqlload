//! Run statements and reach the staging volume over whichever link reaches Databricks.

use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::databricks::models::{DatabricksDestination, DatabricksLink, DatabricksSql};
use crate::adapters::session::errors::SessionErrorKind;
use crate::adapters::session::main::_execute_statement::execute_statement as caller_execute;
use crate::adapters::session::main::_query_named::query_named;
use crate::adapters::session::main::_remove_volume_directory::remove_volume_directory;
use crate::adapters::session::models::{Primitive, SessionDestination};
use crate::databricks_api::constants::NOT_FOUND;
use crate::databricks_api::main::delete_path::delete_path;
use crate::databricks_api::main::execute_statement::execute_statement;
use crate::databricks_api::main::list_directory::list_directory;
use crate::databricks_api::main::put_file::put_file;
use crate::databricks_api::models::DirectoryEntry;
use crate::loader::errors::LoaderError;
use crate::sql_api::models::SqlRows;
use sqlload_auth::http::errors::ApiError;

/// Run one statement and return its result, its columns named.
pub(crate) async fn statement_rows(
    destination: &DatabricksDestination,
    statement: &str,
) -> Result<SqlRows, ApiError> {
    match &destination.link {
        DatabricksLink::Api(api) => execute_statement(api, statement).await,
        DatabricksLink::Caller(session) => query_named(session, statement.to_owned(), ())
            .await
            .map_err(caller_error),
    }
}

/// Write `body` to `path` (`/Volumes/...`), replacing a file already there; a caller's session `PUT`s it from a temporary file on this machine.
pub(crate) async fn put_volume_file(
    destination: &DatabricksDestination,
    path: &str,
    body: bytes::Bytes,
) -> Result<(), ApiError> {
    let session = match &destination.link {
        DatabricksLink::Api(api) => return put_file(api, path, body).await,
        DatabricksLink::Caller(session) => session,
    };
    let file = tokio::task::spawn_blocking(move || {
        let file = tempfile::NamedTempFile::new()?;
        std::fs::write(file.path(), &body)?;
        Ok::<_, std::io::Error>(file)
    })
    .await
    .map_err(|error| ApiError::Protocol(format!("the file writing thread failed: {error}")))?
    .map_err(|error| ApiError::Protocol(format!("cannot write a staged file: {error}")))?;
    let statement = format!(
        "PUT {} INTO {} OVERWRITE",
        literal(&file.path().display().to_string()),
        literal(path)
    );
    let put = run(session, statement).await;
    drop(file);
    put
}

/// Delete the file at `path`, or the directory when `directory` (which must be empty); a path already gone is not an error. A caller's session `REMOVE`s files, and removes a directory only through `remove_volume_directory`, as Databricks removes no folder through SQL; without that call an emptied folder stays.
pub(crate) async fn delete_volume_path(
    destination: &DatabricksDestination,
    path: &str,
    directory: bool,
) -> Result<(), ApiError> {
    let session = match &destination.link {
        DatabricksLink::Api(api) => return delete_path(api, path, directory).await,
        DatabricksLink::Caller(session) => session,
    };
    let deleted = match (directory, removes_folders(destination)) {
        (true, false) => return Ok(()),
        (true, true) => remove_volume_directory(session, path.to_owned())
            .await
            .map_err(caller_error),
        (false, _) => run(session, format!("REMOVE {}", literal(path))).await,
    };
    match deleted {
        Err(error) if error.status() == Some(NOT_FOUND) => Ok(()),
        deleted => deleted,
    }
}

/// Whether [`delete_volume_path`] removes an emptied folder: always through SQLLoad's own connection, and through a caller's session only when it implements `remove_volume_directory`.
pub(crate) fn removes_folders(destination: &DatabricksDestination) -> bool {
    match &destination.link {
        DatabricksLink::Api(_) => true,
        DatabricksLink::Caller(session) => session
            .connection
            .caller
            .supports(Primitive::RemoveVolumeDirectory),
    }
}

/// The entries directly in `path` (`/Volumes/...`); `None` when it does not exist. A caller's session `LIST`s it, a folder's path ending in `/`.
pub(crate) async fn list_volume(
    destination: &DatabricksDestination,
    path: &str,
) -> Result<Option<Vec<DirectoryEntry>>, ApiError> {
    let session = match &destination.link {
        DatabricksLink::Api(api) => return list_directory(api, path).await,
        DatabricksLink::Caller(session) => session,
    };
    let listed = query_named(session, format!("LIST {}", literal(path)), ())
        .await
        .map_err(caller_error);
    let rows = match listed {
        Err(error) if error.status() == Some(NOT_FOUND) => return Ok(None),
        other => other?,
    };
    let mut entries: Vec<DirectoryEntry> = Vec::with_capacity(rows.rows.len());
    for row in &rows.rows {
        let path = rows.value(row, "path").unwrap_or_default();
        let is_directory = path.ends_with('/');
        let modified = match (is_directory, rows.value(row, "modification_time")) {
            (false, Some(time)) => Some(time.parse::<i64>().map_err(|error| {
                ApiError::Protocol(format!("LIST gave a modification_time {time:?}: {error}"))
            })?),
            _ => None,
        };
        entries.push(DirectoryEntry {
            path: path.trim_start_matches("dbfs:").to_owned(),
            is_directory,
            last_modified_ms: modified,
        });
    }
    Ok(Some(entries))
}

/// Run one statement on the caller's session.
async fn run(session: &SessionDestination, statement: String) -> Result<(), ApiError> {
    caller_execute(session, statement, ())
        .await
        .map_err(caller_error)
}

/// `text` as a Databricks string literal.
fn literal(text: &str) -> String {
    DatabricksSql.render_loader_value_literal(text)
}

/// A caller's error as Databricks' own: not found as a 404, which reads as no folder yet, and a transient failure as a transport one, which is retried.
fn caller_error(error: LoaderError) -> ApiError {
    let LoaderError::Session(error) = error else {
        return ApiError::Protocol(error.to_string());
    };
    match error.kind {
        SessionErrorKind::NotFound => ApiError::Status {
            status: NOT_FOUND,
            code: "NOT_FOUND".to_owned(),
            message: error.message,
        },
        SessionErrorKind::Transient => ApiError::Transport(error.message),
        SessionErrorKind::Failed => ApiError::Protocol(error.message),
    }
}
