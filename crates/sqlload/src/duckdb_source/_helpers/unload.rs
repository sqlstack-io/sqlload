//! A `session` source's read unloaded by the caller's session to Parquet files on this machine.

use std::path::Path;
use std::sync::Arc;

use tempfile::TempDir;

use crate::adapters::dispatch::main::session::unload_parquet::unload_parquet;
use crate::adapters::session::models::SessionDestination;
use crate::column_types::models::ColumnType;
use crate::duckdb_source::_helpers::query::{quote_identifier, select_query};
use crate::duckdb_source::models::DuckDbReadRequest;
use crate::file_store::main::list_files::list_files;
use crate::file_store::main::open_folder::open_folder;
use crate::file_store::models::OpenFolder;
use crate::files_source::models::DataFile;
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::{ReadColumn, SourceTable};
use crate::schema_plan::models::{ColumnOrigin, DesiredColumn};
use crate::store_paths::models::{Location, StoreKind};

/// The source types, as DuckDB writes them, that DuckDB's Parquet writer doesn't keep as a `duckdb` source reads them and that are unloaded as text: a UUID (written as 16 bytes) and a HUGEINT or UHUGEINT (written as a double, losing digits past 2^53).
const AS_TEXT: [&str; 3] = ["UUID", "HUGEINT", "UHUGEINT"];

/// How DuckDB writes the INTERVAL type, which its Parquet writer keeps as 12 bytes of whole milliseconds.
const INTERVAL: &str = "INTERVAL";

/// How DuckDB writes the TIME WITH TIME ZONE type, which its Parquet writer keeps as a time adjusted to UTC where a `duckdb` source reads the time of day as written, without its offset.
const TIME_TZ: &str = "TIME WITH TIME ZONE";

/// Write `request`'s rows to the Parquet file `file` in `folder` on this machine: the caller's `session` runs `COPY (<the read's SELECT>) TO '<file>' (FORMAT parquet)`, each read column under its own name and cast where Parquet would not carry it as a `duckdb` source reads it (see [`unloaded_expression`]), so SQLLoad reads the file as a files source's.
pub(crate) async fn unload_session_rows(
    session: &SessionDestination,
    request: &DuckDbReadRequest<'_>,
    (folder, file): (&Arc<TempDir>, &str),
) -> Result<(), LoaderError> {
    let named: Vec<ReadColumn> = request
        .columns
        .iter()
        .map(|column| ReadColumn {
            expression: format!(
                "{} AS {}",
                unloaded_expression(column, request.table),
                quote_identifier(&column.name)
            ),
            ..column.clone()
        })
        .collect();
    let query = select_query(&DuckDbReadRequest {
        columns: &named,
        ..*request
    });
    unload_parquet(session, &query, (folder, file)).await
}

/// `column`'s select expression, cast by its source type in `table` only where Parquet wouldn't carry it (see [`AS_TEXT`], [`INTERVAL`] and [`TIME_TZ`]): an INTERVAL read as text, `json` or `uuid` (each carried as Arrow text) is written as [`interval_text`] writes it, a TIME WITH TIME ZONE as its time of day without its offset, and a UUID, HUGEINT or UHUGEINT as its text, which the files read then converts to the read type exactly or refuses, as a `duckdb` source's read does. Every other column is written as it is, so the files read converts it as a `duckdb` source does rather than as DuckDB's `CAST` would round or format it.
fn unloaded_expression(column: &ReadColumn, table: &SourceTable) -> String {
    let source_type = table
        .columns
        .iter()
        .find(|source| source.name == column.name)
        .map(|source| source.postgres_type.to_ascii_uppercase());
    match source_type.as_deref() {
        Some(INTERVAL)
            if matches!(
                column.output,
                ColumnType::Text | ColumnType::Varchar(_) | ColumnType::Json | ColumnType::Uuid
            ) =>
        {
            interval_text(&column.expression)
        }
        Some(TIME_TZ) => format!("CAST({} AS TIME)", column.expression),
        Some(source_type) if AS_TEXT.contains(&source_type) => {
            format!("CAST({} AS VARCHAR)", column.expression)
        }
        _ => column.expression.clone(),
    }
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

/// INTERVAL `value` as text the way a `duckdb` source reads it, Arrow's text of a month-day-nanosecond interval: its nonzero parts among `<n> mons`, `<n> days`, `<n> hours`, `<n> mins` and `<s>.<nine digits> secs` (signed as a whole), `0 secs` for none, NULL for NULL. DuckDB keeps an interval's months, days and microseconds apart, as Arrow does, and `date_part` gives each part truncated toward zero, as Arrow divides.
fn interval_text(value: &str) -> String {
    let months = format!("(date_part('year', {value}) * 12 + date_part('month', {value}))");
    let days = format!("date_part('day', {value})");
    let hours = format!("date_part('hour', {value})");
    let minutes = format!("date_part('minute', {value})");
    let micros = format!("date_part('microseconds', {value})");
    let part = |amount: &str, unit: &str| {
        format!("CASE WHEN {amount} <> 0 THEN CAST({amount} AS VARCHAR) || ' {unit}' END")
    };
    let seconds = format!(
        "CASE WHEN {micros} <> 0 THEN CASE WHEN {micros} < 0 THEN '-' ELSE '' END || CAST(abs({micros} // 1000000) AS VARCHAR) || '.' || lpad(CAST(abs({micros} % 1000000) * 1000 AS VARCHAR), 9, '0') || ' secs' END"
    );
    format!(
        "CASE WHEN {value} IS NULL THEN NULL WHEN {months} = 0 AND {days} = 0 AND {hours} = 0 AND {minutes} = 0 AND {micros} = 0 THEN '0 secs' ELSE concat_ws(' ', {}, {}, {}, {}, {seconds}) END",
        part(&months, "mons"),
        part(&days, "days"),
        part(&hours, "hours"),
        part(&minutes, "mins"),
    )
}
