//! Append an Arrow batch to a table.

use arrow_array::RecordBatch;
#[cfg(feature = "duckdb")]
use duckdb::vtab::ArrowBatchRegistration;

use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::duckdb::_helpers::caller::caller_error;
use crate::adapters::duckdb::models::DuckDbSql;
use crate::adapters::motherduck_bridge::main::_chunk_parquet::chunk_parquet;
use crate::adapters::session::main::_execute_statement::execute_statement;

use crate::adapters::contract::models::TableName;
#[cfg(feature = "duckdb")]
use crate::adapters::duckdb::_helpers::blocking::with_connection;
use crate::adapters::duckdb::errors::DuckDbError;
use crate::adapters::duckdb::models::{DuckDbConnection, DuckDbDestination};
use crate::adapters::motherduck_bridge::main::_append_batch::append_batch as bridge_append;

/// Insert `batch` into `table` by column name, inside the connection's open transaction if it has one: columns the batch lacks get their `DEFAULT`, and values are converted to the column's type, so bad JSON or UUIDs fail here; a column among `variants` (a `VARIANT` column) takes each value as JSON, so objects, arrays, numbers and booleans keep their types. MotherDuck's bridge `COPY`s the batch from a zstd Parquet file instead, its `VARIANT` columns typed `JSON` there, and a caller's session inserts it from one.
pub(in crate::adapters) async fn append_batch(
    destination: &DuckDbDestination,
    (table, variants): (&TableName, &[&str]),
    batch: RecordBatch,
) -> Result<(), DuckDbError> {
    let target = DuckDbSql.render_qualified_name(table);
    let schema = batch.schema();
    let names: Vec<String> = schema
        .fields()
        .iter()
        .map(|field| DuckDbSql.render_identifier(field.name()))
        .collect();
    let values: Vec<String> = schema
        .fields()
        .iter()
        .zip(&names)
        .map(
            |(field, name)| match variants.contains(&field.name().as_str()) {
                true => format!("CAST({name} AS JSON)"),
                false => name.clone(),
            },
        )
        .collect();
    let (list, values) = (names.join(", "), values.join(", "));
    let json: Vec<String> = variants.iter().map(|name| (*name).to_owned()).collect();
    match &destination.connection {
        DuckDbConnection::Bridge(bridge) => {
            let copy = format!("COPY {target} ({list}) FROM ? (FORMAT parquet)");
            Ok(bridge_append(bridge, copy, (batch, json)).await?)
        }
        DuckDbConnection::Caller(session) => {
            let file = tokio::task::spawn_blocking(move || -> Result<_, String> {
                let file = tempfile::Builder::new()
                    .prefix("sqlload-duckdb-")
                    .suffix(".parquet")
                    .tempfile()
                    .map_err(|error| error.to_string())?;
                chunk_parquet(
                    file.reopen().map_err(|error| error.to_string())?,
                    &batch,
                    &json,
                )?;
                Ok(file)
            })
            .await
            .map_err(|error| DuckDbError::Task(error.to_string()))?
            .map_err(|error| {
                DuckDbError::Caller(format!(
                    "cannot write a batch for the caller's session: {error}"
                ))
            })?;
            let path = DuckDbSql.render_loader_value_literal(&file.path().display().to_string());
            let insert =
                format!("INSERT INTO {target} ({list}) SELECT {values} FROM read_parquet({path})");
            let inserted = execute_statement(session, insert, ())
                .await
                .map_err(caller_error);
            drop(file);
            inserted
        }
        #[cfg(feature = "duckdb")]
        DuckDbConnection::Local(_) => {
            with_connection(destination, move |connection| {
                connection
                    .prepare(&format!(
                        "INSERT INTO {target} ({list}) SELECT {values} FROM system.main.arrow(?)"
                    ))?
                    .execute([&ArrowBatchRegistration::new(batch)])?;
                Ok(())
            })
            .await
        }
    }
}
