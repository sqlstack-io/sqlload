//! Unload a query's rows to a Parquet file through the caller's session.

use std::sync::Arc;

use tempfile::TempDir;

use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::duckdb::models::DuckDbSql;
use crate::adapters::session::main::_execute_statement::execute_statement;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Run `COPY (<query>) TO '<folder>/<file>' (FORMAT parquet)` on `session`, a DuckDB or MotherDuck one, which writes `query`'s rows to that file on this machine; the path is a string literal, its quotes doubled. The blocking call holds `folder` until the statement returns, so a read dropped mid-`COPY` removes the folder only once nothing writes into it any more.
pub async fn unload_parquet(
    session: &SessionDestination,
    query: &str,
    (folder, file): (&Arc<TempDir>, &str),
) -> Result<(), LoaderError> {
    let path =
        DuckDbSql.render_loader_value_literal(&folder.path().join(file).display().to_string());
    let statement = format!("COPY ({query}) TO {path} (FORMAT parquet)");
    execute_statement(session, statement, Arc::clone(folder)).await
}
