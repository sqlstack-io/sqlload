//! Unload a query's rows to a Parquet file through the caller's session.

use std::path::Path;

use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::duckdb::models::DuckDbSql;
use crate::adapters::session::main::_execute_statement::execute_statement;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Run `COPY (<query>) TO '<file>' (FORMAT parquet)` on `session`, a DuckDB or MotherDuck one, which writes `query`'s rows to `file` on this machine; the path is a string literal, its quotes doubled.
pub async fn unload_parquet(
    session: &SessionDestination,
    query: &str,
    file: &Path,
) -> Result<(), LoaderError> {
    let path = DuckDbSql.render_loader_value_literal(&file.display().to_string());
    let statement = format!("COPY ({query}) TO {path} (FORMAT parquet)");
    execute_statement(session, statement).await
}
