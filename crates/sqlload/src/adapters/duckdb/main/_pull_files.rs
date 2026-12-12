//! Run a statement that has DuckDB, or MotherDuck on its servers, read files itself.

#[cfg(feature = "duckdb")]
use crate::adapters::duckdb::_helpers::blocking::with_connection;
use crate::adapters::duckdb::_helpers::caller::{caller_rows, counted};
use crate::adapters::duckdb::errors::DuckDbError;
use crate::adapters::duckdb::models::{DuckDbConnection, DuckDbDestination};
use crate::adapters::motherduck_bridge::main::run_statement::run_statement;

/// Run `insert`, which reads files from a bucket [opened](crate::adapters::duckdb::main::_open_bucket::open_bucket) before the table's transaction, and return the rows it loaded.
pub(in crate::adapters) async fn pull_files(
    destination: &DuckDbDestination,
    insert: String,
) -> Result<u64, DuckDbError> {
    let rows = match &destination.connection {
        DuckDbConnection::Caller(session) => caller_rows(session, insert).await?,
        DuckDbConnection::Bridge(bridge) => run_statement(bridge, insert, Vec::new()).await?,
        #[cfg(feature = "duckdb")]
        DuckDbConnection::Local(_) => {
            return with_connection(destination, move |connection| {
                Ok(connection.execute(&insert, [])? as u64)
            })
            .await;
        }
    };
    counted(&rows)
}
