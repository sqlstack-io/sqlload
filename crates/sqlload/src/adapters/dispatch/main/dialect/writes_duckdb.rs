//! Whether a connection writes to DuckDB.

use crate::adapters::dispatch::main::dialect::connection_warehouse::connection_warehouse;
use crate::column_types::models::Warehouse;
use crate::project::models::ConnectionConfig;

/// Whether `connection` writes to a DuckDB database of its own: a `duckdb` or `motherduck` connection, or a caller's DuckDB or MotherDuck session.
pub fn writes_duckdb(connection: &ConnectionConfig) -> bool {
    connection_warehouse(connection).is_some_and(|(warehouse, _)| warehouse == Warehouse::DuckDb)
}
