//! A DuckDB database file opened read-only outside a load.

use std::sync::Arc;

use crate::duckdb_source::_helpers::connection::open_read_only;
use crate::duckdb_source::errors::DuckDbSourceError;
use crate::duckdb_source::models::{DuckDbReader, ReadOnlyFile};

/// Opens database file `database` read-only, on the instance this process already holds on it when a load reads it now, as DuckDB's file locks require; no memory limit of its own.
pub(crate) fn open_database_file(database: &str) -> Result<ReadOnlyFile, DuckDbSourceError> {
    open_read_only(&DuckDbReader {
        database: database.to_owned(),
        memory_limit: None,
        motherduck: None,
        bridge: Arc::default(),
        guard: None,
    })
}
