//! The memory a destination may hold as it was opened, when SQLLoad can't give it a share.

use crate::adapters::dispatch::models::Destination;
use crate::adapters::duckdb::models::DuckDbConnection;

/// The most a DuckDB `destination` whose settings SQLLoad can't change once open (a MotherDuck database, a caller's connection) may hold as it was opened: the share it opened with. `None` for a DuckDB database SQLLoad opened itself, which takes the share a load reserves (see [`with_memory_share`](crate::adapters::dispatch::main::session::with_memory_share::with_memory_share)), for one opened without a share, whose limit isn't read, and for other destinations.
pub fn opened_memory(destination: &Destination) -> Option<u64> {
    match destination {
        Destination::DuckDb(duckdb) => match &duckdb.connection {
            #[cfg(feature = "duckdb")]
            DuckDbConnection::Local(_) => None,
            DuckDbConnection::Bridge(_) | DuckDbConnection::Caller(_) => {
                duckdb.memory.map(|share| share.bytes)
            }
        },
        _ => None,
    }
}
