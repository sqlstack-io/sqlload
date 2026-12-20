//! The memory a destination may hold as it was opened.

use crate::adapters::dispatch::models::Destination;
use crate::memory_budget::constants::DUCKDB_FOOTPRINT;

/// The most `destination` may hold as it was opened: a DuckDB database's share of the memory budget, else twice the `memory_limit` DuckDB set itself (it holds up to about twice it); `None` for other destinations, and for a MotherDuck database or a caller's DuckDB connection opened without a share, whose limit isn't read.
pub fn opened_memory(destination: &Destination) -> Option<u64> {
    match destination {
        Destination::DuckDb(duckdb) => duckdb.memory.map(|share| share.bytes).or(duckdb
            .own_limit
            .map(|limit| limit.saturating_mul(DUCKDB_FOOTPRINT))),
        _ => None,
    }
}
