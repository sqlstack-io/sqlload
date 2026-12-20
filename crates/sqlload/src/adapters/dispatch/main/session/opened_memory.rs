//! The memory a destination may hold as it was opened, when SQLLoad can't give it a share.

use crate::adapters::dispatch::models::Destination;
use crate::adapters::duckdb::constants::MEMORY_LIMIT_QUERY;
use crate::adapters::duckdb::main::_query_text::query_text;
use crate::adapters::duckdb::models::DuckDbConnection;
use crate::memory_budget::constants::DUCKDB_FOOTPRINT;
use crate::memory_budget::models::MemorySetting;

/// The most a DuckDB `destination` whose settings SQLLoad can't change once open (a MotherDuck database, a caller's connection) may hold as it was opened: the share it opened with, else what DuckDB holds at the `memory_limit` it reports now (up to twice it). `None` for a DuckDB database SQLLoad opened itself, which takes the share a load reserves (see [`with_memory_share`](crate::adapters::dispatch::main::session::with_memory_share::with_memory_share)), for one whose `memory_limit` can't be read, which is logged and counted at its share only, and for other destinations.
pub async fn opened_memory(destination: &Destination) -> Option<u64> {
    let Destination::DuckDb(duckdb) = destination else {
        return None;
    };
    match (&duckdb.connection, duckdb.memory) {
        #[cfg(feature = "duckdb")]
        (DuckDbConnection::Local(_), _) => None,
        (DuckDbConnection::Bridge(_) | DuckDbConnection::Caller(_), Some(share)) => {
            Some(share.bytes)
        }
        (DuckDbConnection::Bridge(_) | DuckDbConnection::Caller(_), None) => {
            let read = query_text(duckdb, MEMORY_LIMIT_QUERY.to_owned())
                .await
                .map_err(|error| error.to_string())
                .and_then(|text| text.unwrap_or_default().parse::<MemorySetting>());
            match read {
                Ok(MemorySetting::Limit(limit)) => Some(limit.saturating_mul(DUCKDB_FOOTPRINT)),
                Ok(MemorySetting::Off) => None,
                Err(error) => {
                    tracing::warn!(%error, "the DuckDB target's memory_limit can't be read; its load reserves only its share for it");
                    None
                }
            }
        }
    }
}
