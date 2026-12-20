//! Give an open destination its share of a run's memory budget.

use crate::adapters::dispatch::models::Destination;
use crate::loader::errors::LoaderError;
use crate::memory_budget::models::DuckDbShare;

/// `destination` under `share` when it is a DuckDB database SQLLoad opened itself, whose `memory_limit`, threads and checkpoints it sets now, as a budgeted open does; `None` for other destinations and for DuckDB databases whose settings SQLLoad can't change once open (a MotherDuck database, a caller's connection).
pub fn with_memory_share(
    destination: &Destination,
    share: DuckDbShare,
) -> Result<Option<Destination>, LoaderError> {
    match destination {
        #[cfg(feature = "duckdb")]
        Destination::DuckDb(duckdb) => Ok(
            crate::adapters::duckdb::main::_apply_share::apply_share(duckdb, share)?
                .map(Destination::DuckDb),
        ),
        _ => {
            let _ = share;
            Ok(None)
        }
    }
}
