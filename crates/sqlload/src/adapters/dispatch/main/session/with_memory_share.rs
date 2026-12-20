//! Give an open destination its share of a run's memory budget.

use crate::adapters::dispatch::models::{Destination, MemoryShareHold};
use crate::loader::errors::LoaderError;
use crate::memory_budget::models::DuckDbShare;

/// `destination` under `share` when it is a DuckDB database SQLLoad opened itself, whose `memory_limit`, threads and checkpoints it sets now, as a budgeted open does, with the share's hold: while it lives, the database's `memory_limit` and threads are the sum of the shares the loads running through it hold, and once the last is dropped, the database has its settings from before back (see [`apply_share`](crate::adapters::duckdb::main::_apply_share::apply_share)). `None` for other destinations and for DuckDB databases whose settings SQLLoad can't change once open (a MotherDuck database, a caller's connection).
pub fn with_memory_share(
    destination: &Destination,
    share: DuckDbShare,
) -> Result<Option<(Destination, MemoryShareHold)>, LoaderError> {
    match destination {
        #[cfg(feature = "duckdb")]
        Destination::DuckDb(duckdb) => Ok(
            crate::adapters::duckdb::main::_apply_share::apply_share(duckdb, share)?.map(
                |(duckdb, held)| (Destination::DuckDb(duckdb), MemoryShareHold { _held: held }),
            ),
        ),
        _ => {
            let _ = share;
            Ok(None)
        }
    }
}
