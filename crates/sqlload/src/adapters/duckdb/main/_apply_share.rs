//! Give an open DuckDB database its share of a run's memory budget.

use crate::adapters::duckdb::errors::DuckDbError;
use crate::adapters::duckdb::models::{DuckDbConnection, DuckDbDestination, InstanceShare};
use crate::memory_budget::models::DuckDbShare;

/// `destination` under `share`, as a budgeted open sets it, with the share's hold on the database (see [`InstanceShare::hold`]): DuckDB's `memory_limit` and threads (summed with the other loads' shares held on the same database), checkpoints only when SQLLoad says, and the share its writers cut commits and checkpoints by, its own. Dropping the hold gives the database back to the other loads' shares, or to its settings from before. `None` when SQLLoad can't set them on it: a MotherDuck database, whose bridge took its settings when it started, and a caller's connection, whose settings are the caller's.
pub(in crate::adapters) fn apply_share(
    destination: &DuckDbDestination,
    share: DuckDbShare,
) -> Result<Option<(DuckDbDestination, InstanceShare)>, DuckDbError> {
    let DuckDbConnection::Local(connection) = &destination.connection else {
        return Ok(None);
    };
    let held = InstanceShare::hold(connection, share)?;
    Ok(Some((
        DuckDbDestination {
            memory: Some(share),
            own_limit: None,
            unvacuumed: held.unvacuumed,
            ..destination.clone()
        },
        held,
    )))
}
