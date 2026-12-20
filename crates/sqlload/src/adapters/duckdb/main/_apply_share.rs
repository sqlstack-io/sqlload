//! Give an open DuckDB database its share of a run's memory budget.

use crate::adapters::duckdb::constants::NO_AUTOCHECKPOINT;
use crate::adapters::duckdb::errors::DuckDbError;
use crate::adapters::duckdb::models::{DuckDbConnection, DuckDbDestination};
use crate::memory_budget::models::DuckDbShare;

/// `destination` under `share`, as a budgeted open sets it: DuckDB's `memory_limit` and threads, checkpoints only when SQLLoad says, and the share its writers cut commits by. `None` when SQLLoad can't set them on it: a MotherDuck database, whose bridge took its settings when it started, and a caller's connection, whose settings are the caller's.
pub(in crate::adapters) fn apply_share(
    destination: &DuckDbDestination,
    share: DuckDbShare,
) -> Result<Option<DuckDbDestination>, DuckDbError> {
    let DuckDbConnection::Local(connection) = &destination.connection else {
        return Ok(None);
    };
    connection
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .execute_batch(&format!(
            "{NO_AUTOCHECKPOINT}; SET memory_limit = '{}KiB'; SET threads = {}",
            share.memory_limit / 1024,
            share.threads
        ))?;
    Ok(Some(DuckDbDestination {
        memory: Some(share),
        own_limit: None,
        ..destination.clone()
    }))
}
