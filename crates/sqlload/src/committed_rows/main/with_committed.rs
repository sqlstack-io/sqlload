//! Run a load's work with its committed-rows total.

use std::sync::Arc;

use crate::committed_rows::_helpers::scope::COMMITTED;
use crate::committed_rows::types::CommittedTotal;

/// `work` with `total` as the total its commits add to (see [`add_committed`](super::add_committed::add_committed)); `work` as it is without one.
pub async fn with_committed<T>(
    total: Option<Arc<CommittedTotal>>,
    work: impl Future<Output = T>,
) -> T {
    match total {
        Some(total) => COMMITTED.scope(total, work).await,
        None => work.await,
    }
}
