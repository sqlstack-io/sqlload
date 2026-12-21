//! Run a table's load with its load's cancel.

use crate::load_cancel::_helpers::scope::LOAD_CANCEL;
use crate::load_cancel::models::LoadCancel;

/// `work` with `cancel` as the cancel its writes and commits check (see [`load_cancelled`](super::load_cancelled::load_cancelled)) and its own connections' running statements are interrupted by; `work` as it is without one.
pub async fn with_cancel<T>(cancel: Option<LoadCancel>, work: impl Future<Output = T>) -> T {
    match cancel {
        Some(cancel) => {
            let table = cancel.table();
            LOAD_CANCEL.scope((cancel, table), work).await
        }
        None => work.await,
    }
}
