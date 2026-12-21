//! Run a table's load with its load's cancel.

use crate::load_cancel::_helpers::scope::LOAD_CANCEL;
use crate::load_cancel::models::LoadCancel;

/// `work` with `cancel` as the cancel its writes and commits check (see [`load_cancelled`](super::load_cancelled::load_cancelled)); `work` as it is without one.
pub async fn with_cancel<T>(cancel: Option<LoadCancel>, work: impl Future<Output = T>) -> T {
    match cancel {
        Some(cancel) => LOAD_CANCEL.scope(cancel, work).await,
        None => work.await,
    }
}
