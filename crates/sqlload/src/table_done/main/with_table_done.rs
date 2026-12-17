//! Run a load's work with its table-done callback.

use crate::table_done::_helpers::scope::TABLE_DONE;
use crate::table_done::types::TableDone;

/// `work` with `heard` as the callback each finished table is told to (see [`tell_table_done`](super::tell_table_done::tell_table_done)); `work` as it is without one.
pub async fn with_table_done<T>(heard: Option<TableDone>, work: impl Future<Output = T>) -> T {
    match heard {
        Some(heard) => TABLE_DONE.scope(heard, work).await,
        None => work.await,
    }
}
