//! Add a commit's rows to the running load's total.

use std::sync::PoisonError;

use crate::committed_rows::_helpers::scope::COMMITTED;

/// Add `rows` to the running load's total and call its callback with the new total under the same lock, so the totals it hears never go down, whichever table's thread commits; nothing outside a counted load, or for no rows.
pub fn add_committed(rows: u64) {
    if rows == 0 {
        return;
    }
    let Ok(total) = COMMITTED.try_with(std::sync::Arc::clone) else {
        return;
    };
    let (committed, heard) = &*total;
    let mut committed = committed.lock().unwrap_or_else(PoisonError::into_inner);
    *committed += rows;
    heard(*committed);
}
