//! Keep a closing table's statements from being interrupted.

use crate::load_cancel::_helpers::scope::LOAD_CANCEL;

/// Drop the interrupts the running task's table registered so far, except its sources' (see [`TableCancel::quiet`](crate::load_cancel::models::TableCancel::quiet)), so a cancel arriving while it closes lets its clean-up statements finish; connections it opens later register their own.
pub(crate) fn quiet_interrupts() {
    let _ = LOAD_CANCEL.try_with(|(_, table)| table.quiet());
}
