//! Whether the running table's load can be cancelled.

use crate::load_cancel::_helpers::scope::LOAD_CANCEL;

/// Whether the running task's table belongs to a load something can cancel, so its connections' statements are worth making interruptible.
pub(crate) fn load_cancellable() -> bool {
    LOAD_CANCEL.try_with(|_| true).unwrap_or(false)
}
