//! Whether the running table's load was cancelled.

use crate::load_cancel::_helpers::scope::LOAD_CANCEL;

/// Whether the load the running task's table belongs to was cancelled; `false` outside a load that can be.
pub fn load_cancelled() -> bool {
    LOAD_CANCEL
        .try_with(|(cancel, _)| cancel.is_cancelled())
        .unwrap_or(false)
}
