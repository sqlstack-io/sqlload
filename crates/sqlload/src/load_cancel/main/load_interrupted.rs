//! Whether a cancel interrupted a table's statements.

use std::sync::atomic::Ordering;

use crate::load_cancel::_helpers::scope::LOAD_CANCEL;

/// Whether a cancel interrupted the running task's table's statements, so its failure is the cancel's.
pub(crate) fn load_interrupted() -> bool {
    LOAD_CANCEL
        .try_with(|(_, table)| table.interrupted.load(Ordering::SeqCst))
        .unwrap_or(false)
}
