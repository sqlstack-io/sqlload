//! The handle that cancels a load.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Cancels a load from outside it, given as [`PlanOptions::cancel`](crate::loader::models::PlanOptions::cancel). Once cancelled, no table starts, and each one loading stops before its next batch write or commit, so a batch it has not committed never commits and a `replace` or `--reload` table never swaps in: its destination stays as it was. Batches an `append`, `merge` or `delete_insert` table committed before stay. Each table it stopped or kept from starting fails with [`LOAD_CANCELLED`](crate::load_cancel::constants::LOAD_CANCELLED). A statement already running finishes first. Clones cancel the same load.
#[derive(Debug, Clone, Default)]
pub struct LoadCancel(Arc<AtomicBool>);

impl LoadCancel {
    /// Cancel the load; calling it again changes nothing.
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Relaxed);
    }

    /// Whether the load was cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

impl PartialEq for LoadCancel {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for LoadCancel {}
