//! The table-done callback.

/// Called once for each table of a load as it finishes, with its outcome: loaded with its rows, failed with why, or not started. It runs on the load's coordinating task, so it must return quickly and must not panic.
pub type TableDone = std::sync::Arc<dyn Fn(&crate::loader::models::TableOutcome) + Send + Sync>;
