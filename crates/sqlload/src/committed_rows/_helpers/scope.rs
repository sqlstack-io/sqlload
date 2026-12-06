//! The committed rows of the load the running task belongs to.

tokio::task_local! {
    /// The total of the load this task's tables belong to; unset when no one listens.
    pub(crate) static COMMITTED: std::sync::Arc<crate::committed_rows::types::CommittedTotal>;
}
