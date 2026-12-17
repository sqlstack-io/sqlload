//! The table-done callback of the load the running task coordinates.

tokio::task_local! {
    /// The callback of the load this task coordinates; unset when no one listens.
    pub(crate) static TABLE_DONE: crate::table_done::types::TableDone;
}
