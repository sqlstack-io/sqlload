//! The cancel of the load the running task belongs to.

tokio::task_local! {
    /// The cancel of the load this task's table belongs to; unset when nothing can cancel it.
    pub(crate) static LOAD_CANCEL: crate::load_cancel::models::LoadCancel;
}
