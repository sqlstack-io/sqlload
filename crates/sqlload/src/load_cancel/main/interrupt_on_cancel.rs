//! Interrupt a table's statement when its load is cancelled.

use crate::load_cancel::_helpers::scope::LOAD_CANCEL;

/// Call `interrupt`, which stops the statement a connection of the running task's table is running, when the table's load is cancelled while the table loads (at once when it already was); nothing outside a load that can be cancelled.
pub(crate) fn interrupt_on_cancel(interrupt: impl Fn() + Send + Sync + 'static) {
    let _ = LOAD_CANCEL.try_with(|(cancel, table)| {
        table.on_cancel(std::sync::Arc::new(interrupt), cancel);
    });
}
