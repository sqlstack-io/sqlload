//! Interrupt a source's reads when their table's load is cancelled.

use crate::load_cancel::_helpers::scope::LOAD_CANCEL;

/// Call `interrupt`, which stops the statement a source session of the running task's table is running, once, when the table's load is cancelled; at once when it already was. Unlike [`interrupt_on_cancel`](super::interrupt_on_cancel::interrupt_on_cancel), it outlasts the table's close, so a read the table runs after it, such as `--sync-deletes`'s key scan, stops too. Nothing outside a load that can be cancelled.
pub(crate) fn interrupt_reads_on_cancel(interrupt: impl FnOnce() + Send + 'static) {
    let _ = LOAD_CANCEL.try_with(|(cancel, table)| {
        table.on_cancel(Box::new(interrupt), true, cancel);
    });
}
