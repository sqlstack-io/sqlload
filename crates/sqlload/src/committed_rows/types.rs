//! The committed-rows callback and the total it hears.

/// Called after each commit of a load's rows, with the rows the whole load has committed so far. It must not panic: a panic fails the table whose commit it heard, though that table's rows have landed.
pub type CommittedRows = std::sync::Arc<dyn Fn(u64) + Send + Sync>;

/// One load's committed rows so far, shared by its tables' threads, and the callback that hears each new total.
pub type CommittedTotal = (std::sync::Mutex<u64>, CommittedRows);
